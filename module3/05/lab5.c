#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <signal.h>       
#include <stddef.h>       
#include <fcntl.h>        
#include <semaphore.h>    
#include <sys/mman.h>    
#include <sys/types.h>
#include <sys/wait.h>

 // Константы конфигурации
#define SHM_NAME "/qua4_shm"   // имя объекта разделяемой памяти
#define SEM_NAME "/qua4_sem"   // имя именованного семафора
#define SHM_SIZE 4096 // Размер объекта разделяемой памяти разделяемой памяти в байтах.
#define MAX_ELEMS 30// Максимальное количество чисел в одном блоке.
#define MAX_CONSUMERS 8 // Максимально допустимое число процессов-потребителей.

// Диапазоны сна в микросекундах
#define PROD_SLEEP_MIN_US 100000
#define PROD_SLEEP_MAX_US 300000
#define CONS_SLEEP_MIN_US  50000
#define CONS_SLEEP_MAX_US 200000

 //  Структуры данных, размещаемые в разделяемой памяти
typedef struct {
    int count;                 // число элементов в data
    int next_offset;           // смещение следующего блока
    int data[];                // гибкий массив (count элементов)
} Block;
 
// Заголовок объекта разделяемой памяти. Лежит в самых первых байтах разделяемой памяти,
// за ним идут блоки данных переменной длины
typedef struct {
    int first_offset;          // смещение первого блока (для обхода)
    int last_offset;           // смещение последнего блока (для добавления)
    int total_blocks;          // сколько всего блоков сгенерировано
    int unprocessed_blocks;    // сколько блоков ещё не обработано 
    int producer_done;         // 1 => производитель закончил генерацию
    int used_bytes;            // сколько байт после заголовка уже занято блоками
} Header;

#define BLOCK_HDR_SIZE ((int)offsetof(Block, data))

// Полный размер блока под n элементов
static inline int block_bytes(int n) {
    return BLOCK_HDR_SIZE + n * (int)sizeof(int);
}

static sem_t *mutex = SEM_FAILED;  //указатель на sem_t
static int shm_fd = -1; // дескриптор shm_open
static char *shm_base = NULL;  // указатель на отображенный объект разделяемой памяти
static Header *header = NULL;  // указатель на заголовок внутри объекта разделяемой памяти

// Захватить семафор 
static void sem_lock(void) {
    while (sem_wait(mutex) < 0) { // [POSIX] P-операция
        if (errno == EINTR) continue;
        perror("sem_wait");
        _exit(1);
    }
}

// Освободить семафор 
static void sem_unlock(void) {
    if (sem_post(mutex) < 0) { // [POSIX] V-операция
        perror("sem_post"); _exit(1); }
}

// Случайное целое из [lo, hi]
static int rnd(int lo, int hi) { return lo + rand() % (hi - lo + 1); }

// Процесс-производитель 
static void producer(void) {
    srand((unsigned)getpid() ^ (unsigned)time(NULL));
    usleep(150000);

    // Основной цикл генерации блоков

    /*На каждом шаге пробуем добавить в память новый блок
    если он не влезает - помечаем producer_done и выходим из цикла*/
    for (;;) {
        sem_lock();   // - начало критической секции -

        int n    = rnd(1, MAX_ELEMS);
        int need = block_bytes(n);

        int next_off = (int)sizeof(Header) + header->used_bytes;

        //  Проверяем, поместится ли блок (шапка + n чисел)
        if (next_off + need > SHM_SIZE) {
            header->producer_done = 1;
            sem_unlock();
            break;
        }

        Block *b = (Block *)(shm_base + next_off);
        b->count       = n;
        b->next_offset = 0;
        for (int i = 0; i < n; i++)
            b->data[i] = rnd(1, 10000);
        if (header->total_blocks == 0)
            header->first_offset = next_off;
        else
            ((Block *)(shm_base + header->last_offset))->next_offset = next_off;

        header->last_offset = next_off;
        header->total_blocks++;
        header->unprocessed_blocks++;
        header->used_bytes += need;

        int idx = header->total_blocks;
        sem_unlock();     // конец критической секции 

        printf("[Producer] created block #%d (%d elements, %d bytes)\n",
               idx, n, need);

        usleep(rnd(PROD_SLEEP_MIN_US, PROD_SLEEP_MAX_US));
    }

    int total = header->total_blocks;
    int used  = header->used_bytes;
    printf("[Producer] shared memory is full. total blocks = %d, used = %d/%d bytes\n",
           total, (int)sizeof(Header) + used, SHM_SIZE);
    printf("[Producer] sleeping while consumers process the rest...\n");

    // Генерация окончена, но потребители ещё могут дорабатывать
    // Периодически просыпаемся и проверяем счётчик необработанных
    for (;;) {
        sem_lock();
        int left = header->unprocessed_blocks;
        sem_unlock();
        if (left == 0) break;
        usleep(PROD_SLEEP_MIN_US);
    }

    munmap(shm_base, SHM_SIZE); // [POSIX] аналог shmdt(): отсоединяем объект разделяемой памяти
    printf("[Producer] all blocks processed. Exiting.\n");
    _exit(0);
}

// процесс потребитель
static void consumer(int id) {
    srand((unsigned)getpid() ^ (unsigned)time(NULL) ^ (unsigned)(id * 7919 + 1));
    usleep(200000);

    for (;;) {
        sem_lock();   // - начало критической секции -

        // Условие выхода: производитель закончил И необработанных нет.
        if (header->producer_done && header->unprocessed_blocks == 0) {
            sem_unlock();
            break;
        }

        Block *found = NULL;
        int off = header->first_offset;
        while (off != 0) {
            Block *b = (Block *)(shm_base + off);
            if (b->count > 0) { found = b; break; }
            off = b->next_offset;
        }

        int n = 0;
        int local[MAX_ELEMS];        // копия данных для работы вне мьютекса
        if (found) {
            n = found->count;
            memcpy(local, found->data, n * sizeof(int));
            found->count = 0;                 // помечаем как обработанный
            header->unprocessed_blocks--;
        }
        sem_unlock();  // - конец критической секции -

        if (found) {
            int mn = local[0], mx = local[0];
            for (int i = 1; i < n; i++) {
                if (local[i] < mn) mn = local[i];
                if (local[i] > mx) mx = local[i];
            }
            printf("[Consumer %d] processed: n=%d  min=%d  max=%d\n",
                   id, n, mn, mx);
            usleep(rnd(CONS_SLEEP_MIN_US, CONS_SLEEP_MAX_US));
        } else {
            usleep(CONS_SLEEP_MIN_US);
        }
    }

    // [POSIX] аналог shmdt(): отсоединяем объект разделяемой памяти
    munmap(shm_base, SHM_SIZE);

    printf("[Consumer %d] exiting\n", id);
    _exit(0);
}

// функция очистки munmap + shm_unlink + sem_close + sem_unlink
static int cleanup_ipc(void) {
    int rc = 0;
    // [POSIX] аналог shmdt(): отцепляем объект разделяемой памяти, если он ещё прицеплен
    if (shm_base && shm_base != MAP_FAILED) {
        if (munmap(shm_base, SHM_SIZE) < 0) { 
            perror("munmap"); 
            rc = -1; }
        shm_base = NULL;
    }

    // [POSIX] аналог shmctl(IPC_RMID): убираем объект разделяемой памяти из /dev/shm/
    if (shm_unlink(SHM_NAME) < 0 && errno != ENOENT) {
        perror("shm_unlink");
        rc = -1;
    }

    // [POSIX] Закрыть семафор
    if (mutex != SEM_FAILED) {
        if (sem_close(mutex) < 0) { perror("sem_close"); rc = -1; }
        mutex = SEM_FAILED;
    }

    // [POSIX] аналог semctl(IPC_RMID): убрать именованный семафор из /dev/shm/
    if (sem_unlink(SEM_NAME) < 0 && errno != ENOENT) {
        perror("sem_unlink");
        rc = -1;
    }

    return rc;
}

int main(int argc, char *argv[]) {
    int nc = 2;
    if (argc > 1) nc = atoi(argv[1]);
    if (nc < 1 || nc > MAX_CONSUMERS) {
        fprintf(stderr, "usage: %s [num_consumers 1..%d]\n",
                argv[0], MAX_CONSUMERS);
        return 1;
    }

    setvbuf(stdout, NULL, _IOLBF, 0);

    //  POSIX shared memory: shm_open + ftruncate + mmap 

     // Создание объекта разделяемой памяти (нулевого размера)
    shm_fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
    if (shm_fd < 0 && errno == EEXIST) {
         // [POSIX] аналог shmctl(IPC_RMID): убираем объект разделяемой памяти из /dev/shm/
        if (shm_unlink(SHM_NAME) < 0 && errno != ENOENT)
            perror("shm_unlink (удаление старого объекта)");
        shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    }
    if (shm_fd < 0) {
        perror("shm_open");
        return 1;
    }
    
    if (ftruncate(shm_fd, SHM_SIZE) < 0) { // [POSIX] установка размера объекта shm
        perror("ftruncate");
        close(shm_fd);
        shm_fd = -1;
        cleanup_ipc();
        return 1;
    }

    // [POSIX] mmap аналог shmat: отображение объекта shm в память
    shm_base = mmap(NULL, SHM_SIZE, PROT_READ | PROT_WRITE,
                    MAP_SHARED, shm_fd, 0);
    if (shm_base == MAP_FAILED) {
        perror("mmap");
        shm_base = NULL;
        close(shm_fd);
        shm_fd = -1;
        cleanup_ipc();
        return 1;
    }

    close(shm_fd);
    shm_fd = -1;

    // Обнуляем объект разделяемой памяти
    header = (Header *)shm_base;
    memset(shm_base, 0, SHM_SIZE);

    /* POSIX named semaphore: sem_open(O_CREAT | O_EXCL, ..., 1) 
        - создать семафор сразу со значением 1  */
    mutex = sem_open(SEM_NAME, O_CREAT | O_EXCL, 0666, 1);
    if (mutex == SEM_FAILED && errno == EEXIST) {
        // [POSIX] аналог semctl(IPC_RMID): убрать именованный семафор из /dev/shm/
        if (sem_unlink(SEM_NAME) < 0 && errno != ENOENT)
            perror("sem_unlink (удаление старого семафора)");
        mutex = sem_open(SEM_NAME, O_CREAT, 0666, 1);
    }
    if (mutex == SEM_FAILED) {
        perror("sem_open");
        cleanup_ipc();       // объект разделяемой памяти уже создан - уберём и его
        return 1;
    }

    // Запуск процессов
    pid_t pids[1 + MAX_CONSUMERS];
    int   np = 0;

    // производитель 
    pid_t pid = fork();
    if (pid < 0) {
        perror("fork (producer)");
        cleanup_ipc();
        return 1;
    }
    if (pid == 0) producer();
    pids[np++] = pid;

    //  потребители (nc штук)
    for (int i = 0; i < nc; i++) {
        pid = fork();
        if (pid < 0) {
             /* если fork потребителя упал после старта производителя и, возможно,
             части потребителей: шлём SIGTERM, дожидаемся завершения, чистим ресурсы POSIX IPC.*/
            perror("fork (consumer)");
            for (int j = 0; j < np; j++) kill(pids[j], SIGTERM);
            for (int j = 0; j < np; j++) waitpid(pids[j], NULL, 0);
            cleanup_ipc();
            return 1;
        }
        if (pid == 0) consumer(i);
        pids[np++] = pid;
    }

     /* Родитель ждёт всех потомков. Это гарантирует, что к моменту очистки
       POSIX IPC-ресурсов их никто уже не использует*/
    for (int i = 0; i < np; i++) {
        int status;
        if (waitpid(pids[i], &status, 0) < 0) {
            perror("waitpid");
            continue;
        }
        if (WIFEXITED(status) && WEXITSTATUS(status) != 0)
            fprintf(stderr, "[Main] child pid=%d exited with code %d\n",
                    pids[i], WEXITSTATUS(status));
        else if (WIFSIGNALED(status))
            fprintf(stderr, "[Main] child pid=%d killed by signal %d\n",
                    pids[i], WTERMSIG(status));
    }

    printf("\n[Main] all processes finished. Cleaning up.\n");
    //  Очистка POSIX IPC
    cleanup_ipc();
    return 0;
}