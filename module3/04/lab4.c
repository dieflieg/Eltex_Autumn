#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <signal.h>     
#include <stddef.h>     
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <sys/wait.h>

//  Константы конфигурации 
#define SHM_KEY 0xCAFE1234  // ключ сегмента разделяемой памяти
#define SEM_KEY 0xCAFE5678  // ключ набора семафоров
#define SHM_SIZE 4096       // Размер сегмента разделяемой памяти в байтах
#define MAX_ELEMS 30        // Максимальное количество чисел в одном блоке
#define MAX_CONSUMERS 8     // Максимально допустимое число процессов-потребителей

// Диапазоны сна в микросекундах 
#define PROD_SLEEP_MIN_US 100000 // Producer (между генерациями блоков) 
#define PROD_SLEEP_MAX_US 300000
#define CONS_SLEEP_MIN_US  50000 // Consumer (между обработками блоков)
#define CONS_SLEEP_MAX_US 200000

// Структуры данных, размещаемые в разделяемой памяти
typedef struct {
    int count;                 // число элементов в data
    int next_offset;           // смещение следующего блока
    int data[];                // гибкий массив (count штук)
} Block;

// Заголовок сегмента. Лежит в самых первых байтах разделяемой памяти,
// за ним идут блоки данных переменной длины
typedef struct {
    int first_offset;          // смещение первого блока (для обхода)
    int last_offset;           // смещение последнего блока (для добавления)
    int total_blocks;          // сколько всего блоков сгенерировано
    int unprocessed_blocks;    // сколько блоков ещё не обработано 
    int producer_done;         // 1 => производитель закончил генерацию
    int used_bytes;            // сколько байт после заголовка уже занято блоками
} Header;

// Размер шапки блока: count + next_offset (столько байт
// занимает блок без учёта данных)
#define BLOCK_HDR_SIZE ((int)offsetof(Block, data))

// Полный размер блока под n элементов
static inline int block_bytes(int n) {
    return BLOCK_HDR_SIZE + n * (int)sizeof(int); // n - payload
}

static int semid = -1;    // id набора семафоров
static int shmid = -1;    // id сегмента разделяемой памяти
static char *shm_base = NULL;  // указатель на отображенный сегмент
static Header *header = NULL;  // указатель на заголовок внутри сегмента

// для semctl()
union semun {
    int val;      // SETVAL
    struct semid_ds *buf;      // IPC_STAT / IPC_SET
    unsigned short *array;    // GETALL / SETALL
};


// Захватить семафор 
static void sem_lock(void) {
    struct sembuf op = { 0, -1 , 0  };
    if (semop(semid, &op, 1) < 0) { perror("semop lock"); _exit(1); }
}

// Освободить семафор 
static void sem_unlock(void) {
    struct sembuf op = { 0, +1, 0 };
    if (semop(semid, &op, 1) < 0) { perror("semop unlock"); _exit(1); }
}

// Случайное целое из [lo, hi]
static int rnd(int lo, int hi) { return lo + rand() % (hi - lo + 1); }

// Процесс-производитель 
static void producer(void) {
    // Разные потомки получают разные seed, чтобы данные не совпадали
    srand((unsigned)getpid() ^ (unsigned)time(NULL));
    usleep(150000);

    // Основной цикл генерации блоков

    /*На каждом шаге пробуем добавить в память новый блок
    если он не влезает - помечаем producer_done и выходим из цикла*/
    for (;;) {
        sem_lock();   //  начало критической секции 
        int n = rnd(1, MAX_ELEMS);
        int need = block_bytes(n);
        int next_off = (int)sizeof(Header) + header->used_bytes;

        //  Проверяем, поместится ли блок (шапка + n чисел)
        if (next_off + need > SHM_SIZE) {
            // Память исчерпана - генерация завершена
            header->producer_done = 1;
            sem_unlock();
            break;      //  конец критической секции 
        }

        Block *b = (Block *)(shm_base + next_off);
        b->count = n;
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
        sem_unlock();  //  конец критической секции 

        printf("[Producer] created block #%d (%d elements, %d bytes)\n",
               idx, n, need);

        // Периодичность: производитель работает не мгновенно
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
        if (left == 0) break;   // всё обработано - можно уходить
        usleep(PROD_SLEEP_MIN_US);
    }

    // отцепляем сегмент
    shmdt(shm_base);
    printf("[Producer] all blocks processed. Exiting.\n");
    _exit(0); 
}

// процесс потребитель
static void consumer(int id) {
    // Разные seed для каждого потребителя, чтобы их паузы были разными.
    srand((unsigned)getpid() ^ (unsigned)time(NULL) ^ (unsigned)(id * 7919 + 1));
    usleep(200000);

    /* Основной цикл
    Пытаемся захватить один необработанный блок. Если такого нет -
    либо ждём появления новых, либо завершаемся */

    for (;;) {
        sem_lock();   // - начало критической секции -

        // Условие выхода: производитель закончил И необработанных нет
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
        int local[MAX_ELEMS];        // копия данных, чтобы разбирать вне мьютекса
        if (found) {
            n = found->count;
            memcpy(local, found->data, n * sizeof(int));
            found->count = 0;                 // помечаем как обработанный
            header->unprocessed_blocks--;
        }
        sem_unlock();  // - конец критической секции -

        //  работа с копией 
        if (found) {
            // поиск минимума и максимума в наборе
            int mn = local[0], mx = local[0];
            for (int i = 1; i < n; i++) {
                if (local[i] < mn) mn = local[i];
                if (local[i] > mx) mx = local[i];
            }
            printf("[Consumer %d] processed: n=%d  min=%d  max=%d\n",
                   id, n, mn, mx);

            // Имитация периодичности: после обработки блока пауза
            usleep(rnd(CONS_SLEEP_MIN_US, CONS_SLEEP_MAX_US));
        } else {
            /* Необработанных блоков сейчас нет, а производитель ещё работает
            => засыпаем и через некоторое время проверяем снова*/
            usleep(CONS_SLEEP_MIN_US); 
        }
    }

    // потребитель отключает разделяемую память и завершает работу
    shmdt(shm_base);

    printf("[Consumer %d] exiting\n", id);
    _exit(0);
}

// функция очистки shmdt + shmctl(IPC_RMID) + semctl(IPC_RMID)
static int cleanup_ipc(void) {
    int rc = 0;
    // Отцепляем сегмент, если он ещё прицеплен
    if (shm_base && shm_base != (char *)-1) {
        if (shmdt(shm_base) < 0) {
            perror("shmdt");
            rc = -1;
        }
        shm_base = NULL;
    }

    // Удаляем сегмент разделяемой памяти из системы
    if (shmid >= 0) {
        if (shmctl(shmid, IPC_RMID, NULL) < 0) {
            perror("shmctl IPC_RMID");
            rc = -1;
        }
        shmid = -1;
    }

    // Удаляем набор семафоров
    if (semid >= 0) {
        if (semctl(semid, 0, IPC_RMID) < 0) {
            perror("semctl IPC_RMID");
            rc = -1;
        }
        semid = -1;
    }

    return rc;
}


int main(int argc, char *argv[]) {
    // Аргумент командной строки - число потребителей (по умолчанию 2)
    // Ограничение: 1..MAX_CONSUMERS.
    int nc = 2;
    if (argc > 1) nc = atoi(argv[1]);
    if (nc < 1 || nc > MAX_CONSUMERS) {
        fprintf(stderr, "usage: %s [num_consumers 1..%d]\n",
                argv[0], MAX_CONSUMERS);
        return 1;
    }
    // Строчная буферизация stdout
    setvbuf(stdout, NULL, _IOLBF, 0);

    // Создание сегмента разделяемой памяти 
    shmid = shmget(SHM_KEY, SHM_SIZE, IPC_CREAT | IPC_EXCL | 0666);
    if (shmid < 0 && errno == EEXIST) {
        int old = shmget(SHM_KEY, 0, 0666);
        if (old >= 0 && shmctl(old, IPC_RMID, NULL) < 0)
            perror("shmctl (удаление старого сегмента)");
        shmid = shmget(SHM_KEY, SHM_SIZE, IPC_CREAT | 0666);
    }
    if (shmid < 0) {
        perror("shmget");
        return 1;            /* удалять пока нечего */
    }

    // Прицепляем сегмент к адресному пространству процесса.
    shm_base = shmat(shmid, NULL, 0);
    if (shm_base == (char *)-1) {
        perror("shmat");
        shm_base = NULL;
        cleanup_ipc(); // сегмент уже создан, если ошибка - явно очищаем 
        return 1;
    }

    // Обнуляем сегмент
    header = (Header *)shm_base;
    memset(shm_base, 0, SHM_SIZE);

    //  Создание набора семафоров
    semid = semget(SEM_KEY, 1 /* один семафор */, IPC_CREAT | IPC_EXCL | 0666);
    if (semid < 0 && errno == EEXIST) {
        int old = semget(SEM_KEY, 0, 0666);
        if (old >= 0 && semctl(old, 0, IPC_RMID) < 0)
            perror("semctl (удаление старого набора)");
        semid = semget(SEM_KEY, 1, IPC_CREAT | 0666);
    }
    if (semid < 0) { perror("semget");
        cleanup_ipc();       // сегмент уже создан - уберём и его
        return 1;
    }

    union semun arg;
    arg.val = 1; // семафор открыт для входа одного процесса
    if (semctl(semid, 0, SETVAL, arg) < 0) {
        perror("semctl SETVAL");
        cleanup_ipc();
        return 1;
    }

    pid_t pids[1 + MAX_CONSUMERS];   // pids всех потомков (prod+cons)
    int   np = 0;                    // сколько уже запущено

    // производитель 
    pid_t pid = fork();
    if (pid < 0) {
        /* fork упал - дочерних процессов ещё нет, чистим IPC и выходим */
        perror("fork (producer)");
        cleanup_ipc();
        return 1;
    }
    if (pid == 0) producer();        /* в ребёнке: уйти в producer() */
    pids[np++] = pid;                /* в родителе: запомнить pid    */

    //  потребители (nc штук)
    for (int i = 0; i < nc; i++) {
        pid = fork();
        if (pid < 0) {
            /* если fork потребителя упал после старта производителя и, возможно,
             части потребителей: шлём SIGTERM, дожидаемся завершения, чистим ресурсы.*/
            perror("fork (consumer)");
            for (int j = 0; j < np; j++) kill(pids[j], SIGTERM);
            for (int j = 0; j < np; j++) waitpid(pids[j], NULL, 0);
            cleanup_ipc();
            return 1;
        }
        if (pid == 0) consumer(i);   /* id = i для логов */
        pids[np++] = pid;
    }

    /* Родитель ждёт всех потомков. Это гарантирует, что к моменту очистки
       IPC-ресурсов их никто уже не использует*/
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

    // очистка cleanup_ipc(): shmdt + shmctl(IPC_RMID) + semctl(IPC_RMID) 
    cleanup_ipc();
    return 0;
}

