#include <stdio.h>      
#include <stdlib.h>     
#include <unistd.h>     
#include <sys/wait.h>   
#include <string.h>     
#include <fcntl.h>      
#include <sys/stat.h>   
#include <getopt.h>   
#include <signal.h>  

#define BLOCK_SIZE 1024  // Размер блока для передачи данных (1 КБ)

// Структура для передачи метаданных о файле
struct file_info {
    char filename[256];   // Имя исходного файла
    size_t filesize;      // Размер файла в байтах
};

int main(int argc, char *argv[]) {

    signal(SIGPIPE, SIG_IGN);

    char *fifo_name = NULL;  // Имя для именованного канала (из параметра -p)
    int use_fifo = 0;        // Флаг: 1 = используем FIFO, 0 = используем pipe

    // Парсинг флагов командной строки
    int opt;
    // getopt автоматически обрабатывает параметры типа -p имя_канала
    while ((opt = getopt(argc, argv, "p:")) != -1) {
        switch (opt) {
            case 'p':
                // optarg содержит аргумент (имя канала), находящийся после -p 
                fifo_name = optarg;
                use_fifo = 1;  // Включаем режим именованного канала
                break;
            default:
                // Неизвестный параметр
                fprintf(stderr, "Использование: %s [-p имя_канала] <файл1> [файл2] ...\n", argv[0]);
                return EXIT_FAILURE;
        }
    }
    
    // Проверка наличия файлов для обработки
    if (optind >= argc) {
        fprintf(stderr, "Ошибка: не указаны файлы для копирования\n");
        fprintf(stderr, "Использование: %s [-p имя_канала] <файл1> [файл2] ...\n", argv[0]);
        return EXIT_FAILURE;
    }

    /* Объявление переменных для каналов
      
     Для неименованного канала (pipe):
     - pipe_c2p[2] и pipe_p2c[2] - массивы файловых дескрипторов
     - [0] - конец для чтения, [1] - конец для записи
      
     Для именованного канала (FIFO):
     - fifo_c2p[256] и fifo_p2c[256] - строки с именами файлов
     - FIFO - специальные файлы на диске */

    int pipe_c2p[2];      // Неименованный канал: ребенок -> родитель
    int pipe_p2c[2];      // Неименованный канал: родитель -> ребенок
    char fifo_c2p[256];   // Имя FIFO файла: ребенок -> родитель
    char fifo_p2c[256];   // Имя FIFO файла: родитель -> ребенок

    
    // Создание каналов в зависимости от режима
    if (use_fifo) { // Режим именованного канала (FIFO)
        
        // Формируем имена для двух FIFO файлов
        snprintf(fifo_c2p, sizeof(fifo_c2p), "%s_c2p", fifo_name);
        snprintf(fifo_p2c, sizeof(fifo_p2c), "%s_p2c", fifo_name);
        
        // mkfifo создает специальный файл типа FIFO в файловой системе
        if (mkfifo(fifo_c2p, 0666) == -1) {   // Права 0666: чтение и запись для всех пользователей
            fprintf(stderr, "Ошибка создания FIFO %s: ", fifo_c2p);
            perror("");
            return EXIT_FAILURE;
        }
        if (mkfifo(fifo_p2c, 0666) == -1) {
            fprintf(stderr, "Ошибка создания FIFO %s: ", fifo_p2c);
            perror("");
            unlink(fifo_c2p); // Удаляем первый FIFO при ошибке создания второго
            return EXIT_FAILURE;
        }
        
        printf("Используются именованные каналы: %s, %s\n", fifo_c2p, fifo_p2c);
        
    } else { /* Режим неименованного (PIPE)
         pipe() создает канал в памяти и заполняет массив двумя дескрипторами:
         - pipe[0] - для чтения 
         - pipe[1] - для записи */

        if (pipe(pipe_c2p) == -1 || pipe(pipe_p2c) == -1) {
            perror("Ошибка создания pipe");
            return EXIT_FAILURE;
        }
        printf("Используются неименованные каналы (pipe)\n");
    }

    /* Создание дочернего процесса
      fork() клонирует текущий процесс:
      - В ребенке возвращает 0
      - В родителе возвращает PID ребенка (> 0)
      - При ошибке возвращает -1 */
    pid_t pid = fork();

    if (pid < 0) {
        perror("Ошибка fork");
        return EXIT_FAILURE;
    }

/*`````````````````````````````````````````````````````````````````````````*/
/*                         Дочерний процесс                                */
/*.........................................................................*/
    if (pid == 0) { 
        
        int fd_read, fd_write; // Файловые дескрипторы для чтения и записи
        
        if (use_fifo) { /* Открываем именованные каналы
             
             Ребенок открывает:
             1. fifo_p2c (родитель -> ребенок) для чтения
             2. fifo_c2p (ребенок -> родитель) для записи
             Родитель откроет в обратном порядке, чтобы избежать
             взаимной блокировки (deadlock).
             */

            fd_read = open(fifo_p2c, O_RDONLY);
            if (fd_read == -1) {
                perror("[Child] Ошибка открытия FIFO для чтения");
                exit(EXIT_FAILURE);
            }
            fd_write = open(fifo_c2p, O_WRONLY);
            if (fd_write == -1) {
                perror("[Child] Ошибка открытия FIFO для записи");
                close(fd_read);
                exit(EXIT_FAILURE);
            }
        } else { /* Закрываем ненужные концы неименованных каналов

              Ребенок будет:
              - Читать из pipe_p2c[0] (родитель пишет в pipe_p2c[1])
              - Писать в pipe_c2p[1] (родитель читает из pipe_c2p[0])
             
              Поэтому закрываем:
              - pipe_c2p[0] (ребенок не читает из канала c2p)
              - pipe_p2c[1] (ребенок не пишет в канал p2c)
             */
            close(pipe_c2p[0]);
            close(pipe_p2c[1]);
            fd_read = pipe_p2c[0];
            fd_write = pipe_c2p[1];
        }

        printf("[Child] Запущен, жду задания...\n");

        // Цикл обработки файлов

        while (1) {
            /*дочерний процесс помещает в канал сообщение 
            "READY" о готовности к приему данных*/
            const char *ready = "READY";
            // Здесь: 1)
            write(fd_write, ready, strlen(ready));

            /*чтение метаданных о файле*/
            struct file_info info;
            ssize_t n = read(fd_read, &info, sizeof(info));
            
            /*проверка конца файлов (EOF) (После передачи всех файлов
            родительский процесс уведомляет дочерний о завершении работы)
            read() возвращает 0, когда канал закрыт со стороны записи
            Это сигнал от родителя: "Все файлы переданы, завершайся"*/
            if (n == 0) {
                printf("[Child] Канал закрыт, все файлы обработаны.\n");
                break;
            }
            
            /* проверка корректности полученных данных
             * Если получили не полный размер структуры, значит произошла ошибка*/
            if (n != sizeof(info)) {
                fprintf(stderr, "[Child] Ошибка чтения метаданных (получено %zd байт, ожидалось %zu)\n", 
                        n, sizeof(info));
                break;
            }

            printf("[Child] Задание: %s (%zu байт)\n", info.filename, info.filesize);

            /* формирование имени нового файла*/
            char new_filename[512];
            snprintf(new_filename, sizeof(new_filename), "%s.copy", info.filename);

            /* создание нового файла*/
            int out_fd = open(new_filename, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (out_fd == -1) {
                fprintf(stderr, "[Child] Ошибка создания файла '%s': ", new_filename);
                perror("");
                break;
            }

            /* чтение данных блоками и запись в файл*/
            char buf[BLOCK_SIZE];
            size_t bytes_remaining = info.filesize;
            size_t total_read = 0;

            while (bytes_remaining > 0) {
                /* Вычисляем, сколько байтов читать в этом блоке
                Если осталось меньше BLOCK_SIZE, читаем только остаток
                Это защищает от чтения "мусора" из следующего сообщения */
                size_t to_read = (bytes_remaining < BLOCK_SIZE) ? bytes_remaining : BLOCK_SIZE;
                n = read(fd_read, buf, to_read);
                
                if (n <= 0) {
                    fprintf(stderr, "[Child] Ошибка чтения данных из канала\n");
                    break;
                }

                /* Записываем прочитанные байты в файл
                 Пишем ровно n байт, а не BLOCK_SIZE, чтобы не записать мусор*/
                write(out_fd, buf, n);
                bytes_remaining -= n;
                total_read += n;
            }

            /* закрытие файла */
            close(out_fd);
            printf("[Child] Создан файл %s (%zu байт)\n", new_filename, total_read);
            
            // возвращаемся в начало цикла для обработки следующего файла
        }

        /* закрытие каналов перед завершением */
        close(fd_read);
        close(fd_write);
        
        if (use_fifo) { /* удаление FIFO файлов
        unlink удаляет файл из файловой системы */
            unlink(fifo_c2p);
            unlink(fifo_p2c);
        }
        
        exit(EXIT_SUCCESS);

    } else {

/*`````````````````````````````````````````````````````````````````````````*/
/*                         Родительский процесс                            */
/*.........................................................................*/
        
        int fd_read, fd_write;  // Файловые дескрипторы для чтения и записи
        
        if (use_fifo) {/* Открываем именованные каналы
             Родитель открывает FIFO в порядке, противоположном ребенку:
             1. fifo_p2c (родитель -> ребенок) для записи
             2. fifo_c2p (ребенок -> родитель) для чтения

             Ребенок открыл:
             1. fifo_p2c для чтения
             2. fifo_c2p для записи
             Это гарантирует, что open() не заблокируется навсегда*/

            fd_write = open(fifo_p2c, O_WRONLY);
            if (fd_write == -1) {
                perror("[Parent] Ошибка открытия FIFO для записи");
                exit(EXIT_FAILURE);
            }
            fd_read = open(fifo_c2p, O_RDONLY);
            if (fd_read == -1) {
                perror("[Parent] Ошибка открытия FIFO для чтения");
                close(fd_write);
                exit(EXIT_FAILURE);
            }
        } else {/* Закрываем ненужные концы неименованных каналов
              Родитель будет:
              - Читать из pipe_c2p[0] (ребенок пишет в pipe_c2p[1])
              - Писать в pipe_p2c[1] (ребенок читает из pipe_p2c[0])
             Поэтому закрываем:
              - pipe_c2p[1] (родитель не пишет в канал c2p)
              - pipe_p2c[0] (родитель не читает из канала p2c)*/

            close(pipe_c2p[1]);
            close(pipe_p2c[0]);
            fd_read = pipe_c2p[0];
            fd_write = pipe_p2c[1];
        }

        printf("[Parent] Запущен, обрабатываю %d файл(ов)...\n", argc - optind);

        /* Цикл обработки аргументом командной строки */
        for (int i = optind; i < argc; i++) {
            /*открытие исходного файла */
            int in_fd = open(argv[i], O_RDONLY);
            
            /*проверка существования файла*/
            if (in_fd == -1) {
                fprintf(stderr, "[Parent] Файл '%s' не существует или недоступен: ", argv[i]);
                perror("");
                continue;  // переходим к следующему файлу
            }

            /* получение размера файла
             fstat заполняет структуру stat информацией о файле*/
            struct stat st;
            if (fstat(in_fd, &st) == -1) {
                fprintf(stderr, "[Parent] Ошибка получения информации о файле '%s': ", argv[i]);
                perror("");
                close(in_fd);
                continue;
            }

            /* Ожидание сигнала готовности ("READY") от ребенка
            read() заблокирует родителя до тех пор, пока ребенок не отправит "READY"*/
            char ready_buf[10];
            ssize_t n = read(fd_read, ready_buf, sizeof(ready_buf) - 1);
            if (n <= 0) {
                fprintf(stderr, "[Parent] Ребенок не готов или канал закрыт\n");
                close(in_fd);
                break;
            }

            /*отправка метаданных о файле*/
            struct file_info info;
            strncpy(info.filename, argv[i], sizeof(info.filename) - 1);
            info.filename[sizeof(info.filename) - 1] = '\0';  // гарантируем конец строки
            info.filesize = st.st_size;

            write(fd_write, &info, sizeof(info));
            printf("[Parent] Передаю: %s (%zu байт)\n", info.filename, info.filesize);

            /*передача содержимого файла блоками*/
            char buf[BLOCK_SIZE];
            size_t bytes_remaining = st.st_size;
            
            while (bytes_remaining > 0) {
                /* Читаем блок из исходного файла
                   n содержит фактическое количество прочитанных байт */
                n = read(in_fd, buf, BLOCK_SIZE);
                if (n <= 0) break;

                /* Отправляем блок в канал ребенку
                   Пишем ровно n байт*/
                write(fd_write, buf, n);
                bytes_remaining -= n;
            }

            /*закрытие исходного файла*/
            close(in_fd);
            printf("[Parent] Файл %s передан\n", argv[i]);
        }

        //уведомление ребенка о завершении
    
         /* Закрываем write-конец канала
         Ребенок получит EOF (n == 0) и поймет, что нужно завершаться */
        close(fd_write);
        close(fd_read);

        /* ожидание завершения дочернего процесса
           wait(NULL) блокирует родителя до завершения ребенка*/
        wait(NULL);
        printf("[Parent] Все файлы обработаны. Завершение.\n");
        
        if (use_fifo) {
            /* попытка удаления FIFO файлов на случай,
               если ребенок не успел их удалить*/
            unlink(fifo_c2p);
            unlink(fifo_p2c);
        }
    }
    return EXIT_SUCCESS;
}