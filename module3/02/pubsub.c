/*
 * Издатель — брокер — подписчик, одна очередь System V (ключ 0x42524B01).
 *   ./pubsub -b
 *   ./pubsub -p <тема>
 *   ./pubsub -s <тема> [тема...]
 * Тип 1 — команды брокеру, тип = pid — доставка подписчику.
 *   subscribe,<pid>,<тема>
 *   unsubscribe,<pid>,<тема>
 *   send,<pid>,<тема>\n<текст>
 * Списки клиентов ограничены константами ниже: для лабораторной этого достаточно.
 */

#define _DEFAULT_SOURCE

#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <time.h>
#include <unistd.h>

#define KEY 0x42524B01
#define MAX_TEXT 1024          // максимальный размер текста сообщения
#define MAX_SUB 128            // максимальное количество подписчиков
#define MAX_TOPIC_COUNT 16    // максимальное количество тем на одного подписчика
#define MAX_PUB 128            // максимальное количество издателей
#define MAX_TOPIC_LENGHT 64   // максимальная длина названия темы

// структура сообщения
struct msg {/* тип сообщения: 1 - управляющие команды для брокера,
            PID - данные для подписчика с соответствующим идентификатором*/
    long mtype;  
    char text[MAX_TEXT];     // текст сообщения
};

// структура для хранения информации о подписчике в памяти брокера
struct sub {
    pid_t pid; // PID процесса-подписчика
    int n;     // текущее количество тем, на которые он подписан
    char topic[MAX_TOPIC_COUNT][MAX_TOPIC_LENGHT]; // массив из строк с названиями тем
};

static volatile sig_atomic_t stop = 0;
static struct sub subs[MAX_SUB]; // массив из подписчиков, хранится в брокере
static int nsub;                 // текущее количество подписчиков
static pid_t pubs[MAX_PUB];      // массив из PID издателей
static int npub;                 // текущее количество издателей

// Обработчик сигнала, здесь signo - номер полученного сигнала
static void on_signal(int signo)
{
    (void)signo; // приведение к типу void, чтобы не было warning
    stop = 1;
}

// Настройка обработчиков сигналы через функцию sigaction()
static void set_signals(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof sa); // перед заполнением структуру обязательно нужно обнулить,
                  // иначе в полях sa_mask и sa_flags останется случайный мусор
    sa.sa_handler = on_signal; // привязываем нашу функцию on_signal к этой структуре
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
}

// Проверка, существует ли еще очередь сообщений
static int queue_ok(int q)
{
    struct msqid_ds ds;
    return msgctl(q, IPC_STAT, &ds) == 0;
}

// Обертка для отправки сообщений msgsnd
static int send_text(int q, long type, const char *text)
{
    struct msg m;
    size_t n = strlen(text) + 1; // +1 для передачи нулевого символа '\0'
    // защита: тип должен быть > 0, а размер не должен превышать буфер
    if (type <= 0 || n > MAX_TEXT) {
        errno = EINVAL;
        return -1;
    }
    m.mtype = type;
    memcpy(m.text, text, n); // копируем текст

    // отправляем сообщение, флаг 0 означает блокирующий вызов:
    // если очередь переполнена, процесс уснет, пока место не освободится.
    while (msgsnd(q, &m, n, 0) == -1) {
        // если вызов прерван сигналом (EINTR), но сигнал НЕ на завершение, пробуем снова
        if (errno == EINTR && !stop)
            continue;
        return -1;
    }
    return 0;
}

// Поиск индекса подписчика в массиве по его PID
static int find_sub(pid_t pid)
{
    int i;
    for (i = 0; i < nsub; i++) {
        // сравниваем PID текущего элемента массива с тем PID, который мы ищем
        if (subs[i].pid == pid)
            return i; 
    }
    return -1; // если подписчик с таким PID еще не регистрировался
}

// Проверка, подписан ли конкретный подписчик (по индексу i) на тему (topic)
static int has_topic(int i, const char *topic)
{
    int t;
    for (t = 0; t < subs[i].n; t++) {
        if (strcmp(subs[i].topic[t], topic) == 0)
            return 1;
    }
    return 0;
}

// Добавление издателя в список (чтобы потом послать ему SIGINT при завершении)
static void add_pub(pid_t pid)
{
    int i;
    for (i = 0; i < npub; i++) {
        if (pubs[i] == pid)
            return; // уже есть в списке
    }
    if (npub < MAX_PUB)
        pubs[npub++] = pid; // добавляем, если есть место
}

// Добавление подписки (привязка темы к конкретному PID)
static void add_sub(pid_t pid, const char *topic)
{
    int i = find_sub(pid); // ищем, есть ли уже такой подписчик
    if (i < 0) { // если нет - создаем новую запись
        if (nsub >= MAX_SUB) // защита от переполнения массива подписчиков
            return;
        i = nsub++;
        subs[i].pid = pid;
        subs[i].n = 0;
    } // если темы еще нет и лимит тем не исчерпан - добавляем:
    if (!has_topic(i, topic) && subs[i].n < MAX_TOPIC_COUNT)
        snprintf(subs[i].topic[subs[i].n++], MAX_TOPIC_LENGHT, "%s", topic);
}

// Удаление подписки на тему
static void del_sub(pid_t pid, const char *topic)
{
    int i = find_sub(pid);
    int t;
    if (i < 0) return;
    for (t = 0; t < subs[i].n; t++) {
        if (strcmp(subs[i].topic[t], topic) == 0) { 
           //subs[i].topic[t][0] = subs[i].topic[subs[i].n - 1][0];
            int last = --subs[i].n;
            if (t != last) { // копируем только если удаляем не последний элемент
                snprintf(subs[i].topic[t], MAX_TOPIC_LENGHT, "%s", subs[i].topic[last]);
        }
        break;
    } 
        // если у подписчика больше нет тем, удаляем его из общего массива
        if (subs[i].n == 0) {
            if (i != --nsub) { // Уменьшаем счетчик и проверяем: удаляем не последнего?
                subs[i] = subs[nsub]; // Копируем последнего подписчика на место удаленного
            }
        }
    }
}

// Главная функция разбора входящих сообщений (вызывается для каждого сообщения с mtype=1)
static void handle(int q, const char *text)
{
    char cmd[16], topic[MAX_TOPIC_LENGHT], copy[MAX_TEXT];
    long pid;
    int i;

    // копируем текст, чтобы не менять оригинал при парсинге
    snprintf(copy, sizeof copy, "%s", text);

    // парсинг строки формата "команда,pid,тема"
    if (sscanf(copy, "%15[^,],%ld,%63s", cmd, &pid, topic) != 3 || pid <= 1)
        return;

    // если получена команда subscribe
    if (strcmp(cmd, "subscribe") == 0 && !stop) {
        add_sub((pid_t)pid, topic);
        fprintf(stderr, "Подписчик %ld: %s\n", pid, topic);
        // если получена команда unsubscribe
    } else if (strcmp(cmd, "unsubscribe") == 0) {
        del_sub((pid_t)pid, topic);
        fprintf(stderr, "Отписка %ld: %s\n", pid, topic);
        // если получена команда send
    } else if (strcmp(cmd, "send") == 0) {
        add_pub((pid_t)pid);
        if (stop) return; /* если брокер получил сигнал завершения прямо сейчас, 
        он добавляет издателя в список (чтобы потом уведомить), 
        но отказывается рассылать его сообщение*/
        fprintf(stderr, "Публикация %ld, тема %s\n", pid, topic);
        for (i = 0; i < nsub; i++) {
            // перебираем всех подписчиков и ищем тех, кто подписан на эту тему
            if (has_topic(i, topic))
                //если подписан, отправляем сообщение в очередь
                send_text(q, subs[i].pid, text);
        }
    }
}

// Рассылка сигнала SIGINT всем известным клиентам (издателям и подписчикам)
static void notify_all(void)
{
    int i;
    for (i = 0; i < npub; i++)
        kill(pubs[i], SIGINT);
    for (i = 0; i < nsub; i++)
        kill(subs[i].pid, SIGINT);
}

// Режим брокера
static int broker(void)
{
    int q;
    struct msg m;
    time_t deadline;
    // настраиваем перехват Ctrl+C:
    set_signals(); 
    /* создаем очередь
    флаги IPC_CREAT | IPC_EXCL гарантируют, что если очередь
    уже есть, мы получим ошибку EEXIST */
    q = msgget((key_t)KEY, IPC_CREAT | IPC_EXCL | 0666);
    if (q == -1) {
        if (errno == EEXIST)
            fprintf(stderr, "Брокер уже запущен\n");
        else
            perror("msgget");
        return 1;
    }
    fprintf(stderr, "Брокер pid=%ld, id=%d\n", (long)getpid(), q);

    // основной цикл: читаем только команды (mtype=1)
    while (!stop) {
        // msgrcv блокируется(msgflg=0), пока не придет сообщение с типом 1
        ssize_t n = msgrcv(q, &m, MAX_TEXT, 1, 0);

        if (n < 0) {
            if (errno == EINTR) // прервано сигналом (Ctrl+C)
                continue; // другая ошибка
            break;
        }
        m.text[n < MAX_TEXT ? n : MAX_TEXT - 1] = '\0'; // защита от мусора
        handle(q, m.text);
    }

    // фаза завершения 1: рассылка сигналов
    fprintf(stderr, "Завершение брокера\n");
    notify_all(); // вызывает kill(pid, SIGINT) для каждого клиента (pubs и subs)
    
    // фаза завершения 2: дренаж очереди
    deadline = time(NULL) + 5; //даем клиентам 5 секунд
    for (;;) {
        struct msqid_ds ds;
        ssize_t n = msgrcv(q, &m, MAX_TEXT, 1, IPC_NOWAIT);

        if (n >= 0) {
            m.text[n < MAX_TEXT ? n : MAX_TEXT - 1] = '\0';
            handle(q, m.text);
            continue;
        }
        if (errno != ENOMSG)
            break;
            // получить информацию об очереди
        if (msgctl(q, IPC_STAT, &ds) == -1)
            break;

        // если количество сообщений в очереди стало 0 
        // (все клиенты успели отписаться), мы выходим досрочно 
        if (ds.msg_qnum == 0 || time(NULL) >= deadline)
            break;
        // спим 100 миллисекунд на каждой итерации
        nanosleep(&(struct timespec){0, 100000000L}, NULL);
    }

    // фаза завершения 3: уничтожение очереди
    msgctl(q, IPC_RMID, NULL); // `IPC_RMID` - удалить очередь,
    // при этом все ожидающие процессы получают ошибку EIDRM

    fprintf(stderr, "Очередь удалена\n");
    return 0;
}

// Неблокирующее чтение строки из stdin
/* 1 — строка прочитана, 0 — пока нет (timeout) или EOF, -1 - ошибка */
static int read_line(char *out, size_t cap, int *waiting)
{
    static char buf[2048]; // Статический буфер сохраняется между вызовами
    static size_t len = 0; // Текущая длина данных в буфере
    *waiting = 0;
    for (;;) {
         // Ищем символ новой строки в уже накопленных данных
        char *nl = memchr(buf, '\n', len);
        size_t n;

        // если нашли:
        if (nl) {
             // вычисляем длину строки (индекс \n минус начало)
            n = (size_t)(nl - buf);
            if (n >= cap) n = cap - 1;
            memcpy(out, buf, n); // копируем строку в out и добавляем \0
            out[n] = '\0';
            // убираем символ возврата каретки
            if (n > 0 && out[n - 1] == '\r')
                out[n - 1] = '\0';
            /* n - это количество байт, которые нужно выкинуть 
            (длина строки + 1 байт для самого \n):*/
            n = (size_t)(nl - buf) + 1;
            // Сдвигаем остаток буфера влево (если пользователь вставил несколько строк сразу)
            memmove(buf, buf + n, len - n);
            len -= n; //уменьшаем общую длину данных в буфере на количество выкинутых байт.
            return 1;
        }
         /* защита от переполнения: если строка длиннее 2048, старые данные стираются*/
        if (len == sizeof buf) len = 0;
            len = 0; 

        {   /* Используем poll для ожидания ввода с таймаутом 300 мс.
            Это позволяет нам просыпаться и проверять флаг stop (на случай Ctrl+C).
            */
            struct pollfd pfd = {.fd = STDIN_FILENO, .events = POLLIN};
            int rc = poll(&pfd, 1, 300);

            if (rc < 0) // ошибка
                /*если это EINTR (прерывание сигналом) и нет завершения, возвращаем -1,
                 иначе 0.*/
                return errno == EINTR && !stop ? -1 : 0;
            if (rc == 0) { // Прошло 300 мс, данных нет
                *waiting = 1; // ставим флаг waiting
                return 0; // 0 - данных пока нет
            }
            /*если poll вернул > 0, но событие не POLLIN - обрабатываем и выходим*/
            if (!(pfd.revents & POLLIN)) {
                if (len == 0) return 0;
                if (len >= cap) len = cap - 1;
                memcpy(out, buf, len);
                out[len] = '\0';
                len = 0;
                return 1;
            }
            {   //данные готовы, читаем:
                ssize_t got = read(STDIN_FILENO, buf + len, sizeof buf - len);
                if (got < 0) return errno == EINTR && !stop ? -1 : 0;
                if (got == 0) { 
                    if (len == 0) return 0;
                    if (len >= cap) len = cap - 1;
                    memcpy(out, buf, len);
                    out[len] = '\0';
                    len = 0;
                    return 1;
                }
                /* got > 0: прибавляем прочитанное количество к len и 
                   начинаем цикл for(;;) заново искать \n.*/
                len += (size_t)got;
            }
        }
    }
}

// Режим издателя
static int publisher(const char *topic)
{
    int q;
    set_signals(); // перехват Ctrl+C
    q = msgget((key_t)KEY, 0666); // подключение к существующей очереди
    // а если очереди нет:
    if (q == -1) {
        fprintf(stderr, "Нет брокера\n");
        return 1;
    }
    fprintf(stderr, "Издатель pid=%ld, тема %s\n", (long)getpid(), topic);

    while (!stop) {
        char line[MAX_TEXT], out[MAX_TEXT];
        int waiting = 0;
        int got;
        // проверяем, жив ли еще брокер
        if (!queue_ok(q)) {
            fprintf(stderr, "Очередь недоступна\n");
            return 0;
        }
        // чтение с таймаутом
        got = read_line(line, sizeof line, &waiting);
        if (got < 0) continue; // read_line вернула -1 => она была прервана сигналом
        if (got == 0) {
            if (waiting == 1) continue; // таймаут, просто крутимся дальше
            else break;
        }
        if (line[0] == '\0') continue; // пропускаем пустые строки
          // сообщение "send,<pid>,<тема>\n<текст>":
        snprintf(out, sizeof out, "send,%ld,%s\n%s", (long)getpid(), topic, line);
         // отправляем сообщение в очередь для брокера
        if (send_text(q, 1, out) == -1) {
            if (!queue_ok(q) || errno == EIDRM || errno == EINVAL)
                return 0;
            perror("msgsnd");
            return 1;
        }
    }
    return 0;
}

// вывод полученного сообщения на экран
static void show(const char *text)
{
    char copy[MAX_TEXT], topic[MAX_TOPIC_LENGHT];
    long pid;
    char *nl;

    snprintf(copy, sizeof copy, "%s", text);
    // отделяем заголовок (send,pid,topic) от полезной нагрузки (payload)
    nl = strchr(copy, '\n');
    if (nl) *nl++ = '\0';
    if (sscanf(copy, "send,%ld,%63s", &pid, topic) == 2) {
        printf("Получено сообщение:\n  тема: %s\n  издатель: %ld\n  содержимое: %s\n",
               topic, pid, nl && *nl ? nl : "");
    } else {
        printf("Получено сообщение:\n%s\n", text);
    }
    fflush(stdout); // сбрасываем буфер вывода
}

// Режим подписчика
static int subscriber(int count, char **topics)
{
    int q, i;
    struct msg m;

    set_signals();
    // подключаемся к очереди
    q = msgget((key_t)KEY, 0666);
    if (q == -1) {
        fprintf(stderr, "Нет брокера\n");
        return 1;
    }
    // отправляем команды подписки на все темы, указанные в аргументах
    for (i = 0; i < count && !stop; i++) {
        char cmd[MAX_TEXT];
        snprintf(cmd, sizeof cmd, "subscribe,%ld,%s", (long)getpid(), topics[i]);
        if (send_text(q, 1, cmd) == -1)
            return 1;
    }

    // Основной цикл: ждем сообщения ТОЛЬКО для себя (mtype = наш PID)
    while (!stop) {
        // извлекаем сообщение из очереди
        ssize_t n = msgrcv(q, &m, MAX_TEXT, (long)getpid(), 0);

        if (n < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "Очередь недоступна\n");
            return 0;
        }
        m.text[n < MAX_TEXT ? n : MAX_TEXT - 1] = '\0';
        show(m.text);
    }

    // если вышли из цикла по сигналу (stop == 1), пробуем отписаться
    for (i = 0; i < count && queue_ok(q); i++) {
        char cmd[MAX_TEXT];
        snprintf(cmd, sizeof cmd, "unsubscribe,%ld,%s", (long)getpid(), topics[i]);
        send_text(q, 1, cmd);
    }
    return 0;
}

int main(int argc, char **argv)
{   // проверяем аргументы командной строки и запускаем нужный режим
    if (argc == 2 && strcmp(argv[1], "-b") == 0)
        return broker(); // режим брокера

    if (argc == 3 && strcmp(argv[1], "-p") == 0)
        return publisher(argv[2]); // режим издателя (указывается тема)

    if (argc >= 3 && strcmp(argv[1], "-s") == 0)
        return subscriber(argc - 2, argv + 2); // режим подписчика (список тем)
        
    fprintf(stderr, "Использование: %s -b | -p <тема> | -s <тема>...\n", argv[0]);
    return 1;
}
