#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stddef.h>          
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/random.h>      
#include <netinet/in.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>

#define CHAT_PORT        8888       // UDP-порт
#define DEFAULT_BCAST    "255.255.255.255"
#define MAX_NAME         32         // имя отправителя
#define MAX_TEXT         1024       // тело сообщения (размер позволяет дейтаграмме уйти одним кадром без IP-фрагментации)
#define MAGIC            0x43484154u   // "CHAT" - фильтр чужих пакетов

#define MAX_PEERS        32            // максимум участников в таблице
#define PING_INTERVAL_S  5             // как часто шлём heartbeat
#define PEER_TIMEOUT_S   15            // через сколько считаем «упал»
#define BCAST_SEND_COUNT 3             // сколько раз шлём JOIN/LEAVE
#define BCAST_RESEND_US  30000         // пауза между дублями (30 мс)

// Типы пакетов 
#define TYPE_JOIN   0x4Au   // 'J' - клиент появился
#define TYPE_LEAVE  0x4Cu   // 'L' - клиент уходит
#define TYPE_CHAT   0x4Du   // 'M' - обычное сообщение
#define TYPE_PING   0x50u   // 'P' - heartbeat

// Формат пакета (все числовые поля - в сетевом порядке байт)  
typedef struct {
    uint32_t magic;                // MAGIC (для отсева мусора)
    uint32_t sender_id;            // уникальный ID отправителя
    uint32_t seq;                  // счётчик
    uint32_t type;                 // TYPE_JOIN / LEAVE / CHAT / PING
    char sender_name[MAX_NAME];    // имя отправителя
    char text[MAX_TEXT];           // тело сообщения
} Packet;

// Размер должен быть стабильным, иначе разные сборки не поймут друг друга
// 4×4 (4 uint32_t) + 32 (sender_name) + 1024 (text) = 1072
_Static_assert(sizeof(Packet) == 1072, "Packet layout changed");

// Глобальное состояние
static volatile sig_atomic_t g_stop = 0;    // запрос на остановку
static int g_sock = -1;                     // дескриптор UDP-сокета
static struct sockaddr_in g_bcast;          // адрес для отправки
static uint32_t g_my_id;                    // уникальный ID клиента
static char g_my_name[MAX_NAME];            // имя отправителя
static char g_my_ip[INET_ADDRSTRLEN] = "?"; // строковое представление собственного IP
static uint32_t g_seq = 0;                  // счётчик отправленных пакетов

// Таблица известных участников
typedef struct {
    int in_use;             // флаг занятости слота в таблице
    uint32_t id;            // уникальный ID участника
    char name[MAX_NAME];    // имя отправителя из последнего пакета
    time_t last_seen;       // время отправления последнего пакета от этого участника
} Peer;

// таблица известных участников (изначально пустая)
static Peer g_peers[MAX_PEERS];

// Обработчик сигналов: просто просим главный цикл корректно выйти  
static void on_signal(int sig) {
    (void)sig;
    g_stop = 1;
}

// Заменяет управляющие символы (кроме \t) на '?', чтобы чужой текст не мог
// исполнить escape-последовательности и испортить терминал
static void sanitize(char *s) {
    for (; *s; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '\t') continue;
        if (c < 0x20 || c == 0x7F) *s = '?';
    }
}

// Определяем собственный IP через getifaddrs()
// Приоритет: не-loopback IPv4-интерфейс в состоянии UP, не link-local.
// Если подходящего нет - берём loopback. Если getifaddrs() не сработал -
// fallback через connect() на временном сокете.
static void detect_my_ip(void) {
    struct ifaddrs *ifap = NULL;
    if (getifaddrs(&ifap) == 0) {
        struct ifaddrs *best = NULL;
        struct ifaddrs *lo   = NULL;
        // Проходим по всему односвязному списку сетевых интерфейсов, полученному от getifaddrs()
        for (struct ifaddrs *ifa = ifap; ifa; ifa = ifa->ifa_next) {
            if (!ifa->ifa_addr) continue;                       // интерфейс без адреса
            if (ifa->ifa_addr->sa_family != AF_INET) continue;  // только IPv4
            if (!(ifa->ifa_flags & IFF_UP)) continue;           // интерфейс должен быть включён

            // Приводим универсальный указатель sockaddr* к структуре IPv4-адреса sockaddr_in*
            struct sockaddr_in *sin = (struct sockaddr_in *)ifa->ifa_addr;

            // loopback запоминаем отдельно - только как fallback
            if (ifa->ifa_flags & IFF_LOOPBACK) {
                if (!lo) lo = ifa;
                continue;
            }

            // пропускаем link-local 169.254.0.0/16 - для broadcast не годится
            uint32_t addr = ntohl(sin->sin_addr.s_addr);
            if ((addr & 0xFFFF0000u) == 0xA9FE0000u) continue;

            // предпочитаем первый подходящий не-loopback интерфейс
            if (!best) best = ifa;
        }

        struct ifaddrs *pick = best ? best : lo;
        if (pick) {
            struct sockaddr_in *sin = (struct sockaddr_in *)pick->ifa_addr;
            inet_ntop(AF_INET, &sin->sin_addr, g_my_ip, sizeof(g_my_ip));
        }
        freeifaddrs(ifap);
    }

    // Fallback: connect() на временном сокете, с SO_BROADCAST.
    // Нужно на редких системах, где getifaddrs() не сработал.
    if (strcmp(g_my_ip, "?") == 0) {
        // создаём обычный UDP-сокет с разрешением на широковещательную рассылку
        int s = socket(AF_INET, SOCK_DGRAM, 0);
        if (s >= 0) {
            int yes = 1;
            setsockopt(s, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));

            /* connect не устанавливает реальное соединение по сети, а просто заставляет 
            ядро заглянуть в таблицу маршрутизации и решить, через какой локальный 
            интерфейс и решить, с какого исходящего IP он бы отправил пакет на адрес g_bcast*/
            if (connect(s, (struct sockaddr *)&g_bcast, sizeof(g_bcast)) == 0) {
                struct sockaddr_in addr;
                socklen_t alen = sizeof(addr);

                /*запрашивает у ядра локальный IPv4-адрес, привязанный к сокету s, проверяет, что адрес
                действительно выбран (не 0.0.0.0), и преобразует его из двоичного формата в читаемую строку*/
                if (getsockname(s, (struct sockaddr *)&addr, &alen) == 0 && addr.sin_addr.s_addr != 0) {
                    inet_ntop(AF_INET, &addr.sin_addr, g_my_ip, sizeof(g_my_ip));
                }
            }
            close(s);
        }
    }
}

// Таблица участников  
static Peer *peer_find(uint32_t id) {
    for (int i = 0; i < MAX_PEERS; i++)
        if (g_peers[i].in_use && g_peers[i].id == id)
            return &g_peers[i];
    return NULL;
}

// Регистрирует peer или обновляет last_seen. Возвращает 1, если новый.
static int peer_register(uint32_t id, const char *name) {
    if (id == g_my_id) return 0;   // себя не добавляем
    Peer *p = peer_find(id);
    if (p) { // пир уже есть
        p->last_seen = time(NULL); // обновление времени последнего пакета
        // условие обновления имени
        if (name && name[0] && strcmp(p->name, name) != 0)
            snprintf(p->name, sizeof(p->name), "%s", name);
        return 0;
    } //пира нет, ищем свободный слот
    for (int i = 0; i < MAX_PEERS; i++) {
        if (!g_peers[i].in_use) {
            g_peers[i].in_use = 1;
            g_peers[i].id = id;
            snprintf(g_peers[i].name, sizeof(g_peers[i].name), "%s",
                    // защита от NULL и пустой строки
                     (name && name[0]) ? name : "?");
            g_peers[i].last_seen = time(NULL);
            return 1;
        }
    }
    return 0;   // таблица переполнена
}

// Удаляет peer. Возвращает 1, если он там был
static int peer_remove(uint32_t id) {
    for (int i = 0; i < MAX_PEERS; i++) {
        if (g_peers[i].in_use && g_peers[i].id == id) {
            g_peers[i].in_use = 0; // слот помечаем свободным
            return 1;
        }
    }
    return 0;
}

// Удаляет «зависших» участников (kill -9, обрыв сети)
static void peer_check_timeouts(void) {
    time_t now = time(NULL);
    for (int i = 0; i < MAX_PEERS; i++) {
        // пропускаем свободный слот
        if (!g_peers[i].in_use) continue;
        if (now - g_peers[i].last_seen > PEER_TIMEOUT_S) {
            printf("*** %s has left (timeout) ***\n", g_peers[i].name);
            fflush(stdout);
            g_peers[i].in_use = 0;
        }
    }
}

// Отправка пакета (broadcast)  
static void send_packet(uint32_t type, const char *text) {
    Packet pkt;
    memset(&pkt, 0, sizeof(pkt));        // обнуляем стек чтобы не было мусора в полях
    pkt.magic     = htonl(MAGIC);        // сетевой порядок байт для всех uint32_
    pkt.sender_id = htonl(g_my_id);
    pkt.seq       = htonl(++g_seq);
    pkt.type      = htonl(type);
    snprintf(pkt.sender_name, sizeof(pkt.sender_name), "%s", g_my_name);
    if (text) snprintf(pkt.text, sizeof(pkt.text), "%s", text);

    ssize_t n = sendto(g_sock, &pkt, sizeof(pkt), 0,
                       (struct sockaddr *)&g_bcast, sizeof(g_bcast));
    if (n < 0) perror("sendto");
}

//   Обработка пришедшего пакета  
// MAGIC - sender_id - терминация/sanitize - регистрация пира - switch
static void handle_packet(Packet *pkt, const struct sockaddr_in *from) {
    // Фильтрация чужих пакетов (не от нашего приложения)
    if (ntohl(pkt->magic) != MAGIC) return;

    uint32_t sender = ntohl(pkt->sender_id);
    uint32_t type   = ntohl(pkt->type);
    if (sender == g_my_id) return;   // игнорируем свои broadcast'ы

    //'\0'-терминация
    pkt->sender_name[MAX_NAME - 1] = '\0';
    pkt->text[MAX_TEXT - 1]        = '\0';
    // защита от ANSI-escape и подделки вывода
    sanitize(pkt->sender_name);
    sanitize(pkt->text);

    // реальный IP отправителя (не то, что он о себе заявил)
    char from_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &from->sin_addr, from_ip, sizeof(from_ip));

    // регистрируем peer или обновляем время отправки последнего пакета
    int is_new = peer_register(sender, pkt->sender_name);

    switch (type) {
        case TYPE_JOIN: // пир явно сообщил о входе
            if (is_new) {  // печатаем только на первом JOIN (их 3 подряд)
                printf("*** %s (%s) has joined ***\n", pkt->sender_name, from_ip);
                // Отвечаем broadcast'ом PING, чтобы новичок узнал о нас
                // немедленно, не дожидаясь очередного периодического PING
                send_packet(TYPE_PING, NULL);
            }
            break;
        case TYPE_LEAVE:  // пир явно сообщил об уходе
            // дедупликация: 3 LEAVE подряд -> печатаем один раз
            if (peer_remove(sender))  // 1 = пир был в таблице и удалён
                printf("*** %s (%s) has left ***\n", pkt->sender_name, from_ip);
            break;
        case TYPE_CHAT:  // обычное сообщение чата
            if (is_new)  // страховка от потерянного JOIN
                printf("*** %s (%s) has joined ***\n", pkt->sender_name, from_ip);
            printf("%s (%s): %s\n", pkt->sender_name, from_ip, pkt->text);
            break;
        case TYPE_PING:  // heartbeat от пира
            if (is_new) /* PING от незнакомого - значит, мы запустились позже (или
                           его JOIN потерялся)-> печатаем «is online», чтобы 
                           пользователь знал: в сети есть ещё участник */
                printf("*** %s (%s) is online ***\n", pkt->sender_name, from_ip);
            break;
        default:
            break;
    }
    fflush(stdout); // сброс буфера
}

//   Создание и настройка UDP-сокета  
static void setup_socket(const char *broadcast_ip) {
    g_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (g_sock < 0) { perror("socket"); exit(EXIT_FAILURE); }

    int yes = 1;

    if (setsockopt(g_sock, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes)) < 0) {
        perror("setsockopt SO_BROADCAST"); exit(EXIT_FAILURE);
    }

    if (setsockopt(g_sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) {
        perror("setsockopt SO_REUSEADDR"); exit(EXIT_FAILURE);
    }

    struct sockaddr_in local;
    memset(&local, 0, sizeof(local));
    local.sin_family      = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    local.sin_port        = htons(CHAT_PORT);
    // bind к INADDR_ANY: принимать пакеты на всех интерфейсах
    if (bind(g_sock, (struct sockaddr *)&local, sizeof(local)) < 0) {
        perror("bind"); exit(EXIT_FAILURE);
    }

    // адрес получателя для send_packet (из argv[2] или DEFAULT_BCAST)
    memset(&g_bcast, 0, sizeof(g_bcast));
    g_bcast.sin_family = AF_INET;
    g_bcast.sin_port   = htons(CHAT_PORT);
    if (inet_pton(AF_INET, broadcast_ip, &g_bcast.sin_addr) != 1) {
        fprintf(stderr, "invalid broadcast address: %s\n", broadcast_ip);
        exit(EXIT_FAILURE);
    }
}

//   main  
int main(int argc, char *argv[]) {

    setvbuf(stdin,  NULL, _IONBF, 0); // чтобы select() видел готовность ядра, а не буфера glibc
    setvbuf(stdout, NULL, _IOLBF, 0); // чтобы сообщения появлялись сразу

    // argv[1] → g_my_name - имя, или "user_<pid>" если не задано
    // argv[2] → bcast_ip - broadcast-адрес, или "255.255.255.255"
    if (argc > 1) snprintf(g_my_name, sizeof(g_my_name), "%s", argv[1]);
    else snprintf(g_my_name, sizeof(g_my_name), "user_%d", getpid());
    const char *bcast_ip = (argc > 2) ? argv[2] : DEFAULT_BCAST;

    // Уникальный ID через getrandom (исключает коллизии между ВМ)
    uint32_t rnd = 0;
    if (getrandom(&rnd, sizeof(rnd), 0) != (ssize_t)sizeof(rnd)) {
        // fallback: время + pid (менее надёжно, но хоть что-то).
        rnd = (uint32_t)time(NULL) * 2654435761u ^ (uint32_t)getpid();
    }
    g_my_id = rnd ? rnd : 1u;   // 0 не используем как пустой

    // Сигналы 
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP,  &sa, NULL);   // закрытие терминала
    sigaction(SIGQUIT, &sa, NULL);   // Ctrl+\
    // SIGPIPE игнорируем для безопасности: для UDP он не генерится,
    // но если код адаптируют под TCP - пригодится.
    signal(SIGPIPE, SIG_IGN);

    //  Сокет 
    setup_socket(bcast_ip);
    detect_my_ip();   // заполнить g_my_ip для эха

    //  Приветствие 
    printf("  UDP Broadcast Chat  \n");
    printf("Name      : %s\n", g_my_name);
    printf("ID        : 0x%08X\n", g_my_id);
    printf("My IP     : %s\n", g_my_ip);
    printf("Port      : %d\n", CHAT_PORT);
    printf("Broadcast : %s\n", bcast_ip);
    printf("Commands  : /peers  /quit\n");
    printf("Type a message and press Enter. Ctrl+C to quit.\n\n");
    fflush(stdout);

    // Broadcast JOIN (3 раза - UDP может потерять) 
    for (int i = 0; i < BCAST_SEND_COUNT; i++) {
        send_packet(TYPE_JOIN, NULL);
        if (i < BCAST_SEND_COUNT - 1) usleep(BCAST_RESEND_US);
    }

    // Главный цикл: select(stdin, socket) с таймаутом для heartbeat
    time_t last_ping  = time(NULL);
    time_t last_check = time(NULL);

    while (!g_stop) {
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(STDIN_FILENO, &rfds);
        FD_SET(g_sock,       &rfds);
        int maxfd = (g_sock > STDIN_FILENO) ? g_sock : STDIN_FILENO;

        // Таймаут нужен, чтобы просыпаться для PING/таймаутов даже без
        // входящих пакетов и ввода. 200 мс - компромисс между отзывчивостью
        // и CPU.
        struct timeval tv = { 0, 200000 };
        int r = select(maxfd + 1, &rfds, NULL, NULL, &tv);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("select");
            break;
        }

        // Периодические задачи (не зависят от r).
        time_t now = time(NULL);
        if (now - last_ping >= PING_INTERVAL_S) {
            send_packet(TYPE_PING, NULL);
            last_ping = now;
        }
        if (now - last_check >= 1) {
            peer_check_timeouts();
            last_check = now;
        }

        if (r == 0) continue;        // таймаут, событий нет

        //  Пришёл UDP-пакет?
        if (FD_ISSET(g_sock, &rfds)) {
            Packet pkt;
            memset(&pkt, 0, sizeof(pkt));     // защита от мусора со стека
            struct sockaddr_in from;
            socklen_t fromlen = sizeof(from);

            ssize_t n = recvfrom(g_sock, &pkt, sizeof(pkt), 0,
                                 (struct sockaddr *)&from, &fromlen);
            if (n < 0) {
                if (errno != EINTR) perror("recvfrom");
            } else if (n < (ssize_t)sizeof(pkt)) {
                // Короткий пакет - не наша реализация / обрезан.
                // Не разбираем, чтобы не читать стековый мусор.
                fprintf(stderr, "warning: short packet (%zd bytes), ignored\n", n);
            } else {
                handle_packet(&pkt, &from);
            }
        }

        // Пользователь что-то напечатал? 
        if (FD_ISSET(STDIN_FILENO, &rfds)) {
            char line[MAX_TEXT];
            if (!fgets(line, sizeof(line), stdin)) break;   // EOF

            size_t len = strlen(line);
            while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r'))
                line[--len] = '\0';
            if (len == 0) continue;      // пустые строки не шлём

            // Команда /quit - корректный выход с отправкой LEAVE.
            if (strcmp(line, "/quit") == 0) break;

            // Команда /peers - показать список участников.
            if (strcmp(line, "/peers") == 0) {
                printf("--- peers ---\n");
                int cnt = 0;
                for (int i = 0; i < MAX_PEERS; i++) {
                    if (g_peers[i].in_use) {
                        long age = (long)(time(NULL) - g_peers[i].last_seen);
                        printf("  %-16s 0x%08X  (%lds ago)\n",
                               g_peers[i].name, g_peers[i].id, age);
                        cnt++;
                    }
                }
                if (cnt == 0) printf("  (none)\n");
                printf("--- end ---\n");
                fflush(stdout);
                continue;
            }

            // Обычное сообщение.
            send_packet(TYPE_CHAT, line);

            // Локальное эхо в том же формате, что и приём:
            // name (ip): text. Свои пакеты мы фильтруем по sender_id,
            // поэтому без эха пользователь не увидит, что он отправил.
            printf("%s (%s): %s\n", g_my_name, g_my_ip, line);
            fflush(stdout);
        }
    }

    // Корректное завершение: broadcast LEAVE (3 раза)
    printf("\n[leaving chat...]\n");
    for (int i = 0; i < BCAST_SEND_COUNT; i++) {
        send_packet(TYPE_LEAVE, NULL);
        if (i < BCAST_SEND_COUNT - 1) usleep(BCAST_RESEND_US);
    }

    // Небольшая пауза перед close: sendto отдаёт пакет ядру асинхронно,
    // close не отменяет уже поставленные в очередь датаграммы, но пауза
    // - безобидная страховка от немедленного exit().
    usleep(50000);

    close(g_sock);
    return 0;
}