#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stddef.h>          /* offsetof */
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/random.h>      /* getrandom */
#include <netinet/in.h>
#include <arpa/inet.h>


#define CHAT_PORT        8888
#define DEFAULT_BCAST    "255.255.255.255"
#define MAX_NAME         32
#define MAX_TEXT         1024
#define MAGIC            0x43484154u   /* "CHAT" — фильтр чужих пакетов */

#define MAX_PEERS        32            /* максимум участников в таблице */
#define PING_INTERVAL_S  5             /* как часто шлём heartbeat       */
#define PEER_TIMEOUT_S   15            /* через сколько считаем «упал»   */
#define BCAST_SEND_COUNT 3             /* сколько раз шлём JOIN/LEAVE    */
#define BCAST_RESEND_US  30000         /* пауза между дублями (30 мс)    */

/* Типы пакетов (в uint32_t — чтобы htonl работал единообразно) */
#define TYPE_JOIN   0x4Au   /* 'J' — клиент появился        */
#define TYPE_LEAVE  0x4Cu   /* 'L' — клиент уходит          */
#define TYPE_CHAT   0x4Du   /* 'M' — обычное сообщение      */
#define TYPE_PING   0x50u   /* 'P' — heartbeat              */


typedef struct {
    uint32_t magic;                /* MAGIC (для отсева мусора)              */
    uint32_t sender_id;            /* уникальный ID отправителя              */
    uint32_t seq;                  /* монотонный счётчик (для отладки/потерь)*/
    uint32_t type;                 /* TYPE_JOIN / LEAVE / CHAT / PING        */
    char     sender_name[MAX_NAME];
    char     text[MAX_TEXT];
} Packet;


_Static_assert(sizeof(Packet) == 1072, "Packet layout changed");


static volatile sig_atomic_t g_stop = 0;
static int                   g_sock = -1;
static struct sockaddr_in    g_bcast;
static uint32_t              g_my_id;
static char                  g_my_name[MAX_NAME];
static char                  g_my_ip[INET_ADDRSTRLEN] = "?";
static uint32_t              g_seq = 0;


typedef struct {
    int      in_use;
    uint32_t id;
    char     name[MAX_NAME];
    time_t   last_seen;
} Peer;
static Peer g_peers[MAX_PEERS];


static void on_signal(int sig) {
    (void)sig;
    g_stop = 1;
}


static void sanitize(char *s) {
    for (; *s; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '\t') continue;
        if (c < 0x20 || c == 0x7F) *s = '?';
    }
}


static void detect_my_ip(void) {
    int s = socket(AF_INET, SOCK_DGRAM, 0);
    if (s < 0) return;
    if (connect(s, (struct sockaddr *)&g_bcast, sizeof(g_bcast)) == 0) {
        struct sockaddr_in addr;
        socklen_t alen = sizeof(addr);
        if (getsockname(s, (struct sockaddr *)&addr, &alen) == 0)
            inet_ntop(AF_INET, &addr.sin_addr, g_my_ip, sizeof(g_my_ip));
    }
    close(s);
}


static Peer *peer_find(uint32_t id) {
    for (int i = 0; i < MAX_PEERS; i++)
        if (g_peers[i].in_use && g_peers[i].id == id)
            return &g_peers[i];
    return NULL;
}


static int peer_register(uint32_t id, const char *name) {
    if (id == g_my_id) return 0;   /* себя не добавляем */
    Peer *p = peer_find(id);
    if (p) {
        p->last_seen = time(NULL);
        if (name && name[0] && strcmp(p->name, name) != 0)
            snprintf(p->name, sizeof(p->name), "%s", name);
        return 0;
    }
    for (int i = 0; i < MAX_PEERS; i++) {
        if (!g_peers[i].in_use) {
            g_peers[i].in_use = 1;
            g_peers[i].id = id;
            snprintf(g_peers[i].name, sizeof(g_peers[i].name), "%s",
                     (name && name[0]) ? name : "?");
            g_peers[i].last_seen = time(NULL);
            return 1;
        }
    }
    return 0;   
}


static int peer_remove(uint32_t id) {
    for (int i = 0; i < MAX_PEERS; i++) {
        if (g_peers[i].in_use && g_peers[i].id == id) {
            g_peers[i].in_use = 0;
            return 1;
        }
    }
    return 0;
}


static void peer_check_timeouts(void) {
    time_t now = time(NULL);
    for (int i = 0; i < MAX_PEERS; i++) {
        if (!g_peers[i].in_use) continue;
        if (now - g_peers[i].last_seen > PEER_TIMEOUT_S) {
            printf("*** %s has left (timeout) ***\n", g_peers[i].name);
            fflush(stdout);
            g_peers[i].in_use = 0;
        }
    }
}


static void send_packet(uint32_t type, const char *text) {
    Packet pkt;
    memset(&pkt, 0, sizeof(pkt));                
    pkt.magic     = htonl(MAGIC);
    pkt.sender_id = htonl(g_my_id);
    pkt.seq       = htonl(++g_seq);
    pkt.type      = htonl(type);
    snprintf(pkt.sender_name, sizeof(pkt.sender_name), "%s", g_my_name);
    if (text) snprintf(pkt.text, sizeof(pkt.text), "%s", text);

    ssize_t n = sendto(g_sock, &pkt, sizeof(pkt), 0,
                       (struct sockaddr *)&g_bcast, sizeof(g_bcast));
    if (n < 0) perror("sendto");
}


static void handle_packet(Packet *pkt, const struct sockaddr_in *from) {
    
    if (ntohl(pkt->magic) != MAGIC) return;

    uint32_t sender = ntohl(pkt->sender_id);
    uint32_t type   = ntohl(pkt->type);
    if (sender == g_my_id) return;              


    pkt->sender_name[MAX_NAME - 1] = '\0';
    pkt->text[MAX_TEXT - 1]        = '\0';
    sanitize(pkt->sender_name);
    sanitize(pkt->text);

    char from_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &from->sin_addr, from_ip, sizeof(from_ip));

    int is_new = peer_register(sender, pkt->sender_name);

    switch (type) {
        case TYPE_JOIN:
            if (is_new) {
                printf("*** %s (%s) has joined ***\n", pkt->sender_name, from_ip);
               
                send_packet(TYPE_PING, NULL);
            }
            break;
        case TYPE_LEAVE:

            if (peer_remove(sender))
                printf("*** %s (%s) has left ***\n", pkt->sender_name, from_ip);
            break;
        case TYPE_CHAT:
            if (is_new)
                printf("*** %s (%s) has joined ***\n", pkt->sender_name, from_ip);
            printf("%s (%s): %s\n", pkt->sender_name, from_ip, pkt->text);
            break;
        case TYPE_PING:
            if (is_new)
                printf("*** %s (%s) is online ***\n", pkt->sender_name, from_ip);
            break;
        default:
            break;
    }
    fflush(stdout);
}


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
    if (bind(g_sock, (struct sockaddr *)&local, sizeof(local)) < 0) {
        perror("bind"); exit(EXIT_FAILURE);
    }

    memset(&g_bcast, 0, sizeof(g_bcast));
    g_bcast.sin_family = AF_INET;
    g_bcast.sin_port   = htons(CHAT_PORT);
    if (inet_pton(AF_INET, broadcast_ip, &g_bcast.sin_addr) != 1) {
        fprintf(stderr, "invalid broadcast address: %s\n", broadcast_ip);
        exit(EXIT_FAILURE);
    }
}


int main(int argc, char *argv[]) {
    
    setvbuf(stdin,  NULL, _IONBF, 0);
    setvbuf(stdout, NULL, _IOLBF, 0);

    
    if (argc > 1) snprintf(g_my_name, sizeof(g_my_name), "%s", argv[1]);
    else          snprintf(g_my_name, sizeof(g_my_name), "user_%d", getpid());
    const char *bcast_ip = (argc > 2) ? argv[2] : DEFAULT_BCAST;

    uint32_t r = 0;
    if (getrandom(&r, sizeof(r), 0) != (ssize_t)sizeof(r)) {
       
        r = (uint32_t)time(NULL) * 2654435761u ^ (uint32_t)getpid();
    }
    g_my_id = r ? r : 1u;   


    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP,  &sa, NULL);   /* закрытие терминала              */
    sigaction(SIGQUIT, &sa, NULL);   /* Ctrl+\                          */
    
    signal(SIGPIPE, SIG_IGN);

    
    setup_socket(bcast_ip);
    detect_my_ip();                 

    printf("=== UDP Broadcast Chat ===\n");
    printf("Name      : %s\n", g_my_name);
    printf("ID        : 0x%08X\n", g_my_id);
    printf("My IP     : %s\n", g_my_ip);
    printf("Port      : %d\n", CHAT_PORT);
    printf("Broadcast : %s\n", bcast_ip);
    printf("Commands  : /peers  /quit\n");
    printf("Type a message and press Enter. Ctrl+C to quit.\n\n");
    fflush(stdout);

    
    for (int i = 0; i < BCAST_SEND_COUNT; i++) {
        send_packet(TYPE_JOIN, NULL);
        if (i < BCAST_SEND_COUNT - 1) usleep(BCAST_RESEND_US);
    }

   
    time_t last_ping  = time(NULL);
    time_t last_check = time(NULL);

    while (!g_stop) {
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(STDIN_FILENO, &rfds);
        FD_SET(g_sock,       &rfds);
        int maxfd = (g_sock > STDIN_FILENO) ? g_sock : STDIN_FILENO;

       
        struct timeval tv = { 0, 200000 };
        int r = select(maxfd + 1, &rfds, NULL, NULL, &tv);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("select");
            break;
        }

      
        time_t now = time(NULL);
        if (now - last_ping >= PING_INTERVAL_S) {
            send_packet(TYPE_PING, NULL);
            last_ping = now;
        }
        if (now - last_check >= 1) {
            peer_check_timeouts();
            last_check = now;
        }

        if (r == 0) continue;        

       
        if (FD_ISSET(g_sock, &rfds)) {
            Packet pkt;
            memset(&pkt, 0, sizeof(pkt));    
            struct sockaddr_in from;
            socklen_t fromlen = sizeof(from);

            ssize_t n = recvfrom(g_sock, &pkt, sizeof(pkt), 0,
                                 (struct sockaddr *)&from, &fromlen);
            if (n < 0) {
                if (errno != EINTR) perror("recvfrom");
            } else if (n < (ssize_t)sizeof(pkt)) {

                fprintf(stderr, "warning: short packet (%zd bytes), ignored\n", n);
            } else {
                handle_packet(&pkt, &from);
            }
        }

      
        if (FD_ISSET(STDIN_FILENO, &rfds)) {
            char line[MAX_TEXT];
            if (!fgets(line, sizeof(line), stdin)) break;   /* EOF */

            size_t len = strlen(line);
            while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r'))
                line[--len] = '\0';
            if (len == 0) continue;      /* пустые строки не шлём */

          
            if (strcmp(line, "/quit") == 0) break;

            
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

           
            send_packet(TYPE_CHAT, line);

            
            printf("%s (%s): %s\n", g_my_name, g_my_ip, line);
            fflush(stdout);
        }
    }


    printf("\n[leaving chat...]\n");
    for (int i = 0; i < BCAST_SEND_COUNT; i++) {
        send_packet(TYPE_LEAVE, NULL);
        if (i < BCAST_SEND_COUNT - 1) usleep(BCAST_RESEND_US);
    }


    usleep(50000);

    close(g_sock);
    return 0;
}