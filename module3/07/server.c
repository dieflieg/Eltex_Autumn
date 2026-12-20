/*
 * ============================================================================
 *  Задание 7. Сервер TCP-чата.
 *  Мультиплексирование: epoll (клиент использует poll - по ТЗ разные механизмы).
 *  СБОРКА: gcc -Wall -Wextra -O2 -o server server.c
 *  ЗАПУСК: ./server [port]
 * ============================================================================
 */

#define _GNU_SOURCE
#include "proto.h"
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_CLIENTS 64
#define MAX_EVENTS  128
#define TXBUF_CAP   (16u * 1024 * 1024)

/* Состояние одного клиента: сокет, ник (из T_JOIN), rx/tx-буферы, флаги. */
typedef struct {
    int      fd;
    int      id;
    char     nick[MAX_NICK];
    int      has_nick;
    uint8_t *rxbuf;  size_t rxlen, rxcap;
    uint8_t *txbuf;  size_t txlen, txcap;
    int      want_write;
    int      bad;
} Client;

static Client *clients[MAX_CLIENTS];
static int     next_id = 1;
static int     epfd;
static volatile sig_atomic_t g_stop = 0;

/* Обработчик SIGINT/SIGTERM: ставит флаг выхода */
static void on_signal(int s) { (void)s; g_stop = 1; }

/* Перевести сокет в неблокирующий режим. */
static void set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    if (fl >= 0) fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

/* --- Обёртки над epoll_ctl ---
 *
 *  epoll_ctl(epfd, op, fd, &event) - управление списком дескрипторов, 
 *  за которыми наблюдает epoll-инстанс.
 * 
 *  op:
 *    EPOLL_CTL_ADD - добавить fd в interest list (с маской событий);
 *    EPOLL_CTL_MOD - изменить маску (например, добавить EPOLLOUT);
 *    EPOLL_CTL_DEL - удалить fd из interest list (event игнорируется).
 *
 *  struct epoll_event:
 *    .events - битовая маска (EPOLLIN | EPOLLOUT | ...);
 *    .data - пользовательские данные (union: void*, int, uint32_t...).
 */
static int ep_add(int fd, uint32_t ev) {
    struct epoll_event e = { .events = ev, .data.fd = fd };
    return epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &e);
}
static int ep_mod(int fd, uint32_t ev) {
    struct epoll_event e = { .events = ev, .data.fd = fd };
    return epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &e);
}
static int ep_del(int fd) { return epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL); }

/* Расширить динамический буфер до ёмкости >= need */
static int grow(uint8_t **buf, size_t *cap, size_t need) {
    if (*cap >= need) return 0;
    if (need > TXBUF_CAP) return -1;
    size_t nc = *cap ? *cap : 4096;
    while (nc < need) nc *= 2;
    uint8_t *p = realloc(*buf, nc);
    if (!p) return -1;
    *buf = p; *cap = nc;
    return 0;
}

/* Добавить данные в txbuf клиента */
static int tx_append(Client *c, const void *data, size_t len) {
    if (grow(&c->txbuf, &c->txcap, c->txlen + len) < 0) return -1;
    memcpy(c->txbuf + c->txlen, data, len);
    c->txlen += len;
    return 0;
}

/* Попытаться отправить всё из txbuf. Цикл send() до опустошения буфера,
 * EAGAIN или фатальной ошибки.
 *
 * связь с epoll: при EAGAIN (ядро не готово принять данные) мы
 * включаем EPOLLOUT в маске через ep_mod() - epoll разбудит нас, когда
 * сокет снова станет доступен для записи (неблокирующий write) */
static void tx_flush(Client *c) {
    if (c->bad) return;
    while (c->txlen > 0) {
        ssize_t n = send(c->fd, c->txbuf, c->txlen, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (!c->want_write) {
                    c->want_write = 1;
                    ep_mod(c->fd, EPOLLIN | EPOLLOUT);   /* добавили EPOLLOUT */
                }
                return;
            }
            c->bad = 1;
            return;
        }
        if ((size_t)n < c->txlen)
            memmove(c->txbuf, c->txbuf + n, c->txlen - n);
        c->txlen -= (size_t)n;
    }
    if (c->want_write) {
        c->want_write = 0;
        ep_mod(c->fd, EPOLLIN);   /* убрали EPOLLOUT - он больше не нужен */
    }
}

/* Разослать кадр всем клиентам, кроме отправителя (except_id). */
static void broadcast_frame(int except_id, const uint8_t *frame, size_t flen) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        Client *c = clients[i];
        if (!c || c->id == except_id || c->bad || !c->has_nick) continue;
        if (tx_append(c, frame, flen) < 0) { c->bad = 1; continue; }
        tx_flush(c);
    }
}

/* Удалить клиента из слота idx. announce=1 - разослать T_LEAVE остальным. */
static void remove_client(int idx, int announce) {
    Client *c = clients[idx];
    if (!c) return;

    if (announce && c->has_nick) {
        uint8_t payload[2 + MAX_NICK];
        size_t nl = strlen(c->nick);
        put_u16(payload, (uint16_t)nl);
        memcpy(payload + 2, c->nick, nl);
        uint8_t frame[HDR_SIZE + 2 + MAX_NICK];
        size_t flen = build_frame(T_LEAVE, payload, 2 + nl, frame);
        broadcast_frame(c->id, frame, flen);
    }

    fprintf(stderr, "[server] disconnect fd=%d id=%d nick=%s\n",
            c->fd, c->id, c->has_nick ? c->nick : "(none)");

    ep_del(c->fd);   /* убрать fd из interest list epoll */
    close(c->fd);
    free(c->rxbuf);
    free(c->txbuf);
    free(c);
    clients[idx] = NULL;
}

/* Обработать один готовый кадр от клиента: T_JOIN запоминает ник и рассылает
 * его остальным, T_MSG/T_FILE ретранслируются verbatim всем кроме отправителя. */
static void handle_frame(Client *c, const uint8_t *frame, size_t flen) {
    uint8_t        type = frame[0];
    uint32_t       plen = get_u32(frame + 1);
    const uint8_t *p    = frame + HDR_SIZE;

    switch (type) {
        case T_JOIN:
            if (!c->has_nick && plen >= 2) {
                uint16_t nl = get_u16(p);
                if (2u + nl <= plen && nl > 0 && nl < MAX_NICK) {
                    memcpy(c->nick, p + 2, nl);
                    c->nick[nl] = 0;
                    c->has_nick = 1;
                    fprintf(stderr, "[server] %s joined (fd=%d id=%d)\n",
                            c->nick, c->fd, c->id);
                    broadcast_frame(c->id, frame, flen);
                }
            }
            break;
        case T_MSG:
        case T_FILE:
            if (c->has_nick)
                broadcast_frame(c->id, frame, flen);
            break;
        default:
            break;
    }
}

/* Извлечь из rxbuf все целые кадры и обработать их, неполный кадр остаётся
 * до следующего recv. plen > MAX_FRAME_SIZE -> bad=1 (мусор/атака) */
static void process_rx(Client *c) {
    while (c->rxlen >= HDR_SIZE) {
        uint32_t plen = get_u32(c->rxbuf + 1);
        if (plen > MAX_FRAME_SIZE) { c->bad = 1; return; }
        if (c->rxlen < HDR_SIZE + plen) return;
        size_t flen = HDR_SIZE + plen;
        handle_frame(c, c->rxbuf, flen);
        memmove(c->rxbuf, c->rxbuf + flen, c->rxlen - flen);
        c->rxlen -= flen;
    }
}

int main(int argc, char **argv) {
    int port = (argc > 1) ? atoi(argv[1]) : DEFAULT_PORT;
    if (port <= 0 || port > 65535) { fprintf(stderr, "bad port\n"); return 1; }

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) { perror("socket"); return 1; }

    int yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr = {0};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons((uint16_t)port);
    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
    if (listen(lfd, 16) < 0) { perror("listen"); return 1; }
    set_nonblock(lfd);

    /* --- epoll_create1 ---
     * Создаёт epoll-инстанс, возвращает его fd. Внутри ядра - структура
     * с листом отслеживания fd и событий и ready листом
     * epoll_wait читает ready list, epoll_ctl меняет interest list */
    epfd = epoll_create1(0);
    if (epfd < 0) { perror("epoll_create1"); return 1; }

    /* Регистрируем слушающий сокет в interest list с маской EPOLLIN:
     * «сообщи, когда можно accept()» */
    ep_add(lfd, EPOLLIN);

    fprintf(stderr, "[server] listening on :%d\n", port);

    struct epoll_event events[MAX_EVENTS];

    while (!g_stop) {
        /* --- epoll_wait ---
         * epoll_wait(epfd, events, maxevents, timeout_ms):
         *   - блокируется, пока в ready list не появится хотя бы одно событие
         *     либо не истечёт таймаут
         *   - заполняет events[] готовыми событиями 
         *   - возвращает количество событий
         */
        int n = epoll_wait(epfd, events, MAX_EVENTS, 500);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait"); break;
        }

        for (int i = 0; i < n; i++) {
            int      fd = events[i].data.fd;
            uint32_t ev = events[i].events;

            /* Готов слушающий сокет: accept() всех накопившихся соединений
             * в цикле до EAGAIN */
            if (fd == lfd) {
                for (;;) {
                    struct sockaddr_in ca;
                    socklen_t cl = sizeof(ca);
                    int cfd = accept(lfd, (struct sockaddr *)&ca, &cl);
                    if (cfd < 0) break;

                    int slot = -1;
                    for (int j = 0; j < MAX_CLIENTS; j++)
                        if (!clients[j]) { slot = j; break; }
                    if (slot < 0) { close(cfd); continue; }

                    Client *c = calloc(1, sizeof(*c));
                    if (!c) { close(cfd); continue; }
                    c->fd = cfd;
                    c->id = next_id++;
                    clients[slot] = c;
                    set_nonblock(cfd);
                    /* Новый клиентский сокет в interest list с EPOLLIN */
                    ep_add(cfd, EPOLLIN);

                    char ip[INET_ADDRSTRLEN];
                    inet_ntop(AF_INET, &ca.sin_addr, ip, sizeof(ip));
                    fprintf(stderr, "[server] accept fd=%d id=%d from %s:%d\n",
                            cfd, c->id, ip, ntohs(ca.sin_port));
                }
                continue;
            }

            /* Найти клиента по fd */
            int idx = -1;
            for (int j = 0; j < MAX_CLIENTS; j++)
                if (clients[j] && clients[j]->fd == fd) { idx = j; break; }
            if (idx < 0) { ep_del(fd); close(fd); continue; }

            Client *c = clients[idx];
            if (c->bad) { remove_client(idx, 1); continue; }

            /* --- EPOLLIN: сокет готов к чтению ---
             * Неблокирующий recv() в цикле до EAGAIN. Если EAGAIN - выходим 
             * из цикла */
            if (ev & EPOLLIN) {
                for (;;) {
                    uint8_t tmp[8192];
                    ssize_t r = recv(fd, tmp, sizeof(tmp), 0);
                    if (r == 0) { remove_client(idx, 1); idx = -1; break; }
                    if (r < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        remove_client(idx, 1); idx = -1; break;
                    }
                    if (grow(&c->rxbuf, &c->rxcap, c->rxlen + (size_t)r) < 0) {
                        remove_client(idx, 1); idx = -1; break;
                    }
                    memcpy(c->rxbuf + c->rxlen, tmp, (size_t)r);
                    c->rxlen += (size_t)r;
                    process_rx(c);
                    if (c->bad) { remove_client(idx, 1); idx = -1; break; }
                }
                if (idx < 0) continue;
            }

            /* --- EPOLLOUT: сокет готов к записи ---
             * Приходит, только если мы добавили EPOLLOUT в маску
             * Пытаемся дослать txbuf. */
            if (ev & EPOLLOUT) {
                tx_flush(c);
                if (c->bad) { remove_client(idx, 1); continue; }
            }

            /* --- EPOLLERR / EPOLLHUP: ошибка/разрыв со стороны peer ---
             * EPOLLERR - сокет сломался (RST и т.п.)
             * EPOLLHUP - peer закрыл (FIN) */
            if (ev & (EPOLLERR | EPOLLHUP)) {
                remove_client(idx, 1);
                continue;
            }
        }

        for (int j = 0; j < MAX_CLIENTS; j++)
            if (clients[j] && clients[j]->bad)
                remove_client(j, 1);
    }

    fprintf(stderr, "[server] shutting down\n");
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i]) remove_client(i, 0);

    close(lfd);
    close(epfd);
    return 0;
}