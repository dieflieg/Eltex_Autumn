// Клиент TCP-чата. Мультиплексирование — poll (другой механизм, чем epoll
// на сервере).
//
// Задачи:
//   - читать stdin (команды и текст) и сокет одновременно;
//   - на /send <path> — прочитать файл и отправить T_FILE;
//   - на входящий T_FILE — сохранить в received_<basename>;
//   - на входящий T_MSG — напечатать;
//   - на T_JOIN/T_LEAVE — напечатать служебную строку;
//   - корректно выйти по /quit, Ctrl+C, Ctrl+D, разрыву сервера.
//
// СБОРКА: gcc -Wall -Wextra -O2 -o client client.c
// ЗАПУСК: ./client <host> [port] [nick]

#define _GNU_SOURCE
#include "proto.h"
#include <sys/poll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>

static volatile sig_atomic_t g_stop = 0;
static void on_signal(int s) { (void)s; g_stop = 1; }

static int         g_fd = -1;
static const char *g_nick;
static uint8_t    *g_txbuf = NULL;  static size_t g_txlen = 0, g_txcap = 0;
static uint8_t    *g_rxbuf = NULL;  static size_t g_rxlen = 0, g_rxcap = 0;

static int grow(uint8_t **buf, size_t *cap, size_t need) {
    if (*cap >= need) return 0;
    if (need > 16u * 1024 * 1024) return -1;
    size_t nc = *cap ? *cap : 4096;
    while (nc < need) nc *= 2;
    uint8_t *p = realloc(*buf, nc);
    if (!p) return -1;
    *buf = p; *cap = nc;
    return 0;
}

static int queue_frame(uint8_t type, const void *payload, size_t plen) {
    if (grow(&g_txbuf, &g_txcap, g_txlen + HDR_SIZE + plen) < 0) return -1;
    build_frame(type, payload, plen, g_txbuf + g_txlen);
    g_txlen += HDR_SIZE + plen;
    return 0;
}

// === Приём === 

// Берёт только basename, отбрасывает path-traversal, сохраняет как
// received_<basename> в текущем каталоге.
static void save_file(const char *nick, const char *fname,
                       const uint8_t *data, size_t dlen) {
    const char *base = strrchr(fname, '/');
    if (base) fname = base + 1;
    if (*fname == 0) fname = "unnamed";

    char path[512];
    int n = snprintf(path, sizeof(path), "received_%s", fname);
    if (n < 0 || (size_t)n >= sizeof(path)) {
        fprintf(stderr, "filename too long, ignored\n");
        return;
    }
    FILE *f = fopen(path, "wb");
    if (!f) { perror(path); return; }
    if (dlen > 0 && fwrite(data, 1, dlen, f) != dlen) perror("fwrite");
    fclose(f);
    printf("[%s] sent file: %s (%zu bytes) -> %s\n", nick, fname, dlen, path);
    fflush(stdout);
}

static void handle_frame(const uint8_t *frame, size_t flen) {
    (void)flen;
    uint8_t        type = frame[0];
    uint32_t       plen = get_u32(frame + 1);
    const uint8_t *p    = frame + HDR_SIZE;

    if (type == T_JOIN || type == T_LEAVE) {
        if (plen < 2) return;
        uint16_t nl = get_u16(p);
        if (2u + nl > plen || nl >= MAX_NICK) return;
        char nick[MAX_NICK];
        memcpy(nick, p + 2, nl); nick[nl] = 0;
        printf("*** %s has %s ***\n", nick,
               type == T_JOIN ? "joined" : "left");
        fflush(stdout);
        return;
    }

    if (type == T_MSG) {
        if (plen < 2) return;
        uint16_t nl = get_u16(p);
        if (2u + nl > plen || nl >= MAX_NICK) return;
        char nick[MAX_NICK];
        memcpy(nick, p + 2, nl); nick[nl] = 0;
        size_t tlen = plen - 2 - nl;
        printf("%s: %.*s\n", nick, (int)tlen, (const char *)(p + 2 + nl));
        fflush(stdout);
        return;
    }

    if (type == T_FILE) {
        if (plen < 4) return;
        uint16_t nl = get_u16(p);
        if (2u + nl + 2u > plen || nl >= MAX_NICK) return;
        char nick[MAX_NICK];
        memcpy(nick, p + 2, nl); nick[nl] = 0;
        uint16_t fl = get_u16(p + 2 + nl);
        if (2u + nl + 2u + fl > plen) return;
        char fname[256];
        size_t fnl = fl < sizeof(fname) - 1 ? fl : sizeof(fname) - 1;
        memcpy(fname, p + 2 + nl + 2, fnl); fname[fnl] = 0;
        const uint8_t *data = p + 2 + nl + 2 + fl;
        size_t dlen = plen - (2u + nl + 2u + fl);
        save_file(nick, fname, data, dlen);
        return;
    }
}

static void process_rx(void) {
    while (g_rxlen >= HDR_SIZE) {
        uint32_t plen = get_u32(g_rxbuf + 1);
        if (plen > MAX_FRAME_SIZE) { g_stop = 1; return; }
        if (g_rxlen < HDR_SIZE + plen) return;
        size_t flen = HDR_SIZE + plen;
        handle_frame(g_rxbuf, flen);
        memmove(g_rxbuf, g_rxbuf + flen, g_rxlen - flen);
        g_rxlen -= flen;
    }
}

// === Ввод пользователя ===

static void handle_line(const char *line) {
    if (strcmp(line, "/quit") == 0) { g_stop = 1; return; }

    if (strncmp(line, "/send ", 6) == 0) {
        const char *path = line + 6;
        FILE *f = fopen(path, "rb");
        if (!f) { perror(path); return; }
        fseek(f, 0, SEEK_END);
        long sz = ftell(f);
        fseek(f, 0, SEEK_SET);
        if (sz < 0 || (size_t)sz > MAX_FILE_SIZE) {
            fprintf(stderr, "file too big or stat failed (limit %u)\n",
                    (unsigned)MAX_FILE_SIZE);
            fclose(f); return;
        }
        uint8_t *data = malloc(sz > 0 ? (size_t)sz : 1);
        if (!data) { fclose(f); return; }
        if (sz > 0 && fread(data, 1, (size_t)sz, f) != (size_t)sz) {
            fprintf(stderr, "read failed\n");
            free(data); fclose(f); return;
        }
        fclose(f);

        const char *fname = strrchr(path, '/');
        fname = fname ? fname + 1 : path;
        size_t nl = strlen(g_nick);
        size_t fl = strlen(fname);
        size_t plen = 2 + nl + 2 + fl + (size_t)sz;
        uint8_t *payload = malloc(plen);
        if (!payload) { free(data); return; }
        uint8_t *q = payload;
        put_u16(q, (uint16_t)nl); q += 2; memcpy(q, g_nick, nl); q += nl;
        put_u16(q, (uint16_t)fl); q += 2; memcpy(q, fname, fl); q += fl;
        if (sz > 0) memcpy(q, data, (size_t)sz);
        free(data);

        if (queue_frame(T_FILE, payload, plen) == 0) {
            printf("[you] sending file %s (%ld bytes)\n", fname, sz);
            fflush(stdout);
        }
        free(payload);
        return;
    }

    // Текст
    size_t nl = strlen(g_nick);
    size_t tl = strlen(line);
    size_t plen = 2 + nl + tl;
    uint8_t *payload = malloc(plen);
    if (!payload) return;
    put_u16(payload, (uint16_t)nl);
    memcpy(payload + 2, g_nick, nl);
    memcpy(payload + 2 + nl, line, tl);
    if (queue_frame(T_MSG, payload, plen) == 0) {
        printf("[%s]: %s\n", g_nick, line);
        fflush(stdout);
    }
    free(payload);
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "usage: %s <host> [port] [nick]\n", argv[0]);
        return 1;
    }
    const char *host = argv[1];
    int port = (argc > 2) ? atoi(argv[2]) : DEFAULT_PORT;
    const char *nick = (argc > 3) ? argv[3] : getenv("USER");
    if (!nick || !*nick) nick = "anon";
    g_nick = nick;

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    // === connect ===
    g_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (g_fd < 0) { perror("socket"); return 1; }
    struct sockaddr_in a = {0};
    a.sin_family = AF_INET;
    a.sin_port   = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &a.sin_addr) != 1) {
        fprintf(stderr, "bad host: %s\n", host); return 1;
    }
    if (connect(g_fd, (struct sockaddr *)&a, sizeof(a)) < 0) {
        perror("connect"); return 1;
    }
    int fl = fcntl(g_fd, F_GETFL, 0);
    fcntl(g_fd, F_SETFL, fl | O_NONBLOCK);

    // === JOIN ===
    {
        size_t nl = strlen(g_nick);
        if (nl >= MAX_NICK) nl = MAX_NICK - 1;
        uint8_t payload[2 + MAX_NICK];
        put_u16(payload, (uint16_t)nl);
        memcpy(payload + 2, g_nick, nl);
        queue_frame(T_JOIN, payload, 2 + nl);
    }

    printf("Connected to %s:%d as %s\n", host, port, g_nick);
    printf("Commands: /send <path>  /quit\n");
    fflush(stdout);

    char   linebuf[4096];
    size_t linelen = 0;
    int    want_write = 0;

    while (!g_stop) {
        // Досылаем txbuf.
        while (g_txlen > 0) {
            ssize_t n = send(g_fd, g_txbuf, g_txlen, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) { want_write = 1; break; }
                perror("send"); g_stop = 1; break;
            }
            if ((size_t)n < g_txlen) memmove(g_txbuf, g_txbuf + n, g_txlen - n);
            g_txlen -= (size_t)n;
        }
        if (g_txlen == 0) want_write = 0;

        struct pollfd pfds[2];
        pfds[0].fd = STDIN_FILENO;
        pfds[0].events = POLLIN;
        pfds[1].fd = g_fd;
        pfds[1].events = POLLIN | (want_write ? POLLOUT : 0);

        int r = poll(pfds, 2, -1);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("poll"); break;
        }

        if (pfds[1].revents & (POLLERR | POLLHUP | POLLNVAL)) {
            printf("\n[server closed]\n");
            break;
        }
        if (pfds[1].revents & POLLIN) {
            for (;;) {
                uint8_t tmp[8192];
                ssize_t n = recv(g_fd, tmp, sizeof(tmp), 0);
                if (n == 0) { g_stop = 1; break; }
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    perror("recv"); g_stop = 1; break;
                }
                if (grow(&g_rxbuf, &g_rxcap, g_rxlen + (size_t)n) < 0) { g_stop = 1; break; }
                memcpy(g_rxbuf + g_rxlen, tmp, (size_t)n);
                g_rxlen += (size_t)n;
                process_rx();
                if (g_stop) break;
            }
        }

        if (pfds[0].revents & POLLIN) {
            char buf[4096];
            ssize_t n = read(STDIN_FILENO, buf, sizeof(buf));
            if (n <= 0) { g_stop = 1; break; }
            for (ssize_t i = 0; i < n; i++) {
                char c = buf[i];
                if (c == '\n') {
                    linebuf[linelen] = 0;
                    if (linelen > 0) handle_line(linebuf);
                    linelen = 0;
                } else if (c == '\r') {
                    /* пропуск */
                } else if (linelen < sizeof(linebuf) - 1) {
                    linebuf[linelen++] = c;
                }
            }
        }
    }

    close(g_fd);
    free(g_txbuf);
    free(g_rxbuf);
    return 0;
}