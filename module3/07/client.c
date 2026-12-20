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

// Обработчик SIGINT/SIGTERM: просим главный цикл корректно выйти
static void on_signal(int s) { (void)s; g_stop = 1; }

// Соединение
static int         g_fd = -1;         // сокет; -1 = не подключён
static const char *g_nick;            // наш ник (указывает на argv/env)

// Выходной и входной буферы 
static uint8_t *g_txbuf = NULL;  static size_t g_txlen = 0, g_txcap = 0;
static uint8_t *g_rxbuf = NULL;  static size_t g_rxlen = 0, g_rxcap = 0;

// Расширить динамический буфер до ёмкости >= need. 0 - успех, -1 - отказ.
static int grow(uint8_t **buf, size_t *cap, size_t need) {
    if (*cap >= need) return 0;
    if (need > 16u * 1024 * 1024) return -1;
    size_t nc = *cap ? *cap : 4096;
    while (nc < need) nc *= 2;      // удваиваем: амортизированно O(1) на push
    uint8_t *p = realloc(*buf, nc);
    if (!p) return -1;
    *buf = p; *cap = nc;
    return 0;
}


// Положить готовый кадр в txbuf
// Возвращает 0 при успехе, -1 если буфер не влез. -1 означает «сообщение
// не ушло», но не роняет клиент: пользователь увидит, что эхо не напечатано
static int queue_frame(uint8_t type, const void *payload, size_t plen) {
    if (grow(&g_txbuf, &g_txcap, g_txlen + HDR_SIZE + plen) < 0) return -1;
    build_frame(type, payload, plen, g_txbuf + g_txlen);
    g_txlen += HDR_SIZE + plen;
    return 0;
}

// ПРИЁМ И РАЗБОР ВХОДЯЩИХ КАДРОВ

// Сохранить принятый файл
static void save_file(const char *nick, const char *fname,
                       const uint8_t *data, size_t dlen) {
    /* Отрезаем всё до последнего '/' - basename. */
    const char *base = strrchr(fname, '/');
    if (base) fname = base + 1;
    if (*fname == 0) fname = "unnamed";

    // received_<basename>. 512 байт - с запасом (имя файла максимум 255
    // на большинстве ФС, плюс префикс)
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

/* Разобрать один готовый кадр (frame[0..flen)) и выполнить соответствующее
 * действие*/
static void handle_frame(const uint8_t *frame, size_t flen) {
    (void)flen;   // не используем flen, но оставляем в сигнатуре для
                  // единообразия с сервером (там он нужен для relay)
    uint8_t        type = frame[0];
    uint32_t       plen = get_u32(frame + 1);
    const uint8_t *p    = frame + HDR_SIZE;

    if (type == T_JOIN || type == T_LEAVE) {
        if (plen < 2) return;
        uint16_t nl = get_u16(p);
        if (2u + nl > plen || nl >= MAX_NICK) return;
        char nick[MAX_NICK];
        memcpy(nick, p + 2, nl);
        nick[nl] = 0;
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
        // %.*s - печатаем ровно tlen байт текста; в payload нет '\0'.
        printf("%s: %.*s\n", nick, (int)tlen, (const char *)(p + 2 + nl));
        fflush(stdout);
        return;
    }

    if (type == T_FILE) {
        if (plen < 4) return;                    // min: 2(nl) + 2(fl)
        uint16_t nl = get_u16(p);
        if (2u + nl + 2u > plen || nl >= MAX_NICK) return;
        char nick[MAX_NICK];
        memcpy(nick, p + 2, nl); nick[nl] = 0;
        uint16_t fl = get_u16(p + 2 + nl);
        if (2u + nl + 2u + fl > plen) return;    // не вылезти за payload
        char fname[256];
        size_t fnl = fl < sizeof(fname) - 1 ? fl : sizeof(fname) - 1;
        memcpy(fname, p + 2 + nl + 2, fnl); fname[fnl] = 0;
        const uint8_t *data = p + 2 + nl + 2 + fl;
        size_t dlen = plen - (2u + nl + 2u + fl);
        save_file(nick, fname, data, dlen);
        return;
    }
    // Неизвестный тип - молча игнорируем. Может пригодиться для
    // расширяемости (новые типы на новом сервере - старый клиент не падает).
}

/*
 * Достать из rxbuf все целые кадры и обработать. Остаток (неполный кадр)
 * остаётся в rxbuf до следующего recv.
 */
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

/* ---------------------------------------------------------------------------
 *  ВВОД ПОЛЬЗОВАТЕЛЯ
 * ------------------------------------------------------------------------- */

/*
 * Обработать одну строку, введённую пользователем.
 *
 * Команды:
 *   /quit         - выйти (g_stop = 1)
 *   /send <path>  - отправить файл как T_FILE
 *   всё остальное - как T_MSG
 *
 * Формат эха:
 *   Для T_MSG: "[<nick>]: <text>" - с квадратными скобками
 *      (чужие: "<nick>: <text>").
 *   Для T_FILE: "[you] sending file ..." - аналогично, отличаем от входящих
 *               "[<nick>] sent file: ..."
 */
static void handle_line(const char *line) {
    if (strcmp(line, "/quit") == 0) { g_stop = 1; return; }

    /* --- /send <path> --- */
    if (strncmp(line, "/send ", 6) == 0) {
        const char *path = line + 6;         /* пропускаем "/send " */

        FILE *f = fopen(path, "rb");
        if (!f) { perror(path); return; }

        /* Узнаём размер файла */
        fseek(f, 0, SEEK_END);
        long sz = ftell(f);
        fseek(f, 0, SEEK_SET);

        /* Лимит MAX_FILE_SIZE (4 MiB). Если больше - отказ локально, не
         * отправляя*/
        if (sz < 0 || (size_t)sz > MAX_FILE_SIZE) {
            fprintf(stderr, "file too big or stat failed (limit %u)\n",
                    (unsigned)MAX_FILE_SIZE);
            fclose(f); return;
        }

        /* Читаем файл целиком в память. Файл <= 4 MiB - влезает без проблем */
        uint8_t *data = malloc(sz > 0 ? (size_t)sz : 1);
        if (!data) { fclose(f); return; }
        if (sz > 0 && fread(data, 1, (size_t)sz, f) != (size_t)sz) {
            fprintf(stderr, "read failed\n");
            free(data); fclose(f); return;
        }
        fclose(f);

        /* Собираем payload: [nl:2][nick][fl:2][fname][data] */
        const char *fname = strrchr(path, '/');
        fname = fname ? fname + 1 : path;    /* берём только basename */

        size_t nl = strlen(g_nick);
        size_t fl = strlen(fname);
        size_t plen = 2 + nl + 2 + fl + (size_t)sz;

        uint8_t *payload = malloc(plen);
        if (!payload) { free(data); return; }
        uint8_t *q = payload;
        put_u16(q, (uint16_t)nl); q += 2; memcpy(q, g_nick, nl); q += nl;
        put_u16(q, (uint16_t)fl); q += 2; memcpy(q, fname, fl); q += fl;
        if (sz > 0) memcpy(q, data, (size_t)sz);
        free(data);                          /* data скопирована в payload */

        if (queue_frame(T_FILE, payload, plen) == 0) {
            printf("[you] sending file %s (%ld bytes)\n", fname, sz);
            fflush(stdout);
        }
        free(payload);
        return;
    }

    /* --- Обычный текст --- */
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

/* ---------------------------------------------------------------------------
 *  MAIN
 * ----------------------------------------------------------------------------
 *  Жизненный цикл:
 *    1) Разбор argv (host / port / nick).
 *    2) socket() -> connect() -> O_NONBLOCK.
 *    3) Отправить T_JOIN.
 *    4) Главный цикл:
 *         - досылаем txbuf (если что-то висит)
 *         - poll(stdin, socket)
 *         - обрабатываем события: recv() -> process_rx(), read() -> handle_line()
 *         - выходим по g_stop (сигнал, EOF, разрыв сервера, /quit)
 *    5) Закрытие, освобождение.
 * ------------------------------------------------------------------------- */
int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "usage: %s <host> [port] [nick]\n", argv[0]);
        return 1;
    }
    const char *host = argv[1];
    int port = (argc > 2) ? atoi(argv[2]) : DEFAULT_PORT;

    /* Ник: из argv[3], иначе из $USER, иначе "anon". Указатель g_nick
     * указывает на argv/env. */
    const char *nick = (argc > 3) ? argv[3] : getenv("USER");
    if (!nick || !*nick) nick = "anon";
    g_nick = nick;

    /* --- Сигналы --- */
    signal(SIGPIPE, SIG_IGN);   /* send() в закрытый сокет не должен убивать */
    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);   /* Ctrl+C */
    sigaction(SIGTERM, &sa, NULL);   /* kill    */

    /* --- Соединение --- */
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

    /*
     * Сокет в неблокирующий режим
     */
    int fl = fcntl(g_fd, F_GETFL, 0);
    fcntl(g_fd, F_SETFL, fl | O_NONBLOCK);

    /* --- Отправляем JOIN ---
     * Сервер не примет T_MSG/T_FILE от клиента, пока тот не представился
     * Шлём JOIN в самом начале, чтобы сразу быть «в чате».
     */
    {
        size_t nl = strlen(g_nick);
        if (nl >= MAX_NICK) nl = MAX_NICK - 1;   /* защита от длинного ника */
        uint8_t payload[2 + MAX_NICK];
        put_u16(payload, (uint16_t)nl);
        memcpy(payload + 2, g_nick, nl);
        queue_frame(T_JOIN, payload, 2 + nl);
    }

    printf("Connected to %s:%d as %s\n", host, port, g_nick);
    printf("Commands: /send <path>  /quit\n");
    fflush(stdout);

    /*
     * --- Буфер для stdin ---
     */
    char   linebuf[4096];
    size_t linelen = 0;

    /* --- want_write: нужно ли выставлять POLLOUT ---
     * true, если в txbuf остались непосланные данные (send() вернул EAGAIN)
     * В главном цикле будем ждать POLLOUT, а когда он сработает - дошлём
     */
    int want_write = 0;

    /*
     * ========================================================================
     *  ГЛАВНЫЙ ЦИКЛ
     * ========================================================================
     *    - В начале каждой итерации: txbuf либо пуст, либо досылается
     *      в самом начале итерации.
     *    - poll() ждёт то, что есть: POLLIN на stdin и сокет; POLLOUT 
     *      на сокет, если want_write.
     *    - После poll() обрабатываем revents; на POLLHUP/POLLERR сокета -
     *      выходим (сервер закрылся).
     */
    while (!g_stop) {
        /* --- Досылаем txbuf --- */
        while (g_txlen > 0) {
            ssize_t n = send(g_fd, g_txbuf, g_txlen, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    want_write = 1;
                    break;
                }
                perror("send");
                g_stop = 1;                  /* сервер умер / сеть */
                break;
            }
            if ((size_t)n < g_txlen)
                memmove(g_txbuf, g_txbuf + n, g_txlen - n);
            g_txlen -= (size_t)n;
        }
        if (g_txlen == 0) want_write = 0;    /* всё ушло - POLLOUT не нужен */

        /* --- poll --- */
        struct pollfd pfds[2];
        pfds[0].fd = STDIN_FILENO;
        pfds[0].events = POLLIN;
        pfds[1].fd = g_fd;
        pfds[1].events = POLLIN | (want_write ? POLLOUT : 0);

        int r = poll(pfds, 2, -1);            /* -1 = ждать бесконечно */
        if (r < 0) {
            if (errno == EINTR) continue;    /* сигнал - проверим g_stop */
            perror("poll"); break;
        }

        /* --- Ошибка/разрыв на сокете ---
         * POLLHUP/POLLERR - сервер закрыл соединение или сокет сломался.
         * POLLNVAL - fd стал невалидным */
        if (pfds[1].revents & (POLLERR | POLLHUP | POLLNVAL)) {
            printf("\n[server closed]\n");
            break;
        }

        /* --- Есть данные от сервера ---
         * Цикл recv() до EAGAIN: ядро может отдать не всё разом, а за
         * несколько вызовов. В неблокирующем режиме recv() вернёт EAGAIN,
         * когда буфер пуст - это сигнал, что пока хватит
         */
        if (pfds[1].revents & POLLIN) {
            for (;;) {
                uint8_t tmp[8192];
                ssize_t n = recv(g_fd, tmp, sizeof(tmp), 0);
                if (n == 0) { g_stop = 1; break; }       /* peer закрыл */
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    perror("recv"); g_stop = 1; break;
                }
                if (grow(&g_rxbuf, &g_rxcap, g_rxlen + (size_t)n) < 0) {
                    g_stop = 1; break;
                }
                memcpy(g_rxbuf + g_rxlen, tmp, (size_t)n);
                g_rxlen += (size_t)n;
                process_rx();
                if (g_stop) break;
            }
        }

        /* --- Пользователь ввёл что-то ---
         * Читаем блок, разбиваем на строки. Неполная строка остаётся в
         * linebuf, дополняется в следующей итерации. */
        if (pfds[0].revents & POLLIN) {
            char buf[4096];
            ssize_t n = read(STDIN_FILENO, buf, sizeof(buf));
            if (n <= 0) { g_stop = 1; break; }          /* EOF (Ctrl+D) */
            for (ssize_t i = 0; i < n; i++) {
                char c = buf[i];
                if (c == '\n') {
                    linebuf[linelen] = 0;
                    if (linelen > 0) handle_line(linebuf);
                    linelen = 0;
                } else if (c == '\r') {
                } else if (linelen < sizeof(linebuf) - 1) {
                    linebuf[linelen++] = c;
                }
                /* если строка длиннее 4095 - молча обрезаем (лучше, чем
                 * переполнение буфера) */
            }
        }
    }

    /* --- Конец ---
     * close() без send(LEAVE): LEAVE генерирует СЕРВЕР, увидев EOF.
     * Клиенту не нужно слать T_LEAVE специально.
     */
    close(g_fd);
    free(g_txbuf);
    free(g_rxbuf);
    return 0;
}