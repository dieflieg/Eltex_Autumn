/*
============================================================================
Задание 3. P2P-чат через две POSIX message queues + сигналы.

ЗАПУСК: ./chat3 <base_name>
    Например: ./chat3 lab3  →  очереди /lab3_1 и /lab3_2

СБОРКА: gcc -Wall -Wextra -O2 -o chat3 chat3.c -lrt

РОЛИ (как в ТЗ).
Первый процесс  (CREATOR): создаёт обе очереди, принимает из _1,
                           шлёт в _2, при выходе делает mq_unlink обеих.
Второй процесс  (JOINER):  открывает существующие, шлёт в _1,
                           принимает из _2, при выходе только mq_close.
Протокол рассчитан ровно на ДВА процесса (p2p): третий экземпляр
станет вторым joiner'ом и будет «воровать» сообщения - вне ТЗ.

ПРИОРИТЕТЫ.
PRIO_NORMAL = 0  - обычное сообщение;
PRIO_END    = 10 - уведомление о завершении. mq_receive отдаёт сообщения
с максимальным приоритетом первыми, поэтому END обгоняет накопленные
обычные. Получатель, встретив END, дочитывает оставшиеся обычные
сообщения (они были отправлены ДО END) и только затем выходит.

ЗАВЕРШЕНИЕ.
SIGINT / SIGTERM / SIGHUP: обработчик ставит флаг, main шлёт END
и выходит; creator дополнительно unlink'ает очереди.
Ctrl+D / EOF / обрыв stdin (POLLHUP): тот же сценарий; недонабранная
строка доотправляется.
Получение END: печать оставшихся сообщений, баннер, выход без ответного
END (собеседник уже в курсе).

ОТПРАВКА И ПЕРЕПОЛНЕНИЕ.
Очереди открыты с O_NONBLOCK, поэтому mq_send при полной очереди
вернёт EAGAIN. Чтобы не терять сообщения, отправитель ждёт POLLOUT
на дескрипторе очереди (Linux умеет poll и на mqd_t). Интерактивная
отправка ждёт до появления места или до сигнала; END при выходе -
не более 1 секунды, затем честное предупреждение о потере.

ДЛИННЫЕ СТРОКИ.
Строки длиннее MAX_MSG-1 байт режутся на куски и отправляются
несколькими сообщениями. Разрез не разрывает UTF-8 последовательность.

МУЛЬТИПЛЕКСИРОВАНИЕ.
poll() на stdin + fd очереди приёма. На Linux mqd_t - это fd в mqueuefs,
poll на нём работает с 2.6.6+. POSIX этого не гарантирует (альтернатива -
mq_notify с SIGEV_SIGNAL: one-shot, требует переармирования и не работает
во время блокирующего mq_receive). Код сознательно Linux-специфичен
в этом месте; остальное - чистый POSIX.
============================================================================
*/

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <fcntl.h>
#include <poll.h>
#include <mqueue.h>
#include <sys/types.h>

#define MAX_MSG     256
#define PRIO_NORMAL 0
#define PRIO_END    10

/* Флаг «пора выходить» */
static volatile sig_atomic_t g_stop = 0;

static void on_stop(int s) { (void)s; g_stop = 1; }

/* Отправляет одну строку (вместе с завершающим '\0') в очередь mq с приоритетом prio
 * (+ ожидание места в очереди)
 * Возвращает 0 при успехе, -1 при ошибке/отмене/таймауте.
 * О потере сообщения всегда сообщается в stderr
 */
static int send_msg(mqd_t mq, const char *text, unsigned int prio,
                    int timeout_ms)
{
    size_t len = strlen(text) + 1;   
    int waited = 0;
    int notified = 0;

    for (;;) { // отправка сообщения
        if (mq_send(mq, text, len, prio) == 0)
            return 0;

        if (errno == EINTR) {
            /* Сигнал прервал отправку. В интерактивном режиме g_stop отменяет
             * отправку, в ограниченном - продолжаем до таймаута*/
            if (timeout_ms < 0 && g_stop) return -1;
            continue;
        }
        if (errno != EAGAIN) { /* EMSGSIZE, EBADF и т.п. - повтор не поможет, выходим */
            perror("mq_send");
            return -1;
        }

        /* Очередь полна: ждём POLLOUT (освободилось место) */
        if (timeout_ms < 0 && g_stop) return -1;
        if (timeout_ms >= 0 && waited >= timeout_ms) {
            // уведомления о переполнении/потере
            fprintf(stderr, "[queue full: message dropped after %d ms]\n",
                    timeout_ms);
            return -1;
        }
        if (!notified) {
            fprintf(stderr, "[queue full, waiting for other side...]\n");
            notified = 1;
        }

        /* Ждём по 100 мс, чтобы регулярно проверять g_stop*/
        int slice = 100;
        if (timeout_ms >= 0 && timeout_ms - waited < slice)
            slice = timeout_ms - waited;

        struct pollfd pfd;
        pfd.fd = (int)mq;  
        pfd.events = POLLOUT;
        int r = poll(&pfd, 1, slice);
        waited += slice;

        if (r < 0 && errno != EINTR) { perror("poll(send)"); return -1; }
        if (r > 0 && (pfd.revents & (POLLERR | POLLHUP | POLLNVAL))) {
            fprintf(stderr, "send queue poll error (revents=0x%x)\n",
                    pfd.revents);
            return -1;
        }
    }
}

/* Пытается неблокирующе принять одно сообщение из очереди mq в буфер text размером textsz, приоритет пишет в *prio
 * Возвращает: 1 - принято, 0 - очередь пуста, -1 - ошибка. */
static int recv_msg(mqd_t mq, char *text, size_t textsz, unsigned int *prio)
{   //приём сообщения
    ssize_t n = mq_receive(mq, text, textsz, prio);
    if (n < 0) {
        if (errno == EAGAIN) return 0;
        /* EINTR: прервано сигналом -> считаем пока пусто */
        if (errno == EINTR)  return 0;
        perror("mq_receive");
        return -1;
    }
    return 1;
}

/* Находит безопасную границу разреза UTF-8-строки в буфере
 * (если строка длиннее MAX_MSG-1 и её надо порезать на несколько
 * сообщений, не разорвав многобайтный символ)
 */
static size_t utf8_safe_cut(const char *b, size_t len)
{
    size_t cut = len;
    int back = 0;
    while (cut > 0 && back < 3 && ((unsigned char)b[cut - 1] & 0xC0) == 0x80) {
        cut--;
        back++;
    }
    if (cut == 0) return len;  

    unsigned char lead = (unsigned char)b[cut - 1];
    size_t need = (lead >= 0xF0) ? 4 :
                  (lead >= 0xE0) ? 3 :
                  (lead >= 0xC0) ? 2 : 1;
    size_t have = len - (cut - 1); 
    if (have < need) return cut - 1; 
    return len;
}

/* Обёртка «отправить кусок строки + показать его эхом» для send_msg,
 * ожидающей C-строку (strlen + '\0') */
static int send_chunk(mqd_t mq, char *buf, size_t len, int timeout_ms)
{
    char saved = buf[len];
    buf[len] = '\0';
    int rc = send_msg(mq, buf, PRIO_NORMAL, timeout_ms);
    buf[len] = saved;
    if (rc == 0) {
        printf("[me]: %.*s\n", (int)len, buf);
        fflush(stdout);
    }
    return rc;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "usage: %s <base_name>\n", argv[0]);
        return 1;
    }

    /* Обработчики сигналов (до создания/открытия очередей) */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_stop;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; // sa_flags = 0 (без SA_RESTART): poll/read/mq_send 
    // вернут EINTR, и цикл увидит g_stop.
    if (sigaction(SIGINT,  &sa, NULL) < 0 ||
        sigaction(SIGTERM, &sa, NULL) < 0 ||
        sigaction(SIGHUP,  &sa, NULL) < 0) {
        perror("sigaction");
        return 1;
    }

    /* Имена очередей
     * POSIX требует ведущий '/', "chat" и "/chat" дают одно и то же. */
    const char *base = argv[1];
    if (base[0] == '/') base++;

    char q1_name[256], q2_name[256];
    int n1 = snprintf(q1_name, sizeof(q1_name), "/%s_1", base);
    int n2 = snprintf(q2_name, sizeof(q2_name), "/%s_2", base);
    if (n1 < 0 || n2 < 0 ||
        (size_t)n1 >= sizeof(q1_name) || (size_t)n2 >= sizeof(q2_name)) {
        fprintf(stderr, "base name too long\n");
        return 1;
    }

    /* Атрибуты очередей */
    struct mq_attr attr = {
        .mq_flags   = 0,
        .mq_maxmsg  = 10,
        .mq_msgsize = MAX_MSG,
        .mq_curmsgs = 0
    };

    mqd_t mq_recv, mq_send;
    int is_creator = 0;

    /* mq_open - создает новую очередь
     * O_CREAT|O_EXCL атомарно определяет роль: кто создал _1 - creator*/
    mqd_t q1 = mq_open(q1_name, O_RDWR | O_CREAT | O_EXCL | O_NONBLOCK, 0600, &attr);
    // если не удалось открыть очередь q1, потому что
    // очередь с таким именем уже существует - > мы JOINER
    if (q1 == (mqd_t)-1 && errno == EEXIST) {
        /* открыть уже существующую очередь */
        q1 = mq_open(q1_name, O_RDWR | O_NONBLOCK);
        if (q1 == (mqd_t)-1) { perror("mq_open q1"); return 1; }

        /* Creator мог ещё не успеть создать _2 - ждём до 500 мс
           Ждём только ENOENT, прочие ошибки - сразу выход. */
        mqd_t q2 = (mqd_t)-1;
        for (int i = 0; i < 50 && q2 == (mqd_t)-1 && !g_stop; i++) {
            q2 = mq_open(q2_name, O_RDWR | O_NONBLOCK);
            if (q2 == (mqd_t)-1) {
                if (errno != ENOENT) break;
                usleep(10000);       /* 10 мс; прерывается сигналом */
            }
        } // _2 так и не открылась
        if (q2 == (mqd_t)-1) {
            if (!g_stop) perror("mq_open q2");
            mq_close(q1);
            return g_stop ? 0 : 1;
        }

        mq_send = q1;                /* шлём в /name_1 */
        mq_recv = q2;                /* принимаем из /name_2 */
        is_creator = 0;
        printf("[joiner] attached. send -> %s, recv <- %s\n", q1_name, q2_name);
    }
    else if (q1 == (mqd_t)-1) {
        perror("mq_open q1");
        return 1;
    }
    else {  // _1 создана нами -> мы CREATOR
        // создать _2 
        mqd_t q2 = mq_open(q2_name, O_RDWR | O_CREAT | O_NONBLOCK,
                           0600, &attr);
        if (q2 == (mqd_t)-1) {
            perror("mq_open q2");
            mq_close(q1);
            mq_unlink(q1_name);      /* откат только что созданного */
            return 1;
        } 
        mq_recv = q1;                /* принимаем из /name_1 */
        mq_send = q2;                /* шлём в /name_2 */
        is_creator = 1;         // удаляем очереди при выходе
        printf("[creator] created. recv <- %s, send -> %s\n", q1_name, q2_name);
    }

    printf("Type messages and press Enter. Ctrl+C to quit.\n");
    fflush(stdout);

    char linebuf[MAX_MSG]; //накопитель текущей вводимой строки
    size_t linelen = 0;
    int got_end = 0;

    // главный цикл: пока не сигнал и не получен END
    while (!g_stop && !got_end) {
        // ждём готовности stdin или очереди приёма (бесконечно)
        struct pollfd pfds[2];
        pfds[0].fd = STDIN_FILENO;
        pfds[0].events = POLLIN;
        pfds[1].fd = (int)mq_recv;   
        pfds[1].events = POLLIN;

        int r = poll(pfds, 2, -1);
        if (r < 0) {
            if (errno == EINTR) continue;   /* сигнал - проверим g_stop */
            perror("poll");
            g_stop = 1;                     /* выходим с уведомлением END */
            break;
        }

        // ошибка/невалидный fd на очереди - выходим
        if (pfds[1].revents & (POLLERR | POLLHUP | POLLNVAL)) {
            fprintf(stderr, "recv queue poll error (revents=0x%x)\n",
                    pfds[1].revents);
            g_stop = 1;
            break;
        }

        // есть сообщения в очереди - вычитываем все до EAGAIN
        if (pfds[1].revents & POLLIN) {
            for (;;) {
                char buf[MAX_MSG];
                unsigned int prio;
                int rr = recv_msg(mq_recv, buf, sizeof(buf), &prio);
                if (rr == 0) break;             /* очередь пуста */
                if (rr < 0) { g_stop = 1; break; }
                if (prio == PRIO_END) { got_end = 1; continue; }
                printf("[other]: %s\n", buf);
                fflush(stdout);
            }
            if (got_end) {
                printf("\n[other side ended chat]\n");
                break;
            }
        }

        // невалидный stdin - выходим
        if (pfds[0].revents & POLLNVAL) {
            fprintf(stderr, "stdin poll error (POLLNVAL)\n");
            g_stop = 1;
            break;
        }

        int eof = 0;
        // есть ввод от пользователя - читаем
        if (pfds[0].revents & POLLIN) {
            char tmp[1024];
            ssize_t n = read(STDIN_FILENO, tmp, sizeof(tmp));
            if (n == 0) {
                eof = 1;                        /* Ctrl+D / конец пайпа */
            } else if (n < 0) {
                if (errno != EINTR) {           /* EINTR - не EOF*/
                    perror("read(stdin)");
                    eof = 1;
                }
            } else { // обрабатываем байты по одному
                for (ssize_t i = 0; i < n && !g_stop; i++) {
                    char c = tmp[i];
                    if (c == '\n') { // конец строки - отправить накопленное
                        if (linelen > 0)
                            send_chunk(mq_send, linebuf, linelen, -1);
                        linelen = 0;
                    } else if (c == '\r') {

                    } else {
                        /* Буфер полон - отправляем кусок, не разрезая
                         * UTF-8, остаток сдвигаем в начало. */
                        if (linelen == sizeof(linebuf) - 1) {
                            size_t cut = utf8_safe_cut(linebuf, linelen);
                            if (send_chunk(mq_send, linebuf, cut, -1) < 0) {
                                linelen = 0;
                                break;
                            }
                            memmove(linebuf, linebuf + cut, linelen - cut);
                            linelen -= cut;
                        }
                        linebuf[linelen++] = c;
                    }
                }
            }
        }

        if (!eof && !(pfds[0].revents & POLLIN) &&
            (pfds[0].revents & (POLLHUP | POLLERR))) {
            eof = 1;
        }
        if (eof) {  // EOF - доотправить недонабранную строку и выйти
            if (linelen > 0)
                send_chunk(mq_send, linebuf, linelen, 1000);
            g_stop = 1;
        }
    }

    // вышли сами (сигнал/EOF/ошибка) - уведомить собеседника END'ом;
    // если END уже получен - не шлём (собеседник сам его отправил)
    if (g_stop && !got_end) {
        printf("\n[sending END to other side...]\n");
        fflush(stdout);
        // ограниченное ожидание (1 с): очередь может быть полна,
        // а собеседник - не читать; не виснем навсегда
        send_msg(mq_send, "(end)", PRIO_END, 1000);
    }
    // закрываем дескрипторы очередей
    mq_close(mq_send);
    mq_close(mq_recv);

    // удалить очереди обязан creator, joiner - нет
    if (is_creator) {
        /* mq_unlink помечает очередь на удаление: она исчезнет,
         когда все процессы закроют дескрипторы, joiner
         успеет дочитать END даже после нашего unlink. */
        mq_unlink(q1_name);
        mq_unlink(q2_name);
        printf("[creator] queues unlinked\n");
    }
    return 0;
}