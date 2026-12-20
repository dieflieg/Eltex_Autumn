// ----------------------------------------------------------------------------
//  Задание 8. Захват копий UDP-сегментов через RAW-сокет (AF_PACKET).
//  Фильтры: chat (задание 6: порт 8888 + magic "CHAT"), dns (порт 53),
//           all (весь UDP), port=N (произвольный порт).
//  По окончании сеанса дамп на экран и/или в файл: время от начала захвата,
//  MAC src/dst, IP src/dst, UDP-порты src/dst + расшифровка payload.
//
//  СБОРКА: gcc -Wall -Wextra -O2 -o udp_sniff udp_sniff.c
//  ЗАПУСК: sudo ./udp_sniff -f chat -i enp0s8 -t 30 -o chat.txt
//          (или без sudo: sudo setcap cap_net_raw+ep ./udp_sniff)
// ----------------------------------------------------------------------------
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <getopt.h>
#include <poll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <netinet/udp.h>
#include <arpa/inet.h>
#include <net/ethernet.h>
#include <netpacket/packet.h>
#include <net/if.h>

#ifndef ETH_P_ALL
#define ETH_P_ALL 0x0003
#endif

// === Параметры протокола из задания 6 ===
#define CHAT_PORT     8888
#define CHAT_MAGIC    0x43484154u   // "CHAT"
#define CHAT_NAME_OFF 16            // sender_name[32] после 4x uint32
#define CHAT_NAME_LEN 32
#define CHAT_TEXT_OFF 48            // text[1024]
#define DNS_PORT      53
#define MAX_RECORDS   200000

enum filter { F_CHAT, F_DNS, F_ALL, F_PORT };
static const char *fname[] = { "chat", "dns", "all", "port" };

static volatile sig_atomic_t g_stop = 0;
static void on_signal(int s) { (void)s; g_stop = 1; }

typedef struct {
    double        t;                    // секунд от начала захвата
    unsigned char smac[6], dmac[6];
    char          sip[INET_ADDRSTRLEN], dip[INET_ADDRSTRLEN];
    uint16_t      sport, dport;
    size_t        plen;                 // байт payload UDP
    char          info[384];            // расшифровка
} Record;

static Record *recs; static size_t nrecs, caprecs;
static unsigned long long seen_udp = 0;
static struct timespec t0;

static double now_rel(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)(ts.tv_sec - t0.tv_sec) + (double)(ts.tv_nsec - t0.tv_nsec) / 1e9;
}

static void sanitize(char *s) {
    for (; *s; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '\t') continue;
        if (c < 0x20 || c == 0x7F) *s = '?';
    }
}

static void mac_str(const unsigned char *m, char *out) {
    sprintf(out, "%02x:%02x:%02x:%02x:%02x:%02x",
            m[0], m[1], m[2], m[3], m[4], m[5]);
}

static uint32_t rd_u32(const uint8_t *p) {
    uint32_t v; memcpy(&v, p, 4); return ntohl(v);
}

// === Расшифровка пакета задания 6 ===
static void chat_info(const uint8_t *p, size_t len, char *out, size_t osz) {
    if (len < 16) { snprintf(out, osz, "CHAT (short)"); return; }
    uint32_t id = rd_u32(p + 4), seq = rd_u32(p + 8), type = rd_u32(p + 12);
    const char *tn = type == 0x4A ? "JOIN" : type == 0x4C ? "LEAVE" :
                     type == 0x4D ? "MSG"  : type == 0x50 ? "PING"  : "?";
    char name[CHAT_NAME_LEN + 1] = "";
    if (len >= CHAT_NAME_OFF + CHAT_NAME_LEN) {
        memcpy(name, p + CHAT_NAME_OFF, CHAT_NAME_LEN);
        name[CHAT_NAME_LEN] = 0;
        sanitize(name);
    }
    if (type == 0x4D && len > CHAT_TEXT_OFF) {
        char text[1025];
        size_t tl = len - CHAT_TEXT_OFF;
        if (tl > 1024) tl = 1024;
        memcpy(text, p + CHAT_TEXT_OFF, tl);
        text[tl] = 0;
        sanitize(text);
        snprintf(out, osz, "CHAT %s id=0x%08X seq=%u name=\"%s\" text=\"%s\"",
                 tn, id, seq, name, text);
    } else {
        snprintf(out, osz, "CHAT %s id=0x%08X seq=%u name=\"%s\"",
                 tn, id, seq, name);
    }
}

// === Минимальный разбор DNS (заголовок + первый вопрос) ===
static void dns_info(const uint8_t *p, size_t len, char *out, size_t osz) {
    if (len < 12) { snprintf(out, osz, "DNS (short)"); return; }
    uint16_t id    = (uint16_t)((p[0] << 8) | p[1]);
    uint16_t flags = (uint16_t)((p[2] << 8) | p[3]);
    uint16_t qd    = (uint16_t)((p[4] << 8) | p[5]);
    uint16_t an    = (uint16_t)((p[6] << 8) | p[7]);
    int qr = (flags >> 15) & 1, opcode = (flags >> 11) & 0xF, rcode = flags & 0xF;

    char qname[256] = ""; uint16_t qtype = 0;
    if (qd > 0) {
        size_t off = 12, ol = 0; int ok = 1;
        while (off < len) {
            uint8_t l = p[off];
            if (l == 0) { off++; break; }
            if ((l & 0xC0) == 0xC0) { ok = 0; break; }   /* compression ptr */
            if (l > 63 || off + 1 + l > len) { ok = 0; break; }
            if (ol && ol < sizeof(qname) - 1) qname[ol++] = '.';
            if (ol + l >= sizeof(qname)) { ok = 0; break; }
            memcpy(qname + ol, p + off + 1, l);
            ol += l; qname[ol] = 0;
            off += 1 + l;
        }
        if (ok && off + 4 <= len) qtype = (uint16_t)((p[off] << 8) | p[off + 1]);
        sanitize(qname);
    }
    const char *qt = qtype == 1 ? "A" : qtype == 28 ? "AAAA" : qtype == 5 ? "CNAME" :
                     qtype == 15 ? "MX" : qtype == 16 ? "TXT" : qtype == 12 ? "PTR" : "?";
    if (qr)
        snprintf(out, osz, "DNS response id=0x%04x rcode=%u answers=%u q=%s",
                 id, rcode, an, qname);
    else
        snprintf(out, osz, "DNS query id=0x%04x opcode=%u %s? %s",
                 id, opcode, qt, qname);
}

// === Ethernet -> IPv4 -> UDP. Заполняет Record, возвращает payload. ===
static int parse_udp(const uint8_t *buf, ssize_t n, Record *r,
                     const uint8_t **payload) {
    if (n < (ssize_t)(sizeof(struct ether_header) + sizeof(struct iphdr)
                      + sizeof(struct udphdr))) return 0;
    const struct ether_header *eh = (const struct ether_header *)buf;
    if (ntohs(eh->ether_type) != ETHERTYPE_IP) return 0;

    const struct iphdr *ip = (const struct iphdr *)(buf + sizeof(*eh));
    if (ip->version != 4 || ip->ihl < 5) return 0;
    size_t ihl = (size_t)ip->ihl * 4;
    size_t iplen = ntohs(ip->tot_len);
    size_t cap_ip = (size_t)n - sizeof(*eh);
    if (iplen > cap_ip) iplen = cap_ip;          // усечённый захват
    if (iplen < ihl + 8) return 0;
    if (ip->protocol != IPPROTO_UDP) return 0;
    if ((ntohs(ip->frag_off) & 0x3FFF) != 0) return 0;  // фрагменты пропускаем

    const struct udphdr *u = (const struct udphdr *)((const uint8_t *)ip + ihl);
    size_t ulen = ntohs(u->len);
    if (ulen < 8) return 0;
    if (ulen > iplen - ihl) ulen = iplen - ihl;

    memcpy(r->smac, eh->ether_shost, 6);
    memcpy(r->dmac, eh->ether_dhost, 6);
    inet_ntop(AF_INET, &ip->saddr, r->sip, sizeof(r->sip));
    inet_ntop(AF_INET, &ip->daddr, r->dip, sizeof(r->dip));
    r->sport = ntohs(u->source);
    r->dport = ntohs(u->dest);
    r->plen  = ulen - 8;
    r->t     = now_rel();
    *payload = (const uint8_t *)u + 8;
    return 1;
}

static enum filter g_filter = F_CHAT;
static uint16_t    g_fport  = 0;

static int match(const Record *r, const uint8_t *p) {
    switch (g_filter) {
    case F_ALL:  return 1;
    case F_PORT: return r->sport == g_fport || r->dport == g_fport;
    case F_DNS:  return r->sport == DNS_PORT || r->dport == DNS_PORT;
    case F_CHAT:
        if (r->sport != CHAT_PORT && r->dport != CHAT_PORT) return 0;
        if (r->plen < 4) return 0;
        return rd_u32(p) == CHAT_MAGIC;   // только наш протокол, не чужой :8888
    }
    return 0;
}

static int add_record(const Record *r) {
    if (nrecs >= MAX_RECORDS) return -1;
    if (nrecs == caprecs) {
        size_t nc = caprecs ? caprecs * 2 : 256;
        if (nc > MAX_RECORDS) nc = MAX_RECORDS;
        Record *tmp = realloc(recs, nc * sizeof(*recs));
        if (!tmp) return -1;
        recs = tmp; caprecs = nc;
    }
    recs[nrecs++] = *r;
    return 0;
}

static void format_line(const Record *r, char *out, size_t osz) {
    char sm[18], dm[18];
    mac_str(r->smac, sm);
    mac_str(r->dmac, dm);
    snprintf(out, osz, "%9.3f  %s -> %s  %s:%u -> %s:%u  payload=%zu | %s",
             r->t, sm, dm, r->sip, r->sport, r->dip, r->dport, r->plen, r->info);
}

static void dump(FILE *f, const char *iface, double dur) {
    fprintf(f, "# UDP capture: filter=%s", fname[g_filter]);
    if (g_filter == F_PORT) fprintf(f, "=%u", g_fport);
    fprintf(f, " iface=%s duration=%.3fs matched=%zu udp_total=%llu\n",
            iface ? iface : "any", dur, nrecs, seen_udp);
    fprintf(f, "# time(s)  src_MAC -> dst_MAC  src_IP:port -> dst_IP:port  bytes | info\n");
    for (size_t i = 0; i < nrecs; i++) {
        char line[640];
        format_line(&recs[i], line, sizeof(line));
        fprintf(f, "%s\n", line);
    }
}

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s [-f chat|dns|all|port=N] [-i iface] [-t sec] [-n count]\n"
        "          [-o file] [-l] [-q]\n"
        "  -f  фильтр (по умолчанию chat — задание 6)\n"
        "  -i  интерфейс (по умолчанию все)\n"
        "  -t  длительность захвата, сек\n"
        "  -n  остановить после N совпавших пакетов\n"
        "  -o  сохранить дамп в файл\n"
        "  -l  печатать пакеты и вживую (не только в конце)\n"
        "  -q  не выводить дамп на экран (только в файл)\n", prog);
}

int main(int argc, char **argv) {
    const char *iface = NULL, *outfile = NULL;
    double limit_t = 0; size_t limit_n = 0;
    int live = 0, quiet = 0, opt;

    while ((opt = getopt(argc, argv, "f:i:t:n:o:lqh")) != -1) {
        switch (opt) {
        case 'f':
            if      (!strcmp(optarg, "chat")) g_filter = F_CHAT;
            else if (!strcmp(optarg, "dns"))  g_filter = F_DNS;
            else if (!strcmp(optarg, "all"))  g_filter = F_ALL;
            else if (!strncmp(optarg, "port=", 5)) {
                g_filter = F_PORT;
                g_fport = (uint16_t)strtoul(optarg + 5, NULL, 10);
            } else { usage(argv[0]); return 1; }
            break;
        case 'i': iface = optarg; break;
        case 't': limit_t = strtod(optarg, NULL); break;
        case 'n': limit_n = strtoul(optarg, NULL, 10); break;
        case 'o': outfile = optarg; break;
        case 'l': live = 1; break;
        case 'q': quiet = 1; break;
        default: usage(argv[0]); return 1;
        }
    }

    struct sigaction sa = {0};
    sa.sa_handler = on_signal;               // без SA_RESTART: poll прервётся
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    int s = socket(AF_PACKET, SOCK_RAW, htons(ETH_P_ALL));
    if (s < 0) {
        perror("socket(AF_PACKET)");
        fprintf(stderr, "нужен root или CAP_NET_RAW: "
                        "sudo setcap cap_net_raw+ep %s\n", argv[0]);
        return 1;
    }
    if (iface) {
        unsigned ifi = if_nametoindex(iface);
        if (!ifi) { fprintf(stderr, "no iface %s\n", iface); return 1; }
        struct sockaddr_ll sll = {0};
        sll.sll_family   = AF_PACKET;
        sll.sll_protocol = htons(ETH_P_ALL);
        sll.sll_ifindex  = (int)ifi;
        if (bind(s, (struct sockaddr *)&sll, sizeof(sll)) < 0) {
            perror("bind"); return 1;
        }
    }
    int rcvbuf = 4 * 1024 * 1024;
    setsockopt(s, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

    fprintf(stderr, "[sniff] filter=%s iface=%s; Ctrl+C или -t/-n для остановки\n",
            fname[g_filter], iface ? iface : "any");
    clock_gettime(CLOCK_MONOTONIC, &t0);

    while (!g_stop) {
        int timeout = -1;
        if (limit_t > 0) {
            double left = limit_t - now_rel();
            if (left <= 0) break;
            timeout = (int)(left * 1000) + 1;
        }
        struct pollfd pfd = { .fd = s, .events = POLLIN };
        int pr = poll(&pfd, 1, timeout);
        if (pr < 0) { if (errno == EINTR) continue; perror("poll"); break; }
        if (pr == 0) break;                          /* -t истёк */

        uint8_t buf[65536];
        ssize_t n = recv(s, buf, sizeof(buf), 0);
        if (n < 0) { if (errno == EINTR) continue; perror("recv"); break; }

        Record r; const uint8_t *p;
        if (!parse_udp(buf, n, &r, &p)) continue;
        seen_udp++;
        if (!match(&r, p)) continue;

        r.info[0] = 0;
        if      (g_filter == F_CHAT) chat_info(p, r.plen, r.info, sizeof(r.info));
        else if (g_filter == F_DNS)  dns_info (p, r.plen, r.info, sizeof(r.info));
        else snprintf(r.info, sizeof(r.info), "UDP %zu bytes", r.plen);

        if (add_record(&r) < 0) { fprintf(stderr, "record limit\n"); break; }
        if (live) {
            char line[640];
            format_line(&r, line, sizeof(line));
            printf("%s\n", line); fflush(stdout);
        }
        if (limit_n && nrecs >= limit_n) break;
    }

    double dur = now_rel();
    if (!quiet) dump(stdout, iface, dur);
    if (outfile) {
        FILE *f = fopen(outfile, "w");
        if (!f) perror(outfile);
        else { dump(f, iface, dur); fclose(f);
               fprintf(stderr, "[sniff] saved %zu records -> %s\n", nrecs, outfile); }
    }
    fprintf(stderr, "[sniff] done: %.3fs, matched=%zu, udp_total=%llu\n",
            dur, nrecs, seen_udp);
    free(recs);
    close(s);
    return 0;
}