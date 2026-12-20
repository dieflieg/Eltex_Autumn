#ifndef PROTO_H
#define PROTO_H

#include <stdint.h>
#include <stddef.h>
#include <string.h>

#define DEFAULT_PORT   8888
#define MAX_NICK       32
#define MAX_FILE_SIZE  (4 * 1024 * 1024)       // 4 MiB — предел на файл
#define MAX_MSG_SIZE   (64 * 1024)             // 64 KiB — предел на текст
#define MAX_FRAME_SIZE (MAX_FILE_SIZE + 4096)  // заголовки + запас

// Типы кадров
#define T_MSG   0x01
#define T_JOIN  0x02
#define T_LEAVE 0x03
#define T_FILE  0x04

// Кадр: [type:1][len:4 BE][payload:len]
#define HDR_SIZE 5

static inline void put_u16(uint8_t *b, uint16_t v) {
    b[0] = (uint8_t)(v >> 8); b[1] = (uint8_t)v;
}
static inline void put_u32(uint8_t *b, uint32_t v) {
    b[0] = (uint8_t)(v >> 24); b[1] = (uint8_t)(v >> 16);
    b[2] = (uint8_t)(v >> 8);  b[3] = (uint8_t)v;
}
static inline uint16_t get_u16(const uint8_t *b) {
    return (uint16_t)((b[0] << 8) | b[1]);
}
static inline uint32_t get_u32(const uint8_t *b) {
    return ((uint32_t)b[0] << 24) | ((uint32_t)b[1] << 16) |
           ((uint32_t)b[2] << 8)  |  (uint32_t)b[3];
}

// Собирает кадр в out; out должен быть >= HDR_SIZE+plen. Возвращает размер.
static inline size_t build_frame(uint8_t type, const void *payload,
                                  size_t plen, uint8_t *out) {
    out[0] = type;
    put_u32(out + 1, (uint32_t)plen);
    if (plen && payload) memcpy(out + HDR_SIZE, payload, plen);
    return HDR_SIZE + plen;
}

#endif