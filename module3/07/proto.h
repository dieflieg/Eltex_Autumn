#ifndef PROTO_H
#define PROTO_H

#include <stdint.h>
#include <stddef.h>
#include <string.h>

#define DEFAULT_PORT   8888
#define MAX_NICK       32
#define MAX_FILE_SIZE  (4 * 1024 * 1024)
#define MAX_MSG_SIZE   (64 * 1024)
#define MAX_FRAME_SIZE (MAX_FILE_SIZE + 4096)

// === ТИПЫ КАДРОВ ===
#define T_MSG   0x01   // текстовое сообщение от клиента
#define T_JOIN  0x02   // клиент объявил себя (первый кадр после connect)
#define T_LEAVE 0x03   // клиент ушёл (отправитель — сервер)
#define T_FILE  0x04   // файл: имя + содержимое

// Размер заголовка кадра: 1 байт тип + 4 байта длина.
#define HDR_SIZE 5

static inline void put_u16(uint8_t *b, uint16_t v) {
    b[0] = (uint8_t)(v >> 8);
    b[1] = (uint8_t)v;
}

// Положить 32-битное значение в буфер (big-endian)
static inline void put_u32(uint8_t *b, uint32_t v) {
    b[0] = (uint8_t)(v >> 24);
    b[1] = (uint8_t)(v >> 16);
    b[2] = (uint8_t)(v >> 8);
    b[3] = (uint8_t)v;
}

// Прочитать 16-битное big-endian из буфера.
static inline uint16_t get_u16(const uint8_t *b) {
    return (uint16_t)((b[0] << 8) | b[1]);
}

// Прочитать 32-битное big-endian из буфера.
static inline uint32_t get_u32(const uint8_t *b) {
    return ((uint32_t)b[0] << 24) | ((uint32_t)b[1] << 16) |
           ((uint32_t)b[2] << 8)  |  (uint32_t)b[3];
}

// Собрать кадр в out (ёмкость out должна быть >= HDR_SIZE + plen).
// Возвращает размер записанного кадра.
static inline size_t build_frame(uint8_t type, const void *payload,
                                  size_t plen, uint8_t *out) {
    out[0] = type;
    put_u32(out + 1, (uint32_t)plen);
    if (plen && payload) memcpy(out + HDR_SIZE, payload, plen);
    return HDR_SIZE + plen;
}

#endif /* PROTO_H */