#ifndef VECTRA_UTF8_H
#define VECTRA_UTF8_H

#include <stdint.h>

/* UTF-8 decoding for the string functions. A string is read as a sequence
   of characters; a byte that does not start a well-formed sequence counts
   as one character of its own, decoded to VEC_UTF8_INVALID + byte, which is
   outside the Unicode range. Such a byte is never equal to a character of a
   pattern, has no class and no case, and is copied through unchanged, so
   text in another encoding passes through the string functions intact. */

#define VEC_UTF8_INVALID 0x110000u

/* Decode the character at p (p < end). Returns its length in bytes (>= 1)
   and stores its code point in *cp. */
static inline int vec_utf8_decode(const unsigned char *p,
                                  const unsigned char *end, uint32_t *cp) {
    uint32_t c = p[0];
    if (c < 0x80) { *cp = c; return 1; }
    int n;
    uint32_t v, min;
    if (c >= 0xC2 && c <= 0xDF)      { n = 2; v = c & 0x1F; min = 0x80; }
    else if ((c & 0xF0) == 0xE0)     { n = 3; v = c & 0x0F; min = 0x800; }
    else if (c >= 0xF0 && c <= 0xF4) { n = 4; v = c & 0x07; min = 0x10000; }
    else { *cp = VEC_UTF8_INVALID + c; return 1; }
    if (end - p < n) { *cp = VEC_UTF8_INVALID + c; return 1; }
    for (int i = 1; i < n; i++) {
        if ((p[i] & 0xC0) != 0x80) { *cp = VEC_UTF8_INVALID + c; return 1; }
        v = (v << 6) | (p[i] & 0x3F);
    }
    if (v < min || v > 0x10FFFF || (v >= 0xD800 && v <= 0xDFFF)) {
        *cp = VEC_UTF8_INVALID + c;
        return 1;
    }
    *cp = v;
    return n;
}

/* Length in bytes of the character at p (p < end). */
static inline int vec_utf8_char_len(const unsigned char *p,
                                    const unsigned char *end) {
    if (p[0] < 0x80) return 1;
    uint32_t cp;
    return vec_utf8_decode(p, end, &cp);
}

/* Decode the character that ends just before p (begin < p). Returns its
   length in bytes. */
static inline int vec_utf8_decode_before(const unsigned char *begin,
                                         const unsigned char *p,
                                         uint32_t *cp) {
    const unsigned char *q = p - 1;
    while (q > begin && p - q < 4 && (*q & 0xC0) == 0x80) q--;
    int n = vec_utf8_decode(q, p, cp);
    if (n == (int)(p - q)) return n;
    *cp = VEC_UTF8_INVALID + p[-1];
    return 1;
}

/* Encode a Unicode code point (cp <= 0x10FFFF) at out; returns its length. */
static inline int vec_utf8_encode(uint32_t cp, unsigned char *out) {
    if (cp < 0x80) { out[0] = (unsigned char)cp; return 1; }
    if (cp < 0x800) {
        out[0] = (unsigned char)(0xC0 | (cp >> 6));
        out[1] = (unsigned char)(0x80 | (cp & 0x3F));
        return 2;
    }
    if (cp < 0x10000) {
        out[0] = (unsigned char)(0xE0 | (cp >> 12));
        out[1] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
        out[2] = (unsigned char)(0x80 | (cp & 0x3F));
        return 3;
    }
    out[0] = (unsigned char)(0xF0 | (cp >> 18));
    out[1] = (unsigned char)(0x80 | ((cp >> 12) & 0x3F));
    out[2] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
    out[3] = (unsigned char)(0x80 | (cp & 0x3F));
    return 4;
}

/* Number of characters in s[0..len). */
static inline int64_t vec_utf8_count(const char *s, int64_t len) {
    const unsigned char *p = (const unsigned char *)s, *end = p + len;
    int64_t n = 0;
    while (p < end) { p += vec_utf8_char_len(p, end); n++; }
    return n;
}

/* Whether s[0..len) holds only ASCII bytes. */
static inline int vec_utf8_is_ascii(const char *s, int64_t len) {
    for (int64_t i = 0; i < len; i++)
        if ((unsigned char)s[i] >= 0x80) return 0;
    return 1;
}

#endif /* VECTRA_UTF8_H */
