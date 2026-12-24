#include "expr.h"
#include "array.h"
#include "scalar_ops.h"
#include "coerce.h"
#include "error.h"
#include "string_distance.h"
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include "utf8.h"
#include "unicode_tables.h"
#include "vec_regex.h"
#include "vec_omp.h"

/* Strings are UTF-8 and the string functions count and match whole
   characters (Unicode code points), as base R does: nchar() and substr()
   count characters, a regex `.` or bracket expression matches one character,
   and case conversion maps every letter that has another case. */

/* A growing byte buffer that becomes the data of a string column. */
typedef struct {
    char   *data;
    int64_t len, cap;
} StrBuf;

static void strbuf_put(StrBuf *b, const char *p, int64_t n) {
    if (n <= 0) return;
    if (b->len + n > b->cap) {
        int64_t cap = b->cap ? b->cap * 2 : 256;
        while (cap < b->len + n) cap *= 2;
        char *nd = (char *)realloc(b->data, (size_t)cap);
        if (!nd) { free(b->data); vectra_error("alloc failed for string result"); }
        b->data = nd;
        b->cap = cap;
    }
    memcpy(b->data + b->len, p, (size_t)n);
    b->len += n;
}

/* A string column of n rows whose offsets and validity the caller fills
   while appending the row values to a StrBuf. */
static VecArray *string_out_alloc(int64_t n) {
    VecArray *out = (VecArray *)malloc(sizeof(VecArray));
    if (!out) vectra_error("alloc failed for string result");
    *out = vec_array_alloc(VEC_STRING, n);
    return out;
}

/* Hand the bytes collected in b to the column as its data. */
static void string_out_finish(VecArray *out, StrBuf *b, int64_t n) {
    out->buf.str.offsets[n] = b->len;
    if (b->data) {
        free(out->buf.str.data);
        out->buf.str.data = b->data;
    }
    out->buf.str.data_len = b->len;
    b->data = NULL;
}

static VecRegex *regex_compile_or_error(const char *fn, const char *pattern,
                                        int fixed, int ignore_case) {
    char reason[128];
    int flags = (fixed ? VEC_RE_LITERAL : 0) | (ignore_case ? VEC_RE_ICASE : 0);
    VecRegex *re = vec_regex_compile(pattern, flags, reason, sizeof(reason));
    if (!re)
        vectra_error("%s: invalid regular expression '%s', reason '%s'",
                     fn, pattern, reason);
    return re;
}

static VecRegexScratch *regex_scratch_or_error(VecRegex *re, const char *fn) {
    VecRegexScratch *sc = vec_regex_scratch_new(re);
    if (!sc) {
        vec_regex_free(re);
        vectra_error("%s: alloc failed", fn);
    }
    return sc;
}

/* The highest group a replacement string refers to (\1 .. \9), or 0. */
static int replacement_max_group(const char *rep, int64_t rlen) {
    int max = 0;
    for (int64_t j = 0; j + 1 < rlen; j++) {
        if (rep[j] != '\\') continue;
        if (rep[j + 1] >= '1' && rep[j + 1] <= '9' && rep[j + 1] - '0' > max)
            max = rep[j + 1] - '0';
        j++;
    }
    return max;
}

/* Append a replacement for one match in s. Read as base R reads it: \1 to
   \9 stand for the text of a group (nothing if the group took no part), a
   backslash before any other character gives that character, and a single
   backslash at the end is dropped. */
static void replacement_put(StrBuf *b, const char *rep, int64_t rlen,
                            const char *s, const int64_t *caps, int ncap) {
    for (int64_t j = 0; j < rlen; ) {
        if (rep[j] != '\\') {
            int64_t k = j;
            while (k < rlen && rep[k] != '\\') k++;
            strbuf_put(b, rep + j, k - j);
            j = k;
        } else if (j + 1 >= rlen) {
            j++;
        } else if (rep[j + 1] >= '1' && rep[j + 1] <= '9') {
            int g = rep[j + 1] - '0';
            if (g < ncap && caps[2 * g] >= 0)
                strbuf_put(b, s + caps[2 * g], caps[2 * g + 1] - caps[2 * g]);
            j += 2;
        } else {
            strbuf_put(b, rep + j + 1, 1);
            j += 2;
        }
    }
}

/* toupper() / tolower(): every character with a one-to-one mapping to the
   other case is replaced by it. */
static VecArray *case_convert(const VecArray *s, int to_upper) {
    VecArray *out = vec_coerce(s, VEC_STRING);
    char *d = out->buf.str.data;
    int64_t dlen = out->buf.str.data_len;
    if (vec_utf8_is_ascii(d, dlen)) {
        for (int64_t i = 0; i < dlen; i++) {
            unsigned char c = (unsigned char)d[i];
            if (to_upper) { if (c >= 'a' && c <= 'z') d[i] = (char)(c - 32); }
            else          { if (c >= 'A' && c <= 'Z') d[i] = (char)(c + 32); }
        }
        return out;
    }
    /* A mapped character can take more or fewer bytes than the original. */
    StrBuf b = {NULL, 0, 0};
    int64_t n = s->length;
    for (int64_t i = 0; i < n; i++) {
        out->buf.str.offsets[i] = b.len;
        if (!vec_array_is_valid(s, i)) continue;
        const unsigned char *p = (const unsigned char *)s->buf.str.data +
                                 s->buf.str.offsets[i];
        const unsigned char *end = (const unsigned char *)s->buf.str.data +
                                   s->buf.str.offsets[i + 1];
        while (p < end) {
            uint32_t cp;
            int len = vec_utf8_decode(p, end, &cp);
            uint32_t m = (cp >= VEC_UTF8_INVALID) ? cp
                       : to_upper ? vec_uc_toupper(cp) : vec_uc_tolower(cp);
            if (m == cp) {
                strbuf_put(&b, (const char *)p, len);
            } else {
                unsigned char enc[4];
                strbuf_put(&b, (const char *)enc, vec_utf8_encode(m, enc));
            }
            p += len;
        }
    }
    string_out_finish(out, &b, n);
    return out;
}

/* Thin wrappers around shared implementations in string_distance.h,
   preserving the call-site names used throughout this file. */
static int64_t levenshtein_distance(const char *s, int64_t len_s,
                                     const char *t, int64_t len_t,
                                     int64_t max_dist) {
    return strdist_levenshtein(s, len_s, t, len_t, max_dist);
}

static int64_t dl_distance(const char *s, int64_t len_s,
                            const char *t, int64_t len_t,
                            int64_t max_dist) {
    return strdist_dl(s, len_s, t, len_t, max_dist);
}

static double jaro_winkler_sim(const char *s, int64_t len_s,
                                const char *t, int64_t len_t) {
    return strdist_jaro_winkler(s, len_s, t, len_t);
}

/* %in% helpers: read a numeric operand cell as the comparison key bits.
 * For VEC_DOUBLE keys, -0.0 is normalized to +0.0 so it hashes and compares
 * equal to +0.0 (matching R); an int64/bool operand promotes to double. For
 * VEC_INT64 keys, a bool operand promotes to int64. Both produce an 8-byte key
 * so one bit-keyed hash set serves both numeric comparison types. */
static inline uint64_t in_key_from_operand(const VecArray *o, int64_t i,
                                           VecType set_type) {
    uint64_t bits;
    if (set_type == VEC_DOUBLE) {
        double v = (o->type == VEC_DOUBLE) ? o->buf.dbl[i]
                 : (o->type == VEC_INT64)  ? (double)o->buf.i64[i]
                 :                           (double)o->buf.bln[i];
        if (v == 0.0) v = 0.0; /* collapse -0.0 to +0.0 */
        memcpy(&bits, &v, sizeof(bits));
    } else {
        int64_t v = (o->type == VEC_INT64) ? o->buf.i64[i]
                  : (o->type == VEC_DOUBLE) ? (int64_t)o->buf.dbl[i]
                  :                           (int64_t)o->buf.bln[i];
        memcpy(&bits, &v, sizeof(bits));
    }
    return bits;
}

static inline uint64_t in_key_hash(uint64_t bits) {
    return bits * 0x00000100000001B3ULL ^ 0xcbf29ce484222325ULL;
}

/* 1-based position of a string among a factor's levels, or 0 when it is none of
   them. expr->set_str holds the levels in byte order, expr->set_i64 the
   position of each. */
static int64_t level_rank(const VecExpr *expr, const char *s, int64_t len) {
    int64_t lo = 0, hi = expr->n_set;
    while (lo < hi) {
        int64_t mid = lo + (hi - lo) / 2;
        const char *lev = expr->set_str[mid];
        int64_t llen = (int64_t)strlen(lev);
        int64_t m = len < llen ? len : llen;
        int cmp = m > 0 ? memcmp(s, lev, (size_t)m) : 0;
        if (cmp == 0) cmp = (len > llen) - (len < llen);
        if (cmp == 0) return expr->set_i64[mid];
        if (cmp < 0) hi = mid; else lo = mid + 1;
    }
    return 0;
}

VecArray *vec_expr_eval_string(VecExprKind op, const VecExpr *expr,
                                const VecBatch *batch) {
    switch (op) {
    case EXPR_NCHAR: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING)
            vectra_error("nchar: argument must be string");
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_INT64, s->length);
        for (int64_t i = 0; i < s->length; i++) {
            if (!vec_array_is_valid(s, i)) {
                vec_array_set_null(out, i);
            } else {
                vec_array_set_valid(out, i);
                int64_t so = s->buf.str.offsets[i];
                out->buf.i64[i] = vec_utf8_count(
                    s->buf.str.data + so, s->buf.str.offsets[i + 1] - so);
            }
        }
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_SUBSTR: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        VecArray *start_a = vec_expr_eval(expr->left, batch);
        VecArray *stop_a = vec_expr_eval(expr->right, batch);
        if (s->type != VEC_STRING)
            vectra_error("substr: first argument must be string");
        int64_t n = s->length;

        /* Positions count characters and are 1-based, both ends included;
           a start below 1 reads from the first character. */
        VecArray *out = string_out_alloc(n);
        StrBuf b = {NULL, 0, 0};
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = b.len;
            if (!vec_array_is_valid(s, i) ||
                !vec_array_is_valid(start_a, i) ||
                !vec_array_is_valid(stop_a, i)) {
                vec_array_set_null(out, i);
                continue;
            }
            vec_array_set_valid(out, i);
            int64_t st = (start_a->type == VEC_DOUBLE)
                         ? vec_d2i_saturate(start_a->buf.dbl[i])
                         : start_a->buf.i64[i];
            int64_t sp = (stop_a->type == VEC_DOUBLE)
                         ? vec_d2i_saturate(stop_a->buf.dbl[i])
                         : stop_a->buf.i64[i];
            int64_t skip = (st > 0) ? st - 1 : 0;
            if (sp <= skip) continue;
            int64_t take = sp - skip;
            const unsigned char *p = (const unsigned char *)s->buf.str.data +
                                     s->buf.str.offsets[i];
            const unsigned char *end = (const unsigned char *)s->buf.str.data +
                                       s->buf.str.offsets[i + 1];
            while (skip > 0 && p < end) { p += vec_utf8_char_len(p, end); skip--; }
            const unsigned char *q = p;
            while (take > 0 && q < end) { q += vec_utf8_char_len(q, end); take--; }
            strbuf_put(&b, (const char *)p, q - p);
        }
        string_out_finish(out, &b, n);

        vec_array_free(s); free(s);
        vec_array_free(start_a); free(start_a);
        vec_array_free(stop_a); free(stop_a);
        return out;
    }
    case EXPR_GREPL: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING)
            vectra_error("grepl: argument must be string");
        int64_t n = s->length;

        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_BOOL, n);

        /* One compiled pattern is shared; each thread searches with its own
           working memory. */
        VecRegex *re = regex_compile_or_error("grepl", expr->lit_str,
                                              expr->fixed, expr->ignore_case);
        /* 1: no working memory for a thread; 2: a search outgrew its own. */
        volatile int failed = 0;
        #ifdef _OPENMP
        #pragma omp parallel if(n > 1000)
        #endif
        {
            VecRegexScratch *sc = vec_regex_scratch_new(re);
            if (!sc) {
                #ifdef _OPENMP
                #pragma omp atomic write
                #endif
                failed = 1;
            }
            #ifdef _OPENMP
            #pragma omp for schedule(dynamic, 64)
            #endif
            for (int64_t i = 0; i < n; i++) {
                if (!sc || failed) continue;
                /* A missing string matches no pattern. */
                vec_array_set_valid(out, i);
                if (!vec_array_is_valid(s, i)) { out->buf.bln[i] = 0; continue; }
                int64_t so = s->buf.str.offsets[i];
                int found = vec_regex_search(re, sc, s->buf.str.data + so,
                                             s->buf.str.offsets[i + 1] - so,
                                             0, NULL, 0);
                if (found < 0) {
                    #ifdef _OPENMP
                    #pragma omp atomic write
                    #endif
                    failed = 2;
                    continue;
                }
                out->buf.bln[i] = (uint8_t)found;
            }
            vec_regex_scratch_free(sc);
        }
        vec_regex_free(re);
        if (failed == 2)
            vectra_error("grepl: the pattern needs too much memory on this input");
        if (failed) vectra_error("grepl: alloc failed");

        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_TOLOWER:
    case EXPR_TOUPPER: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING)
            vectra_error("%s: argument must be string",
                         op == EXPR_TOUPPER ? "toupper" : "tolower");
        VecArray *out = case_convert(s, op == EXPR_TOUPPER);
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_TRIMWS: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING) vectra_error("trimws: argument must be string");
        int64_t n = s->length;
        /* First pass: compute trimmed lengths */
        int64_t total = 0;
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(s, i)) continue;
            int64_t so = s->buf.str.offsets[i], eo = s->buf.str.offsets[i + 1];
            const char *p = s->buf.str.data + so;
            int64_t len = eo - so;
            int64_t start = 0, end = len;
            while (start < end && (p[start] == ' ' || p[start] == '\t' || p[start] == '\n' || p[start] == '\r')) start++;
            while (end > start && (p[end - 1] == ' ' || p[end - 1] == '\t' || p[end - 1] == '\n' || p[end - 1] == '\r')) end--;
            total += end - start;
        }
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_STRING, n);
        free(out->buf.str.data);
        out->buf.str.data = (char *)malloc((size_t)(total > 0 ? total : 1));
        out->buf.str.data_len = total;
        int64_t off = 0;
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = off;
            if (!vec_array_is_valid(s, i)) { vec_array_set_null(out, i); continue; }
            vec_array_set_valid(out, i);
            int64_t so = s->buf.str.offsets[i], eo = s->buf.str.offsets[i + 1];
            const char *p = s->buf.str.data + so;
            int64_t len = eo - so;
            int64_t start = 0, end = len;
            while (start < end && (p[start] == ' ' || p[start] == '\t' || p[start] == '\n' || p[start] == '\r')) start++;
            while (end > start && (p[end - 1] == ' ' || p[end - 1] == '\t' || p[end - 1] == '\n' || p[end - 1] == '\r')) end--;
            int64_t tlen = end - start;
            if (tlen > 0) memcpy(out->buf.str.data + off, p + start, (size_t)tlen);
            off += tlen;
        }
        out->buf.str.offsets[n] = off;
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_LEVEL_RANK: {
        VecArray *o = vec_expr_eval(expr->operand, batch);
        int64_t n = o->length;
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_INT64, n);
        /* The chunk is a multiple of 8 rows, so no two threads write the same
           validity byte. */
        #ifdef _OPENMP
        #pragma omp parallel for schedule(static, 8192) if(n > VEC_OMP_THRESHOLD)
        #endif
        for (int64_t i = 0; i < n; i++) {
            int64_t rank = 0;
            if (vec_array_is_valid(o, i)) {
                int64_t so = o->buf.str.offsets[i];
                rank = level_rank(expr, o->buf.str.data + so,
                                  o->buf.str.offsets[i + 1] - so);
            }
            if (rank == 0) { vec_array_set_null(out, i); continue; }
            vec_array_set_valid(out, i);
            out->buf.i64[i] = rank;
        }
        vec_array_free(o); free(o);
        return out;
    }
    case EXPR_IN: {
        VecArray *o = vec_expr_eval(expr->operand, batch);
        int64_t n = o->length;
        int64_t ns = expr->n_set;
        VecType st = expr->set_type;
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_BOOL, n);

        if (st == VEC_STRING) {
            if (o->type != VEC_STRING)
                vectra_error("%%in%%: a character set can only match a string column");
            if (ns > 16) {
                /* FNV-1a hash set over the string set */
                int64_t ht_cap = 1;
                while (ht_cap < ns * 2) ht_cap <<= 1;
                int64_t mask = ht_cap - 1;
                uint64_t *ht_hashes = (uint64_t *)calloc((size_t)ht_cap, sizeof(uint64_t));
                int8_t *ht_used = (int8_t *)calloc((size_t)ht_cap, sizeof(int8_t));
                int64_t *ht_idx = (int64_t *)malloc((size_t)ht_cap * sizeof(int64_t));
                for (int64_t j = 0; j < ns; j++) {
                    const char *s = expr->set_str[j];
                    uint64_t h = 0xcbf29ce484222325ULL;
                    for (const char *p = s; *p; p++)
                        h = (h ^ (uint8_t)*p) * 0x00000100000001B3ULL;
                    int64_t slot = (int64_t)(h & (uint64_t)mask);
                    while (ht_used[slot]) slot = (slot + 1) & mask;
                    ht_hashes[slot] = h; ht_used[slot] = 1; ht_idx[slot] = j;
                }
                for (int64_t i = 0; i < n; i++) {
                    if (!vec_array_is_valid(o, i)) { vec_array_set_valid(out, i); out->buf.bln[i] = (uint8_t)expr->set_has_na; continue; }
                    vec_array_set_valid(out, i);
                    int64_t so2 = o->buf.str.offsets[i], eo2 = o->buf.str.offsets[i + 1];
                    int64_t slen2 = eo2 - so2;
                    uint64_t h = 0xcbf29ce484222325ULL;
                    for (int64_t k = so2; k < eo2; k++)
                        h = (h ^ (uint8_t)o->buf.str.data[k]) * 0x00000100000001B3ULL;
                    int found = 0;
                    int64_t slot = (int64_t)(h & (uint64_t)mask);
                    while (ht_used[slot]) {
                        if (ht_hashes[slot] == h) {
                            int64_t j = ht_idx[slot];
                            int64_t clen = (int64_t)strlen(expr->set_str[j]);
                            if (slen2 == clen && memcmp(o->buf.str.data + so2, expr->set_str[j], (size_t)slen2) == 0)
                                { found = 1; break; }
                        }
                        slot = (slot + 1) & mask;
                    }
                    out->buf.bln[i] = (uint8_t)found;
                }
                free(ht_hashes); free(ht_used); free(ht_idx);
            } else {
                for (int64_t i = 0; i < n; i++) {
                    if (!vec_array_is_valid(o, i)) { vec_array_set_valid(out, i); out->buf.bln[i] = (uint8_t)expr->set_has_na; continue; }
                    vec_array_set_valid(out, i);
                    int64_t so2 = o->buf.str.offsets[i], eo2 = o->buf.str.offsets[i + 1];
                    int64_t slen2 = eo2 - so2;
                    int found = 0;
                    for (int64_t j = 0; j < ns; j++) {
                        int64_t clen = (int64_t)strlen(expr->set_str[j]);
                        if (slen2 == clen && memcmp(o->buf.str.data + so2, expr->set_str[j], (size_t)slen2) == 0)
                            { found = 1; break; }
                    }
                    out->buf.bln[i] = (uint8_t)found;
                }
            }
        } else {
            /* numeric %in%: the set is coerced (at parse) to the operand's
             * comparison type, so both sides reduce to an 8-byte key and one
             * bit-keyed hash/linear routine serves VEC_DOUBLE and VEC_INT64. */
            if (o->type == VEC_STRING)
                vectra_error("%%in%%: a numeric set cannot match a string column");
            uint64_t *set_keys = (uint64_t *)malloc((size_t)(ns > 0 ? ns : 1) * sizeof(uint64_t));
            for (int64_t j = 0; j < ns; j++) {
                uint64_t bits;
                if (st == VEC_DOUBLE) {
                    double v = expr->set_dbl[j];
                    if (v == 0.0) v = 0.0; /* collapse -0.0 to +0.0 */
                    memcpy(&bits, &v, sizeof(bits));
                } else {
                    int64_t v = expr->set_i64[j];
                    memcpy(&bits, &v, sizeof(bits));
                }
                set_keys[j] = bits;
            }
            if (ns > 16) {
                int64_t ht_cap = 1;
                while (ht_cap < ns * 2) ht_cap <<= 1;
                int64_t mask = ht_cap - 1;
                uint64_t *ht_hashes = (uint64_t *)calloc((size_t)ht_cap, sizeof(uint64_t));
                int8_t *ht_used = (int8_t *)calloc((size_t)ht_cap, sizeof(int8_t));
                int64_t *ht_idx = (int64_t *)malloc((size_t)ht_cap * sizeof(int64_t));
                for (int64_t j = 0; j < ns; j++) {
                    uint64_t h = in_key_hash(set_keys[j]);
                    int64_t slot = (int64_t)(h & (uint64_t)mask);
                    while (ht_used[slot]) slot = (slot + 1) & mask;
                    ht_hashes[slot] = h; ht_used[slot] = 1; ht_idx[slot] = j;
                }
                for (int64_t i = 0; i < n; i++) {
                    if (!vec_array_is_valid(o, i)) { vec_array_set_valid(out, i); out->buf.bln[i] = (uint8_t)expr->set_has_na; continue; }
                    vec_array_set_valid(out, i);
                    uint64_t kb = in_key_from_operand(o, i, st);
                    uint64_t h = in_key_hash(kb);
                    int found = 0;
                    int64_t slot = (int64_t)(h & (uint64_t)mask);
                    while (ht_used[slot]) {
                        if (ht_hashes[slot] == h && set_keys[ht_idx[slot]] == kb) { found = 1; break; }
                        slot = (slot + 1) & mask;
                    }
                    out->buf.bln[i] = (uint8_t)found;
                }
                free(ht_hashes); free(ht_used); free(ht_idx);
            } else {
                for (int64_t i = 0; i < n; i++) {
                    if (!vec_array_is_valid(o, i)) { vec_array_set_valid(out, i); out->buf.bln[i] = (uint8_t)expr->set_has_na; continue; }
                    vec_array_set_valid(out, i);
                    uint64_t kb = in_key_from_operand(o, i, st);
                    int found = 0;
                    for (int64_t j = 0; j < ns; j++)
                        if (set_keys[j] == kb) { found = 1; break; }
                    out->buf.bln[i] = (uint8_t)found;
                }
            }
            free(set_keys);
        }
        vec_array_free(o); free(o);
        return out;
    }
    case EXPR_PASTE0: {
        VecArray *a = vec_expr_eval(expr->left, batch);
        VecArray *b = vec_expr_eval(expr->right, batch);
        if (a->type != VEC_STRING) vectra_error("paste0: first argument must be string");
        if (b->type != VEC_STRING) vectra_error("paste0: second argument must be string");
        int64_t n = a->length;
        /* First pass: compute total length */
        int64_t total = 0;
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(a, i) || !vec_array_is_valid(b, i)) continue;
            total += (a->buf.str.offsets[i+1] - a->buf.str.offsets[i])
                   + (b->buf.str.offsets[i+1] - b->buf.str.offsets[i]);
        }
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_STRING, n);
        free(out->buf.str.data);
        out->buf.str.data = (char *)malloc((size_t)(total > 0 ? total : 1));
        out->buf.str.data_len = total;
        int64_t off = 0;
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = off;
            if (!vec_array_is_valid(a, i) || !vec_array_is_valid(b, i)) {
                vec_array_set_null(out, i); continue;
            }
            vec_array_set_valid(out, i);
            int64_t sa = a->buf.str.offsets[i], la = a->buf.str.offsets[i+1] - sa;
            int64_t sb = b->buf.str.offsets[i], lb = b->buf.str.offsets[i+1] - sb;
            if (la > 0) memcpy(out->buf.str.data + off, a->buf.str.data + sa, (size_t)la);
            off += la;
            if (lb > 0) memcpy(out->buf.str.data + off, b->buf.str.data + sb, (size_t)lb);
            off += lb;
        }
        out->buf.str.offsets[n] = off;
        vec_array_free(a); free(a);
        vec_array_free(b); free(b);
        return out;
    }
    case EXPR_STARTSWITH: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING) vectra_error("startsWith: argument must be string");
        const char *prefix = expr->lit_str;
        int64_t plen = (int64_t)strlen(prefix);
        int64_t n = s->length;
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_BOOL, n);
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(s, i)) { vec_array_set_null(out, i); continue; }
            vec_array_set_valid(out, i);
            int64_t so = s->buf.str.offsets[i];
            int64_t slen = s->buf.str.offsets[i+1] - so;
            out->buf.bln[i] = (uint8_t)(slen >= plen && memcmp(s->buf.str.data + so, prefix, (size_t)plen) == 0);
        }
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_ENDSWITH: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING) vectra_error("endsWith: argument must be string");
        const char *suffix = expr->lit_str;
        int64_t xlen = (int64_t)strlen(suffix);
        int64_t n = s->length;
        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_BOOL, n);
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(s, i)) { vec_array_set_null(out, i); continue; }
            vec_array_set_valid(out, i);
            int64_t so = s->buf.str.offsets[i];
            int64_t slen = s->buf.str.offsets[i+1] - so;
            out->buf.bln[i] = (uint8_t)(slen >= xlen && memcmp(s->buf.str.data + so + slen - xlen, suffix, (size_t)xlen) == 0);
        }
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_GSUB:
    case EXPR_SUB: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING) vectra_error("gsub/sub: argument must be string");
        const char *fn = (op == EXPR_SUB) ? "sub" : "gsub";
        const char *pat = expr->gsub_pattern;
        const char *rep = expr->gsub_replacement;
        int64_t rlen = (int64_t)strlen(rep);
        int64_t n = s->length;
        int only_first = (op == EXPR_SUB);

        /* An empty fixed pattern names nothing to replace. */
        if (expr->fixed && pat[0] == '\0') {
            VecArray *same = vec_coerce(s, VEC_STRING);
            vec_array_free(s); free(s);
            return same;
        }

        VecRegex *re = regex_compile_or_error(fn, pat, expr->fixed,
                                              expr->ignore_case);
        VecRegexScratch *sc = regex_scratch_or_error(re, fn);
        /* A fixed replacement is taken as it stands; otherwise it may refer
           to groups, and the search reports as many as it names. */
        int ncap = 1 + (expr->fixed ? 0 : replacement_max_group(rep, rlen));
        int64_t caps[2 * VEC_RE_MAX_GROUPS];

        VecArray *out = string_out_alloc(n);
        StrBuf b = {NULL, 0, 0};
        int found = 0;
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = b.len;
            if (!vec_array_is_valid(s, i)) { vec_array_set_null(out, i); continue; }
            vec_array_set_valid(out, i);
            const char *p = s->buf.str.data + s->buf.str.offsets[i];
            int64_t slen = s->buf.str.offsets[i + 1] - s->buf.str.offsets[i];

            /* Each match is replaced, and the search resumes behind it. An
               empty match is followed by one character copied through, so
               the search moves on; an empty match that sits right behind
               the previous match is not replaced a second time. This is
               base R's gsub(): gsub("b*", "-", "abc") is "-a-c-". */
            int64_t pos = 0, last_end = -1;
            while ((found = vec_regex_search(re, sc, p, slen, pos,
                                             caps, ncap)) == 1) {
                int64_t so = caps[0], eo = caps[1];
                strbuf_put(&b, p + pos, so - pos);
                if (eo > last_end) {
                    if (expr->fixed) strbuf_put(&b, rep, rlen);
                    else replacement_put(&b, rep, rlen, p, caps, ncap);
                    last_end = eo;
                }
                pos = eo;
                if (pos >= slen || only_first) break;
                if (eo == so) {
                    int clen = vec_utf8_char_len(
                        (const unsigned char *)p + pos,
                        (const unsigned char *)p + slen);
                    strbuf_put(&b, p + pos, clen);
                    pos += clen;
                }
            }
            if (found < 0) break;
            strbuf_put(&b, p + pos, slen - pos);
        }
        vec_regex_scratch_free(sc);
        vec_regex_free(re);
        if (found < 0) {
            free(b.data);
            vectra_error("%s: the pattern needs too much memory on this input", fn);
        }
        string_out_finish(out, &b, n);
        vec_array_free(s); free(s);
        return out;
    }
    case EXPR_LEVENSHTEIN:
    case EXPR_LEVENSHTEIN_NORM: {
        /* operand = first string arg, left/right or lit_str = second arg */
        VecArray *a = vec_expr_eval(expr->operand, batch);
        if (a->type != VEC_STRING) vectra_error("levenshtein: first argument must be string");
        int64_t n = a->length;
        int is_norm = (op == EXPR_LEVENSHTEIN_NORM);
        int64_t md = expr->max_dist;

        /* Second argument: literal string (lit_str) or column (left) */
        VecArray *b = NULL;
        const char *pat = NULL;
        int64_t pat_len = 0;
        if (expr->left) {
            b = vec_expr_eval(expr->left, batch);
            if (b->type != VEC_STRING) vectra_error("levenshtein: second argument must be string");
        } else {
            pat = expr->lit_str;
            pat_len = (int64_t)strlen(pat);
        }

        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        if (is_norm) {
            *out = vec_array_alloc(VEC_DOUBLE, n);
        } else {
            *out = vec_array_alloc(VEC_INT64, n);
        }

        #ifdef _OPENMP
        #pragma omp parallel for schedule(dynamic, 64) if(n > 1000)
        #endif
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(a, i) || (b && !vec_array_is_valid(b, i))) {
                vec_array_set_null(out, i);
                continue;
            }
            vec_array_set_valid(out, i);
            int64_t sa = a->buf.str.offsets[i];
            int64_t la = a->buf.str.offsets[i + 1] - sa;
            const char *s2;
            int64_t l2;
            if (b) {
                int64_t sb = b->buf.str.offsets[i];
                l2 = b->buf.str.offsets[i + 1] - sb;
                s2 = b->buf.str.data + sb;
            } else {
                s2 = pat;
                l2 = pat_len;
            }
            int64_t dist = levenshtein_distance(a->buf.str.data + sa, la, s2, l2, md);
            if (is_norm) {
                int64_t max_len = (la > l2) ? la : l2;
                out->buf.dbl[i] = (max_len == 0) ? 0.0 : (double)dist / (double)max_len;
            } else {
                out->buf.i64[i] = dist;
            }
        }
        vec_array_free(a); free(a);
        if (b) { vec_array_free(b); free(b); }
        return out;
    }
    case EXPR_DL_DIST:
    case EXPR_DL_DIST_NORM: {
        VecArray *a = vec_expr_eval(expr->operand, batch);
        if (a->type != VEC_STRING) vectra_error("dl_dist: first argument must be string");
        int64_t n = a->length;
        int is_norm = (op == EXPR_DL_DIST_NORM);
        int64_t md = expr->max_dist;

        VecArray *b = NULL;
        const char *pat = NULL;
        int64_t pat_len = 0;
        if (expr->left) {
            b = vec_expr_eval(expr->left, batch);
            if (b->type != VEC_STRING) vectra_error("dl_dist: second argument must be string");
        } else {
            pat = expr->lit_str;
            pat_len = (int64_t)strlen(pat);
        }

        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        if (is_norm) {
            *out = vec_array_alloc(VEC_DOUBLE, n);
        } else {
            *out = vec_array_alloc(VEC_INT64, n);
        }

        #ifdef _OPENMP
        #pragma omp parallel for schedule(dynamic, 64) if(n > 1000)
        #endif
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(a, i) || (b && !vec_array_is_valid(b, i))) {
                vec_array_set_null(out, i);
                continue;
            }
            vec_array_set_valid(out, i);
            int64_t sa = a->buf.str.offsets[i];
            int64_t la = a->buf.str.offsets[i + 1] - sa;
            const char *s2;
            int64_t l2;
            if (b) {
                int64_t sb = b->buf.str.offsets[i];
                l2 = b->buf.str.offsets[i + 1] - sb;
                s2 = b->buf.str.data + sb;
            } else {
                s2 = pat;
                l2 = pat_len;
            }
            int64_t dist = dl_distance(a->buf.str.data + sa, la, s2, l2, md);
            if (is_norm) {
                int64_t max_len = (la > l2) ? la : l2;
                out->buf.dbl[i] = (max_len == 0) ? 0.0 : (double)dist / (double)max_len;
            } else {
                out->buf.i64[i] = dist;
            }
        }
        vec_array_free(a); free(a);
        if (b) { vec_array_free(b); free(b); }
        return out;
    }
    case EXPR_JARO_WINKLER: {
        VecArray *a = vec_expr_eval(expr->operand, batch);
        if (a->type != VEC_STRING) vectra_error("jaro_winkler: first argument must be string");
        int64_t n = a->length;

        VecArray *b = NULL;
        const char *pat = NULL;
        int64_t pat_len = 0;
        if (expr->left) {
            b = vec_expr_eval(expr->left, batch);
            if (b->type != VEC_STRING) vectra_error("jaro_winkler: second argument must be string");
        } else {
            pat = expr->lit_str;
            pat_len = (int64_t)strlen(pat);
        }

        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_DOUBLE, n);

        #ifdef _OPENMP
        #pragma omp parallel for schedule(dynamic, 64) if(n > 1000)
        #endif
        for (int64_t i = 0; i < n; i++) {
            if (!vec_array_is_valid(a, i) || (b && !vec_array_is_valid(b, i))) {
                vec_array_set_null(out, i);
                continue;
            }
            vec_array_set_valid(out, i);
            int64_t sa = a->buf.str.offsets[i];
            int64_t la = a->buf.str.offsets[i + 1] - sa;
            const char *s2;
            int64_t l2;
            if (b) {
                int64_t sb = b->buf.str.offsets[i];
                l2 = b->buf.str.offsets[i + 1] - sb;
                s2 = b->buf.str.data + sb;
            } else {
                s2 = pat;
                l2 = pat_len;
            }
            out->buf.dbl[i] = jaro_winkler_sim(a->buf.str.data + sa, la, s2, l2);
        }
        vec_array_free(a); free(a);
        if (b) { vec_array_free(b); free(b); }
        return out;
    }
    case EXPR_PASTE: {
        /* N-ary paste with optional separator */
        int64_t nc = expr->n_children;
        int64_t n = batch->n_rows;
        const char *sep = expr->paste_sep;
        int64_t sep_len = sep ? (int64_t)strlen(sep) : 0;

        /* Evaluate all children and coerce to string */
        VecArray **args = (VecArray **)malloc((size_t)nc * sizeof(VecArray *));
        for (int64_t c = 0; c < nc; c++) {
            VecArray *raw = vec_expr_eval(expr->children[c], batch);
            if (raw->type != VEC_STRING) {
                args[c] = vec_coerce(raw, VEC_STRING);
                vec_array_free(raw); free(raw);
            } else {
                args[c] = raw;
            }
        }

        /* Pass 1: compute total output length. An NA operand stringifies to the
           literal "NA" (2 bytes), matching base R (paste never yields NA); the
           row is never nulled. */
        int64_t total = 0;
        for (int64_t i = 0; i < n; i++) {
            for (int64_t c = 0; c < nc; c++) {
                if (vec_array_is_valid(args[c], i))
                    total += args[c]->buf.str.offsets[i+1] - args[c]->buf.str.offsets[i];
                else
                    total += 2; /* "NA" */
                if (c < nc - 1) total += sep_len;
            }
        }

        VecArray *out = (VecArray *)malloc(sizeof(VecArray));
        *out = vec_array_alloc(VEC_STRING, n);
        free(out->buf.str.data);
        out->buf.str.data = (char *)malloc((size_t)(total > 0 ? total : 1));
        out->buf.str.data_len = total;

        /* Pass 2: fill. An NA operand contributes the literal "NA" (2 bytes),
           kept identical to the length pass; the output row is always valid. */
        int64_t off = 0;
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = off;
            vec_array_set_valid(out, i);
            for (int64_t c = 0; c < nc; c++) {
                if (vec_array_is_valid(args[c], i)) {
                    int64_t s = args[c]->buf.str.offsets[i];
                    int64_t l = args[c]->buf.str.offsets[i+1] - s;
                    if (l > 0) memcpy(out->buf.str.data + off, args[c]->buf.str.data + s, (size_t)l);
                    off += l;
                } else {
                    memcpy(out->buf.str.data + off, "NA", 2);
                    off += 2;
                }
                if (c < nc - 1 && sep_len > 0) {
                    memcpy(out->buf.str.data + off, sep, (size_t)sep_len);
                    off += sep_len;
                }
            }
        }
        out->buf.str.offsets[n] = off;
        for (int64_t c = 0; c < nc; c++) { vec_array_free(args[c]); free(args[c]); }
        free(args);
        return out;
    }
    case EXPR_STR_EXTRACT: {
        VecArray *s = vec_expr_eval(expr->operand, batch);
        if (s->type != VEC_STRING) vectra_error("str_extract: argument must be string");
        int64_t n = s->length;
        VecRegex *re = regex_compile_or_error("str_extract", expr->lit_str, 0, 0);
        VecRegexScratch *sc = regex_scratch_or_error(re, "str_extract");
        /* The first group when the pattern has one, the whole match
           otherwise. */
        int g = (vec_regex_n_groups(re) > 0) ? 1 : 0;
        int64_t caps[4];

        VecArray *out = string_out_alloc(n);
        StrBuf b = {NULL, 0, 0};
        int found = 0;
        for (int64_t i = 0; i < n; i++) {
            out->buf.str.offsets[i] = b.len;
            vec_array_set_null(out, i);
            if (!vec_array_is_valid(s, i)) continue;
            const char *p = s->buf.str.data + s->buf.str.offsets[i];
            int64_t slen = s->buf.str.offsets[i + 1] - s->buf.str.offsets[i];
            found = vec_regex_search(re, sc, p, slen, 0, caps, g + 1);
            if (found < 0) break;
            if (found && caps[2 * g] >= 0) {
                vec_array_set_valid(out, i);
                strbuf_put(&b, p + caps[2 * g], caps[2 * g + 1] - caps[2 * g]);
            }
        }
        vec_regex_scratch_free(sc);
        vec_regex_free(re);
        if (found < 0) {
            free(b.data);
            vectra_error("str_extract: the pattern needs too much memory on this input");
        }
        string_out_finish(out, &b, n);
        vec_array_free(s); free(s);
        return out;
    }
    default:
        vectra_error("vec_expr_eval_string: unhandled op %d", (int)op);
        return NULL;
    }
}
