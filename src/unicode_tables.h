#ifndef VECTRA_UNICODE_TABLES_H
#define VECTRA_UNICODE_TABLES_H

#include <stddef.h>
#include <stdint.h>

/* Character classes and case mappings of Unicode code points, as base R
   defines them (the tables in unicode_tables.c are read off R by
   data-raw/unicode_tables.R). The string functions and the regex engine use
   them so that a character is classified and case-mapped the same way on
   every platform, independent of the C locale. */

/* The POSIX character classes, in the order of the generated tables. */
enum {
    VEC_UC_ALPHA, VEC_UC_DIGIT, VEC_UC_ALNUM, VEC_UC_UPPER, VEC_UC_LOWER,
    VEC_UC_PUNCT, VEC_UC_SPACE, VEC_UC_BLANK, VEC_UC_CNTRL, VEC_UC_GRAPH,
    VEC_UC_PRINT, VEC_UC_XDIGIT, VEC_UC_N_CLASSES
};

typedef struct { uint32_t lo, hi; } VecUcRange;

/* Members of one class above ASCII, as sorted disjoint ranges. */
typedef struct {
    const char       *name;
    const VecUcRange *ranges;
    int               n;
} VecUcClassTable;

/* Code points lo, lo + step, ..., hi each map to themselves + delta. */
typedef struct {
    uint32_t lo, hi, step;
    int32_t  delta;
} VecUcCaseRun;

extern const uint16_t        vec_uc_ascii_class[128];
extern const VecUcClassTable vec_uc_class_tables[VEC_UC_N_CLASSES];
extern const VecUcCaseRun    vec_uc_to_upper[];
extern const int             vec_uc_n_to_upper;
extern const VecUcCaseRun    vec_uc_to_lower[];
extern const int             vec_uc_n_to_lower;

/* Whether cp belongs to class cls (a VEC_UC_* value). */
int vec_uc_is(int cls, uint32_t cp);

/* The class named by name[0..len), or -1. */
int vec_uc_class_by_name(const char *name, size_t len);

/* One-to-one case mapping; a code point without one maps to itself. */
uint32_t vec_uc_toupper(uint32_t cp);
uint32_t vec_uc_tolower(uint32_t cp);

#endif /* VECTRA_UNICODE_TABLES_H */
