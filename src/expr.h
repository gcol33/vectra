#ifndef VECTRA_EXPR_H
#define VECTRA_EXPR_H

#include "types.h"

typedef enum {
    EXPR_COL_REF,
    EXPR_LIT_INT64,
    EXPR_LIT_DOUBLE,
    EXPR_LIT_BOOL,
    EXPR_LIT_STRING,
    EXPR_LIT_NA,
    EXPR_ARITH,      /* +, -, *, /, %% */
    EXPR_CMP,        /* ==, !=, <, <=, >, >= */
    EXPR_BOOL,       /* &, |, ! */
    EXPR_IS_NA,
    EXPR_IF_ELSE,
    EXPR_CAST,
    EXPR_NEGATE,     /* unary minus */
    EXPR_NCHAR,      /* nchar(x) -> int64 */
    EXPR_SUBSTR,     /* substr(x, start, stop) -> string */
    EXPR_GREPL,      /* grepl(pattern, x) -> bool (fixed match) */
    EXPR_MATH_UNARY, /* abs, sqrt, log, exp, sin, cos, ... (see expr_math.c) */
    EXPR_MATH_BINARY, /* pmin, pmax, atan2, ^ (see expr_math.c) */
    EXPR_TOLOWER,    /* tolower(x) -> string */
    EXPR_TOUPPER,    /* toupper(x) -> string */
    EXPR_TRIMWS,     /* trimws(x) -> string */
    EXPR_IN,         /* x %in% c(...) -> bool */
    EXPR_LEVEL_RANK, /* position of a factor column's value among its levels -> int64 */
    EXPR_PASTE0,     /* paste0(a, b) -> string */
    EXPR_STARTSWITH, /* startsWith(x, prefix) -> bool */
    EXPR_ENDSWITH,   /* endsWith(x, suffix) -> bool */
    EXPR_GSUB,       /* gsub(pattern, replacement, x) -> string (fixed) */
    EXPR_SUB,        /* sub(pattern, replacement, x) -> string (fixed, first only) */
    EXPR_DATE_PART,  /* year/month/day/hour/minute/second extraction */
    EXPR_AS_DATE,    /* as.Date(string) -> double (days since epoch) */
    EXPR_FLOOR_TIME, /* floor_time(t, unit): truncate epoch to a calendar grid */
    EXPR_LEVENSHTEIN,      /* levenshtein(x, pattern) -> int64 edit distance */
    EXPR_LEVENSHTEIN_NORM, /* levenshtein_norm(x, pattern) -> double 0.0-1.0 */
    EXPR_DL_DIST,          /* dl_dist(x, pattern) -> int64 Damerau-Levenshtein distance */
    EXPR_DL_DIST_NORM,     /* dl_dist_norm(x, pattern) -> double 0.0-1.0 */
    EXPR_JARO_WINKLER,     /* jaro_winkler(x, pattern) -> double 0.0-1.0 similarity */
    EXPR_RESOLVE,          /* resolve(fk, pk, val) -> FK lookup within same table */
    EXPR_PROPAGATE,        /* propagate(parent_fk, pk, seed) -> iterative tree fill */
    EXPR_CASE_WHEN,        /* case_when(cond1 ~ val1, ...) */
    EXPR_COALESCE,         /* coalesce(a, b, c, ...) -> first non-NA */
    EXPR_PASTE,            /* paste(a, b, ..., sep) or paste0(a, b, ...) */
    EXPR_STR_EXTRACT,      /* str_extract(x, pattern) -> first regex match */
    EXPR_GEOM,             /* libgeos op on a hex-WKB geometry column */
    EXPR_VEC_DIST,         /* cosine/l2/dot over a hex float32 embedding column */
    EXPR_SEQ               /* seq_* op on a biological sequence string column */
} VecExprKind;

typedef struct VecExpr VecExpr;

struct VecExpr {
    VecExprKind kind;
    VecType     result_type;

    /* EXPR_COL_REF */
    char *col_name;

    /* EXPR_LIT_* */
    int64_t  lit_i64;
    double   lit_dbl;
    uint8_t  lit_bln;
    char    *lit_str;

    /* EXPR_ARITH, EXPR_CMP, EXPR_BOOL (binary) */
    char     op;        /* '+', '-', '*', '/', '%' for arith; '<', '>', '=', '!' for cmp */
    char     op2;       /* second char for <=, >=, ==, != */
    VecExpr *left;
    VecExpr *right;

    /* EXPR_BOOL (unary !) */
    VecExpr *operand;

    /* EXPR_IS_NA */
    /* uses operand */

    /* EXPR_IF_ELSE */
    VecExpr *cond;
    VecExpr *then_expr;
    VecExpr *else_expr;

    /* EXPR_CAST */
    VecType  cast_to;
    /* uses operand */

    /* EXPR_NEGATE */
    /* uses operand */

    /* EXPR_MATH_UNARY / EXPR_MATH_BINARY */
    int math_fn;   /* index into the arity's table, from vec_math_lookup() */
    /* unary uses operand, binary uses left + right */

    /* EXPR_IN; EXPR_LEVEL_RANK keeps the levels in set_str (byte order) and
       the position of each in set_i64 */
    int64_t  n_set;
    VecType  set_type;   /* comparison type: VEC_DOUBLE, VEC_INT64, or VEC_STRING */
    int      set_has_na; /* 1 = the set contained NA (so NA %in% set is TRUE) */
    double  *set_dbl;
    int64_t *set_i64;
    char   **set_str;
    /* uses operand */

    /* EXPR_DATE_PART */
    char date_part;  /* 'Y'=year, 'M'=month, 'D'=day, 'h'=hour, 'm'=minute, 's'=second */

    /* EXPR_DATE_PART / EXPR_FLOOR_TIME: scale of the operand's epoch value,
       resolved from the source column's schema annotation at parse time.
       'D' = Date (days since epoch), 'T' = POSIXct (seconds since epoch),
       0 = unknown (operand is a computed expression) -> magnitude heuristic. */
    char date_scale;

    /* EXPR_FLOOR_TIME reuses date_part for the unit ('s' second, 'n' minute,
       'h' hour, 'd' day, 'w' week, 'M' month, 'q' quarter, 'y' year) and
       lit_i64 for the integer multiple. */

    /* EXPR_GSUB / EXPR_SUB */
    char *gsub_pattern;
    char *gsub_replacement;
    /* uses operand for the input string */

    /* EXPR_LEVENSHTEIN / EXPR_LEVENSHTEIN_NORM */
    int64_t max_dist;  /* -1 = no bound; >= 0 = early termination threshold */

    /* Variable-arity children (case_when, coalesce, paste, etc.) */
    int64_t   n_children;
    VecExpr **children;

    /* EXPR_PASTE: separator string (NULL = paste0, i.e. no separator) */
    char *paste_sep;

    /* EXPR_GREPL / EXPR_GSUB / EXPR_SUB: 1 = fixed match (default), 0 = regex */
    int fixed;

    /* EXPR_GREPL / EXPR_GSUB / EXPR_SUB: 1 = case-insensitive match */
    int ignore_case;

    /* EXPR_GEOM: which libgeos op (see expr_geom.c). The geometry argument is
       `operand`; a binary op's second geometry or a parameterized transform's
       scalar argument is `right`. */
    char geom_fn;

    /* EXPR_VEC_DIST: which distance (see expr_vec.c). The embedding column is
       `operand`; a second embedding column rides on `left`, or a constant
       query vector on `lit_str` (both hex float32). */
    char vec_fn;

    /* EXPR_SEQ: which seq_* op (see expr_seq.c). The sequence column is
       `operand`. seq_translate reads the codon-table id from `lit_i64`.
       seq_subseq reads start on `left` and width on `right`. seq_dist reads a
       second sequence column on `left` or a constant on `lit_str`, and its
       method ('l' Levenshtein, 'd' Damerau-Levenshtein, 'h' Hamming) from
       `op`. */
    char seq_fn;
};

/* Allocate a new expression node */
VecExpr *vec_expr_alloc(VecExprKind kind);

/* Free expression tree */
void vec_expr_free(VecExpr *expr);

/* Evaluate an expression against a batch, return a new VecArray.
   Caller must free the result. */
VecArray *vec_expr_eval(const VecExpr *expr, const VecBatch *batch);

/* Sub-dispatcher for string operations (nchar, substr, grepl, tolower,
   toupper, trimws, %in%, paste0, startsWith, endsWith, gsub/sub,
   levenshtein, dl_dist, jaro_winkler). */
VecArray *vec_expr_eval_string(VecExprKind op, const VecExpr *expr,
                                const VecBatch *batch);

/* Index of the named elementwise math function in the table for `arity`
   (1 or 2), or -1 if there is none. See expr_math.c. */
int vec_math_lookup(const char *name, int arity);

/* Sub-dispatcher for EXPR_MATH_UNARY / EXPR_MATH_BINARY. */
VecArray *vec_expr_eval_math(const VecExpr *expr, const VecBatch *batch);

/* Sub-dispatcher for datetime/extended operations (date_part,
   as.Date, if_else, resolve, propagate). */
VecArray *vec_expr_eval_extended(VecExprKind op, const VecExpr *expr,
                                  const VecBatch *batch);

/* Sub-dispatcher for geometry operations: a libgeos op (selected by
   expr->geom_fn) over a hex-WKB geometry column. See expr_geom.c. */
VecArray *vec_expr_eval_geom(const VecExpr *expr, const VecBatch *batch);

/* Sub-dispatcher for embedding distance ops (cosine/l2/dot, selected by
   expr->vec_fn) over a hex float32 embedding column. See expr_vec.c. */
VecArray *vec_expr_eval_vec(const VecExpr *expr, const VecBatch *batch);

/* Sub-dispatcher for biological-sequence ops (seq_*, selected by
   expr->seq_fn) over an ASCII sequence string column. See expr_seq.c. */
VecArray *vec_expr_eval_seq(const VecExpr *expr, const VecBatch *batch);

/* Result column type for a geometry op given its geom_fn discriminator. */
VecType vec_expr_geom_result_type(char geom_fn);

/* Result column type for a seq_* op given its seq_fn discriminator. */
VecType vec_expr_seq_result_type(char seq_fn);

/* Walk an expression tree and mark all referenced column names.
   needed[i] is set to 1 if column col_names[i] is referenced. */
void vec_expr_collect_colrefs(const VecExpr *expr, char **col_names,
                              int n_cols, uint8_t *needed);

#endif /* VECTRA_EXPR_H */
