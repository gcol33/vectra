#include "r_bridge.h"
#include "r_bridge_internal.h"
#include "types.h"
#include "array.h"
#include "coerce.h"
#include "batch.h"
#include "schema.h"
#include "scan.h"
#include "collect.h"
#include "filter.h"
#include "project.h"
#include "group_agg.h"
#include "sort.h"
#include "topn.h"
#include "limit.h"
#include "join.h"
#include "window.h"
#include "concat.h"
#include "expr.h"
#include "optimize.h"
#include "error.h"
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

/* Get R's temp directory via the public API (avoids R_TempDir non-API call) */
const char *get_r_tempdir(void) {
    SEXP call = PROTECT(Rf_lang1(Rf_install("tempdir")));
    SEXP result = PROTECT(Rf_eval(call, R_BaseEnv));
    const char *path = CHAR(STRING_ELT(result, 0));
    UNPROTECT(2);
    return path;
}

/* --- External pointer helpers --- */

void node_finalizer(SEXP xptr) {
    VecNode *node = (VecNode *)R_ExternalPtrAddr(xptr);
    if (node) {
        node->free_node(node);
        R_ClearExternalPtr(xptr);
    }
}

SEXP wrap_node(VecNode *node) {
    SEXP xptr = PROTECT(R_MakeExternalPtr(node, R_NilValue, R_NilValue));
    R_RegisterCFinalizerEx(xptr, node_finalizer, TRUE);
    UNPROTECT(1);
    return xptr;
}

VecNode *unwrap_node(SEXP xptr) {
    VecNode *node = (VecNode *)R_ExternalPtrAddr(xptr);
    if (!node) vectra_error("this vectra query has already been consumed; a query runs once (collect, write_*, or another verb consumes it) -- rebuild the pipeline to run it again");
    return node;
}

/* --- Detect R column type -> VecType + annotation --- */

int r_has_class(SEXP col, const char *cls_name) {
    SEXP cls = Rf_getAttrib(col, R_ClassSymbol);
    if (cls == R_NilValue || TYPEOF(cls) != STRSXP) return 0;
    for (R_xlen_t i = 0; i < XLENGTH(cls); i++) {
        if (strcmp(CHAR(STRING_ELT(cls, i)), cls_name) == 0) return 1;
    }
    return 0;
}

VecType r_col_type(SEXP col) {
    if (Rf_isLogical(col)) return VEC_BOOL;
    if (Rf_isFactor(col))  return VEC_STRING;
    if (Rf_isInteger(col)) return VEC_INT64;
    if (Rf_isReal(col)) {
        if (r_has_class(col, "integer64")) return VEC_INT64;
        /* Date and POSIXct are stored as double */
        return VEC_DOUBLE;
    }
    if (Rf_isString(col)) return VEC_STRING;
    vectra_error("unsupported column type: %s", Rf_type2char(TYPEOF(col)));
    return VEC_DOUBLE; /* unreachable */
}

/* Build an annotation string for a column (caller frees), or NULL if none. */
char *r_col_annotation(SEXP col) {
    /* Factor: "factor|level1|level2|..." */
    if (Rf_isFactor(col)) {
        SEXP levels = Rf_getAttrib(col, R_LevelsSymbol);
        if (levels == R_NilValue) return NULL;
        /* Compute total length */
        size_t len = 6; /* "factor" */
        R_xlen_t nlev = XLENGTH(levels);
        for (R_xlen_t i = 0; i < nlev; i++)
            len += 1 + strlen(CHAR(STRING_ELT(levels, i))); /* |level */
        char *ann = (char *)malloc(len + 1);
        strcpy(ann, "factor");
        size_t pos = 6;
        for (R_xlen_t i = 0; i < nlev; i++) {
            const char *lev = CHAR(STRING_ELT(levels, i));
            ann[pos++] = '|';
            size_t ll = strlen(lev);
            memcpy(ann + pos, lev, ll);
            pos += ll;
        }
        ann[pos] = '\0';
        return ann;
    }
    /* Date: "Date" */
    if (r_has_class(col, "Date")) {
        char *ann = (char *)malloc(5);
        strcpy(ann, "Date");
        return ann;
    }
    /* POSIXct: "POSIXct|timezone" */
    if (r_has_class(col, "POSIXct")) {
        SEXP tz = Rf_getAttrib(col, Rf_install("tzone"));
        const char *tzstr = "";
        if (tz != R_NilValue && TYPEOF(tz) == STRSXP && XLENGTH(tz) > 0)
            tzstr = CHAR(STRING_ELT(tz, 0));
        size_t len = 7 + 1 + strlen(tzstr); /* POSIXct|tz */
        char *ann = (char *)malloc(len + 1);
        snprintf(ann, len + 1, "POSIXct|%s", tzstr);
        return ann;
    }
    return NULL;
}

/* --- Convert R data.frame to VecBatch --- */

/* Rows start .. start + n_rows - 1 of a data.frame as a batch. Column c takes
   type types[c] when types is given (an integer column may be narrowed to
   int8/int16/int32), else the type r_col_type() gives it. */
VecBatch *df_to_batch_range(SEXP df, int64_t start, int64_t n_rows, const VecType *types) {
    int n_cols = Rf_length(df);
    if (n_cols == 0) vectra_error("data.frame has no columns");

    VecBatch *batch = vec_batch_alloc(n_cols, n_rows);

    SEXP names = Rf_getAttrib(df, R_NamesSymbol);
    for (int c = 0; c < n_cols; c++) {
        const char *nm = CHAR(STRING_ELT(names, c));
        batch->col_names[c] = (char *)malloc(strlen(nm) + 1);
        strcpy(batch->col_names[c], nm);
    }

    for (int c = 0; c < n_cols; c++) {
        SEXP col = VECTOR_ELT(df, c);
        int is_factor = Rf_isFactor(col);
        VecType type = types ? types[c] : r_col_type(col);
        VecArray arr = vec_array_alloc(type, n_rows);
        vec_array_set_all_valid(&arr);

        if (is_factor) {
            /* Factor: convert integer codes → level strings */
            SEXP levels = Rf_getAttrib(col, R_LevelsSymbol);
            int *ip = INTEGER(col);
            /* First pass: compute total string length */
            int64_t total_len = 0;
            for (int64_t i = 0; i < n_rows; i++) {
                if (ip[start + i] == NA_INTEGER) continue;
                total_len += (int64_t)strlen(CHAR(STRING_ELT(levels, ip[start + i] - 1)));
            }
            free(arr.buf.str.data);  /* free 1-byte from vec_array_alloc */
            arr.buf.str.data = (char *)malloc((size_t)(total_len > 0 ? total_len : 1));
            if (!arr.buf.str.data)
                vectra_error("alloc failed for factor string data");
            arr.buf.str.data_len = total_len;
            int64_t offset = 0;
            for (int64_t i = 0; i < n_rows; i++) {
                arr.buf.str.offsets[i] = offset;
                if (ip[start + i] == NA_INTEGER) {
                    vec_array_set_null(&arr, i);
                } else {
                    const char *lev = CHAR(STRING_ELT(levels, ip[start + i] - 1));
                    int64_t slen = (int64_t)strlen(lev);
                    memcpy(arr.buf.str.data + offset, lev, (size_t)slen);
                    offset += slen;
                }
            }
            arr.buf.str.offsets[n_rows] = offset;
        } else {
        switch (type) {
        case VEC_INT64:
            if (Rf_isInteger(col)) {
                int *ip = INTEGER(col);
                /* Fast scan for NA */
                int has_na = 0;
                for (int64_t i = 0; i < n_rows; i++) {
                    if (ip[start + i] == NA_INTEGER) { has_na = 1; break; }
                }
                if (!has_na) {
                    /* Widen int32 → int64 in bulk (no NA checks) */
                    for (int64_t i = 0; i < n_rows; i++)
                        arr.buf.i64[i] = (int64_t)ip[start + i];
                } else {
                    for (int64_t i = 0; i < n_rows; i++) {
                        if (ip[start + i] == NA_INTEGER) {
                            vec_array_set_null(&arr, i);
                            arr.buf.i64[i] = 0;
                        } else {
                            arr.buf.i64[i] = (int64_t)ip[start + i];
                        }
                    }
                }
            } else {
                /* bit64::integer64 - stored as double but is really int64 */
                double *dp = REAL(col);
                for (int64_t i = 0; i < n_rows; i++) {
                    int64_t v;
                    memcpy(&v, &dp[start + i], sizeof(int64_t));
                    if (v == INT64_MIN) {
                        vec_array_set_null(&arr, i);
                        arr.buf.i64[i] = 0;
                    } else {
                        arr.buf.i64[i] = v;
                    }
                }
            }
            break;
        case VEC_INT8: {
            int *ip = INTEGER(col);
            for (int64_t i = 0; i < n_rows; i++) {
                if (ip[start + i] == NA_INTEGER) {
                    vec_array_set_null(&arr, i);
                    arr.buf.i8[i] = 0;
                } else {
                    arr.buf.i8[i] = (int8_t)ip[start + i];
                }
            }
            break;
        }
        case VEC_INT16: {
            int *ip = INTEGER(col);
            for (int64_t i = 0; i < n_rows; i++) {
                if (ip[start + i] == NA_INTEGER) {
                    vec_array_set_null(&arr, i);
                    arr.buf.i16[i] = 0;
                } else {
                    arr.buf.i16[i] = (int16_t)ip[start + i];
                }
            }
            break;
        }
        case VEC_INT32: {
            int *ip = INTEGER(col);
            for (int64_t i = 0; i < n_rows; i++) {
                if (ip[start + i] == NA_INTEGER) {
                    vec_array_set_null(&arr, i);
                    arr.buf.i32[i] = 0;
                } else {
                    arr.buf.i32[i] = (int32_t)ip[start + i];
                }
            }
            break;
        }
        case VEC_DOUBLE: {
            double *dp = REAL(col);
            /* Fast scan: check if any NAs exist */
            int has_na = 0;
            for (int64_t i = 0; i < n_rows; i++) {
                if (ISNAN(dp[start + i])) { has_na = 1; break; }
            }
            if (!has_na && n_rows > 0) {
                /* Bulk copy — no NAs. A zero-length column has no data and
                 * REAL() can hand back a degenerate pointer, so skip the
                 * copy rather than pass it to memcpy. */
                memcpy(arr.buf.dbl, dp + start, (size_t)n_rows * sizeof(double));
            } else if (has_na) {
                for (int64_t i = 0; i < n_rows; i++) {
                    if (ISNA(dp[start + i]) || ISNAN(dp[start + i])) {
                        vec_array_set_null(&arr, i);
                        arr.buf.dbl[i] = 0.0;
                    } else {
                        arr.buf.dbl[i] = dp[start + i];
                    }
                }
            }
            break;
        }
        case VEC_BOOL: {
            int *lp = LOGICAL(col);
            for (int64_t i = 0; i < n_rows; i++) {
                if (lp[start + i] == NA_LOGICAL) {
                    vec_array_set_null(&arr, i);
                    arr.buf.bln[i] = 0;
                } else {
                    arr.buf.bln[i] = (uint8_t)(lp[start + i] != 0);
                }
            }
            break;
        }
        case VEC_STRING: {
            /* First pass: compute total string length */
            int64_t total_len = 0;
            for (int64_t i = 0; i < n_rows; i++) {
                SEXP s = STRING_ELT(col, (R_xlen_t)(start + i));
                if (s == NA_STRING) continue;
                total_len += (int64_t)strlen(CHAR(s));
            }
            free(arr.buf.str.data);  /* free 1-byte from vec_array_alloc */
            arr.buf.str.data = (char *)malloc((size_t)(total_len > 0 ? total_len : 1));
            if (!arr.buf.str.data)
                vectra_error("alloc failed for string data");
            arr.buf.str.data_len = total_len;

            int64_t offset = 0;
            for (int64_t i = 0; i < n_rows; i++) {
                arr.buf.str.offsets[i] = offset;
                SEXP s = STRING_ELT(col, (R_xlen_t)(start + i));
                if (s == NA_STRING) {
                    vec_array_set_null(&arr, i);
                } else {
                    const char *cs = CHAR(s);
                    int64_t slen = (int64_t)strlen(cs);
                    memcpy(arr.buf.str.data + offset, cs, (size_t)slen);
                    offset += slen;
                }
            }
            arr.buf.str.offsets[n_rows] = offset;
            break;
        }
        }
        } /* end !is_factor */

        batch->columns[c] = arr;
    }

    return batch;
}

VecBatch *df_to_batch(SEXP df) {
    if (Rf_length(df) == 0) vectra_error("data.frame has no columns");
    return df_to_batch_range(df, 0, (int64_t)XLENGTH(VECTOR_ELT(df, 0)), NULL);
}

/* --- Expression parser: R list -> VecExpr --- */

const char *list_get_string(SEXP lst, const char *field) {
    SEXP names = Rf_getAttrib(lst, R_NamesSymbol);
    for (R_xlen_t i = 0; i < XLENGTH(lst); i++) {
        if (strcmp(CHAR(STRING_ELT(names, i)), field) == 0) {
            SEXP val = VECTOR_ELT(lst, i);
            if (TYPEOF(val) == STRSXP && XLENGTH(val) > 0)
                return CHAR(STRING_ELT(val, 0));
            return NULL;
        }
    }
    return NULL;
}

SEXP list_get(SEXP lst, const char *field) {
    SEXP names = Rf_getAttrib(lst, R_NamesSymbol);
    for (R_xlen_t i = 0; i < XLENGTH(lst); i++) {
        if (strcmp(CHAR(STRING_ELT(names, i)), field) == 0)
            return VECTOR_ELT(lst, i);
    }
    return R_NilValue;
}

/* Narrow ints are widened to int64 at eval (see EXPR_COL_REF), so a value
   branch's effective runtime type is its widened form. */
static VecType widen_narrow_int(VecType t) {
    return (t == VEC_INT8 || t == VEC_INT16 || t == VEC_INT32) ? VEC_INT64 : t;
}

/* Common result type over N value branches, matching R's case_when/coalesce
   and this engine's if_else rule: a string branch wins (numeric branches then
   format to string at eval); otherwise the widest numeric/bool type. */
static VecType fold_value_type(VecExpr **vals, int nvals) {
    int any_string = 0, have = 0;
    VecType acc = VEC_BOOL;
    for (int i = 0; i < nvals; i++) {
        VecType vt = vals[i]->result_type;
        if (vt == VEC_STRING) { any_string = 1; continue; }
        vt = widen_narrow_int(vt);
        acc = have ? vec_common_type(acc, vt) : vt;
        have = 1;
    }
    if (any_string) return VEC_STRING;
    return have ? acc : VEC_BOOL;
}

/* Resolve whether a datetime operand is a Date (days) or POSIXct (seconds)
   from the source column's schema annotation. Only a direct column reference
   carries the class through; a computed operand returns 0 (unknown). */
static char resolve_date_scale(const VecExpr *operand, const VecSchema *schema) {
    if (!operand || operand->kind != EXPR_COL_REF || !schema->col_annotations)
        return 0;
    int idx = vec_schema_find_col(schema, operand->col_name);
    if (idx < 0) return 0;
    const char *ann = schema->col_annotations[idx];
    if (!ann) return 0;
    if (strncmp(ann, "Date", 4) == 0) return 'D';
    if (strncmp(ann, "POSIXct", 7) == 0) return 'T';
    return 0;
}

typedef struct {
    char   *level;
    int64_t rank;
} LevelEntry;

static int level_entry_cmp(const void *a, const void *b) {
    return strcmp(((const LevelEntry *)a)->level, ((const LevelEntry *)b)->level);
}

/* The level-rank expression of factor column `name`: its values as their
   1-based position in the level list, the order R sorts a factor by. */
static VecExpr *level_rank_expr(const char *name, const VecSchema *schema) {
    int idx = vec_schema_find_col(schema, name);
    const char *ann = idx >= 0 ? schema->col_annotations[idx] : NULL;
    if (!vec_annotation_is_factor(ann) || schema->col_types[idx] != VEC_STRING)
        vectra_error("column '%s' is not a factor", name);

    int64_t n = 0, len;
    const char *lev, *pos = ann;
    while (vec_factor_next_level(&pos, &len)) n++;
    LevelEntry *ent = (LevelEntry *)malloc((size_t)(n + 1) * sizeof(LevelEntry));
    VecExpr *e = vec_expr_alloc(EXPR_LEVEL_RANK);
    e->set_str = (char **)calloc((size_t)(n + 1), sizeof(char *));
    e->set_i64 = (int64_t *)malloc((size_t)(n + 1) * sizeof(int64_t));
    if (!ent || !e->set_str || !e->set_i64)
        vectra_error("alloc failed for factor levels");
    pos = ann;
    for (int64_t i = 0; (lev = vec_factor_next_level(&pos, &len)) != NULL; i++) {
        ent[i].level = (char *)malloc((size_t)len + 1);
        if (!ent[i].level) vectra_error("alloc failed for factor levels");
        memcpy(ent[i].level, lev, (size_t)len);
        ent[i].level[len] = '\0';
        ent[i].rank = i + 1;
    }
    qsort(ent, (size_t)n, sizeof(LevelEntry), level_entry_cmp);
    for (int64_t i = 0; i < n; i++) {
        e->set_str[i] = ent[i].level;
        e->set_i64[i] = ent[i].rank;
    }
    free(ent);
    e->n_set = n;
    e->operand = vec_expr_alloc(EXPR_COL_REF);
    e->operand->col_name = vec_strdup(name);
    e->operand->result_type = VEC_STRING;
    e->result_type = VEC_INT64;
    return e;
}

VecExpr *parse_expr(SEXP lst, const VecSchema *schema) {
    if (TYPEOF(lst) != VECSXP)
        vectra_error("expression must be a list");

    const char *kind = list_get_string(lst, "kind");
    if (!kind) vectra_error("expression list missing 'kind'");

    if (strcmp(kind, "col_ref") == 0) {
        const char *name = list_get_string(lst, "name");
        if (!name) vectra_error("col_ref missing 'name'");
        VecExpr *e = vec_expr_alloc(EXPR_COL_REF);
        e->col_name = (char *)malloc(strlen(name) + 1);
        strcpy(e->col_name, name);
        /* Resolve type from schema */
        int idx = vec_schema_find_col(schema, name);
        if (idx >= 0)
            e->result_type = schema->col_types[idx];
        else
            e->result_type = VEC_DOUBLE; /* fallback */
        return e;
    }
    if (strcmp(kind, "lit_double") == 0) {
        SEXP val = list_get(lst, "value");
        VecExpr *e = vec_expr_alloc(EXPR_LIT_DOUBLE);
        e->lit_dbl = Rf_asReal(val);
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "lit_integer") == 0) {
        SEXP val = list_get(lst, "value");
        VecExpr *e = vec_expr_alloc(EXPR_LIT_INT64);
        e->lit_i64 = (int64_t)Rf_asInteger(val);
        e->result_type = VEC_INT64;
        return e;
    }
    if (strcmp(kind, "lit_logical") == 0) {
        SEXP val = list_get(lst, "value");
        VecExpr *e = vec_expr_alloc(EXPR_LIT_BOOL);
        e->lit_bln = (uint8_t)(Rf_asLogical(val) != 0);
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "lit_string") == 0) {
        const char *val = list_get_string(lst, "value");
        VecExpr *e = vec_expr_alloc(EXPR_LIT_STRING);
        e->lit_str = (char *)malloc(strlen(val) + 1);
        strcpy(e->lit_str, val);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "lit_na") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_LIT_NA);
        e->result_type = VEC_DOUBLE; /* default NA type */
        return e;
    }
    if (strcmp(kind, "arith") == 0) {
        const char *op_str = list_get_string(lst, "op");
        VecExpr *e = vec_expr_alloc(EXPR_ARITH);
        e->op = op_str[0];
        e->left = parse_expr(list_get(lst, "left"), schema);
        e->right = parse_expr(list_get(lst, "right"), schema);
        /* Infer result type. "/" is always double (R semantics), matching
           vec_arith which forces double division. */
        VecType lt = e->left->result_type;
        VecType rt = e->right->result_type;
        if (e->op == '/' || lt == VEC_DOUBLE || rt == VEC_DOUBLE)
            e->result_type = VEC_DOUBLE;
        else
            e->result_type = VEC_INT64;
        return e;
    }
    if (strcmp(kind, "cmp") == 0) {
        const char *op_str = list_get_string(lst, "op");
        VecExpr *e = vec_expr_alloc(EXPR_CMP);
        e->op = op_str[0];
        e->op2 = (strlen(op_str) > 1) ? op_str[1] : ' ';
        e->left = parse_expr(list_get(lst, "left"), schema);
        e->right = parse_expr(list_get(lst, "right"), schema);
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "bool") == 0) {
        const char *op_str = list_get_string(lst, "op");
        VecExpr *e = vec_expr_alloc(EXPR_BOOL);
        e->op = op_str[0];
        if (op_str[0] == '!') {
            e->operand = parse_expr(list_get(lst, "operand"), schema);
        } else {
            e->left = parse_expr(list_get(lst, "left"), schema);
            e->right = parse_expr(list_get(lst, "right"), schema);
        }
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "is_na") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_IS_NA);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "negate") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_NEGATE);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = e->operand->result_type;
        return e;
    }
    if (strcmp(kind, "nchar") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_NCHAR);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_INT64;
        return e;
    }
    if (strcmp(kind, "substr") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_SUBSTR);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->left = parse_expr(list_get(lst, "start"), schema);
        e->right = parse_expr(list_get(lst, "stop"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "grepl") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_GREPL);
        const char *pat = list_get_string(lst, "pattern");
        if (!pat) vectra_error("grepl missing 'pattern'");
        e->lit_str = (char *)malloc(strlen(pat) + 1);
        strcpy(e->lit_str, pat);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        SEXP fixed_sexp = list_get(lst, "fixed");
        e->fixed = (fixed_sexp != R_NilValue) ? Rf_asLogical(fixed_sexp) : 1;
        SEXP ic_sexp = list_get(lst, "ignore_case");
        e->ignore_case = (ic_sexp != R_NilValue) ? Rf_asLogical(ic_sexp) : 0;
        e->result_type = VEC_BOOL;
        return e;
    }

    if (strcmp(kind, "math_unary") == 0) {
        const char *fn = list_get_string(lst, "fn");
        int idx = vec_math_lookup(fn, 1);
        if (idx < 0) vectra_error("unknown math function: %s", fn ? fn : "(null)");
        VecExpr *e = vec_expr_alloc(EXPR_MATH_UNARY);
        e->math_fn = idx;
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "if_else") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_IF_ELSE);
        e->cond = parse_expr(list_get(lst, "cond"), schema);
        e->then_expr = parse_expr(list_get(lst, "then_expr"), schema);
        e->else_expr = parse_expr(list_get(lst, "else_expr"), schema);
        /* Must match the common type the evaluator coerces both branches to
           (string > double > int64 > bool); otherwise the column schema and the
           produced array disagree and int64/double bits get reinterpreted -- e.g.
           ifelse(int64_col, NA) where the NA literal is typed double. */
        VecType tt = e->then_expr->result_type, et = e->else_expr->result_type;
        if (tt == VEC_STRING || et == VEC_STRING)      e->result_type = VEC_STRING;
        else if (tt == VEC_DOUBLE || et == VEC_DOUBLE) e->result_type = VEC_DOUBLE;
        else if (tt == VEC_INT64 || et == VEC_INT64)   e->result_type = VEC_INT64;
        else                                           e->result_type = tt;
        return e;
    }
    if (strcmp(kind, "cast") == 0) {
        const char *to = list_get_string(lst, "to");
        VecExpr *e = vec_expr_alloc(EXPR_CAST);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        if (strcmp(to, "double") == 0) e->cast_to = VEC_DOUBLE;
        else if (strcmp(to, "int64") == 0) e->cast_to = VEC_INT64;
        else if (strcmp(to, "bool") == 0) e->cast_to = VEC_BOOL;
        else if (strcmp(to, "string") == 0) e->cast_to = VEC_STRING;
        else vectra_error("unknown cast target: %s", to);
        e->result_type = e->cast_to;
        return e;
    }
    if (strcmp(kind, "tolower") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_TOLOWER);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "toupper") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_TOUPPER);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "trimws") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_TRIMWS);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "in") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_IN);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        SEXP set_sexp = list_get(lst, "set");
        int64_t raw_n = Rf_length(set_sexp);
        VecType ot = e->operand->result_type;
        int set_is_str = (TYPEOF(set_sexp) == STRSXP);

        /* Match on a common comparison type derived from the operand column
         * and the literal set, mirroring R's promotion in match(). A string
         * column only meets a string set (numeric<->string coercion would have
         * to reproduce R's formatting, so it is rejected rather than guessed);
         * otherwise both sides compare as double when either is double, else as
         * int64. NA set elements can only match an NA operand (handled by the
         * matcher's validity check) so they are dropped. */
        if (ot == VEC_STRING || set_is_str) {
            if (ot != VEC_STRING || !set_is_str)
                vectra_error("%%in%%: a string column can only be matched against "
                             "a character set (and vice versa)");
            e->set_type = VEC_STRING;
            e->set_str = (char **)malloc((size_t)(raw_n > 0 ? raw_n : 1) * sizeof(char *));
            int64_t k = 0;
            for (int64_t i = 0; i < raw_n; i++) {
                SEXP elt = STRING_ELT(set_sexp, i);
                if (elt == NA_STRING) { e->set_has_na = 1; continue; }  /* not a literal "NA" */
                const char *s = CHAR(elt);
                e->set_str[k] = (char *)malloc(strlen(s) + 1);
                strcpy(e->set_str[k], s);
                k++;
            }
            e->n_set = k;
        } else if (ot == VEC_DOUBLE || TYPEOF(set_sexp) == REALSXP) {
            e->set_type = VEC_DOUBLE;
            e->set_dbl = (double *)malloc((size_t)(raw_n > 0 ? raw_n : 1) * sizeof(double));
            int64_t k = 0;
            for (int64_t i = 0; i < raw_n; i++) {
                double v;
                if (TYPEOF(set_sexp) == REALSXP) {
                    v = REAL(set_sexp)[i];
                    if (R_IsNA(v)) { e->set_has_na = 1; continue; }  /* keep NaN, drop true NA */
                } else if (TYPEOF(set_sexp) == INTSXP) {
                    if (INTEGER(set_sexp)[i] == NA_INTEGER) { e->set_has_na = 1; continue; }
                    v = (double)INTEGER(set_sexp)[i];
                } else { /* LGLSXP */
                    if (LOGICAL(set_sexp)[i] == NA_LOGICAL) { e->set_has_na = 1; continue; }
                    v = (double)LOGICAL(set_sexp)[i];
                }
                e->set_dbl[k++] = v;
            }
            e->n_set = k;
        } else { /* operand int64/bool, set int or logical */
            e->set_type = VEC_INT64;
            e->set_i64 = (int64_t *)malloc((size_t)(raw_n > 0 ? raw_n : 1) * sizeof(int64_t));
            int64_t k = 0;
            for (int64_t i = 0; i < raw_n; i++) {
                if (TYPEOF(set_sexp) == INTSXP) {
                    if (INTEGER(set_sexp)[i] == NA_INTEGER) { e->set_has_na = 1; continue; }
                    e->set_i64[k++] = (int64_t)INTEGER(set_sexp)[i];
                } else if (TYPEOF(set_sexp) == LGLSXP) {
                    if (LOGICAL(set_sexp)[i] == NA_LOGICAL) { e->set_has_na = 1; continue; }
                    e->set_i64[k++] = (int64_t)LOGICAL(set_sexp)[i];
                } else {
                    vectra_error("%%in%%: unsupported set type for a numeric column");
                }
            }
            e->n_set = k;
        }
        e->result_type = VEC_BOOL;
        return e;
    }

    if (strcmp(kind, "paste0") == 0) {
        /* Backward compat: old 2-arg paste0 with left/right fields */
        VecExpr *e = vec_expr_alloc(EXPR_PASTE0);
        e->left = parse_expr(list_get(lst, "left"), schema);
        e->right = parse_expr(list_get(lst, "right"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "paste") == 0) {
        /* N-arg paste/paste0 with children array */
        SEXP args_sexp = list_get(lst, "args");
        int64_t nc = Rf_length(args_sexp);
        VecExpr *e = vec_expr_alloc(EXPR_PASTE);
        e->n_children = nc;
        e->children = (VecExpr **)malloc((size_t)nc * sizeof(VecExpr *));
        for (int64_t i = 0; i < nc; i++)
            e->children[i] = parse_expr(VECTOR_ELT(args_sexp, (R_xlen_t)i), schema);
        SEXP sep_sexp = list_get(lst, "sep");
        if (sep_sexp != R_NilValue && TYPEOF(sep_sexp) == STRSXP) {
            const char *sep = CHAR(STRING_ELT(sep_sexp, 0));
            e->paste_sep = (char *)malloc(strlen(sep) + 1);
            strcpy(e->paste_sep, sep);
        }
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "case_when") == 0) {
        SEXP cases_sexp = list_get(lst, "cases");
        SEXP def_sexp = list_get(lst, "default");
        int n_cases = Rf_length(cases_sexp);
        int has_default = (def_sexp != R_NilValue && TYPEOF(def_sexp) == VECSXP);
        VecExpr *e = vec_expr_alloc(EXPR_CASE_WHEN);
        e->n_children = n_cases * 2 + (has_default ? 1 : 0);
        e->children = (VecExpr **)malloc((size_t)e->n_children * sizeof(VecExpr *));
        for (int i = 0; i < n_cases; i++) {
            SEXP cas = VECTOR_ELT(cases_sexp, i);
            e->children[i * 2] = parse_expr(list_get(cas, "cond"), schema);
            e->children[i * 2 + 1] = parse_expr(list_get(cas, "val"), schema);
        }
        if (has_default)
            e->children[n_cases * 2] = parse_expr(def_sexp, schema);
        /* Result type is the common type of every value branch and the
           default, not the first value's type -- so a mix like
           case_when(x > 2 ~ 1L, .default = 2.5) yields double, not a
           reinterpret of 2.5's bits as int64. */
        VecExpr **vals = (VecExpr **)malloc((size_t)(n_cases + 1) * sizeof(VecExpr *));
        int nvals = 0;
        for (int i = 0; i < n_cases; i++) vals[nvals++] = e->children[i * 2 + 1];
        if (has_default) vals[nvals++] = e->children[n_cases * 2];
        e->result_type = fold_value_type(vals, nvals);
        free(vals);
        return e;
    }
    if (strcmp(kind, "coalesce") == 0) {
        SEXP args_sexp = list_get(lst, "args");
        int64_t nc = Rf_length(args_sexp);
        VecExpr *e = vec_expr_alloc(EXPR_COALESCE);
        e->n_children = nc;
        e->children = (VecExpr **)malloc((size_t)nc * sizeof(VecExpr *));
        for (int64_t i = 0; i < nc; i++)
            e->children[i] = parse_expr(VECTOR_ELT(args_sexp, (R_xlen_t)i), schema);
        /* Common type of all arguments, not the first -- coalesce(dbl, int)
           must compare as double, not read the int's bits as a double. */
        e->result_type = (nc > 0) ? fold_value_type(e->children, (int)nc) : VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "startsWith") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_STARTSWITH);
        const char *prefix = list_get_string(lst, "prefix");
        e->lit_str = (char *)malloc(strlen(prefix) + 1);
        strcpy(e->lit_str, prefix);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "endsWith") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_ENDSWITH);
        const char *suffix = list_get_string(lst, "suffix");
        e->lit_str = (char *)malloc(strlen(suffix) + 1);
        strcpy(e->lit_str, suffix);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_BOOL;
        return e;
    }
    if (strcmp(kind, "gsub") == 0 || strcmp(kind, "sub") == 0) {
        VecExpr *e = vec_expr_alloc(strcmp(kind, "gsub") == 0 ? EXPR_GSUB : EXPR_SUB);
        const char *pat = list_get_string(lst, "pattern");
        const char *rep = list_get_string(lst, "replacement");
        e->gsub_pattern = (char *)malloc(strlen(pat) + 1);
        strcpy(e->gsub_pattern, pat);
        e->gsub_replacement = (char *)malloc(strlen(rep) + 1);
        strcpy(e->gsub_replacement, rep);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        SEXP fixed_sexp = list_get(lst, "fixed");
        e->fixed = (fixed_sexp != R_NilValue) ? Rf_asLogical(fixed_sexp) : 1;
        SEXP ic_sexp = list_get(lst, "ignore_case");
        e->ignore_case = (ic_sexp != R_NilValue) ? Rf_asLogical(ic_sexp) : 0;
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "str_extract") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_STR_EXTRACT);
        const char *pat = list_get_string(lst, "pattern");
        if (!pat) vectra_error("str_extract missing 'pattern'");
        e->lit_str = (char *)malloc(strlen(pat) + 1);
        strcpy(e->lit_str, pat);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_STRING;
        return e;
    }
    if (strcmp(kind, "math_binary") == 0) {
        const char *fn = list_get_string(lst, "fn");
        int idx = vec_math_lookup(fn, 2);
        if (idx < 0) vectra_error("unknown math function: %s", fn ? fn : "(null)");
        VecExpr *e = vec_expr_alloc(EXPR_MATH_BINARY);
        e->math_fn = idx;
        e->left = parse_expr(list_get(lst, "left"), schema);
        e->right = parse_expr(list_get(lst, "right"), schema);
        e->result_type = VEC_DOUBLE;
        return e;
    }

    if (strcmp(kind, "level_rank") == 0) {
        const char *name = list_get_string(lst, "name");
        if (!name) vectra_error("level_rank missing 'name'");
        return level_rank_expr(name, schema);
    }
    if (strcmp(kind, "date_part") == 0) {
        const char *part = list_get_string(lst, "part");
        if (!part) vectra_error("date_part missing 'part'");
        VecExpr *e = vec_expr_alloc(EXPR_DATE_PART);
        e->date_part = part[0];
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->date_scale = resolve_date_scale(e->operand, schema);
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "as_date") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_AS_DATE);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "levenshtein") == 0 || strcmp(kind, "levenshtein_norm") == 0) {
        int is_norm = (strcmp(kind, "levenshtein_norm") == 0);
        VecExpr *e = vec_expr_alloc(is_norm ? EXPR_LEVENSHTEIN_NORM : EXPR_LEVENSHTEIN);
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->max_dist = -1;  /* default: no bound */

        /* pattern: can be a literal string or a column expression */
        SEXP pattern = list_get(lst, "pattern");
        if (pattern != R_NilValue) {
            SEXP pat_kind = list_get(pattern, "kind");
            if (pat_kind != R_NilValue && TYPEOF(pat_kind) == STRSXP &&
                strcmp(CHAR(STRING_ELT(pat_kind, 0)), "lit_string") == 0) {
                /* Literal string pattern -> store in lit_str */
                const char *s = CHAR(STRING_ELT(list_get(pattern, "value"), 0));
                e->lit_str = (char *)malloc(strlen(s) + 1);
                strcpy(e->lit_str, s);
            } else {
                /* Column or expression -> store in left */
                e->left = parse_expr(pattern, schema);
            }
        }

        /* Optional max_dist parameter */
        SEXP md = list_get(lst, "max_dist");
        if (md != R_NilValue) {
            if (TYPEOF(md) == REALSXP) e->max_dist = (int64_t)REAL(md)[0];
            else if (TYPEOF(md) == INTSXP) e->max_dist = (int64_t)INTEGER(md)[0];
        }

        e->result_type = is_norm ? VEC_DOUBLE : VEC_INT64;
        return e;
    }
    if (strcmp(kind, "dl_dist") == 0 || strcmp(kind, "dl_dist_norm") == 0) {
        int is_norm = (strcmp(kind, "dl_dist_norm") == 0);
        VecExpr *e = vec_expr_alloc(is_norm ? EXPR_DL_DIST_NORM : EXPR_DL_DIST);
        e->operand = parse_expr(list_get(lst, "operand"), schema);

        SEXP pattern = list_get(lst, "pattern");
        if (pattern != R_NilValue) {
            SEXP pat_kind = list_get(pattern, "kind");
            if (pat_kind != R_NilValue && TYPEOF(pat_kind) == STRSXP &&
                strcmp(CHAR(STRING_ELT(pat_kind, 0)), "lit_string") == 0) {
                const char *s = CHAR(STRING_ELT(list_get(pattern, "value"), 0));
                e->lit_str = (char *)malloc(strlen(s) + 1);
                strcpy(e->lit_str, s);
            } else {
                e->left = parse_expr(pattern, schema);
            }
        }

        SEXP md = list_get(lst, "max_dist");
        if (md != R_NilValue) {
            if (TYPEOF(md) == REALSXP) e->max_dist = (int64_t)REAL(md)[0];
            else if (TYPEOF(md) == INTSXP) e->max_dist = (int64_t)INTEGER(md)[0];
        }

        e->result_type = is_norm ? VEC_DOUBLE : VEC_INT64;
        return e;
    }
    if (strcmp(kind, "jaro_winkler") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_JARO_WINKLER);
        e->operand = parse_expr(list_get(lst, "operand"), schema);

        SEXP pattern = list_get(lst, "pattern");
        if (pattern != R_NilValue) {
            SEXP pat_kind = list_get(pattern, "kind");
            if (pat_kind != R_NilValue && TYPEOF(pat_kind) == STRSXP &&
                strcmp(CHAR(STRING_ELT(pat_kind, 0)), "lit_string") == 0) {
                const char *s = CHAR(STRING_ELT(list_get(pattern, "value"), 0));
                e->lit_str = (char *)malloc(strlen(s) + 1);
                strcpy(e->lit_str, s);
            } else {
                e->left = parse_expr(pattern, schema);
            }
        }

        e->result_type = VEC_DOUBLE;
        return e;
    }

    if (strcmp(kind, "resolve") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_RESOLVE);
        e->operand = parse_expr(list_get(lst, "fk"), schema);
        e->left = parse_expr(list_get(lst, "pk"), schema);
        e->right = parse_expr(list_get(lst, "val"), schema);
        e->result_type = e->right->result_type;
        return e;
    }
    if (strcmp(kind, "propagate") == 0) {
        VecExpr *e = vec_expr_alloc(EXPR_PROPAGATE);
        e->operand = parse_expr(list_get(lst, "parent_fk"), schema);
        e->left = parse_expr(list_get(lst, "pk"), schema);
        e->right = parse_expr(list_get(lst, "seed"), schema);
        e->result_type = e->right->result_type;
        return e;
    }
    if (strcmp(kind, "geom") == 0) {
        const char *fn = list_get_string(lst, "fn");
        if (!fn) vectra_error("geom expression missing 'fn'");
        VecExpr *e = vec_expr_alloc(EXPR_GEOM);
        e->geom_fn = fn[0];
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        /* `param` (buffer/simplify scalar) and `other` (binary second geometry)
           are mutually exclusive and both ride on `right`. */
        SEXP param = list_get(lst, "param");
        if (param != R_NilValue) e->right = parse_expr(param, schema);
        SEXP other = list_get(lst, "other");
        if (other != R_NilValue) e->right = parse_expr(other, schema);
        e->result_type = vec_expr_geom_result_type(e->geom_fn);
        return e;
    }
    if (strcmp(kind, "floor_time") == 0) {
        const char *unit = list_get_string(lst, "unit");
        if (!unit) vectra_error("floor_time missing 'unit'");
        VecExpr *e = vec_expr_alloc(EXPR_FLOOR_TIME);
        e->date_part = unit[0];
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        e->date_scale = resolve_date_scale(e->operand, schema);
        SEXP nn = list_get(lst, "n");
        e->lit_i64 = 1;
        if (nn != R_NilValue) {
            if (TYPEOF(nn) == REALSXP) e->lit_i64 = (int64_t)REAL(nn)[0];
            else if (TYPEOF(nn) == INTSXP) e->lit_i64 = (int64_t)INTEGER(nn)[0];
        }
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "vec_dist") == 0) {
        const char *fn = list_get_string(lst, "fn");
        if (!fn) vectra_error("vec_dist expression missing 'fn'");
        VecExpr *e = vec_expr_alloc(EXPR_VEC_DIST);
        e->vec_fn = fn[0];
        e->operand = parse_expr(list_get(lst, "operand"), schema);
        /* Second operand: a constant query vector (lit_string) or another
           embedding column. Mutually exclusive. */
        SEXP query = list_get(lst, "query");
        if (query != R_NilValue) {
            SEXP q_kind = list_get(query, "kind");
            if (q_kind != R_NilValue && TYPEOF(q_kind) == STRSXP &&
                strcmp(CHAR(STRING_ELT(q_kind, 0)), "lit_string") == 0) {
                const char *s = CHAR(STRING_ELT(list_get(query, "value"), 0));
                e->lit_str = (char *)malloc(strlen(s) + 1);
                strcpy(e->lit_str, s);
            } else {
                e->left = parse_expr(query, schema);
            }
        }
        e->result_type = VEC_DOUBLE;
        return e;
    }
    if (strcmp(kind, "seq") == 0) {
        const char *fn = list_get_string(lst, "fn");
        if (!fn) vectra_error("seq expression missing 'fn'");
        VecExpr *e = vec_expr_alloc(EXPR_SEQ);
        e->seq_fn = fn[0];
        e->operand = parse_expr(list_get(lst, "operand"), schema);

        /* seq_translate: codon-table id (default 1 = standard). */
        SEXP tbl = list_get(lst, "table");
        if (tbl != R_NilValue) {
            if (TYPEOF(tbl) == REALSXP) e->lit_i64 = (int64_t)REAL(tbl)[0];
            else if (TYPEOF(tbl) == INTSXP) e->lit_i64 = (int64_t)INTEGER(tbl)[0];
        }

        /* seq_subseq: start on left, width on right. */
        SEXP start = list_get(lst, "start");
        if (start != R_NilValue) e->left = parse_expr(start, schema);
        SEXP width = list_get(lst, "width");
        if (width != R_NilValue) e->right = parse_expr(width, schema);

        /* seq_dist: second sequence (constant -> lit_str, else column on left)
           and method code on op ('l'/'d'/'h'). */
        SEXP ref = list_get(lst, "ref");
        if (ref != R_NilValue) {
            SEXP r_kind = list_get(ref, "kind");
            if (r_kind != R_NilValue && TYPEOF(r_kind) == STRSXP &&
                strcmp(CHAR(STRING_ELT(r_kind, 0)), "lit_string") == 0) {
                const char *s = CHAR(STRING_ELT(list_get(ref, "value"), 0));
                e->lit_str = (char *)malloc(strlen(s) + 1);
                strcpy(e->lit_str, s);
            } else {
                e->left = parse_expr(ref, schema);
            }
        }
        const char *method = list_get_string(lst, "method");
        if (method) e->op = method[0];

        e->result_type = vec_expr_seq_result_type(e->seq_fn);
        return e;
    }

    vectra_error("unknown expression kind: %s", kind);
    return NULL;
}
