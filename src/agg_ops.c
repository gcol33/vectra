#include "agg_ops.h"
#include "array.h"
#include "error.h"
#include <R.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>
#include <math.h>

/* Read any integer column value as int64 (handles narrow types) */
static inline int64_t agg_get_i64(const VecArray *col, int64_t row) {
    switch (col->type) {
    case VEC_INT64:  return col->buf.i64[row];
    case VEC_INT32:  return (int64_t)col->buf.i32[row];
    case VEC_INT16:  return (int64_t)col->buf.i16[row];
    case VEC_INT8:   return (int64_t)col->buf.i8[row];
    case VEC_BOOL:   return (int64_t)col->buf.bln[row];
    default:         return 0;
    }
}

/*
 * NA semantics (matches R/dplyr):
 *
 * Without na.rm (default):
 *   sum/mean/min/max: any NA in group -> result is NA
 *   n():     counts all rows (NAs included)
 *   count(): counts non-NA values only (not yet exposed)
 *
 * With na.rm = TRUE:
 *   sum:  all-NA group -> 0       (R: sum(c(NA,NA), na.rm=TRUE) == 0)
 *   mean: all-NA group -> NaN     (R: mean(c(NA,NA), na.rm=TRUE) is NaN)
 *   min:  all-NA group -> Inf     (R: min(c(NA,NA), na.rm=TRUE) == Inf)
 *   max:  all-NA group -> -Inf    (R: max(c(NA,NA), na.rm=TRUE) == -Inf)
 *   min/max of strings: all-NA group -> NA (R: max(character()) is NA)
 */

static int agg_is_extreme(AggKind kind) {
    return kind == AGG_MIN || kind == AGG_MAX;
}

/* Aggregates that compute with their input and so have no value for a string. */
static int agg_needs_numbers(AggKind kind) {
    return kind == AGG_SUM || kind == AGG_MEAN || kind == AGG_VAR ||
           kind == AGG_SD || kind == AGG_ANY || kind == AGG_ALL ||
           kind == AGG_MEDIAN;
}

static const char *agg_kind_name(AggKind kind) {
    switch (kind) {
    case AGG_SUM:    return "sum";
    case AGG_MEAN:   return "mean";
    case AGG_MIN:    return "min";
    case AGG_MAX:    return "max";
    case AGG_VAR:    return "var";
    case AGG_SD:     return "sd";
    case AGG_ANY:    return "any";
    case AGG_ALL:    return "all";
    case AGG_MEDIAN: return "median";
    default:         return "aggregate";
    }
}

/* any()/all() are logical, first()/last()/min()/max() of strings are strings,
   every other aggregate is a double. */
VecType agg_output_type(AggKind kind, VecType input_type) {
    if (kind == AGG_ANY || kind == AGG_ALL)
        return VEC_BOOL;
    if (input_type == VEC_STRING &&
        (kind == AGG_FIRST || kind == AGG_LAST || agg_is_extreme(kind)))
        return VEC_STRING;
    return VEC_DOUBLE;
}

AggAccum agg_accum_init(AggKind kind, VecType input_type, int na_rm,
                        int64_t mem_budget, const char *temp_dir,
                        const VecLevelTable *levels) {
    AggAccum acc;
    memset(&acc, 0, sizeof(acc));
    acc.kind = kind;
    /* Normalize narrow int types to VEC_INT64 for accumulation.
       The feed function uses agg_get_i64() to read any int width. */
    acc.input_type = (input_type == VEC_INT8 || input_type == VEC_INT16 ||
                      input_type == VEC_INT32) ? VEC_INT64 : input_type;
    /* min()/max() have no logical read path; a logical column reduces to its
       0/1 integer values, matching R's min(c(TRUE, FALSE)) == 0. Other kinds
       keep the logical type (sum/mean/any/all read it directly). */
    if (acc.input_type == VEC_BOOL && agg_is_extreme(kind))
        acc.input_type = VEC_INT64;
    acc.na_rm = na_rm;
    acc.mem_budget = mem_budget;
    acc.temp_dir = temp_dir;
    acc.levels = levels;
    return acc;
}

static void grow_has_na(AggAccum *acc, int64_t old_cap, int64_t new_cap) {
    acc->has_na = (int *)realloc(acc->has_na, (size_t)new_cap * sizeof(int));
    if (!acc->has_na) vectra_error("agg alloc failed");
    memset(acc->has_na + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int));
}

/* Per-group owned-string slots for first()/last()/min()/max(). New slots start NULL
   so agg_accum_free can free each unconditionally. */
static void grow_str_val(AggAccum *acc, int64_t old_cap, int64_t new_cap) {
    acc->str_val = (char **)realloc(acc->str_val, (size_t)new_cap * sizeof(char *));
    acc->str_len = (int64_t *)realloc(acc->str_len, (size_t)new_cap * sizeof(int64_t));
    if (!acc->str_val || !acc->str_len) vectra_error("agg alloc failed");
    memset(acc->str_val + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(char *));
    memset(acc->str_len + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int64_t));
}

/* Copy `slen` bytes from `src` into group g's owned slot, replacing any prior
   value. */
static void str_val_set(AggAccum *acc, int64_t g, const char *src, int64_t slen) {
    char *p = (char *)realloc(acc->str_val[g], (size_t)(slen > 0 ? slen : 1));
    if (!p) vectra_error("agg alloc failed");
    if (slen > 0) memcpy(p, src, (size_t)slen);
    acc->str_bytes += slen - acc->str_len[g];
    acc->str_val[g] = p;
    acc->str_len[g] = slen;
}

/* Feed a string to the running min()/max() of group g. Strings compare by their
   bytes, the order arrange() sorts them in; the values of a factor compare by
   the position of their level. */
static void agg_feed_extreme_str(AggAccum *acc, int64_t g, const char *s,
                                 int64_t len) {
    int by_level = acc->levels && acc->levels->label;
    int64_t level = by_level ? vec_level_rank(acc->levels, s, len) : 0;
    if (acc->has_value[g]) {
        int cmp;
        if (by_level) {
            cmp = (level > acc->min_i64[g]) - (level < acc->min_i64[g]);
        } else {
            int64_t cur = acc->str_len[g], m = len < cur ? len : cur;
            cmp = m > 0 ? memcmp(s, acc->str_val[g], (size_t)m) : 0;
            if (cmp == 0) cmp = (len > cur) - (len < cur);
        }
        if (acc->kind == AGG_MIN ? cmp >= 0 : cmp <= 0) return;
    }
    str_val_set(acc, g, s, len);
    acc->min_i64[g] = level;
    acc->has_value[g] = 1;
}

void agg_accum_ensure(AggAccum *acc, int64_t n_groups) {
    if (n_groups <= acc->capacity) {
        acc->n_groups = n_groups;
        return;
    }
    int64_t old_cap = acc->capacity;
    int64_t new_cap = old_cap == 0 ? 64 : old_cap;
    while (new_cap < n_groups) new_cap *= 2;

    switch (acc->kind) {
    case AGG_COUNT:
    case AGG_COUNT_STAR:
        acc->count = (int64_t *)realloc(acc->count, (size_t)new_cap * sizeof(int64_t));
        if (!acc->count) vectra_error("agg alloc failed");
        memset(acc->count + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int64_t));
        break;
    case AGG_SUM:
    case AGG_MEAN:
        acc->count = (int64_t *)realloc(acc->count, (size_t)new_cap * sizeof(int64_t));
        if (!acc->count) vectra_error("agg alloc failed");
        memset(acc->count + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int64_t));
        grow_has_na(acc, old_cap, new_cap);
        if (acc->input_type == VEC_DOUBLE || acc->input_type == VEC_BOOL) {
            acc->sum_dbl = (double *)realloc(acc->sum_dbl, (size_t)new_cap * sizeof(double));
            if (!acc->sum_dbl) vectra_error("agg alloc failed");
            for (int64_t i = old_cap; i < new_cap; i++) acc->sum_dbl[i] = 0.0;
        } else {
            acc->sum_i64 = (int64_t *)realloc(acc->sum_i64, (size_t)new_cap * sizeof(int64_t));
            if (!acc->sum_i64) vectra_error("agg alloc failed");
            memset(acc->sum_i64 + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int64_t));
        }
        break;
    case AGG_MIN:
    case AGG_MAX:
        acc->has_value = (int *)realloc(acc->has_value, (size_t)new_cap * sizeof(int));
        if (!acc->has_value) vectra_error("agg alloc failed");
        memset(acc->has_value + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int));
        grow_has_na(acc, old_cap, new_cap);
        if (acc->input_type == VEC_DOUBLE) {
            acc->min_dbl = (double *)realloc(acc->min_dbl, (size_t)new_cap * sizeof(double));
            acc->max_dbl = (double *)realloc(acc->max_dbl, (size_t)new_cap * sizeof(double));
            if (!acc->min_dbl || !acc->max_dbl) vectra_error("agg alloc failed");
        } else if (acc->input_type == VEC_STRING) {
            grow_str_val(acc, old_cap, new_cap);
            acc->min_i64 = (int64_t *)realloc(acc->min_i64, (size_t)new_cap * sizeof(int64_t));
            if (!acc->min_i64) vectra_error("agg alloc failed");
        } else {
            acc->min_i64 = (int64_t *)realloc(acc->min_i64, (size_t)new_cap * sizeof(int64_t));
            acc->max_i64 = (int64_t *)realloc(acc->max_i64, (size_t)new_cap * sizeof(int64_t));
            if (!acc->min_i64 || !acc->max_i64) vectra_error("agg alloc failed");
        }
        break;
    case AGG_VAR:
    case AGG_SD:
        acc->count = (int64_t *)realloc(acc->count, (size_t)new_cap * sizeof(int64_t));
        if (!acc->count) vectra_error("agg alloc failed");
        memset(acc->count + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int64_t));
        acc->sum_dbl = (double *)realloc(acc->sum_dbl, (size_t)new_cap * sizeof(double));
        if (!acc->sum_dbl) vectra_error("agg alloc failed");
        for (int64_t i = old_cap; i < new_cap; i++) acc->sum_dbl[i] = 0.0;
        acc->m2 = (double *)realloc(acc->m2, (size_t)new_cap * sizeof(double));
        if (!acc->m2) vectra_error("agg alloc failed");
        for (int64_t i = old_cap; i < new_cap; i++) acc->m2[i] = 0.0;
        grow_has_na(acc, old_cap, new_cap);
        break;
    case AGG_FIRST:
        acc->has_first = (int *)realloc(acc->has_first, (size_t)new_cap * sizeof(int));
        if (!acc->has_first) vectra_error("agg alloc failed");
        memset(acc->has_first + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int));
        grow_has_na(acc, old_cap, new_cap);
        if (acc->input_type == VEC_STRING) {
            grow_str_val(acc, old_cap, new_cap);
        } else if (acc->input_type == VEC_INT64) {
            acc->first_i64 = (int64_t *)realloc(acc->first_i64, (size_t)new_cap * sizeof(int64_t));
            if (!acc->first_i64) vectra_error("agg alloc failed");
        } else {
            acc->first_dbl = (double *)realloc(acc->first_dbl, (size_t)new_cap * sizeof(double));
            if (!acc->first_dbl) vectra_error("agg alloc failed");
        }
        break;
    case AGG_LAST:
        acc->has_value = (int *)realloc(acc->has_value, (size_t)new_cap * sizeof(int));
        if (!acc->has_value) vectra_error("agg alloc failed");
        memset(acc->has_value + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int));
        grow_has_na(acc, old_cap, new_cap);
        if (acc->input_type == VEC_STRING) {
            grow_str_val(acc, old_cap, new_cap);
        } else if (acc->input_type == VEC_INT64) {
            acc->last_i64 = (int64_t *)realloc(acc->last_i64, (size_t)new_cap * sizeof(int64_t));
            if (!acc->last_i64) vectra_error("agg alloc failed");
        } else {
            acc->last_dbl = (double *)realloc(acc->last_dbl, (size_t)new_cap * sizeof(double));
            if (!acc->last_dbl) vectra_error("agg alloc failed");
        }
        break;
    case AGG_ANY:
        acc->has_value = (int *)realloc(acc->has_value, (size_t)new_cap * sizeof(int));
        if (!acc->has_value) vectra_error("agg alloc failed");
        memset(acc->has_value + old_cap, 0, (size_t)(new_cap - old_cap) * sizeof(int));
        grow_has_na(acc, old_cap, new_cap);
        break;
    case AGG_ALL:
        acc->has_value = (int *)realloc(acc->has_value, (size_t)new_cap * sizeof(int));
        if (!acc->has_value) vectra_error("agg alloc failed");
        for (int64_t i = old_cap; i < new_cap; i++) acc->has_value[i] = 1;
        grow_has_na(acc, old_cap, new_cap);
        break;
    case AGG_N_DISTINCT:
    case AGG_MEDIAN: {
        acc->store = (AggSpill *)realloc(acc->store, (size_t)new_cap * sizeof(AggSpill));
        if (!acc->store) vectra_error("agg alloc failed");
        AggSpillType et = acc->kind == AGG_MEDIAN ? AGG_SPILL_F64 : AGG_SPILL_U64;
        for (int64_t i = old_cap; i < new_cap; i++)
            agg_spill_init(&acc->store[i], et, acc->mem_budget, acc->temp_dir);
        grow_has_na(acc, old_cap, new_cap);
        break;
    }
    }
    acc->capacity = new_cap;
    acc->n_groups = n_groups;
}

/* --- n_distinct hash set helpers --- */

/* Sentinel: 0 means empty slot. We map hash 0 -> 1 to avoid collision. */
static uint64_t nd_hash_val_i64(int64_t v) {
    uint64_t h = (uint64_t)v * 0x9E3779B97F4A7C15ULL;
    h ^= h >> 33; h *= 0xFF51AFD7ED558CCDULL; h ^= h >> 33;
    return h == 0 ? 1 : h;
}

static uint64_t nd_hash_val_dbl(double v) {
    uint64_t bits;
    memcpy(&bits, &v, sizeof(bits));
    return nd_hash_val_i64((int64_t)bits);
}

static uint64_t nd_hash_val_str(const char *s, int64_t len) {
    /* FNV-1a */
    uint64_t h = 0xCBF29CE484222325ULL;
    for (int64_t i = 0; i < len; i++) {
        h ^= (uint64_t)(unsigned char)s[i];
        h *= 0x100000001B3ULL;
    }
    return h == 0 ? 1 : h;
}

void agg_accum_feed(AggAccum *acc, int64_t group_id,
                    const VecArray *col, int64_t row) {
    int is_valid = col ? vec_array_is_valid(col, row) : 0;

    if (is_valid && acc->input_type == VEC_STRING && agg_needs_numbers(acc->kind)) {
        acc->text_fed = 1;
        return;
    }

    switch (acc->kind) {
    case AGG_COUNT_STAR:
        acc->count[group_id]++;
        break;
    case AGG_COUNT:
        if (is_valid) acc->count[group_id]++;
        break;
    case AGG_SUM:
    case AGG_MEAN:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        acc->count[group_id]++;
        if (acc->input_type == VEC_DOUBLE) {
            acc->sum_dbl[group_id] += col->buf.dbl[row];
        } else if (acc->input_type == VEC_INT64) {
            acc->sum_i64[group_id] += agg_get_i64(col, row);
        } else if (acc->input_type == VEC_BOOL) {
            acc->sum_dbl[group_id] += (double)col->buf.bln[row];
        }
        break;
    case AGG_MIN:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        if (acc->input_type == VEC_DOUBLE) {
            double v = col->buf.dbl[row];
            /* NaN has no ordering: v < min is always false, so without this a NaN
               is silently skipped unless it is the first value (order-dependent).
               R propagates it: a NaN in the group makes min NaN (na.rm drops it). */
            if (isnan(v)) { if (!acc->na_rm) acc->has_na[group_id] = 1; break; }
            if (!acc->has_value[group_id] || v < acc->min_dbl[group_id]) {
                acc->min_dbl[group_id] = v;
                acc->has_value[group_id] = 1;
            }
        } else if (acc->input_type == VEC_INT64) {
            int64_t v = agg_get_i64(col, row);
            if (!acc->has_value[group_id] || v < acc->min_i64[group_id]) {
                acc->min_i64[group_id] = v;
                acc->has_value[group_id] = 1;
            }
        } else if (acc->input_type == VEC_STRING) {
            int64_t so = col->buf.str.offsets[row];
            agg_feed_extreme_str(acc, group_id, col->buf.str.data + so,
                                 col->buf.str.offsets[row + 1] - so);
        }
        break;
    case AGG_MAX:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        if (acc->input_type == VEC_DOUBLE) {
            double v = col->buf.dbl[row];
            if (isnan(v)) { if (!acc->na_rm) acc->has_na[group_id] = 1; break; }
            if (!acc->has_value[group_id] || v > acc->max_dbl[group_id]) {
                acc->max_dbl[group_id] = v;
                acc->has_value[group_id] = 1;
            }
        } else if (acc->input_type == VEC_INT64) {
            int64_t v = agg_get_i64(col, row);
            if (!acc->has_value[group_id] || v > acc->max_i64[group_id]) {
                acc->max_i64[group_id] = v;
                acc->has_value[group_id] = 1;
            }
        } else if (acc->input_type == VEC_STRING) {
            int64_t so = col->buf.str.offsets[row];
            agg_feed_extreme_str(acc, group_id, col->buf.str.data + so,
                                 col->buf.str.offsets[row + 1] - so);
        }
        break;
    case AGG_VAR:
    case AGG_SD:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        acc->count[group_id]++;
        {
            double val;
            if (acc->input_type == VEC_DOUBLE)
                val = col->buf.dbl[row];
            else if (acc->input_type == VEC_INT64)
                val = (double)agg_get_i64(col, row);
            else
                val = (double)col->buf.bln[row];
            /* Welford's online algorithm */
            double delta = val - acc->sum_dbl[group_id];  /* sum_dbl holds mean */
            acc->sum_dbl[group_id] += delta / (double)acc->count[group_id];
            double delta2 = val - acc->sum_dbl[group_id];
            acc->m2[group_id] += delta * delta2;
        }
        break;
    case AGG_FIRST:
        /* dplyr first(): the literal first element of the group. With the
           default na_rm = FALSE, capture on the very first row seen whether it
           is NA or not, so a later NA cannot poison a non-NA first element and
           an NA first element yields NA. With na_rm = TRUE, skip NA rows and
           capture the first non-NA element. has_na[group_id] marks that the
           captured element itself is NA (consumed by agg_accum_finish). */
        if (acc->na_rm && !is_valid) break;
        if (!acc->has_first[group_id]) {
            acc->has_first[group_id] = 1;
            if (!is_valid) {
                acc->has_na[group_id] = 1;
            } else {
                acc->has_na[group_id] = 0;
                if (acc->input_type == VEC_DOUBLE)
                    acc->first_dbl[group_id] = col->buf.dbl[row];
                else if (acc->input_type == VEC_INT64)
                    acc->first_i64[group_id] = agg_get_i64(col, row);
                else if (acc->input_type == VEC_BOOL)
                    acc->first_dbl[group_id] = (double)col->buf.bln[row];
                else if (acc->input_type == VEC_STRING) {
                    int64_t so = col->buf.str.offsets[row];
                    str_val_set(acc, group_id, col->buf.str.data + so,
                                col->buf.str.offsets[row + 1] - so);
                }
            }
        }
        break;
    case AGG_LAST:
        /* dplyr last(): the literal last element of the group. With the default
           na_rm = FALSE, overwrite on every row so the final row wins even when
           it is NA. With na_rm = TRUE, skip NA rows and keep the last non-NA
           element. has_na[group_id] marks the captured (last-seen) element as
           NA; a valid row resets it, so a trailing non-NA is not poisoned by an
           earlier NA. */
        if (acc->na_rm && !is_valid) break;
        acc->has_value[group_id] = 1;
        if (!is_valid) {
            acc->has_na[group_id] = 1;
        } else {
            acc->has_na[group_id] = 0;
            if (acc->input_type == VEC_DOUBLE)
                acc->last_dbl[group_id] = col->buf.dbl[row];
            else if (acc->input_type == VEC_INT64)
                acc->last_i64[group_id] = agg_get_i64(col, row);
            else if (acc->input_type == VEC_BOOL)
                acc->last_dbl[group_id] = (double)col->buf.bln[row];
            else if (acc->input_type == VEC_STRING) {
                int64_t so = col->buf.str.offsets[row];
                str_val_set(acc, group_id, col->buf.str.data + so,
                            col->buf.str.offsets[row + 1] - so);
            }
        }
        break;
    case AGG_ANY:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        if (acc->input_type == VEC_BOOL) {
            if (col->buf.bln[row]) acc->has_value[group_id] = 1;
        } else if (acc->input_type == VEC_DOUBLE) {
            double v = col->buf.dbl[row];
            /* NaN coerces to NA in a logical context (R): feed it as NA into the
               three-valued any/all rather than counting it as a definite TRUE. */
            if (isnan(v)) { if (!acc->na_rm) acc->has_na[group_id] = 1; }
            else if (v != 0.0) acc->has_value[group_id] = 1;
        } else if (acc->input_type == VEC_INT64) {
            if (agg_get_i64(col, row) != 0) acc->has_value[group_id] = 1;
        }
        break;
    case AGG_ALL:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        if (acc->input_type == VEC_BOOL) {
            if (!col->buf.bln[row]) acc->has_value[group_id] = 0;
        } else if (acc->input_type == VEC_DOUBLE) {
            double v = col->buf.dbl[row];
            if (isnan(v)) { if (!acc->na_rm) acc->has_na[group_id] = 1; }
            else if (v == 0.0) acc->has_value[group_id] = 0;
        } else if (acc->input_type == VEC_INT64) {
            if (agg_get_i64(col, row) == 0) acc->has_value[group_id] = 0;
        }
        break;
    case AGG_N_DISTINCT:
        if (!is_valid) {
            /* dplyr's default na.rm = FALSE counts NA as one distinct value */
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        {
            uint64_t h;
            if (acc->input_type == VEC_INT64)
                h = nd_hash_val_i64(agg_get_i64(col, row));
            else if (acc->input_type == VEC_DOUBLE) {
                double v = col->buf.dbl[row];
                if (v == 0.0) v = 0.0;         /* -0.0 and 0.0 are one value */
                else if (v != v) v = (double)NAN; /* all NaN are one value */
                h = nd_hash_val_dbl(v);
            }
            else if (acc->input_type == VEC_STRING) {
                int64_t so = col->buf.str.offsets[row];
                int64_t slen = col->buf.str.offsets[row+1] - so;
                h = nd_hash_val_str(col->buf.str.data + so, slen);
            } else if (acc->input_type == VEC_BOOL)
                h = nd_hash_val_i64((int64_t)col->buf.bln[row]);
            else break;
            agg_spill_push_u64(&acc->store[group_id], h);
        }
        break;
    case AGG_MEDIAN:
        if (!is_valid) {
            if (!acc->na_rm) acc->has_na[group_id] = 1;
            break;
        }
        {
            double val;
            if (acc->input_type == VEC_DOUBLE) val = col->buf.dbl[row];
            else if (acc->input_type == VEC_INT64) val = (double)agg_get_i64(col, row);
            else if (acc->input_type == VEC_BOOL) val = (double)col->buf.bln[row];
            else break;
            agg_spill_push_f64(&acc->store[group_id], val);
        }
        break;
    }
}

/* Build a VEC_STRING result for first()/last()/min()/max(). A group is NA when it
   captured an NA element (has_na) or nothing was captured (present[i] == 0);
   otherwise it emits the group's owned byte slot (possibly empty). */
static VecArray agg_finish_string(AggAccum *acc, const int *present) {
    int64_t n = acc->n_groups;
    int64_t total = 0;
    for (int64_t i = 0; i < n; i++) {
        int is_na = (acc->has_na && acc->has_na[i]) || !present[i];
        if (!is_na) total += acc->str_len[i];
    }
    VecArray arr = vec_array_alloc(VEC_STRING, n);
    free(arr.buf.str.data);
    arr.buf.str.data     = (char *)malloc((size_t)(total > 0 ? total : 1));
    if (!arr.buf.str.data) vectra_error("agg alloc failed");
    arr.buf.str.data_len = total;
    int64_t off = 0;
    for (int64_t i = 0; i < n; i++) {
        arr.buf.str.offsets[i] = off;
        int is_na = (acc->has_na && acc->has_na[i]) || !present[i];
        if (is_na) {
            vec_array_set_null(&arr, i);
        } else {
            vec_array_set_valid(&arr, i);
            int64_t slen = acc->str_len[i];
            if (slen > 0) memcpy(arr.buf.str.data + off, acc->str_val[i], (size_t)slen);
            off += slen;
        }
    }
    arr.buf.str.offsets[n] = off;
    return arr;
}

VecArray agg_accum_finish(AggAccum *acc) {
    int64_t n = acc->n_groups;

    if (acc->text_fed)
        vectra_error("summarise: %s() needs a numeric or logical column, not text",
                     agg_kind_name(acc->kind));
    if (acc->input_type == VEC_STRING && agg_is_extreme(acc->kind)) {
        for (int64_t i = 0; i < n; i++)
            if (!acc->has_na[i] && !acc->has_value[i])
                Rf_warning("no non-missing arguments to %s; returning NA",
                           agg_kind_name(acc->kind));
        return agg_finish_string(acc, acc->has_value);
    }

    switch (acc->kind) {
    case AGG_COUNT:
    case AGG_COUNT_STAR: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        vec_array_set_all_valid(&arr);
        for (int64_t i = 0; i < n; i++)
            arr.buf.dbl[i] = (double)acc->count[i];
        return arr;
    }
    case AGG_SUM: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                /* NA poisons the group */
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                /* na_rm=TRUE + all-NA -> count==0, sum==0 (R semantics) */
                if (acc->input_type == VEC_DOUBLE || acc->input_type == VEC_BOOL)
                    arr.buf.dbl[i] = acc->sum_dbl[i];
                else
                    arr.buf.dbl[i] = (double)acc->sum_i64[i];
            }
        }
        return arr;
    }
    case AGG_MEAN: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else if (acc->count[i] == 0) {
                /* na_rm=TRUE + all-NA -> NaN (R semantics: 0/0) */
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = R_NaN;
            } else {
                vec_array_set_valid(&arr, i);
                double sum;
                if (acc->input_type == VEC_INT64)
                    sum = (double)acc->sum_i64[i];
                else
                    sum = acc->sum_dbl[i];
                arr.buf.dbl[i] = sum / (double)acc->count[i];
            }
        }
        return arr;
    }
    case AGG_MIN: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else if (!acc->has_value[i]) {
                /* na_rm=TRUE + all-NA -> Inf (R semantics) */
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = R_PosInf;
                Rf_warning("no non-missing arguments to min; returning Inf");
            } else {
                vec_array_set_valid(&arr, i);
                if (acc->input_type == VEC_DOUBLE)
                    arr.buf.dbl[i] = acc->min_dbl[i];
                else
                    arr.buf.dbl[i] = (double)acc->min_i64[i];
            }
        }
        return arr;
    }
    case AGG_MAX: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else if (!acc->has_value[i]) {
                /* na_rm=TRUE + all-NA -> -Inf (R semantics) */
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = R_NegInf;
                Rf_warning("no non-missing arguments to max; returning -Inf");
            } else {
                vec_array_set_valid(&arr, i);
                if (acc->input_type == VEC_DOUBLE)
                    arr.buf.dbl[i] = acc->max_dbl[i];
                else
                    arr.buf.dbl[i] = (double)acc->max_i64[i];
            }
        }
        return arr;
    }
    case AGG_VAR: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else if (acc->count[i] < 2) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = acc->m2[i] / (double)(acc->count[i] - 1);
            }
        }
        return arr;
    }
    case AGG_SD: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else if (acc->count[i] < 2) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = sqrt(acc->m2[i] / (double)(acc->count[i] - 1));
            }
        }
        return arr;
    }
    case AGG_FIRST: {
        if (acc->input_type == VEC_STRING)
            return agg_finish_string(acc, acc->has_first);
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if ((acc->has_na && acc->has_na[i]) || !acc->has_first[i]) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                if (acc->input_type == VEC_INT64)
                    arr.buf.dbl[i] = (double)acc->first_i64[i];
                else
                    arr.buf.dbl[i] = acc->first_dbl[i];
            }
        }
        return arr;
    }
    case AGG_LAST: {
        if (acc->input_type == VEC_STRING)
            return agg_finish_string(acc, acc->has_value);
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if ((acc->has_na && acc->has_na[i]) || !acc->has_value[i]) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                if (acc->input_type == VEC_INT64)
                    arr.buf.dbl[i] = (double)acc->last_i64[i];
                else
                    arr.buf.dbl[i] = acc->last_dbl[i];
            }
        }
        return arr;
    }
    case AGG_ANY: {
        /* R: a TRUE determines the result even with NAs present; NA only when
           no TRUE was seen and an NA was. has_value == a TRUE was seen. */
        VecArray arr = vec_array_alloc(VEC_BOOL, n);
        for (int64_t i = 0; i < n; i++) {
            if (acc->has_value[i]) {
                vec_array_set_valid(&arr, i); arr.buf.bln[i] = 1;
            } else if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i); arr.buf.bln[i] = 0;
            }
        }
        return arr;
    }
    case AGG_ALL: {
        /* R: a FALSE determines the result even with NAs present; NA only when
           no FALSE was seen and an NA was. has_value == 0 means a FALSE seen. */
        VecArray arr = vec_array_alloc(VEC_BOOL, n);
        for (int64_t i = 0; i < n; i++) {
            if (!acc->has_value[i]) {
                vec_array_set_valid(&arr, i); arr.buf.bln[i] = 0;
            } else if (acc->has_na && acc->has_na[i]) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i); arr.buf.bln[i] = 1;
            }
        }
        return arr;
    }
    case AGG_N_DISTINCT: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        vec_array_set_all_valid(&arr);
        for (int64_t i = 0; i < n; i++) {
            double d = acc->store ? (double)agg_spill_n_distinct(&acc->store[i]) : 0.0;
            if (acc->has_na && acc->has_na[i]) d += 1.0; /* NA counts once */
            arr.buf.dbl[i] = d;
        }
        return arr;
    }
    case AGG_MEDIAN: {
        VecArray arr = vec_array_alloc(VEC_DOUBLE, n);
        for (int64_t i = 0; i < n; i++) {
            if ((acc->has_na && acc->has_na[i]) ||
                !acc->store || agg_spill_total(&acc->store[i]) == 0) {
                vec_array_set_null(&arr, i);
            } else {
                vec_array_set_valid(&arr, i);
                arr.buf.dbl[i] = agg_spill_median(&acc->store[i]);
            }
        }
        return arr;
    }
    }

    VecArray empty;
    memset(&empty, 0, sizeof(empty));
    return empty;
}

int agg_accum_feed_allocates(AggKind kind, VecType input_type) {
    if (kind == AGG_MEDIAN || kind == AGG_N_DISTINCT) return 1;
    return input_type == VEC_STRING &&
           (kind == AGG_FIRST || kind == AGG_LAST || agg_is_extreme(kind));
}

/* Grow capacity to at least cap groups without changing n_groups, so later
   agg_accum_ensure calls up to cap never allocate. */
void agg_accum_reserve(AggAccum *acc, int64_t cap) {
    int64_t n = acc->n_groups;
    agg_accum_ensure(acc, cap);
    acc->n_groups = n;
}

int64_t agg_accum_bytes(const AggAccum *acc) {
    int64_t per = 0;
    if (acc->count)     per += sizeof(int64_t);
    if (acc->count_all) per += sizeof(int64_t);
    if (acc->sum_dbl)   per += sizeof(double);
    if (acc->sum_i64)   per += sizeof(int64_t);
    if (acc->min_dbl)   per += sizeof(double);
    if (acc->max_dbl)   per += sizeof(double);
    if (acc->min_i64)   per += sizeof(int64_t);
    if (acc->max_i64)   per += sizeof(int64_t);
    if (acc->has_value) per += sizeof(int);
    if (acc->has_na)    per += sizeof(int);
    if (acc->m2)        per += sizeof(double);
    if (acc->first_dbl) per += sizeof(double);
    if (acc->first_i64) per += sizeof(int64_t);
    if (acc->last_dbl)  per += sizeof(double);
    if (acc->last_i64)  per += sizeof(int64_t);
    if (acc->has_first) per += sizeof(int);
    if (acc->str_val)   per += sizeof(char *) + sizeof(int64_t);
    if (acc->store)     per += sizeof(AggSpill);
    return per * acc->capacity + acc->str_bytes;
}

void agg_accum_free(AggAccum *acc) {
    free(acc->count);
    free(acc->count_all);
    free(acc->sum_dbl);
    free(acc->sum_i64);
    free(acc->min_dbl);
    free(acc->max_dbl);
    free(acc->min_i64);
    free(acc->max_i64);
    free(acc->has_value);
    free(acc->has_na);
    free(acc->m2);
    free(acc->first_dbl);
    free(acc->first_i64);
    free(acc->last_dbl);
    free(acc->last_i64);
    free(acc->has_first);
    if (acc->str_val) {
        for (int64_t i = 0; i < acc->capacity; i++) free(acc->str_val[i]);
        free(acc->str_val);
    }
    free(acc->str_len);
    /* median / n_distinct spill stores (frees buffers and unlinks run files) */
    if (acc->store) {
        for (int64_t i = 0; i < acc->capacity; i++) agg_spill_free(&acc->store[i]);
        free(acc->store);
    }
    memset(acc, 0, sizeof(*acc));
}
