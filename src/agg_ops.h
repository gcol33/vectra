#ifndef VECTRA_AGG_OPS_H
#define VECTRA_AGG_OPS_H

#include "types.h"
#include "agg_spill.h"
#include "schema.h"
#include <stdint.h>

typedef enum {
    AGG_COUNT,       /* count non-NA */
    AGG_COUNT_STAR,  /* count all rows */
    AGG_SUM,
    AGG_MEAN,
    AGG_MIN,
    AGG_MAX,
    AGG_VAR,
    AGG_SD,
    AGG_FIRST,
    AGG_LAST,
    AGG_ANY,
    AGG_ALL,
    AGG_N_DISTINCT,
    AGG_MEDIAN
} AggKind;

/* Accumulator for one aggregation per group */
typedef struct {
    AggKind   kind;
    VecType   input_type;
    int       na_rm;       /* 1 = skip NAs */
    int64_t   mem_budget;  /* per-group spill threshold for holistic aggs */
    const char *temp_dir;  /* run-file dir for holistic spill; NULL = in-RAM */
    const VecLevelTable *levels;  /* min/max of a factor: its level order,
                                     owned by the caller; NULL or empty for a
                                     character column */
    int       text_fed;    /* a string reached an aggregate that has no value
                              for one; raised by agg_accum_finish() */
    /* Per-group accumulators (length = n_groups, grown dynamically) */
    int64_t   n_groups;
    int64_t   capacity;
    int64_t  *count;       /* count of non-NA values seen */
    int64_t  *count_all;   /* count of all values (for count_star) */
    double   *sum_dbl;     /* double accumulator for sum/mean */
    int64_t  *sum_i64;     /* int64 accumulator for sum */
    double   *min_dbl;
    double   *max_dbl;
    int64_t  *min_i64;     /* min/max of a factor: level of the extreme so far */
    int64_t  *max_i64;
    int      *has_value;   /* 1 if any non-NA value seen (min/max); 1 if any
                              row seen at all (last, at na_rm=FALSE) */
    int      *has_na;      /* 1 if any NA seen in group (for na poisoning); for
                              first/last, 1 if the captured element is itself NA */
    double   *m2;          /* Welford's M2 for var/sd */
    double   *first_dbl;   /* captured first element for first() */
    int64_t  *first_i64;
    double   *last_dbl;    /* captured last element for last() */
    int64_t  *last_i64;
    int      *has_first;   /* 1 if the first element has been captured */
    /* first()/last()/min()/max() on a VEC_STRING column: one owned byte slot per
       group, holding the value captured so far. NULL slot = nothing captured. */
    char    **str_val;
    int64_t  *str_len;
    int64_t   str_bytes;   /* sum of str_len, for agg_accum_bytes */
    /* median / n_distinct: one spill-safe scalar store per group. median feeds
       bit-cast doubles and selects the middle; n_distinct feeds 64-bit value
       hashes and counts distinct hashes. Both spill to run files past
       mem_budget, so a single large group is bounded (see agg_spill.h). */
    AggSpill *store;       /* store[g], one per group (set up in _ensure) */
} AggAccum;

/* Initialize accumulator. mem_budget + temp_dir configure the spill-safe store
   used by holistic aggregates (median, n_distinct); temp_dir NULL keeps them
   in RAM. Both are ignored by the scalar aggregates. levels orders min()/max()
   of a factor; other aggregates ignore it. */
AggAccum agg_accum_init(AggKind kind, VecType input_type, int na_rm,
                        int64_t mem_budget, const char *temp_dir,
                        const VecLevelTable *levels);

/* Type of the column agg_accum_finish() returns. */
VecType agg_output_type(AggKind kind, VecType input_type);

/* Ensure capacity for n_groups */
void agg_accum_ensure(AggAccum *acc, int64_t n_groups);

/* Grow capacity to at least cap groups without changing n_groups. */
void agg_accum_reserve(AggAccum *acc, int64_t cap);

/* 1 when feeding allocates per row (string first()/last()/min()/max(), and the
   median / n_distinct stores), so feeds must not run inside an OpenMP region. */
int agg_accum_feed_allocates(AggKind kind, VecType input_type);

/* Resident bytes of the accumulator's per-group state (arrays at capacity plus
   owned string bytes), for charging against a memory budget. */
int64_t agg_accum_bytes(const AggAccum *acc);

/* Feed a value to group_id */
void agg_accum_feed(AggAccum *acc, int64_t group_id,
                    const VecArray *col, int64_t row);

/* Finish: produce result array of length n_groups. Raises an error when text was
   fed to an aggregate of numbers. */
VecArray agg_accum_finish(AggAccum *acc);

/* Free accumulator */
void agg_accum_free(AggAccum *acc);

#endif /* VECTRA_AGG_OPS_H */
