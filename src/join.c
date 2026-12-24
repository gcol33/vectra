#include "join.h"
#include "plan_budget.h"
#include "vec_omp.h"
#include "hash.h"
#include "array.h"
#include "batch.h"
#include "schema.h"
#include "builder.h"
#include "coerce.h"
#include "project.h"
#include "expr.h"
#include "sort.h"
#include "scan.h"
#include "vtr1_tdc.h"
#include "vtr_codec.h"
#include "error.h"
#include "part_spill.h"
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>

/* Forward declarations */
static int child_sorted_on_keys(VecNode *child, const int *key_idx, int n_keys);
static void join_probe_begin(JoinNode *jn, VecBatch *pbatch);
static VecBatch *join_probe_emit(JoinNode *jn);

/* FNV-1a constants (must match hash.c) */
#define FNV_OFFSET 14695981039346656037ULL
#define FNV_PRIME  1099511628211ULL

/* Cap on rows emitted per next_batch call. Bounds the many-to-many output so a
   hot key cannot materialize batch_size * chain_len rows in one resident batch;
   the probe resumes mid-chain across calls (mirrors the merge-join path). */
#define JOIN_PROBE_EMIT_MAX 65536

/* ------------------------------------------------------------------ */
/*  JoinHT: hash table for build side                                  */
/* ------------------------------------------------------------------ */

/* Slot count for n build rows: a power of two at <= 50% load. */
static int64_t jht_slots(int64_t n_build_rows) {
    int64_t n_slots = 64;
    while (n_slots < n_build_rows * 2) n_slots *= 2;
    return n_slots;
}

static JoinHT jht_create(int64_t n_build_rows) {
    JoinHT jht;
    int64_t n_slots = jht_slots(n_build_rows);
    /* n_build must be the true build-row count (0 for an empty build side, e.g.
       a full-join partition whose keys appear only on the probe side). The chain
       array needs at least one slot to avoid malloc(0); n_build stays accurate
       so join_finalize/merge_join do not walk a phantom row into an empty
       column. */
    int64_t next_len = n_build_rows > 0 ? n_build_rows : 1;
    jht.n_slots = n_slots;
    jht.slots = (JoinSlot *)malloc((size_t)n_slots * sizeof(JoinSlot));
    jht.build_next = (int64_t *)malloc((size_t)next_len * sizeof(int64_t));
    jht.n_build = n_build_rows;
    if (!jht.slots || !jht.build_next)
        vectra_error("alloc failed for join hash table");
    memset(jht.slots, 0xFF, (size_t)n_slots * sizeof(JoinSlot));
    memset(jht.build_next, -1, (size_t)next_len * sizeof(int64_t));
    return jht;
}

static void jht_free(JoinHT *jht) {
    free(jht->slots);      jht->slots = NULL;
    free(jht->build_next); jht->build_next = NULL;
}

static void jht_insert(JoinHT *jht, uint64_t hash, int64_t build_row) {
    uint64_t mask = (uint64_t)jht->n_slots - 1;
    uint64_t s = hash & mask;
    for (;;) {
        JoinSlot *slot = &jht->slots[s];
        if (slot->head < 0) {
            slot->hash = hash;
            slot->head = build_row;
            return;
        }
        if (slot->hash == hash) {
            jht->build_next[build_row] = slot->head;
            slot->head = build_row;
            return;
        }
        s = (s + 1) & mask;
    }
}

/* ------------------------------------------------------------------ */
/*  Key hashing and comparison                                         */
/* ------------------------------------------------------------------ */

static uint64_t hash_join_key(const VecArray *cols, const int *key_indices,
                              int n_keys, int64_t row) {
    uint64_t h = 0;
    for (int k = 0; k < n_keys; k++) {
        uint64_t kh = vec_hash_value(&cols[key_indices[k]], row);
        h = (k == 0) ? kh : vec_hash_combine(h, kh);
    }
    return h;
}

static int join_keys_equal(const VecArray *probe_cols, const int *probe_key_idx,
                           const VecArray *build_cols, const int *build_key_idx,
                           int n_keys, int64_t probe_row, int64_t build_row,
                           int na_matches) {
    for (int k = 0; k < n_keys; k++) {
        const VecArray *pa = &probe_cols[probe_key_idx[k]];
        const VecArray *ba = &build_cols[build_key_idx[k]];
        int pv = vec_array_is_valid(pa, probe_row);
        int bv = vec_array_is_valid(ba, build_row);
        if (!pv || !bv) {
            /* na_matches: NA matches NA (dplyr default); otherwise NA never
               matches (SQL). One side NA and the other not is never a match. */
            if (na_matches && !pv && !bv) continue;
            return 0;
        }
        switch (pa->type) {
        case VEC_INT64:
            if (pa->buf.i64[probe_row] != ba->buf.i64[build_row]) return 0;
            break;
        case VEC_INT32:
            if (pa->buf.i32[probe_row] != ba->buf.i32[build_row]) return 0;
            break;
        case VEC_INT16:
            if (pa->buf.i16[probe_row] != ba->buf.i16[build_row]) return 0;
            break;
        case VEC_INT8:
            if (pa->buf.i8[probe_row] != ba->buf.i8[build_row]) return 0;
            break;
        case VEC_DOUBLE: {
            double pd = pa->buf.dbl[probe_row], bd = ba->buf.dbl[build_row];
            /* NaN keys match each other (as in group_by/distinct and the merge
               path); plain != would reject NaN==NaN and miss the join. */
            if (pd != bd && !(pd != pd && bd != bd)) return 0;
            break;
        }
        case VEC_BOOL:
            if (pa->buf.bln[probe_row] != ba->buf.bln[build_row]) return 0;
            break;
        case VEC_STRING: {
            int64_t ps = pa->buf.str.offsets[probe_row];
            int64_t pe = pa->buf.str.offsets[probe_row + 1];
            int64_t bs = ba->buf.str.offsets[build_row];
            int64_t be = ba->buf.str.offsets[build_row + 1];
            int64_t plen = pe - ps, blen = be - bs;
            if (plen != blen) return 0;
            if (plen > 0 && memcmp(pa->buf.str.data + ps, ba->buf.str.data + bs,
                       (size_t)plen) != 0)
                return 0;
            break;
        }
        }
    }
    return 1;
}

static int64_t jht_chain_next(const JoinHT *jht, int64_t build_row,
                               const VecArray *probe_cols, const int *probe_key_idx,
                               const VecArray *build_cols, const int *build_key_idx,
                               int n_keys, int64_t probe_row, int na_matches) {
    int64_t br = jht->build_next[build_row];
    while (br >= 0) {
        if (join_keys_equal(probe_cols, probe_key_idx,
                            build_cols, build_key_idx,
                            n_keys, probe_row, br, na_matches))
            return br;
        br = jht->build_next[br];
    }
    return -1;
}

/* Probe rows matched per prefetch group. The slots of a whole group are
   requested before any is read, then the build keys and chain links of their
   chain heads, so the cache misses of a group overlap rather than follow one
   another (group prefetching). */
#define JOIN_PROBE_GROUP 32

/* Probe rows per parallel matching task. */
#define JOIN_MATCH_BLOCK 4096

static inline void join_prefetch_row(const VecArray *a, int64_t row) {
    if (a->type == VEC_STRING)
        VEC_PREFETCH_READ(&a->buf.str.offsets[row]);
    else
        VEC_PREFETCH_READ((const char *)a->buf.i8 +
                          row * (int64_t)vec_type_elem_size(a->type));
}

/* For each logical probe row in [lo, hi): the first build row with equal keys
   into first[] (-1 when there is none) and, when `next` is given, the build
   row that follows it in the chain with equal keys into next[]. Reads the
   table and the columns of both sides without writing to them, so disjoint
   ranges run concurrently. */
static void jht_match_range(const JoinNode *jn, const VecBatch *pbatch,
                            const VecArray *probe_cols, const uint64_t *phash,
                            int64_t lo, int64_t hi,
                            int64_t *first, int64_t *next) {
    const JoinHT *jht = &jn->jht;
    const JoinSlot *slots = jht->slots;
    uint64_t mask = (uint64_t)jht->n_slots - 1;
    int64_t cand[JOIN_PROBE_GROUP];

    for (int64_t g = lo; g < hi; g += JOIN_PROBE_GROUP) {
        int64_t ge = g + JOIN_PROBE_GROUP < hi ? g + JOIN_PROBE_GROUP : hi;
        for (int64_t li = g; li < ge; li++)
            VEC_PREFETCH_READ(&slots[phash[li] & mask]);
        for (int64_t li = g; li < ge; li++) {
            uint64_t h = phash[li];
            uint64_t s = h & mask;
            while (slots[s].head >= 0 && slots[s].hash != h) s = (s + 1) & mask;
            int64_t br = slots[s].head;
            cand[li - g] = br;
            if (br < 0) continue;
            for (int k = 0; k < jn->n_keys; k++)
                join_prefetch_row(&jn->r_cols[jn->rkey_idx[k]], br);
            if (next) VEC_PREFETCH_READ(&jht->build_next[br]);
        }
        for (int64_t li = g; li < ge; li++) {
            int64_t pr = vec_batch_physical_row(pbatch, li);
            int64_t br = cand[li - g];
            while (br >= 0 &&
                   !join_keys_equal(probe_cols, jn->lkey_idx,
                                    jn->r_cols, jn->rkey_idx,
                                    jn->n_keys, pr, br, jn->na_matches))
                br = jht->build_next[br];
            first[li] = br;
            if (next)
                next[li] = br < 0 ? -1
                    : jht_chain_next(jht, br, probe_cols, jn->lkey_idx,
                                     jn->r_cols, jn->rkey_idx, jn->n_keys, pr,
                                     jn->na_matches);
        }
    }
}

/* ------------------------------------------------------------------ */
/*  Shared row emitters                                                */
/* ------------------------------------------------------------------ */

/* Emit left row `lr` with NA in every right non-key column (unmatched left). */
static inline void join_emit_left_only(JoinNode *jn, VecArrayBuilder *out,
                                       const VecArray *lcols, int l_ncols,
                                       int64_t lr) {
    for (int c = 0; c < l_ncols; c++)
        vec_builder_append_one(&out[c], &lcols[c], lr);
    for (int j = 0; j < jn->r_non_key_count; j++)
        vec_builder_append_na(&out[l_ncols + j]);
}

/* Emit unmatched build row `br` (full join): key columns come from the build
   side where a left column is a join key, NA elsewhere; right non-key columns
   from the build side. `l_col_rkey` maps each left column to its build-key
   column index, or -1. `rcols` is the build-column array to read from. */
static inline void join_emit_right_only(JoinNode *jn, VecArrayBuilder *out,
                                        const VecArray *rcols, int l_ncols,
                                        const int *l_col_rkey, int64_t br) {
    for (int c = 0; c < l_ncols; c++) {
        if (l_col_rkey[c] >= 0)
            vec_builder_append_one(&out[c], &rcols[l_col_rkey[c]], br);
        else
            vec_builder_append_na(&out[c]);
    }
    for (int j = 0; j < jn->r_non_key_count; j++)
        vec_builder_append_one(&out[l_ncols + j],
            &rcols[jn->r_non_key_idx[j]], br);
}

/* Map each left output column to the build-key column supplying its value in a
   full-join unmatched-build row (-1 = fill NA). Caller frees. */
static int *join_build_l_col_rkey(JoinNode *jn, int l_ncols) {
    int *m = (int *)malloc((size_t)l_ncols * sizeof(int));
    for (int c = 0; c < l_ncols; c++) {
        m[c] = -1;
        for (int k = 0; k < jn->n_keys; k++)
            if (jn->lkey_idx[k] == c) { m[c] = jn->rkey_idx[k]; break; }
    }
    return m;
}

/* Coerce probe key columns to the build key types (keys are compared at one
   type). Fills coerced[k] (owned, NULL when no coercion) and returns the column
   array to hash/compare against: pbatch->columns when nothing needed coercion,
   else a fresh hash_cols (returned via *hash_cols_out) that the caller frees
   with join_free_probe_keys. Shared by the resident probe and the BNL probe. */
static VecArray *join_coerce_probe_keys(JoinNode *jn, VecBatch *pbatch,
                                        VecArray **coerced,
                                        VecArray **hash_cols_out) {
    int l_ncols = jn->left->output_schema.n_cols;
    int need = 0;
    for (int k = 0; k < jn->n_keys && k < 16; k++) {
        VecType pt = pbatch->columns[jn->lkey_idx[k]].type;
        VecType bt = jn->r_cols[jn->rkey_idx[k]].type;
        if (pt != bt) {
            coerced[k] = vec_coerce(&pbatch->columns[jn->lkey_idx[k]], bt);
            need = 1;
        } else {
            coerced[k] = NULL;
        }
    }
    VecArray *hash_cols = NULL;
    if (need) {
        hash_cols = (VecArray *)malloc((size_t)l_ncols * sizeof(VecArray));
        memcpy(hash_cols, pbatch->columns, (size_t)l_ncols * sizeof(VecArray));
        for (int k = 0; k < jn->n_keys && k < 16; k++)
            if (coerced[k]) hash_cols[jn->lkey_idx[k]] = *coerced[k];
    }
    *hash_cols_out = hash_cols;
    return need ? hash_cols : pbatch->columns;
}

static void join_free_probe_keys(JoinNode *jn, VecArray **coerced,
                                  VecArray *hash_cols) {
    for (int k = 0; k < jn->n_keys && k < 16; k++)
        if (coerced[k]) { vec_array_free(coerced[k]); free(coerced[k]); }
    free(hash_cols); /* NULL-safe */
}

/* Finish output builders into a VecBatch (NULL when empty), naming columns from
   the join's output schema. Shared by the merge, finalize and BNL finalize
   paths. */
static VecBatch *join_finish_out(JoinNode *jn, VecArrayBuilder *out,
                                 int out_ncols) {
    int64_t n = out[0].length;
    if (n == 0) {
        for (int c = 0; c < out_ncols; c++) vec_builder_free(&out[c]);
        free(out);
        return NULL;
    }
    VecBatch *result = vec_batch_alloc(out_ncols, n);
    for (int c = 0; c < out_ncols; c++) {
        result->columns[c] = vec_builder_finish(&out[c]);
        const char *nm = jn->base.output_schema.col_names[c];
        size_t nm_len = strlen(nm);
        result->col_names[c] = (char *)malloc(nm_len + 1);
        memcpy(result->col_names[c], nm, nm_len + 1);
    }
    free(out);
    return result;
}

/* Allocate out_ncols output builders, each reserved for `reserve` rows. */
static VecArrayBuilder *join_alloc_out(JoinNode *jn, int out_ncols,
                                       int64_t reserve) {
    VecArrayBuilder *out = (VecArrayBuilder *)calloc(
        (size_t)out_ncols, sizeof(VecArrayBuilder));
    for (int c = 0; c < out_ncols; c++) {
        out[c] = vec_builder_init(jn->base.output_schema.col_types[c]);
        if (reserve > 0) vec_builder_reserve(&out[c], reserve);
    }
    return out;
}

/* Coerce build-side key columns in jn->r_cols to the common (probe) key type,
   so probe and build compare at the same type. join_coerce_probe_keys then
   coerces the probe keys to the same type. Shared by the resident build and the
   per-block BNL build; keeping them identical avoids a type-mismatch where one
   path narrows the probe value and the other narrows the build value. */
static void join_coerce_build_keys(JoinNode *jn) {
    const VecSchema *lschema = &jn->left->output_schema;
    for (int k = 0; k < jn->n_keys; k++) {
        VecType lt = lschema->col_types[jn->lkey_idx[k]];
        VecType rt = jn->r_cols[jn->rkey_idx[k]].type;
        if (lt == rt) continue;
        VecType common = vec_common_type(lt, rt);
        if (jn->r_cols[jn->rkey_idx[k]].type != common) {
            VecArray *coerced = vec_coerce(&jn->r_cols[jn->rkey_idx[k]], common);
            vec_array_free(&jn->r_cols[jn->rkey_idx[k]]);
            jn->r_cols[jn->rkey_idx[k]] = *coerced;
            free(coerced);
        }
    }
}

/* Build jn->jht over the current jn->r_cols (r_nrows rows). Parallel hashing,
   serial insert with the slot of a later row requested ahead of its turn.
   Shared by the resident build and the per-block BNL build. */
static void jht_build_from_rcols(JoinNode *jn, int64_t r_nrows) {
    jn->jht = jht_create(r_nrows);   /* n_build == r_nrows, 0 for an empty build */
    uint64_t *build_hashes = (uint64_t *)malloc(
        (size_t)(r_nrows > 0 ? r_nrows : 1) * sizeof(uint64_t));
    if (!build_hashes) vectra_error("alloc failed for build hash array");
    #ifdef _OPENMP
    #pragma omp parallel for if(r_nrows > VEC_OMP_THRESHOLD) schedule(static)
    #endif
    for (int64_t r = 0; r < r_nrows; r++)
        build_hashes[r] = hash_join_key(jn->r_cols, jn->rkey_idx,
                                         jn->n_keys, r);
    uint64_t mask = (uint64_t)jn->jht.n_slots - 1;
    for (int64_t r = 0; r < r_nrows; r++) {
        if (r + JOIN_PROBE_GROUP < r_nrows)
            VEC_PREFETCH_READ(
                &jn->jht.slots[build_hashes[r + JOIN_PROBE_GROUP] & mask]);
        jht_insert(&jn->jht, build_hashes[r], r);
    }
    free(build_hashes);
}

/* ------------------------------------------------------------------ */
/*  Build phase: materialize right side into hash table                */
/* ------------------------------------------------------------------ */

/* ------------------------------------------------------------------ */
/*  Grace-hash spill: partition both sides, join one partition at a time */
/* ------------------------------------------------------------------ */

#define JOIN_SPILL_PARTS 64

/* Deepest re-partitioning level before a still-oversized partition (a single
   hot key) drops to the block-nested-loop fallback. 64^3 effective ways is far
   more than any multi-key skew needs, so BNL fires only for a true hot key. */
#define JOIN_MAX_SPILL_DEPTH 3

/* Bytes a resident build of n rows allocates beyond its columns: for a hash
   join the slot array, the chain array and the transient
   per-row hash array jht_build_from_rcols fills before inserting (a merge
   join builds none of them); full_join's matched bitset either way. */
static int64_t jht_resident_bytes(const JoinNode *jn, int64_t n) {
    int64_t bytes = jn->kind == JOIN_FULL ? (n + 7) / 8 : 0;
    if (!jn->use_merge)
        bytes += jht_slots(n) * (int64_t)sizeof(JoinSlot)
               + (n > 0 ? n : 1) * (int64_t)sizeof(int64_t)
               + n * (int64_t)sizeof(uint64_t);
    return bytes;
}

/* Bytes the build side will have allocated once `batch` is appended to the
   builders and a hash table is built over the result: builder capacity after
   growth plus jht_resident_bytes. The one figure the resident build, the
   grace-hash partitions (sub-joins) and the BNL blocks all spill on. */
static int64_t join_build_bytes_after(const JoinNode *jn,
                                      const VecArrayBuilder *builders,
                                      int n_cols, const VecBatch *batch) {
    int64_t n = builders[0].length + vec_batch_logical_rows(batch);
    return vec_builders_bytes_after_batch(builders, n_cols, batch)
         + jht_resident_bytes(jn, n);
}

/* Append every logical row of batch to the builders. */
static void join_append_batch(VecArrayBuilder *builders, int n_cols,
                              const VecBatch *batch) {
    if (!batch->sel) {
        for (int c = 0; c < n_cols; c++)
            vec_builder_append_array(&builders[c], &batch->columns[c]);
        return;
    }
    int64_t nl = vec_batch_logical_rows(batch);
    for (int c = 0; c < n_cols; c++) vec_builder_reserve(&builders[c], nl);
    for (int64_t li = 0; li < nl; li++) {
        int64_t pi = vec_batch_physical_row(batch, li);
        for (int c = 0; c < n_cols; c++)
            vec_builder_append_one(&builders[c], &batch->columns[c], pi);
    }
}

static char *make_spill_path(const char *temp_dir, char side, int p) {
    static int join_counter = 0;
    int id = join_counter++;
    int len = snprintf(NULL, 0, "%s/vectra_join_%d_%c%d.vtr",
                       temp_dir, id, side, p);
    char *path = (char *)malloc((size_t)(len + 1));
    snprintf(path, (size_t)(len + 1), "%s/vectra_join_%d_%c%d.vtr",
             temp_dir, id, side, p);
    return path;
}

/* Reserve the per-partition buffers while a side is partitioned: nothing else
   of the join is resident then, so a quarter of what the pool would give it.
   Returns the buffer budget. */
static int64_t join_spill_buf_reserve(JoinNode *jn) {
    vec_mem_set(&jn->mem, 0);
    int64_t allow = vec_mem_allowance(&jn->mem);
    int64_t buf = allow == INT64_MAX ? ((int64_t)64 << 20) : allow / 4;
    vec_mem_set(&jn->mem, buf);
    return buf;
}

/* 1 when the build side may grow to `bytes`: reserves them on the pool. A join
   with no temp directory cannot spill, so it takes them regardless. */
static int join_reserve_build(JoinNode *jn, int64_t bytes) {
    if (vec_mem_try(&jn->mem, bytes)) return 1;
    if (!jn->temp_dir) { vec_mem_set(&jn->mem, bytes); return 1; }
    return 0;
}

/* Route every logical row of batch into ps by the hash of its key columns
   coerced to `common` types, so equal keys on both sides land in the same
   partition (the sub-join re-coerces from the original stored rows). */
static void join_route(PartSpill *ps, const VecBatch *batch, int K,
                       const int *key_col, const VecType *common, int n_keys,
                       uint64_t salt) {
    int64_t n = vec_batch_logical_rows(batch);
    if (n == 0) return;
    if (K == 1) { part_spill_route(ps, batch, NULL); return; }

    VecArray ckeys[16];
    int       need_free[16];
    int       key_id[16];
    for (int k = 0; k < n_keys; k++) {
        key_id[k] = k;
        const VecArray *src = &batch->columns[key_col[k]];
        if (src->type != common[k]) {
            VecArray *co = vec_coerce(src, common[k]);
            ckeys[k] = *co; free(co); need_free[k] = 1;
        } else { ckeys[k] = *src; need_free[k] = 0; }
    }
    int *pid = (int *)malloc((size_t)n * sizeof(int));
    if (!pid) vectra_error("alloc failed for partition ids");
    for (int64_t li = 0; li < n; li++) {
        int64_t pr = vec_batch_physical_row(batch, li);
        uint64_t h = part_spill_salt(hash_join_key(ckeys, key_id, n_keys, pr),
                                     salt);
        pid[li] = (int)(h % (uint64_t)K);
    }
    for (int k = 0; k < n_keys; k++)
        if (need_free[k]) vec_array_free(&ckeys[k]);
    part_spill_route(ps, batch, pid);
    free(pid);
}

/* Switch to spill mode: partition the already-materialized build rows, the
   build batch that would have crossed the budget (`pending`, consumed), the
   rest of the build stream, and the whole probe stream, into K run-files per
   side. Consumes r_builders (finishes them). */
static void join_spill(JoinNode *jn, VecArrayBuilder *r_builders,
                       VecBatch *pending) {
    int K = JOIN_SPILL_PARTS;
    /* Reshuffle the partition assignment per recursion level so a partition a
       sub-join re-spills does not route every key back to one child. */
    uint64_t salt = (uint64_t)jn->spill_depth;
    const VecSchema *rs = &jn->right->output_schema;
    const VecSchema *ls = &jn->left->output_schema;
    int r_ncols = rs->n_cols;

    VecType common[16];
    int rkey[16], lkey[16];
    for (int k = 0; k < jn->n_keys; k++) {
        VecType lt = ls->col_types[jn->keys[k].left_col];
        VecType rt = rs->col_types[jn->keys[k].right_col];
        common[k] = (lt == rt) ? lt : vec_common_type(lt, rt);
        rkey[k] = jn->keys[k].right_col;
        lkey[k] = jn->keys[k].left_col;
    }

    jn->n_parts = K;
    jn->right_parts = (char **)calloc((size_t)K, sizeof(char *));
    jn->left_parts  = (char **)calloc((size_t)K, sizeof(char *));
    for (int p = 0; p < K; p++) {
        jn->right_parts[p] = make_spill_path(jn->temp_dir, 'r', p);
        jn->left_parts[p]  = make_spill_path(jn->temp_dir, 'l', p);
    }
    int64_t buf = join_spill_buf_reserve(jn);
    PartSpill *rps = part_spill_create(rs, NULL, K, jn->right_parts, buf);

    /* Route the already-materialized build partial. */
    int64_t nrp = r_builders[0].length;
    if (nrp > 0) {
        VecBatch *pb = vec_batch_alloc(r_ncols, nrp);
        for (int c = 0; c < r_ncols; c++) {
            pb->columns[c] = vec_builder_finish(&r_builders[c]);
            pb->col_names[c] = (char *)malloc(strlen(rs->col_names[c]) + 1);
            strcpy(pb->col_names[c], rs->col_names[c]);
        }
        join_route(rps, pb, K, rkey, common, jn->n_keys, salt);
        vec_batch_free(pb);
    } else {
        for (int c = 0; c < r_ncols; c++) {
            VecArray a = vec_builder_finish(&r_builders[c]);
            vec_array_free(&a);
        }
    }

    if (pending) {
        join_route(rps, pending, K, rkey, common, jn->n_keys, salt);
        vec_batch_free(pending);
    }

    /* Route the rest of the build stream, then the whole probe stream (one
       side's buffers at a time). */
    VecBatch *b;
    while ((b = jn->right->next_batch(jn->right)) != NULL) {
        join_route(rps, b, K, rkey, common, jn->n_keys, salt);
        vec_batch_free(b);
    }
    PartSpill *lps = part_spill_create(ls, NULL, K, jn->left_parts, buf);
    while ((b = jn->left->next_batch(jn->left)) != NULL) {
        join_route(lps, b, K, lkey, common, jn->n_keys, salt);
        vec_batch_free(b);
    }

    /* A partition empty on BOTH sides is dropped (no files created); one empty
       on a single side still needs a valid empty run-file so the sub-join's
       scan can open it (unmatched rows there still matter for
       left/right/full). */
    uint8_t *keep = (uint8_t *)calloc((size_t)K, 1);
    if (!keep) vectra_error("alloc failed for partition flags");
    for (int p = 0; p < K; p++) {
        keep[p] = part_spill_used(rps, p) || part_spill_used(lps, p);
        if (!keep[p]) continue;
        part_spill_touch(rps, p);
        part_spill_touch(lps, p);
    }
    part_spill_close(rps);
    part_spill_close(lps);
    for (int p = 0; p < K; p++) {
        if (keep[p]) continue;
        free(jn->right_parts[p]); jn->right_parts[p] = NULL;
        free(jn->left_parts[p]);  jn->left_parts[p]  = NULL;
    }
    free(keep);
    vec_mem_set(&jn->mem, 0);

    jn->spill = 1;
    jn->cur_part = 0;
    jn->sub_join = NULL;
}

/* Sub-join over one partition's spilled left/right files. It carries the same
   memory budget and a deeper spill level, so a partition still over budget
   re-partitions itself (salted by depth) or, at JOIN_MAX_SPILL_DEPTH, drops to
   the block-nested-loop fallback -- keeping every partition bounded. */
static VecNode *make_partition_join(JoinNode *jn, int p) {
    ScanNode *lsc = scan_node_create(jn->left_parts[p], NULL, 0);
    ScanNode *rsc = scan_node_create(jn->right_parts[p], NULL, 0);
    JoinKey *keys = (JoinKey *)malloc((size_t)jn->n_keys * sizeof(JoinKey));
    memcpy(keys, jn->keys, (size_t)jn->n_keys * sizeof(JoinKey));
    JoinNode *sj = join_node_create((VecNode *)lsc, (VecNode *)rsc, jn->kind,
                                    jn->n_keys, keys, jn->suffix_x, jn->suffix_y,
                                    jn->mem_budget, jn->temp_dir);
    sj->na_matches = jn->na_matches;   /* inherit NA-matching in re-partition */
    vec_node_clear_budgeted(&sj->base);
    vec_mem_acct_rebind(&sj->mem, jn->mem.grant);
    sj->spill_depth = jn->spill_depth + 1;
    /* The partition files hold the children's columns in order, so the sub-join
       emits this join's layout; it carries this join's column names as well. */
    for (int c = 0; c < sj->base.output_schema.n_cols; c++) {
        free(sj->base.output_schema.col_names[c]);
        sj->base.output_schema.col_names[c] =
            vec_strdup(jn->base.output_schema.col_names[c]);
    }
    return (VecNode *)sj;
}

/* ------------------------------------------------------------------ */
/*  Block-nested-loop terminal fallback (single hot key)               */
/* ------------------------------------------------------------------ */

/* A partition that survives JOIN_MAX_SPILL_DEPTH re-partitions is dominated by
   one key value that hashing cannot split. Rather than materialize it resident,
   consolidate each side to a single run-file and block-nested-loop: read the
   build file in blocks the memory pool grants; for each block, re-scan the whole probe
   file and emit matches. Peak = one build block + one probe batch + 1-bit/row
   matched bitsets, independent of key skew. Non-inner kinds defer unmatched /
   matched emission to a final scan driven by the bitsets. */

static char *bnl_make_path(const char *temp_dir, char side) {
    static int bnl_counter = 0;
    int id = bnl_counter++;
    int len = snprintf(NULL, 0, "%s/vectra_bnl_%d_%c.vtr", temp_dir, id, side);
    char *path = (char *)malloc((size_t)(len + 1));
    snprintf(path, (size_t)(len + 1), "%s/vectra_bnl_%d_%c.vtr",
             temp_dir, id, side);
    return path;
}

/* Stream `partial` then `pending` (either may be NULL) then all of `child`
   into one run-file (a one-partition spill, which also compacts selection
   vectors). Returns the logical row count written. */
static int64_t bnl_consolidate(JoinNode *jn, VecNode *child,
                               const VecSchema *schema, const int *key_col,
                               VecBatch *partial, VecBatch *pending,
                               const char *path) {
    char *paths[1] = { (char *)path };
    PartSpill *ps = part_spill_create(schema, NULL, 1, paths,
                                      join_spill_buf_reserve(jn));
    part_spill_touch(ps, 0);
    int64_t rows = 0;
    if (partial) {
        rows += vec_batch_logical_rows(partial);
        part_spill_route(ps, partial, NULL);
    }
    if (pending) {
        rows += vec_batch_logical_rows(pending);
        part_spill_route(ps, pending, NULL);
    }
    VecBatch *b;
    while ((b = child->next_batch(child)) != NULL) {
        rows += vec_batch_logical_rows(b);
        part_spill_route(ps, b, NULL);
        vec_batch_free(b);
    }
    part_spill_close(ps);
    return rows;
}

/* Consumes r_builders and `pending`. Consolidates both sides and arms BNL
   mode. */
static void join_spill_bnl(JoinNode *jn, VecArrayBuilder *r_builders,
                           VecBatch *pending) {
    const VecSchema *rs = &jn->right->output_schema;
    const VecSchema *ls = &jn->left->output_schema;
    int r_ncols = rs->n_cols;

    /* Materialized build partial -> a batch (no selection vector). */
    VecBatch *pb = vec_batch_alloc(r_ncols, r_builders[0].length);
    for (int c = 0; c < r_ncols; c++) {
        pb->columns[c] = vec_builder_finish(&r_builders[c]);
        pb->col_names[c] = (char *)malloc(strlen(rs->col_names[c]) + 1);
        strcpy(pb->col_names[c], rs->col_names[c]);
    }

    jn->bnl_rpath = bnl_make_path(jn->temp_dir, 'r');
    jn->bnl_lpath = bnl_make_path(jn->temp_dir, 'l');
    jn->bnl_rrows = bnl_consolidate(jn, jn->right, rs, jn->rkey_idx,
                                    pb, pending, jn->bnl_rpath);
    vec_batch_free(pb);
    if (pending) vec_batch_free(pending);
    jn->bnl_lrows = bnl_consolidate(jn, jn->left, ls, jn->lkey_idx,
                                    NULL, NULL, jn->bnl_lpath);
    vec_mem_set(&jn->mem, 0);

    if (jn->kind != JOIN_INNER) {
        int64_t nb = (jn->bnl_lrows + 7) / 8;
        jn->bnl_pmatched = (uint8_t *)calloc(nb > 0 ? (size_t)nb : 1, 1);
    }
    if (jn->kind == JOIN_FULL) {
        int64_t nb = (jn->bnl_rrows + 7) / 8;
        jn->bnl_bmatched = (uint8_t *)calloc(nb > 0 ? (size_t)nb : 1, 1);
    }
    jn->bnl = 1;
    jn->bnl_stage = 0;
    jn->bnl_block_base = 0;
    jn->bnl_pbase = 0;
    jn->bnl_rscan = NULL;
    jn->bnl_pscan = NULL;
}

/* Free the current build block (r_cols + its hash table). */
static void bnl_free_block(JoinNode *jn) {
    if (jn->r_cols) {
        for (int c = 0; c < jn->r_ncols; c++)
            vec_array_free(&jn->r_cols[c]);
        free(jn->r_cols);
        jn->r_cols = NULL;
    }
    if (jn->jht.slots) jht_free(&jn->jht);
    vec_mem_set(&jn->mem, 0);
}

/* Load the next build block into jn->r_cols and build its hash table, sized
   so the block's columns plus its hash table fit what the memory pool grants (a block
   always takes at least one batch). A batch that would cross the budget is
   held in bnl_rpending and opens the next block. Returns rows loaded, 0 when
   the build file is exhausted. */
static int64_t bnl_load_block(JoinNode *jn) {
    const VecSchema *rs = &jn->right->output_schema;
    int r_ncols = rs->n_cols;
    VecArrayBuilder *rb = (VecArrayBuilder *)calloc(
        (size_t)r_ncols, sizeof(VecArrayBuilder));
    for (int c = 0; c < r_ncols; c++) rb[c] = vec_builder_init(rs->col_types[c]);

    for (;;) {
        VecBatch *b = jn->bnl_rpending;
        jn->bnl_rpending = NULL;
        if (!b) b = jn->bnl_rscan->next_batch(jn->bnl_rscan);
        if (!b) break;
        int64_t need = join_build_bytes_after(jn, rb, r_ncols, b);
        if (!vec_mem_try(&jn->mem, need)) {
            if (rb[0].length > 0) {
                jn->bnl_rpending = b;
                break;
            }
            vec_mem_set(&jn->mem, need);
        }
        join_append_batch(rb, r_ncols, b);
        vec_batch_free(b);
    }

    int64_t nrows = rb[0].length;
    jn->r_cols = (VecArray *)malloc((size_t)r_ncols * sizeof(VecArray));
    for (int c = 0; c < r_ncols; c++) jn->r_cols[c] = vec_builder_finish(&rb[c]);
    free(rb);
    if (nrows == 0) { free(jn->r_cols); jn->r_cols = NULL; return 0; }

    join_coerce_build_keys(jn);
    jht_build_from_rcols(jn, nrows);  /* jht.n_build = block row count */
    return nrows;
}

/* Start probing `pbatch` (owned from here on) against the current build
   block: record which of its rows found a match there in the global
   probe-matched bitset (non-inner kinds) and advance the probe-row ordinal
   past the batch. join_probe_emit then yields the matched pairs. */
static void bnl_probe_begin(JoinNode *jn, VecBatch *pbatch) {
    int64_t p_logical = vec_batch_logical_rows(pbatch);
    join_probe_begin(jn, pbatch);
    if (jn->kind != JOIN_INNER) {
        for (int64_t li = 0; li < p_logical; li++) {
            if (jn->probe_first[li] < 0) continue;
            int64_t gord = jn->bnl_pbase + li;
            jn->bnl_pmatched[gord >> 3] |= (uint8_t)(1 << (gord & 7));
        }
    }
    jn->bnl_pbase += p_logical;
}

/* Finalize probe-side output from a full probe re-scan: left/full emit unmatched
   rows, semi emits matched rows, anti emits unmatched rows -- all driven by the
   global probe-matched bitset. Loops internally so NULL means the scan is done
   (not merely an empty batch). Advances jn->bnl_pbase as the ordinal cursor. */
static VecBatch *bnl_finalize_probe(JoinNode *jn) {
    int l_ncols = jn->left->output_schema.n_cols;
    int out_ncols = jn->base.output_schema.n_cols;
    for (;;) {
        VecBatch *pb = jn->bnl_pscan->next_batch(jn->bnl_pscan);
        if (!pb) return NULL;
        int64_t nl = vec_batch_logical_rows(pb);
        VecArrayBuilder *out = join_alloc_out(jn, out_ncols, 0);
        for (int64_t li = 0; li < nl; li++) {
            int64_t gord = jn->bnl_pbase + li;
            int matched = (jn->bnl_pmatched[gord >> 3] >> (gord & 7)) & 1;
            int emit = (jn->kind == JOIN_SEMI) ? matched : !matched;
            if (emit)
                join_emit_left_only(jn, out, pb->columns, l_ncols,
                                    vec_batch_physical_row(pb, li));
        }
        jn->bnl_pbase += nl;
        vec_batch_free(pb);
        VecBatch *r = join_finish_out(jn, out, out_ncols);
        if (r) return r;
    }
}

/* Finalize build-side output (full join): emit each unmatched build row as a
   right-only row from a full build re-scan. Loops internally; NULL = done. */
static VecBatch *bnl_finalize_build(JoinNode *jn) {
    int l_ncols = jn->left->output_schema.n_cols;
    int out_ncols = jn->base.output_schema.n_cols;
    int *l_col_rkey = join_build_l_col_rkey(jn, l_ncols);
    for (;;) {
        VecBatch *rb = jn->bnl_rscan->next_batch(jn->bnl_rscan);
        if (!rb) { free(l_col_rkey); return NULL; }
        int64_t nl = vec_batch_logical_rows(rb);
        VecArrayBuilder *out = join_alloc_out(jn, out_ncols, 0);
        for (int64_t li = 0; li < nl; li++) {
            int64_t gord = jn->bnl_pbase + li;  /* reused as build ordinal */
            int matched = (jn->bnl_bmatched[gord >> 3] >> (gord & 7)) & 1;
            if (!matched)
                join_emit_right_only(jn, out, rb->columns, l_ncols, l_col_rkey,
                                     vec_batch_physical_row(rb, li));
        }
        jn->bnl_pbase += nl;
        vec_batch_free(rb);
        VecBatch *r = join_finish_out(jn, out, out_ncols);
        if (r) { free(l_col_rkey); return r; }
    }
}

/* BNL driver: block the build, re-scan the probe per block, then finalize the
   deferred probe-side and (full) build-side rows. */
static VecBatch *join_bnl_next_batch(JoinNode *jn) {
    for (;;) {
        if (jn->bnl_stage == 0) {                 /* load next build block */
            if (!jn->bnl_rscan)
                jn->bnl_rscan = (VecNode *)scan_node_create(jn->bnl_rpath, NULL, 0);
            int64_t nrows = bnl_load_block(jn);
            if (nrows == 0) {                     /* build exhausted */
                jn->bnl_rscan->free_node(jn->bnl_rscan); jn->bnl_rscan = NULL;
                jn->bnl_stage = 2; jn->bnl_fin_side = 0; jn->bnl_pbase = 0;
                continue;
            }
            jn->bnl_pscan = (VecNode *)scan_node_create(jn->bnl_lpath, NULL, 0);
            jn->bnl_pbase = 0;
            jn->bnl_stage = 1;
            continue;
        }
        if (jn->bnl_stage == 1) {                 /* probe current block */
            if (jn->probe_cur == NULL) {
                VecBatch *pb = jn->bnl_pscan->next_batch(jn->bnl_pscan);
                if (!pb) {                        /* block's probe pass done */
                    jn->bnl_pscan->free_node(jn->bnl_pscan); jn->bnl_pscan = NULL;
                    jn->bnl_block_base += jn->jht.n_build;
                    bnl_free_block(jn);
                    jn->bnl_stage = 0;
                    continue;
                }
                bnl_probe_begin(jn, pb);
            }
            VecBatch *out = join_probe_emit(jn);  /* bounded, resumes mid-chain */
            if (out) return out;
            continue;
        }
        /* stage 2: finalize */
        if (jn->bnl_fin_side == 0) {              /* deferred probe-side rows */
            if (jn->kind == JOIN_INNER) {
                jn->bnl_fin_side = 1; jn->bnl_pbase = 0; continue;
            }
            if (!jn->bnl_pscan) {
                jn->bnl_pscan = (VecNode *)scan_node_create(jn->bnl_lpath, NULL, 0);
                jn->bnl_pbase = 0;
            }
            VecBatch *out = bnl_finalize_probe(jn);
            if (out) return out;
            jn->bnl_pscan->free_node(jn->bnl_pscan); jn->bnl_pscan = NULL;
            jn->bnl_fin_side = 1; jn->bnl_pbase = 0;
            continue;
        }
        /* fin_side 1: unmatched build rows (full only) */
        if (jn->kind != JOIN_FULL) return NULL;
        if (!jn->bnl_rscan) {
            jn->bnl_rscan = (VecNode *)scan_node_create(jn->bnl_rpath, NULL, 0);
            jn->bnl_pbase = 0;
        }
        VecBatch *out = bnl_finalize_build(jn);
        if (out) return out;
        jn->bnl_rscan->free_node(jn->bnl_rscan); jn->bnl_rscan = NULL;
        return NULL;
    }
}

/* 1 when every key pair has the same type on both sides. */
static int join_keys_same_type(const JoinNode *jn) {
    const VecSchema *ls = &jn->left->output_schema;
    const VecSchema *rs = &jn->right->output_schema;
    for (int k = 0; k < jn->n_keys; k++)
        if (ls->col_types[jn->lkey_idx[k]] != rs->col_types[jn->rkey_idx[k]])
            return 0;
    return 1;
}

static void join_build(JoinNode *jn) {
    const VecSchema *rschema = &jn->right->output_schema;
    jn->r_ncols = rschema->n_cols;

    /* Both sides sorted on the join keys: merge join, which needs no hash
       table. Decided from the children's metadata before the build, so the
       build reserves only what it will allocate. The merge compares the left
       batch's key values with the build side's in place, so each key pair must
       have one type; keys of different types take the hash path, which
       coerces the probe keys. */
    if (join_keys_same_type(jn) &&
        child_sorted_on_keys(jn->left, jn->lkey_idx, jn->n_keys) &&
        child_sorted_on_keys(jn->right, jn->rkey_idx, jn->n_keys)) {
        jn->use_merge = 1;
    }

    VecArrayBuilder *r_builders = (VecArrayBuilder *)calloc(
        (size_t)jn->r_ncols, sizeof(VecArrayBuilder));
    for (int c = 0; c < jn->r_ncols; c++)
        r_builders[c] = vec_builder_init(rschema->col_types[c]);
    /* A build side whose row count is known from metadata is sized exactly,
       so its buffers (and their reservation) are not up to twice the rows. */
    int64_t exact = vec_node_static_rows(jn->right);
    if (exact > 0)
        for (int c = 0; c < jn->r_ncols; c++)
            vec_builder_reserve(&r_builders[c], exact);

    VecBatch *batch;
    while ((batch = jn->right->next_batch(jn->right)) != NULL) {
        /* Appending this batch and hashing the result would outgrow the
           budget. Below the depth cap, hash-partition both sides and join one
           partition at a time (sub-joins re-spill as needed). At the cap the
           partition is un-splittable by hashing (a single hot key), so fall
           back to a block-nested-loop that blocks the build under budget and
           re-scans the probe per block. Either way peak stays bounded. */
        if (!join_reserve_build(jn, join_build_bytes_after(
                jn, r_builders, jn->r_ncols, batch))) {
            jn->use_merge = 0;   /* partitions and BNL blocks hash-join */
            if (jn->spill_depth < JOIN_MAX_SPILL_DEPTH)
                join_spill(jn, r_builders, batch);
            else
                join_spill_bnl(jn, r_builders, batch);
            free(r_builders);
            return;
        }
        join_append_batch(r_builders, jn->r_ncols, batch);
        vec_batch_free(batch);
    }

    int64_t r_nrows = r_builders[0].length;
    jn->r_cols = (VecArray *)malloc((size_t)jn->r_ncols * sizeof(VecArray));
    for (int c = 0; c < jn->r_ncols; c++)
        jn->r_cols[c] = vec_builder_finish(&r_builders[c]);
    free(r_builders);

    /* Coerce build-side key columns to match probe-side types */
    join_coerce_build_keys(jn);

    if (jn->use_merge) {
        /* Merge join: skip hash table, just store row count for cursor bounds */
        memset(&jn->jht, 0, sizeof(JoinHT));
        jn->jht.n_build = r_nrows;  /* reuse for row count */
    } else {
        /* Build hash table: pre-compute hashes in parallel, insert sequentially.
           Hashing is the expensive part (60-80% of build cost); insertion into
           the open-addressing table with chaining is cheap but has write conflicts. */
        jht_build_from_rcols(jn, r_nrows);
    }

    /* full_join: allocate build_matched bitset */
    if (jn->kind == JOIN_FULL) {
        int64_t nbytes = (r_nrows + 7) / 8;
        jn->build_matched = (uint8_t *)calloc(
            nbytes > 0 ? (size_t)nbytes : 1, 1);
    }
}

/* ------------------------------------------------------------------ */
/*  Probe phase: process one left batch, return output batch           */
/* ------------------------------------------------------------------ */

/*
 * Streaming probe, one left batch at a time. The batch is first matched
 * against the hash table as a whole (join_probe_begin: per probe row the
 * first and second matching build rows, found in parallel), then its output
 * is emitted in chunks of at most JOIN_PROBE_EMIT_MAX rows
 * (join_probe_emit): the chunk's (probe row, build row) pairs are listed
 * serially, walking chains for keys with several build rows, and the output
 * columns are gathered from the pairs column by column.
 *
 * Lifetime contract:
 *   - Build side (r_cols) is owned by JoinNode and persists across calls.
 *   - The probe batch is owned by the cursor until its last chunk is out.
 *   - Output columns are deep copies.
 *   - For left_join: unmatched probe rows are emitted after all matches
 *     for the batch.
 */
/* Specialized 1-key hash functions: avoid generic dispatch per row */
static inline uint64_t hash_i64(int64_t val) {
    uint64_t h = FNV_OFFSET;
    const uint8_t *p = (const uint8_t *)&val;
    for (int k = 0; k < 8; k++) { h ^= p[k]; h *= FNV_PRIME; }
    return h;
}

static inline uint64_t hash_dbl(double val) {
    /* Match hash.c vec_hash_value: normalize -0 to +0 and every NaN payload to
       one canonical NaN, so a NaN probe key hashes to the same bucket as the
       canonicalized build key and can actually meet it in join_keys_equal. */
    if (val == 0.0) val = 0.0;
    else if (val != val) val = (double)NAN;
    uint64_t h = FNV_OFFSET;
    const uint8_t *p = (const uint8_t *)&val;
    for (int k = 0; k < 8; k++) { h ^= p[k]; h *= FNV_PRIME; }
    return h;
}

static inline uint64_t hash_string(const char *data, int64_t off, int64_t end) {
    uint64_t h = FNV_OFFSET;
    const uint8_t *p = (const uint8_t *)(data + off);
    int64_t len = end - off;
    for (int64_t k = 0; k < len; k++) { h ^= p[k]; h *= FNV_PRIME; }
    return h;
}

/* Hash of the join key of every logical row of pbatch (caller frees). */
static uint64_t *join_hash_probe_keys(const JoinNode *jn, const VecBatch *pbatch,
                                      const VecArray *probe_cols) {
    int64_t p_logical = vec_batch_logical_rows(pbatch);
    uint64_t *phash = (uint64_t *)malloc(
        (size_t)(p_logical > 0 ? p_logical : 1) * sizeof(uint64_t));
    if (!phash) vectra_error("alloc failed for probe hash array");

    /* One key of a common type hashes without the per-row type dispatch. */
    const VecArray *pkey = &probe_cols[jn->lkey_idx[0]];
    VecType single = jn->n_keys == 1 ? pkey->type : VEC_BOOL;
    switch (single) {
    case VEC_INT64:
        #ifdef _OPENMP
        #pragma omp parallel for if(p_logical > VEC_OMP_THRESHOLD) schedule(static)
        #endif
        for (int64_t li = 0; li < p_logical; li++) {
            int64_t pi = vec_batch_physical_row(pbatch, li);
            phash[li] = vec_array_is_valid(pkey, pi)
                ? hash_i64(pkey->buf.i64[pi])
                : (FNV_OFFSET ^ 0xFF);
        }
        break;
    case VEC_DOUBLE:
        #ifdef _OPENMP
        #pragma omp parallel for if(p_logical > VEC_OMP_THRESHOLD) schedule(static)
        #endif
        for (int64_t li = 0; li < p_logical; li++) {
            int64_t pi = vec_batch_physical_row(pbatch, li);
            phash[li] = vec_array_is_valid(pkey, pi)
                ? hash_dbl(pkey->buf.dbl[pi])
                : (FNV_OFFSET ^ 0xFF);
        }
        break;
    case VEC_STRING:
        #ifdef _OPENMP
        #pragma omp parallel for if(p_logical > VEC_OMP_THRESHOLD) schedule(static)
        #endif
        for (int64_t li = 0; li < p_logical; li++) {
            int64_t pi = vec_batch_physical_row(pbatch, li);
            phash[li] = vec_array_is_valid(pkey, pi)
                ? hash_string(pkey->buf.str.data,
                           pkey->buf.str.offsets[pi],
                           pkey->buf.str.offsets[pi + 1])
                : (FNV_OFFSET ^ 0xFF);
        }
        break;
    default:
        #ifdef _OPENMP
        #pragma omp parallel for if(p_logical > VEC_OMP_THRESHOLD) schedule(static)
        #endif
        for (int64_t li = 0; li < p_logical; li++) {
            int64_t pi = vec_batch_physical_row(pbatch, li);
            phash[li] = hash_join_key(probe_cols, jn->lkey_idx,
                                       jn->n_keys, pi);
        }
        break;
    }
    return phash;
}

/* Make `pbatch` (owned from here on) the active probe batch: match every one
   of its rows against the hash table and reset the emit cursor. */
static void join_probe_begin(JoinNode *jn, VecBatch *pbatch) {
    int64_t p_logical = vec_batch_logical_rows(pbatch);

    /* Coerced key columns serve hashing and comparison; the batch itself
       stays untouched (its columns are the output's). */
    memset(jn->probe_coerced, 0, sizeof(jn->probe_coerced));
    VecArray *hash_cols = NULL;
    VecArray *probe_cols = join_coerce_probe_keys(jn, pbatch,
                                                  jn->probe_coerced, &hash_cols);
    uint64_t *phash = join_hash_probe_keys(jn, pbatch, probe_cols);

    /* Semi and anti joins only ask whether a probe row has a match. */
    int chains = jn->kind != JOIN_SEMI && jn->kind != JOIN_ANTI;
    size_t len = (size_t)(p_logical > 0 ? p_logical : 1) * sizeof(int64_t);
    int64_t *first = (int64_t *)malloc(len);
    int64_t *next = chains ? (int64_t *)malloc(len) : NULL;
    if (!first || (chains && !next))
        vectra_error("alloc failed for probe match arrays");

    int64_t n_blocks = (p_logical + JOIN_MATCH_BLOCK - 1) / JOIN_MATCH_BLOCK;
    #ifdef _OPENMP
    #pragma omp parallel for if(p_logical > VEC_OMP_THRESHOLD) schedule(static)
    #endif
    for (int64_t b = 0; b < n_blocks; b++) {
        int64_t lo = b * JOIN_MATCH_BLOCK;
        int64_t hi = lo + JOIN_MATCH_BLOCK < p_logical ? lo + JOIN_MATCH_BLOCK
                                                       : p_logical;
        jht_match_range(jn, pbatch, probe_cols, phash, lo, hi, first, next);
    }
    free(phash);

    jn->probe_cur = pbatch;
    jn->probe_cols = probe_cols;
    jn->probe_hash_cols = hash_cols;
    jn->probe_first = first;
    jn->probe_next = next;
    jn->probe_li = 0;
    jn->probe_chain_br = -1;
    jn->probe_phase = 0;
    jn->probe_unmatched_li = 0;
}

/* Free the cached state for the current probe batch. */
static void join_probe_drain(JoinNode *jn) {
    free(jn->probe_first); jn->probe_first = NULL;
    free(jn->probe_next);  jn->probe_next = NULL;
    join_free_probe_keys(jn, jn->probe_coerced, jn->probe_hash_cols);
    jn->probe_cols = NULL;
    jn->probe_hash_cols = NULL;
    if (jn->probe_cur) { vec_batch_free(jn->probe_cur); jn->probe_cur = NULL; }
}

/* List up to JOIN_PROBE_EMIT_MAX output rows of the active probe batch as
   pairs, resuming from the saved cursor: lidx[i] is the physical probe row,
   ridx[i] the build row or -1 for a row without right-side values. Returns the
   number of pairs and leaves probe_phase at 2 once the batch has nothing more
   to give. The mid-chain resume is what bounds the many-to-many cross product.

   The block-nested-loop probe sees one build block at a time, so the rows that
   depend on a probe row's matches across all blocks (semi and anti output,
   the unmatched rows of left and full joins) are left to its finalize pass. */
static int64_t join_probe_pairs(JoinNode *jn, int64_t *lidx, int64_t *ridx) {
    const VecBatch *pbatch = jn->probe_cur;
    int64_t p_logical = vec_batch_logical_rows(pbatch);
    int chains = jn->kind != JOIN_SEMI && jn->kind != JOIN_ANTI;
    int outer = jn->kind == JOIN_LEFT || jn->kind == JOIN_FULL;
    uint8_t *bmatched = jn->kind != JOIN_FULL ? NULL
                      : jn->bnl ? jn->bnl_bmatched : jn->build_matched;
    int64_t bbase = jn->bnl ? jn->bnl_block_base : 0;
    int64_t n = 0;

    if (jn->probe_phase == 0) {
        while (jn->probe_li < p_logical && n < JOIN_PROBE_EMIT_MAX) {
            int64_t li = jn->probe_li;
            int64_t pr = vec_batch_physical_row(pbatch, li);
            if (!chains) {
                int matched = jn->probe_first[li] >= 0;
                if (!jn->bnl && matched == (jn->kind == JOIN_SEMI)) {
                    lidx[n] = pr; ridx[n] = -1; n++;
                }
                jn->probe_li++;
                continue;
            }
            int walking = jn->probe_chain_br >= 0;
            int64_t br = walking ? jn->probe_chain_br : jn->probe_first[li];
            while (br >= 0 && n < JOIN_PROBE_EMIT_MAX) {
                if (bmatched) {
                    int64_t gbr = bbase + br;
                    bmatched[gbr >> 3] |= (uint8_t)(1 << (gbr & 7));
                }
                lidx[n] = pr; ridx[n] = br; n++;
                br = walking
                    ? jht_chain_next(&jn->jht, br, jn->probe_cols, jn->lkey_idx,
                                     jn->r_cols, jn->rkey_idx, jn->n_keys, pr,
                                     jn->na_matches)
                    : jn->probe_next[li];
                walking = 1;
            }
            if (br >= 0) {               /* cap reached mid-chain */
                jn->probe_chain_br = br;
                return n;
            }
            jn->probe_li++;
            jn->probe_chain_br = -1;
        }
        if (jn->probe_li < p_logical) return n;
        jn->probe_phase = (outer && !jn->bnl) ? 1 : 2;
    }

    if (jn->probe_phase == 1) {
        while (jn->probe_unmatched_li < p_logical && n < JOIN_PROBE_EMIT_MAX) {
            int64_t li = jn->probe_unmatched_li++;
            if (jn->probe_first[li] >= 0) continue;
            lidx[n] = vec_batch_physical_row(pbatch, li); ridx[n] = -1; n++;
        }
        if (jn->probe_unmatched_li >= p_logical) jn->probe_phase = 2;
    }
    return n;
}

/* Output batch of n rows from row pairs: the left columns hold probe row
   lidx[i] of lcols, the right columns build row ridx[i] (NA where negative).
   Fixed-width columns are filled in one parallel region over
   (column, VEC_GATHER_BLOCK rows) tasks; string columns serially. */
static VecBatch *join_gather_pairs(const JoinNode *jn, const VecArray *lcols,
                                   const int64_t *lidx, const int64_t *ridx,
                                   int64_t n) {
    int l_ncols = jn->left->output_schema.n_cols;
    int out_ncols = jn->base.output_schema.n_cols;
    VecBatch *out = vec_batch_alloc(out_ncols, n);
    const VecArray **src = (const VecArray **)malloc(
        (size_t)out_ncols * sizeof(const VecArray *));
    if (!src) vectra_error("alloc failed for join output columns");
    for (int c = 0; c < out_ncols; c++) {
        src[c] = c < l_ncols ? &lcols[c]
                             : &jn->r_cols[jn->r_non_key_idx[c - l_ncols]];
        out->columns[c] = src[c]->type == VEC_STRING
            ? vec_array_gather_strings(src[c], c < l_ncols ? lidx : ridx, n)
            : vec_array_alloc(src[c]->type, n);
        out->col_names[c] = vec_strdup(jn->base.output_schema.col_names[c]);
    }

    int64_t n_blocks = (n + VEC_GATHER_BLOCK - 1) / VEC_GATHER_BLOCK;
    int64_t n_tasks = n_blocks * out_ncols;
    #ifdef _OPENMP
    #pragma omp parallel for schedule(static) if(n * out_ncols > VEC_OMP_THRESHOLD)
    #endif
    for (int64_t t = 0; t < n_tasks; t++) {
        int c = (int)(t / n_blocks);
        if (src[c]->type == VEC_STRING) continue;
        int64_t lo = (t % n_blocks) * VEC_GATHER_BLOCK;
        int64_t hi = lo + VEC_GATHER_BLOCK < n ? lo + VEC_GATHER_BLOCK : n;
        vec_array_gather_range(&out->columns[c], src[c],
                               c < l_ncols ? lidx : ridx, lo, hi);
    }
    free(src);
    return out;
}

/* Next output chunk of the active probe batch, at most JOIN_PROBE_EMIT_MAX
   rows. NULL when the chunk is empty; the batch is drained (probe_cur NULL)
   once it has nothing more to give, and the caller then loads the next one. */
static VecBatch *join_probe_emit(JoinNode *jn) {
    int64_t *lidx = (int64_t *)malloc(JOIN_PROBE_EMIT_MAX * sizeof(int64_t));
    int64_t *ridx = (int64_t *)malloc(JOIN_PROBE_EMIT_MAX * sizeof(int64_t));
    if (!lidx || !ridx) vectra_error("alloc failed for join row pairs");
    int64_t n = join_probe_pairs(jn, lidx, ridx);
    VecBatch *out = n > 0
        ? join_gather_pairs(jn, jn->probe_cur->columns, lidx, ridx, n) : NULL;
    free(lidx);
    free(ridx);
    if (jn->probe_phase == 2) join_probe_drain(jn);
    return out;
}

/* ------------------------------------------------------------------ */
/*  Merge join: sorted merge for pre-sorted inputs                     */
/* ------------------------------------------------------------------ */

#define MERGE_JOIN_BATCH_SIZE 65536

/* Compare a single value from two arrays (ASC order, NAs sort last) */
static int merge_compare_value(const VecArray *a, int64_t ra,
                                const VecArray *b, int64_t rb) {
    int av = vec_array_is_valid(a, ra);
    int bv = vec_array_is_valid(b, rb);
    if (!av && !bv) return 0;
    if (!av) return 1;   /* NA sorts last */
    if (!bv) return -1;

    switch (a->type) {
    case VEC_DOUBLE: {
        double va = a->buf.dbl[ra], vb = b->buf.dbl[rb];
        return (va < vb) ? -1 : (va > vb) ? 1 : 0;
    }
    case VEC_INT64: {
        int64_t va = a->buf.i64[ra], vb = b->buf.i64[rb];
        return (va < vb) ? -1 : (va > vb) ? 1 : 0;
    }
    case VEC_INT32: {
        int32_t va = a->buf.i32[ra], vb = b->buf.i32[rb];
        return (va < vb) ? -1 : (va > vb) ? 1 : 0;
    }
    case VEC_INT16: {
        int16_t va = a->buf.i16[ra], vb = b->buf.i16[rb];
        return (va < vb) ? -1 : (va > vb) ? 1 : 0;
    }
    case VEC_INT8: {
        int8_t va = a->buf.i8[ra], vb = b->buf.i8[rb];
        return (va < vb) ? -1 : (va > vb) ? 1 : 0;
    }
    case VEC_BOOL:
        return (int)a->buf.bln[ra] - (int)b->buf.bln[rb];
    case VEC_STRING: {
        int64_t sa = a->buf.str.offsets[ra], ea = a->buf.str.offsets[ra + 1];
        int64_t sb = b->buf.str.offsets[rb], eb = b->buf.str.offsets[rb + 1];
        int64_t la = ea - sa, lb = eb - sb;
        int64_t minlen = la < lb ? la : lb;
        int cmp = (minlen > 0) ? memcmp(a->buf.str.data + sa,
                                          b->buf.str.data + sb,
                                          (size_t)minlen) : 0;
        if (cmp == 0) cmp = (la < lb) ? -1 : (la > lb) ? 1 : 0;
        return cmp;
    }
    }
    return 0;
}

/* Compare join keys between left row and right row */
static int merge_compare_keys(const VecArray *l_cols, const int *l_key_idx,
                               const VecArray *r_cols, const int *r_key_idx,
                               int n_keys, int64_t l_row, int64_t r_row) {
    for (int k = 0; k < n_keys; k++) {
        int cmp = merge_compare_value(&l_cols[l_key_idx[k]], l_row,
                                       &r_cols[r_key_idx[k]], r_row);
        if (cmp != 0) return cmp;
    }
    return 0;
}

/* Check if a child node produces output sorted on the given key columns (ASC).
   Returns 1 if the child is a SortNode whose leading keys match, or a
   ScanNode reading a VTR file with col_sorted set for single-key cases. */
static int child_sorted_on_keys(VecNode *child, const int *key_idx,
                                 int n_keys) {
    if (strcmp(child->kind, "SortNode") == 0) {
        SortNode *sn = (SortNode *)child;
        if (sn->n_keys < n_keys) return 0;
        for (int k = 0; k < n_keys; k++) {
            if (sn->keys[k].col_index != key_idx[k]) return 0;
            if (sn->keys[k].descending) return 0;
        }
        return 1;
    }
    if (n_keys == 1 && strcmp(child->kind, "ScanNode") == 0) {
        ScanNode *sn = (ScanNode *)child;
        const uint8_t *cs = vtr1_tdc_col_sorted(sn->file);
        if (cs && cs[key_idx[0]])
            return 1;
    }
    return 0;
}

/* Advance to the next left row; pull new batch if needed.
   Returns 0 if advanced, 1 if left side is exhausted. */
static int merge_advance_left(JoinNode *jn) {
    jn->merge_l_pos++;
    int64_t logical = jn->merge_l_batch ?
        vec_batch_logical_rows(jn->merge_l_batch) : 0;
    if (jn->merge_l_batch && jn->merge_l_pos < logical)
        return 0;
    /* Need next batch */
    if (jn->merge_l_batch) {
        vec_batch_free(jn->merge_l_batch);
        jn->merge_l_batch = NULL;
    }
    jn->merge_l_batch = jn->left->next_batch(jn->left);
    if (!jn->merge_l_batch) {
        jn->merge_l_done = 1;
        return 1;
    }
    jn->merge_l_pos = 0;
    return 0;
}

/* Get the physical row index for the current left position */
static int64_t merge_left_phys(JoinNode *jn) {
    return vec_batch_physical_row(jn->merge_l_batch, jn->merge_l_pos);
}

/* Find the end of an equal-key run in the build side starting at r_start */
static int64_t merge_find_group_end(JoinNode *jn, int64_t r_start) {
    int64_t r_nrows = jn->jht.n_build;
    int64_t r_end = r_start + 1;
    while (r_end < r_nrows) {
        int cmp = merge_compare_keys(jn->r_cols, jn->rkey_idx,
                                      jn->r_cols, jn->rkey_idx,
                                      jn->n_keys, r_start, r_end);
        if (cmp != 0) break;
        r_end++;
    }
    return r_end;
}

/* An NA key never matches (SQL semantics, matching the hash-join path). Because
   NA sorts last, the only way two keys compare equal with an NA present is when
   both are NA -- so testing the left key is enough at a cmp==0 point. */
static int merge_left_key_na(JoinNode *jn, int64_t pr) {
    for (int k = 0; k < jn->n_keys; k++)
        if (!vec_array_is_valid(&jn->merge_l_batch->columns[jn->lkey_idx[k]], pr))
            return 1;
    return 0;
}

static VecBatch *merge_join_batch(JoinNode *jn) {
    const VecSchema *lschema = &jn->left->output_schema;
    int l_ncols = lschema->n_cols;
    int out_ncols = jn->base.output_schema.n_cols;
    int64_t r_nrows = jn->jht.n_build;  /* reuse n_build for row count */

    VecArrayBuilder *out = join_alloc_out(jn, out_ncols, MERGE_JOIN_BATCH_SIZE);

    int64_t emitted = 0;

    while (emitted < MERGE_JOIN_BATCH_SIZE) {
        /* Pull first left batch if not yet loaded */
        if (!jn->merge_l_batch && !jn->merge_l_done) {
            jn->merge_l_batch = jn->left->next_batch(jn->left);
            if (!jn->merge_l_batch) {
                jn->merge_l_done = 1;
            } else {
                jn->merge_l_pos = 0;
            }
        }

        /* If we're in the middle of a M:N group cross product, continue it.
           merge_r_sub == -1 means inactive; a real cursor is in
           [merge_r_group, merge_r_group_end), and merge_r_group can be 0 (the
           first build group), so the inactive test is `< 0`, not `== 0`. */
        if (jn->merge_r_sub >= 0 && jn->merge_r_sub < jn->merge_r_group_end
            && !jn->merge_l_done) {
            int64_t pr = merge_left_phys(jn);
            while (jn->merge_r_sub < jn->merge_r_group_end &&
                   emitted < MERGE_JOIN_BATCH_SIZE) {
                for (int c = 0; c < l_ncols; c++)
                    vec_builder_append_one(&out[c],
                        &jn->merge_l_batch->columns[c], pr);
                for (int j = 0; j < jn->r_non_key_count; j++)
                    vec_builder_append_one(&out[l_ncols + j],
                        &jn->r_cols[jn->r_non_key_idx[j]],
                        jn->merge_r_sub);
                if (jn->kind == JOIN_FULL)
                    jn->build_matched[jn->merge_r_sub / 8] |=
                        (uint8_t)(1 << (jn->merge_r_sub % 8));
                jn->merge_r_sub++;
                emitted++;
            }
            if (jn->merge_r_sub >= jn->merge_r_group_end) {
                /* Done with this left row's group; advance left. -1 = inactive
                   (0 is a valid group cursor, so it cannot mean "done"). */
                jn->merge_r_sub = -1;
                if (merge_advance_left(jn)) break;
                /* Check if next left row also matches this group */
                if (!jn->merge_l_done) {
                    int64_t npr = merge_left_phys(jn);
                    int cmp = merge_compare_keys(
                        jn->merge_l_batch->columns, jn->lkey_idx,
                        jn->r_cols, jn->rkey_idx,
                        jn->n_keys, npr, jn->merge_r_group);
                    if (cmp == 0) {
                        jn->merge_r_sub = jn->merge_r_group;
                        continue;  /* restart group for next left row */
                    }
                    /* Left row doesn't match group; reset cursor to group end */
                    jn->merge_r_cursor = jn->merge_r_group_end;
                }
            }
            continue;
        }

        /* Left exhausted */
        if (jn->merge_l_done) {
            /* FULL: remaining right rows handled by finalize */
            break;
        }

        /* Right exhausted */
        if (jn->merge_r_cursor >= r_nrows) {
            /* Emit remaining left rows for LEFT/FULL/ANTI */
            if (jn->kind == JOIN_LEFT || jn->kind == JOIN_FULL) {
                while (!jn->merge_l_done &&
                       emitted < MERGE_JOIN_BATCH_SIZE) {
                    int64_t pr = merge_left_phys(jn);
                    for (int c = 0; c < l_ncols; c++)
                        vec_builder_append_one(&out[c],
                            &jn->merge_l_batch->columns[c], pr);
                    for (int j = 0; j < jn->r_non_key_count; j++)
                        vec_builder_append_na(&out[l_ncols + j]);
                    emitted++;
                    merge_advance_left(jn);
                }
            } else if (jn->kind == JOIN_ANTI) {
                while (!jn->merge_l_done &&
                       emitted < MERGE_JOIN_BATCH_SIZE) {
                    int64_t pr = merge_left_phys(jn);
                    for (int c = 0; c < l_ncols; c++)
                        vec_builder_append_one(&out[c],
                            &jn->merge_l_batch->columns[c], pr);
                    emitted++;
                    merge_advance_left(jn);
                }
            } else {
                /* INNER/SEMI: done */
                jn->merge_l_done = 1;
            }
            break;
        }

        /* Compare current left row to current right row */
        int64_t pr = merge_left_phys(jn);
        int cmp = merge_compare_keys(jn->merge_l_batch->columns, jn->lkey_idx,
                                      jn->r_cols, jn->rkey_idx,
                                      jn->n_keys, pr, jn->merge_r_cursor);

        if (cmp < 0) {
            /* Left < right: no match for this left row */
            if (jn->kind == JOIN_LEFT || jn->kind == JOIN_FULL) {
                for (int c = 0; c < l_ncols; c++)
                    vec_builder_append_one(&out[c],
                        &jn->merge_l_batch->columns[c], pr);
                for (int j = 0; j < jn->r_non_key_count; j++)
                    vec_builder_append_na(&out[l_ncols + j]);
                emitted++;
            } else if (jn->kind == JOIN_ANTI) {
                for (int c = 0; c < l_ncols; c++)
                    vec_builder_append_one(&out[c],
                        &jn->merge_l_batch->columns[c], pr);
                emitted++;
            }
            merge_advance_left(jn);
        } else if (cmp > 0) {
            /* Left > right: this build row has no matching left row. Emit it now
               (full) and mark it matched so the finalize pass -- which also
               scans build_matched for unmatched build rows -- does not emit it a
               second time. */
            if (jn->kind == JOIN_FULL) {
                int *l_col_rkey = join_build_l_col_rkey(jn, l_ncols);
                join_emit_right_only(jn, out, jn->r_cols, l_ncols,
                                     l_col_rkey, jn->merge_r_cursor);
                free(l_col_rkey);
                jn->build_matched[jn->merge_r_cursor / 8] |=
                    (uint8_t)(1 << (jn->merge_r_cursor % 8));
                emitted++;
            }
            jn->merge_r_cursor++;
        } else if (!jn->na_matches && merge_left_key_na(jn, pr)) {
            /* SQL semantics: cmp == 0 with an NA key means both keys are NA,
               which must not match. Treat this left row as unmatched and advance
               it; the NA build rows are left for the finalize pass (full) or
               dropped (inner/left/semi/anti). Under na_matches this branch is
               skipped so NA falls into the equal-key match below (dplyr). */
            if (jn->kind == JOIN_LEFT || jn->kind == JOIN_FULL)
                join_emit_left_only(jn, out, jn->merge_l_batch->columns,
                                    l_ncols, pr);
            else if (jn->kind == JOIN_ANTI)
                for (int c = 0; c < l_ncols; c++)
                    vec_builder_append_one(&out[c],
                        &jn->merge_l_batch->columns[c], pr);
            if (jn->kind != JOIN_INNER && jn->kind != JOIN_SEMI) emitted++;
            merge_advance_left(jn);
        } else {
            /* Keys equal: handle match */
            int64_t grp_start = jn->merge_r_cursor;
            int64_t grp_end = merge_find_group_end(jn, grp_start);
            jn->merge_r_group = grp_start;
            jn->merge_r_group_end = grp_end;

            switch (jn->kind) {
            case JOIN_SEMI:
                for (int c = 0; c < l_ncols; c++)
                    vec_builder_append_one(&out[c],
                        &jn->merge_l_batch->columns[c], pr);
                emitted++;
                merge_advance_left(jn);
                break;

            case JOIN_ANTI:
                /* Skip this left row */
                merge_advance_left(jn);
                break;

            case JOIN_INNER:
            case JOIN_LEFT:
            case JOIN_FULL:
                /* Start cross product: emit left row x each right row in group */
                jn->merge_r_sub = grp_start;
                /* The cross product loop at the top of the while will handle it */
                break;
            }
        }
    }

    return join_finish_out(jn, out, out_ncols);
}

/* ------------------------------------------------------------------ */
/*  Finalize phase: emit unmatched build rows (full_join only)         */
/* ------------------------------------------------------------------ */

/* Maximum rows per finalize batch (keeps memory bounded) */
#define FINALIZE_BATCH_SIZE 65536

static VecBatch *join_finalize(JoinNode *jn) {
    const VecSchema *lschema = &jn->left->output_schema;
    int l_ncols = lschema->n_cols;
    int out_ncols = jn->base.output_schema.n_cols;
    int64_t r_nrows = jn->jht.n_build;

    VecArrayBuilder *out = join_alloc_out(jn, out_ncols, 0);

    /* Precompute: for each left output column, which right key column
       provides its value (or -1 if NA). Avoids inner-loop key search. */
    int *l_col_rkey = join_build_l_col_rkey(jn, l_ncols);

    int64_t emitted = 0;
    int64_t br = jn->finalize_cursor;
    for (; br < r_nrows && emitted < FINALIZE_BATCH_SIZE; br++) {
        if (jn->build_matched[br / 8] & (1 << (br % 8))) continue;
        join_emit_right_only(jn, out, jn->r_cols, l_ncols, l_col_rkey, br);
        emitted++;
    }
    jn->finalize_cursor = br;
    free(l_col_rkey);

    return join_finish_out(jn, out, out_ncols);
}

/* ------------------------------------------------------------------ */
/*  State machine: next_batch                                          */
/* ------------------------------------------------------------------ */

/*
 * Streaming hash join with right (build) side materialized once.
 *
 * Lifetime contract:
 *   - Build side (r_cols, jht) is owned by JoinNode, allocated during BUILD
 *     phase, freed in join_free.
 *   - Probe batches are pulled one at a time from left child; one batch's
 *     output may span several next_batch calls.
 *   - Output batches are deep copies.
 *   - For full_join, build_matched bitset persists across probe calls and
 *     is consumed during FINALIZE.
 */
static VecBatch *join_next_batch(VecNode *self) {
    JoinNode *jn = (JoinNode *)self;

    if (jn->state == JSTATE_BUILD) {
        join_build(jn);
        jn->state = (jn->spill || jn->bnl) ? JSTATE_DONE
                  : jn->use_merge ? JSTATE_MERGE : JSTATE_PROBE;
    }

    /* Block-nested-loop terminal fallback (single hot key). */
    if (jn->bnl) return join_bnl_next_batch(jn);

    /* Grace-hash spill driver: pull one partition's sub-join to exhaustion,
       free it, delete its run-files, advance to the next partition. */
    if (jn->spill) {
        for (;;) {
            if (jn->sub_join == NULL) {
                /* Skip partitions that were empty on both sides (no files). */
                while (jn->cur_part < jn->n_parts &&
                       jn->right_parts[jn->cur_part] == NULL)
                    jn->cur_part++;
                if (jn->cur_part >= jn->n_parts) return NULL;
                jn->sub_join = make_partition_join(jn, jn->cur_part);
            }
            VecBatch *out = jn->sub_join->next_batch(jn->sub_join);
            if (out) return out;
            jn->sub_join->free_node(jn->sub_join);
            jn->sub_join = NULL;
            remove(jn->right_parts[jn->cur_part]);
            remove(jn->left_parts[jn->cur_part]);
            jn->cur_part++;
        }
    }

    /* Merge join path: sorted merge */
    while (jn->state == JSTATE_MERGE) {
        VecBatch *result = merge_join_batch(jn);
        if (result) return result;
        /* merge_join_batch returned NULL: left exhausted or both done */
        jn->state = (jn->kind == JOIN_FULL) ? JSTATE_FINALIZE
                                             : JSTATE_DONE;
    }

    /* Hash join probe phase: pull left batches and emit their matches in
       bounded chunks (join_probe_emit resumes mid-chain, so a hot key cannot
       blow up one output batch). Skip batches whose final chunk is empty. */
    while (jn->state == JSTATE_PROBE) {
        if (jn->probe_cur == NULL) {
            VecBatch *pbatch = jn->left->next_batch(jn->left);
            if (!pbatch) {
                jn->state = (jn->kind == JOIN_FULL) ? JSTATE_FINALIZE
                                                     : JSTATE_DONE;
                break;
            }
            join_probe_begin(jn, pbatch);
        }
        VecBatch *result = join_probe_emit(jn);
        if (result) return result;
        /* NULL: this batch drained with an empty final chunk -> reload. */
    }

    while (jn->state == JSTATE_FINALIZE) {
        VecBatch *result = join_finalize(jn);
        if (result) return result;
        jn->state = JSTATE_DONE;
    }

    return NULL;
}

/* ------------------------------------------------------------------ */
/*  Cleanup                                                            */
/* ------------------------------------------------------------------ */

static void join_free(VecNode *self) {
    JoinNode *jn = (JoinNode *)self;
    /* A consumer may stop mid-batch (e.g. head()); free any cached probe state. */
    if (jn->probe_cur) join_probe_drain(jn);
    jn->left->free_node(jn->left);
    jn->right->free_node(jn->right);
    free(jn->keys);
    free(jn->suffix_x);
    free(jn->suffix_y);
    free(jn->lkey_idx);
    free(jn->rkey_idx);
    free(jn->r_non_key_idx);
    free(jn->build_matched);
    vec_mem_acct_free(&jn->mem);
    if (jn->r_cols) {
        for (int c = 0; c < jn->r_ncols; c++)
            vec_array_free(&jn->r_cols[c]);
        free(jn->r_cols);
    }
    if (jn->jht.slots) jht_free(&jn->jht);
    if (jn->merge_l_batch) vec_batch_free(jn->merge_l_batch);
    /* Grace-hash spill teardown: any active sub-join, then remaining run-files. */
    if (jn->sub_join) jn->sub_join->free_node(jn->sub_join);
    if (jn->right_parts) {
        for (int p = 0; p < jn->n_parts; p++)
            if (jn->right_parts[p]) { remove(jn->right_parts[p]); free(jn->right_parts[p]); }
        free(jn->right_parts);
    }
    if (jn->left_parts) {
        for (int p = 0; p < jn->n_parts; p++)
            if (jn->left_parts[p]) { remove(jn->left_parts[p]); free(jn->left_parts[p]); }
        free(jn->left_parts);
    }
    /* Block-nested-loop teardown: active scans, then the consolidated files. */
    if (jn->bnl_rscan) jn->bnl_rscan->free_node(jn->bnl_rscan);
    if (jn->bnl_rpending) vec_batch_free(jn->bnl_rpending);
    if (jn->bnl_pscan) jn->bnl_pscan->free_node(jn->bnl_pscan);
    if (jn->bnl_rpath) { remove(jn->bnl_rpath); free(jn->bnl_rpath); }
    if (jn->bnl_lpath) { remove(jn->bnl_lpath); free(jn->bnl_lpath); }
    free(jn->bnl_pmatched);
    free(jn->bnl_bmatched);
    free(jn->temp_dir);
    vec_schema_free(&jn->base.output_schema);
    free(jn);
}

/* ------------------------------------------------------------------ */
/*  Constructor                                                        */
/* ------------------------------------------------------------------ */

VEC_TWO_CHILDREN_FN(join_children, JoinNode, left, right)
VEC_BUDGET_ACCT_FN(join_set_grant, JoinNode, mem)

/* Key column indices and the right columns the join emits (every non-key
   column; none for semi/anti), read off jn->keys and the right child. */
static void join_bind_keys(JoinNode *jn) {
    const VecSchema *rs = &jn->right->output_schema;
    size_t nk = (size_t)(jn->n_keys > 0 ? jn->n_keys : 1);
    free(jn->lkey_idx);
    free(jn->rkey_idx);
    free(jn->r_non_key_idx);
    jn->lkey_idx = (int *)malloc(nk * sizeof(int));
    jn->rkey_idx = (int *)malloc(nk * sizeof(int));
    jn->r_non_key_idx = NULL;
    jn->r_non_key_count = 0;
    if (!jn->lkey_idx || !jn->rkey_idx) vectra_error("alloc failed for join keys");
    for (int k = 0; k < jn->n_keys; k++) {
        jn->lkey_idx[k] = jn->keys[k].left_col;
        jn->rkey_idx[k] = jn->keys[k].right_col;
    }
    if (jn->kind == JOIN_SEMI || jn->kind == JOIN_ANTI) return;

    jn->r_non_key_idx = (int *)malloc(
        (size_t)(rs->n_cols > 0 ? rs->n_cols : 1) * sizeof(int));
    if (!jn->r_non_key_idx) vectra_error("alloc failed for join columns");
    for (int c = 0; c < rs->n_cols; c++) {
        int is_key = 0;
        for (int k = 0; k < jn->n_keys; k++)
            if (jn->rkey_idx[k] == c) { is_key = 1; break; }
        if (!is_key) jn->r_non_key_idx[jn->r_non_key_count++] = c;
    }
}

static char *join_suffixed(const char *name, const char *suffix) {
    size_t len = strlen(name) + strlen(suffix) + 1;
    char *s = (char *)malloc(len);
    if (!s) vectra_error("alloc failed for join column name");
    snprintf(s, len, "%s%s", name, suffix);
    return s;
}

/* Carry each output column's annotation over from the input column it is
   read from. A full join writes key values of either side into the left key
   column, so that column keeps its annotation only when the right key has
   the same one. */
static void join_inherit_annotations(const JoinNode *jn, VecSchema *s) {
    const VecSchema *ls = &jn->left->output_schema;
    const VecSchema *rs = &jn->right->output_schema;
    for (int i = 0; i < s->n_cols; i++) {
        int side, col;
        join_output_source(jn, i, &side, &col);
        if (side == 0 && jn->kind == JOIN_FULL) {
            int same = 1;
            for (int k = 0; k < jn->n_keys; k++) {
                if (jn->keys[k].left_col != col) continue;
                const char *la = ls->col_annotations
                                     ? ls->col_annotations[col] : NULL;
                const char *ra = rs->col_annotations
                    ? rs->col_annotations[jn->keys[k].right_col] : NULL;
                if (!la || !ra || strcmp(la, ra) != 0) same = 0;
            }
            if (!same) continue;
        }
        vec_schema_inherit_annotation(s, i, side ? rs : ls, col);
    }
}

/* Output schema as the verb names it: the left columns, then the emitted right
   columns. A right name that also names a left column takes suffix_y, and that
   left column suffix_x. */
static VecSchema join_default_schema(const JoinNode *jn) {
    const VecSchema *ls = &jn->left->output_schema;
    const VecSchema *rs = &jn->right->output_schema;
    int n = ls->n_cols + jn->r_non_key_count;
    char **names = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
    VecType *types = (VecType *)malloc((size_t)(n > 0 ? n : 1) * sizeof(VecType));
    if (!names || !types) vectra_error("alloc failed for join schema");

    for (int i = 0; i < ls->n_cols; i++) {
        names[i] = vec_strdup(ls->col_names[i]);
        types[i] = ls->col_types[i];
    }
    for (int j = 0; j < jn->r_non_key_count; j++) {
        int c = jn->r_non_key_idx[j];
        int li = vec_schema_find_col(ls, rs->col_names[c]);
        if (li >= 0) {
            names[ls->n_cols + j] = join_suffixed(rs->col_names[c], jn->suffix_y);
            free(names[li]);
            names[li] = join_suffixed(ls->col_names[li], jn->suffix_x);
        } else {
            names[ls->n_cols + j] = vec_strdup(rs->col_names[c]);
        }
        types[ls->n_cols + j] = rs->col_types[c];
    }

    VecSchema s = vec_schema_create(n, names, types);
    join_inherit_annotations(jn, &s);
    for (int i = 0; i < n; i++) free(names[i]);
    free(names);
    free(types);
    return s;
}

/* A full join writes key values of either side into one output column, so a
   key pair of two numeric types needs one type on both sides: the left input's
   key columns are cast to the type the pair shares (the build side's are
   coerced to it when the build is read). Returns `left` itself when no pair
   differs. */
static VecNode *join_cast_left_keys(VecNode *left, const VecNode *right,
                                    int n_keys, const JoinKey *keys) {
    const VecSchema *ls = &left->output_schema;
    const VecSchema *rs = &right->output_schema;
    int n = ls->n_cols, any = 0;
    VecType *to = (VecType *)malloc((size_t)(n > 0 ? n : 1) * sizeof(VecType));
    if (!to) vectra_error("alloc failed for join key types");
    for (int c = 0; c < n; c++) to[c] = ls->col_types[c];
    for (int k = 0; k < n_keys; k++) {
        VecType lt = ls->col_types[keys[k].left_col];
        VecType rt = rs->col_types[keys[k].right_col];
        if (lt == rt || lt == VEC_STRING || rt == VEC_STRING) continue;
        VecType common = vec_common_type(lt, rt);
        if (common != lt) { to[keys[k].left_col] = common; any = 1; }
    }
    if (!any) { free(to); return left; }

    ProjEntry *entries = (ProjEntry *)calloc((size_t)n, sizeof(ProjEntry));
    if (!entries) vectra_error("alloc failed for join key cast");
    for (int c = 0; c < n; c++) {
        entries[c].output_name = vec_strdup(ls->col_names[c]);
        if (to[c] == ls->col_types[c]) continue;
        VecExpr *ref = vec_expr_alloc(EXPR_COL_REF);
        ref->col_name = vec_strdup(ls->col_names[c]);
        ref->result_type = ls->col_types[c];
        VecExpr *cast = vec_expr_alloc(EXPR_CAST);
        cast->operand = ref;
        cast->cast_to = to[c];
        cast->result_type = to[c];
        entries[c].expr = cast;
    }
    free(to);
    return (VecNode *)project_node_create(left, n, entries);
}

JoinNode *join_node_create(VecNode *left, VecNode *right,
                           JoinKind kind, int n_keys, JoinKey *keys,
                           const char *suffix_x, const char *suffix_y,
                           int64_t mem_budget, const char *temp_dir) {
    /* Several spill-path locals (common[16], rkey[16], lkey[16], ckeys[16]) and
       the probe-key coercion loop are fixed at 16; a join on more keys would
       overrun them. Reject up front rather than corrupt the stack. */
    if (n_keys > 16)
        vectra_error("join supports at most 16 key columns (got %d)", n_keys);
    if (kind == JOIN_FULL) left = join_cast_left_keys(left, right, n_keys, keys);
    JoinNode *jn = (JoinNode *)calloc(1, sizeof(JoinNode));
    if (!jn) vectra_error("alloc failed for JoinNode");
    jn->left = left;
    jn->right = right;
    jn->kind = kind;
    jn->n_keys = n_keys;
    jn->na_matches = 1;   /* dplyr default; the bridge overrides from R */
    jn->keys = keys;
    jn->mem_budget = mem_budget;
    jn->mem = vec_mem_acct(NULL, mem_budget);
    if (temp_dir) {
        jn->temp_dir = (char *)malloc(strlen(temp_dir) + 1);
        strcpy(jn->temp_dir, temp_dir);
    }
    size_t sx_len = strlen(suffix_x);
    jn->suffix_x = (char *)malloc(sx_len + 1);
    memcpy(jn->suffix_x, suffix_x, sx_len + 1);
    size_t sy_len = strlen(suffix_y);
    jn->suffix_y = (char *)malloc(sy_len + 1);
    memcpy(jn->suffix_y, suffix_y, sy_len + 1);
    jn->state = JSTATE_BUILD;
    jn->merge_r_sub = -1;   /* -1 = not in an M:N cross product (0 is valid) */

    const VecSchema *ls = &left->output_schema;
    const VecSchema *rs = &right->output_schema;

    /* Verify key types are compatible (allow numeric coercion) */
    static const char *kind_names[] = {
        "inner_join", "left_join", "full_join", "semi_join", "anti_join"
    };
    for (int k = 0; k < n_keys; k++) {
        VecType lt = ls->col_types[keys[k].left_col];
        VecType rt = rs->col_types[keys[k].right_col];
        if (lt != rt) {
            /* String vs non-string is an error */
            if (lt == VEC_STRING || rt == VEC_STRING)
                vectra_error("%s key type mismatch: x.%s (%s) vs y.%s (%s)",
                             kind_names[kind],
                             ls->col_names[keys[k].left_col],
                             vec_type_name(lt),
                             rs->col_names[keys[k].right_col],
                             vec_type_name(rt));
            /* Numeric types (bool/int64/double) are compatible —
               coercion happens in join_build */
        }
    }

    join_bind_keys(jn);
    jn->base.output_schema = join_default_schema(jn);

    jn->base.next_batch = join_next_batch;
    jn->base.kind = "JoinNode";
    jn->base.children = join_children;
    vec_node_set_budgeted(&jn->base, jn->mem_budget, join_set_grant);
    jn->base.free_node = join_free;

    return jn;
}

/* ------------------------------------------------------------------ */
/*  Re-binding after the children's schemas change                     */
/* ------------------------------------------------------------------ */

int join_node_unstarted(const JoinNode *jn) {
    return jn->state == JSTATE_BUILD;
}

void join_output_source(const JoinNode *jn, int out_col, int *side, int *col) {
    int ln = jn->left->output_schema.n_cols;
    if (out_col < ln) {
        *side = 0;
        *col = out_col;
    } else {
        *side = 1;
        *col = jn->r_non_key_idx[out_col - ln];
    }
}

struct JoinBinding {
    int    n_keys;
    char **lkeys;     /* key column names in the left child */
    char **rkeys;     /* key column names in the right child */
    int    n_out;
    int   *side;      /* per output column: 0 = left, 1 = right */
    char **src;       /* its name in that child */
    char **name;      /* its name in the join's output */
};

JoinBinding *join_binding_capture(const JoinNode *jn) {
    const VecSchema *ls = &jn->left->output_schema;
    const VecSchema *rs = &jn->right->output_schema;
    const VecSchema *os = &jn->base.output_schema;
    JoinBinding *b = (JoinBinding *)calloc(1, sizeof(JoinBinding));
    if (!b) vectra_error("alloc failed for join binding");
    size_t nk = (size_t)(jn->n_keys > 0 ? jn->n_keys : 1);
    size_t no = (size_t)(os->n_cols > 0 ? os->n_cols : 1);
    b->n_keys = jn->n_keys;
    b->lkeys = (char **)calloc(nk, sizeof(char *));
    b->rkeys = (char **)calloc(nk, sizeof(char *));
    b->n_out = os->n_cols;
    b->side = (int *)calloc(no, sizeof(int));
    b->src  = (char **)calloc(no, sizeof(char *));
    b->name = (char **)calloc(no, sizeof(char *));
    if (!b->lkeys || !b->rkeys || !b->side || !b->src || !b->name)
        vectra_error("alloc failed for join binding");
    for (int k = 0; k < jn->n_keys; k++) {
        b->lkeys[k] = vec_strdup(ls->col_names[jn->keys[k].left_col]);
        b->rkeys[k] = vec_strdup(rs->col_names[jn->keys[k].right_col]);
    }
    for (int i = 0; i < os->n_cols; i++) {
        int col;
        join_output_source(jn, i, &b->side[i], &col);
        b->src[i] = vec_strdup((b->side[i] ? rs : ls)->col_names[col]);
        b->name[i] = vec_strdup(os->col_names[i]);
    }
    return b;
}

static void join_binding_free(JoinBinding *b) {
    for (int k = 0; k < b->n_keys; k++) {
        free(b->lkeys[k]);
        free(b->rkeys[k]);
    }
    for (int i = 0; i < b->n_out; i++) {
        free(b->src[i]);
        free(b->name[i]);
    }
    free(b->lkeys);
    free(b->rkeys);
    free(b->side);
    free(b->src);
    free(b->name);
    free(b);
}

/* Output name recorded for column `src` of child `side`. */
static const char *join_binding_name(const JoinBinding *b, int side,
                                     const char *src) {
    for (int i = 0; i < b->n_out; i++)
        if (b->side[i] == side && strcmp(b->src[i], src) == 0)
            return b->name[i];
    return src;
}

void join_binding_apply(JoinNode *jn, JoinBinding *b) {
    const VecSchema *ls = &jn->left->output_schema;
    const VecSchema *rs = &jn->right->output_schema;
    for (int k = 0; k < jn->n_keys; k++) {
        int lc = vec_schema_find_col(ls, b->lkeys[k]);
        int rc = vec_schema_find_col(rs, b->rkeys[k]);
        if (lc < 0 || rc < 0) {
            join_binding_free(b);
            vectra_error("join key column missing from its input");
        }
        jn->keys[k].left_col = lc;
        jn->keys[k].right_col = rc;
    }
    join_bind_keys(jn);

    int n = ls->n_cols + jn->r_non_key_count;
    char **names = (char **)malloc((size_t)(n > 0 ? n : 1) * sizeof(char *));
    VecType *types = (VecType *)malloc((size_t)(n > 0 ? n : 1) * sizeof(VecType));
    if (!names || !types) vectra_error("alloc failed for join schema");
    for (int i = 0; i < n; i++) {
        int side, col;
        join_output_source(jn, i, &side, &col);
        const VecSchema *cs = side ? rs : ls;
        names[i] = (char *)join_binding_name(b, side, cs->col_names[col]);
        types[i] = cs->col_types[col];
    }
    VecSchema s = vec_schema_create(n, names, types);
    join_inherit_annotations(jn, &s);
    vec_schema_free(&jn->base.output_schema);
    jn->base.output_schema = s;
    free(names);
    free(types);
    join_binding_free(b);
}
