#include "concat.h"
#include "plan_budget.h"
#include "coerce.h"
#include "schema.h"
#include "array.h"
#include "batch.h"
#include "error.h"
#include <stdlib.h>
#include <string.h>

/* 1 when the batch carries exactly the output columns, in order. */
static int concat_batch_aligned(const VecSchema *out, const VecBatch *batch) {
    if (batch->n_cols != out->n_cols) return 0;
    for (int c = 0; c < out->n_cols; c++)
        if (!batch->col_names[c] ||
            strcmp(batch->col_names[c], out->col_names[c]) != 0)
            return 0;
    return 1;
}

/* Reduce a child's batch to the output columns, found by name: a child keeps a
   column the output dropped when a filter of its own still reads it. */
static void concat_select_columns(const VecSchema *out, VecBatch *batch) {
    int n = out->n_cols;
    VecArray *cols = (VecArray *)calloc((size_t)(n > 0 ? n : 1), sizeof(VecArray));
    char **names = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
    uint8_t *taken = (uint8_t *)calloc((size_t)(batch->n_cols > 0 ? batch->n_cols : 1), 1);
    if (!cols || !names || !taken) vectra_error("alloc failed in concat");
    for (int c = 0; c < n; c++) {
        int found = -1;
        for (int j = 0; j < batch->n_cols; j++)
            if (!taken[j] && batch->col_names[j] &&
                strcmp(batch->col_names[j], out->col_names[c]) == 0) {
                found = j;
                break;
            }
        if (found < 0) {
            free(cols); free(names); free(taken);
            vec_batch_free(batch);
            vectra_error("bind_rows: column not found: %s", out->col_names[c]);
        }
        cols[c] = batch->columns[found];
        names[c] = batch->col_names[found];
        taken[found] = 1;
    }
    for (int j = 0; j < batch->n_cols; j++) {
        if (taken[j]) continue;
        vec_array_free(&batch->columns[j]);
        free(batch->col_names[j]);
    }
    free(taken);
    free(batch->columns);
    free(batch->col_names);
    batch->columns = cols;
    batch->col_names = names;
    batch->n_cols = n;
}

static VecBatch *concat_next_batch(VecNode *self) {
    ConcatNode *cn = (ConcatNode *)self;

    while (cn->current < cn->n_children) {
        VecBatch *batch = cn->children[cn->current]->next_batch(
            cn->children[cn->current]);
        if (batch) {
            const VecSchema *out = &cn->base.output_schema;
            if (!concat_batch_aligned(out, batch))
                concat_select_columns(out, batch);
            for (int c = 0; c < out->n_cols; c++) {
                if (batch->columns[c].type != out->col_types[c]) {
                    VecArray *coerced = vec_coerce(&batch->columns[c],
                                                    out->col_types[c]);
                    vec_array_free(&batch->columns[c]);
                    batch->columns[c] = *coerced;
                    free(coerced);
                }
            }
            return batch;
        }
        cn->current++;
    }
    return NULL;
}

void concat_bind_schema(ConcatNode *cn) {
    const VecSchema *first = &cn->children[0]->output_schema;
    int cap = first->n_cols > 0 ? first->n_cols : 1;
    char **names = (char **)malloc((size_t)cap * sizeof(char *));
    VecType *types = (VecType *)malloc((size_t)cap * sizeof(VecType));
    int *src = (int *)malloc((size_t)cap * sizeof(int));
    if (!names || !types || !src) vectra_error("alloc failed for concat schema");
    int n = 0;
    for (int c = 0; c < first->n_cols; c++) {
        VecType t = first->col_types[c];
        int everywhere = 1;
        for (int i = 1; i < cn->n_children && everywhere; i++) {
            const VecSchema *cs = &cn->children[i]->output_schema;
            int j = vec_schema_find_col(cs, first->col_names[c]);
            if (j < 0) everywhere = 0;
            else if (cs->col_types[j] != t) t = vec_common_type(t, cs->col_types[j]);
        }
        if (!everywhere) continue;
        names[n] = first->col_names[c];
        types[n] = t;
        src[n] = c;
        n++;
    }
    VecSchema s = vec_schema_create(n, names, types);
    for (int c = 0; c < n; c++) {
        const char *ann = first->col_annotations
                              ? first->col_annotations[src[c]] : NULL;
        if (!ann) continue;
        /* A factor annotation lists the levels its column's values are drawn
           from. It holds for the combined column only when every input has
           the same levels; otherwise the column stays a string column. */
        int holds = 1;
        if (strncmp(ann, "factor", 6) == 0) {
            for (int i = 1; i < cn->n_children && holds; i++) {
                const VecSchema *cs = &cn->children[i]->output_schema;
                int j = vec_schema_find_col(cs, first->col_names[src[c]]);
                const char *other = (j >= 0 && cs->col_annotations)
                                        ? cs->col_annotations[j] : NULL;
                if (!other || strcmp(other, ann) != 0) holds = 0;
            }
        }
        if (holds) s.col_annotations[c] = vec_strdup(ann);
    }
    free(names);
    free(types);
    free(src);
    vec_schema_free(&cn->base.output_schema);
    cn->base.output_schema = s;
}

/* Concatenation emits every child in turn, so the counts add - but only while
   no child has been drained yet, and only if every child can be counted. */
static int64_t concat_static_rows(const VecNode *self) {
    const ConcatNode *cn = (const ConcatNode *)self;
    if (cn->current != 0) return -1;
    int64_t total = 0;
    for (int i = 0; i < cn->n_children; i++) {
        int64_t n = vec_node_static_rows(cn->children[i]);
        if (n < 0) return -1;
        total += n;
    }
    return total;
}

static void concat_free(VecNode *self) {
    ConcatNode *cn = (ConcatNode *)self;
    for (int i = 0; i < cn->n_children; i++)
        cn->children[i]->free_node(cn->children[i]);
    free(cn->children);
    vec_schema_free(&cn->base.output_schema);
    free(cn);
}

static int concat_children(VecNode *self, VecNode **out, int cap) {
    ConcatNode *cn = (ConcatNode *)self;
    for (int i = 0; i < cn->n_children && i < cap; i++)
        out[i] = cn->children[i];
    return cn->n_children;
}

ConcatNode *concat_node_create(int n_children, VecNode **children) {
    if (n_children < 1) vectra_error("concat requires at least one child");

    ConcatNode *cn = (ConcatNode *)calloc(1, sizeof(ConcatNode));
    if (!cn) vectra_error("alloc failed for ConcatNode");
    cn->n_children = n_children;
    cn->children = children;
    cn->current = 0;

    concat_bind_schema(cn);
    cn->base.next_batch = concat_next_batch;
    cn->base.free_node = concat_free;
    cn->base.static_rows = concat_static_rows;
    cn->base.kind = "ConcatNode";
    cn->base.children = concat_children;

    return cn;
}
