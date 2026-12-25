#include "schema.h"
#include "error.h"
#include <stdlib.h>
#include <string.h>

char *vec_strdup(const char *s) {
    if (!s) return NULL;
    size_t n = strlen(s) + 1;
    char *d = (char *)malloc(n);
    if (!d) vectra_error("failed to allocate string copy");
    memcpy(d, s, n);
    return d;
}

VecSchema vec_schema_create(int n_cols, char **col_names, VecType *col_types) {
    VecSchema s;
    s.n_cols = n_cols;
    s.col_names = (char **)calloc((size_t)n_cols, sizeof(char *));
    s.col_types = (VecType *)calloc((size_t)n_cols, sizeof(VecType));
    s.col_annotations = (char **)calloc((size_t)n_cols, sizeof(char *));
    if ((!s.col_names || !s.col_types || !s.col_annotations) && n_cols > 0)
        vectra_error("failed to allocate schema");
    for (int i = 0; i < n_cols; i++) {
        s.col_names[i] = (char *)malloc(strlen(col_names[i]) + 1);
        if (!s.col_names[i]) vectra_error("failed to allocate schema column name");
        strcpy(s.col_names[i], col_names[i]);
        s.col_types[i] = col_types[i];
        /* col_annotations[i] stays NULL */
    }
    return s;
}

void vec_schema_free(VecSchema *schema) {
    if (!schema) return;
    for (int i = 0; i < schema->n_cols; i++) {
        free(schema->col_names[i]);
        free(schema->col_annotations[i]);
    }
    free(schema->col_names);
    free(schema->col_types);
    free(schema->col_annotations);
    schema->n_cols = 0;
    schema->col_names = NULL;
    schema->col_types = NULL;
    schema->col_annotations = NULL;
}

/* Duplicate one column's annotation into dst[i] (NULL stays NULL). */
static void schema_copy_annotation(char **dst, int i,
                                   char *const *src_annotations, int src_i) {
    if (!src_annotations || !src_annotations[src_i]) return;
    size_t len = strlen(src_annotations[src_i]) + 1;
    dst[i] = (char *)malloc(len);
    if (!dst[i]) vectra_error("failed to allocate schema column annotation");
    memcpy(dst[i], src_annotations[src_i], len);
}

void vec_schema_inherit_annotation(VecSchema *dst, int dst_i,
                                   const VecSchema *src, int src_i) {
    if (!dst->col_annotations) return;
    free(dst->col_annotations[dst_i]);
    dst->col_annotations[dst_i] = NULL;
    schema_copy_annotation(dst->col_annotations, dst_i,
                           src->col_annotations, src_i);
}

VecSchema vec_schema_copy(const VecSchema *src) {
    VecSchema s = vec_schema_create(src->n_cols, src->col_names, src->col_types);
    for (int i = 0; i < src->n_cols; i++)
        schema_copy_annotation(s.col_annotations, i, src->col_annotations, i);
    return s;
}

/* A schema of n columns with no names, types or annotations set yet. */
static VecSchema schema_alloc(int n) {
    VecSchema s;
    s.n_cols          = n;
    s.col_names       = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
    s.col_types       = (VecType *)calloc((size_t)(n > 0 ? n : 1), sizeof(VecType));
    s.col_annotations = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
    if (!s.col_names || !s.col_types || !s.col_annotations) {
        free(s.col_names); free(s.col_types); free(s.col_annotations);
        vectra_error("failed to allocate schema");
    }
    return s;
}

/* Fill column i of s from column si of src, under `name` with `suffix`
   appended (suffix may be NULL). */
static void schema_put(VecSchema *s, int i, const VecSchema *src, int si,
                       const char *name, const char *suffix) {
    size_t nlen = strlen(name), slen = suffix ? strlen(suffix) : 0;
    s->col_names[i] = (char *)malloc(nlen + slen + 1);
    if (!s->col_names[i]) {
        vec_schema_free(s);
        vectra_error("failed to allocate schema column name");
    }
    memcpy(s->col_names[i], name, nlen);
    if (slen) memcpy(s->col_names[i] + nlen, suffix, slen);
    s->col_names[i][nlen + slen] = '\0';
    s->col_types[i] = src->col_types[si];
    schema_copy_annotation(s->col_annotations, i, src->col_annotations, si);
}

VecSchema vec_schema_concat(const VecSchema *a, const VecSchema *b) {
    if (!a || !b) vectra_error("vec_schema_concat: NULL schema");

    /* Column names are the identity of a column to every verb, so a
       collision is an error rather than something to disambiguate. */
    for (int j = 0; j < b->n_cols; j++) {
        if (vec_schema_find_col(a, b->col_names[j]) >= 0)
            vectra_error("column '%s' already exists", b->col_names[j]);
    }
    for (int j = 1; j < b->n_cols; j++) {
        for (int k = 0; k < j; k++) {
            if (strcmp(b->col_names[j], b->col_names[k]) == 0)
                vectra_error("duplicate column name '%s'", b->col_names[j]);
        }
    }

    VecSchema s = schema_alloc(a->n_cols + b->n_cols);
    for (int i = 0; i < a->n_cols; i++)
        schema_put(&s, i, a, i, a->col_names[i], NULL);
    for (int j = 0; j < b->n_cols; j++)
        schema_put(&s, a->n_cols + j, b, j, b->col_names[j], NULL);
    return s;
}

VecSchema vec_schema_concat_suffixed(const VecSchema *a, const VecSchema *b,
                                     const char *suffix_b) {
    VecSchema s = schema_alloc(a->n_cols + b->n_cols);
    for (int i = 0; i < a->n_cols; i++)
        schema_put(&s, i, a, i, a->col_names[i], NULL);
    for (int j = 0; j < b->n_cols; j++) {
        int collides = vec_schema_find_col(a, b->col_names[j]) >= 0;
        schema_put(&s, a->n_cols + j, b, j, b->col_names[j],
                   collides ? suffix_b : NULL);
    }
    return s;
}

void vec_schema_append_col(VecSchema *s, const char *name, VecType type) {
    size_t n = (size_t)s->n_cols + 1;
    char   **names = (char **)realloc(s->col_names, n * sizeof(char *));
    if (names) s->col_names = names;
    VecType *types = (VecType *)realloc(s->col_types, n * sizeof(VecType));
    if (types) s->col_types = types;
    char   **anns  = (char **)realloc(s->col_annotations, n * sizeof(char *));
    if (anns) s->col_annotations = anns;
    if (!names || !types || !anns)
        vectra_error("failed to allocate schema");
    s->col_names[n - 1]       = vec_strdup(name);
    s->col_types[n - 1]       = type;
    s->col_annotations[n - 1] = NULL;
    s->n_cols = (int)n;
}

int vec_annotation_is_factor(const char *ann) {
    return ann && strncmp(ann, "factor", 6) == 0;
}

const char *vec_factor_next_level(const char **pos, int64_t *len) {
    const char *p = *pos + strcspn(*pos, "|");
    if (*p != '|') return NULL;
    p++;
    *len = (int64_t)strcspn(p, "|");
    *pos = p + *len;
    return p;
}

typedef struct {
    char   *label;
    int64_t pos;
} LevelEntry;

static int level_entry_cmp(const void *a, const void *b) {
    return strcmp(((const LevelEntry *)a)->label, ((const LevelEntry *)b)->label);
}

static VecLevelTable level_table_alloc(int64_t n) {
    VecLevelTable t;
    t.label = (char **)calloc((size_t)(n + 1), sizeof(char *));
    t.pos   = (int64_t *)malloc((size_t)(n + 1) * sizeof(int64_t));
    t.n     = n;
    if (!t.label || !t.pos) vectra_error("alloc failed for factor levels");
    return t;
}

VecLevelTable vec_level_table(const char *ann) {
    VecLevelTable t = { NULL, NULL, 0 };
    if (!vec_annotation_is_factor(ann)) return t;

    int64_t n = 0, len;
    const char *lev, *at = ann;
    while (vec_factor_next_level(&at, &len)) n++;
    LevelEntry *ent = (LevelEntry *)malloc((size_t)(n + 1) * sizeof(LevelEntry));
    if (!ent) vectra_error("alloc failed for factor levels");
    at = ann;
    for (int64_t i = 0; (lev = vec_factor_next_level(&at, &len)) != NULL; i++) {
        ent[i].label = (char *)malloc((size_t)len + 1);
        if (!ent[i].label) vectra_error("alloc failed for factor levels");
        memcpy(ent[i].label, lev, (size_t)len);
        ent[i].label[len] = '\0';
        ent[i].pos = i + 1;
    }
    qsort(ent, (size_t)n, sizeof(LevelEntry), level_entry_cmp);
    t = level_table_alloc(n);
    for (int64_t i = 0; i < n; i++) {
        t.label[i] = ent[i].label;
        t.pos[i]   = ent[i].pos;
    }
    free(ent);
    return t;
}

VecLevelTable vec_level_table_copy(const VecLevelTable *t) {
    if (!t->label) return *t;
    VecLevelTable out = level_table_alloc(t->n);
    for (int64_t i = 0; i < t->n; i++) {
        out.label[i] = vec_strdup(t->label[i]);
        out.pos[i]   = t->pos[i];
    }
    return out;
}

void vec_level_table_free(VecLevelTable *t) {
    if (t->label)
        for (int64_t i = 0; i < t->n; i++) free(t->label[i]);
    free(t->label);
    free(t->pos);
    t->label = NULL;
    t->pos = NULL;
    t->n = 0;
}

int64_t vec_level_rank(const VecLevelTable *t, const char *s, int64_t len) {
    int64_t lo = 0, hi = t->n;
    while (lo < hi) {
        int64_t mid = lo + (hi - lo) / 2;
        const char *lev = t->label[mid];
        int64_t llen = (int64_t)strlen(lev);
        int64_t m = len < llen ? len : llen;
        int cmp = m > 0 ? memcmp(s, lev, (size_t)m) : 0;
        if (cmp == 0) cmp = (len > llen) - (len < llen);
        if (cmp == 0) return t->pos[mid];
        if (cmp < 0) hi = mid; else lo = mid + 1;
    }
    return 0;
}

int vec_schema_find_col(const VecSchema *schema, const char *name) {
    for (int i = 0; i < schema->n_cols; i++) {
        if (strcmp(schema->col_names[i], name) == 0)
            return i;
    }
    return -1;
}
