#ifndef VECTRA_SCHEMA_H
#define VECTRA_SCHEMA_H

#include "types.h"

/* Heap copy of a string (NULL stays NULL); raises on allocation failure. */
char *vec_strdup(const char *s);

/* Create a schema (deep copies names) */
VecSchema vec_schema_create(int n_cols, char **col_names, VecType *col_types);

/* Free schema internals */
void vec_schema_free(VecSchema *schema);

/* Deep copy a schema */
VecSchema vec_schema_copy(const VecSchema *src);

/* Give dst's column dst_i the annotation of src's column src_i (the R class
   a column is restored to on collect), replacing the one it had. A column
   that passes through a node unchanged keeps its class this way. */
void vec_schema_inherit_annotation(VecSchema *dst, int dst_i,
                                   const VecSchema *src, int src_i);

/* 1 when an annotation marks a factor ("factor|lev1|lev2|..."). */
int vec_annotation_is_factor(const char *ann);

/* Step through the levels of a factor annotation: *pos starts at the
   annotation itself. Returns the next level (not NUL-terminated, length in
   *len) and moves *pos past it, or NULL after the last one. */
const char *vec_factor_next_level(const char **pos, int64_t *len);

/* The levels of a factor, looked up by label: label[] in byte order, pos[i] the
   1-based position of label[i] in the level list, which is the order R sorts a
   factor by. label is NULL for a column that is no factor. */
typedef struct {
    char   **label;
    int64_t *pos;
    int64_t  n;
} VecLevelTable;

/* Table of a column's annotation. */
VecLevelTable vec_level_table(const char *ann);
VecLevelTable vec_level_table_copy(const VecLevelTable *t);
void vec_level_table_free(VecLevelTable *t);

/* Position of a string among the levels, or 0 when it is none of them. */
int64_t vec_level_rank(const VecLevelTable *t, const char *s, int64_t len);

/* Find column index by name, returns -1 if not found */
int vec_schema_find_col(const VecSchema *schema, const char *name);

/* Deep copy of a's columns followed by b's. Raises a vectra_error if a name
   in b collides with one in a or with another name in b -- column names are
   how every verb identifies a column, so a collision is an error rather
   than something to disambiguate. */
VecSchema vec_schema_concat(const VecSchema *a, const VecSchema *b);

/* Deep copy of a's columns followed by b's, annotations kept: the output of a
   join that emits every column of both sides. A b column whose name is also a
   column of a has suffix_b appended to its name (NULL appends nothing). */
VecSchema vec_schema_concat_suffixed(const VecSchema *a, const VecSchema *b,
                                     const char *suffix_b);

/* Append one column without annotation (a value the node computes). */
void vec_schema_append_col(VecSchema *s, const char *name, VecType type);

#endif /* VECTRA_SCHEMA_H */
