#ifndef VECTRA_CONCAT_H
#define VECTRA_CONCAT_H

#include "types.h"

typedef struct {
    VecNode    base;
    int        n_children;
    VecNode  **children;
    int        current;     /* index of current child being drained */
} ConcatNode;

ConcatNode *concat_node_create(int n_children, VecNode **children);

/* Set the output schema from the children as they are now: the columns of the
   first child that every child carries, each at the common type across
   children. Batches are matched to it by column name. */
void concat_bind_schema(ConcatNode *cn);

#endif /* VECTRA_CONCAT_H */
