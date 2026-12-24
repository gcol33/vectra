#ifndef VECTRA_COERCE_H
#define VECTRA_COERCE_H

#include "types.h"

/* Coerce an array to a target type. Returns a new VecArray (caller frees).
   Supported: bool->int64->double. */
VecArray *vec_coerce(const VecArray *arr, VecType target);

/* Text of a double with `digits` significant digits, spelled as R spells it:
   "NaN", "Inf", "-Inf", and "0" for negative zero. NA is the caller's to handle.
   Returns the length written to buf (32 bytes hold any 17-digit value). */
int vec_format_double(char *buf, size_t size, double v, int digits);

/* Determine common type for binary operation. */
VecType vec_common_type(VecType a, VecType b);

#endif /* VECTRA_COERCE_H */
