#ifndef VECTRA_CSV_SCAN_H
#define VECTRA_CSV_SCAN_H

#include "types.h"
#include "byte_reader.h"
#include <string.h>

typedef struct {
    VecNode     base;
    ByteReader *reader;
    int64_t     data_start;    /* byte offset after header line */
    int         n_file_cols;   /* total columns in the CSV */
    VecType    *col_types;     /* inferred type per column */
    char       *col_forms;     /* how a cell is parsed: 0 by type, 'D' ISO date,
                                  'T' ISO date-time */
    int64_t     batch_size;    /* rows per batch */
    char        delim;         /* field separator byte */
    int         exhausted;
    int         coercion_pending; /* a cell failed to match its inferred type */
    int         coercion_warned;  /* one-per-scan coercion warning emitted */
    int         coercion_col;     /* column index of the first such failure */
} CsvScanNode;

/* 1 when a field's text means a missing value: empty, NA, na or Na. Only an
   unquoted field of a character column is read that way, so a string with such
   a text is written in quotes. */
static inline int csv_is_na_text(const char *s, int64_t len) {
    return len == 0 ||
           (len == 2 && (memcmp(s, "NA", 2) == 0 || memcmp(s, "na", 2) == 0 ||
                         memcmp(s, "Na", 2) == 0));
}

/* Create a CSV scan node.
   path:       path to CSV file
   batch_size: rows per batch (default 65536)
   delim:      field separator byte (e.g. ',' or '\t')
   guess_max:  rows to scan for type inference; <= 0 means the whole file
   ov_names, ov_types, ov_classes: columns read as a given type; ov_classes
               holds the column annotation ("Date", "POSIXct|UTC") or NULL */
CsvScanNode *csv_scan_node_create(const char *path, int64_t batch_size,
                                  char delim, int64_t guess_max,
                                  const char *const *ov_names,
                                  const int *ov_types,
                                  const char *const *ov_classes, int n_ov);

#endif /* VECTRA_CSV_SCAN_H */
