#include "csv_write.h"
#include "array.h"
#include "batch.h"
#include "error.h"
#include "coerce.h"
#include "csv_scan.h"
#include "civil_time.h"
#include <stdlib.h>
#include <string.h>
#include <inttypes.h>

/* Write a CSV-quoted string to file. Wraps in double quotes, escaping
   internal double quotes by doubling them. */
static void csv_write_quoted(FILE *fp, const char *s, int64_t len) {
    fputc('"', fp);
    for (int64_t i = 0; i < len; i++) {
        if (s[i] == '"') fputc('"', fp);
        fputc(s[i], fp);
    }
    fputc('"', fp);
}

/* Does the string need quoting? It does when it contains a comma, a quote, a
   newline or CR, or when tbl_csv() would read the bare text as missing. */
static int csv_needs_quote(const char *s, int64_t len) {
    if (csv_is_na_text(s, len)) return 1;
    for (int64_t i = 0; i < len; i++) {
        char c = s[i];
        if (c == ',' || c == '"' || c == '\n' || c == '\r')
            return 1;
    }
    return 0;
}

/* How a column's values are written: by type, or as ISO 8601 text when the
   column has a date class. */
typedef enum { CSV_PLAIN, CSV_DATE, CSV_DATETIME } CsvForm;

static CsvForm csv_form(const VecSchema *schema, int c) {
    const char *ann = schema->col_annotations ? schema->col_annotations[c] : NULL;
    if (!ann || schema->col_types[c] == VEC_STRING) return CSV_PLAIN;
    if (strcmp(ann, "Date") == 0) return CSV_DATE;
    if (strncmp(ann, "POSIXct", 7) == 0) return CSV_DATETIME;
    return CSV_PLAIN;
}

/* Largest day number written as a date, in either direction from 1970: about
   2.7 million years. */
#define CSV_MAX_DAYS 1e9

/* YYYY-MM-DD for a day number, YYYY-MM-DDTHH:MM:SS[.ffffff]Z for epoch
   seconds. A value that is no point in time (NaN, infinite) is NA. */
static void csv_write_time(FILE *fp, double v, CsvForm form) {
    int y, mo, d;
    double limit = form == CSV_DATE ? CSV_MAX_DAYS : CSV_MAX_DAYS * 86400.0;
    if (!(fabs(v) <= limit)) { fputs("NA", fp); return; }
    if (form == CSV_DATE) {
        civil_from_days((int64_t)floor(v), &y, &mo, &d);
        fprintf(fp, "%04d-%02d-%02d", y, mo, d);
        return;
    }
    double whole = floor(v);
    int64_t us = (int64_t)floor((v - whole) * 1e6 + 0.5);
    if (us == 1000000) { whole += 1.0; us = 0; }
    int h, mi, s;
    civil_from_secs(whole, &y, &mo, &d, &h, &mi, &s);
    fprintf(fp, "%04d-%02d-%02dT%02d:%02d:%02d", y, mo, d, h, mi, s);
    if (us > 0) {
        int width = 6;
        while (us % 10 == 0) { us /= 10; width--; }
        fprintf(fp, ".%0*d", width, (int)us);
    }
    fputc('Z', fp);
}

/* Write one cell value for a column at a given physical row index. */
static void csv_write_cell(FILE *fp, const VecArray *col, int64_t row,
                           CsvForm form) {
    if (!vec_array_is_valid(col, row)) {
        fputs("NA", fp);
        return;
    }
    if (form != CSV_PLAIN) {
        csv_write_time(fp, col->type == VEC_DOUBLE
                               ? col->buf.dbl[row]
                               : (double)vec_array_get_int(col, row), form);
        return;
    }

    switch (col->type) {
    case VEC_INT64:
        fprintf(fp, "%" PRId64, col->buf.i64[row]);
        break;
    case VEC_INT8:
        fprintf(fp, "%d", (int)col->buf.i8[row]);
        break;
    case VEC_INT16:
        fprintf(fp, "%d", (int)col->buf.i16[row]);
        break;
    case VEC_INT32:
        fprintf(fp, "%" PRId32, col->buf.i32[row]);
        break;
    case VEC_DOUBLE: {
        /* Enough digits to read the same double back */
        char buf[32];
        vec_format_double(buf, sizeof(buf), col->buf.dbl[row], 17);
        fputs(buf, fp);
        break;
    }
    case VEC_BOOL:
        fputs(col->buf.bln[row] ? "TRUE" : "FALSE", fp);
        break;
    case VEC_STRING: {
        int64_t s = col->buf.str.offsets[row];
        int64_t e = col->buf.str.offsets[row + 1];
        int64_t len = e - s;
        const char *data = col->buf.str.data + s;
        if (csv_needs_quote(data, len))
            csv_write_quoted(fp, data, len);
        else
            fwrite(data, 1, (size_t)len, fp);
        break;
    }
    }
}

void csv_write_node(VecNode *node, const char *path) {
    FILE *fp = fopen(path, "wb");
    if (!fp)
        vectra_error("cannot open file for writing: %s", path);

    int n_cols = node->output_schema.n_cols;

    /* Write header */
    for (int c = 0; c < n_cols; c++) {
        if (c > 0) fputc(',', fp);
        const char *name = node->output_schema.col_names[c];
        int64_t nlen = (int64_t)strlen(name);
        if (csv_needs_quote(name, nlen))
            csv_write_quoted(fp, name, nlen);
        else
            fputs(name, fp);
    }
    fputc('\n', fp);

    CsvForm *forms = (CsvForm *)malloc((size_t)(n_cols > 0 ? n_cols : 1) *
                                       sizeof(CsvForm));
    if (!forms) { fclose(fp); vectra_error("alloc failed for CSV columns"); }
    for (int c = 0; c < n_cols; c++)
        forms[c] = csv_form(&node->output_schema, c);

    /* Stream batches */
    VecBatch *batch;
    while ((batch = node->next_batch(node)) != NULL) {
        int64_t n_logical = vec_batch_logical_rows(batch);
        for (int64_t li = 0; li < n_logical; li++) {
            int64_t pi = vec_batch_physical_row(batch, li);
            for (int c = 0; c < n_cols; c++) {
                if (c > 0) fputc(',', fp);
                csv_write_cell(fp, &batch->columns[c], pi, forms[c]);
            }
            fputc('\n', fp);
        }
        vec_batch_free(batch);
    }

    free(forms);
    fclose(fp);
}
