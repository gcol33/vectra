#include "csv_scan.h"
#include "byte_reader.h"
#include "array.h"
#include "batch.h"
#include "schema.h"
#include "error.h"
#include "grow.h"
#include "civil_time.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <inttypes.h>
#include <float.h>
#include <math.h>

/* ------------------------------------------------------------------ */
/*  Growable buffer                                                    */
/* ------------------------------------------------------------------ */

typedef struct {
    char   *data;
    int64_t len;
    int64_t cap;
} GBuf;

static void gbuf_init(GBuf *g) {
    g->cap = 256;
    g->data = (char *)malloc((size_t)g->cap);
    if (!g->data) vectra_error("alloc failed for GBuf");
    g->len = 0;
}

static void gbuf_push(GBuf *g, char c) {
    vec_grow_to((void **)&g->data, &g->cap, g->len + 1, sizeof(char), "GBuf");
    g->data[g->len++] = c;
}

static void gbuf_clear(GBuf *g) { g->len = 0; }
static void gbuf_free(GBuf *g) { free(g->data); g->data = NULL; }

/* Null-terminate and return pointer (valid until next push/clear) */
static const char *gbuf_str(GBuf *g) {
    gbuf_push(g, '\0');
    g->len--; /* don't count terminator in logical length */
    return g->data;
}

/* ------------------------------------------------------------------ */
/*  Growable pointer array for fields                                  */
/* ------------------------------------------------------------------ */

/* One field: its unquoted text, and whether it was written in quotes. */
typedef struct {
    char *text;
    int   quoted;
} CsvField;

typedef struct {
    CsvField *items;
    int64_t   n;
    int64_t   cap;
} FieldVec;

static void fv_init(FieldVec *v) {
    v->cap = 32;
    v->items = (CsvField *)malloc((size_t)v->cap * sizeof(CsvField));
    if (!v->items) vectra_error("alloc failed for FieldVec");
    v->n = 0;
}

static void fv_push(FieldVec *v, const char *s, int64_t len, int quoted) {
    vec_grow_to((void **)&v->items, &v->cap, v->n + 1, sizeof(CsvField),
                "FieldVec");
    char *copy = (char *)malloc((size_t)(len + 1));
    if (!copy) vectra_error("alloc failed for field copy");
    memcpy(copy, s, (size_t)len);
    copy[len] = '\0';
    v->items[v->n].text = copy;
    v->items[v->n].quoted = quoted;
    v->n++;
}

static void fv_free_items(FieldVec *v) {
    for (int64_t i = 0; i < v->n; i++) free(v->items[i].text);
    v->n = 0;
}

static void fv_free(FieldVec *v) {
    fv_free_items(v);
    free(v->items);
    v->items = NULL;
}

/* ------------------------------------------------------------------ */
/*  RFC 4180 CSV line parser                                           */
/* ------------------------------------------------------------------ */

/* Read one logical CSV line (handles quoted fields with embedded newlines).
   Preserves raw content including quotes so csv_split_fields can parse them.
   Returns 0 on success, -1 on EOF before any data. */
static int csv_read_line(ByteReader *rd, GBuf *line) {
    gbuf_clear(line);
    int c = rd->getc_fn(rd);
    if (c == -1) return -1;

    int in_quote = 0;
    while (c != -1) {
        if (in_quote) {
            gbuf_push(line, (char)c);
            if (c == '"') {
                int next = rd->getc_fn(rd);
                if (next == '"') {
                    /* Escaped quote — keep both */
                    gbuf_push(line, (char)next);
                } else {
                    /* End of quoted field */
                    in_quote = 0;
                    if (next == -1) break;
                    if (next == '\n') break;
                    if (next == '\r') {
                        int peek = rd->getc_fn(rd);
                        if (peek != '\n' && peek != -1)
                            rd->ungetc_fn(rd, peek);
                        break;
                    }
                    /* Push whatever follows the closing quote */
                    gbuf_push(line, (char)next);
                }
            }
        } else {
            if (c == '"') {
                in_quote = 1;
                gbuf_push(line, (char)c);
            } else if (c == '\n') {
                break;
            } else if (c == '\r') {
                int peek = rd->getc_fn(rd);
                if (peek != '\n' && peek != -1)
                    rd->ungetc_fn(rd, peek);
                break;
            } else {
                gbuf_push(line, (char)c);
            }
        }
        c = rd->getc_fn(rd);
    }
    return 0;
}

/* Split a raw CSV line into fields. Handles quoted fields.
   The line buffer has already resolved embedded newlines in csv_read_line,
   but we still need to handle quoting for the delimiter and quotes within
   fields. delim is the field separator byte (',' for standard CSV). */
static void csv_split_fields(const char *raw, int64_t raw_len,
                              FieldVec *fields, char delim) {
    fv_free_items(fields);
    GBuf field;
    gbuf_init(&field);

    int64_t i = 0;
    while (i <= raw_len) {
        gbuf_clear(&field);
        int quoted = i < raw_len && raw[i] == '"';
        if (quoted) {
            /* Quoted field */
            i++; /* skip opening quote */
            while (i < raw_len) {
                if (raw[i] == '"') {
                    if (i + 1 < raw_len && raw[i + 1] == '"') {
                        gbuf_push(&field, '"');
                        i += 2;
                    } else {
                        i++; /* skip closing quote */
                        break;
                    }
                } else {
                    gbuf_push(&field, raw[i]);
                    i++;
                }
            }
            /* Skip to delimiter or end */
            while (i < raw_len && raw[i] != delim) i++;
        } else {
            /* Unquoted field */
            while (i < raw_len && raw[i] != delim) {
                gbuf_push(&field, raw[i]);
                i++;
            }
        }
        const char *s = gbuf_str(&field);
        fv_push(fields, s, field.len, quoted);
        if (i < raw_len && raw[i] == delim) i++; /* skip delimiter */
        else break;
    }
    gbuf_free(&field);
}

/* ------------------------------------------------------------------ */
/*  Type inference                                                     */
/* ------------------------------------------------------------------ */

static int is_na_field(const char *s) {
    return csv_is_na_text(s, (int64_t)strlen(s));
}

/* In a character column quotes mark a string: "" is the empty string and "NA"
   the text NA, while the bare field is a missing value. */
static int is_na_string(const CsvField *f) {
    return !f->quoted && is_na_field(f->text);
}

static int try_parse_int64(const char *s, int64_t *out) {
    if (s[0] == '\0') return 0;
    char *end;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (errno != 0 || *end != '\0') return 0;
    *out = (int64_t)v;
    return 1;
}

static int try_parse_double(const char *s, double *out) {
    if (s[0] == '\0') return 0;
    char *end;
    errno = 0;
    double v = strtod(s, &end);
    if (errno != 0 || *end != '\0') return 0;
    (void)v;
    *out = v;
    return 1;
}

static int try_parse_bool(const char *s) {
    if (strcmp(s, "TRUE") == 0 || strcmp(s, "true") == 0 ||
        strcmp(s, "FALSE") == 0 || strcmp(s, "false") == 0 ||
        strcmp(s, "True") == 0 || strcmp(s, "False") == 0)
        return 1;
    return 0;
}

/* Infer types by reading up to infer_n rows from current position.
   Seeks back to original position when done. */
static VecType *csv_infer_types(ByteReader *rd, int n_cols, int64_t infer_n,
                                char delim) {
    int64_t start_pos = rd->tell_fn(rd);

    /* Start everything as unknown (use -1 as sentinel) */
    int *state = (int *)calloc((size_t)n_cols, sizeof(int));
    /* state: 0=unknown, 1=int64, 2=double, 3=bool, 4=string */

    GBuf line;
    gbuf_init(&line);
    FieldVec fields;
    fv_init(&fields);

    int64_t rows_read = 0;
    while (rows_read < infer_n && csv_read_line(rd, &line) == 0) {
        csv_split_fields(line.data, line.len, &fields, delim);
        int nc = fields.n < n_cols ? fields.n : n_cols;
        for (int c = 0; c < nc; c++) {
            const char *val = fields.items[c].text;
            if (is_na_field(val)) continue; /* NA doesn't constrain type */

            if (state[c] == 4) continue; /* already string, can't upgrade */

            int64_t iv;
            double dv;
            if (state[c] == 0) {
                /* First non-NA value — try types in order */
                if (try_parse_bool(val))
                    state[c] = 3;
                else if (try_parse_int64(val, &iv))
                    state[c] = 1;
                else if (try_parse_double(val, &dv))
                    state[c] = 2;
                else
                    state[c] = 4;
            } else if (state[c] == 3) {
                /* Was bool — check if still bool */
                if (!try_parse_bool(val))
                    state[c] = 4; /* demote to string */
            } else if (state[c] == 1) {
                /* Was int — check if still int, else try double */
                if (!try_parse_int64(val, &iv)) {
                    if (try_parse_double(val, &dv))
                        state[c] = 2;
                    else
                        state[c] = 4;
                }
            } else if (state[c] == 2) {
                /* Was double — check if still double */
                if (!try_parse_double(val, &dv))
                    state[c] = 4;
            }
        }
        rows_read++;
    }

    gbuf_free(&line);
    fv_free(&fields);

    /* Map states to VecType */
    VecType *types = (VecType *)malloc((size_t)n_cols * sizeof(VecType));
    if (!types) vectra_error("alloc failed for col types");
    for (int c = 0; c < n_cols; c++) {
        switch (state[c]) {
        case 1:  types[c] = VEC_INT64;  break;
        case 2:  types[c] = VEC_DOUBLE; break;
        case 3:  types[c] = VEC_BOOL;   break;
        default: types[c] = VEC_STRING; break; /* 0 (all NA) and 4 */
        }
    }
    free(state);

    rd->seek_fn(rd, start_pos);
    return types;
}

/* ------------------------------------------------------------------ */
/*  Batch reading                                                      */
/* ------------------------------------------------------------------ */

/* Parse a field value into the appropriate column array at row index i.
   Sets validity bits. Returns 1 when a non-NA token failed to parse to the
   inferred column type (the cell is set to NA as documented for guess_max,
   but the caller latches this so the loss is reported once instead of being
   silent); returns 0 for a genuine NA or a successful parse. A `form` of 'D'
   or 'T' reads an ISO 8601 date (as days) or date-time (as UTC seconds). */
static int csv_parse_cell(VecArray *col, int64_t i, const char *val, char form) {
    if (is_na_field(val)) {
        vec_array_set_null(col, i);
        return 0;
    }
    vec_array_set_valid(col, i);

    if (form) {
        int64_t len = (int64_t)strlen(val), days;
        int ok = form == 'D' ? civil_parse_date(val, len, &days)
                             : civil_parse_datetime(val, len, &col->buf.dbl[i]);
        if (!ok) { vec_array_set_null(col, i); return 1; }
        if (form == 'D') col->buf.dbl[i] = (double)days;
        return 0;
    }

    switch (col->type) {
    case VEC_INT64:
    case VEC_INT8:
    case VEC_INT16:
    case VEC_INT32: {
        int64_t v;
        if (try_parse_int64(val, &v)) {
            col->buf.i64[i] = v;
        } else {
            vec_array_set_null(col, i); /* value outside the inferred int type */
            return 1;
        }
        break;
    }
    case VEC_DOUBLE: {
        double v;
        if (try_parse_double(val, &v)) {
            col->buf.dbl[i] = v;
        } else {
            vec_array_set_null(col, i);
            return 1;
        }
        break;
    }
    case VEC_BOOL:
        if (strcmp(val, "TRUE") == 0 || strcmp(val, "true") == 0 ||
            strcmp(val, "True") == 0)
            col->buf.bln[i] = 1;
        else if (strcmp(val, "FALSE") == 0 || strcmp(val, "false") == 0 ||
                 strcmp(val, "False") == 0)
            col->buf.bln[i] = 0;
        else {
            vec_array_set_null(col, i); /* not a bool token past guess_max -> NA */
            return 1;
        }
        break;
    case VEC_STRING:
        /* Strings are accumulated in a second pass — handled by caller */
        break;
    }
    return 0;
}

/* Read up to batch_size rows into a VecBatch. Returns NULL on EOF. */
static VecBatch *csv_read_batch(CsvScanNode *sn) {
    int n_cols = sn->n_file_cols;
    int64_t batch_size = sn->batch_size;

    /* First pass: read raw lines into memory */
    GBuf line;
    gbuf_init(&line);

    /* Store raw field values: fields_store[row][col] */
    int64_t rows_cap = batch_size < 1024 ? batch_size : 1024;
    CsvField **rows_data = (CsvField **)malloc((size_t)rows_cap * sizeof(CsvField *));
    if (!rows_data) vectra_error("alloc failed for CSV rows");
    int64_t n_rows = 0;

    FieldVec fields;
    fv_init(&fields);

    while (n_rows < batch_size && csv_read_line(sn->reader, &line) == 0) {
        /* Skip completely blank lines */
        if (line.len == 0) continue;

        csv_split_fields(line.data, line.len, &fields, sn->delim);

        if (n_rows >= rows_cap) {
            rows_cap *= 2;
            rows_data = (CsvField **)realloc(rows_data,
                                             (size_t)rows_cap * sizeof(CsvField *));
            if (!rows_data) vectra_error("realloc failed for CSV rows");
        }

        /* Move the fields' text into the row; a missing field is NA */
        CsvField *row = (CsvField *)malloc((size_t)n_cols * sizeof(CsvField));
        if (!row) vectra_error("alloc failed for row fields");
        for (int c = 0; c < n_cols; c++) {
            if (c < fields.n) {
                row[c] = fields.items[c];
                fields.items[c].text = NULL;
            } else {
                row[c].text = vec_strdup("");
                row[c].quoted = 0;
            }
        }
        rows_data[n_rows] = row;
        n_rows++;
    }

    gbuf_free(&line);
    fv_free(&fields);

    if (n_rows == 0) {
        free(rows_data);
        return NULL;
    }

    /* Build VecBatch */
    VecBatch *batch = vec_batch_alloc(n_cols, n_rows);
    for (int c = 0; c < n_cols; c++) {
        const char *nm = sn->base.output_schema.col_names[c];
        size_t nm_len = strlen(nm);
        batch->col_names[c] = (char *)malloc(nm_len + 1);
        memcpy(batch->col_names[c], nm, nm_len + 1);
    }

    /* Allocate columns */
    for (int c = 0; c < n_cols; c++) {
        VecType type = sn->col_types[c];
        VecArray arr = vec_array_alloc(type, n_rows);

        if (type == VEC_STRING) {
            /* Two-pass for strings: compute total length, then fill */
            int64_t total_len = 0;
            for (int64_t r = 0; r < n_rows; r++) {
                if (!is_na_string(&rows_data[r][c]))
                    total_len += (int64_t)strlen(rows_data[r][c].text);
            }
            free(arr.buf.str.data);  /* free 1-byte from vec_array_alloc */
            arr.buf.str.data = (char *)malloc(
                (size_t)(total_len > 0 ? total_len : 1));
            if (!arr.buf.str.data)
                vectra_error("alloc failed for string data");
            arr.buf.str.data_len = total_len;

            int64_t offset = 0;
            for (int64_t r = 0; r < n_rows; r++) {
                arr.buf.str.offsets[r] = offset;
                if (is_na_string(&rows_data[r][c])) {
                    vec_array_set_null(&arr, r);
                } else {
                    vec_array_set_valid(&arr, r);
                    int64_t slen = (int64_t)strlen(rows_data[r][c].text);
                    memcpy(arr.buf.str.data + offset,
                           rows_data[r][c].text, (size_t)slen);
                    offset += slen;
                }
            }
            arr.buf.str.offsets[n_rows] = offset;
        } else {
            for (int64_t r = 0; r < n_rows; r++) {
                if (csv_parse_cell(&arr, r, rows_data[r][c].text, sn->col_forms[c]) &&
                    !sn->coercion_warned && !sn->coercion_pending) {
                    /* Latch the first column whose value did not fit the
                       inferred type; the main-thread return path warns once. */
                    sn->coercion_pending = 1;
                    sn->coercion_col = c;
                }
            }
        }

        batch->columns[c] = arr;
    }

    /* Free raw data */
    for (int64_t r = 0; r < n_rows; r++) {
        for (int c = 0; c < n_cols; c++)
            free(rows_data[r][c].text);
        free(rows_data[r]);
    }
    free(rows_data);

    return batch;
}

/* ------------------------------------------------------------------ */
/*  VecNode vtable                                                     */
/* ------------------------------------------------------------------ */

static VecBatch *csv_scan_next_batch(VecNode *self) {
    CsvScanNode *sn = (CsvScanNode *)self;
    if (sn->exhausted) return NULL;

    VecBatch *batch = csv_read_batch(sn);
    if (!batch) {
        if (sn->reader->error_fn && sn->reader->error_fn(sn->reader))
            vectra_error("failed to read CSV (corrupt or truncated "
                         "compressed stream)");
        sn->exhausted = 1;
        return NULL;
    }
    /* csv_read_batch latched a coercion-to-NA on the pull thread (no R alloc
       there); surface it here, on the R main thread, exactly once per scan. */
    if (sn->coercion_pending && !sn->coercion_warned) {
        const char *col_nm = sn->base.output_schema.col_names[sn->coercion_col];
        sn->coercion_warned = 1;
        sn->coercion_pending = 0;
        Rf_warning(
            "CSV column '%s' has values that do not match the column type "
            "inferred from the type-inference sample; those cells were read as "
            "NA. Increase guess_max= or set col_types= to read them.",
            col_nm);
    }
    return batch;
}

static void csv_scan_free(VecNode *self) {
    CsvScanNode *sn = (CsvScanNode *)self;
    if (sn->reader) sn->reader->close_fn(sn->reader);
    free(sn->col_types);
    free(sn->col_forms);
    vec_schema_free(&sn->base.output_schema);
    free(sn);
}

/* ------------------------------------------------------------------ */
/*  Constructor                                                        */
/* ------------------------------------------------------------------ */

CsvScanNode *csv_scan_node_create(const char *path, int64_t batch_size,
                                  char delim, int64_t guess_max,
                                  const char *const *ov_names,
                                  const int *ov_types,
                                  const char *const *ov_classes, int n_ov) {
    if (delim == '\0') delim = ',';
    /* guess_max <= 0 means infer over the whole file (correct for columns whose
       type only becomes apparent past the default window, at the cost of an
       extra read pass). */
    if (guess_max <= 0) guess_max = INT64_MAX;
    ByteReader *rd = byte_reader_open(path);
    if (!rd) vectra_error("cannot open CSV file: %s", path);

    /* Read header line */
    GBuf line;
    gbuf_init(&line);
    if (csv_read_line(rd, &line) != 0) {
        gbuf_free(&line);
        rd->close_fn(rd);
        vectra_error("CSV file is empty: %s", path);
    }

    FieldVec header_fields;
    fv_init(&header_fields);
    /* Strip a leading UTF-8 BOM (EF BB BF) so the first column name is clean.
       Files saved as "CSV UTF-8" by Excel / PowerShell begin with it, and an
       unstripped BOM corrupts every name reference to the first column. */
    char   *hdr  = line.data;
    int64_t hlen = line.len;
    if (hlen >= 3 && (unsigned char)hdr[0] == 0xEF &&
        (unsigned char)hdr[1] == 0xBB && (unsigned char)hdr[2] == 0xBF) {
        hdr  += 3;
        hlen -= 3;
    }
    csv_split_fields(hdr, hlen, &header_fields, delim);
    gbuf_free(&line);

    int n_cols = header_fields.n;
    if (n_cols == 0) {
        fv_free(&header_fields);
        rd->close_fn(rd);
        vectra_error("CSV header has no columns: %s", path);
    }

    /* Record data start position */
    int64_t data_start = rd->tell_fn(rd);

    /* Infer types from first N rows */
    VecType *col_types = csv_infer_types(rd, n_cols, guess_max, delim);
    char *col_forms = (char *)calloc((size_t)n_cols, 1);
    const char **col_classes = (const char **)calloc((size_t)n_cols, sizeof(char *));
    if (!col_forms || !col_classes) vectra_error("alloc failed for col types");

    /* Apply explicit per-column type overrides (e.g. force a zero-padded ID
       column to character so inference does not numericize it). Unknown names
       are an error so a typo is not silently ignored. */
    for (int j = 0; j < n_ov; j++) {
        int found = -1;
        for (int c = 0; c < n_cols; c++)
            if (strcmp(header_fields.items[c].text, ov_names[j]) == 0) { found = c; break; }
        if (found < 0) {
            free(col_types);
            free(col_forms);
            free(col_classes);
            fv_free(&header_fields);
            rd->close_fn(rd);
            vectra_error("col_types: column '%s' not found in CSV header", ov_names[j]);
        }
        col_types[found] = (VecType)ov_types[j];
        col_classes[found] = ov_classes[j];
        col_forms[found] = !ov_classes[j] ? 0
                         : strcmp(ov_classes[j], "Date") == 0 ? 'D' : 'T';
    }

    /* Seek back to data start for reading */
    rd->seek_fn(rd, data_start);

    /* Build schema */
    char **names = (char **)malloc((size_t)n_cols * sizeof(char *));
    for (int i = 0; i < n_cols; i++)
        names[i] = header_fields.items[i].text;

    VecSchema schema = vec_schema_create(n_cols, names, col_types);
    free(names); /* schema deep-copies */
    for (int i = 0; i < n_cols; i++)
        schema.col_annotations[i] = vec_strdup(col_classes[i]);
    free(col_classes);

    /* Create node */
    CsvScanNode *sn = (CsvScanNode *)calloc(1, sizeof(CsvScanNode));
    if (!sn) vectra_error("alloc failed for CsvScanNode");

    sn->reader = rd;
    sn->data_start = data_start;
    sn->n_file_cols = n_cols;
    sn->col_types = col_types;
    sn->col_forms = col_forms;
    sn->batch_size = batch_size > 0 ? batch_size : 65536;
    sn->delim = delim;
    sn->exhausted = 0;

    sn->base.output_schema = schema;
    sn->base.next_batch = csv_scan_next_batch;
    sn->base.free_node = csv_scan_free;
    sn->base.kind = "CsvScanNode";

    fv_free(&header_fields);

    return sn;
}
