#include "sqlite_format.h"
#include "error.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdint.h>
#include <math.h>
#include <errno.h>

/* 64-bit file offsets: a SQLite database easily exceeds 2 GB, where a plain
   fseek/(long) cast wraps on LLP64 Windows and seeks to the wrong page. Use the
   wide seek everywhere, matching byte_reader.c. */
#if defined(_WIN32)
  #define SQLFMT_FSEEK64(fp, off) _fseeki64((fp), (int64_t)(off), SEEK_SET)
#else
  #define SQLFMT_FSEEK64(fp, off) fseeko((fp), (off_t)(off), SEEK_SET)
#endif

/* ================================================================== */
/*  Part 1: Utilities — big-endian I/O, varint codec                   */
/* ================================================================== */

static uint16_t read_be16(const uint8_t *p) {
    return (uint16_t)((p[0] << 8) | p[1]);
}

static uint32_t read_be32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8)  | (uint32_t)p[3];
}

static void write_be16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)(v);
}

static void write_be32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)(v);
}

static int64_t read_be_signed(const uint8_t *p, int n) {
    int64_t v = 0;
    /* Sign-extend from the first byte */
    if (n > 0 && (p[0] & 0x80))
        v = -1; /* all 1s */
    for (int i = 0; i < n; i++)
        v = (v << 8) | p[i];
    return v;
}

/* SQLite varint: 1-9 bytes, high bit = continuation, 9th byte uses all 8 bits */
static int read_varint(const uint8_t *p, int64_t *out) {
    uint64_t v = 0;
    int i;
    for (i = 0; i < 8; i++) {
        v = (v << 7) | (p[i] & 0x7F);
        if ((p[i] & 0x80) == 0) {
            *out = (int64_t)v;
            return i + 1;
        }
    }
    /* 9th byte: all 8 bits are data */
    v = (v << 8) | p[8];
    *out = (int64_t)v;
    return 9;
}

static int write_varint(uint8_t *p, int64_t val) {
    uint64_t v = (uint64_t)val;

    if (v <= 0x7F) {
        p[0] = (uint8_t)v;
        return 1;
    }

    /* Collect 7-bit groups in reverse order */
    uint8_t buf[9];
    int n = 0;
    while (v > 0x7F && n < 8) {
        buf[n++] = (uint8_t)(v & 0x7F);
        v >>= 7;
    }
    buf[n++] = (uint8_t)(v & 0x7F);

    /* Write in forward order: all but last get high bit set */
    for (int i = 0; i < n; i++) {
        if (i < n - 1)
            p[i] = buf[n - 1 - i] | 0x80;
        else
            p[i] = buf[0];
    }
    return n;
}

/* ================================================================== */
/*  Part 2: Reader internals                                           */
/* ================================================================== */

#define MAX_BTREE_DEPTH 20
#define PAGE1_HEADER_OFFSET 100 /* B-tree header on page 1 starts at 100 */
/* Reject a cell whose declared payload exceeds this: a corrupt varint can claim
   a multi-GB payload and drive a huge realloc + over-read. Well past any real
   SQLite row (SQLITE_MAX_LENGTH defaults to ~1e9). */
#define SQLFMT_MAX_PAYLOAD ((int64_t)1 << 31)
/* Slack appended to a page buffer so the two leaf-cell header varints (payload
   size + rowid, up to 18 bytes total) read near the page end stay inside the
   allocation even for a corrupt cell pointer at the last byte. */
#define SQLFMT_PAGE_SLACK 24

typedef struct {
    uint32_t page_no;
    int      cell_idx;     /* next cell/child to process */
    int      n_cells;
    int      is_leaf;
    uint32_t right_child;  /* interior pages only */
    uint8_t *page_buf;     /* page_size bytes */
    int      hdr_offset;   /* 100 for page 1, 0 otherwise */
} BtreeLevel;

/* Per-column info for current row */
typedef struct {
    int     serial_type;
    int64_t offset;   /* byte offset in record data */
    int64_t length;   /* byte length of value */
} ColInfo;

struct SqlfmtReader {
    FILE     *fp;
    uint32_t  page_size;
    uint32_t  n_pages;
    uint16_t  reserved;

    /* Table schema */
    int  n_cols;
    char *col_names[SQLFMT_MAX_COLS];
    char *col_types[SQLFMT_MAX_COLS];
    uint32_t root_page;

    /* B-tree cursor */
    BtreeLevel stack[MAX_BTREE_DEPTH];
    int depth;  /* -1 = done */
    int started;

    /* Current row */
    uint8_t *record_buf;
    int64_t  record_cap;
    int64_t  record_len;
    ColInfo  cols[SQLFMT_MAX_COLS];
    int      cur_n_cols; /* columns in current record */

    char errmsg[256];
};

static int read_page(SqlfmtReader *r, uint32_t page_no, uint8_t *buf) {
    int64_t offset = (int64_t)(page_no - 1) * r->page_size;
    if (SQLFMT_FSEEK64(r->fp, offset) != 0) return -1;
    if (fread(buf, 1, r->page_size, r->fp) != r->page_size) return -1;
    return 0;
}

/* Initialize a B-tree level from a page */
static int init_level(SqlfmtReader *r, int lvl, uint32_t page_no) {
    BtreeLevel *L = &r->stack[lvl];
    L->page_no = page_no;
    L->cell_idx = 0;
    L->hdr_offset = (page_no == 1) ? PAGE1_HEADER_OFFSET : 0;

    if (!L->page_buf) {
        L->page_buf = (uint8_t *)malloc(r->page_size + SQLFMT_PAGE_SLACK);
        if (!L->page_buf) return -1;
    }
    if (read_page(r, page_no, L->page_buf) != 0) return -1;

    uint8_t *hdr = L->page_buf + L->hdr_offset;
    uint8_t ptype = hdr[0];
    L->is_leaf = (ptype == 0x0D);
    L->n_cells = read_be16(hdr + 3);
    L->right_child = L->is_leaf ? 0 : read_be32(hdr + 8);

    /* The cell-pointer array (hdr + 8 or 12, two bytes per cell) must fit
       inside the page, or cell_ptr() would read pointer slots past the
       allocation. A declared n_cells too large for the page is corrupt. */
    int cell_hdr = L->is_leaf ? 8 : 12;
    if ((int64_t)L->hdr_offset + cell_hdr + 2 * (int64_t)L->n_cells >
        (int64_t)r->page_size) {
        return -1;
    }
    return 0;
}

/* Get byte offset of cell pointer i within the page */
static uint16_t cell_ptr(BtreeLevel *L, int i) {
    int ptr_offset = L->hdr_offset + (L->is_leaf ? 8 : 12) + 2 * i;
    return read_be16(L->page_buf + ptr_offset);
}

/* Serial type → byte length of stored value */
static int64_t serial_type_len(int st) {
    if (st <= 4) {
        static const int64_t lens[] = {0, 1, 2, 3, 4};
        return lens[st];
    }
    if (st == 5) return 6;
    if (st == 6 || st == 7) return 8;
    if (st == 8 || st == 9) return 0;
    if (st >= 12 && (st & 1) == 0) return (st - 12) / 2; /* blob */
    if (st >= 13 && (st & 1) == 1) return (st - 13) / 2; /* text */
    return 0;
}

/* Bytes of a table-leaf cell payload stored locally; the remainder spills to
   overflow pages. This is SQLite's page-format formula (reserved region is 0
   for our writer). Reader and writer share it so a cell round-trips and files
   are readable by real SQLite. */
static int64_t sqlfmt_local_payload(uint32_t usable, int64_t payload) {
    int64_t max_local = (int64_t)usable - 35;
    if (payload <= max_local) return payload;
    int64_t min_local = ((int64_t)usable - 12) * 32 / 255 - 23;
    int64_t k = min_local + (payload - min_local) % ((int64_t)usable - 4);
    return (k <= max_local) ? k : min_local;
}

/* Read a cell payload, handling overflow pages.
   cell_data points to the start of the payload (after rowid varint for leaf cells).
   total_payload = declared payload size.
   Writes into r->record_buf (reallocs if needed). */
static int read_payload(SqlfmtReader *r, const uint8_t *cell_data,
                         int64_t total_payload, int64_t local_size,
                         uint32_t overflow_page) {
    /* Keep >= 9 bytes of headroom past record_len so parse_record's serial-type
       varint scan (up to 9 bytes) near the header end stays in the allocation. */
    if (total_payload + 9 > r->record_cap) {
        r->record_cap = total_payload + 256;
        r->record_buf = (uint8_t *)realloc(r->record_buf, (size_t)r->record_cap);
        if (!r->record_buf) return -1;
    }
    r->record_len = total_payload;

    /* Copy local portion */
    memcpy(r->record_buf, cell_data, (size_t)local_size);

    /* Read overflow pages if any */
    int64_t copied = local_size;
    uint32_t ovfl = overflow_page;
    uint32_t usable = r->page_size - r->reserved;

    uint8_t *ovfl_buf = NULL;
    if (ovfl != 0) {
        ovfl_buf = (uint8_t *)malloc(r->page_size);
        if (!ovfl_buf) return -1;
    }

    while (copied < total_payload && ovfl != 0) {
        if (read_page(r, ovfl, ovfl_buf) != 0) { free(ovfl_buf); return -1; }
        uint32_t next = read_be32(ovfl_buf);
        int64_t avail = (int64_t)(usable - 4);
        int64_t need = total_payload - copied;
        int64_t take = need < avail ? need : avail;
        memcpy(r->record_buf + copied, ovfl_buf + 4, (size_t)take);
        copied += take;
        ovfl = next;
    }

    free(ovfl_buf);
    return 0;
}

/* Parse the record format in r->record_buf into r->cols[].
   Record: header_size(varint) serial_types... data... */
static int parse_record(SqlfmtReader *r) {
    const uint8_t *p = r->record_buf;
    int64_t hdr_size;
    int off = read_varint(p, &hdr_size);
    /* The header size includes its own varint and cannot exceed the record. */
    if (hdr_size < off || hdr_size > r->record_len) return -1;

    int ncol = 0;
    int64_t data_offset = hdr_size;
    while (off < hdr_size && ncol < SQLFMT_MAX_COLS) {
        int64_t st;
        off += read_varint(p + off, &st);
        int64_t len = serial_type_len((int)st);
        /* A value that spills past the record end would let the value readers
           over-read record_buf; a corrupt header is rejected rather than trusted. */
        if (len < 0 || data_offset + len > r->record_len) return -1;
        r->cols[ncol].serial_type = (int)st;
        r->cols[ncol].offset = data_offset;
        r->cols[ncol].length = len;
        data_offset += len;
        ncol++;
    }
    r->cur_n_cols = ncol;
    return 0;
}

/* Read next leaf cell. Returns 1 if got a row, 0 if page exhausted. */
static int read_leaf_cell(SqlfmtReader *r) {
    BtreeLevel *L = &r->stack[r->depth];
    if (L->cell_idx >= L->n_cells) return 0;

    uint16_t cp = cell_ptr(L, L->cell_idx);
    if (cp >= r->page_size) return -1;   /* corrupt cell pointer */
    const uint8_t *cell = L->page_buf + cp;
    int64_t page_avail = (int64_t)r->page_size - cp;  /* bytes left in page */
    int off = 0;

    /* Payload size (varint) */
    int64_t payload_size;
    off += read_varint(cell + off, &payload_size);

    /* Rowid (varint) */
    int64_t rowid;
    off += read_varint(cell + off, &rowid);
    (void)rowid;

    if (payload_size < 0 || payload_size > SQLFMT_MAX_PAYLOAD) return -1;

    /* Compute local payload size and overflow page */
    uint32_t usable = r->page_size - r->reserved;
    int64_t local_size = sqlfmt_local_payload(usable, payload_size);
    if (local_size < 0 || off + local_size > page_avail) return -1;  /* spills past page */
    uint32_t overflow_page = 0;
    if (local_size < payload_size) {
        /* Overflow page number (4 bytes) follows the local payload */
        if (off + local_size + 4 > page_avail) return -1;
        overflow_page = read_be32(cell + off + (int)local_size);
    }

    if (read_payload(r, cell + off, payload_size, local_size, overflow_page) != 0)
        return -1;
    if (parse_record(r) != 0)
        return -1;

    L->cell_idx++;
    return 1;
}

/* Advance B-tree cursor to next row. Returns 1=row, 0=done, -1=error. */
static int btree_next(SqlfmtReader *r) {
    while (r->depth >= 0) {
        BtreeLevel *L = &r->stack[r->depth];

        if (L->is_leaf) {
            int rc = read_leaf_cell(r);
            if (rc == 1) return 1;
            if (rc < 0) return -1;
            /* Leaf exhausted, pop */
            r->depth--;
            continue;
        }

        /* Interior page: cell_idx tracks which child to visit next.
           Children: cell[0].left, cell[1].left, ..., cell[n-1].left, right_child
           That's n_cells + 1 children. cell_idx counts which one is next. */
        if (L->cell_idx <= L->n_cells) {
            uint32_t child;
            if (L->cell_idx < L->n_cells) {
                uint16_t cp = cell_ptr(L, L->cell_idx);
                if (cp + 4 > r->page_size) return -1;  /* corrupt cell pointer */
                child = read_be32(L->page_buf + cp);
            } else {
                child = L->right_child;
            }
            L->cell_idx++;

            /* Push child */
            r->depth++;
            if (r->depth >= MAX_BTREE_DEPTH) return -1;
            if (init_level(r, r->depth, child) != 0) return -1;
            continue;
        }

        /* All children visited, pop */
        r->depth--;
    }
    return 0; /* done */
}

/* ================================================================== */
/*  Part 3: Schema parsing — extract table info from sqlite_master     */
/* ================================================================== */

static int is_sql_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

/* The character that closes a quoted token opened by c, or 0 when c opens
   none. SQLite reads "x", `x`, [x] and 'x' as identifiers in a definition. */
static char sql_closing_quote(char c) {
    if (c == '[') return ']';
    return (c == '"' || c == '`' || c == '\'') ? c : 0;
}

/* Position after the quoted token that starts at p. A doubled closing quote is
   one quote character of the token; a bracket has no such escape. */
static const char *sql_skip_quoted(const char *p) {
    char close = sql_closing_quote(*p++);
    while (*p) {
        if (*p == close) {
            if (close == ']' || p[1] != close) return p + 1;
            p++;
        }
        p++;
    }
    return p;
}

static char *sql_substr(const char *from, const char *to) {
    size_t n = (size_t)(to - from);
    char *out = (char *)malloc(n + 1);
    if (!out) return NULL;
    memcpy(out, from, n);
    out[n] = '\0';
    return out;
}

/* Read the identifier at *pp, quoted or bare, and move *pp behind it. */
static char *sql_read_ident(const char **pp) {
    const char *p = *pp;
    char close = sql_closing_quote(*p);
    if (!close) {
        while (*p && !is_sql_space(*p) && *p != ',' && *p != '(' && *p != ')') p++;
        char *out = sql_substr(*pp, p);
        *pp = p;
        return out;
    }
    const char *end = sql_skip_quoted(p);
    const char *stop = (end - p >= 2 && end[-1] == close) ? end - 1 : end;
    char *out = sql_substr(p + 1, stop);
    *pp = end;
    if (!out || close == ']') return out;
    char *w = out;
    for (const char *r = out; *r; r++) {
        *w++ = *r;
        if (*r == close && r[1] == close) r++;
    }
    *w = '\0';
    return out;
}

/* Minimal CREATE TABLE parser.
   Input: "CREATE TABLE "tbl" ("col1" TYPE1, "col2" TYPE2, ...)"
   Extracts column names and declared types. Returns -1 on a definition without
   a column list or when memory runs out; the columns read so far are in
   names/types[0..*out_ncols-1] either way. */
static int parse_create_table(const char *sql, int max_cols,
                               char **names, char **types, int *out_ncols) {
    *out_ncols = 0;
    const char *p = sql;
    while (*p && *p != '(')
        p = sql_closing_quote(*p) ? sql_skip_quoted(p) : p + 1;
    if (!*p) return -1;
    p++; /* skip '(' */

    int ncol = 0;
    while (ncol < max_cols) {
        while (is_sql_space(*p)) p++;
        if (!*p || *p == ')') break;

        names[ncol] = sql_read_ident(&p);
        while (is_sql_space(*p)) p++;

        /* Everything up to the comma or the closing paren is the type, with
           any column constraints after it. */
        const char *type = p;
        int paren_depth = 0;
        while (*p) {
            if (paren_depth == 0 && (*p == ',' || *p == ')')) break;
            if (sql_closing_quote(*p)) { p = sql_skip_quoted(p); continue; }
            if (*p == '(') paren_depth++;
            if (*p == ')') paren_depth--;
            p++;
        }
        const char *end = p;
        while (end > type && is_sql_space(end[-1])) end--;
        types[ncol] = sql_substr(type, end);

        ncol++;
        *out_ncols = ncol;
        if (!names[ncol - 1] || !types[ncol - 1]) return -1;
        if (*p == ',') p++;
    }
    return 0;
}

/* Scan sqlite_master (page 1) to find a table by name.
   Sets r->root_page, r->n_cols, r->col_names[], r->col_types[]. */
static int find_table(SqlfmtReader *r, const char *table_name) {
    /* Save current cursor state; we'll scan page 1's B-tree temporarily.
       Page 1 is the sqlite_master table with schema:
       (type TEXT, name TEXT, tbl_name TEXT, rootpage INTEGER, sql TEXT) */

    /* Initialize cursor on page 1 */
    r->depth = 0;
    if (init_level(r, 0, 1) != 0) {
        snprintf(r->errmsg, 256, "cannot read page 1");
        return -1;
    }

    int found = 0;
    while (!found) {
        int rc = btree_next(r);
        if (rc == 0) break;
        if (rc < 0) {
            snprintf(r->errmsg, 256, "error scanning sqlite_master");
            return -1;
        }

        /* sqlite_master has 5 columns: type, name, tbl_name, rootpage, sql */
        if (r->cur_n_cols < 5) continue;

        /* Column 0 (type): must be "table" */
        if (r->cols[0].serial_type < 13) continue; /* not text */
        int64_t type_len = r->cols[0].length;
        const char *type_str = (const char *)(r->record_buf + r->cols[0].offset);
        if (type_len != 5 || memcmp(type_str, "table", 5) != 0) continue;

        /* Column 1 (name): must match table_name */
        if (r->cols[1].serial_type < 13) continue;
        int64_t name_len = r->cols[1].length;
        const char *name_str = (const char *)(r->record_buf + r->cols[1].offset);
        if ((int64_t)strlen(table_name) != name_len) continue;
        if (memcmp(name_str, table_name, (size_t)name_len) != 0) continue;

        /* Column 3 (rootpage): integer */
        int st3 = r->cols[3].serial_type;
        int64_t rootpage = 0;
        if (st3 >= 1 && st3 <= 6) {
            rootpage = read_be_signed(
                r->record_buf + r->cols[3].offset,
                (int)r->cols[3].length);
        } else if (st3 == 8) {
            rootpage = 0;
        } else if (st3 == 9) {
            rootpage = 1;
        }
        r->root_page = (uint32_t)rootpage;

        /* Column 4 (sql): parse CREATE TABLE */
        if (r->cols[4].serial_type < 13) continue;
        int64_t sql_len = r->cols[4].length;
        const char *sql_at = (const char *)(r->record_buf + r->cols[4].offset);
        char *sql = sql_substr(sql_at, sql_at + sql_len);
        if (!sql) {
            snprintf(r->errmsg, 256, "out of memory");
            return -1;
        }

        if (parse_create_table(sql, SQLFMT_MAX_COLS,
                                r->col_names, r->col_types,
                                &r->n_cols) != 0) {
            free(sql);
            snprintf(r->errmsg, 256, "cannot parse CREATE TABLE");
            return -1;
        }
        free(sql);
        found = 1;
    }

    if (!found) {
        snprintf(r->errmsg, 256, "table not found: %s", table_name);
        return -1;
    }

    return 0;
}

/* ================================================================== */
/*  Part 4: Reader public API                                          */
/* ================================================================== */

int sqlfmt_reader_open(const char *path, const char *table,
                        SqlfmtReader **out) {
    SqlfmtReader *r = (SqlfmtReader *)calloc(1, sizeof(SqlfmtReader));
    if (!r) return -1;

    r->fp = fopen(path, "rb");
    if (!r->fp) {
        snprintf(r->errmsg, 256, "cannot open: %s", path);
        *out = r;
        return -1;
    }

    /* Read database header (first 100 bytes) */
    uint8_t hdr[100];
    if (fread(hdr, 1, 100, r->fp) != 100) {
        snprintf(r->errmsg, 256, "cannot read header");
        *out = r;
        return -1;
    }

    /* Verify magic */
    if (memcmp(hdr, "SQLite format 3\000", 16) != 0) {
        snprintf(r->errmsg, 256, "not a SQLite database");
        *out = r;
        return -1;
    }

    /* Page size: 2 bytes at offset 16. Value of 1 means 65536. Enforce
       SQLite's own invariant (a power of two in [512, 65536]) before it is
       used to size page buffers and offset every page read -- a corrupt or
       hostile value would otherwise under-allocate page_buf and let the
       page-1 header / cell-pointer reads run off the allocation. */
    uint16_t raw_ps = read_be16(hdr + 16);
    r->page_size = (raw_ps == 1) ? 65536 : (uint32_t)raw_ps;
    if (r->page_size < 512 || r->page_size > 65536 ||
        (r->page_size & (r->page_size - 1)) != 0) {
        snprintf(r->errmsg, 256, "invalid SQLite page size (%u)", r->page_size);
        *out = r;
        return -1;
    }
    r->reserved = hdr[20];
    /* The usable region (page_size - reserved) must leave room for a minimal
       page; SQLite requires it to be at least 480 bytes. Guarding here keeps
       usable = page_size - reserved from underflowing downstream. */
    if ((uint32_t)r->reserved > r->page_size - 480) {
        snprintf(r->errmsg, 256, "invalid SQLite reserved region (%u)",
                 (unsigned)r->reserved);
        *out = r;
        return -1;
    }
    r->n_pages = read_be32(hdr + 28);

    /* Only support UTF-8 */
    uint32_t encoding = read_be32(hdr + 56);
    if (encoding != 1) {
        snprintf(r->errmsg, 256, "only UTF-8 databases supported (got %u)",
                 encoding);
        *out = r;
        return -1;
    }

    /* Allocate record buffer */
    r->record_cap = 4096;
    r->record_buf = (uint8_t *)malloc((size_t)r->record_cap);
    if (!r->record_buf) { *out = r; return -1; }

    /* Find table in sqlite_master */
    if (find_table(r, table) != 0) {
        *out = r;
        return -1;
    }

    /* Initialize cursor on the data table's root page */
    r->depth = 0;
    r->started = 0;
    if (init_level(r, 0, r->root_page) != 0) {
        snprintf(r->errmsg, 256, "cannot read root page %u", r->root_page);
        *out = r;
        return -1;
    }

    *out = r;
    return 0;
}

int sqlfmt_reader_ncols(SqlfmtReader *r) { return r->n_cols; }

const char *sqlfmt_reader_colname(SqlfmtReader *r, int col) {
    return (col >= 0 && col < r->n_cols) ? r->col_names[col] : "";
}

const char *sqlfmt_reader_coltype(SqlfmtReader *r, int col) {
    return (col >= 0 && col < r->n_cols) ? r->col_types[col] : "";
}

int sqlfmt_reader_step(SqlfmtReader *r) {
    return btree_next(r);
}

int sqlfmt_reader_col_type(SqlfmtReader *r, int col) {
    if (col < 0 || col >= r->cur_n_cols) return SQLFMT_NULL;
    int st = r->cols[col].serial_type;
    if (st == 0) return SQLFMT_NULL;
    if (st >= 1 && st <= 6) return SQLFMT_INTEGER;
    if (st == 7) return SQLFMT_FLOAT;
    if (st == 8 || st == 9) return SQLFMT_INTEGER;
    if (st >= 13 && (st & 1) == 1) return SQLFMT_TEXT;
    return SQLFMT_TEXT; /* blob → text fallback */
}

/* Decode an 8-byte IEEE 754 big-endian double from the record buffer. */
static double read_be_f64(const uint8_t *p) {
    uint64_t bits = 0;
    for (int i = 0; i < 8; i++)
        bits = (bits << 8) | p[i];
    double d;
    memcpy(&d, &bits, 8);
    return d;
}

int64_t sqlfmt_reader_int64(SqlfmtReader *r, int col) {
    if (col < 0 || col >= r->cur_n_cols) return 0;
    int st = r->cols[col].serial_type;
    if (st == 8) return 0;
    if (st == 9) return 1;
    if (st >= 1 && st <= 6) {
        return read_be_signed(r->record_buf + r->cols[col].offset,
                              (int)r->cols[col].length);
    }
    if (st == 7) /* REAL stored in an integer column: truncate, like CAST */
        return (int64_t)read_be_f64(r->record_buf + r->cols[col].offset);
    return 0;
}

double sqlfmt_reader_double(SqlfmtReader *r, int col) {
    if (col < 0 || col >= r->cur_n_cols) return 0.0;
    int st = r->cols[col].serial_type;
    if (st == 7)
        return read_be_f64(r->record_buf + r->cols[col].offset);
    /* Integer types → convert */
    return (double)sqlfmt_reader_int64(r, col);
}

/* Returns a pointer to the cell's raw text bytes inside record_buf (NOT
   null-terminated), or NULL if the cell is not a text value (blob, numeric,
   or a type-mismatched value in a text-affinity column). The matching byte
   length is reported by sqlfmt_reader_bytes; the two are always consistent so
   the caller's memcpy never reads past the returned buffer. */
const char *sqlfmt_reader_text(SqlfmtReader *r, int col) {
    if (col < 0 || col >= r->cur_n_cols) return NULL;
    int st = r->cols[col].serial_type;
    if (st < 13 || (st & 1) != 1) return NULL; /* not a text serial type */
    return (const char *)(r->record_buf + r->cols[col].offset);
}

int sqlfmt_reader_bytes(SqlfmtReader *r, int col) {
    if (col < 0 || col >= r->cur_n_cols) return 0;
    int st = r->cols[col].serial_type;
    if (st < 13 || (st & 1) != 1) return 0; /* consistent with reader_text NULL */
    return (int)r->cols[col].length;
}

const char *sqlfmt_reader_errmsg(SqlfmtReader *r) {
    return r->errmsg;
}

void sqlfmt_reader_close(SqlfmtReader *r) {
    if (!r) return;
    if (r->fp) fclose(r->fp);
    for (int i = 0; i < MAX_BTREE_DEPTH; i++)
        free(r->stack[i].page_buf);
    free(r->record_buf);
    for (int i = 0; i < r->n_cols; i++) {
        free(r->col_names[i]);
        free(r->col_types[i]);
    }
    free(r);
}

/* ================================================================== */
/*  Part 5: Writer internals                                           */
/* ================================================================== */

#define WRITER_PAGE_SIZE 4096

/* Every allocation of the writer goes through writer_realloc(), which can be
   told to fail one of them so that the tests reach each error path. */
static int64_t writer_allocs = 0;
static int64_t writer_fail_at = 0;   /* 1-based index of the failing call; 0 = none */

int64_t sqlfmt_writer_fail_alloc(int64_t at) {
    int64_t made = writer_allocs;
    writer_allocs = 0;
    writer_fail_at = at;
    return made;
}

static void *writer_realloc(void *ptr, size_t size) {
    writer_allocs++;
    if (writer_allocs == writer_fail_at) return NULL;
    return realloc(ptr, size > 0 ? size : 1);
}

static char *writer_strdup(const char *s) {
    size_t n = strlen(s) + 1;
    char *out = (char *)writer_realloc(NULL, n);
    if (out) memcpy(out, s, n);
    return out;
}

/* Growable byte buffer. A failed growth sets `oom` and drops this and all later
   appends, so a sequence of them is checked once at its end. */
typedef struct {
    uint8_t *data;
    int64_t  len;
    int64_t  cap;
    int      oom;
} GrowBuf;

static int gbuf_ensure(GrowBuf *g, int64_t need) {
    if (g->oom) return 0;
    if (g->len + need <= g->cap) return 1;
    int64_t cap = g->cap > 0 ? g->cap : 512;
    while (cap < g->len + need) cap *= 2;
    uint8_t *p = (uint8_t *)writer_realloc(g->data, (size_t)cap);
    if (!p) { g->oom = 1; return 0; }
    g->data = p;
    g->cap = cap;
    return 1;
}

static void gbuf_append(GrowBuf *g, const void *src, int64_t n) {
    if (n <= 0 || !gbuf_ensure(g, n)) return;
    memcpy(g->data + g->len, src, (size_t)n);
    g->len += n;
}

static void gbuf_append_str(GrowBuf *g, const char *str) {
    gbuf_append(g, str, (int64_t)strlen(str));
}

static void gbuf_append_varint(GrowBuf *g, int64_t val) {
    uint8_t buf[9];
    gbuf_append(g, buf, write_varint(buf, val));
}

/* Append the low n bytes of val, most significant first. */
static void gbuf_append_be(GrowBuf *g, uint64_t val, int n) {
    uint8_t buf[8];
    for (int i = n - 1; i >= 0; i--) {
        buf[i] = (uint8_t)(val & 0xFF);
        val >>= 8;
    }
    gbuf_append(g, buf, n);
}

/* Append a quoted SQL identifier; a double quote inside it is doubled. */
static void gbuf_append_ident(GrowBuf *g, const char *name) {
    gbuf_append(g, "\"", 1);
    for (const char *q; (q = strchr(name, '"')) != NULL; name = q + 1) {
        gbuf_append(g, name, q - name + 1);
        gbuf_append(g, "\"", 1);
    }
    gbuf_append_str(g, name);
    gbuf_append(g, "\"", 1);
}

/* A finished B-tree page as its parent sees it: the page number and the
   largest rowid stored beneath it. */
typedef struct {
    uint32_t page_no;
    int64_t  max_rowid;
} WriterChild;

/* An interior cell is a 4-byte child page number plus a rowid varint of at
   most 9 bytes, and takes a 2-byte cell pointer; the last child of a page is
   its right-most pointer and takes no cell. */
#define WRITER_INTERIOR_MAX_CELLS ((WRITER_PAGE_SIZE - 12) / (2 + 4 + 9))
#define WRITER_INTERIOR_FANOUT    (WRITER_INTERIOR_MAX_CELLS + 1)

/* Bound value for a column */
typedef struct {
    int type; /* SQLFMT_NULL, SQLFMT_INTEGER, SQLFMT_FLOAT, SQLFMT_TEXT */
    int64_t i64;
    double  dbl;
    char   *text;      /* owned buffer, kept from row to row */
    int     text_len;
    int     text_cap;
} BoundVal;

struct SqlfmtWriter {
    FILE *fp;
    char *table_name;
    int   n_cols;
    char *col_names[SQLFMT_MAX_COLS];
    char *col_types[SQLFMT_MAX_COLS];

    BoundVal cur_row[SQLFMT_MAX_COLS];
    GrowBuf  rec;              /* record of the row being inserted */

    /* Current leaf page being built */
    uint8_t cur_page[WRITER_PAGE_SIZE];
    int     cur_n_cells;
    int     cur_content_end;   /* offset where content area starts (grows down) */
    int     cur_ptr_end;       /* offset past the last cell pointer (grows up) */

    /* Completed leaf pages */
    WriterChild *leaves;
    int n_leaves;
    int leaves_cap;

    int64_t next_rowid;
    uint32_t next_page_no; /* next page to write */

    int  failed;           /* set by the first error, which errmsg describes */
    char errmsg[256];
};

/* Record an error; the first one is kept. Returns -1. */
static int writer_fail(SqlfmtWriter *w, const char *msg) {
    if (!w->failed) snprintf(w->errmsg, sizeof(w->errmsg), "%s", msg);
    w->failed = 1;
    return -1;
}

static int writer_fail_io(SqlfmtWriter *w) {
    return writer_fail(w, errno ? strerror(errno) : "write error");
}

static int writer_put_page(SqlfmtWriter *w, uint32_t page_no, const uint8_t *page) {
    if (w->failed) return -1;
    errno = 0;
    if (SQLFMT_FSEEK64(w->fp, (int64_t)(page_no - 1) * WRITER_PAGE_SIZE) != 0 ||
        fwrite(page, 1, WRITER_PAGE_SIZE, w->fp) != WRITER_PAGE_SIZE)
        return writer_fail_io(w);
    return 0;
}

/* Write a page at the end of the file. Returns its number, or 0 on error. */
static uint32_t writer_append_page(SqlfmtWriter *w, const uint8_t *page) {
    if (writer_put_page(w, w->next_page_no, page) != 0) return 0;
    return w->next_page_no++;
}

/* Build the SQLite record of the bound values in w->rec. */
static int build_record(SqlfmtWriter *w) {
    GrowBuf *buf = &w->rec;
    buf->len = 0;

    /* First pass: compute serial types and header size */
    int serial_types[SQLFMT_MAX_COLS];
    uint8_t hdr_varints[SQLFMT_MAX_COLS * 9]; /* max varint bytes per type */
    int hdr_varint_len = 0;

    for (int c = 0; c < w->n_cols; c++) {
        BoundVal *v = &w->cur_row[c];
        int st;
        switch (v->type) {
        case SQLFMT_NULL:    st = 0; break;
        case SQLFMT_INTEGER: {
            int64_t val = v->i64;
            if (val == 0) st = 8;
            else if (val == 1) st = 9;
            else if (val >= -128 && val <= 127) st = 1;
            else if (val >= -32768 && val <= 32767) st = 2;
            else if (val >= -8388608 && val <= 8388607) st = 3;
            else if (val >= -2147483648LL && val <= 2147483647LL) st = 4;
            else if (val >= -140737488355328LL && val <= 140737488355327LL) st = 5;
            else st = 6;
            break;
        }
        case SQLFMT_FLOAT:   st = 7; break;
        case SQLFMT_TEXT:    st = 13 + 2 * v->text_len; break;
        default:             st = 0; break;
        }
        serial_types[c] = st;
        hdr_varint_len += write_varint(hdr_varints + hdr_varint_len, st);
    }

    /* The header size counts its own varint of 1 or 2 bytes. */
    gbuf_append_varint(buf, hdr_varint_len + (hdr_varint_len + 1 > 127 ? 2 : 1));
    gbuf_append(buf, hdr_varints, hdr_varint_len);

    for (int c = 0; c < w->n_cols; c++) {
        BoundVal *v = &w->cur_row[c];
        int st = serial_types[c];
        if (st >= 1 && st <= 6) {
            gbuf_append_be(buf, (uint64_t)v->i64, (int)serial_type_len(st));
        } else if (st == 7) {
            uint64_t bits;
            memcpy(&bits, &v->dbl, 8);
            gbuf_append_be(buf, bits, 8);
        } else if (st >= 13) {
            gbuf_append(buf, v->text, v->text_len);
        }
    }
    return buf->oom ? writer_fail(w, "out of memory") : 0;
}

static int flush_leaf_page(SqlfmtWriter *w, int64_t max_rowid) {
    uint8_t *pg = w->cur_page;

    /* Update leaf page header */
    pg[0] = 0x0D; /* table B-tree leaf */
    write_be16(pg + 1, 0); /* first freeblock */
    write_be16(pg + 3, (uint16_t)w->cur_n_cells);
    write_be16(pg + 5, (uint16_t)w->cur_content_end);
    pg[7] = 0; /* fragmented free bytes */

    if (w->n_leaves >= w->leaves_cap) {
        int cap = w->leaves_cap ? w->leaves_cap * 2 : 64;
        WriterChild *leaves = (WriterChild *)writer_realloc(
            w->leaves, (size_t)cap * sizeof(w->leaves[0]));
        if (!leaves) return writer_fail(w, "out of memory");
        w->leaves = leaves;
        w->leaves_cap = cap;
    }
    uint32_t page_no = writer_append_page(w, pg);
    if (page_no == 0) return -1;
    w->leaves[w->n_leaves].page_no = page_no;
    w->leaves[w->n_leaves].max_rowid = max_rowid;
    w->n_leaves++;
    return 0;
}

/* Write `remaining` payload bytes as a chain of overflow pages at the end of
   the file and return the number of the first page, or 0 on error. */
static uint32_t write_overflow_chain(SqlfmtWriter *w, const uint8_t *src,
                                     int64_t remaining) {
    const int64_t per_page = WRITER_PAGE_SIZE - 4;
    uint32_t first = w->next_page_no;
    uint8_t obuf[WRITER_PAGE_SIZE];
    while (remaining > 0) {
        int64_t chunk = remaining < per_page ? remaining : per_page;
        memset(obuf, 0, WRITER_PAGE_SIZE);
        uint32_t next = (remaining - chunk > 0) ? (w->next_page_no + 1) : 0;
        write_be32(obuf, next);
        memcpy(obuf + 4, src, (size_t)chunk);
        if (writer_append_page(w, obuf) == 0) return 0;
        src += chunk;
        remaining -= chunk;
    }
    return first;
}

static void init_leaf_page(SqlfmtWriter *w) {
    memset(w->cur_page, 0, WRITER_PAGE_SIZE);
    w->cur_n_cells = 0;
    w->cur_content_end = WRITER_PAGE_SIZE;
    w->cur_ptr_end = 8; /* leaf header is 8 bytes */
}

/* ================================================================== */
/*  Part 6: Writer public API                                          */
/* ================================================================== */

int sqlfmt_writer_create(const char *path, const char *table,
                          int n_cols, const char **col_names,
                          const char **col_types, SqlfmtWriter **out) {
    SqlfmtWriter *w = (SqlfmtWriter *)calloc(1, sizeof(SqlfmtWriter));
    if (!w) return -1;

    w->fp = fopen(path, "w+b");
    if (!w->fp) {
        snprintf(w->errmsg, 256, "cannot create: %s", path);
        *out = w;
        return -1;
    }

    *out = w;
    w->next_rowid = 1;
    w->next_page_no = 2; /* page 1 is reserved for schema */
    w->n_cols = n_cols;
    w->table_name = writer_strdup(table);
    if (!w->table_name) return writer_fail(w, "out of memory");
    for (int i = 0; i < n_cols; i++) {
        w->col_names[i] = writer_strdup(col_names[i]);
        w->col_types[i] = writer_strdup(col_types[i]);
        if (!w->col_names[i] || !w->col_types[i])
            return writer_fail(w, "out of memory");
    }

    /* Blank page 1 until sqlfmt_writer_finish() writes the header into it, so
       an unfinished file is not taken for a database. */
    init_leaf_page(w);
    return writer_put_page(w, 1, w->cur_page);
}

void sqlfmt_writer_bind_null(SqlfmtWriter *w, int col) {
    if (col >= 0 && col < w->n_cols) w->cur_row[col].type = SQLFMT_NULL;
}

void sqlfmt_writer_bind_int64(SqlfmtWriter *w, int col, int64_t val) {
    if (col >= 0 && col < w->n_cols) {
        w->cur_row[col].type = SQLFMT_INTEGER;
        w->cur_row[col].i64 = val;
    }
}

void sqlfmt_writer_bind_double(SqlfmtWriter *w, int col, double val) {
    if (col >= 0 && col < w->n_cols) {
        w->cur_row[col].type = SQLFMT_FLOAT;
        w->cur_row[col].dbl = val;
    }
}

void sqlfmt_writer_bind_text(SqlfmtWriter *w, int col,
                              const char *text, int len) {
    if (col >= 0 && col < w->n_cols) {
        BoundVal *v = &w->cur_row[col];
        if (len > v->text_cap) {
            char *p = (char *)writer_realloc(v->text, (size_t)len);
            if (!p) { writer_fail(w, "out of memory"); return; }
            v->text = p;
            v->text_cap = len;
        }
        if (len > 0) memcpy(v->text, text, (size_t)len);
        v->type = SQLFMT_TEXT;
        v->text_len = len;
    }
}

int sqlfmt_writer_insert(SqlfmtWriter *w) {
    if (w->failed || build_record(w) != 0) return -1;

    int64_t rowid = w->next_rowid++;

    /* A record larger than the local cell budget spills onto a chain of
       overflow pages, exactly as the reader expects. Without this a large cell
       (e.g. a text value bigger than a page) overflowed the page buffer. */
    uint32_t usable = WRITER_PAGE_SIZE;
    int64_t payload_size = w->rec.len;
    int64_t local = sqlfmt_local_payload(usable, payload_size);

    uint32_t first_ovfl = 0;
    if (local < payload_size) {
        first_ovfl = write_overflow_chain(w, w->rec.data + local,
                                          payload_size - local);
        if (first_ovfl == 0) return -1;
    }

    /* Build cell: payload_size(varint) + rowid(varint) + local payload
       + [first overflow page number (be32) when spilled]. */
    uint8_t cell_hdr[18];
    int hdr_len = 0;
    hdr_len += write_varint(cell_hdr + hdr_len, payload_size);
    hdr_len += write_varint(cell_hdr + hdr_len, rowid);

    int cell_total = hdr_len + (int)local + (first_ovfl ? 4 : 0);

    /* Check if cell fits in current page */
    int avail = w->cur_content_end - w->cur_ptr_end - 2; /* -2 for cell ptr */
    if (avail < cell_total) {
        /* Flush current page */
        if (flush_leaf_page(w, rowid - 1) != 0) return -1;
        init_leaf_page(w);
    }

    /* Write cell content at end of page (growing down) */
    w->cur_content_end -= cell_total;
    uint8_t *dst = w->cur_page + w->cur_content_end;
    memcpy(dst, cell_hdr, (size_t)hdr_len);
    memcpy(dst + hdr_len, w->rec.data, (size_t)local);
    if (first_ovfl)
        write_be32(dst + hdr_len + (int)local, first_ovfl);

    /* Write cell pointer */
    write_be16(w->cur_page + w->cur_ptr_end,
               (uint16_t)w->cur_content_end);
    w->cur_ptr_end += 2;
    w->cur_n_cells++;

    return 0;
}

const char *sqlfmt_writer_errmsg(SqlfmtWriter *w) {
    return w->errmsg;
}

/* Write the interior levels over the finished leaves, bottom-up until one page
   covers everything, and return the root page, or 0 on error. Each level
   spreads its children evenly over the fewest pages that hold them, so every
   interior page has at least two children. */
static uint32_t write_interior_levels(SqlfmtWriter *w) {
    WriterChild *level = w->leaves;
    int n_level = w->n_leaves;

    while (n_level > 1) {
        int n_pages = (n_level + WRITER_INTERIOR_FANOUT - 1) /
                      WRITER_INTERIOR_FANOUT;
        int base = n_level / n_pages;
        int extra = n_level % n_pages;
        int child = 0;

        for (int p = 0; p < n_pages; p++) {
            int n_children = base + (p < extra ? 1 : 0);
            const WriterChild *kids = level + child;

            uint8_t ipage[WRITER_PAGE_SIZE];
            memset(ipage, 0, WRITER_PAGE_SIZE);
            ipage[0] = 0x05; /* table B-tree interior */
            write_be16(ipage + 3, (uint16_t)(n_children - 1));
            /* right_child = last child of this page */
            write_be32(ipage + 8, kids[n_children - 1].page_no);

            int ptr_off = 12; /* cell pointers start after 12-byte header */
            int content_end = WRITER_PAGE_SIZE;
            for (int i = 0; i < n_children - 1; i++) {
                /* Interior cell: 4-byte child page + rowid varint */
                uint8_t cell[13];
                write_be32(cell, kids[i].page_no);
                int clen = 4 + write_varint(cell + 4, kids[i].max_rowid);

                content_end -= clen;
                memcpy(ipage + content_end, cell, (size_t)clen);
                write_be16(ipage + ptr_off, (uint16_t)content_end);
                ptr_off += 2;
            }
            write_be16(ipage + 5, (uint16_t)content_end); /* content area start */

            uint32_t page_no = writer_append_page(w, ipage);
            if (page_no == 0) return 0;

            /* Parent p replaces an entry at or before its own first child, so
               the level is rewritten in place. */
            int64_t max_rowid = kids[n_children - 1].max_rowid;
            level[p].page_no = page_no;
            level[p].max_rowid = max_rowid;
            child += n_children;
        }
        n_level = n_pages;
    }
    return level[0].page_no;
}

int sqlfmt_writer_finish(SqlfmtWriter *w) {
    if (w->failed) return -1;

    /* An empty table still has a root: one leaf without cells. */
    if ((w->cur_n_cells > 0 || w->n_leaves == 0) &&
        flush_leaf_page(w, w->next_rowid - 1) != 0)
        return -1;
    uint32_t data_root = write_interior_levels(w);
    if (data_root == 0) return -1;

    /* Build the sqlite_master record:
       (type="table", name=table_name, tbl_name=table_name,
        rootpage=data_root, sql=create_sql) */
    GrowBuf sql = {0};
    gbuf_append_str(&sql, "CREATE TABLE ");
    gbuf_append_ident(&sql, w->table_name);
    gbuf_append_str(&sql, " (");
    for (int c = 0; c < w->n_cols; c++) {
        if (c > 0) gbuf_append_str(&sql, ", ");
        gbuf_append_ident(&sql, w->col_names[c]);
        gbuf_append_str(&sql, " ");
        gbuf_append_str(&sql, w->col_types[c]);
    }
    gbuf_append_str(&sql, ")");

    int64_t type_len = 5; /* "table" */
    int64_t name_len = (int64_t)strlen(w->table_name);
    int64_t sql_len = sql.len;

    int st_rootpage;
    if (data_root <= 127) st_rootpage = 1;
    else if (data_root <= 32767) st_rootpage = 2;
    else st_rootpage = 4;

    /* Record header: its own size, then one serial type per field. The size
       varint counts itself, so settle its width before writing it. */
    uint8_t types_buf[5 * 9];
    int types_len = 0;
    types_len += write_varint(types_buf + types_len, 13 + 2 * type_len);
    types_len += write_varint(types_buf + types_len, 13 + 2 * name_len);
    types_len += write_varint(types_buf + types_len, 13 + 2 * name_len);
    types_len += write_varint(types_buf + types_len, st_rootpage);
    types_len += write_varint(types_buf + types_len, 13 + 2 * sql_len);
    uint8_t size_buf[9];
    int size_len = write_varint(size_buf, types_len + 1);
    if (size_len > 1) size_len = write_varint(size_buf, types_len + size_len);

    GrowBuf *schema_rec = &w->rec;
    schema_rec->len = 0;
    gbuf_append(schema_rec, size_buf, size_len);
    gbuf_append(schema_rec, types_buf, types_len);
    gbuf_append(schema_rec, "table", type_len);
    gbuf_append(schema_rec, w->table_name, name_len);
    gbuf_append(schema_rec, w->table_name, name_len);
    gbuf_append_be(schema_rec, data_root, (int)serial_type_len(st_rootpage));
    gbuf_append(schema_rec, sql.data, sql_len);
    int oom = sql.oom || schema_rec->oom;
    free(sql.data);
    if (oom) return writer_fail(w, "out of memory");

    /* Cell for sqlite_master: payload_size + rowid(=1) + local payload
       + [first overflow page number when the record spills]. */
    int64_t schema_local = sqlfmt_local_payload(WRITER_PAGE_SIZE, schema_rec->len);
    uint32_t schema_ovfl = 0;
    if (schema_local < schema_rec->len) {
        schema_ovfl = write_overflow_chain(w, schema_rec->data + schema_local,
                                           schema_rec->len - schema_local);
        if (schema_ovfl == 0) return -1;
    }

    uint8_t cell_hdr[18];
    int cell_hdr_len = 0;
    cell_hdr_len += write_varint(cell_hdr, schema_rec->len);
    cell_hdr_len += write_varint(cell_hdr + cell_hdr_len, 1); /* rowid */
    int cell_total = cell_hdr_len + (int)schema_local + (schema_ovfl ? 4 : 0);

    /* Page 1 carries the 100-byte database header ahead of its B-tree header,
       so it holds a smaller cell than any other leaf. A cell that does not fit
       goes on a leaf of its own, and page 1 becomes an interior page whose
       only child is that leaf. */
    int on_page1 = cell_total <= WRITER_PAGE_SIZE - 100 - 8 - 2;
    uint8_t schema_leaf[WRITER_PAGE_SIZE];
    uint8_t page1[WRITER_PAGE_SIZE];
    memset(page1, 0, WRITER_PAGE_SIZE);

    uint8_t *cell_page = on_page1 ? page1 : schema_leaf;
    int btree_off = on_page1 ? 100 : 0;
    if (!on_page1) memset(schema_leaf, 0, WRITER_PAGE_SIZE);

    int cell_at = WRITER_PAGE_SIZE - cell_total;
    memcpy(cell_page + cell_at, cell_hdr, (size_t)cell_hdr_len);
    memcpy(cell_page + cell_at + cell_hdr_len, schema_rec->data,
           (size_t)schema_local);
    if (schema_ovfl)
        write_be32(cell_page + cell_at + cell_hdr_len + (int)schema_local,
                   schema_ovfl);

    cell_page[btree_off] = 0x0D; /* leaf table B-tree */
    write_be16(cell_page + btree_off + 1, 0); /* first freeblock */
    write_be16(cell_page + btree_off + 3, 1); /* 1 cell */
    write_be16(cell_page + btree_off + 5, (uint16_t)cell_at);
    cell_page[btree_off + 7] = 0; /* fragmented bytes */
    write_be16(cell_page + btree_off + 8, (uint16_t)cell_at); /* cell pointer */

    if (!on_page1) {
        uint32_t leaf_no = writer_append_page(w, schema_leaf);
        if (leaf_no == 0) return -1;

        page1[100] = 0x05; /* interior table B-tree */
        write_be16(page1 + 101, 0); /* first freeblock */
        write_be16(page1 + 103, 0); /* no cells: the leaf is the right child */
        write_be16(page1 + 105, WRITER_PAGE_SIZE);
        page1[107] = 0; /* fragmented bytes */
        write_be32(page1 + 108, leaf_no);
    }

    /* Database header (first 100 bytes) */
    memcpy(page1, "SQLite format 3\000", 16);
    write_be16(page1 + 16, WRITER_PAGE_SIZE); /* page size */
    page1[18] = 1;  /* file format write version */
    page1[19] = 1;  /* file format read version */
    page1[20] = 0;  /* reserved space */
    page1[21] = 64; /* max embedded payload fraction */
    page1[22] = 32; /* min embedded payload fraction */
    page1[23] = 32; /* leaf payload fraction */
    write_be32(page1 + 24, 1); /* file change counter */
    write_be32(page1 + 28, w->next_page_no - 1); /* database size in pages */
    write_be32(page1 + 44, 4); /* schema format number */
    write_be32(page1 + 56, 1); /* text encoding: UTF-8 */
    write_be32(page1 + 96, 3047000); /* SQLite version number (3.47.0) */

    if (writer_put_page(w, 1, page1) != 0) return -1;

    /* Buffered bytes reach the disk here, so a full disk can show up here. */
    FILE *fp = w->fp;
    w->fp = NULL;
    errno = 0;
    return fclose(fp) == 0 ? 0 : writer_fail_io(w);
}

void sqlfmt_writer_close(SqlfmtWriter *w) {
    if (!w) return;
    if (w->fp) fclose(w->fp);
    free(w->table_name);
    for (int i = 0; i < w->n_cols; i++) {
        free(w->col_names[i]);
        free(w->col_types[i]);
        free(w->cur_row[i].text);
    }
    free(w->rec.data);
    free(w->leaves);
    free(w);
}
