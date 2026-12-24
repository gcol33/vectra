#include "vec_regex.h"
#include "utf8.h"
#include "unicode_tables.h"
#include <setjmp.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ------------------------------------------------------------------ */
/*  Limits                                                             */
/* ------------------------------------------------------------------ */

#define RE_DUP_MAX       255      /* largest count in {m,n}, as in TRE */
#define RE_MAX_INSTS     200000   /* program size after expanding {m,n} */
#define RE_MAX_DEPTH     250      /* nested groups */
#define RE_MAX_THREADS   (1 << 20) /* live threads of a back-reference search */
#define RE_N_SLOTS       (2 * VEC_RE_MAX_GROUPS)

/* ------------------------------------------------------------------ */
/*  Compiled program                                                   */
/* ------------------------------------------------------------------ */

typedef enum {
    I_CHAR,     /* one literal character */
    I_ANY,      /* any character */
    I_SET,      /* a bracket expression or class escape */
    I_BACKREF,  /* the text group x matched */
    I_MATCH,
    I_SPLIT,    /* continue at x, then at y */
    I_JMP,
    I_SAVE,     /* record the position in slot x */
    I_CLEAR,    /* forget slots x .. y */
    I_ASSERT    /* zero-width test x */
} ReOp;

typedef enum {
    A_BOL, A_EOL, A_WORDB, A_NWORDB, A_WBEGIN, A_WEND
} ReAssert;

typedef struct {
    uint8_t  op;
    int32_t  x, y;
    uint32_t cp;      /* I_CHAR: the character */
    uint32_t lo, up;  /* I_CHAR, ignoring case: its lower and upper form */
} ReInst;

typedef struct { uint32_t lo, hi; } ReRange;

typedef struct {
    ReRange *r;
    int      n, cap;
    uint32_t classes;    /* bit k set: class VEC_UC_k belongs to the set */
    int      negate;
    uint8_t  ascii[16];  /* the final answer for code points below 128 */
} ReSet;

struct VecRegex {
    ReInst *prog;
    int     n, cap;
    ReSet  *sets;
    int     nsets, capsets;
    int     ngroups;
    int     icase;
    int     longest;      /* POSIX leftmost-longest (no lazy repetition) */
    int     has_backref;
    int     anchored;     /* every match starts at offset 0 */
    int     has_first;    /* first[] is meaningful: no match is empty */
    uint8_t first[256];   /* first[b]: a match can start with byte b */
    int     first_byte;   /* the only such byte, or -1 */
    char   *literal;      /* the pattern is this plain string, or NULL */
    int64_t literal_len;
};

/* ------------------------------------------------------------------ */
/*  Syntax tree                                                        */
/* ------------------------------------------------------------------ */

typedef enum {
    N_EMPTY, N_CHAR, N_ANY, N_SET, N_CAT, N_ALT, N_REP, N_GROUP, N_ASSERT,
    N_BACKREF
} NKind;

typedef struct Node Node;
struct Node {
    NKind    kind;
    uint32_t cp;        /* N_CHAR */
    int      idx;       /* N_SET: set; N_GROUP: group number, 0 if not
                           capturing; N_ASSERT: ReAssert; N_BACKREF: group */
    int      min, max;  /* N_REP; max < 0 is unbounded */
    int      lazy;      /* N_REP */
    int      g_first, g_last;  /* N_REP: the groups opened inside it, if
                                  g_first <= g_last */
    Node    *sub;       /* N_REP, N_GROUP */
    Node   **kids;      /* N_CAT, N_ALT */
    int      nkids, capkids;
};

typedef struct {
    const unsigned char *p, *end;
    VecRegex *re;
    void   **blocks;
    int      nblocks, capblocks;
    int      has_lazy;
    jmp_buf  jb;
    char    *err;
    size_t   errlen;
} Parser;

static void re_fail(Parser *P, const char *fmt, ...) {
    if (P->err && P->errlen > 0) {
        va_list ap;
        va_start(ap, fmt);
        vsnprintf(P->err, P->errlen, fmt, ap);
        va_end(ap);
    }
    longjmp(P->jb, 1);
}

/* Tree memory lives until the end of the compilation and is freed at once. */
static void *p_alloc(Parser *P, size_t size) {
    if (P->nblocks >= P->capblocks) {
        int cap = P->capblocks ? P->capblocks * 2 : 64;
        void **nb = (void **)realloc(P->blocks, (size_t)cap * sizeof(void *));
        if (!nb) re_fail(P, "out of memory");
        P->blocks = nb;
        P->capblocks = cap;
    }
    void *m = calloc(1, size ? size : 1);
    if (!m) re_fail(P, "out of memory");
    P->blocks[P->nblocks++] = m;
    return m;
}

static Node *mk_node(Parser *P, NKind kind) {
    Node *n = (Node *)p_alloc(P, sizeof(Node));
    n->kind = kind;
    return n;
}

static void node_add_kid(Parser *P, Node *n, Node *kid) {
    if (n->nkids >= n->capkids) {
        int cap = n->capkids ? n->capkids * 2 : 4;
        Node **nk = (Node **)p_alloc(P, (size_t)cap * sizeof(Node *));
        if (n->nkids) memcpy(nk, n->kids, (size_t)n->nkids * sizeof(Node *));
        n->kids = nk;
        n->capkids = cap;
    }
    n->kids[n->nkids++] = kid;
}

/* ------------------------------------------------------------------ */
/*  Character sets                                                     */
/* ------------------------------------------------------------------ */

static int set_new(Parser *P) {
    VecRegex *re = P->re;
    if (re->nsets >= re->capsets) {
        int cap = re->capsets ? re->capsets * 2 : 8;
        ReSet *ns = (ReSet *)realloc(re->sets, (size_t)cap * sizeof(ReSet));
        if (!ns) re_fail(P, "out of memory");
        re->sets = ns;
        re->capsets = cap;
    }
    memset(&re->sets[re->nsets], 0, sizeof(ReSet));
    return re->nsets++;
}

static void set_add_range(Parser *P, int si, uint32_t lo, uint32_t hi) {
    ReSet *st = &P->re->sets[si];
    if (st->n >= st->cap) {
        int cap = st->cap ? st->cap * 2 : 8;
        ReRange *nr = (ReRange *)realloc(st->r, (size_t)cap * sizeof(ReRange));
        if (!nr) re_fail(P, "out of memory");
        st->r = nr;
        st->cap = cap;
    }
    st->r[st->n].lo = lo;
    st->r[st->n].hi = hi;
    st->n++;
}

static int range_cmp(const void *a, const void *b) {
    const ReRange *x = (const ReRange *)a, *y = (const ReRange *)b;
    return (x->lo < y->lo) ? -1 : (x->lo > y->lo) ? 1 : 0;
}

/* Membership before negation and case folding. */
static int set_has(const ReSet *st, uint32_t c) {
    int lo = 0, hi = st->n - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        if (c < st->r[mid].lo) hi = mid - 1;
        else if (c > st->r[mid].hi) lo = mid + 1;
        else return 1;
    }
    for (int k = 0; k < VEC_UC_N_CLASSES; k++)
        if (((st->classes >> k) & 1) && vec_uc_is(k, c)) return 1;
    return 0;
}

static int set_match_slow(const ReSet *st, int icase, uint32_t c) {
    int in = set_has(st, c);
    if (!in && icase) {
        uint32_t l = vec_uc_tolower(c), u = vec_uc_toupper(c);
        in = (l != c && set_has(st, l)) || (u != c && set_has(st, u));
    }
    return in != st->negate;
}

/* Sort and merge the ranges, then tabulate the ASCII answers. */
static void set_finish(ReSet *st, int icase) {
    if (st->n > 1) {
        qsort(st->r, (size_t)st->n, sizeof(ReRange), range_cmp);
        int w = 0;
        for (int i = 1; i < st->n; i++) {
            if (st->r[i].lo <= st->r[w].hi + 1) {
                if (st->r[i].hi > st->r[w].hi) st->r[w].hi = st->r[i].hi;
            } else {
                st->r[++w] = st->r[i];
            }
        }
        st->n = w + 1;
    }
    memset(st->ascii, 0, sizeof(st->ascii));
    for (uint32_t c = 0; c < 128; c++)
        if (set_match_slow(st, icase, c))
            st->ascii[c >> 3] |= (uint8_t)(1u << (c & 7));
}

static inline int set_match(const VecRegex *re, const ReSet *st, uint32_t c) {
    if (c < 128) return (st->ascii[c >> 3] >> (c & 7)) & 1;
    return set_match_slow(st, re->icase, c);
}

/* ------------------------------------------------------------------ */
/*  Parser                                                             */
/* ------------------------------------------------------------------ */

static Node *parse_alt(Parser *P, int depth);

static uint32_t parse_char(Parser *P) {
    uint32_t cp;
    P->p += vec_utf8_decode(P->p, P->end, &cp);
    return cp;
}

static Node *mk_char(Parser *P, uint32_t cp) {
    Node *n = mk_node(P, N_CHAR);
    n->cp = cp;
    return n;
}

static Node *mk_class_set(Parser *P, uint32_t classes, int underscore,
                          int negate) {
    Node *n = mk_node(P, N_SET);
    n->idx = set_new(P);
    P->re->sets[n->idx].classes = classes;
    P->re->sets[n->idx].negate = negate;
    if (underscore) set_add_range(P, n->idx, '_', '_');
    return n;
}

static int hex_val(unsigned char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

/* \xHH or \x{H...}, the x already consumed. */
static uint32_t parse_hex(Parser *P) {
    uint32_t v = 0;
    if (P->p < P->end && *P->p == '{') {
        P->p++;
        int digits = 0;
        while (P->p < P->end && hex_val(*P->p) >= 0) {
            v = v * 16 + (uint32_t)hex_val(*P->p++);
            if (v > 0x10FFFF) re_fail(P, "Invalid character code in \\x{}");
            digits++;
        }
        if (!digits || P->p >= P->end || *P->p != '}')
            re_fail(P, "Invalid \\x{} escape");
        P->p++;
        return v;
    }
    for (int i = 0; i < 2 && P->p < P->end && hex_val(*P->p) >= 0; i++)
        v = v * 16 + (uint32_t)hex_val(*P->p++);
    return v;
}

/* A sequence of literal characters p[0..n). */
static Node *mk_literal_run(Parser *P, const unsigned char *p,
                            const unsigned char *end) {
    Node *cat = mk_node(P, N_CAT);
    while (p < end) {
        uint32_t cp;
        p += vec_utf8_decode(p, end, &cp);
        node_add_kid(P, cat, mk_char(P, cp));
    }
    return cat;
}

static Node *parse_escape(Parser *P) {
    if (P->p >= P->end) re_fail(P, "Trailing backslash");
    unsigned char c = *P->p;
    const uint32_t word  = (1u << VEC_UC_ALNUM);
    const uint32_t space = (1u << VEC_UC_SPACE);
    const uint32_t digit = (1u << VEC_UC_DIGIT);
    Node *n;
    switch (c) {
    case 'w': P->p++; return mk_class_set(P, word, 1, 0);
    case 'W': P->p++; return mk_class_set(P, word, 1, 1);
    case 's': P->p++; return mk_class_set(P, space, 0, 0);
    case 'S': P->p++; return mk_class_set(P, space, 0, 1);
    case 'd': P->p++; return mk_class_set(P, digit, 0, 0);
    case 'D': P->p++; return mk_class_set(P, digit, 0, 1);
    case 'b': case 'B': case '<': case '>':
        P->p++;
        n = mk_node(P, N_ASSERT);
        n->idx = (c == 'b') ? A_WORDB : (c == 'B') ? A_NWORDB
               : (c == '<') ? A_WBEGIN : A_WEND;
        return n;
    case 't': P->p++; return mk_char(P, '\t');
    case 'n': P->p++; return mk_char(P, '\n');
    case 'r': P->p++; return mk_char(P, '\r');
    case 'f': P->p++; return mk_char(P, '\f');
    case 'a': P->p++; return mk_char(P, 7);
    case 'e': P->p++; return mk_char(P, 27);
    case 'x': P->p++; return mk_char(P, parse_hex(P));
    case 'Q': {
        P->p++;
        const unsigned char *start = P->p, *q = P->p;
        while (q < P->end && !(q[0] == '\\' && q + 1 < P->end && q[1] == 'E'))
            q++;
        n = mk_literal_run(P, start, q);
        P->p = (q < P->end) ? q + 2 : q;
        return n;
    }
    default:
        break;
    }
    if (c >= '1' && c <= '9') {
        int g = c - '0';
        if (g > P->re->ngroups) re_fail(P, "Invalid back reference");
        P->p++;
        n = mk_node(P, N_BACKREF);
        n->idx = g;
        P->re->has_backref = 1;
        return n;
    }
    return mk_char(P, parse_char(P));
}

/* A bracket expression, the opening [ already consumed. A backslash is an
   ordinary character inside it, as in POSIX. */
static Node *parse_bracket(Parser *P) {
    Node *n = mk_node(P, N_SET);
    int si = set_new(P);
    n->idx = si;
    if (P->p < P->end && *P->p == '^') {
        P->re->sets[si].negate = 1;
        P->p++;
    }
    int first = 1;
    for (;;) {
        if (P->p >= P->end) re_fail(P, "Missing ']'");
        if (*P->p == ']' && !first) { P->p++; break; }
        first = 0;
        if (*P->p == '[' && P->p + 1 < P->end &&
            (P->p[1] == ':' || P->p[1] == '=' || P->p[1] == '.')) {
            unsigned char kind = P->p[1];
            const unsigned char *name = P->p + 2, *q = name;
            while (q + 1 < P->end && !(q[0] == kind && q[1] == ']')) q++;
            if (q + 1 >= P->end) re_fail(P, "Missing ']'");
            if (kind != ':') re_fail(P, "Unknown collating element");
            int cls = vec_uc_class_by_name((const char *)name,
                                           (size_t)(q - name));
            if (cls < 0) re_fail(P, "Unknown character class name");
            P->re->sets[si].classes |= (1u << cls);
            P->p = q + 2;
            continue;
        }
        uint32_t lo = parse_char(P), hi = lo;
        if (P->p + 1 < P->end && P->p[0] == '-' && P->p[1] != ']') {
            P->p++;
            if (*P->p == '[' && P->p + 1 < P->end &&
                (P->p[1] == ':' || P->p[1] == '=' || P->p[1] == '.'))
                re_fail(P, "Invalid character range");
            hi = parse_char(P);
            if (hi < lo) re_fail(P, "Invalid character range");
        }
        set_add_range(P, si, lo, hi);
    }
    return n;
}

/* {m}, {m,}, {,n} or {m,n}, the opening { already consumed. */
static void parse_interval(Parser *P, int *min_out, int *max_out) {
    int min = 0, max = -1, have_min = 0, have_max = 0, comma = 0;
    while (P->p < P->end && *P->p >= '0' && *P->p <= '9') {
        min = min * 10 + (*P->p++ - '0');
        have_min = 1;
        if (min > RE_DUP_MAX) re_fail(P, "Invalid contents of {}");
    }
    if (P->p < P->end && *P->p == ',') {
        comma = 1;
        P->p++;
        max = 0;
        while (P->p < P->end && *P->p >= '0' && *P->p <= '9') {
            max = max * 10 + (*P->p++ - '0');
            have_max = 1;
            if (max > RE_DUP_MAX) re_fail(P, "Invalid contents of {}");
        }
        if (!have_max) max = -1;
    } else {
        max = min;
    }
    if (P->p >= P->end) re_fail(P, "Missing '}'");
    if (*P->p != '}') re_fail(P, "Invalid contents of {}");
    P->p++;
    if (!have_min && !comma) re_fail(P, "Invalid contents of {}");
    if (max >= 0 && max < min) re_fail(P, "Invalid contents of {}");
    *min_out = min;
    *max_out = max;
}

static Node *parse_atom(Parser *P, int depth) {
    unsigned char c = *P->p;
    Node *n;
    switch (c) {
    case '(': {
        if (depth >= RE_MAX_DEPTH) re_fail(P, "Groups nested too deeply");
        P->p++;
        n = mk_node(P, N_GROUP);
        if (P->p < P->end && P->p[0] == '?') {
            /* (?:...) groups without capturing and (?) is empty; the other
               (?...) forms are not part of this syntax. */
            unsigned char q = (P->p + 1 < P->end) ? P->p[1] : 0;
            if (q != ':' && q != ')')
                re_fail(P, "Unsupported group syntax '(?'");
            P->p += (q == ':') ? 2 : 1;
            n->idx = 0;
        } else {
            n->idx = ++P->re->ngroups;
        }
        n->sub = parse_alt(P, depth + 1);
        if (P->p >= P->end || *P->p != ')') re_fail(P, "Missing ')'");
        P->p++;
        return n;
    }
    case '[':
        P->p++;
        return parse_bracket(P);
    case '.':
        P->p++;
        return mk_node(P, N_ANY);
    case '^':
        P->p++;
        n = mk_node(P, N_ASSERT);
        n->idx = A_BOL;
        return n;
    case '$':
        P->p++;
        n = mk_node(P, N_ASSERT);
        n->idx = A_EOL;
        return n;
    case '\\':
        P->p++;
        return parse_escape(P);
    case '*': case '+': case '?': case '{':
        /* A repetition with nothing before it repeats the empty string. */
        return mk_node(P, N_EMPTY);
    default:
        return mk_char(P, parse_char(P));
    }
}

/* A repetition of an assertion is the assertion: TRE does not let a
   repeated `^` or `$` be skipped, so `^*a` still matches at the start only. */
static Node *mk_rep(Parser *P, Node *sub, int min, int max) {
    if (sub->kind == N_ASSERT) return sub;
    Node *n = mk_node(P, N_REP);
    n->sub = sub;
    n->min = min;
    n->max = max;
    return n;
}

static Node *parse_piece(Parser *P, int depth) {
    int g_before = P->re->ngroups;
    Node *atom = parse_atom(P, depth);
    int g_first = g_before + 1, g_last = P->re->ngroups;
    /* What the previous operator was: nothing, one of * + ?, a lazy mark,
       or an interval. */
    enum { Q_NONE, Q_SIMPLE, Q_LAZY, Q_INTERVAL } last = Q_NONE;
    int stacked = 0;
    while (P->p < P->end) {
        unsigned char c = *P->p;
        if ((c == '*' || c == '+' || c == '?' || c == '{') &&
            ++stacked > RE_MAX_DEPTH)
            re_fail(P, "Too many repetition operators");
        if (c == '?' && (last == Q_SIMPLE || last == Q_INTERVAL)) {
            P->p++;
            atom->lazy = 1;
            P->has_lazy = 1;
            last = Q_LAZY;
        } else if (c == '*' || c == '+' || c == '?') {
            if (last != Q_NONE)
                re_fail(P, "Invalid use of repetition operators");
            P->p++;
            atom = mk_rep(P, atom, (c == '+') ? 1 : 0, (c == '?') ? 1 : -1);
            atom->g_first = g_first;
            atom->g_last = g_last;
            last = Q_SIMPLE;
        } else if (c == '{') {
            int min, max;
            P->p++;
            parse_interval(P, &min, &max);
            atom = mk_rep(P, atom, min, max);
            atom->g_first = g_first;
            atom->g_last = g_last;
            last = Q_INTERVAL;
        } else {
            break;
        }
    }
    return atom;
}

static Node *parse_branch(Parser *P, int depth) {
    Node *cat = mk_node(P, N_CAT);
    while (P->p < P->end) {
        unsigned char c = *P->p;
        if (c == '|' || (c == ')' && depth > 0)) break;
        node_add_kid(P, cat, parse_piece(P, depth));
    }
    return cat;
}

static Node *parse_alt(Parser *P, int depth) {
    Node *first = parse_branch(P, depth);
    if (P->p >= P->end || *P->p != '|') return first;
    Node *alt = mk_node(P, N_ALT);
    node_add_kid(P, alt, first);
    while (P->p < P->end && *P->p == '|') {
        P->p++;
        node_add_kid(P, alt, parse_branch(P, depth));
    }
    return alt;
}

/* ------------------------------------------------------------------ */
/*  Code generation                                                    */
/* ------------------------------------------------------------------ */

static int emit(Parser *P, ReOp op, int32_t x, int32_t y) {
    VecRegex *re = P->re;
    if (re->n >= RE_MAX_INSTS) re_fail(P, "Regular expression too large");
    if (re->n >= re->cap) {
        int cap = re->cap ? re->cap * 2 : 32;
        ReInst *np = (ReInst *)realloc(re->prog, (size_t)cap * sizeof(ReInst));
        if (!np) re_fail(P, "out of memory");
        re->prog = np;
        re->cap = cap;
    }
    ReInst *in = &re->prog[re->n];
    memset(in, 0, sizeof(*in));
    in->op = (uint8_t)op;
    in->x = x;
    in->y = y;
    return re->n++;
}

/* A split that tries `first` before `second`. */
static void set_split(VecRegex *re, int at, int first, int second) {
    re->prog[at].x = first;
    re->prog[at].y = second;
}

static void gen(Parser *P, const Node *n);

/* One round of a repetition. The groups inside it start the round unset, so
   after the last round a group reports what it matched in that round only:
   "(a|(b))*" on "ba" leaves the inner group unset, as in TRE. */
static void gen_round(Parser *P, const Node *rep) {
    int first = rep->g_first, last = rep->g_last;
    if (last >= VEC_RE_MAX_GROUPS) last = VEC_RE_MAX_GROUPS - 1;
    if (first >= 1 && first <= last)
        emit(P, I_CLEAR, 2 * first, 2 * last + 1);
    gen(P, rep->sub);
}

static void gen(Parser *P, const Node *n) {
    VecRegex *re = P->re;
    switch (n->kind) {
    case N_EMPTY:
        break;
    case N_CHAR: {
        int i = emit(P, I_CHAR, 0, 0);
        re->prog[i].cp = n->cp;
        re->prog[i].lo = vec_uc_tolower(n->cp);
        re->prog[i].up = vec_uc_toupper(n->cp);
        break;
    }
    case N_ANY:
        emit(P, I_ANY, 0, 0);
        break;
    case N_SET:
        emit(P, I_SET, n->idx, 0);
        break;
    case N_ASSERT:
        emit(P, I_ASSERT, n->idx, 0);
        break;
    case N_BACKREF:
        emit(P, I_BACKREF, n->idx, 0);
        break;
    case N_CAT:
        for (int i = 0; i < n->nkids; i++) gen(P, n->kids[i]);
        break;
    case N_ALT: {
        /* split L1, L2; L1: kid; jmp end; L2: split ...; the last kid falls
           through to end. */
        int *jumps = (int *)p_alloc(P, (size_t)n->nkids * sizeof(int));
        for (int i = 0; i < n->nkids; i++) {
            int split = -1;
            if (i < n->nkids - 1) split = emit(P, I_SPLIT, 0, 0);
            gen(P, n->kids[i]);
            if (i < n->nkids - 1) {
                jumps[i] = emit(P, I_JMP, 0, 0);
                set_split(re, split, split + 1, re->n);
            }
        }
        for (int i = 0; i < n->nkids - 1; i++) re->prog[jumps[i]].x = re->n;
        break;
    }
    case N_GROUP: {
        int capture = (n->idx >= 1 && n->idx < VEC_RE_MAX_GROUPS);
        if (capture) emit(P, I_SAVE, 2 * n->idx, 0);
        gen(P, n->sub);
        if (capture) emit(P, I_SAVE, 2 * n->idx + 1, 0);
        break;
    }
    case N_REP: {
        /* The mandatory copies, then either a loop or the optional copies.
           A greedy split prefers another round, a lazy one prefers to
           leave. The loop is "one round, then back or out", entered through
           a split of its own when no round is mandatory: a round that
           matches the empty string then leaves the loop with its groups
           set, as in "(a*)*" on "b", where the group is the empty string at
           0 and a back-reference to it matches. */
        int min = n->min;
        if (n->max < 0) {
            int enter = (min == 0) ? emit(P, I_SPLIT, 0, 0) : -1;
            for (int i = 0; i < min - 1; i++) gen_round(P, n);
            int start = re->n;
            gen_round(P, n);
            int split = emit(P, I_SPLIT, 0, 0);
            if (n->lazy) set_split(re, split, re->n, start);
            else         set_split(re, split, start, re->n);
            if (enter >= 0) {
                if (n->lazy) set_split(re, enter, re->n, enter + 1);
                else         set_split(re, enter, enter + 1, re->n);
            }
        } else {
            for (int i = 0; i < min; i++) gen_round(P, n);
            int nopt = n->max - min;
            int *splits = (int *)p_alloc(P, (size_t)(nopt + 1) * sizeof(int));
            for (int i = 0; i < nopt; i++) {
                splits[i] = emit(P, I_SPLIT, 0, 0);
                gen_round(P, n);
            }
            for (int i = 0; i < nopt; i++) {
                if (n->lazy) set_split(re, splits[i], re->n, splits[i] + 1);
                else         set_split(re, splits[i], splits[i] + 1, re->n);
            }
        }
        break;
    }
    }
}

/* Mark in tbl the bytes a match of n can start with. Returns 1 if n can
   match the empty string, 0 if it cannot, and -1 if a match can start with
   any byte. Above ASCII the answer is kept coarse: a set, or a character
   compared without regard to case, admits every byte from 0x80 up. */
static int first_bytes(const VecRegex *re, const Node *n, uint8_t *tbl) {
    switch (n->kind) {
    case N_EMPTY:
    case N_ASSERT:
        return 1;
    case N_CHAR: {
        if (n->cp >= VEC_UTF8_INVALID) {
            tbl[n->cp - VEC_UTF8_INVALID] = 1;
            return 0;
        }
        unsigned char enc[4];
        vec_utf8_encode(n->cp, enc);
        tbl[enc[0]] = 1;
        if (re->icase) {
            uint32_t l = vec_uc_tolower(n->cp), u = vec_uc_toupper(n->cp);
            for (uint32_t c = 0; c < 128; c++)
                if (vec_uc_tolower(c) == l || vec_uc_toupper(c) == u)
                    tbl[c] = 1;
            memset(tbl + 128, 1, 128);
        }
        return 0;
    }
    case N_SET: {
        const ReSet *st = &re->sets[n->idx];
        for (int c = 0; c < 128; c++)
            if ((st->ascii[c >> 3] >> (c & 7)) & 1) tbl[c] = 1;
        memset(tbl + 128, 1, 128);
        return 0;
    }
    case N_GROUP:
        return first_bytes(re, n->sub, tbl);
    case N_REP: {
        int r = first_bytes(re, n->sub, tbl);
        return (r < 0) ? -1 : (n->min == 0 || r);
    }
    case N_CAT:
        for (int i = 0; i < n->nkids; i++) {
            int r = first_bytes(re, n->kids[i], tbl);
            if (r <= 0) return r;
        }
        return 1;
    case N_ALT: {
        int nullable = 0;
        for (int i = 0; i < n->nkids; i++) {
            int r = first_bytes(re, n->kids[i], tbl);
            if (r < 0) return -1;
            nullable |= r;
        }
        return nullable;
    }
    default:   /* N_ANY, N_BACKREF */
        return -1;
    }
}

/* Whether every match of n has to start at the beginning of the string. */
static int starts_bol(const Node *n) {
    switch (n->kind) {
    case N_ASSERT: return n->idx == A_BOL;
    case N_GROUP:  return starts_bol(n->sub);
    case N_REP:    return (n->min >= 1) ? starts_bol(n->sub) : 0;
    case N_CAT:    return n->nkids ? starts_bol(n->kids[0]) : 0;
    case N_ALT:
        for (int i = 0; i < n->nkids; i++)
            if (!starts_bol(n->kids[i])) return 0;
        return 1;
    default:
        return 0;
    }
}

/* Whether n is a plain sequence of characters. */
static int is_literal_run(const Node *n) {
    if (n->kind == N_CHAR) return n->cp < VEC_UTF8_INVALID;
    if (n->kind != N_CAT) return 0;
    for (int i = 0; i < n->nkids; i++)
        if (!is_literal_run(n->kids[i])) return 0;
    return 1;
}

static void literal_bytes(const Node *n, unsigned char *out, int64_t *len) {
    if (n->kind == N_CHAR) {
        *len += vec_utf8_encode(n->cp, out + *len);
        return;
    }
    for (int i = 0; i < n->nkids; i++) literal_bytes(n->kids[i], out, len);
}

VecRegex *vec_regex_compile(const char *pattern, int flags,
                            char *err, size_t errlen) {
    Parser P;
    memset(&P, 0, sizeof(P));
    P.err = err;
    P.errlen = errlen;
    if (err && errlen > 0) err[0] = '\0';

    VecRegex *re = (VecRegex *)calloc(1, sizeof(VecRegex));
    if (!re) {
        if (err && errlen > 0) snprintf(err, errlen, "out of memory");
        return NULL;
    }
    P.re = re;
    re->first_byte = -1;
    re->icase = (flags & VEC_RE_ICASE) != 0;

    if (setjmp(P.jb)) {
        for (int i = 0; i < P.nblocks; i++) free(P.blocks[i]);
        free(P.blocks);
        vec_regex_free(re);
        return NULL;
    }

    size_t plen = strlen(pattern);
    P.p = (const unsigned char *)pattern;
    P.end = P.p + plen;

    Node *root;
    if (flags & VEC_RE_LITERAL) {
        root = mk_literal_run(&P, P.p, P.end);
    } else {
        if (plen >= 4 && memcmp(pattern, "(?i)", 4) == 0) {
            re->icase = 1;
            P.p += 4;
        }
        root = parse_alt(&P, 0);
    }

    for (int i = 0; i < re->nsets; i++) set_finish(&re->sets[i], re->icase);

    re->longest = !P.has_lazy;
    re->anchored = starts_bol(root);
    if (first_bytes(re, root, re->first) == 0) {
        int n_first = 0;
        for (int b = 0; b < 256; b++) {
            if (!re->first[b]) continue;
            re->first_byte = b;
            n_first++;
        }
        if (n_first != 1) re->first_byte = -1;
        re->has_first = 1;
    }
    if (!re->icase) {
        if (is_literal_run(root)) {
            re->literal = (char *)malloc(plen + 1);
            if (!re->literal) re_fail(&P, "out of memory");
            re->literal_len = 0;
            literal_bytes(root, (unsigned char *)re->literal,
                          &re->literal_len);
        }
    }

    emit(&P, I_SAVE, 0, 0);
    gen(&P, root);
    emit(&P, I_SAVE, 1, 0);
    emit(&P, I_MATCH, 0, 0);

    for (int i = 0; i < P.nblocks; i++) free(P.blocks[i]);
    free(P.blocks);
    return re;
}

void vec_regex_free(VecRegex *re) {
    if (!re) return;
    for (int i = 0; i < re->nsets; i++) free(re->sets[i].r);
    free(re->sets);
    free(re->prog);
    free(re->literal);
    free(re);
}

int vec_regex_n_groups(const VecRegex *re) { return re->ngroups; }

/* ------------------------------------------------------------------ */
/*  Matching                                                           */
/* ------------------------------------------------------------------ */

/* The threads alive at one position, in priority order. A thread is a
   program counter, the group bounds it has recorded, and for a thread
   inside a back-reference the number of bytes of the group matched so far. */
typedef struct {
    int       n, cap;
    int32_t  *pc;
    int64_t  *aux;
    int64_t  *caps;   /* cap * RE_N_SLOTS */
    uint32_t  gen;    /* stamp of the marks that belong to this list */
} TList;

typedef struct {
    int32_t pc;
    int32_t slot;   /* >= 0: restore capbuf[slot] to old */
    int64_t old;
} StackEnt;

struct VecRegexScratch {
    TList     a, b;
    uint32_t *mark;     /* per pc: list stamp, the pc is on that list */
    uint32_t *cmark;    /* per pc: stamp of the closure that visited it */
    uint32_t  gen, cgen;
    StackEnt *stack;
    int       n_inst;
    int64_t   capbuf[RE_N_SLOTS];
    int64_t   best[RE_N_SLOTS];
};

static int tlist_reserve(TList *l, int cap) {
    if (cap <= l->cap) return 1;
    int32_t *pc = (int32_t *)realloc(l->pc, (size_t)cap * sizeof(int32_t));
    if (pc) l->pc = pc;
    int64_t *aux = (int64_t *)realloc(l->aux, (size_t)cap * sizeof(int64_t));
    if (aux) l->aux = aux;
    int64_t *caps = (int64_t *)realloc(
        l->caps, (size_t)cap * RE_N_SLOTS * sizeof(int64_t));
    if (caps) l->caps = caps;
    if (!pc || !aux || !caps) return 0;
    l->cap = cap;
    return 1;
}

VecRegexScratch *vec_regex_scratch_new(const VecRegex *re) {
    VecRegexScratch *sc = (VecRegexScratch *)calloc(1, sizeof(*sc));
    if (!sc) return NULL;
    size_t n = (size_t)re->n;
    sc->n_inst = re->n;
    sc->mark  = (uint32_t *)calloc(n, sizeof(uint32_t));
    sc->cmark = (uint32_t *)calloc(n, sizeof(uint32_t));
    sc->stack = (StackEnt *)malloc((RE_N_SLOTS * n + 8) * sizeof(StackEnt));
    if (!sc->mark || !sc->cmark || !sc->stack ||
        !tlist_reserve(&sc->a, re->n) || !tlist_reserve(&sc->b, re->n)) {
        vec_regex_scratch_free(sc);
        return NULL;
    }
    return sc;
}

void vec_regex_scratch_free(VecRegexScratch *sc) {
    if (!sc) return;
    free(sc->a.pc); free(sc->a.aux); free(sc->a.caps);
    free(sc->b.pc); free(sc->b.aux); free(sc->b.caps);
    free(sc->mark); free(sc->cmark); free(sc->stack);
    free(sc);
}

/* Start a list afresh under a new stamp. */
static void tlist_clear(VecRegexScratch *sc, TList *l) {
    l->n = 0;
    if (++sc->gen == 0) {
        memset(sc->mark, 0, (size_t)sc->n_inst * sizeof(uint32_t));
        sc->gen = 1;
    }
    l->gen = sc->gen;
}

static inline int is_word_cp(uint32_t c) {
    return c == '_' || vec_uc_is(VEC_UC_ALNUM, c);
}

static int assert_holds(int kind, const unsigned char *s, int64_t len,
                        int64_t pos) {
    if (kind == A_BOL) return pos == 0;
    if (kind == A_EOL) return pos == len;
    uint32_t c;
    int prev = 0, next = 0;
    if (pos > 0) {
        vec_utf8_decode_before(s, s + pos, &c);
        prev = is_word_cp(c);
    }
    if (pos < len) {
        vec_utf8_decode(s + pos, s + len, &c);
        next = is_word_cp(c);
    }
    switch (kind) {
    case A_WORDB:  return prev != next;
    case A_NWORDB: return prev == next;
    case A_WBEGIN: return !prev && next;
    default:       return prev && !next;
    }
}

static inline int char_eq(const VecRegex *re, uint32_t a, uint32_t b) {
    if (a == b) return 1;
    if (!re->icase) return 0;
    return vec_uc_tolower(a) == vec_uc_tolower(b) ||
           vec_uc_toupper(a) == vec_uc_toupper(b);
}

typedef struct {
    const VecRegex      *re;
    VecRegexScratch     *sc;
    const unsigned char *s;
    int64_t              len;
    int                  nslots;
    int                  per_closure;  /* back-references: see add_thread */
} Search;

static int tlist_push(Search *S, TList *l, int pc, int64_t aux) {
    if (l->n >= l->cap) {
        if (l->cap >= RE_MAX_THREADS) return 0;
        if (!tlist_reserve(l, l->cap * 2)) return 0;
    }
    l->pc[l->n] = pc;
    l->aux[l->n] = aux;
    memcpy(l->caps + (size_t)l->n * RE_N_SLOTS, S->sc->capbuf,
           (size_t)S->nslots * sizeof(int64_t));
    l->n++;
    return 1;
}

/* Add to list l the thread that stands at pc0 at position pos with the
 * group bounds in sc->capbuf: follow jumps, splits, saves and assertions
 * until an instruction that reads a character (or the match) is reached,
 * and put one thread on the list for each.
 *
 * A program counter is entered once per list, so the first thread to reach
 * it, the one of highest priority, keeps it: two threads at the same
 * instruction and position have the same future. That does not hold for a
 * pattern with back-references, where the future depends on the text the
 * groups hold. There (per_closure) every thread that reaches a reading
 * instruction stays, and the instructions passed on the way are entered once
 * per call, which is what ends a loop around an empty match.
 *
 * Returns 0 when the list cannot grow.
 */
static int add_thread(Search *S, TList *l, int pc0, int64_t pos) {
    const VecRegex *re = S->re;
    VecRegexScratch *sc = S->sc;
    int64_t *capbuf = sc->capbuf;
    int sp = 0;

    if (S->per_closure && ++sc->cgen == 0) {
        memset(sc->cmark, 0, (size_t)sc->n_inst * sizeof(uint32_t));
        sc->cgen = 1;
    }

    sc->stack[sp].pc = pc0;
    sc->stack[sp].slot = -1;
    sp++;

    while (sp > 0) {
        StackEnt e = sc->stack[--sp];
        if (e.slot >= 0) { capbuf[e.slot] = e.old; continue; }
        int pc = e.pc;
        for (;;) {
            const ReInst *in = &re->prog[pc];
            int reads = in->op <= I_MATCH;
            if (S->per_closure) {
                if (!reads) {
                    if (sc->cmark[pc] == sc->cgen) break;
                    sc->cmark[pc] = sc->cgen;
                }
            } else {
                if (sc->mark[pc] == l->gen) break;
                sc->mark[pc] = l->gen;
            }
            if (in->op == I_JMP) { pc = in->x; continue; }
            if (in->op == I_SPLIT) {
                sc->stack[sp].pc = in->y;
                sc->stack[sp].slot = -1;
                sp++;
                pc = in->x;
                continue;
            }
            if (in->op == I_SAVE) {
                if (in->x < S->nslots) {
                    sc->stack[sp].pc = 0;
                    sc->stack[sp].slot = in->x;
                    sc->stack[sp].old = capbuf[in->x];
                    sp++;
                    capbuf[in->x] = pos;
                }
                pc++;
                continue;
            }
            if (in->op == I_CLEAR) {
                for (int k = in->x; k <= in->y && k < S->nslots; k++) {
                    if (capbuf[k] < 0) continue;
                    sc->stack[sp].pc = 0;
                    sc->stack[sp].slot = k;
                    sc->stack[sp].old = capbuf[k];
                    sp++;
                    capbuf[k] = -1;
                }
                pc++;
                continue;
            }
            if (in->op == I_ASSERT) {
                if (!assert_holds(in->x, S->s, S->len, pos)) break;
                pc++;
                continue;
            }
            if (in->op == I_BACKREF) {
                int64_t so = capbuf[2 * in->x], eo = capbuf[2 * in->x + 1];
                /* A group that took no part stands for the empty string,
                   as it does in a replacement. */
                if (so < 0 || eo < 0 || so == eo) { pc++; continue; }
            }
            /* an instruction that reads a character, or the match */
            if (!tlist_push(S, l, pc, 0)) return 0;
            break;
        }
    }
    return 1;
}

/* Plain substring search for a pattern that is a literal string. */
static int literal_search(const VecRegex *re, const char *s, int64_t len,
                          int64_t from, int64_t *caps, int ncap) {
    int64_t m = re->literal_len, at = -1;
    if (m == 0) {
        at = from;
    } else {
        const char *p = s + from, *end = s + len;
        while (end - p >= m) {
            p = (const char *)memchr(p, re->literal[0], (size_t)(end - p - m + 1));
            if (!p) break;
            if (memcmp(p, re->literal, (size_t)m) == 0) { at = p - s; break; }
            p++;
        }
    }
    if (at < 0) return 0;
    for (int i = 0; i < 2 * ncap; i++) caps[i] = -1;
    if (ncap > 0) { caps[0] = at; caps[1] = at + m; }
    return 1;
}

int vec_regex_search(const VecRegex *re, VecRegexScratch *sc,
                     const char *str, int64_t len, int64_t from,
                     int64_t *caps, int ncap) {
    if (from > len) return 0;
    if (re->literal) return literal_search(re, str, len, from, caps, ncap);

    Search S;
    S.re = re;
    S.sc = sc;
    S.s = (const unsigned char *)str;
    S.len = len;
    int want = ncap < 1 ? 1 : ncap;
    if (want > VEC_RE_MAX_GROUPS) want = VEC_RE_MAX_GROUPS;
    if (re->has_backref) want = VEC_RE_MAX_GROUPS;
    S.nslots = 2 * want;
    S.per_closure = re->has_backref;

    const unsigned char *s = S.s;
    TList *cl = &sc->a, *nl = &sc->b;
    int64_t *best = sc->best;
    int matched = 0;
    int64_t pos = from;
    tlist_clear(sc, cl);

    for (;;) {
        if (!matched && (!re->anchored || pos == 0) &&
            (!re->has_first || (pos < len && re->first[s[pos]]))) {
            for (int i = 0; i < S.nslots; i++) sc->capbuf[i] = -1;
            if (!add_thread(&S, cl, 0, pos)) return -1;
        }
        if (cl->n == 0) {
            if (matched || pos >= len || re->anchored) break;
            /* No thread is alive: move on to the next character a match can
               start with. */
            if (re->first_byte >= 0) {
                const unsigned char *q = (const unsigned char *)memchr(
                    s + pos + 1, re->first_byte, (size_t)(len - pos - 1));
                if (!q) break;
                pos = q - s;
            } else {
                pos += vec_utf8_char_len(s + pos, s + len);
                if (re->has_first) {
                    while (pos < len && !re->first[s[pos]])
                        pos += vec_utf8_char_len(s + pos, s + len);
                    if (pos >= len) break;
                }
            }
            tlist_clear(sc, cl);
            continue;
        }

        uint32_t c = 0;
        int clen = 0;
        if (pos < len) clen = vec_utf8_decode(s + pos, s + len, &c);
        tlist_clear(sc, nl);

        for (int i = 0; i < cl->n; i++) {
            const int64_t *tc = cl->caps + (size_t)i * RE_N_SLOTS;
            if (matched && re->longest && tc[0] > best[0]) continue;
            int pc = cl->pc[i];
            const ReInst *in = &re->prog[pc];
            int ok;
            switch (in->op) {
            case I_MATCH:
                if (!re->longest) {
                    memcpy(best, tc, (size_t)S.nslots * sizeof(int64_t));
                    matched = 1;
                    i = cl->n;   /* threads of lower priority are dropped */
                } else if (!matched || tc[0] < best[0] ||
                           (tc[0] == best[0] &&
                            tc[1] > best[1])) {
                    memcpy(best, tc, (size_t)S.nslots * sizeof(int64_t));
                    matched = 1;
                }
                continue;
            case I_CHAR:
                ok = clen && (c == in->cp ||
                              (re->icase && (vec_uc_tolower(c) == in->lo ||
                                             vec_uc_toupper(c) == in->up)));
                break;
            case I_ANY:
                ok = clen > 0;
                break;
            case I_SET:
                ok = clen && set_match(re, &re->sets[in->x], c);
                break;
            default: {  /* I_BACKREF */
                if (!clen) continue;
                int64_t so = tc[2 * in->x], eo = tc[2 * in->x + 1];
                int64_t done = cl->aux[i];
                uint32_t gc;
                int glen = vec_utf8_decode(s + so + done, s + eo, &gc);
                if (!char_eq(re, c, gc)) continue;
                if (done + glen < eo - so) {
                    memcpy(sc->capbuf, tc, (size_t)S.nslots * sizeof(int64_t));
                    if (!tlist_push(&S, nl, pc, done + glen)) return -1;
                    continue;
                }
                ok = 1;
                break;
            }
            }
            if (!ok) continue;
            memcpy(sc->capbuf, tc, (size_t)S.nslots * sizeof(int64_t));
            if (!add_thread(&S, nl, pc + 1, pos + clen)) return -1;
        }

        if (pos >= len) break;
        TList *t = cl; cl = nl; nl = t;
        pos += clen;
    }

    if (!matched) return 0;
    for (int g = 0; g < ncap; g++) {
        if (2 * g + 1 < S.nslots) {
            caps[2 * g] = best[2 * g];
            caps[2 * g + 1] = best[2 * g + 1];
        } else {
            caps[2 * g] = caps[2 * g + 1] = -1;
        }
    }
    return 1;
}
