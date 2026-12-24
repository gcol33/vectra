#include "unicode_tables.h"
#include <stddef.h>
#include <string.h>

int vec_uc_is(int cls, uint32_t cp) {
    if (cp < 128) return (vec_uc_ascii_class[cp] >> cls) & 1;
    const VecUcClassTable *t = &vec_uc_class_tables[cls];
    int lo = 0, hi = t->n - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        if (cp < t->ranges[mid].lo) hi = mid - 1;
        else if (cp > t->ranges[mid].hi) lo = mid + 1;
        else return 1;
    }
    return 0;
}

int vec_uc_class_by_name(const char *name, size_t len) {
    for (int k = 0; k < VEC_UC_N_CLASSES; k++) {
        const char *nm = vec_uc_class_tables[k].name;
        if (strlen(nm) == len && memcmp(nm, name, len) == 0) return k;
    }
    return -1;
}

static uint32_t case_map(const VecUcCaseRun *runs, int n, uint32_t cp) {
    int lo = 0, hi = n - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        const VecUcCaseRun *r = &runs[mid];
        if (cp < r->lo) hi = mid - 1;
        else if (cp > r->hi) lo = mid + 1;
        else return ((cp - r->lo) % r->step == 0)
                        ? (uint32_t)((int64_t)cp + r->delta) : cp;
    }
    return cp;
}

uint32_t vec_uc_toupper(uint32_t cp) {
    if (cp < 128) return (cp >= 'a' && cp <= 'z') ? cp - 32 : cp;
    return case_map(vec_uc_to_upper, vec_uc_n_to_upper, cp);
}

uint32_t vec_uc_tolower(uint32_t cp) {
    if (cp < 128) return (cp >= 'A' && cp <= 'Z') ? cp + 32 : cp;
    return case_map(vec_uc_to_lower, vec_uc_n_to_lower, cp);
}
