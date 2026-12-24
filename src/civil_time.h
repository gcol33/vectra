#ifndef VECTRA_CIVIL_TIME_H
#define VECTRA_CIVIL_TIME_H

#include <stdint.h>
#include <math.h>

/* Civil-date arithmetic (Howard Hinnant's public-domain algorithms), exact for
   the full range including negative (pre-1970) days. Used instead of the C
   library gmtime/timegm, which reject a negative time_t on Windows (gmtime_s
   returns EINVAL and leaves the struct at -1, silently producing year 1899). */
static inline void civil_from_days(int64_t z, int *yy, int *mm, int *dd) {
    z += 719468;
    int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    int64_t doe = z - era * 146097;                 /* [0, 146096] */
    int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    int64_t y   = yoe + era * 400;
    int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    int64_t mp  = (5 * doy + 2) / 153;              /* [0, 11] */
    int64_t d   = doy - (153 * mp + 2) / 5 + 1;     /* [1, 31] */
    int64_t m   = mp < 10 ? mp + 3 : mp - 9;        /* [1, 12] */
    *yy = (int)(y + (m <= 2));
    *mm = (int)m;
    *dd = (int)d;
}

static inline int64_t days_from_civil(int y, int m, int d) {
    int64_t yy  = y - (m <= 2);
    int64_t era = (yy >= 0 ? yy : yy - 399) / 400;
    int64_t yoe = yy - era * 400;
    int64_t doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + doe - 719468;
}

/* Split epoch seconds (possibly negative, UTC) into calendar fields. */
static inline void civil_from_secs(double secs, int *Y, int *Mo, int *D,
                                   int *h, int *mi, int *s) {
    int64_t days = (int64_t)floor(secs / 86400.0);
    int64_t rem  = (int64_t)floor(secs - (double)days * 86400.0);  /* [0,86400) */
    if (rem < 0) { rem += 86400; days -= 1; }
    if (rem >= 86400) { rem -= 86400; days += 1; }
    civil_from_days(days, Y, Mo, D);
    *h  = (int)(rem / 3600);
    *mi = (int)((rem % 3600) / 60);
    *s  = (int)(rem % 60);
}

static inline int date_is_leap(int y) {
    return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0);
}

static inline int date_days_in_month(int y, int m) {
    static const int dim[12] = {31,28,31,30,31,30,31,31,30,31,30,31};
    if (m == 2 && date_is_leap(y)) return 29;
    return dim[m - 1];
}

/* Read `n` digits at p as a number, or -1 when one of them is not a digit. */
static inline int civil_digits(const char *p, int n) {
    int v = 0;
    for (int i = 0; i < n; i++) {
        if (p[i] < '0' || p[i] > '9') return -1;
        v = v * 10 + (p[i] - '0');
    }
    return v;
}

/* Days since the epoch of the date that starts the text p[0..len): YYYY-MM-DD
   or YYYY/MM/DD (one separator across both slots), as base R's default
   tryFormats accept. Text after the date is ignored. The day is validated
   against the month's length, so "2021-02-30" is no date. Returns 1 when a
   date was read. */
static inline int civil_parse_date(const char *p, int64_t len, int64_t *days) {
    if (len < 10) return 0;
    if ((p[4] != '-' && p[4] != '/') || p[7] != p[4]) return 0;
    int y = civil_digits(p, 4), m = civil_digits(p + 5, 2),
        d = civil_digits(p + 8, 2);
    if (y < 0 || m < 1 || m > 12 || d < 1 || d > date_days_in_month(y, m))
        return 0;
    *days = days_from_civil(y, m, d);
    return 1;
}

/* Seconds since the epoch of an ISO 8601 date-time covering all of
   p[0..len): a date, optionally followed by 'T' or a space and
   HH:MM[:SS[.fraction]], optionally followed by 'Z' or a UTC offset
   (+HH, +HHMM, +HH:MM). Without an offset the time is UTC. Returns 1 when a
   date-time was read. */
static inline int civil_parse_datetime(const char *p, int64_t len, double *secs) {
    int64_t days;
    if (!civil_parse_date(p, len, &days)) return 0;
    double base = (double)days * 86400.0, frac = 0.0;
    int64_t i = 10;
    if (i == len) { *secs = base; return 1; }
    if ((p[i] != 'T' && p[i] != ' ') || len < 16 || p[13] != ':') return 0;
    int hh = civil_digits(p + 11, 2), mi = civil_digits(p + 14, 2), ss = 0;
    i = 16;
    if (i < len && p[i] == ':') {
        if (len < 19) return 0;
        ss = civil_digits(p + 17, 2);
        i = 19;
        if (i < len && p[i] == '.') {
            double num = 0.0, den = 1.0;
            int64_t first = ++i;
            for (; i < len && p[i] >= '0' && p[i] <= '9'; i++) {
                if (i - first >= 15) continue;   /* past double precision */
                num = num * 10.0 + (p[i] - '0');
                den *= 10.0;
            }
            if (i == first) return 0;
            frac = num / den;
        }
    }
    if (hh < 0 || hh > 23 || mi < 0 || mi > 59 || ss < 0 || ss > 60) return 0;
    base += hh * 3600.0 + mi * 60.0 + ss;
    if (i < len && p[i] == 'Z') {
        i++;
    } else if (i < len && (p[i] == '+' || p[i] == '-')) {
        int sign = p[i] == '-' ? -1 : 1, oh, om = 0;
        i++;
        if (len - i < 2) return 0;
        oh = civil_digits(p + i, 2);
        i += 2;
        if (i < len) {
            if (p[i] == ':') i++;
            if (len - i != 2) return 0;
            om = civil_digits(p + i, 2);
            i += 2;
        }
        if (oh < 0 || om < 0 || om > 59) return 0;
        base -= sign * (oh * 3600.0 + om * 60.0);
    }
    if (i != len) return 0;
    *secs = base + frac;
    return 1;
}

#endif /* VECTRA_CIVIL_TIME_H */
