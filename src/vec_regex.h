#ifndef VECTRA_VEC_REGEX_H
#define VECTRA_VEC_REGEX_H

#include <stddef.h>
#include <stdint.h>

/* Regular expressions over UTF-8 text.
 *
 * The syntax is POSIX extended regular expressions as base R's default
 * engine (TRE) reads them: alternation, groups, (?:...), the repetitions
 * * + ? {m,n} and their lazy forms (*? +? ?? {m,n}?), bracket expressions
 * with ranges and the [:class:] names, the escapes \w \W \s \S \d \D,
 * \b \B \< \>, \t \n \r \f \a \e, \xHH, \x{H...}, \Q...\E, back-references
 * \1 to \9, and a leading (?i). A character is one Unicode code point:
 * `.` and a bracket expression match a whole character, and classes and
 * case-insensitive matching follow the tables in unicode_tables.h. A word
 * boundary lies between a word character (a letter, a digit or `_`) and
 * anything else, the ends of the string included. A back-reference to a
 * group that took no part in the match stands for the empty string.
 *
 * Matching runs the compiled program as a set of threads advanced one
 * character at a time (a Pike VM), so the time is linear in the text for a
 * pattern without back-references. The match is the leftmost one and, among
 * those, the longest (POSIX). A pattern with a lazy repetition is matched
 * with the alternatives in priority order instead (leftmost, then the first
 * alternative that leads to a match), which is what makes a lazy repetition
 * stop early. Where several ways of filling the groups give the same match,
 * the groups are those of the alternative a backtracking matcher would try
 * first; the POSIX rule (the longest text for each group in turn) is not
 * applied, as in RE2 and Go's regexp.
 */

#define VEC_RE_ICASE   1   /* ignore case */
#define VEC_RE_LITERAL 2   /* the pattern is a string to find, not a regex */

/* Groups whose bounds a search can report: the whole match and \1 .. \9. */
#define VEC_RE_MAX_GROUPS 10

typedef struct VecRegex VecRegex;
typedef struct VecRegexScratch VecRegexScratch;

/* Compile a NUL-terminated pattern. Returns NULL and writes a message to
   err (when errlen > 0) if the pattern is invalid. A compiled pattern is
   read-only and may be shared between threads. */
VecRegex *vec_regex_compile(const char *pattern, int flags,
                            char *err, size_t errlen);
void vec_regex_free(VecRegex *re);

/* Number of capturing groups in the pattern. */
int vec_regex_n_groups(const VecRegex *re);

/* Working memory of one searching thread. NULL when it cannot be allocated. */
VecRegexScratch *vec_regex_scratch_new(const VecRegex *re);
void vec_regex_scratch_free(VecRegexScratch *sc);

/* Find the first match in s[0..len) that starts at byte offset `from` or
 * later. Anchors and word boundaries see the whole string, so `^` matches
 * at offset 0 only, whatever `from` is.
 *
 * caps receives 2 * ncap byte offsets: caps[2g] and caps[2g + 1] bound
 * group g (g = 0 is the whole match), -1 for a group that did not take
 * part. ncap may be 0 when only the outcome is needed; asking for the fewest
 * groups keeps the search fastest.
 *
 * Returns 1 on a match, 0 on none, -1 if the search ran out of working
 * memory (possible only for a pattern with back-references).
 */
int vec_regex_search(const VecRegex *re, VecRegexScratch *sc,
                     const char *s, int64_t len, int64_t from,
                     int64_t *caps, int ncap);

#endif /* VECTRA_VEC_REGEX_H */
