# String functions count and match characters, not bytes, and regular
# expressions follow base R's default syntax.

str_tbl <- function(s, env = parent.frame()) {
  f <- tempfile(fileext = ".vtr")
  withr::defer(unlink(f), envir = env)
  write_vtr(data.frame(s = s, stringsAsFactors = FALSE), f)
  tbl(f)
}

# e-acute, sharp s, a CJK ideograph and an emoji: 2, 2, 3 and 4 bytes.
e_acute <- "\u00e9"
cjk     <- "\u65e5\u672c\u8a9e"
accent  <- "\u00e9t\u00e9 \u00e0 Z\u00fcrich"
emoji   <- "a\U0001F600b"

test_that("nchar() counts characters", {
  s <- c("abc", e_acute, cjk, accent, emoji, "", NA)
  out <- str_tbl(s) |> mutate(n = nchar(s)) |> collect()
  expect_equal(out$n, nchar(s))
  expect_equal(out$n[1:6], c(3, 1, 3, 12, 3, 0))
})

test_that("substr() and substring() cut at character positions", {
  s <- c("abcdef", accent, cjk, emoji, "", NA)
  out <- str_tbl(s) |>
    mutate(a = substr(s, 1, 1), b = substr(s, 2, 3), c = substr(s, 3, 100),
           d = substring(s, 2), e = substr(s, 0, 2), g = substr(s, 3, 2)) |>
    collect()
  expect_equal(out$a, substr(s, 1, 1))
  expect_equal(out$b, substr(s, 2, 3))
  expect_equal(out$c, substr(s, 3, 100))
  expect_equal(out$d, substring(s, 2))
  expect_equal(out$e, substr(s, 0, 2))
  expect_equal(out$g, substr(s, 3, 2))
  expect_true(all(validUTF8(unlist(out[!is.na(out$s), c("a", "b", "c", "d")]))))
  expect_equal(out$b[2:3], c("t\u00e9", "\u672c\u8a9e"))
})

test_that("toupper() and tolower() map letters outside ASCII", {
  s <- c("\u00e9t\u00e9 \u00e0 z\u00fcrich", "\u0436\u0443\u043a", "\u03b1\u03b2\u03b3",
         "stra\u00dfe", cjk, "MiXed 123", NA)
  out <- str_tbl(s) |> mutate(up = toupper(s)) |> collect()
  expect_equal(out$up,
               c("\u00c9T\u00c9 \u00c0 Z\u00dcRICH", "\u0416\u0423\u041a",
                 "\u0391\u0392\u0393", "STRA\u00dfE", cjk, "MIXED 123", NA))
  back <- str_tbl(out$up) |> mutate(lo = tolower(s)) |> collect()
  expect_equal(back$lo, c(s[1:5], "mixed 123", NA))
})

test_that("a regex `.` and a bracket expression match one whole character", {
  s <- c(accent, cjk, "abc")
  out <- str_tbl(s) |>
    mutate(first = sub("^(.)", "<\\1>", s),
           two   = str_extract(s, "^.."),
           last  = sub("(.)$", "[\\1]", s),
           dots  = gsub(".", "x", s),
           cls   = gsub("[\u00e9\u00fc\u672c]", "_", s),
           neg   = gsub("[^a-z ]", "?", s)) |>
    collect()
  expect_equal(out$first, sub("^(.)", "<\\1>", s))
  expect_equal(out$two, substr(s, 1, 2))
  expect_equal(out$last, sub("(.)$", "[\\1]", s))
  expect_equal(out$dots, gsub(".", "x", s))
  expect_equal(out$cls, gsub("[\u00e9\u00fc\u672c]", "_", s))
  expect_equal(out$neg, gsub("[^a-z ]", "?", s))
  expect_true(all(validUTF8(unlist(out))))
  expect_equal(out$first[1:2], c("<\u00e9>t\u00e9 \u00e0 Z\u00fcrich", "<\u65e5>\u672c\u8a9e"))
})

test_that("a character outside the basic plane is one character", {
  out <- str_tbl(emoji) |>
    mutate(dots = gsub(".", "x", s), mid = sub("^.(.).$", "\\1", s),
           neg = gsub("[^a-z]", "?", s), cut = substr(s, 2, 2)) |>
    collect()
  expect_equal(out$dots, "xxx")
  expect_equal(out$mid, "\U0001F600")
  expect_equal(out$neg, "a?b")
  expect_equal(out$cut, "\U0001F600")
})

test_that("character classes and case-insensitive matching know non-ASCII letters", {
  s <- c("\u00e9", "\u00c9", "\u65e5", "7", "_", " ", "\u0416")
  out <- str_tbl(s) |>
    mutate(alpha = grepl("^[[:alpha:]]$", s),
           upper = grepl("^[[:upper:]]$", s),
           word  = grepl("^\\w$", s),
           digit = grepl("^\\d$", s),
           space = grepl("^\\s$", s),
           ci    = grepl("^\u00e9$", s, ignore.case = TRUE),
           cir   = grepl("^[\u00e0-\u00ff]$", s, ignore.case = TRUE)) |>
    collect()
  expect_equal(out$alpha, c(TRUE, TRUE, TRUE, FALSE, FALSE, FALSE, TRUE))
  expect_equal(out$upper, c(FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, TRUE))
  expect_equal(out$word,  c(TRUE, TRUE, TRUE, TRUE, TRUE, FALSE, TRUE))
  expect_equal(out$digit, c(FALSE, FALSE, FALSE, TRUE, FALSE, FALSE, FALSE))
  expect_equal(out$space, c(FALSE, FALSE, FALSE, FALSE, FALSE, TRUE, FALSE))
  expect_equal(out$ci,    c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE))
  expect_equal(out$cir,   c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE))
})

test_that("gsub() replaces empty matches as base R does", {
  s <- c("abc", "baaac", "", "aaa", accent, cjk, NA)
  out <- str_tbl(s) |>
    mutate(star  = gsub("a*", "-", s),
           bstar = gsub("b*", "-", s),
           none  = gsub("x*", "-", s),
           empty = gsub("", "-", s),
           bol   = gsub("^", ">", s),
           eol   = gsub("$", "<", s),
           opt   = gsub("(a?)", "[\\1]", s),
           alt   = gsub("a|", "-", s),
           first = sub("a*", "-", s),
           sube  = sub("", "-", s)) |>
    collect()
  expect_equal(out$star,  gsub("a*", "-", s))
  expect_equal(out$bstar, gsub("b*", "-", s))
  expect_equal(out$none,  gsub("x*", "-", s))
  expect_equal(out$empty, gsub("", "-", s))
  expect_equal(out$bol,   gsub("^", ">", s))
  expect_equal(out$eol,   gsub("$", "<", s))
  expect_equal(out$opt,   gsub("(a?)", "[\\1]", s))
  expect_equal(out$alt,   gsub("a|", "-", s))
  expect_equal(out$first, sub("a*", "-", s))
  expect_equal(out$sube,  sub("", "-", s))
  expect_equal(out$star[1:4], c("-b-c-", "-b-c-", "-", "-"))
  expect_equal(out$empty[c(1, 3)], c("-a-b-c-", "-"))
  expect_equal(out$none[6], "-\u65e5-\u672c-\u8a9e-")
})

test_that("the match is the leftmost and, among those, the longest", {
  s <- c("abcd", "xabcabc", "foobar", "aXbXc")
  out <- str_tbl(s) |>
    mutate(alt  = sub("a|ab|abc", "#", s),
           alt2 = sub("(a|ab)(c|bcd)", "<\\1|\\2>", s),
           rep  = sub("(ab|abc)+", "#", s),
           left = sub("o+|foo", "#", s),
           ext  = str_extract(s, "b|bc|bcd")) |>
    collect()
  expect_equal(out$alt,  c("#d", "x#abc", "foob#r", "#XbXc"))
  expect_equal(out$alt2, c("<a|bcd>", "x<ab|c>abc", "foobar", "aXbXc"))
  expect_equal(out$rep,  c("#d", "x#", "foobar", "aXbXc"))
  expect_equal(out$left, c("abcd", "xabcabc", "#bar", "aXbXc"))
  expect_equal(out$ext,  c("bcd", "bc", "b", "b"))
})

test_that("groups, back-references, intervals and lazy repetitions", {
  s <- c("2026-12-24", "aa bb cd", "abcbc", "x=1, y=22", "Hello World")
  out <- str_tbl(s) |>
    mutate(swap  = sub("^(\\d{4})-(\\d{2})-(\\d{2})$", "\\3.\\2.\\1", s),
           dbl   = grepl("(.)\\1", s),
           dbl2  = gsub("([a-z])\\1", "<\\1\\1>", s),
           lazy  = sub("a.*?c", "X", s),
           greed = sub("a.*c", "X", s),
           num   = str_extract(s, "[0-9]+"),
           grp   = str_extract(s, "y=([0-9]+)"),
           nocap = sub("(?:x|y)=(\\d+)", "\\1", s),
           ival  = grepl("^[a-z]{2}( [a-z]{2}){2}$", s),
           word  = gsub("\\b([a-z])", "_\\1", s),
           wb    = gsub("o\\>", "0", s),
           esc   = gsub("\\.|\\s", "", s),
           unset = sub("(a)|(b)", "[\\1|\\2]", s),
           icase = gsub("(?i)HELLO|world", "#", s)) |>
    collect()
  expect_equal(out$swap,  c("24.12.2026", s[2:5]))
  expect_equal(out$dbl,   c(FALSE, TRUE, FALSE, TRUE, TRUE))
  expect_equal(out$dbl2,  c(s[1], "<aa> <bb> cd", s[3:4], "He<ll>o World"))
  expect_equal(out$lazy,  c(s[1], "Xd", "Xbc", s[4:5]))
  expect_equal(out$greed, c(s[1], "Xd", "X", s[4:5]))
  expect_equal(out$num,   c("2026", NA, NA, "1", NA))
  expect_equal(out$grp,   c(NA, NA, NA, "22", NA))
  expect_equal(out$nocap, c(s[1:3], "1, y=22", s[5]))
  expect_equal(out$ival,  c(FALSE, TRUE, FALSE, FALSE, FALSE))
  expect_equal(out$word,  c(s[1], "_aa _bb _cd", "_abcbc", "_x=1, _y=22", s[5]))
  expect_equal(out$wb,    c(s[1:4], "Hell0 World"))
  expect_equal(out$esc,   c(s[1], "aabbcd", s[3], "x=1,y=22", "HelloWorld"))
  expect_equal(out$unset, c(s[1], "[a|]a bb cd", "[a|]bcbc", s[4:5]))
  expect_equal(out$icase, c(s[1:4], "# #"))
})

test_that("a back-reference to an empty or unset group matches the empty string", {
  s <- c("b", "abab", "aXa", "aab", "")
  out <- str_tbl(s) |>
    mutate(empty = grepl("^(a*)*b\\1$", s),
           unset = sub("(ab)*\\1", "#", s),
           opt   = gsub("(a)(X)?\\1", "[\\2]", s)) |>
    collect()
  expect_equal(out$empty, grepl("^(a*)*b\\1$", s))
  expect_equal(out$unset, sub("(ab)*\\1", "#", s))
  expect_equal(out$opt,   gsub("(a)(X)?\\1", "[\\2]", s))
  expect_equal(out$empty, c(TRUE, FALSE, FALSE, FALSE, FALSE))
  expect_equal(out$unset, c("#b", "#", "#aXa", "#aab", "#"))
})

test_that("fixed patterns and replacements are taken literally", {
  s <- c("a.b.c", "1+1=2", "back\\slash", "\u00e9.\u00e9")
  out <- str_tbl(s) |>
    mutate(dot  = gsub(".", "-", s, fixed = TRUE),
           plus = sub("+", "\\1", s, fixed = TRUE),
           has  = grepl("1+1", s, fixed = TRUE),
           ci   = grepl("A.B", s, fixed = TRUE, ignore.case = TRUE),
           rep  = gsub("\\.", "\\\\", s)) |>
    collect()
  expect_equal(out$dot,  gsub(".", "-", s, fixed = TRUE))
  expect_equal(out$plus, sub("+", "\\1", s, fixed = TRUE))
  expect_equal(out$has,  c(FALSE, TRUE, FALSE, FALSE))
  expect_equal(out$ci,   c(TRUE, FALSE, FALSE, FALSE))
  expect_equal(out$rep,  gsub("\\.", "\\\\", s))
})

test_that("an invalid pattern is reported with its reason", {
  msg <- "invalid regular expression"
  expect_error(collect(mutate(str_tbl("abc"), r = grepl("(ab", s))), msg)
  expect_error(collect(mutate(str_tbl("abc"), r = gsub("[a-", "", s))), msg)
  expect_error(collect(mutate(str_tbl("abc"), r = sub("a{2,1}", "", s))), msg)
  expect_error(collect(mutate(str_tbl("abc"), r = grepl("[[:nope:]]", s))), msg)
  expect_error(collect(mutate(str_tbl("abc"), r = grepl("(a)\\2", s))), msg)
})

test_that("regex results agree with base R over many rows and threads", {
  set.seed(1)
  alphabet <- c(letters[1:4], "\u00e9", "\u65e5", " ", "1")
  s <- vapply(seq_len(5000), function(i)
    paste(sample(alphabet, sample(0:8, 1), replace = TRUE), collapse = ""), "")
  out <- str_tbl(s) |>
    mutate(g1 = grepl("a[b\u00e9]+", s),
           g2 = grepl("^[[:alpha:]]+$", s),
           g3 = grepl("\u65e5.?1", s),
           r1 = gsub("[[:space:]]+", "_", s),
           r2 = sub("([a-d]+)(\u00e9*)", "\\2\\1", s),
           n  = nchar(s)) |>
    collect()
  expect_equal(out$g1, grepl("a[b\u00e9]+", s))
  expect_equal(out$g2, grepl("^[[:alpha:]]+$", s))
  expect_equal(out$g3, grepl("\u65e5.?1", s))
  expect_equal(out$r1, gsub("[[:space:]]+", "_", s))
  expect_equal(out$r2, sub("([a-d]+)(\u00e9*)", "\\2\\1", s))
  expect_equal(out$n, nchar(s))
})

test_that("bytes that are not UTF-8 pass through unchanged", {
  bad <- rawToChar(as.raw(c(0x61, 0xff, 0x62)))
  out <- str_tbl(c(bad, "ab")) |>
    mutate(n = nchar(s), u = toupper(s), d = gsub("a", "x", s)) |>
    collect()
  expect_equal(out$n, c(3, 2))
  expect_identical(charToRaw(out$u[1]), as.raw(c(0x41, 0xff, 0x42)))
  expect_identical(charToRaw(out$d[1]), as.raw(c(0x78, 0xff, 0x62)))
})
