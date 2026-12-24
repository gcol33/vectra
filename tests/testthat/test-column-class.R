# Date, POSIXct and factor columns keep their class through verbs that pass a
# column on unchanged.

class_df <- function() {
  data.frame(
    k = c(1, 2, 3, 4),
    d = as.Date(c("2020-02-29", "1969-12-31", NA, "2021-03-28")),
    t = as.POSIXct(c("2020-02-29 23:59:59", "1969-12-31 23:59:59", NA,
                     "2021-03-28 02:30:00"), tz = "UTC"),
    f = factor(c("u", "v", "u", NA), levels = c("v", "u", "w")),
    x = c(1.5, 2.5, 3.5, 4.5)
  )
}

write_class_df <- function(df = class_df()) {
  f <- tempfile(fileext = ".vtr")
  write_vtr(df, f)
  f
}

test_that("select, rename and relocate keep column classes", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  expect_identical(collect(select(tbl(f), d, t, f)), df[c("d", "t", "f")])
  r <- collect(rename(tbl(f), day = d, stamp = t))
  expect_identical(r$day, df$d)
  expect_identical(r$stamp, df$t)
  expect_identical(collect(relocate(tbl(f), f, d))[names(df)], df)
})

test_that("mutate keeps the classes of the columns it does not compute", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  r <- collect(mutate(tbl(f), y = x * 2, d2 = d, d3 = d + 1))
  expect_identical(r[names(df)], df)
  expect_identical(r$d2, df$d)
  expect_type(r$d3, "double")
  expect_null(attr(r$d3, "class"))

  w <- collect(mutate(tbl(f), rn = row_number()))
  expect_identical(w[names(df)], df)
  g <- collect(arrange(mutate(group_by(tbl(f), f), n_in = n()), k))
  expect_identical(g[names(df)], df)
})

test_that("a scan pruned to some columns keeps their classes", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  r <- collect(select(filter(tbl(f), x > 3), t, f))
  expect_identical(r$t, df$t[3:4])
  expect_identical(r$f, df$f[3:4])
})

test_that("date parts read a POSIXct column near the epoch after select", {
  near <- data.frame(
    t = as.POSIXct(c(5 * 3600 + 60, 2 * 86400 + 7 * 3600),
                   origin = "1970-01-01", tz = "UTC"),
    k = c(1, 2)
  )
  f <- write_class_df(near)
  on.exit(unlink(f), add = TRUE)
  r <- collect(mutate(select(tbl(f), t), h = hour(t), y = year(t), dy = day(t)))
  expect_equal(r$h, c(5, 7))
  expect_equal(r$y, c(1970, 1970))
  expect_equal(r$dy, c(1, 3))
})

test_that("group keys and min, max, first, last keep column classes", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  r <- collect(arrange(summarise(group_by(tbl(f), d), n = n()), d))
  expect_s3_class(r$d, "Date")
  expect_identical(r$d, sort(df$d, na.last = TRUE))

  s <- collect(summarise(tbl(f), lo = min(d, na.rm = TRUE),
                         hi = max(t, na.rm = TRUE), fi = first(d),
                         la = last(f), m = mean(x)))
  expect_identical(s$lo, as.Date("1969-12-31"))
  expect_identical(s$hi, as.POSIXct("2021-03-28 02:30:00", tz = "UTC"))
  expect_identical(s$fi, df$d[1])
  expect_identical(s$la, df$f[4])
  expect_null(attr(s$m, "class"))

  u <- collect(arrange(distinct(tbl(f), f), f))
  expect_s3_class(u$f, "factor")
  expect_identical(levels(u$f), levels(df$f))
})

test_that("joins keep the classes of the columns they carry", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  dim_df <- data.frame(k = c(2, 4, 9),
                       seen = as.Date(c("2001-01-01", NA, "2003-03-03")))
  g <- write_class_df(dim_df)
  on.exit(unlink(g), add = TRUE)

  l <- collect(arrange(left_join(tbl(f), tbl(g), by = "k"), k))
  expect_identical(l[names(df)], df)
  expect_identical(l$seen, as.Date(c(NA, "2001-01-01", NA, NA)))

  s <- collect(arrange(semi_join(tbl(f), tbl(g), by = "k"), k))
  expect_identical(s$d, df$d[c(2, 4)])

  fj <- collect(arrange(full_join(tbl(f), tbl(g), by = "k"), k))
  expect_s3_class(fj$d, "Date")
  expect_identical(fj$seen, as.Date(c(NA, "2001-01-01", NA, NA, "2003-03-03")))
})

test_that("a full join on factor keys of different levels gives a character key", {
  a <- write_class_df(data.frame(f = factor(c("a", "b")), v = c(1, 2)))
  on.exit(unlink(a), add = TRUE)
  b <- write_class_df(data.frame(f = factor(c("b", "c")), w = c(3, 4)))
  on.exit(unlink(b), add = TRUE)
  fj <- collect(arrange(full_join(tbl(a), tbl(b), by = "f"), f))
  expect_identical(fj$f, c("a", "b", "c"))
  lj <- collect(arrange(left_join(tbl(a), tbl(b), by = "f"), v))
  expect_identical(lj$f, factor(c("a", "b")))
})

test_that("bind_rows of factor columns with different levels keeps every value", {
  a <- write_class_df(data.frame(f = factor(c("a", "b")), v = c(1, 2)))
  on.exit(unlink(a), add = TRUE)
  b <- write_class_df(data.frame(f = factor(c("b", "c")), v = c(3, 4)))
  on.exit(unlink(b), add = TRUE)
  r <- collect(bind_rows(tbl(a), tbl(b)))
  expect_identical(r$f, c("a", "b", "b", "c"))
  same <- collect(bind_rows(tbl(a), tbl(a)))
  expect_identical(same$f, factor(c("a", "b", "a", "b")))
})

test_that("a query written to .vtr stores the classes of its columns", {
  df <- class_df()
  f <- write_class_df(df)
  on.exit(unlink(f), add = TRUE)
  out <- tempfile(fileext = ".vtr")
  on.exit(unlink(out))
  write_vtr(select(tbl(f), d, f), out)
  expect_identical(collect(tbl(out)), df[c("d", "f")])
})
