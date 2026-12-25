# Aggregates of character and factor columns

str_node <- function(df, batch_size = 50) {
  f <- tempfile(fileext = ".vtr")
  write_vtr(df, f, batch_size = batch_size)
  tbl(f)
}

test_that("min() and max() of a character column follow the sort order", {
  d <- data.frame(g = c("x", "x", "y", "y", "y"),
                  s = c("pear", "Fig", "", "\u00e9t\u00e9", "fig"),
                  stringsAsFactors = FALSE)
  r <- str_node(d) |> summarise(lo = min(s), hi = max(s)) |> collect()
  expect_identical(r, data.frame(lo = "", hi = "\u00e9t\u00e9"))
  r <- str_node(d) |> group_by(g) |> summarise(lo = min(s), hi = max(s)) |> collect()
  expect_identical(r$lo, c("Fig", ""))
  expect_identical(r$hi, c("pear", "\u00e9t\u00e9"))
})

test_that("missing strings poison min() and max() unless na.rm = TRUE", {
  d <- data.frame(g = c("x", "x", "y"), s = c("b", NA, NA), stringsAsFactors = FALSE)
  r <- str_node(d) |> group_by(g) |> summarise(lo = min(s), hi = max(s)) |> collect()
  expect_identical(r$lo, c(NA_character_, NA_character_))
  q <- str_node(d) |> group_by(g) |> summarise(hi = max(s, na.rm = TRUE))
  expect_warning(r <- collect(q), "no non-missing arguments to max; returning NA")
  expect_identical(r$hi, c("b", NA))
})

test_that("min() and max() of a factor follow its levels and keep the class", {
  lev <- c("low", "mid", "high", "unused")
  d <- data.frame(g = c("x", "x", "y", "y", "y"),
                  f = factor(c("mid", "low", "high", "mid", NA), levels = lev))
  r <- str_node(d) |> group_by(g) |>
    summarise(lo = min(f, na.rm = TRUE), hi = max(f, na.rm = TRUE)) |> collect()
  expect_identical(r$lo, factor(c("low", "mid"), levels = lev))
  expect_identical(r$hi, factor(c("mid", "high"), levels = lev))
  # median() puts the query on the sort-based path
  r <- str_node(transform(d, v = 1:5)) |> group_by(g) |>
    summarise(m = median(v), hi = max(f, na.rm = TRUE)) |> collect()
  expect_identical(r$hi, factor(c("mid", "high"), levels = lev))
})

test_that("string extremes are the same with many groups and a small budget", {
  set.seed(11)
  n <- 60000L
  lev <- sample(sprintf("level %03d", 1:300))
  d <- data.frame(g = sample(20000L, n, TRUE),
                  s = sprintf("%s-%05d", sample(letters, n, TRUE), sample(n)),
                  code = sample(300L, n, TRUE), stringsAsFactors = FALSE)
  d$f <- factor(lev[d$code], levels = lev)
  x <- str_node(d, batch_size = 5000)
  spec <- list(list(name = "lo", kind = "min", col = "s", na_rm = FALSE),
               list(name = "hi", kind = "max", col = "s", na_rm = FALSE),
               list(name = "flo", kind = "min", col = "f", na_rm = FALSE),
               list(name = "fhi", kind = "max", col = "f", na_rm = FALSE))
  node <- vectra:::.group_agg_node(x$.node, "g", spec, mem = 2e6)
  r <- collect(vectra:::.derive_node(x, node))
  o <- order(d$s, method = "radix")
  first_of <- function(v, i) v[i][match(r$g, d$g[i])]
  expect_identical(r$lo, first_of(d$s, o))
  expect_identical(r$hi, first_of(d$s, rev(o)))
  expect_identical(as.integer(r$flo), first_of(d$code, order(d$code)))
  expect_identical(as.integer(r$fhi), first_of(d$code, order(-d$code)))
  expect_identical(levels(r$flo), lev)
})

test_that("numeric aggregates of text are an error", {
  d <- data.frame(s = c("a", "b"), f = factor(c("u", "v")),
                  e = c(NA_character_, NA), stringsAsFactors = FALSE)
  for (fn in c("sum", "mean", "sd", "var", "median", "any", "all"))
    for (col in c("s", "f")) {
      q <- eval(parse(text = sprintf("str_node(d) |> summarise(a = %s(%s))", fn, col)))
      expect_error(collect(q), paste0(fn, "\\(\\) needs a numeric or logical column"))
    }
  # An empty CSV column is read as text and holds nothing but missing values.
  r <- str_node(d) |> summarise(a = sum(e), b = sum(e, na.rm = TRUE)) |> collect()
  expect_identical(r, data.frame(a = NA_real_, b = 0))
})
