# Factors are ordered by their levels, as in base R, not by their labels.

fct_node <- function(df) {
  f <- tempfile(fileext = ".vtr")
  write_vtr(df, f)
  tbl(f)
}

fct_df <- data.frame(
  f = factor(c("b", "a", "c", NA, "a", "b"), levels = c("c", "b", "a", "unused")),
  g = c("x", "y", "x", "y", "x", "y"),
  v = c(1, 2, 3, 4, 0, 5),
  stringsAsFactors = FALSE
)

test_that("arrange() sorts a factor by level order", {
  r <- fct_node(fct_df) |> arrange(f) |> collect()
  expect_identical(names(r), names(fct_df))
  expect_equal(r$v, fct_df$v[order(fct_df$f)])
  expect_identical(levels(r$f), levels(fct_df$f))

  r <- fct_node(fct_df) |> arrange(desc(f), v) |> collect()
  expect_equal(r$v, fct_df$v[order(-as.integer(fct_df$f), fct_df$v)])

  r <- fct_node(fct_df) |> arrange(g, f, desc(v)) |> collect()
  expect_equal(r$v, fct_df$v[order(fct_df$g, fct_df$f, -fct_df$v)])
})

test_that("a character column keeps sorting by its text", {
  d <- transform(fct_df, f = as.character(f))
  r <- fct_node(d) |> arrange(f) |> collect()
  expect_equal(r$v, d$v[order(d$f, method = "radix")])
})

test_that("arrange() on a factor holds across spilled runs", {
  set.seed(1)
  n <- 60000L
  lev <- sample(sprintf("species %04d", 1:3000))
  d <- data.frame(f = factor(sample(lev, n, TRUE), levels = lev), i = seq_len(n))
  d$f[sample(n, 500)] <- NA
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(d, f, batch_size = 5000)
  x <- tbl(f)
  node <- vectra:::.sort_node(x$.node, "f", FALSE, mem = 200000)
  r <- collect(vectra:::.derive_node(x, node))
  expect_equal(r$i, order(d$f))
})

test_that("slice_min() and slice_max() order a factor by level", {
  expect_equal(fct_node(fct_df) |> slice_min(f, n = 2, with_ties = FALSE) |>
                 collect() |> getElement("v"), c(3, 1))
  expect_equal(fct_node(fct_df) |> slice_max(f, n = 1, with_ties = FALSE) |>
                 collect() |> getElement("v"), 2)
  expect_equal(fct_node(fct_df) |> slice_min(f, n = 2) |> getElement("v"), c(3, 1, 5))
  one <- fct_node(fct_df) |> group_by(g) |>
    slice_min(f, n = 1, with_ties = FALSE) |> collect()
  expect_identical(names(one), names(fct_df))
  expect_equal(one$v[order(one$g)], c(3, 5))
  two <- fct_node(fct_df) |> group_by(g) |> slice_max(f, n = 2) |> collect()
  expect_equal(sort(two$v[two$g == "x"]), c(0, 1))
})

test_that("ranking windows rank a factor by level", {
  r <- fct_node(fct_df) |>
    mutate(mr = min_rank(f), dr = dense_rank(f), rn = row_number(f),
           pr = percent_rank(f), cd = cume_dist(f), n1 = lag(v)) |>
    collect()
  ok <- !is.na(fct_df$f)
  code <- as.integer(fct_df$f)
  expect_identical(names(r), c(names(fct_df), "mr", "dr", "rn", "pr", "cd", "n1"))
  expect_equal(r$mr[ok], rank(code[ok], ties.method = "min"))
  expect_equal(r$dr[ok], match(code[ok], sort(unique(code[ok]))))
  expect_equal(r$rn[ok], rank(code[ok], ties.method = "first"))

  g <- fct_node(fct_df) |> group_by(g) |> mutate(rn = row_number(desc(f))) |>
    ungroup() |> collect()
  x <- g$g == "x"
  expect_equal(g$rn[x], rank(-code[x], ties.method = "first"))
})

test_that("grouped results come out in level order", {
  r <- fct_node(fct_df) |> group_by(f) |> summarise(s = sum(v)) |> collect()
  expect_identical(as.character(r$f), c("c", "b", "a", NA))
  expect_equal(r$s, c(3, 6, 2, 4))
  r <- fct_node(fct_df) |> group_by(f) |> summarise(m = median(v)) |> collect()
  expect_identical(as.character(r$f), c("c", "b", "a", NA))
  r <- fct_node(fct_df) |> count(g, f) |> collect()
  expect_identical(paste(r$g, r$f), c("x c", "x b", "x a", "y b", "y a", "y NA"))
})
