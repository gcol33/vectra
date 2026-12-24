# --- count ---

test_that("count with sort = TRUE sorts descending", {
  df <- data.frame(g = c("a", "a", "a", "b", "b", "c"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> count(g, sort = TRUE) |> collect()
  expect_equal(result$n, c(3, 2, 1))
  expect_equal(result$g, c("a", "b", "c"))
})

test_that("count with wt sums the weight column", {
  df <- data.frame(g = c("a", "a", "b"), w = c(10.0, 20.0, 5.0), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> count(g, wt = w) |> collect()
  expect_equal(result$n[result$g == "a"], 30)
  expect_equal(result$n[result$g == "b"], 5)
})

test_that("count with custom name and sort = TRUE works", {
  df <- data.frame(g = c("x", "x", "y"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> count(g, sort = TRUE, name = "cnt") |> collect()
  expect_equal(result$cnt, c(2, 1))
  expect_true("cnt" %in% names(result))
})

test_that("count with no groups counts total rows", {
  df <- data.frame(x = c(1.0, 2.0, 3.0))
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> count() |> collect()
  expect_equal(result$n, 3)
})

# --- tally ---

test_that("tally with sort = TRUE sorts descending", {
  df <- data.frame(g = c("a", "a", "a", "b", "b", "c"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> group_by(g) |> tally(sort = TRUE) |> collect()
  expect_equal(result$n, c(3, 2, 1))
})

test_that("tally with wt sums the weight column", {
  df <- data.frame(g = c("a", "a", "b"), w = c(10.0, 20.0, 5.0), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  result <- tbl(f) |> group_by(g) |> tally(wt = w) |> collect()
  expect_equal(result$n[result$g == "a"], 30)
  expect_equal(result$n[result$g == "b"], 5)
})

test_that("the count column never duplicates a grouping column", {
  df <- data.frame(g = c("a", "b", "a"), n = c(1, 2, 2))
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)

  # A name equal to a key replaces the key, as in dplyr
  expect_equal(tbl(f) |> count(g, name = "g") |> collect(), data.frame(g = c(2, 1)))
  expect_equal(tbl(f) |> count(g, name = "g", sort = TRUE) |> collect(),
               data.frame(g = c(2, 1)))
  expect_equal(tbl(f) |> group_by(g) |> tally(name = "g") |> collect(),
               data.frame(g = c(2, 1)))

  # The default name gives way to a key called n
  expect_message(r <- tbl(f) |> count(n) |> collect(), "`nn`")
  expect_equal(r, data.frame(n = c(1, 2), nn = c(1, 2)))
  expect_message(r <- tbl(f) |> group_by(n) |> tally() |> collect(), "`nn`")
  expect_named(r, c("n", "nn"))
  expect_no_message(r <- tbl(f) |> count(n, name = "k") |> collect())
  expect_named(r, c("n", "k"))
})

test_that("summarise() onto a grouping column replaces it", {
  df <- data.frame(g = c("a", "b", "a"), h = c(1, 1, 2), v = c(1, 2, 4))
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  write_vtr(df, f)
  r <- tbl(f) |> group_by(g, h) |> summarise(s = max(v), g = sum(v)) |> collect()
  expect_equal(as.data.frame(r), data.frame(g = c(1, 4, 2), h = c(1, 2, 1), s = c(1, 4, 2)))
  r <- tbl(f) |> group_by(g) |> summarise(g = sum(v) / n()) |> collect()
  expect_equal(r, data.frame(g = c(2.5, 2)))
})
