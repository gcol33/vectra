# Missing values in ranking functions: NA in dplyr's functions, behind all
# values in base::rank(), behind all values in slice_min()/slice_max().

rk_node <- function(df) {
  f <- tempfile(fileext = ".vtr")
  write_vtr(df, f, batch_size = 700)
  tbl(f)
}

# dplyr's definitions, written with base::rank()
ref <- list(
  min_rank = function(x) rank(x, ties.method = "min", na.last = "keep"),
  row_number = function(x) rank(x, ties.method = "first", na.last = "keep"),
  dense_rank = function(x) match(x, sort(unique(x))),
  percent_rank = function(x)
    (rank(x, ties.method = "min", na.last = "keep") - 1) / (sum(!is.na(x)) - 1),
  cume_dist = function(x)
    rank(x, ties.method = "max", na.last = "keep") / sum(!is.na(x))
)

rank_all <- function(node) {
  node |>
    mutate(min_rank = min_rank(x), row_number = row_number(x),
           dense_rank = dense_rank(x), percent_rank = percent_rank(x),
           cume_dist = cume_dist(x),
           d_min_rank = min_rank(desc(x)), d_row_number = row_number(desc(x)),
           d_dense_rank = dense_rank(desc(x)),
           d_percent_rank = percent_rank(desc(x)),
           d_cume_dist = cume_dist(desc(x))) |>
    collect()
}

expect_ranks <- function(r, x, rows = seq_along(x)) {
  for (fn in names(ref)) {
    expect_equal(r[[fn]][rows], as.numeric(ref[[fn]](x[rows])), info = fn)
    expect_equal(r[[paste0("d_", fn)]][rows],
                 as.numeric(ref[[fn]](-x[rows])), info = paste("desc", fn))
  }
}

test_that("a missing value has no rank and does not change the other ranks", {
  x <- c(2, NA, 1, 2, NA, 5)
  expect_ranks(rank_all(rk_node(data.frame(x = x))), x)

  set.seed(4)
  n <- 3000L
  d <- data.frame(g = sample(c("a", "b", "c"), n, TRUE),
                  x = sample(c(NA, 1:40), n, TRUE))
  expect_ranks(rank_all(rk_node(d)), d$x)
  r <- rk_node(d) |> group_by(g) |> rank_all()
  for (g in unique(d$g)) expect_ranks(r, d$x, which(d$g == g))
})

test_that("ranks of a column without any value are all missing", {
  r <- rank_all(rk_node(data.frame(x = c(NA_real_, NA_real_), y = 1:2)))
  expect_true(all(is.na(r[setdiff(names(r), c("x", "y"))])))
})

test_that("a computed NaN is missing to a ranking", {
  d <- data.frame(g = c("a", "a", "b", "b", "b"), y = c(0, 1, 0, 2, 3))
  n <- rk_node(d) |> mutate(x = y / y)
  expect_equal((n |> mutate(r = min_rank(desc(x))) |> collect())$r,
               c(NA, 1, NA, 1, 1))
  n <- rk_node(d) |> mutate(x = y / y) |> group_by(g)
  expect_equal((n |> mutate(r = cume_dist(x)) |> collect())$r, c(NA, 1, NA, 1, 1))
})

test_that("rank() places missing values last with distinct ranks, as base R", {
  x <- c(2, NA, 1, 2, NA, 5)
  d <- data.frame(g = rep(c("a", "b"), each = 6), x = c(x, rev(x)))
  q <- function(node) node |>
    mutate(lo = rank(x), av = rank(x, ties.method = "average"),
           dn = rank(desc(x)), kp = rank(x, na.last = "keep"),
           ka = rank(x, ties.method = "average", na.last = "keep")) |>
    collect()
  check <- function(r, x) {
    expect_equal(r$lo, as.numeric(rank(x, ties.method = "min")))
    expect_equal(r$av, rank(x))
    expect_equal(r$dn, as.numeric(rank(-x, ties.method = "min")))
    expect_equal(r$kp, as.numeric(rank(x, ties.method = "min", na.last = "keep")))
    expect_equal(r$ka, rank(x, na.last = "keep"))
  }
  check(q(rk_node(d)), d$x)
  r <- q(rk_node(d) |> group_by(g))
  check(r[1:6, ], d$x[1:6])
  check(r[7:12, ], d$x[7:12])
  expect_error(rk_node(d) |> mutate(r = rank(x, na.last = FALSE)), "na.last")
})

test_that("grouped slice_max() returns missing values only to fill up n", {
  d <- data.frame(g = rep(c("a", "b"), c(4, 3)),
                  x = c(2, NA, 1, 7, NA, NA, 5), i = 1:7)
  take <- function(verb, n, ties)
    sort((rk_node(d) |> group_by(g) |> verb(x, n = n, with_ties = ties) |>
            collect())$i)
  expect_equal(take(slice_max, 2, TRUE), c(1, 4, 5, 6, 7))
  expect_equal(take(slice_max, 2, FALSE), c(1, 4, 5, 7))
  expect_equal(take(slice_max, 1, TRUE), c(4, 7))
  expect_equal(take(slice_min, 2, TRUE), c(1, 3, 5, 6, 7))
  expect_equal(take(slice_min, 2, FALSE), c(1, 3, 5, 7))
})
