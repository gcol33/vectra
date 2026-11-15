# Column pruning through projections and predicate pushdown through
# projections / concats: every plan must return what the same query computes on
# the collected data frame.

opt_fixture <- function(n = 5000, rg = 500) {
  set.seed(42)
  df <- data.frame(
    id = seq_len(n),
    k  = rep(seq_len(n / 10), each = 10),
    a  = round(runif(n, 0, 100), 3),
    b  = runif(n),
    sp = sample(c("ant", "bee", "cat", "dog"), n, TRUE),
    stringsAsFactors = FALSE
  )
  df$a[df$id > 1000 & df$id <= 1500] <- NA   # one all-NA row group
  df$b[sample(n, 200)] <- NA
  f <- tempfile(fileext = ".vtr")
  write_vtr(df, f, batch_size = rg)
  list(df = df, f = f)
}

plan_text <- function(node) paste(capture.output(explain(node)), collapse = "\n")

expect_same_rows <- function(got, want) {
  got <- as.data.frame(got)
  want <- as.data.frame(want)
  rownames(want) <- NULL
  expect_equal(names(got), names(want))
  ord_g <- do.call(order, unname(as.list(got)))
  ord_w <- do.call(order, unname(as.list(want)))
  g <- got[ord_g, , drop = FALSE]; rownames(g) <- NULL
  w <- want[ord_w, , drop = FALSE]; rownames(w) <- NULL
  for (nm in names(w)) if (is.integer(w[[nm]])) w[[nm]] <- as.double(w[[nm]])
  expect_equal(g, w)
}

test_that("mutate() before filter() prunes row groups and keeps the rows", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  q <- tbl(fx$f) |> mutate(z = a * 2) |> filter(id <= 700)
  expect_match(plan_text(q), "predicate pushdown")
  got <- tbl(fx$f) |> mutate(z = a * 2) |> filter(id <= 700) |> collect()
  want <- transform(df, z = a * 2)[df$id <= 700, ]
  expect_same_rows(got, want)
})

test_that("pushdown renames through rename() and select()", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  got <- tbl(fx$f) |> rename(key = id) |> filter(key > 4200) |> collect()
  want <- df[df$id > 4200, ]; names(want)[names(want) == "id"] <- "key"
  expect_same_rows(got, want)

  q <- tbl(fx$f) |> select(sp, key = id) |> filter(key > 4200)
  expect_match(plan_text(q), "predicate pushdown")
  got <- q |> collect()
  want <- data.frame(sp = df$sp, key = df$id)[df$id > 4200, ]
  expect_same_rows(got, want)
})

test_that("a column overwritten by mutate() is never pruned on its stored values", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  # id * 0 + 1 is 1 on every row: the stored id statistics must not be used.
  got <- tbl(fx$f) |> mutate(id = id * 0 + 1) |> filter(id == 1) |>
    summarise(n = n()) |> collect()
  expect_equal(got$n, nrow(df))

  got <- tbl(fx$f) |> mutate(a = -a) |> filter(a < -90) |> collect()
  want <- transform(df, a = -a); want <- want[!is.na(want$a) & want$a < -90, ]
  expect_same_rows(got, want)

  # a swap of names through rename-style col refs
  got <- tbl(fx$f) |> select(id = k, k = id) |> filter(id <= 3) |> collect()
  want <- data.frame(id = df$k, k = df$id)[df$k <= 3, ]
  expect_same_rows(got, want)
})

test_that("mixed conjuncts push only the pass-through part; OR with a computed side does not push", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df
  z <- df$b * 10

  got <- tbl(fx$f) |> mutate(z = b * 10) |> filter(z > 5 & id <= 900) |> collect()
  keep <- !is.na(z) & z > 5 & df$id <= 900
  want <- transform(df, z = z)[keep, ]
  expect_same_rows(got, want)

  got <- tbl(fx$f) |> mutate(z = b * 10) |> filter(z > 9 | id <= 900) |> collect()
  keep <- (!is.na(z) & z > 9) | df$id <= 900
  want <- transform(df, z = z)[keep, ]
  expect_same_rows(got, want)

  got <- tbl(fx$f) |> mutate(z = b * 10) |> filter(!(id > 900)) |> collect()
  want <- transform(df, z = z)[df$id <= 900, ]
  expect_same_rows(got, want)
})

test_that("NA and all-NA row groups prune correctly below a projection", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  got <- tbl(fx$f) |> mutate(w = b + 1) |> filter(a >= 0) |>
    summarise(n = n()) |> collect()
  expect_equal(got$n, sum(!is.na(df$a)))

  got <- tbl(fx$f) |> mutate(w = b + 1) |> filter(is.na(a)) |>
    summarise(n = n()) |> collect()
  expect_equal(got$n, sum(is.na(df$a)))
})

test_that("string comparisons and %in% push through a projection", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  got <- tbl(fx$f) |> mutate(z = a + b) |> filter(sp == "cat") |> collect()
  want <- transform(df, z = a + b)[df$sp == "cat", ]
  expect_same_rows(got, want)

  got <- tbl(fx$f) |> mutate(z = a + b) |> filter(sp %in% c("ant", "dog")) |>
    collect()
  want <- transform(df, z = a + b)[df$sp %in% c("ant", "dog"), ]
  expect_same_rows(got, want)

  got <- tbl(fx$f) |> mutate(z = a + b) |> filter(k %in% c(5, 9, 400)) |>
    collect()
  want <- transform(df, z = a + b)[df$k %in% c(5, 9, 400), ]
  expect_same_rows(got, want)
})

test_that("indexed stores answer the same through a projection", {
  fx <- opt_fixture(); on.exit(unlink(c(fx$f, paste0(fx$f, "*"))))
  df <- fx$df
  create_index(fx$f, "k")
  create_index(fx$f, "sp")

  for (key in c(1, 250, 499, 500)) {
    got <- tbl(fx$f) |> mutate(z = a * 2) |> filter(k == key) |> collect()
    want <- transform(df, z = a * 2)[df$k == key, ]
    expect_same_rows(got, want)
  }
  got <- tbl(fx$f) |> select(sp, k, a) |> filter(k %in% c(3, 77, 480)) |> collect()
  want <- df[df$k %in% c(3, 77, 480), c("sp", "k", "a")]
  expect_same_rows(got, want)

  got <- tbl(fx$f) |> rename(kk = k) |> filter(kk == 42 & sp == "bee") |> collect()
  want <- df[df$k == 42 & df$sp == "bee", ]; names(want)[names(want) == "k"] <- "kk"
  expect_same_rows(got, want)
})

test_that("bind_rows() pushes the filter into every input", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  q <- bind_rows(tbl(fx$f), tbl(fx$f), tbl(fx$f)) |> filter(id <= 600)
  txt <- plan_text(q)
  expect_equal(lengths(regmatches(txt, gregexpr("predicate pushdown", txt))), 3)
  got <- bind_rows(tbl(fx$f), tbl(fx$f), tbl(fx$f)) |> filter(id <= 600) |>
    summarise(n = n(), s = sum(a, na.rm = TRUE)) |> collect()
  keep <- df$id <= 600
  expect_equal(got$n, 3 * sum(keep))
  expect_equal(got$s, 3 * sum(df$a[keep], na.rm = TRUE))

  many <- lapply(1:20, function(i) tbl(fx$f))
  got <- do.call(bind_rows, many) |> filter(id > 4900) |> summarise(n = n()) |>
    collect()
  expect_equal(got$n, 20 * 100)
})

test_that("bind_rows() of inputs with different column types stays correct", {
  f1 <- tempfile(fileext = ".vtr"); f2 <- tempfile(fileext = ".vtr")
  on.exit(unlink(c(f1, f2)))
  write_vtr(data.frame(x = 1:3000, y = 1), f1, batch_size = 500)
  write_vtr(data.frame(x = seq(0.5, 2999.5, by = 1), y = 2), f2, batch_size = 500)

  got <- bind_rows(tbl(f1), tbl(f2)) |> filter(x > 2999) |> collect()
  expect_equal(sort(got$x), c(2999.5, 3000))
  got <- bind_rows(tbl(f1), tbl(f2)) |> mutate(z = y) |> filter(x <= 1.5) |>
    collect()
  expect_equal(sort(got$x), c(0.5, 1, 1.5))
  expect_type(got$x, "double")
})

test_that("pushdown does not cross limits, windows or aggregates", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  got <- tbl(fx$f) |> slice_head(n = 50) |> filter(id > 40) |> collect()
  expect_equal(got$id, 41:50)

  got <- tbl(fx$f) |> mutate(r = row_number()) |> filter(id > 4990) |> collect()
  expect_equal(got$r, as.double(4991:5000))

  got <- tbl(fx$f) |> group_by(k) |> summarise(n = n()) |> filter(k > 495) |>
    collect()
  expect_equal(sort(got$k), 496:500)
  expect_true(all(got$n == 10))
})

test_that("arrange() then filter() prunes below the sort and keeps order", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df
  got <- tbl(fx$f) |> arrange(desc(b)) |> filter(id <= 300) |> collect()
  want <- df[df$id <= 300, ]
  want <- want[order(-want$b, na.last = TRUE), ]
  expect_equal(got$id, as.double(want$id))
})

test_that("mutate() no longer forces every column below it to be read", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  q <- tbl(fx$f) |> mutate(z = a * 2) |> group_by(k) |> summarise(s = sum(z))
  expect_match(plan_text(q), "2/5 cols \\(pruned\\)")
  got <- tbl(fx$f) |> mutate(z = a * 2) |> group_by(k) |>
    summarise(s = sum(z, na.rm = TRUE)) |> collect()
  want <- aggregate(z ~ k, transform(df, z = a * 2), sum, na.action = na.pass,
                    na.rm = TRUE)
  expect_equal(got$s[order(got$k)], want$z[order(want$k)])

  got <- tbl(fx$f) |> mutate(z = a * 2, w = b + 1) |> summarise(n = n()) |> collect()
  expect_equal(got$n, nrow(df))

  got <- tbl(fx$f) |> mutate(a2 = a * 2) |> mutate(a4 = a2 * 2, junk = sp) |>
    select(id, a4) |> collect()
  expect_equal(got$a4, df$a * 4)
  expect_equal(names(got), c("id", "a4"))

  got <- tbl(fx$f) |> transmute(id = id, s2 = paste0(sp, "!")) |> filter(id <= 5) |>
    select(s2) |> collect()
  expect_equal(got$s2, paste0(df$sp[1:5], "!"))

  got <- tbl(fx$f) |> mutate(z = a * 2) |> mutate(r = cumsum(id)) |>
    select(r) |> collect()
  expect_equal(got$r, cumsum(as.double(df$id)))
})

test_that("explain() before collect() does not change the result", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df
  q <- tbl(fx$f) |> mutate(z = a * 2) |> filter(id <= 700 & sp == "ant")
  invisible(capture.output(explain(q)))
  invisible(capture.output(explain(q)))
  got <- q |> collect()
  want <- transform(df, z = a * 2)[df$id <= 700 & df$sp == "ant", ]
  expect_same_rows(got, want)
})

# ---- joins ----

join_fixture <- function(n = 5000, m = 4000, rg = 500) {
  set.seed(7)
  x <- data.frame(a = runif(n), v = seq_len(n), b = runif(n),
                  g = sample(letters[1:4], n, TRUE), w = runif(n),
                  stringsAsFactors = FALSE)
  y <- data.frame(v = seq_len(m) + 500L, w = runif(m), junk1 = runif(m),
                  junk2 = "x", stringsAsFactors = FALSE)
  y$w[sample(m, 300)] <- NA
  fx <- tempfile(fileext = ".vtr"); fy <- tempfile(fileext = ".vtr")
  write_vtr(x, fx, batch_size = rg)
  write_vtr(y, fy, batch_size = rg)
  cols <- c("a", "v", "b", "g", "w.x", "w.y", "junk1", "junk2")
  list(x = x, y = y, fx = fx, fy = fy,
       inner = merge(x, y, by = "v")[, cols],
       left  = merge(x, y, by = "v", all.x = TRUE)[, cols],
       full  = merge(x, y, by = "v", all = TRUE)[, cols])
}

test_that("a join reads only the columns the plan above it uses", {
  j <- join_fixture(); on.exit(unlink(c(j$fx, j$fy)))

  q <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> select(g, w.y)
  txt <- plan_text(q)
  expect_match(txt, "2/5 cols \\(pruned\\)")
  expect_match(txt, "2/4 cols \\(pruned\\)")
  expect_same_rows(collect(q), j$inner[, c("g", "w.y")])

  # the suffixed name survives when the column it collided with is not read
  got <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> select(w.x, junk1) |>
    collect()
  expect_same_rows(got, j$inner[, c("w.x", "junk1")])

  got <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> collect()
  expect_same_rows(got, j$inner)

  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |> select(v, junk2) |> collect()
  expect_same_rows(got, j$left[, c("v", "junk2")])

  got <- tbl(j$fx) |> full_join(tbl(j$fy), by = "v") |> select(v, a, junk1) |>
    collect()
  expect_same_rows(got, j$full[, c("v", "a", "junk1")])

  q <- tbl(j$fx) |> semi_join(tbl(j$fy), by = "v") |> select(g)
  expect_match(plan_text(q), "1/4 cols \\(pruned\\)")
  expect_same_rows(collect(q), j$x[j$x$v %in% j$y$v, "g", drop = FALSE])

  got <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |>
    inner_join(tbl(j$fy) |> select(v, j3 = junk1), by = "v") |>
    select(v, j3, w.x) |> collect()
  want <- merge(j$inner, data.frame(v = j$y$v, j3 = j$y$junk1), by = "v")
  expect_same_rows(got, want[, c("v", "j3", "w.x")])

  got <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> group_by(g) |>
    summarise(n = n(), s = sum(junk1)) |> collect()
  want <- aggregate(junk1 ~ g, j$inner, sum)
  expect_equal(got$s[order(got$g)], want$junk1[order(want$g)])
})

test_that("a pruned join that spills keeps its column names", {
  j <- join_fixture(); on.exit(unlink(c(j$fx, j$fy)))
  old <- options(vectra.memory = 3000); on.exit(options(old), add = TRUE)
  got <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> select(v, w.y) |> collect()
  expect_same_rows(got, j$inner[, c("v", "w.y")])
  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |> select(w.x, junk1) |> collect()
  expect_same_rows(got, j$left[, c("w.x", "junk1")])
})

test_that("a filter above a join prunes row groups on both inputs", {
  j <- join_fixture(); on.exit(unlink(c(j$fx, j$fy)))
  n_pushed <- function(q) {
    txt <- plan_text(q)
    lengths(regmatches(txt, gregexpr("predicate pushdown", txt)))
  }

  q <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> filter(v <= 900, w.y > 0.2)
  expect_equal(n_pushed(q), 2)
  d <- j$inner
  expect_same_rows(collect(q), d[d$v <= 900 & !is.na(d$w.y) & d$w.y > 0.2, ])

  q <- tbl(j$fx) |> inner_join(tbl(j$fy), by = "v") |> filter(a > 0.5 | junk1 > 0.5)
  expect_equal(n_pushed(q), 0)
  expect_same_rows(collect(q), d[d$a > 0.5 | d$junk1 > 0.5, ])

  # key columns under different names
  q <- tbl(j$fx) |> inner_join(tbl(j$fy) |> rename(key = v), by = c("v" = "key")) |>
    filter(v > 4000, junk1 < 0.5)
  expect_equal(n_pushed(q), 2)
  expect_same_rows(collect(q), d[d$v > 4000 & d$junk1 < 0.5, ])

  # key columns of different types: the right input is not pruned on the key
  fy2 <- tempfile(fileext = ".vtr"); on.exit(unlink(fy2), add = TRUE)
  y2 <- j$y; y2$v <- as.double(y2$v)
  write_vtr(y2, fy2, batch_size = 500)
  q <- tbl(j$fx) |> inner_join(tbl(fy2), by = "v") |> filter(v > 4000)
  expect_equal(n_pushed(q), 1)
  expect_same_rows(collect(q), d[d$v > 4000, ])
})

test_that("pushdown below left, semi, anti and full joins keeps the rows", {
  j <- join_fixture(); on.exit(unlink(c(j$fx, j$fy)))
  l <- j$left

  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |> filter(w.y > 0.9) |> collect()
  expect_same_rows(got, l[!is.na(l$w.y) & l$w.y > 0.9, ])

  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |> filter(v > 4400) |> collect()
  expect_same_rows(got, l[l$v > 4400, ])

  # rows without a partner pass is.na() and `%in%` with NA in the set
  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |>
    filter(is.na(junk1), v <= 700) |> collect()
  expect_same_rows(got, l[is.na(l$junk1) & l$v <= 700, ])

  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |>
    filter(junk2 %in% c("zz", NA)) |> collect()
  expect_same_rows(got, l[l$junk2 %in% c("zz", NA), ])

  got <- tbl(j$fx) |> left_join(tbl(j$fy), by = "v") |>
    filter(junk1 > 0.95 | is.na(junk1)) |> collect()
  expect_same_rows(got, l[is.na(l$junk1) | l$junk1 > 0.95, ])

  got <- tbl(j$fx) |> semi_join(tbl(j$fy), by = "v") |> filter(v <= 800) |> collect()
  expect_same_rows(got, j$x[j$x$v %in% j$y$v & j$x$v <= 800, ])

  got <- tbl(j$fx) |> anti_join(tbl(j$fy), by = "v") |> filter(v > 4300) |> collect()
  expect_same_rows(got, j$x[!(j$x$v %in% j$y$v) & j$x$v > 4300, ])

  f <- j$full
  q <- tbl(j$fx) |> full_join(tbl(j$fy), by = "v") |> filter(v > 4400)
  expect_no_match(plan_text(q), "predicate pushdown")
  expect_same_rows(collect(q), f[f$v > 4400, ])
  got <- tbl(j$fx) |> full_join(tbl(j$fy), by = "v") |> filter(is.na(a)) |> collect()
  expect_same_rows(got, f[is.na(f$a), ])
})

test_that("bind_rows() inputs with filters of their own agree on the columns", {
  fx <- opt_fixture(); on.exit(unlink(fx$f))
  df <- fx$df

  build <- function()
    bind_rows(tbl(fx$f) |> filter(a > 50), tbl(fx$f) |> filter(b > 0.5)) |>
      select(id)
  want <- c(df$id[!is.na(df$a) & df$a > 50], df$id[!is.na(df$b) & df$b > 0.5])
  expect_equal(collect(build())$id, as.double(want))

  q <- build()
  invisible(capture.output(explain(q)))
  invisible(capture.output(explain(q)))
  expect_equal(collect(q)$id, as.double(want))

  got <- bind_rows(tbl(fx$f) |> filter(sp == "ant"), tbl(fx$f) |> filter(k <= 3)) |>
    group_by(sp) |> summarise(n = n()) |> collect()
  both <- rbind(df[df$sp == "ant", ], df[df$k <= 3, ])
  want <- as.data.frame(table(both$sp), stringsAsFactors = FALSE)
  expect_equal(got$n[order(got$sp)], as.double(want$Freq[order(want$Var1)]))
})
