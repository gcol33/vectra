test_that("write_sqlite + tbl_sqlite round-trips a data.frame", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars[1:10, ], db, "cars")
  result <- tbl_sqlite(db, "cars") |> collect()

  expect_equal(nrow(result), 10)
  expect_equal(ncol(result), ncol(mtcars))
  expect_equal(result$mpg, mtcars$mpg[1:10])
  expect_equal(result$cyl, mtcars$cyl[1:10])
})

test_that("tbl_sqlite + filter gives same result as R subset", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars, db, "cars")
  result <- tbl_sqlite(db, "cars") |>
    filter(cyl == 6) |>
    select(mpg, cyl) |>
    collect()

  expected <- mtcars[mtcars$cyl == 6, c("mpg", "cyl")]
  expect_equal(nrow(result), nrow(expected))
  expect_equal(result$mpg, expected$mpg)
})

test_that("tbl_sqlite handles string columns", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  df <- data.frame(name = c("Alice", "Bob", "Charlie"),
                   score = c(90, 85, 95),
                   stringsAsFactors = FALSE)
  write_sqlite(df, db, "people")
  result <- tbl_sqlite(db, "people") |> collect()

  expect_equal(result$name, c("Alice", "Bob", "Charlie"))
  expect_equal(result$score, c(90, 85, 95))
})

test_that("tbl_sqlite handles NA values", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  df <- data.frame(x = c(1, NA, 3), y = c("a", NA, "c"),
                   stringsAsFactors = FALSE)
  write_sqlite(df, db, "nulls")
  result <- tbl_sqlite(db, "nulls") |> collect()

  expect_equal(result$x[1], 1)
  expect_true(is.na(result$x[2]))
  expect_equal(result$x[3], 3)
  expect_true(is.na(result$y[2]))
})

test_that("tbl_sqlite works with filter pipeline", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars, db, "cars")
  result <- tbl_sqlite(db, "cars") |>
    filter(cyl == 6) |>
    select(mpg, cyl, hp) |>
    collect()

  expected <- mtcars[mtcars$cyl == 6, c("mpg", "cyl", "hp")]
  expect_equal(nrow(result), nrow(expected))
  expect_equal(result$mpg, expected$mpg)
})

test_that("tbl_sqlite works with group_by + summarise", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars, db, "cars")
  result <- tbl_sqlite(db, "cars") |>
    group_by(cyl) |>
    summarise(mean_mpg = mean(mpg)) |>
    arrange(cyl) |>
    collect()

  expect_equal(nrow(result), 3)
  expect_equal(result$cyl, c(4, 6, 8))
})

test_that("tbl_sqlite explain shows SqlScanNode", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars[1:5, ], db, "cars")
  node <- tbl_sqlite(db, "cars")
  plan <- capture.output(explain(node))
  expect_true(any(grepl("SqlScanNode", plan)))
})

test_that("write_sqlite streams from vectra_node", {
  f <- tempfile(fileext = ".vtr")
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(c(f, db)))

  write_vtr(mtcars, f)
  tbl(f) |>
    filter(cyl == 4) |>
    write_sqlite(db, "four_cyl")

  result <- tbl_sqlite(db, "four_cyl") |> collect()
  expected <- mtcars[mtcars$cyl == 4, ]
  expect_equal(nrow(result), nrow(expected))
  expect_equal(result$mpg, expected$mpg)
})

test_that("tbl_sqlite handles logical columns via INTEGER", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  df <- data.frame(flag = c(TRUE, FALSE, TRUE), val = c(1, 2, 3))
  write_sqlite(df, db, "bools")
  result <- tbl_sqlite(db, "bools") |> collect()

  # Bools stored as INTEGER in SQLite, read back as int64 → double
  expect_equal(result$val, c(1, 2, 3))
})

test_that("tbl_sqlite respects batch_size", {
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  write_sqlite(mtcars, db, "cars")
  result <- tbl_sqlite(db, "cars", batch_size = 5L) |> collect()
  expect_equal(nrow(result), nrow(mtcars))
  expect_equal(result$mpg, mtcars$mpg)
})

test_that("csv -> sqlite -> collect round-trip works", {
  csv_f <- tempfile(fileext = ".csv")
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(c(csv_f, db)))

  write.csv(mtcars[1:10, ], csv_f, row.names = FALSE)
  tbl_csv(csv_f) |> write_sqlite(db, "from_csv")

  result <- tbl_sqlite(db, "from_csv") |> collect()
  expect_equal(nrow(result), 10)
  expect_equal(result$mpg, mtcars$mpg[1:10])
})

test_that("write_sqlite writes a table of more leaf pages than one interior page holds", {
  skip_if_not_installed("RSQLite")
  skip_if_not_installed("DBI")
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))

  # About 70 bytes a row: some 1000 leaf pages of 4096 bytes, which need
  # several interior pages under a root.
  n <- 60000L
  df <- data.frame(id = seq_len(n),
                   v = seq_len(n) / 7,
                   s = sprintf("row-%06d-%s", seq_len(n), strrep("x", 40)),
                   stringsAsFactors = FALSE)
  write_sqlite(df, db, "t")
  expect_gt(file.size(db), 1000 * 4096)

  back <- tbl_sqlite(db, "t") |> collect()
  expect_equal(back$id, df$id)
  expect_equal(back$v, df$v)
  expect_equal(back$s, df$s)

  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE, after = FALSE)
  expect_equal(DBI::dbGetQuery(con, "PRAGMA integrity_check")[[1]], "ok")
  expect_equal(DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM t")$n, n)
  hit <- DBI::dbGetQuery(con, "SELECT s FROM t WHERE rowid IN (1, 31234, 60000)")
  expect_equal(hit$s, df$s[c(1L, 31234L, 60000L)])
})

test_that("write_sqlite writes a schema record larger than the first page holds", {
  skip_if_not_installed("RSQLite")
  skip_if_not_installed("DBI")

  wide <- function(n_cols, name_len) {
    df <- as.data.frame(matrix(as.numeric(seq_len(n_cols * 3L)), nrow = 3L))
    stem <- strrep("v", name_len - 4L)
    names(df) <- sprintf("%s_%03d", stem, seq_len(n_cols))
    df
  }
  check <- function(df) {
    db <- tempfile(fileext = ".sqlite")
    on.exit(unlink(db))
    write_sqlite(df, db, "t")
    con <- DBI::dbConnect(RSQLite::SQLite(), db)
    on.exit(DBI::dbDisconnect(con), add = TRUE, after = FALSE)
    expect_equal(DBI::dbGetQuery(con, "PRAGMA integrity_check")[[1]], "ok")
    expect_equal(DBI::dbReadTable(con, "t"), df)
    if (ncol(df) <= 64L)
      expect_equal(as.data.frame(collect(tbl_sqlite(db, "t"))), df)
  }

  # CREATE TABLE statements from just under one page to well over it: the
  # record fits on page 1, then needs a leaf of its own, then overflow pages.
  for (name_len in c(40L, 50:56, 70L, 200L)) check(wide(64L, name_len))
  check(wide(250L, 16L))
})

test_that("table and column names may hold quotes, commas and parentheses", {
  df <- data.frame(a = 1:2, b = c("x", "y"), c = c(0.5, 1.5), d = 3:4)
  names(df) <- c("he said \"x\", (y)", "\"", "it's [here]`", strrep("long\"", 80))
  tab <- "my \"t\" (1)"
  db <- tempfile(fileext = ".sqlite")
  on.exit(unlink(db))
  write_sqlite(df, db, tab)
  expect_equal(as.data.frame(collect(tbl_sqlite(db, tab))), df)

  skip_if_not_installed("RSQLite")
  skip_if_not_installed("DBI")
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE, after = FALSE)
  expect_equal(DBI::dbListTables(con), tab)
  expect_equal(DBI::dbReadTable(con, tab, check.names = FALSE), df)
})

test_that("tbl_sqlite reads every way SQLite quotes a name", {
  skip_if_not_installed("RSQLite")
  skip_if_not_installed("DBI")
  db <- tempfile(fileext = ".sqlite")
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit({ DBI::dbDisconnect(con); unlink(db) })
  DBI::dbExecute(con, paste0(
    "CREATE TABLE \"t (\"\"1\"\")\" (plain INTEGER, \"a \"\"b\"\"\" TEXT,\n",
    "  `c ``d` REAL, [e, f] DECIMAL(10, 2) DEFAULT 1, last TEXT DEFAULT ')')"))
  DBI::dbExecute(con, "INSERT INTO \"t (\"\"1\"\")\" VALUES (1, 'x', 2.5, 3, 'z')")
  r <- collect(tbl_sqlite(db, "t (\"1\")"))
  expect_identical(names(r), c("plain", "a \"b\"", "c `d", "e, f", "last"))
  expect_equal(r$last, "z")
  expect_equal(r[["c `d"]], 2.5)
})

test_that("write_sqlite raises an error when memory runs out at any point", {
  # Rows of about 1 kB fill more than 64 leaves, so the leaf list grows and the
  # tree gets an interior page.
  df <- data.frame(id = 1:300, s = strrep(c("a", "bc"), 600))
  db <- tempfile(fileext = ".sqlite")
  fail_alloc <- function(at) .Call(vectra:::C_sqlite_fail_alloc, at)
  on.exit({ fail_alloc(0); unlink(db) })

  fail_alloc(0)
  write_sqlite(df, db, "t")
  made <- fail_alloc(0)
  expect_gt(made, 8)
  expect_equal(as.data.frame(collect(tbl_sqlite(db, "t"))), df)
  for (at in seq_len(made)) {
    fail_alloc(at)
    expect_error(write_sqlite(df, db, "t"), "out of memory", info = at)
    expect_error(tbl_sqlite(db, "t"), "SQLite open failed", info = at)
  }
})

test_that("write_sqlite raises an error when the disk is full", {
  skip_if_not(file.exists("/dev/full"))
  expect_error(write_sqlite(mtcars, "/dev/full", "t"), "write_sqlite failed")
})
