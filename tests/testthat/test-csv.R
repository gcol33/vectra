# --- write_csv tests ---

test_that("write_csv from node round-trips all types", {
  df <- data.frame(a = c(1L, 2L, 3L), b = c(1.5, 2.5, 3.5),
                   c = c(TRUE, FALSE, TRUE),
                   d = c("x", "y", "z"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(result$a, c(1, 2, 3))
  expect_equal(result$b, c(1.5, 2.5, 3.5))
  expect_equal(result$c, c(TRUE, FALSE, TRUE))
  expect_equal(result$d, c("x", "y", "z"))
})

test_that("write_csv handles NAs", {
  df <- data.frame(a = c(1L, NA, 3L), b = c(NA, 2.5, NA),
                   c = c(TRUE, NA, FALSE),
                   d = c(NA, "y", NA), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_true(is.na(result$a[2]))
  expect_true(is.na(result$b[1]))
  expect_true(is.na(result$c[2]))
  expect_true(is.na(result$d[1]))
  expect_equal(result$a[1], 1)
  expect_equal(result$d[2], "y")
})

test_that("write_csv quotes strings with commas", {
  df <- data.frame(x = c("a,b", "c\"d", "normal"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(result$x, c("a,b", "c\"d", "normal"))
})

test_that("write_csv quotes strings with newlines", {
  df <- data.frame(x = c("line1\nline2", "ok"), stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(result$x, c("line1\nline2", "ok"))
})

test_that("write_csv from data.frame works", {
  df <- data.frame(a = c(1.0, 2.0), b = c("x", "y"), stringsAsFactors = FALSE)
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(csv))
  write_csv(df, csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(result$a, c(1, 2))
  expect_equal(result$b, c("x", "y"))
})

test_that("write_csv streams after filter", {
  df <- data.frame(x = 1:10, y = letters[1:10], stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> filter(x > 7) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(nrow(result), 3)
  expect_equal(result$y, c("h", "i", "j"))
})

test_that("write_csv streams after mutate", {
  df <- data.frame(x = c(1.0, 2.0, 3.0))
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> mutate(y = x * 10) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  expect_equal(result$y, c(10, 20, 30))
})

test_that("write_csv streams after summarise", {
  df <- data.frame(g = c("a", "a", "b"), v = c(1.0, 2.0, 3.0),
                   stringsAsFactors = FALSE)
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> group_by(g) |> summarise(s = sum(v)) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE)
  result <- result[order(result$g), ]
  expect_equal(result$g, c("a", "b"))
  expect_equal(result$s, c(3, 3))
})

test_that("write_csv empty result", {
  df <- data.frame(x = c(1.0, 2.0, 3.0))
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> filter(x > 100) |> write_csv(csv)
  lines <- readLines(csv)
  expect_equal(length(lines), 1)  # header only
  expect_equal(lines[1], "x")
})

test_that("write_csv column names with special chars are quoted", {
  df <- data.frame(1.0, 2.0)
  names(df) <- c("a,b", "c d")
  f <- tempfile(fileext = ".vtr")
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(c(f, csv)))
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  result <- read.csv(csv, stringsAsFactors = FALSE, check.names = FALSE)
  expect_true("a,b" %in% names(result))
  expect_true("c d" %in% names(result))
})

test_that("write_csv writes dates as ISO 8601 and tbl_csv reads them back", {
  df <- data.frame(
    d = as.Date(c("2020-02-29", "1899-12-31", NA, "0099-01-01")),
    t = as.POSIXct(c(0, -1.25, NA, 1700000000.1), origin = "1970-01-01", tz = "Europe/Vienna")
  )
  df$i <- structure(c(0L, 18000L, NA, -1L), class = "Date")
  csv <- tempfile(fileext = ".csv")
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(c(csv, f)))
  lines <- c("d,t,i",
             "2020-02-29,1970-01-01T00:00:00Z,1970-01-01",
             "1899-12-31,1969-12-31T23:59:58.75Z,2019-04-14",
             "NA,NA,NA",
             "0099-01-01,2023-11-14T22:13:20.1Z,1969-12-31")
  write_csv(df, csv)
  expect_identical(readLines(csv), lines)
  write_vtr(df, f)
  tbl(f) |> write_csv(csv)
  expect_identical(readLines(csv), lines)

  r <- expect_no_warning(
    tbl_csv(csv, col_types = c(d = "Date", t = "POSIXct", i = "Date")) |> collect())
  expect_equal(r$d, df$d)
  expect_equal(as.numeric(r$t), as.numeric(df$t), tolerance = 1e-12)
  expect_s3_class(r$t, "POSIXct")
  expect_identical(attr(r$t, "tzone"), "UTC")
  expect_equal(as.numeric(r$i), as.numeric(df$i))
  expect_type(tbl_csv(csv) |> collect() |> getElement("d"), "character")
})

test_that("fractions of a second that round up carry over", {
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(csv))
  write_csv(data.frame(t = as.POSIXct(59.9999999, origin = "1970-01-01", tz = "UTC")), csv)
  expect_identical(readLines(csv)[2], "1970-01-01T00:01:00Z")
})

test_that("col_types reads ISO date-times with offsets and rejects others", {
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(csv))
  writeLines(c("t", "2024-03-01T12:30:00+02:00", "2024-03-01 12:30", "2024-03-01",
               "2024-03-01T12:30:00.5-0130", "2024-03-01T12:30:00+01"), csv)
  r <- tbl_csv(csv, col_types = c(t = "POSIXct")) |> collect()
  iso <- function(x) as.numeric(as.POSIXct(x, tz = "UTC"))
  expect_equal(as.numeric(r$t),
               c(iso("2024-03-01 10:30:00"), iso("2024-03-01 12:30:00"), iso("2024-03-01"),
                 iso("2024-03-01 14:00:00") + 0.5, iso("2024-03-01 11:30:00")))
  writeLines(c("t", "2024-03-01", "2024-02-30", "2024-03-01T25:00:00Z",
               "2024-03-01T12", "2024-03-01T12:30:00Zz", "2024-03-01T12:30:00."), csv)
  expect_warning(r <- tbl_csv(csv, col_types = c(t = "POSIXct")) |> collect(), "'t'")
  expect_identical(is.na(r$t), c(FALSE, rep(TRUE, 5)))
  expect_error(tbl_csv(csv, col_types = c(t = "date")), "unknown type")
})

test_that("empty strings and the text NA survive a CSV round trip", {
  df <- data.frame(s = c("", NA, "NA", "na", "a\"b", "x"), i = c(1, 2, NA, 4, 5, 6))
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(csv))
  write_csv(df, csv)
  expect_identical(readLines(csv),
                   c("s,i", "\"\",1", "NA,2", "\"NA\",NA", "\"na\",4", "\"a\"\"b\",5", "x,6"))
  expect_equal(tbl_csv(csv) |> collect(), df)
  one <- data.frame(s = c("a", "", NA, "b"))
  write_csv(one, csv)
  expect_equal(tbl_csv(csv) |> collect(), one)
})

test_that("quoted empty and NA fields are missing in a column that is not character", {
  csv <- tempfile(fileext = ".csv")
  on.exit(unlink(csv))
  writeLines(c("i,s", "\"1\",\"\"", "\"\",", "\"NA\",\"b\""), csv)
  r <- expect_no_warning(tbl_csv(csv) |> collect())
  expect_equal(r$i, c(1, NA, NA))
  expect_identical(r$s, c("", NA, "b"))
})
