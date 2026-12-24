test_that("collect() returns a character column holding bytes that are not UTF-8", {
  f <- tempfile(fileext = ".vtr")
  on.exit(unlink(f))
  latin1 <- rawToChar(as.raw(c(0x5a, 0xfc, 0x72, 0x69, 0x63, 0x68)))
  write_vtr(data.frame(id = 1:2, s = c(latin1, "0101"),
                       stringsAsFactors = FALSE), f)
  out <- collect(tbl(f))
  expect_equal(out$id, 1:2)
  expect_identical(charToRaw(out$s[1]), charToRaw(latin1))
  expect_identical(out$s[2], "0101")
})
