# Copies the measurements out of the benchmark and case-study directories into
# paper/data. Run from the paper directory:
#   Rscript scripts/export_runs.R <bench dir> [<case dir>]
source("scripts/parse_runs.R")
a <- commandArgs(TRUE); bench <- a[1]
x <- parse_runs(file.path(bench, "results", "runs.jsonl"))
write.csv(x, "data/bench_runs.csv", row.names = FALSE)
file.copy(file.path(bench, "results", c("bench_data.rds", "versions.rds")), "data", overwrite = TRUE)
tr <- list.files(file.path(bench, "results", "traces"), "\\.tsv$", full.names = TRUE)
if (length(tr)) {
  dir.create("data/traces", FALSE)
  file.copy(tr, "data/traces", overwrite = TRUE)
}
cat(nrow(x), "runs,", sum(!x$ok), "not completed,", length(tr), "traces\n")
if (length(a) > 1) { CASE_DIR <- a[2]; source("scripts/case_facts.R") }
