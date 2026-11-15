# Loads the measured results used in the manuscript and defines helpers.
# Benchmark runs: data/bench_runs.csv (parsed from the harness's runs.jsonl).
# Case study:     data/case_facts.rds (written by scripts/case_facts.R).

.dir <- normalizePath(if (dir.exists("data")) "data" else file.path("..", "data"))
runs <- read.csv(file.path(.dir, "bench_runs.csv"), stringsAsFactors = FALSE,
                 colClasses = c(param = "character"))
runs$param_num <- suppressWarnings(as.numeric(runs$param))
bd <- readRDS(file.path(.dir, "bench_data.rds"))
MEM_GB <- bd$mem_limit_gb

tool_lab <- c(vectra = "vectra", vectra1g = "vectra, 1 GB budget", vectrapq = "vectra, Parquet input",
              arrow = "arrow", duckdb = "DuckDB", datatable = "data.table", sf = "sf")
tool_col <- c(vectra = "#2a78d6", vectra1g = "#eb6834", vectrapq = "#7fb2ea", arrow = "#1baf7a",
              duckdb = "#eda100", datatable = "#e87ba4", sf = "#7a52c7")
tool_shape <- c(vectra = 16, vectra1g = 17, vectrapq = 1, arrow = 15, duckdb = 18, datatable = 4, sf = 8)

# Memory budget of a vectra configuration in GB, from its label.
budget_gb <- function(tool) {
  b <- sub("^vectra", "", tool)
  ifelse(b == "" | b == "pq", MEM_GB / 2,
         ifelse(grepl("g$", b), as.numeric(sub("g$", "", b)), as.numeric(sub("m$", "", b)) / 1024))
}

# Summary over repetitions: median of successful runs, range, success count.
summ <- do.call(rbind, lapply(split(runs, list(runs$tool, runs$workload, runs$param), drop = TRUE),
  function(d) {
    ok <- d[d$ok, ]
    data.frame(tool = d$tool[1], workload = d$workload[1], param = d$param[1],
               param_num = d$param_num[1], n_runs = nrow(d), n_ok = nrow(ok),
               wall = if (nrow(ok)) median(ok$wall_s) else NA,
               wall_min = if (nrow(ok)) min(ok$wall_s) else NA,
               wall_max = if (nrow(ok)) max(ok$wall_s) else NA,
               inner = if (nrow(ok)) median(ok$inner_s) else NA,
               rss = if (nrow(ok)) median(ok$rss_mb) else median(d$rss_mb),
               rss_max = if (nrow(ok)) max(ok$rss_mb) else max(d$rss_mb),
               tmp = if (nrow(ok)) median(ok$tmp_mb) else NA,
               out = if (nrow(ok)) median(ok$out_mb) else NA,
               rchar = if (nrow(ok)) median(ok$rchar_mb) else NA,
               t_prep = if (nrow(ok)) median(ok$t_prep) else NA,
               iter = if (nrow(ok)) median(ok$iter) else NA,
               check_agree = length(unique(ok$check)) <= 1,
               check = if (nrow(ok)) ok$check[1] else NA,
               stringsAsFactors = FALSE)
  }))
rownames(summ) <- NULL

B <- function(tool, workload, param, stat = "wall") {
  r <- summ[summ$tool == tool & summ$workload == workload & summ$param == param, stat]
  if (!length(r)) NA else r
}
fmt <- function(x, digits = 1) {
  if (length(x) != 1 || is.na(x)) return("n/a")
  formatC(x, format = "f", digits = digits, big.mark = ",")
}
gb <- function(mb, digits = 1) fmt(mb / 1024, digits)
ratio <- function(a, b, digits = 1) fmt(a / b, digits)
# Range of a statistic over the parameter values of one tool and workload.
rng <- function(tool, workload, stat = "rss", digits = 0, scale = 1) {
  v <- summ[summ$tool == tool & summ$workload == workload & summ$n_ok > 0, stat] / scale
  if (!length(v)) return("n/a")
  paste(fmt(min(v), digits), "to", fmt(max(v), digits))
}

# Equivalence: for every configuration, all tools that completed returned the
# same checksum.
equiv <- do.call(rbind, lapply(split(summ, list(summ$workload, summ$param), drop = TRUE),
  function(d) data.frame(workload = d$workload[1], param = d$param[1],
                         n_tools = sum(d$n_ok > 0),
                         agree = length(unique(signif(d$check[d$n_ok > 0], 10))) <= 1)))

v <- readRDS(file.path(.dir, "versions.rds"))
for (nm in names(v)) assign(nm, v[[nm]])

cs_file <- file.path(.dir, "case_facts.rds")
CS <- if (file.exists(cs_file)) readRDS(cs_file) else
  list(snapshot_rows = NA, n_records = NA, n_clean = NA, n_cells = NA, n_occ = NA, n_species = NA,
       n_species_fit = NA, shard_rows = NULL, stages = NULL, fits = NULL)

# Tables: in PDF, wrap text columns at given widths and shrink wide tables to
# the text width; in HTML, a plain table.
ktab <- function(df, caption, widths = NULL, font_size = 8) {
  if (knitr::is_latex_output()) {
    k <- kableExtra::kbl(df, format = "latex", booktabs = TRUE, caption = caption,
                         row.names = FALSE, linesep = "")
    k <- kableExtra::kable_styling(k, font_size = font_size,
                                   latex_options = c("hold_position", if (is.null(widths)) "scale_down"))
    if (!is.null(widths))
      for (i in seq_along(widths)) if (!is.na(widths[i]))
        k <- kableExtra::column_spec(k, i, width = widths[i])
    k
  } else {
    knitr::kable(df, format = "html", caption = caption, row.names = FALSE)
  }
}
