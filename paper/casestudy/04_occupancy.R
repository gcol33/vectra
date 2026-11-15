# Stage 4: one row per species and cell, with the cell attributes attached.
source("common.R")
tbl("clean.vtr") |>
  group_by(specieskey, cell) |>
  summarise(n = n(), n_ds = n_distinct(datasetkey), first = min(year), last = max(year)) |>
  inner_join(tbl("cells.vtr"), by = "cell") |>
  write_vtr("occ_env.vtr", batch_size = 131072)
cat("RESULT occ_env=", format(nrow(tbl("occ_env.vtr")), scientific = FALSE), "\n", sep = "")
