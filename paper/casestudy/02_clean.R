# Stage 2: record filters and the grid-cell key, streamed to disk.
source("common.R")
g <- GRID
keep_basis <- c("HUMAN_OBSERVATION", "PRESERVED_SPECIMEN", "OCCURRENCE",
                "OBSERVATION", "MATERIAL_SAMPLE", "MACHINE_OBSERVATION")
q <- tbl("records.vtr") |>
  filter(occurrencestatus == "PRESENT", taxonrank == "SPECIES",
         !is.na(specieskey), !is.na(lon), !is.na(lat),
         is.na(unc) | unc <= 10000, year >= 1950,
         basisofrecord %in% keep_basis,
         lon >= g$xmin, lon < g$xmax, lat > g$ymin, lat <= g$ymax) |>
  mutate(cell = floor((90 - lat) / g$res) * g$ncol + floor((lon + 180) / g$res)) |>
  select(specieskey, cell, year, datasetkey)
explain(q)
write_vtr(q, "clean.vtr", batch_size = 131072)
cat("RESULT clean=", format(nrow(tbl("clean.vtr")), scientific = FALSE), "\n", sep = "")
