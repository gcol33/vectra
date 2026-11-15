# Stage 3: the grid-cell table. The two WorldClim layers are read as tables
# with one row per pixel and joined on the cell key. A point-in-polygon join of
# the cell centres against the country polygons gives each cell its country
# and European subregion.
source("common.R")
suppressPackageStartupMessages(library(sf)); sf_use_s2(FALSE)
g <- GRID; geo <- Sys.getenv("GEO_DIR")
layer <- function(f) tbl_tiff(file.path(geo, f)) |>
  filter(x >= g$xmin, x < g$xmax, y > g$ymin, y <= g$ymax, !is.na(band1)) |>
  mutate(cell = floor((90 - y) / g$res) * g$ncol + floor((x + 180) / g$res))
bio1  <- layer("wc2.1_10m_bio_1.tif")  |> select(cell, x, y, bio1 = band1)
bio12 <- layer("wc2.1_10m_bio_12.tif") |> select(cell, bio12 = band1)
countries <- readRDS("eu_countries.rds")
inner_join(bio1, bio12, by = "cell") |>
  spatial_join(countries, coords = c("x", "y"), crs = 4326, left = FALSE, keep_geom = FALSE) |>
  mutate(lp = log1p(bio12), area_km2 = (g$res * 111.32)^2 * cos(y * pi / 180)) |>
  select(cell, x, y, bio1, lp, area_km2, adm0, region) |>
  write_vtr("cells.vtr")
cat("RESULT cells=", nrow(tbl("cells.vtr")), "\n", sep = "")
