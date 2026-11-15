# Country polygons for the case study: Natural Earth 1:10m countries of Europe
# (plus Cyprus), cropped to the study window, with the subregion Natural Earth
# records for each. Run once, outside the measured stages.
suppressMessages(library(sf)); sf_use_s2(FALSE)
w <- st_read(file.path(Sys.getenv("NE_DIR"), "ne_10m_admin_0_countries.shp"), quiet = TRUE)
eu <- w[w$CONTINENT == "Europe" | w$ADM0_A3 %in% c("CYP", "CYN"), c("ADM0_A3", "NAME", "SUBREGION")]
bb <- st_as_sfc(st_bbox(c(xmin = -25, ymin = 34, xmax = 45, ymax = 72), crs = 4326))
eu <- st_cast(suppressWarnings(st_intersection(eu, bb)), "MULTIPOLYGON")
names(eu)[1:3] <- c("adm0", "name", "region")
eu$region[eu$adm0 %in% c("CYP", "CYN")] <- "Southern Europe"
saveRDS(eu, "eu_countries.rds")
print(table(eu$region))
