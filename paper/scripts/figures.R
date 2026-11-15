# Benchmark figures. Run from the paper directory: Rscript scripts/figures.R
# Every figure is drawn at the text width of the article (14 cm) with text at
# the body size (10 pt), so it is placed without scaling.
suppressPackageStartupMessages({library(ggplot2); library(patchwork)})
source("scripts/results.R")

FIG_W <- 14 / 2.54; FONT_PT <- 10; FONT <- "Palatino Linotype"
theme_rj <- function() theme_minimal(base_size = FONT_PT, base_family = FONT) +
  theme(text = element_text(colour = "black"),
        axis.text = element_text(size = FONT_PT, colour = "black"),
        legend.text = element_text(size = FONT_PT),
        panel.grid.minor = element_blank(),
        panel.grid.major = element_line(colour = "grey90", linewidth = 0.3),
        axis.line = element_line(colour = "grey40", linewidth = 0.3),
        axis.ticks = element_line(colour = "grey40", linewidth = 0.3),
        legend.position = "bottom", legend.title = element_blank(),
        legend.key.width = unit(1.2, "lines"), legend.margin = margin(0, 0, 0, 0),
        legend.key.spacing.x = unit(4, "pt"),
        plot.title = element_text(size = FONT_PT, face = "bold"),
        plot.title.position = "plot",
        plot.margin = margin(4, 8, 2, 2))
save_fig <- function(name, p, height) {
  ggsave(file.path("figures", paste0(name, ".pdf")), p, width = FIG_W, height = height, device = cairo_pdf)
  ggsave(file.path("figures", paste0(name, ".png")), p, width = FIG_W, height = height, dpi = 300)
}

sc_col <- function(tools) scale_colour_manual(values = tool_col[tools], labels = tool_lab[tools], breaks = tools)
sc_shp <- function(tools) scale_shape_manual(values = tool_shape[tools], labels = tool_lab[tools], breaks = tools)
short <- function(x) ifelse(x >= 1e6, paste0(x / 1e6, "M"), ifelse(x >= 1e3, paste0(x / 1e3, "k"), x))
lab_s <- function(x) paste0(format(x, drop0trailing = TRUE, trim = TRUE, scientific = FALSE), " s")
lab_gb <- function(x) ifelse(x < 1, paste0(round(x * 1000), " MB"), paste0(format(x, drop0trailing = TRUE, trim = TRUE), " GB"))
mem_breaks <- c(0.1, 0.25, 0.5, 1, 2, 4, 8)
mem_limit <- function() geom_hline(yintercept = MEM_GB, linetype = "22", colour = "grey35", linewidth = 0.35)

# One panel: a statistic of one workload against its parameter, one line per
# tool. Runs killed for lack of memory are crosses at the memory they reached.
panel <- function(w, y, xlab, tools, title, x_breaks = NULL, x_lab = short) {
  d <- summ[summ$workload == w & summ$tool %in% tools, ]
  d$y <- if (y == "rss") d$rss / 1024 else d[[y]]
  d$failed <- d$n_ok == 0
  if (is.null(x_breaks)) x_breaks <- sort(unique(d$param_num))
  p <- ggplot(d[!d$failed, ], aes(param_num, y, colour = tool, shape = tool, group = tool)) +
    geom_line(linewidth = 0.5) + geom_point(size = 1.9, stroke = 0.8) +
    sc_col(tools) + sc_shp(tools) +
    scale_x_log10(breaks = x_breaks, labels = x_lab, name = xlab) +
    labs(y = NULL, title = title) + theme_rj()
  if (y == "rss") {
    if (any(d$failed))
      p <- p + geom_point(data = d[d$failed, ], shape = 4, size = 2.4, stroke = 1, show.legend = FALSE)
    p <- p + mem_limit() + scale_y_log10(breaks = mem_breaks, labels = lab_gb, limits = c(0.07, 9))
  } else p <- p + scale_y_log10(labels = lab_s)
  p
}
two <- function(a, b, rows = 1) a + b + plot_layout(guides = "collect") &
  theme(legend.position = "bottom") & guides(colour = guide_legend(nrow = rows), shape = guide_legend(nrow = rows))

# ---- Streaming pipeline as the input grows -------------------------------------
t_stream <- c("vectra", "vectrapq", "arrow", "duckdb", "datatable")
save_fig("stream", two(panel("stream", "wall", "Input rows", t_stream, "Elapsed time"),
                       panel("stream", "rss", "Input rows", t_stream, "Peak memory"), rows = 2), 3.1)

# ---- Returning a result to R or writing it to a file ---------------------------
t3 <- c("vectra", "arrow", "duckdb")
cs <- function(w, title) {
  d <- summ[summ$workload == w & summ$tool %in% t3, ]; d$rows <- d$param_num * 5e7
  ggplot(d, aes(rows, rss / 1024, colour = tool, shape = tool, group = tool)) +
    geom_line(linewidth = 0.5) + geom_point(size = 1.9, stroke = 0.8) + sc_col(t3) + sc_shp(t3) +
    scale_x_log10(breaks = sort(unique(d$rows)), labels = short, name = "Rows in the result") +
    scale_y_log10(breaks = mem_breaks, labels = lab_gb, limits = c(0.07, 9)) + mem_limit() +
    labs(y = NULL, title = title) + theme_rj()
}
save_fig("collect", two(cs("collect", "Result collected into R"), cs("sink", "Result written to a file")), 2.9)

# ---- Peak memory against the memory budget -------------------------------------
bw <- c(sort = "Sort, 50M rows", join = "Join, 50M x 50M rows", groups = "Group by, 10M groups")
d <- summ[grepl("^vectra($|[0-9])", summ$tool) & summ$workload %in% names(bw) &
          ((summ$workload == "groups" & summ$param == "1e7") | (summ$workload != "groups" & summ$param == "5e7")), ]
d$budget <- budget_gb(d$tool); d$op <- factor(bw[d$workload], bw)
bx <- sort(unique(d$budget))
op_shape <- scale_shape_manual(values = c(16, 17, 15)); op_col <- scale_colour_manual(values = c("#1b3a5c", "#2a78d6", "#8fbdf0"))
bud <- function(y, title, lab, diag = FALSE) {
  p <- ggplot(d, aes(budget, .data[[y]], colour = op, shape = op, group = op))
  if (diag) p <- p + geom_abline(slope = 1, intercept = 0, linetype = "22", colour = "grey35", linewidth = 0.35)
  p + geom_line(linewidth = 0.5) + geom_point(size = 1.9) + op_shape + op_col +
    scale_x_log10(breaks = bx, labels = function(x) format(x, drop0trailing = TRUE), name = "Memory budget (GB)") +
    scale_y_log10(labels = lab, breaks = if (diag) mem_breaks else waiver()) +
    labs(y = NULL, title = title) + theme_rj()
}
d$rss_gb <- d$rss / 1024; d$tmp_gb <- d$tmp / 1024
save_fig("budget", two(bud("rss_gb", "Peak memory", lab_gb, diag = TRUE), bud("wall", "Elapsed time", lab_s)), 2.9)

# ---- Grouping and joining 50 million rows --------------------------------------
t5 <- c("vectra", "vectra1g", "arrow", "duckdb", "datatable")
f <- (panel("groups", "wall", "Distinct groups", t5, "Group by: elapsed time") |
      panel("groups", "rss", "Distinct groups", t5, "Group by: peak memory")) /
     (panel("join", "wall", "Rows in the right-hand table", t5, "Join: elapsed time") |
      panel("join", "rss", "Rows in the right-hand table", t5, "Join: peak memory")) +
     plot_layout(guides = "collect") & theme(legend.position = "bottom") &
     guides(colour = guide_legend(nrow = 2), shape = guide_legend(nrow = 2))
save_fig("stateful", f, 5.3)

# ---- Point-in-polygon join -----------------------------------------------------
tp <- c("vectra", "sf", "duckdb")
save_fig("pip", two(panel("pip", "wall", "Points", tp, "Elapsed time"),
                    panel("pip", "rss", "Points", tp, "Peak memory")), 2.9)

# ---- Memory over the run of one query ------------------------------------------
tf <- list.files(file.path(.dir, "traces"), "\\.tsv$", full.names = TRUE)
if (length(tf)) {
  tr <- do.call(rbind, lapply(tf, function(p) {
    x <- read.delim(p); if (!nrow(x)) return(NULL)
    id <- strsplit(sub("\\.tsv$", "", basename(p)), "_")[[1]]
    data.frame(tool = id[1], workload = id[2], t = x$t, rss = x$rss_kb / 1024^2)
  }))
  tw <- c(stream = "Filter and write, 100M rows", sort = "Sort, 50M rows", join = "Join, 50M x 50M rows")
  tr$panel <- factor(tw[tr$workload], tw)
  tt <- intersect(c("vectra", "vectra1g", "arrow", "duckdb", "datatable"), unique(tr$tool))
  p <- ggplot(tr, aes(t, rss, colour = tool, group = tool)) + geom_line(linewidth = 0.5) + mem_limit() +
    facet_wrap(~ panel, scales = "free_x", nrow = 1) +
    scale_colour_manual(values = tool_col[tt], labels = tool_lab[tt], breaks = tt) +
    scale_x_continuous("Time since start", labels = lab_s) +
    scale_y_continuous(NULL, labels = function(x) paste0(x, " GB"), breaks = c(0, 2, 4, 6, 8), limits = c(0, 8.4)) +
    theme_rj() + theme(strip.text = element_text(size = FONT_PT, face = "bold", hjust = 0)) +
    guides(colour = guide_legend(nrow = 2))
  save_fig("traces", p, 3.1)
}
# ---- Schematic: where the data are while a plan runs ---------------------------
# Coordinates in cm on a 14 x 6.2 cm canvas. The lower band is the disk, the
# upper band is memory.
local({
  blue <- tool_col[["vectra"]]; ink <- "grey20"; ts <- FONT_PT / .pt
  box <- function(x0, x1, y0, y1, fill = "white", col = ink, lw = 0.35)
    annotate("rect", xmin = x0, xmax = x1, ymin = y0, ymax = y1, fill = fill, colour = col, linewidth = lw)
  lab <- function(x, y, s, ...) annotate("text", x = x, y = y, label = s, size = ts, family = FONT, colour = "black", ...)
  arr <- function(x0, y0, x1, y1) annotate("segment", x = x0, y = y0, xend = x1, yend = y1, colour = "grey10",
    linewidth = 0.4, linejoin = "mitre", arrow = arrow(length = unit(1.5, "mm"), type = "closed", angle = 22))
  blocks <- function(x0, y0, nx, ny, w = 0.42, h = 0.24, gap = 0.07, hi = NULL) {
    g <- expand.grid(i = seq_len(nx) - 1, j = seq_len(ny) - 1)
    g$fill <- "white"; if (!is.null(hi)) g$fill[hi] <- blue
    annotate("rect", xmin = x0 + g$i * (w + gap), xmax = x0 + g$i * (w + gap) + w,
             ymin = y0 + g$j * (h + gap), ymax = y0 + g$j * (h + gap) + h,
             fill = g$fill, colour = ink, linewidth = 0.3)
  }
  p <- ggplot() + coord_equal(xlim = c(0, 14), ylim = c(0, 6.2), expand = FALSE) + theme_void() +
    box(0.1, 13.9, 0.1, 2.75, fill = "grey95", col = NA) + box(0.1, 13.9, 2.95, 6.1, fill = "#eef4fc", col = NA) +
    lab(0.3, 2.45, "Disk", hjust = 0, fontface = "bold") + lab(0.3, 5.8, "Memory", hjust = 0, fontface = "bold") +
    # input file and the batch read from it
    blocks(0.5, 0.62, 4, 5, hi = 14) + lab(1.45, 0.34, "input file") +
    box(1.0, 1.9, 3.75, 4.35, fill = blue, col = ink) + lab(1.45, 4.75, "one batch") + arr(1.2, 1.82, 1.4, 3.7) +
    # operations
    box(3.4, 5.9, 3.6, 4.5) + lab(4.65, 4.05, "filter, mutate") + arr(1.95, 4.05, 3.35, 4.05) +
    box(7.0, 10.0, 3.6, 4.5) + lab(8.5, 4.05, "sort, join, group") + arr(5.95, 4.05, 6.95, 4.05) +
    box(7.0, 10.0, 4.85, 5.35) + box(7.0, 9.1, 4.85, 5.35, fill = blue, col = ink) + lab(8.5, 5.72, "memory budget") +
    # temporary files
    blocks(7.55, 1.2, 4, 2) + lab(8.5, 0.85, "temporary files") +
    arr(8.2, 3.55, 8.2, 1.9) + arr(8.8, 1.9, 8.8, 3.55) +
    # ends of the stream
    box(11.4, 13.6, 5.05, 5.75) + lab(12.5, 5.4, "data frame") + arr(10.05, 4.3, 11.35, 5.3) +
    box(11.4, 13.6, 3.6, 4.5) + lab(12.5, 4.05, "R function") + arr(10.05, 4.05, 11.35, 4.05) +
    blocks(11.55, 1.2, 4, 2, hi = 7) + lab(12.5, 0.85, "file or partitions") +
    arr(10.05, 3.8, 11.9, 1.95) + arr(12.75, 1.95, 12.75, 3.55)
  ggsave("figures/schematic.pdf", p, width = FIG_W, height = FIG_W * 6.2 / 14, device = cairo_pdf)
  ggsave("figures/schematic.png", p, width = FIG_W, height = FIG_W * 6.2 / 14, dpi = 300)
})
if (!is.null(CS$fits)) source("scripts/fig_case.R")
cat("figures written\n")
