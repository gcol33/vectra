# Case-study figure: coefficients of niche breadth by European subregion.
# Sourced at the end of scripts/figures.R (theme_rj, save_fig, CS in scope).
f <- CS$fits[CS$fits$region != "Europe" & CS$fits$term %in% c("log(br_T)", "log(br_P)"), ]
f$predictor <- factor(ifelse(f$term == "log(br_T)", "Temperature breadth", "Precipitation breadth"),
                      c("Temperature breadth", "Precipitation breadth"))
f$lo <- f$estimate - 1.96 * f$se; f$hi <- f$estimate + 1.96 * f$se
f$region <- factor(f$region, rev(sort(unique(f$region))))
p <- ggplot(f, aes(estimate, region)) +
  geom_vline(xintercept = 0, colour = "grey50", linewidth = 0.3) +
  geom_segment(aes(x = lo, xend = hi, yend = region), colour = tool_col[["vectra"]], linewidth = 0.6) +
  geom_point(size = 2, colour = tool_col[["vectra"]]) +
  facet_wrap(~ predictor, nrow = 1) +
  labs(x = "Coefficient", y = NULL) + theme_rj() +
  theme(panel.grid.major.y = element_blank(),
        strip.text = element_text(size = FONT_PT, face = "bold", hjust = 0),
        panel.spacing.x = unit(14, "pt"))
save_fig("case", p, 2.2)
