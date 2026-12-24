# Utility/convenience verbs: rename, relocate, transmute, distinct, pull,
# head, tail, slice_head, slice_tail, slice_min, slice_max, slice

#' Rename columns
#'
#' @param .data A `vectra_node` object.
#' @param ... Rename pairs: `new_name = old_name`.
#'
#' @return A new `vectra_node` with renamed columns.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> rename(miles_per_gallon = mpg) |> collect() |> head()
#' unlink(f)
#'
#' @export
rename <- function(.data, ...) {
  UseMethod("rename")
}

#' @export
rename.vectra_node <- function(.data, ...) {
  schema <- .Call(C_node_schema, .data$.node)
  existing <- schema$name
  proxy <- schema_proxy(schema)

  sel <- tidyselect::eval_rename(rlang::expr(c(...)), data = proxy)
  new_names <- names(sel)
  old_names <- unname(existing[sel])

  # Build project: pass-through all columns, with col_ref exprs for renames
  out_names <- existing
  expr_lists <- vector("list", length(out_names))
  for (i in seq_along(old_names)) {
    idx <- match(old_names[i], out_names)
    out_names[idx] <- new_names[i]
    expr_lists[[idx]] <- list(kind = "col_ref", name = old_names[i])
  }
  new_xptr <- .Call(C_project_node, .data$.node, out_names, expr_lists)
  # Update group names if any were renamed
  grps <- .data$.groups
  if (!is.null(grps)) {
    for (i in seq_along(old_names)) {
      grps[grps == old_names[i]] <- new_names[i]
    }
  }
  out <- .derive_node(.data, new_xptr, groups = grps)
  geom <- .data$.geom
  if (!is.null(geom) && geom %in% old_names)
    out$.geom <- new_names[match(geom, old_names)]
  out
}

#' Relocate columns
#'
#' @param .data A `vectra_node` object.
#' @param ... Column names to move.
#' @param .before Column name to place before (unquoted).
#' @param .after Column name to place after (unquoted).
#'
#' @return A new `vectra_node` with reordered columns.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> relocate(hp, wt, .before = cyl) |> collect() |> head()
#' unlink(f)
#'
#' @export
relocate <- function(.data, ..., .before = NULL, .after = NULL) {
  UseMethod("relocate")
}

#' @export
relocate.vectra_node <- function(.data, ..., .before = NULL, .after = NULL) {
  schema <- .Call(C_node_schema, .data$.node)
  existing <- schema$name
  proxy <- schema_proxy(schema)

  sel <- tidyselect::eval_select(rlang::expr(c(...)), data = proxy)
  to_move <- unname(existing[sel])

  .before <- if (!missing(.before)) {
    bsel <- tidyselect::eval_select(rlang::enquo(.before), data = proxy)
    unname(existing[bsel])
  } else NULL
  .after <- if (!missing(.after)) {
    asel <- tidyselect::eval_select(rlang::enquo(.after), data = proxy)
    unname(existing[asel])
  } else NULL
  if (!is.null(.before) && length(.before) == 0L)
    stop(".before selects no column")
  if (!is.null(.after) && length(.after) == 0L)
    stop(".after selects no column")

  remaining <- setdiff(existing, to_move)

  # The moved columns go in after the first `n_lead` of the columns that stay.
  # The anchor's position is taken in the input order, so an anchor that is
  # itself being moved still marks a place.
  remaining_pos <- match(remaining, existing)
  if (!is.null(.before)) {
    n_lead <- sum(remaining_pos < match(.before[1], existing))
  } else if (!is.null(.after)) {
    n_lead <- sum(remaining_pos <= match(.after[1], existing))
  } else {
    n_lead <- 0L
  }
  out_names <- c(remaining[seq_len(n_lead)], to_move,
                 remaining[seq_len(length(remaining) - n_lead) + n_lead])

  expr_lists <- vector("list", length(out_names))
  new_xptr <- .Call(C_project_node, .data$.node, out_names, expr_lists)
  .derive_node(.data, new_xptr, groups = .data$.groups)
}

#' Keep only columns from mutate expressions
#'
#' Like [mutate()] but drops all other columns.
#'
#' @param .data A `vectra_node` object.
#' @param ... Named expressions.
#'
#' @return A new `vectra_node` with only the computed columns.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> transmute(kpl = mpg * 0.425) |> collect() |> head()
#' unlink(f)
#'
#' @export
transmute <- function(.data, ...) {
  UseMethod("transmute")
}

#' @export
transmute.vectra_node <- function(.data, ...) {
  dots <- .capture_dots(...)
  # Expand across() calls
  schema <- .Call(C_node_schema, .data$.node)
  proxy <- schema_proxy(schema)
  dots <- expand_across(dots, schema$name, parent.frame(), proxy)
  dot_names <- names(dots)
  if (is.null(dot_names) || any(dot_names == ""))
    stop("all transmute expressions must be named")

  # transmute = mutate then keep only the created columns, so it inherits
  # mutate's left-to-right sequencing (transmute(a = x + 1, b = a * 2)).
  node <- .apply_mutate_dots(.data, dots, parent.frame())

  # Keep the grouping columns (first, as dplyr does) plus the transmuted
  # columns, dropping every other pass-through column.
  groups <- if (!is.null(.data$.groups)) .data$.groups else character(0)
  keep <- unique(c(groups, dot_names))
  present <- .Call(C_node_schema, node$.node)$name
  keep <- keep[keep %in% present]
  new_xptr <- .Call(C_project_node, node$.node, keep, vector("list", length(keep)))
  .derive_node(.data, new_xptr, groups = .data$.groups)
}

#' Keep distinct/unique rows
#'
#' @param .data A `vectra_node` object.
#' @param ... Column names (unquoted). If empty, uses all columns.
#' @param .keep_all If `TRUE`, keep all columns (not just those in `...`).
#'
#' @return A `vectra_node` with unique rows.
#'
#' @details
#' Uses hash-based grouping with zero aggregations. When `.keep_all = TRUE`
#' with a column subset, falls back to R's `duplicated()` with a message.
#'
#' This is a materializing operation.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> distinct(cyl) |> collect()
#' unlink(f)
#'
#' @export
distinct <- function(.data, ..., .keep_all = FALSE) {
  UseMethod("distinct")
}

#' @export
distinct.vectra_node <- function(.data, ..., .keep_all = FALSE) {
  schema <- .Call(C_node_schema, .data$.node)
  proxy <- schema_proxy(schema)

  col_quos <- rlang::enquos(...)
  if (length(col_quos) == 0) {
    key_names <- schema$name
  } else {
    sel <- tidyselect::eval_select(rlang::expr(c(!!!col_quos)), data = proxy)
    key_names <- unname(schema$name[sel])
  }

  if (.keep_all && length(col_quos) > 0) {
    # .keep_all with subset of columns: fall back to collect + base R
    message("distinct(.keep_all = TRUE) with column subset: falling back to R")
    df <- collect(.data, sf = FALSE)
    return(df[!duplicated(df[, key_names, drop = FALSE]), , drop = FALSE])
  }

  # Use group_agg with zero aggregations to get unique key combos
  agg_specs <- list()
  new_xptr <- .group_agg_node(.data$.node, key_names, agg_specs)
  .derive_node(.data, new_xptr, groups = NULL)
}

#' Extract a single column as a vector
#'
#' @param .data A `vectra_node` object.
#' @param var Column name (unquoted) or positive integer position.
#'
#' @return A vector.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> pull(mpg) |> head()
#' unlink(f)
#'
#' @export
pull <- function(.data, var = -1) {
  UseMethod("pull")
}

#' @export
pull.vectra_node <- function(.data, var = -1) {
  var_expr <- rlang::quo_squash(rlang::enquo(var))
  ref <- if (is.call(var_expr)) .col_ref_name(var_expr, parent.frame())
  if (!is.null(ref)) var_expr <- as.name(ref)
  # Validate length 1 for literal values (not symbols that need schema lookup)
  if (!is.name(var_expr)) {
    val <- eval(var_expr, parent.frame())
    if (length(val) != 1)
      stop(sprintf("var must be length 1, got length %d", length(val)))
  }
  schema <- .Call(C_node_schema, .data$.node)

  if (is.name(var_expr)) {
    nm <- as.character(var_expr)
    if (nm %in% schema$name) {
      col_name <- nm
    } else {
      # Could be a variable in the caller's env
      val <- eval(var_expr, parent.frame())
      if (is.numeric(val)) {
        idx <- as.integer(val)
        if (idx < 0) idx <- length(schema$name) + idx + 1L
        if (idx < 1 || idx > length(schema$name))
          stop(sprintf("column index %d out of range (1:%d)", idx, length(schema$name)))
        col_name <- schema$name[idx]
      } else {
        col_name <- as.character(val)
      }
    }
  } else {
    val <- eval(var_expr, parent.frame())
    if (is.numeric(val)) {
      idx <- as.integer(val)
      if (idx < 0) idx <- length(schema$name) + idx + 1L
      if (idx < 1 || idx > length(schema$name))
        stop(sprintf("column index %d out of range (1:%d)", idx, length(schema$name)))
      col_name <- schema$name[idx]
    } else {
      col_name <- as.character(val)
    }
  }

  # Select just the one column, collect, extract
  expr_lists <- list(NULL)
  new_xptr <- .Call(C_project_node, .data$.node, col_name, expr_lists)
  result <- .Call(C_collect, new_xptr)
  result[[1]]
}

#' Limit results to first n rows
#'
#' @param x A `vectra_node` object.
#' @param n Number of rows to return. A negative `n` returns all but the last
#'   `-n` rows, as [utils::head()] does for a data.frame; that reads the whole
#'   input, where a positive `n` stops after `n` rows.
#' @param ... Ignored.
#'
#' @return A data.frame with the first `n` rows, or all but the last `-n`.
#'
#' @importFrom utils head
#' @export
head.vectra_node <- function(x, n = 6L, ...) {
  if (!is.numeric(n) || length(n) != 1L || is.na(n))
    stop(sprintf("n must be a single number, got %s", deparse1(n)))
  if (n < 0 || is.infinite(n))
    return(head(collect(x), n))
  new_xptr <- .Call(C_limit_node, x$.node, as.double(n))
  node <- .derive_node(x, new_xptr, groups = NULL)
  collect(node)
}

#' Select first or last rows
#'
#' @param .data A `vectra_node` object.
#' @param n Number of rows to select.
#' @param order_by Column to order by (for `slice_min`/`slice_max`).
#' @param with_ties If `TRUE` (default), includes all rows that tie with the
#'   nth value. If `FALSE`, returns exactly `n` rows.
#'
#' @details
#' When `slice_min()`/`slice_max()` follow [group_by()], the n smallest/largest
#' rows are taken within each group and the whole winning row is kept (every
#' column, including geometry carried as a string). `with_ties = FALSE` returns
#' exactly `n` rows per group; `with_ties = TRUE` keeps rows tied at the nth
#' value via min-rank. Rows whose `order_by` is missing come last in both verbs,
#' so they are returned only when fewer than `n` other rows exist. The `n = 1`, `with_ties = FALSE` case streams: it holds
#' only the running winner per group, so memory scales with the number of groups
#' (the result size), not the input. Other grouped cases buffer their input.
#'
#' @return A `vectra_node` for `slice_head()`, for grouped
#'   `slice_min()`/`slice_max()`, and for ungrouped `slice_min/max(...,
#'   with_ties = FALSE)`. A data.frame for `slice_tail()` and ungrouped
#'   `slice_min/max(..., with_ties = TRUE)` (the default), since these must
#'   materialize all rows.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> slice_head(n = 3) |> collect()
#' tbl(f) |> slice_min(order_by = mpg, n = 3) |> collect()
#' tbl(f) |> slice_max(order_by = mpg, n = 3) |> collect()
#' # earliest row per group, geometry/attrs preserved:
#' tbl(f) |> group_by(cyl) |> slice_min(mpg, n = 1, with_ties = FALSE) |> collect()
#' unlink(f)
#'
#' @export
slice_head <- function(.data, n = 1L) {
  UseMethod("slice_head")
}

#' @export
slice_head.vectra_node <- function(.data, n = 1L) {
  if (!is.numeric(n) || length(n) != 1 || is.na(n) || n < 1 || n != floor(n))
    stop(sprintf("n must be a positive integer, got %s", deparse(n)))
  if (is.null(.data$.groups) || length(.data$.groups) == 0) {
    new_xptr <- .Call(C_limit_node, .data$.node, as.double(n))
    return(.derive_node(.data, new_xptr, groups = NULL))
  }
  # Grouped: first n rows per group in arrival order, via a per-group
  # row_number window filtered to rn <= n (streaming, bounded per group).
  schema <- .Call(C_node_schema, .data$.node)
  orig_names <- schema$name
  rank_col <- ".__vtr_sliceh_rn"
  spec <- list(list(name = rank_col, kind = "row_number", col = NULL,
                    offset = 1L, default = NULL, desc = FALSE))
  win <- create_window_node(.data, spec)
  pred <- combine_predicates(list(bquote(.(as.name(rank_col)) <= .(n))),
                             environment(), c(orig_names, rank_col))
  filt <- .Call(C_filter_node, win$.node, pred)
  proj <- .Call(C_project_node, filt, orig_names,
                vector("list", length(orig_names)))
  .derive_node(.data, proj, groups = .data$.groups)
}

#' @rdname slice_head
#' @export
slice_tail <- function(.data, n = 1L) {
  UseMethod("slice_tail")
}

#' @export
slice_tail.vectra_node <- function(.data, n = 1L) {
  if (!is.numeric(n) || length(n) != 1 || is.na(n) || n < 1 || n != floor(n))
    stop(sprintf("n must be a positive integer, got %s", deparse(n)))
  # Must materialize to know total rows, then take last n. (Consistent with the
  # ungrouped path, which also collects.)
  groups <- .data$.groups
  df <- collect(.data, sf = FALSE)
  nr <- nrow(df)
  if (is.null(groups) || length(groups) == 0) {
    if (n >= nr) return(df)
    return(df[(nr - n + 1):nr, , drop = FALSE])
  }
  # Grouped: last n rows of each group, in original row order.
  if (nr == 0) return(df)
  gkey <- do.call(paste, c(df[groups], sep = "\r"))
  idx <- seq_len(nr)
  keep <- unlist(lapply(split(idx, gkey), function(ix) utils::tail(ix, n)),
                 use.names = FALSE)
  df[sort(keep), , drop = FALSE]
}

# Group-aware slice: keep the n rows with the smallest (desc = FALSE) or largest
# (desc = TRUE) order_col within each group. with_ties = FALSE uses an ordered
# row_number (exactly n per group, deterministic); with_ties = TRUE uses min-rank
# (includes rows tied at the nth value). Rows with a missing order_col come
# behind all others, whichever the direction. Runs through the window node, so the
# winning whole row -- geometry and all attributes -- is preserved.
#
# n == 1 without ties is the common case (one winner per group). It routes to
# the streaming grouped-top-n node, which holds only the running champion per
# group -- O(#groups) memory -- instead of materializing every input row to
# rank it. That keeps the whole winning row, geometry included, and lets the
# resolution survive overlay outputs whose geometry column dwarfs RAM.
.grouped_slice_topn <- function(.data, order_col, n, with_ties, desc) {
  if (n == 1L && !with_ties) {
    keys <- .data$.groups
    key <- .order_keys(.data$.node, order_col)
    new_xptr <- .Call(C_group_topn_node, key$node, keys, key$cols, desc,
                      as.numeric(vectra_mem()))
    new_xptr <- .drop_order_keys(new_xptr, key)
    return(.derive_node(.data, new_xptr, groups = .data$.groups))
  }
  schema <- .Call(C_node_schema, .data$.node)
  orig_names <- schema$name
  rank_col <- ".__vtr_slice_rank"
  kind <- if (with_ties) "rank" else "row_number"
  na <- if (with_ties) "tied" else "last"
  spec <- list(list(name = rank_col, kind = kind, col = order_col,
                    offset = 1L, default = NULL, desc = desc, na = na))
  win <- create_window_node(.data, spec)
  pred <- combine_predicates(list(bquote(.(as.name(rank_col)) <= .(n))),
                             environment(), c(orig_names, rank_col))
  filt <- .Call(C_filter_node, win$.node, pred)
  proj <- .Call(C_project_node, filt, orig_names,
                vector("list", length(orig_names)))
  .derive_node(.data, proj, groups = .data$.groups)
}

# The n rows with the smallest (desc = FALSE) or largest (desc = TRUE)
# order_col of an ungrouped input, ties cut.
.topn <- function(.data, order_col, n, desc) {
  key <- .order_keys(.data$.node, order_col)
  new_xptr <- .Call(C_topn_node, key$node, key$cols, desc, as.double(n))
  .derive_node(.data, .drop_order_keys(new_xptr, key), groups = NULL)
}

# The column slice_min()/slice_max() order by: a bare, injected or
# `.data`-pronoun column reference, or its name as a string.
.order_col_name <- function(quo, env) {
  expr <- rlang::quo_squash(quo)
  if (is.character(expr) && length(expr) == 1L) return(expr)
  col <- .col_ref_name(expr, env)
  if (is.null(col)) stop("`order_by` must be a column name")
  col
}

#' @rdname slice_head
#' @export
slice_min <- function(.data, order_by, n = 1L, with_ties = TRUE) {
  UseMethod("slice_min")
}

#' @export
slice_min.vectra_node <- function(.data, order_by, n = 1L, with_ties = TRUE) {
  if (!is.numeric(n) || length(n) != 1 || is.na(n) || n < 1 || n != floor(n))
    stop(sprintf("n must be a positive integer, got %s", deparse(n)))
  if (!is.logical(with_ties) || length(with_ties) != 1 || is.na(with_ties))
    stop(sprintf("with_ties must be TRUE or FALSE, got %s", deparse(with_ties)))
  order_col <- .order_col_name(rlang::enquo(order_by), parent.frame())
  if (!is.null(.data$.groups) && length(.data$.groups) > 0)
    return(.grouped_slice_topn(.data, order_col, n, with_ties, desc = FALSE))
  if (!with_ties) {
    return(.topn(.data, order_col, n, desc = FALSE))
  }
  # with_ties = TRUE: collect all data, sort, find the nth value, keep all
  # rows that tie with it. Must collect first because C nodes are single-use.
  df <- collect(.data, sf = FALSE)
  if (nrow(df) == 0) return(df)
  vals <- df[[order_col]]
  ord <- order(vals, na.last = TRUE)
  # Take at most n non-NA values; if fewer than n non-NA, include NAs up to n
  n_nonNA <- sum(!is.na(vals))
  take <- min(n, nrow(df))
  selected <- ord[seq_len(take)]
  result <- df[selected, , drop = FALSE]
  # Check for ties: if there are more rows beyond n with same boundary value
  if (take <= n_nonNA && take < nrow(df)) {
    boundary <- vals[ord[take]]
    extra <- which(!is.na(vals) & vals == boundary)
    all_keep <- union(selected, extra)
    result <- df[sort(all_keep), , drop = FALSE]
  }
  result[order(result[[order_col]], na.last = TRUE), , drop = FALSE]
}

#' @rdname slice_head
#' @export
slice_max <- function(.data, order_by, n = 1L, with_ties = TRUE) {
  UseMethod("slice_max")
}

#' @export
slice_max.vectra_node <- function(.data, order_by, n = 1L, with_ties = TRUE) {
  if (!is.numeric(n) || length(n) != 1 || is.na(n) || n < 1 || n != floor(n))
    stop(sprintf("n must be a positive integer, got %s", deparse(n)))
  if (!is.logical(with_ties) || length(with_ties) != 1 || is.na(with_ties))
    stop(sprintf("with_ties must be TRUE or FALSE, got %s", deparse(with_ties)))
  order_col <- .order_col_name(rlang::enquo(order_by), parent.frame())
  if (!is.null(.data$.groups) && length(.data$.groups) > 0)
    return(.grouped_slice_topn(.data, order_col, n, with_ties, desc = TRUE))
  if (!with_ties) {
    return(.topn(.data, order_col, n, desc = TRUE))
  }
  df <- collect(.data, sf = FALSE)
  if (nrow(df) == 0) return(df)
  vals <- df[[order_col]]
  ord <- order(vals, decreasing = TRUE, na.last = TRUE)
  n_nonNA <- sum(!is.na(vals))
  take <- min(n, nrow(df))
  selected <- ord[seq_len(take)]
  result <- df[selected, , drop = FALSE]
  if (take <= n_nonNA && take < nrow(df)) {
    boundary <- vals[ord[take]]
    extra <- which(!is.na(vals) & vals == boundary)
    all_keep <- union(selected, extra)
    result <- df[sort(all_keep), , drop = FALSE]
  }
  result[order(result[[order_col]], decreasing = TRUE, na.last = TRUE), , drop = FALSE]
}

#' Select rows by position
#'
#' @param .data A `vectra_node` object.
#' @param ... Integer row indices (positive or negative).
#'
#' @return A data.frame with the selected rows.
#'
#' @examples
#' f <- tempfile(fileext = ".vtr")
#' write_vtr(mtcars, f)
#' tbl(f) |> slice(1, 3, 5)
#' unlink(f)
#'
#' @export
slice <- function(.data, ...) {
  UseMethod("slice")
}

#' @export
slice.vectra_node <- function(.data, ...) {
  indices <- c(...)
  if (!(all(indices > 0) || all(indices < 0)))
    stop("slice indices must be all positive or all negative")
  groups <- .data$.groups
  df <- collect(.data, sf = FALSE)
  # Positional pick within a set of row indices (per group, or the whole frame).
  pick <- function(ix) {
    if (all(indices > 0)) ix[indices[indices <= length(ix)]] else ix[indices]
  }
  if (is.null(groups) || length(groups) == 0)
    return(df[pick(seq_len(nrow(df))), , drop = FALSE])
  # Grouped: apply the positions within each group, as dplyr does.
  gkey <- do.call(paste, c(df[groups], sep = "\r"))
  keep <- unlist(lapply(split(seq_len(nrow(df)), gkey), pick), use.names = FALSE)
  df[sort(keep), , drop = FALSE]
}
