#' @include zzz.R

`%||%` = function(x, y) if(is.null(x)) y else x

str_split <- function(string,
                      pattern,
                      n = Inf,
                      perl = FALSE,
                      fixed = FALSE,
                      useBytes = FALSE) {
  if (n == Inf) {
    strsplit(string, pattern, perl = perl, fixed = fixed, useBytes = useBytes)
  } else if (n == 1) {
    string
  } else {
    matches <- gregexpr(
      pattern, string, perl = perl, fixed = fixed, useBytes = useBytes
    )
    lapply(seq_along(matches), function(i) {
      match <- matches[[i]]
      char <- string[[i]]
      if (length(match) == 1 && match == -1) {
        return(char)
      } else {
        size <- seq_len(min(n - 1, length(match)))
        start <- c(1, match[size] + attr(match, "match.length")[size])
        end <- c(match[size] - 1, nchar(char))
      }
      substring(char, start, end)
    })
  }
}

path_abs <- function(path) {
  return(normalizePath(path, winslash = "/", mustWork = FALSE))
}

path_rel <- function(path, cwd = getwd()){
  rel_path = gsub(cwd, "", path)
  return(sub("^/+", "", rel_path, perl = TRUE))
}

################################################################################
# S3 path helpers
#
# S3 keys are plain strings, not file system paths: `a//b` and `a/b` are
# different objects. Use these helpers for anything that is an S3 path, as
# `fs::path`, `dirname` and `basename` normalise separators and are bound by the
# operating system's maximum path length (260 characters on Windows).
################################################################################

# Remove a single trailing "/", i.e. "dir/" -> "dir". Paths ending in multiple
# slashes are left alone as "dir//" is a different S3 prefix to "dir/".
s3_trim_slash <- function(path) {
  i <- which(endsWith(path, "/") & !endsWith(path, "//") & path != "/")
  if (length(i)) path[i] <- substr(path[i], 1, nchar(path[i]) - 1)
  path
}

# Remove "s3://" from the start of the path
s3_strip_protocol <- function(path) {
  i <- which(startsWith(tolower(substr(path, 1, 5)), "s3://"))
  if (length(i)) path[i] <- substring(path[i], 6)
  path
}

# Remove all leading "/"
s3_trim_leading <- function(path) {
  i <- which(startsWith(path, "/"))
  if (length(i)) path[i] <- sub("^/+", "", path[i])
  path
}

# Convert key to a directory prefix: "dir" -> "dir/", "dir//" -> "dir//"
s3_as_prefix <- function(key) {
  add <- !endsWith(key, "/")
  key[add] <- paste0(key[add], "/")
  key
}

# Build s3 uri from its components, leaving key as is
s3_uri <- function(bucket, key = "", version_id = NULL) {
  uri <- paste0("s3://", bucket, "/", key)
  if (is.null(version_id))
    return(s3_trim_slash(uri))
  paste0(uri, "?versionId=", version_id)
}

s3_dirname <- function(path) {
  s3_trim_slash(sub("[^/]*$", "", sub("/$", "", path)))
}

s3_basename <- function(path) {
  i <- which(endsWith(path, "/"))
  if (length(i)) path[i] <- substr(path[i], 1, nchar(path[i]) - 1)
  sub("(?s)^.*/", "", path, perl = TRUE)
}

# Paths of `path` relative to the directory `root`
s3_path_rel <- function(path, root) {
  substring(path, nchar(s3_as_prefix(root)) + 1)
}

# Append relative paths to the directory `root`
s3_path_append <- function(root, rel) {
  if (length(rel) == 0) return(character(0))
  paste0(s3_as_prefix(root), rel)
}

# Join two path components with exactly one separator, ignoring empty components
s3_path_paste <- function(x, y) {
  n <- max(length(x), length(y))
  x <- rep_len(x, n)
  y <- rep_len(y, n)
  # reuse separators that already exist
  i <- which(endsWith(x, "/") & nzchar(y))
  left <- x
  if (length(i)) left[i] <- substr(x[i], 1, nchar(x[i]) - 1)
  i <- which(startsWith(y, "/"))
  right <- y
  if (length(i)) right[i] <- substring(y[i], 2)

  out <- paste0(left, "/", right)
  if (!all(nzchar(x))) out[!nzchar(x)] <- y[!nzchar(x)]
  if (!all(nzchar(y))) out[!nzchar(y)] <- x[!nzchar(y)]
  if (anyNA(x) || anyNA(y)) out[is.na(x) | is.na(y)] <- NA_character_
  out
}

is_uri <- function(path){
  startsWith(path, "s3://")
}

# get parent pkg function and method
pkg_method <- function(fun, pkg) {
  if (!requireNamespace(pkg, quietly = TRUE)) {
    stop(fun,' requires the ', pkg,' package, please install it first and try again',
         call. = F)}
  fun_name <- utils::getFromNamespace(fun, pkg)
  return(fun_name)
}

get_region <- function(...) {
  fun <- pkg_method("get_region", "paws.common")
  tryCatch({
    fun(...)
  }, error = function(e) {
    "us-east-1"
  })
}

split_vec <- function(vec, len, max_len = length(vec)){
  start <- seq(1, max_len, len)
  end <- c(start[-1]-1, max_len)
  lapply(seq_along(start), function(i) vec[start[i]:end[i]])
}

camel_to_snake = function(name) {
  name = gsub('(.)([A-Z][a-z]+)', '\\1_\\2', name)
  return(tolower(gsub('([a-z0-9])([A-Z])', '\\1_\\2', name)))
}

list_zip = function(...){
  kwargs = list(...)
  .mapply(list, kwargs, NULL)
}

now_utc = function(){
  now <- Sys.time()
  attr(now, "tzone") <- "UTC"
  now
}

na_posixct <- function() {
  out = NA_integer_
  class(out) <-  c("POSIXct", "POSIXt")
  return(out)
}

as.na <- function(x) {
  switch(
    class(x)[[1]],
    "logical" = NA,
    "character" = NA_character_,
    "integer" = NA_integer_,
    "POSIXct" = na_posixct(),
    x
  )
}
