# Print contents of directories in a tree-like format

Print contents of directories in a tree-like format

## Usage

``` r
s3_dir_tree(path, recurse = TRUE, ...)
```

## Arguments

- path:

  (character): path A path to print the tree from

- recurse:

  (logical): Returns all AWS S3 objects in lower sub directories

- ...:

  Additional arguments passed to
  [s3_dir_ls](https://dyfanjones.github.io/s3fs/reference/info.md).

## Value

character vector of s3 uri paths
