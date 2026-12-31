# Construct AWS S3 path

Construct an s3 uri path from path vector

## Usage

``` r
s3_path_join(path)
```

## Arguments

- path:

  (character): A character vector of one or more paths

## Value

character vector of s3 uri paths

## Examples

``` r
if (FALSE) { # \dontrun{
# Require AWS S3 credentials

s3_path_dir(c("s3://my_bucket1/hi.txt", "s3://my_bucket/bye.txt"))
} # }
```
