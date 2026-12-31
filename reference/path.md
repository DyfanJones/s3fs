# Construct path for file or directory

Constructs a s3 uri path. Components are joined by a single `/`,
repeated `/` within a component are kept as they are valid in AWS S3
keys.

## Usage

``` r
s3_path(..., ext = "")
```

## Arguments

- ...:

  (character): Character vectors

- ext:

  (character): An optional extension to append to the generated path

## Value

character vector of s3 uri paths

## Examples

``` r
if (FALSE) { # \dontrun{
# Require AWS S3 credentials

s3_path("my_bucket1", "my_bucket2")
} # }
```
