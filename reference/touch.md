# Change file modification time

Similar to
[`fs::file_touch`](https://fs.r-lib.org/reference/file_touch.html) this
does not create the file if it does not exist. Use
[`s3_file_create`](https://dyfanjones.github.io/s3fs/reference/create.md)
to do this if needed.

## Usage

``` r
s3_file_touch(path, ...)
```

## Arguments

- path:

  (character): A character vector of paths or s3 uri

- ...:

  parameters to be passed to
  [`s3_copy_object`](https://rdrr.io/pkg/paws.storage/man/s3_copy_object.html)

## Value

character vector of s3 uri paths

## Note

This method will only update the modification time of the AWS S3 object.

## Examples

``` r
if (FALSE) { # \dontrun{
# Require AWS S3 credentials

dir = s3_file_temp(tmp_dir = "MyBucket")
path = s3_path(dir, letters[1:2], ext = "txt")

s3_file_touch(path)
} # }
```
