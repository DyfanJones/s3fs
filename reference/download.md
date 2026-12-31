# Download files and directories

`s3_file_download` downloads `AWS S3` files to local

`s3_file_download` downloads `AWS s3` directory to local

## Usage

``` r
s3_file_download(path, new_path, overwrite = FALSE, ...)

s3_dir_download(path, new_path, overwrite = FALSE, ...)
```

## Arguments

- path:

  (character): A character vector of paths or uris

- new_path:

  (character): A character vector of paths to the new locations.

- overwrite:

  (logical): Overwrite files if the exist. If this is `FALSE` and the
  file exists an error will be thrown.

- ...:

  parameters to be passed to
  [`s3_get_object`](https://rdrr.io/pkg/paws.storage/man/s3_get_object.html)

## Value

character vector of s3 uri paths

## Examples

``` r
if (FALSE) { # \dontrun{
# Require AWS S3 credentials

temp_file = s3_file_temp(tmp_dir= "MyBucket")
s3_file_create(temp_file)

s3_file_download(temp_file, "temp_file.txt")
} # }
```
