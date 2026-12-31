# Download files and directories

`s3_file_download` downloads `AWS S3` files to local

`s3_file_download` downloads `AWS s3` directory to local

## Usage

``` r
s3_file_download_async(path, new_path, overwrite = FALSE, ...)

s3_dir_download_async(path, new_path, overwrite = FALSE, ...)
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

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_download()`](https://dyfanjones.github.io/s3fs/reference/download.md)
[`s3_dir_download()`](https://dyfanjones.github.io/s3fs/reference/download.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_download()`](https://dyfanjones.github.io/s3fs/reference/download.md)
[`s3_dir_download()`](https://dyfanjones.github.io/s3fs/reference/download.md)
