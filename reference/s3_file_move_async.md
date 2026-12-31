# Move or rename S3 files

Move files to another location on AWS S3

## Usage

``` r
s3_file_move_async(
  path,
  new_path,
  max_batch = 100 * MB,
  overwrite = FALSE,
  ...
)
```

## Arguments

- path:

  (character): A character vector of s3 uri

- new_path:

  (character): A character vector of s3 uri.

- max_batch:

  (numeric): Maximum batch size being uploaded with each multipart.

- overwrite:

  (logical): Overwrite files if the exist. If this is `FALSE` and the
  file exists an error will be thrown.

- ...:

  parameters to be passed to
  [`s3_copy_object`](https://rdrr.io/pkg/paws.storage/man/s3_copy_object.html)

## Value

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_move()`](https://dyfanjones.github.io/s3fs/reference/s3_file_move.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_move()`](https://dyfanjones.github.io/s3fs/reference/s3_file_move.md)
