# Upload file and directory

`s3_file_upload` upload files to AWS S3

`s3_dir_upload` upload directory to AWS S3

## Usage

``` r
s3_file_upload_async(
  path,
  new_path,
  max_batch = fs_bytes("100MB"),
  overwrite = FALSE,
  ...
)

s3_dir_upload_async(path, new_path, max_batch, overwrite = FALSE, ...)
```

## Arguments

- path:

  (character): A character vector of local file paths to upload to AWS
  S3

- new_path:

  (character): A character vector of AWS S3 paths or uri's of the new
  locations.

- max_batch:

  ([fs_bytes](https://fs.r-lib.org/reference/fs_bytes.html)): Maximum
  batch size being uploaded with each multipart.

- overwrite:

  (logical): Overwrite files if the exist. If this is `FALSE` and the
  file exists an error will be thrown.

- ...:

  parameters to be passed to
  [`s3_put_object`](https://rdrr.io/pkg/paws.storage/man/s3_put_object.html)
  and
  [`s3_create_multipart_upload`](https://rdrr.io/pkg/paws.storage/man/s3_create_multipart_upload.html)

## Value

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_upload()`](https://dyfanjones.github.io/s3fs/reference/upload.md)
[`s3_dir_upload()`](https://dyfanjones.github.io/s3fs/reference/upload.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_move()`](https://dyfanjones.github.io/s3fs/reference/s3_file_move.md)
[`s3_file_upload()`](https://dyfanjones.github.io/s3fs/reference/upload.md)
[`s3_dir_upload()`](https://dyfanjones.github.io/s3fs/reference/upload.md)
