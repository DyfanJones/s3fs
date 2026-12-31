# Streams data from R to AWS S3.

`s3_file_stream_in` streams in AWS S3 file as a raw vector

`s3_file_stream_out` streams raw vector out to AWS S3 file

## Usage

``` r
s3_file_stream_in_async(path, ...)

s3_file_stream_out_async(
  obj,
  path,
  max_batch = fs_bytes("100MB"),
  overwrite = FALSE,
  ...
)
```

## Arguments

- path:

  (character): A character vector of paths or s3 uri

- ...:

  parameters to be passed to
  [`s3_get_object`](https://rdrr.io/pkg/paws.storage/man/s3_get_object.html)
  and
  [`s3_put_object`](https://rdrr.io/pkg/paws.storage/man/s3_put_object.html)

- obj:

  (raw\|character): A raw vector, rawConnection, url to be streamed up
  to AWS S3.

- max_batch:

  ([fs_bytes](https://fs.r-lib.org/reference/fs_bytes.html)): Maximum
  batch size being uploaded with each multipart.

- overwrite:

  (logical): Overwrite files if the exist. If this is `FALSE` and the
  file exists an error will be thrown.

## Value

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_stream_in()`](https://dyfanjones.github.io/s3fs/reference/stream.md)
[`s3_file_stream_out()`](https://dyfanjones.github.io/s3fs/reference/stream.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_move()`](https://dyfanjones.github.io/s3fs/reference/s3_file_move.md)
[`s3_file_stream_in()`](https://dyfanjones.github.io/s3fs/reference/stream.md)
[`s3_file_stream_out()`](https://dyfanjones.github.io/s3fs/reference/stream.md)
