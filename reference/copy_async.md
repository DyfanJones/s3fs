# Copy files and directories

`s3_file_copy` copies files

`s3_dir_copy` copies the directory recursively to the new location

## Usage

``` r
s3_file_copy_async(
  path,
  new_path,
  max_batch = fs_bytes("100MB"),
  overwrite = FALSE,
  ...
)

s3_dir_copy_async(
  path,
  new_path,
  max_batch = fs_bytes("100MB"),
  overwrite = FALSE,
  ...
)
```

## Arguments

- path:

  (character): path to a local directory of file or a uri.

- new_path:

  (character): path to a local directory of file or a uri.

- max_batch:

  ([fs_bytes](https://fs.r-lib.org/reference/fs_bytes.html)): Maximum
  batch size being uploaded with each multipart.

- overwrite:

  (logical): Overwrite files if the exist. If this is `FALSE` and the
  file exists an error will be thrown.

- ...:

  parameters to be passed to
  [`s3_put_object`](https://rdrr.io/pkg/paws.storage/man/s3_put_object.html)

## Value

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_copy()`](https://dyfanjones.github.io/s3fs/reference/copy.md),
[`s3_dir_copy()`](https://dyfanjones.github.io/s3fs/reference/copy.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_copy()`](https://dyfanjones.github.io/s3fs/reference/copy.md)
[`s3_dir_copy()`](https://dyfanjones.github.io/s3fs/reference/copy.md)
