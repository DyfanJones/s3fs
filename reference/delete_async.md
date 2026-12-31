# Delete files and directories

`s3_file_delete` delete files in AWS S3

`s3_dir_delete` delete directories in AWS S3 recursively.

## Usage

``` r
s3_file_delete_async(path, ...)

s3_dir_delete_async(path)
```

## Arguments

- path:

  (character): A character vector of paths or s3 uris.

- ...:

  parameters to be passed to
  [`s3_delete_objects`](https://rdrr.io/pkg/paws.storage/man/s3_delete_objects.html)

## Value

return [`future`](https://future.futureverse.org/reference/future.html)
object of
[`s3_file_delete()`](https://dyfanjones.github.io/s3fs/reference/delete.md)
[`s3_dir_delete()`](https://dyfanjones.github.io/s3fs/reference/delete.md)

## See also

[`future`](https://future.futureverse.org/reference/future.html)
[`s3_file_delete()`](https://dyfanjones.github.io/s3fs/reference/delete.md)
[`s3_dir_delete()`](https://dyfanjones.github.io/s3fs/reference/delete.md)
