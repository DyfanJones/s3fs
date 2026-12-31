# Generate presigned url to list S3 directories

Generate presigned url to list S3 directories

## Usage

``` r
s3_dir_ls_url(path, expiration = 3600L, recurse = FALSE, ...)
```

## Arguments

- path:

  (character): A character vector of paths or uris

- expiration:

  (numeric): The number of seconds the presigned url is valid for. By
  default it expires in an hour (3600 seconds)

- recurse:

  (logical): Returns all AWS S3 objects in lower sub directories

- ...:

  parameters passed to
  [`s3_list_objects_v2`](https://rdrr.io/pkg/paws.storage/man/s3_list_objects_v2.html)

## Value

return character of urls
