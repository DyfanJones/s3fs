# Generate presigned url for S3 object

Generate presigned url for S3 object

## Usage

``` r
s3_file_url(path, expiration = 3600L, ...)
```

## Arguments

- path:

  (character): A character vector of paths or uris

- expiration:

  (numeric): The number of seconds the presigned url is valid for. By
  default it expires in an hour (3600 seconds)

- ...:

  parameters to be passed to `params` parameter of
  [`s3_generate_presigned_url`](https://rdrr.io/pkg/paws.storage/man/s3_generate_presigned_url.html)

## Value

return character of urls
