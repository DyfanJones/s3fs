# Changelog

## s3fs 0.1.7.9000

- `s3_path` and the other path methods no longer rely on
  [`fs::path`](https://fs.r-lib.org/reference/path.html), `dirname` or
  `basename`. This removes the 260 character path limit on Windows
  ([\#56](https://github.com/DyfanJones/s3fs/issues/56)), thanks to
  [@tyner](https://github.com/tyner) for raising issue
- Fix `uri` not matching `key` when an AWS S3 key contains repeated
  slashes e.g. `dir//file.csv`
  ([\#55](https://github.com/DyfanJones/s3fs/issues/55)), thanks to
  [@tyner](https://github.com/tyner) for raising issue
- Fix requests for AWS S3 keys with repeated slashes being sent to a
  different key, as `paws` collapses repeated slashes in the request url
  by default e.g. downloading `dir//file.csv` returned `dir/file.csv`
  ([\#55](https://github.com/DyfanJones/s3fs/issues/55))
- AWS S3 paths now keep repeated slashes and backslashes, as they are
  valid in AWS S3 keys. This means `s3://bucket/dir//` refers to the
  prefix `dir//` instead of `dir/`, and `s3://bucket//dir` refers to the
  prefix `/dir/` instead of `dir/`. A single trailing slash is still
  ignored.
- Fix `s3_file_info` dropping the version id from `uri`
- `s3_dir_download` now warns if multiple AWS S3 files map to the same
  local file
- Fix `s3_dir_download` failing to create sub directories containing a
  `.` in their name

## s3fs 0.1.7

CRAN release: 2024-08-29

- Fix files without extensions will be created as a dir/file instead of
  file ([\#47](https://github.com/DyfanJones/s3fs/issues/47)) thanks to
  [@pat-s](https://github.com/pat-s) for raising issue

## s3fs 0.1.6

CRAN release: 2024-07-25

- Suppress warning in `S3FileSystem` triggered from
  [`s3_file_delete()`](https://dyfanjones.github.io/s3fs/reference/delete.md)
  ([\#42](https://github.com/DyfanJones/s3fs/issues/42),
  [@salim-b](https://github.com/salim-b))

## s3fs 0.1.5

CRAN release: 2024-03-15

- Fix for `s3_file_download` to allow multiple file paths passed to
  `new_path` ([\#34](https://github.com/DyfanJones/s3fs/issues/34)),
  thanks to [@sckott](https://github.com/sckott) for contribution.
- Fix for `s3_file_info`, convert `logical(0)` to `NA` to correctly
  build `data.frame` output.
- improve helper function `str_split` performance

## s3fs 0.1.4

CRAN release: 2023-10-23

- Fix ensure path is returned for already existing directories
  ([\#28](https://github.com/DyfanJones/s3fs/issues/28))
- set R version \>= 3.6.0
  ([\#29](https://github.com/DyfanJones/s3fs/issues/29))

## s3fs 0.1.3

CRAN release: 2023-03-02

- Fix hard coded max batch size
- Add seed for future to prevent warning message
- Ensure nested directories are removed from class cache

## s3fs 0.1.2

CRAN release: 2023-02-14

- Hot fix replace `\()` syntax with `function()`

## s3fs 0.1.1

- Update Description to align with cran requirements

## s3fs 0.1.0

- Added a `NEWS.md` file to track changes to the package.
- Initial cran release
