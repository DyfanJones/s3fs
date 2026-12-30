# Offline tests: no AWS credentials or requests are needed.

# AWS S3 file system backed by a fake client holding `keys` in memory
fake_s3 = function(keys = character()) {
  calls = new.env()
  calls$delete = character()
  self = S3FileSystem$new(
    aws_access_key_id = "key", aws_secret_access_key = "secret", region_name = "us-east-1"
  )
  self$retries = 0
  self$s3_client = list(
    list_objects_v2 = function(Bucket, Prefix = "", Delimiter = NULL, ...) {
      found = keys[startsWith(keys, Prefix)]
      common = character()
      if (!is.null(Delimiter)) {
        rest = substring(found, nchar(Prefix) + 1)
        is_common = grepl("/", rest, fixed = TRUE)
        common = unique(paste0(Prefix, sub("/.*$", "/", rest[is_common])))
        found = found[!is_common]
      }
      list(
        Contents = lapply(found, function(k) list(
          Key = k, Size = 1, ETag = "etag", LastModified = Sys.time(),
          Owner = list(DisplayName = character(0))
        )),
        CommonPrefixes = lapply(common, function(p) list(Prefix = p)),
        NextContinuationToken = character(0)
      )
    },
    get_bucket_versioning = function(...) list(Status = character(0)),
    delete_objects = function(Bucket, Delete, ...) {
      calls$delete = c(calls$delete, vapply(Delete$Objects, function(x) x$Key, ""))
    },
    download_file = function(Bucket, Key, Filename, ...) {
      writeLines(Key, Filename)
      list()
    }
  )
  list(fs = self, calls = calls)
}

keys = c("dir/a.csv", "dir//b.csv", "dir//sub/c.csv", "/root.csv", "other/d.csv")

test_that("uri matches key when key contains repeated slashes (#55)", {
  s3 = fake_s3(keys)$fs
  info = s3$dir_info("s3://bucket/dir", recurse = TRUE)

  expect_equal(info$key, c("dir/a.csv", "dir//b.csv", "dir//sub/c.csv"))
  expect_equal(info$uri, paste0("s3://bucket/", info$key))
})

test_that("uri of every listed item can be used to list or access the item (#55)", {
  s3 = fake_s3(keys)$fs

  expect_equal(s3$dir_ls("s3://bucket/dir"), c("s3://bucket/dir/a.csv", "s3://bucket/dir//"))
  expect_equal(s3$dir_ls("s3://bucket/dir/"), s3$dir_ls("s3://bucket/dir"))
  expect_equal(s3$dir_ls("s3://bucket/dir//"), c("s3://bucket/dir//b.csv", "s3://bucket/dir//sub"))
  expect_equal(s3$dir_ls("s3://bucket/dir//sub"), "s3://bucket/dir//sub/c.csv")
  expect_equal(s3$dir_ls("s3://bucket//"), "s3://bucket//root.csv")
})

test_that("directory exists respects repeated slashes", {
  expect_true(fake_s3("dir//b.csv")$fs$dir_exists("s3://bucket/dir//"))
  expect_false(fake_s3("dir/b.csv")$fs$dir_exists("s3://bucket/dir//"))
})

test_that("delete directory only removes the requested prefix", {
  s3 = fake_s3(keys)
  s3$fs$dir_delete("s3://bucket/dir//")

  expect_setequal(s3$calls$delete, c("dir//", "dir//b.csv", "dir//sub/c.csv"))
})

test_that("delete directory with trailing slash doesn't add another slash", {
  s3 = fake_s3("dir/a.csv")
  s3$fs$dir_delete("s3://bucket/dir/")

  expect_setequal(s3$calls$delete, c("dir/", "dir/a.csv"))
})

test_that("download directory with repeated slashes", {
  s3 = fake_s3(c("dir/v1.2/a.csv", "dir//b.csv"))$fs
  local = tempfile()
  on.exit(unlink(local, recursive = TRUE))
  s3$dir_download("s3://bucket/dir", local)

  expect_equal(readLines(file.path(local, "v1.2", "a.csv")), "dir/v1.2/a.csv")
  expect_equal(readLines(file.path(local, "b.csv")), "dir//b.csv")
})

test_that("download warns when files map to the same local file", {
  s3 = fake_s3(c("dir/a.csv", "dir//a.csv"))$fs
  local = tempfile()
  on.exit(unlink(local, recursive = TRUE))

  expect_warning(s3$dir_download("s3://bucket/dir", local), "same local file")
})

test_that("directory tree with repeated slashes", {
  s3 = fake_s3(c("dir/a.csv", "dir//b.csv"))$fs
  tree = capture.output(s3$dir_tree("s3://bucket/dir"))

  expect_length(tree, 4)
  expect_match(tree[3], " /$")
  expect_match(tree[4], " b.csv$")
})

test_that("path methods aren't limited by operating system path length (#56)", {
  s3 = fake_s3()$fs
  # longer than limit on Windows (260) and Unix (4096)
  long = strrep("a", 5000)
  uri = paste0("s3://bucket/", long)

  expect_silent({
    expect_equal(s3$path(uri), uri)
    expect_equal(s3$path("bucket", long, ext = "txt"), paste0(uri, ".txt"))
    expect_equal(s3$path_join(c("bucket", long)), uri)
    expect_equal(s3$path_dir(paste0(uri, "/file")), uri)
    expect_equal(s3$path_file(uri), long)
  })
})

test_that("construct path", {
  s3 = fake_s3()$fs

  expect_equal(s3$path("b", letters[1:2], ext = "txt"), c("s3://b/a.txt", "s3://b/b.txt"))
  expect_equal(s3$path(c("a", "b"), ""), c("s3://a", "s3://b"))
  expect_equal(s3$path("s3://b/dir/", "/file"), "s3://b/dir/file")
  expect_equal(s3$path("", "b", "file"), "s3://b/file")
  expect_equal(s3$path("b", "dir//file"), "s3://b/dir//file")
  expect_equal(s3$path("b", "dir\\file"), "s3://b/dir\\file")
  expect_error(s3$path("b", letters[1:2], letters[1:3]), "consistent lengths")
})

test_that("path directory and file with repeated slashes", {
  s3 = fake_s3()$fs

  expect_equal(s3$path_dir("s3://b/dir//file"), "s3://b/dir//")
  expect_equal(s3$path_dir("s3://b/dir//"), "s3://b/dir")
  expect_equal(s3$path_dir(c("b", "s3://b/dir/file")), c("s3://b", "s3://b/dir"))
  expect_equal(s3$path_file(c("s3://b/dir//file", "s3://b/dir/")), c("file", "dir"))
})

test_that("requests keep repeated slashes in key", {
  # generating a presigned url doesn't send a request
  s3 = S3FileSystem$new(
    aws_access_key_id = "key", aws_secret_access_key = "secret", region_name = "us-east-1",
    endpoint = "https://s3.us-east-1.amazonaws.com"
  )

  expect_match(s3$file_url("s3://bucket/dir//b.csv"), "/dir//b.csv?", fixed = TRUE)
  expect_match(s3$file_url("s3://bucket/dir/b.csv"), "/dir/b.csv?", fixed = TRUE)
})
