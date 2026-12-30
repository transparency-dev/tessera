# Conformance testing binary for object-store backends

This binary runs Tessera conformance tests against the [`storage/objstore`](/storage/objstore/) backend (a [`gocloud.dev/blob`](https://gocloud.dev/howto/blob/) bucket coordinated by MySQL).

Select the bucket with either:

- `--blob_url` (e.g. `gs://BUCKET`, `s3://BUCKET?endpoint=...&region=...&use_path_style=true`, or `mem://` for single-process testing). `file://` is not registered because `fileblob`'s `IfNotExist` lock is in-process only.
- `--bucket` (with optional `--s3_endpoint`, `--s3_access_key`, and `--s3_secret`), which opens an `s3blob` bucket using the AWS SDK directly without mutating environment variables.

Supply the MySQL DSN either with `--mysql_uri` or with `--db_host`, `--db_port`, `--db_user`, `--db_password`, and `--db_name`.

To run it locally against MySQL and SeaweedFS using Docker Compose:

```bash
docker compose -f ./cmd/conformance/objstore/docker/compose.yaml up --build --detach --wait
```

To deploy and run it on AWS, see [`deployment/live/aws/codelab`](/deployment/live/aws/codelab).
