# Tessera on Amazon Web Services (deprecated)

> [!WARNING]
> **Deprecated:** this package has been generalized into [`storage/objstore`](../objstore/), which uses [`gocloud.dev/blob`](https://gocloud.dev/howto/blob/) with the same MySQL write coordination (and the same on-disk/schema layout).
>
> `storage/aws` remains as a thin compatibility wrapper that builds an S3 client from `Config` (including `SDKConfig` and `S3Options`), opens an `s3blob` bucket, and delegates to `storage/objstore`. New code should use `storage/objstore` directly.

## Migrating

```go
// Before:
driver, err := aws.New(ctx, aws.Config{
	Bucket: "my-bucket",
	DSN:    dsn,
})

// After:
import (
	"gocloud.dev/blob"
	_ "gocloud.dev/blob/s3blob"
)

bkt, err := blob.OpenBucket(ctx, "s3://my-bucket")
// Handle err and call bkt.Close() after the driver and its lifecycles are done.
driver, err := objstore.New(ctx, objstore.Config{
	Bucket: bkt,
	DSN:    dsn,
})
```

For custom S3-compatible endpoints or fine-grained `s3.Client` configuration, pass query parameters on the `s3://` URL (for example `s3://my-bucket?endpoint=...&use_path_style=true&region=...`) or call `s3blob.OpenBucket` with your own `*s3.Client` (forwarding `RequestChecksumCalculation` in `s3blob.Options` if set).

For design and operational details, see [`storage/objstore/README.md`](../objstore/README.md).
