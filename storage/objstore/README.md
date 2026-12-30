# Tessera on a portable object store + MySQL

This document describes the `storage/objstore` backend: a [`gocloud.dev/blob`](https://gocloud.dev/howto/blob/) object store coordinated by MySQL. It serves Google Cloud Storage (`gs://`) and S3-compatible stores (`s3://`, such as Amazon S3, SeaweedFS, MinIO, Ceph/RGW, or Cloudflare R2) with any MySQL-compatible database for write coordination.

## Library usage

The caller opens and owns the `*blob.Bucket` and passes it in via `Config.Bucket`.

The backing driver must enforce `WriterOptions.IfNotExist` as an atomic create-if-absent across all concurrent writers, because that prevents concurrent integrators from writing conflicting tiles or bundles to the same key:

- `gcsblob` and `s3blob` delegate the check to the server (`x-goog-if-generation-match` and `If-None-Match`).
- `memblob` arbitrates it under a bucket-wide lock within a single process and is suitable for tests.
- **`fileblob` is not safe for multi-instance logs.** Its `IfNotExist` check uses `os.Stat` followed by `os.Rename` guarded only by an in-process mutex, so separate processes sharing a directory can overwrite each other. Use [`storage/posix`](../posix/) for local-filesystem logs.

```go
import (
	"gocloud.dev/blob"
	"github.com/transparency-dev/tessera/storage/objstore"

	// Import only the driver(s) you need; each registers its URL scheme.
	_ "gocloud.dev/blob/gcsblob" // gs://
	_ "gocloud.dev/blob/s3blob"  // s3:// (AWS, SeaweedFS, MinIO, Ceph/RGW, R2)
	_ "gocloud.dev/blob/memblob" // mem:// (tests only)
)

bkt, err := blob.OpenBucket(ctx, "gs://my-bucket")
// Handle err and call bkt.Close() after the driver and its lifecycles are done.

driver, err := objstore.New(ctx, objstore.Config{
	Bucket: bkt,
	DSN:    "user:pass@tcp(host:3306)/dbname",
})
```

Authentication follows each driver's native credential chain (`gcsblob` via Application Default Credentials / Workload Identity; `s3blob` via the AWS SDK credential chain).

Importing `storage/objstore` links `cloud.google.com/go/storage` (including its transitive gRPC/xDS dependencies) and the S3 SDK error types regardless of which driver is registered, because `isNotFound` in [`blob.go`](./blob.go) inspects typed errors instead of trusting `gcerrors.NotFound` directly (for example, `s3blob` maps `NoSuchBucket` and `ObjectNotInActiveTierError` to `NotFound`, and `gcsblob` maps `ErrBucketNotExist` and HTTP 403 to `NotFound`). Other drivers fall through to `gcerrors.Code`; verify a driver's `ErrorCode` mapping and `IfNotExist` atomicity before using it in production.

## Overview

This design uses object storage for long-term storage and serving of read traffic, and a MySQL-compatible database for coordinating writes.

New entries flow in from the binary built with Tessera into transactional storage, where they are batched and assigned sequence numbers as each batch is flushed. This allows the `Add` API call to return quickly with *durably assigned* sequence numbers.

An async process then derives the entry bundles and Merkle tree structure from the sequenced batches, writes these to the object store for serving, and removes integrated bundles from transactional storage. Because entries are sequenced before writing and writes are conditional, all tree derivations are idempotent.

## Transactional storage

The transactional storage uses MySQL with the following tables:

- `Tessera`: identifies the current schema compatibility version.
- `SeqCoord`: single-row table tracking the next assignable sequence number.
- `Seq`: holds batches of entries keyed by the sequence number assigned to the first entry in the batch.
- `IntCoord`: coordinates integration of sequenced batches in `Seq` and tracks the current tree state.
- `PubCoord`: coordinates checkpoint publication so checkpoints are not published more frequently than configured.
- `GCCoord`: coordinates garbage collection of obsolete partial tiles and entry bundles.

## Life of a leaf

1. Leaves are submitted via the storage's `Add` function.
1. The storage library batches these entries and flushes them to `Seq` in a transaction:
   1. Select `next` from `SeqCoord` `FOR UPDATE`.
   1. Insert the batch into `Seq` (splitting across multiple rows if necessary to stay within `max_allowed_packet`).
   1. Update `SeqCoord` with `next += len(batch)`.
1. Newly sequenced entries are periodically integrated into the tree in a transaction:
   1. Select `seq` from `IntCoord` `FOR UPDATE`.
   1. Select one or more consecutive batches from `Seq` `FOR UPDATE`, starting at `IntCoord.seq`.
   1. Write entry bundles to the object store.
   1. Integrate into the Merkle tree and write tiles to the object store.
   1. Delete consumed batches from `Seq`.
   1. Update `IntCoord` with `seq += num_entries_integrated` and the latest `rootHash`.
1. Checkpoints representing the latest tree state are published at the configured interval.

## Antispam

An experimental MySQL-backed antispam implementation ([`storage/objstore/antispam`](./antispam/)) stores the `<identity_hash> -> sequence` mapping in a MySQL-compatible database.

## Testing & compatibility

CI runs [`cmd/conformance/objstore`](../../cmd/conformance/objstore/) and [`cmd/conformance/aws`](../../cmd/conformance/aws/) against MySQL 8.0 and SeaweedFS (see [`cmd/conformance/objstore/README.md`](../../cmd/conformance/objstore/README.md)), plus unit tests covering both `s3blob` and `gcsblob` against in-process HTTP fakes and MySQL unit tests against MySQL 8.0.

Given the number of possible object-store and MySQL combinations and versions, individual third-party combinations cannot all be covered in CI; consult the Transparency-Dev Slack for help with specific deployments, and make sure PRs do not regress the tested paths.

### Alternatives considered

Other transactional storage systems were originally evaluated on AWS (Redshift, RDS, DynamoDB) alongside Aurora (MySQL).

Aurora (MySQL) offered the best compromise between cost, performance, operational overhead, code complexity, and portability. The alpha implementation was tested with 1 KB entries at 1500/s on `db.r5.large` running `8.0.mysql_aurora.3.05.2`.

DynamoDB was less cost efficient and introduced significant complexity (400 KB max item size, 4 MB / 25-write transaction limits, base64 encoding, and no byte-array sets as of Dec 2024).
