// Copyright 2025 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// objstore-migrate migrates data from a tlog-tiles compliant log into a
// Tessera log backed by storage/objstore.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/url"
	"os"
	"strings"

	"github.com/transparency-dev/formats/log"
	f_note "github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/client"
	cmdobj "github.com/transparency-dev/tessera/cmd/internal/objstore"
	"github.com/transparency-dev/tessera/storage/objstore"
	"golang.org/x/mod/sumdb/note"

	// fileblob is omitted because its IfNotExist lock is in-process only and
	// does not protect multi-instance logs.
	_ "gocloud.dev/blob/gcsblob"
	_ "gocloud.dev/blob/s3blob"
)

var (
	bucket            = flag.String("bucket", "", "S3 bucket to use for storing log")
	bucketPrefix      = flag.String("bucket_prefix", "", "Optional prefix to prepend to all log resource paths in the bucket")
	blobURL           = flag.String("blob_url", "", "gocloud.dev/blob bucket URL (gs:// or s3://). Mutually exclusive with --bucket and --s3_* flags. file:// is not supported.")
	mysqlURI          = flag.String("mysql_uri", "", "Full MySQL DSN used for write coordination. Mutually exclusive with --db_name/--db_host/--db_user/--db_password.")
	dbName            = flag.String("db_name", "", "MySQL database name")
	dbHost            = flag.String("db_host", "", "MySQL host")
	dbPort            = flag.Int("db_port", 3306, "MySQL port")
	dbUser            = flag.String("db_user", "", "MySQL user")
	dbPassword        = flag.String("db_password", "", "MySQL password")
	dbMaxConns        = flag.Int("db_max_conns", 0, "Maximum connections to the database, defaults to 0, i.e unlimited")
	dbMaxIdle         = flag.Int("db_max_idle_conns", 2, "Maximum idle database connections in the connection pool, defaults to 2")
	s3Endpoint        = flag.String("s3_endpoint", "", "Endpoint for custom non-AWS S3 service")
	s3AccessKeyID     = flag.String("s3_access_key", "", "Access key ID for custom non-AWS S3 service")
	s3SecretAccessKey = flag.String("s3_secret", "", "Secret access key for custom non-AWS S3 service")

	sourceURL     = flag.String("source_url", "", "Base URL for the source log.")
	sourceOrigin  = flag.String("source_origin", "", "Origin of the source log. If unset, the name of the first --source_public_key will be used.")
	sourcePubKeys = &multiStringFlag{}
	numWorkers    = flag.Uint("num_workers", 30, "Number of migration worker goroutines.")
	slogLevel     = flag.Int("slog_level", 0, "The cut-off threshold for structured logging. Default is 0 (INFO). See https://pkg.go.dev/log/slog#Level for other levels.")
)

func init() {
	flag.Var(sourcePubKeys, "source_public_key", "Path to a file containing a public key of the source log (can be specified multiple times). The first key is used as the log's key, and the source checkpoint must be signed by all provided keys.")
}

func main() {
	flag.Parse()
	ctx := context.Background()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(*slogLevel)})))

	if *sourceURL == "" {
		slog.ErrorContext(ctx, "Missing parameter: --source_url")
		os.Exit(1)
	}
	srcURL, err := url.Parse(*sourceURL)
	if err != nil {
		slog.ErrorContext(ctx, "Invalid --source_url", slog.String("param", *sourceURL), slog.Any("error", err))
		os.Exit(1)
	}
	src, err := client.NewHTTPFetcher(srcURL, nil)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to create HTTP fetcher", slog.Any("error", err))
		os.Exit(1)
	}
	sourceCP, err := src.ReadCheckpoint(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "fetch initial source checkpoint", slog.Any("error", err))
		os.Exit(1)
	}
	vs := verifiersFromFlags(ctx)
	origin := *sourceOrigin
	if origin == "" {
		origin = vs[0].Name()
	}
	cp, _, n, err := log.ParseCheckpoint(sourceCP, origin, vs[0], vs[1:]...)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to parse and verify source checkpoint", slog.Any("error", err))
		os.Exit(1)
	}
	if got, want := len(n.Sigs), len(vs); got != want {
		slog.ErrorContext(ctx, "Checkpoint has unexpected number of verified signatures", slog.Int("got", got), slog.Int("want", want))
		os.Exit(1)
	}

	cfg := storageConfigFromFlags(ctx)
	closeBucket := func() {
		if err := cfg.Bucket.Close(); err != nil {
			slog.WarnContext(ctx, "Failed to close blob bucket", slog.Any("error", err))
		}
	}
	driver, err := objstore.New(ctx, cfg)
	if err != nil {
		closeBucket()
		slog.ErrorContext(ctx, "Failed to create new storage", slog.Any("error", err))
		os.Exit(1)
	}
	m, err := tessera.NewMigrationTarget(ctx, driver, tessera.NewMigrationOptions())
	if err != nil {
		closeBucket()
		slog.ErrorContext(ctx, "Failed to create MigrationTarget", slog.Any("error", err))
		os.Exit(1)
	}

	slog.InfoContext(ctx, "Starting Migrate() with workers=, sourceSize=, migrating from", slog.Any("numworkers", *numWorkers), slog.Uint64("sourcesize", cp.Size), slog.String("sourceurl", *sourceURL))
	if err := m.Migrate(ctx, *numWorkers, cp.Size, cp.Hash, src.ReadEntryBundle); err != nil {
		closeBucket()
		slog.ErrorContext(ctx, "Migrate failed", slog.Any("error", err))
		os.Exit(1)
	}
	closeBucket()
}

func storageConfigFromFlags(ctx context.Context) objstore.Config {
	dsn, err := cmdobj.MySQLDSN(cmdobj.MySQLOptions{
		URI:      *mysqlURI,
		Name:     *dbName,
		Host:     *dbHost,
		Port:     *dbPort,
		User:     *dbUser,
		Password: *dbPassword,
	})
	if err != nil {
		slog.ErrorContext(ctx, "Invalid MySQL configuration", slog.Any("error", err))
		os.Exit(1)
	}
	bkt, err := cmdobj.OpenBucket(ctx, cmdobj.BucketOptions{
		BlobURL:           *blobURL,
		Bucket:            *bucket,
		S3Endpoint:        *s3Endpoint,
		S3AccessKeyID:     *s3AccessKeyID,
		S3SecretAccessKey: *s3SecretAccessKey,
	})
	if err != nil {
		slog.ErrorContext(ctx, "Failed to open blob bucket", slog.Any("error", err))
		os.Exit(1)
	}
	return objstore.Config{
		Bucket:       bkt,
		BucketPrefix: *bucketPrefix,
		DSN:          dsn,
		MaxOpenConns: *dbMaxConns,
		MaxIdleConns: *dbMaxIdle,
	}
}

func verifiersFromFlags(ctx context.Context) []note.Verifier {
	if len(*sourcePubKeys) == 0 {
		slog.ErrorContext(ctx, "Must provide at least one --source_public_key flag")
		os.Exit(1)
	}
	vs := make([]note.Verifier, 0, len(*sourcePubKeys))
	for _, pk := range *sourcePubKeys {
		b, err := os.ReadFile(pk)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to read verifier", slog.String("pubkey", pk), slog.Any("error", err))
			os.Exit(1)
		}
		v, err := f_note.NewVerifier(string(b))
		if err != nil {
			slog.ErrorContext(ctx, "Invalid verifier", slog.String("pubkey", pk), slog.Any("error", err))
			os.Exit(1)
		}
		vs = append(vs, v)
	}
	return vs
}

type multiStringFlag []string

func (ms *multiStringFlag) String() string {
	return strings.Join(*ms, ",")
}

func (ms *multiStringFlag) Set(w string) error {
	*ms = append(*ms, w)
	return nil
}
