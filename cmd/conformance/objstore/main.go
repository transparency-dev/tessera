// Copyright 2024 The Tessera authors. All Rights Reserved.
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

// objstore is a conformance personality for Tessera's storage/objstore backend
// (a gocloud.dev/blob object store coordinated by MySQL).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	fnote "github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/tessera"
	cmdobj "github.com/transparency-dev/tessera/cmd/internal/objstore"
	"github.com/transparency-dev/tessera/storage/objstore"
	antispamstore "github.com/transparency-dev/tessera/storage/objstore/antispam"
	"golang.org/x/mod/sumdb/note"

	// fileblob is omitted because its IfNotExist lock is in-process only and
	// does not protect multi-instance logs.
	_ "gocloud.dev/blob/gcsblob"
	_ "gocloud.dev/blob/memblob"
	_ "gocloud.dev/blob/s3blob"
)

var (
	bucket            = flag.String("bucket", "", "S3 bucket to use for storing log")
	bucketPrefix      = flag.String("bucket_prefix", "", "Optional prefix to prepend to all log resource paths in the bucket")
	blobURL           = flag.String("blob_url", "", "gocloud.dev/blob bucket URL (gs://, s3://, or mem://). Mutually exclusive with --bucket and --s3_* flags. file:// is not supported.")
	mysqlURI          = flag.String("mysql_uri", "", "Full MySQL DSN used for write coordination. Mutually exclusive with --db_name/--db_host/--db_user/--db_password.")
	dbName            = flag.String("db_name", "", "MySQL database name for the log DB")
	dbHost            = flag.String("db_host", "", "MySQL host")
	dbPort            = flag.Int("db_port", 3306, "MySQL port")
	dbUser            = flag.String("db_user", "", "MySQL user")
	dbPassword        = flag.String("db_password", "", "MySQL password")
	dbMaxConns        = flag.Int("db_max_conns", 0, "Maximum connections to the database, defaults to 0, i.e unlimited")
	dbMaxIdle         = flag.Int("db_max_idle_conns", 2, "Maximum idle database connections in the connection pool, defaults to 2")
	s3Endpoint        = flag.String("s3_endpoint", "", "Endpoint for custom non-AWS S3 service")
	s3AccessKeyID     = flag.String("s3_access_key", "", "Access key ID for custom non-AWS S3 service")
	s3SecretAccessKey = flag.String("s3_secret", "", "Secret access key for custom non-AWS S3 service")

	listen            = flag.String("listen", ":2024", "Address:port to listen on")
	signer            = flag.String("signer", "", "Note signer to use to sign checkpoints")
	publishInterval   = flag.Duration("publish_interval", 3*time.Second, "How frequently to publish updated checkpoints")
	traceFraction     = flag.Float64("trace_fraction", 0, "Fraction of open-telemetry span traces to sample")
	slogLevel         = flag.Int("slog_level", 0, "The cut-off threshold for structured logging. Default is 0 (INFO). See https://pkg.go.dev/log/slog#Level for other levels.")
	logFormat         = flag.String("log_format", "text", "The format of the logs: text or json.")
	additionalSigners = []string{}

	antispamEnable = flag.Bool("antispam", false, "EXPERIMENTAL: Set to true to enable persistent antispam storage")
	antispamDb     = flag.String("antispam_db_name", "", "MySQL database name for the antispam DB")
)

func init() {
	flag.Func("additional_signer", "Additional note signer for checkpoints, may be specified multiple times", func(s string) error {
		additionalSigners = append(additionalSigners, s)
		return nil
	})
}

func main() {
	flag.Parse()
	ctx := context.Background()
	var handler slog.Handler
	switch *logFormat {
	case "json":
		handler = slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(*slogLevel)})
	default:
		handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(*slogLevel)})
	}
	slog.SetDefault(slog.New(handler))

	shutdownOTel := initOTel(ctx, *traceFraction)
	defer shutdownOTel(ctx)
	s, a := signerFromFlags()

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
	var antispam tessera.Antispam
	var antispamCloser *antispamstore.AntispamStorage
	if *antispamEnable {
		dsn, err := cmdobj.AntispamMySQLDSN(mysqlOptionsFromFlags(), *antispamDb)
		if err != nil {
			closeBucket()
			slog.ErrorContext(ctx, "Invalid antispam MySQL configuration", slog.Any("error", err))
			os.Exit(1)
		}
		antispamCloser, err = antispamstore.NewAntispam(ctx, dsn, antispamstore.AntispamOpts{})
		if err != nil {
			closeBucket()
			slog.ErrorContext(ctx, "Failed to create new antispam storage", slog.Any("error", err))
			os.Exit(1)
		}
		antispam = antispamCloser
	}
	appenderCtx, cancelAppender := context.WithCancel(ctx)
	appender, shutdown, _, err := tessera.NewAppender(appenderCtx, driver, tessera.NewAppendOptions().
		WithCheckpointSigner(s, a...).
		WithCheckpointInterval(*publishInterval).
		WithBatching(512, 300*time.Millisecond).
		WithPushback(10*4096).
		WithAntispam(tessera.DefaultAntispamInMemorySize, antispam))
	if err != nil {
		cancelAppender()
		if antispamCloser != nil {
			_ = antispamCloser.Close()
		}
		closeBucket()
		slog.ErrorContext(ctx, "Failed to create new appender", slog.Any("error", err))
		os.Exit(1)
	}

	http.HandleFunc("POST /add", func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		idx, err := appender.Add(r.Context(), tessera.NewEntry(b))()
		if err != nil {
			switch {
			case errors.Is(err, tessera.ErrPushback):
				w.Header().Add("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			case errors.Is(err, tessera.ErrEntryTooLarge):
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				_, _ = w.Write([]byte(err.Error()))
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		_, _ = fmt.Fprintf(w, "%d", idx.Index)
	})

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	server := &http.Server{
		Addr:              *listen,
		Handler:           http.DefaultServeMux,
		Protocols:         &protocols,
		ReadHeaderTimeout: 5 * time.Second,
	}

	if err := server.ListenAndServe(); err != nil {
		shutdownErr := shutdown(ctx)
		cancelAppender()
		if antispamCloser != nil {
			_ = antispamCloser.Close()
		}
		closeBucket()
		if shutdownErr != nil {
			slog.ErrorContext(ctx, "Failed to cleanly shutdown after ListenAndServe", slog.Any("error", shutdownErr))
			os.Exit(1)
		}
		slog.ErrorContext(ctx, "ListenAndServe", slog.Any("error", err))
		os.Exit(1)
	}
}

func mysqlOptionsFromFlags() cmdobj.MySQLOptions {
	return cmdobj.MySQLOptions{
		URI:      *mysqlURI,
		Name:     *dbName,
		Host:     *dbHost,
		Port:     *dbPort,
		User:     *dbUser,
		Password: *dbPassword,
	}
}

func storageConfigFromFlags(ctx context.Context) objstore.Config {
	dsn, err := cmdobj.MySQLDSN(mysqlOptionsFromFlags())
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

func signerFromFlags() (note.Signer, []note.Signer) {
	s, err := fnote.NewSigner(*signer)
	if err != nil {
		slog.ErrorContext(context.Background(), "Failed to create new signer", slog.Any("error", err))
		os.Exit(1)
	}

	var a []note.Signer
	for _, as := range additionalSigners {
		s, err := fnote.NewSigner(as)
		if err != nil {
			slog.ErrorContext(context.Background(), "Failed to create additional signer", slog.Any("error", err))
			os.Exit(1)
		}
		a = append(a, s)
	}

	return s, a
}
