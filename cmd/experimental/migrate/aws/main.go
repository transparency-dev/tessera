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

// aws-migrate is a command-line tool for migrating data from a tlog-tiles
// compliant log, into a Tessera log instance hosted on AWS.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"

	"log/slog"

	aaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-sql-driver/mysql"
	"github.com/transparency-dev/formats/log"
	f_note "github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/client"
	"github.com/transparency-dev/tessera/storage/aws"
	"golang.org/x/mod/sumdb/note"
)

var (
	bucket            = flag.String("bucket", "", "Bucket to use for storing log")
	dbName            = flag.String("db_name", "", "AuroraDB name")
	dbHost            = flag.String("db_host", "", "AuroraDB host")
	dbPort            = flag.Int("db_port", 3306, "AuroraDB port")
	dbUser            = flag.String("db_user", "", "AuroraDB user")
	dbPassword        = flag.String("db_password", "", "AuroraDB user")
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
	// Require the checkpoint to be signed by all provided keys.
	if got, want := len(n.Sigs), len(vs); got != want {
		slog.ErrorContext(ctx, "Checkpoint has unexpected number of verified signatures", slog.Int("got", got), slog.Int("want", want))
		os.Exit(1)
	}

	// Create our Tessera storage backend:
	awsCfg := storageConfigFromFlags()
	driver, err := aws.New(ctx, awsCfg)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to create new AWS storage", slog.Any("error", err))
		os.Exit(1)
	}
	opts := tessera.NewMigrationOptions()

	m, err := tessera.NewMigrationTarget(ctx, driver, opts)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to create MigrationTarget", slog.Any("error", err))
		os.Exit(1)
	}

	slog.InfoContext(ctx, "Starting Migrate() with workers=, sourceSize=, migrating from", slog.Any("numworkers", *numWorkers), slog.Uint64("sourcesize", cp.Size), slog.String("sourceurl", *sourceURL))
	if err := m.Migrate(ctx, *numWorkers, cp.Size, cp.Hash, src.ReadEntryBundle); err != nil {
		slog.ErrorContext(ctx, "Migrate failed", slog.Any("error", err))
		os.Exit(1)
	}
}

// storageConfigFromFlags returns an aws.Config struct populated with values
// provided via flags.
func storageConfigFromFlags() aws.Config {
	if *bucket == "" {
		slog.ErrorContext(context.Background(), "--bucket must be set")
		os.Exit(1)
	}
	if *dbName == "" {
		slog.ErrorContext(context.Background(), "--db_name must be set")
		os.Exit(1)
	}
	if *dbHost == "" {
		slog.ErrorContext(context.Background(), "--db_host must be set")
		os.Exit(1)
	}
	if *dbPort == 0 {
		slog.ErrorContext(context.Background(), "--db_port must be set")
		os.Exit(1)
	}
	if *dbUser == "" {
		slog.ErrorContext(context.Background(), "--db_user must be set")
		os.Exit(1)
	}
	// Empty passord isn't an option with AuroraDB MySQL.
	if *dbPassword == "" {
		slog.ErrorContext(context.Background(), "--db_password must be set")
		os.Exit(1)
	}

	c := mysql.Config{
		User:                    *dbUser,
		Passwd:                  *dbPassword,
		Net:                     "tcp",
		Addr:                    fmt.Sprintf("%s:%d", *dbHost, *dbPort),
		DBName:                  *dbName,
		AllowCleartextPasswords: true,
		AllowNativePasswords:    true,
	}

	// Configure to use MinIO Server
	var awsConfig *aaws.Config
	var s3Opts func(o *s3.Options)
	if *s3Endpoint != "" {
		const defaultRegion = "us-east-1"
		s3Opts = func(o *s3.Options) {
			o.BaseEndpoint = aaws.String(*s3Endpoint)
			o.Credentials = credentials.NewStaticCredentialsProvider(*s3AccessKeyID, *s3SecretAccessKey, "")
			o.Region = defaultRegion
			o.UsePathStyle = true
		}

		awsConfig = &aaws.Config{
			Region: defaultRegion,
		}
	}

	return aws.Config{
		Bucket:       *bucket,
		SDKConfig:    awsConfig,
		S3Options:    s3Opts,
		DSN:          c.FormatDSN(),
		MaxOpenConns: *dbMaxConns,
		MaxIdleConns: *dbMaxIdle,
	}
}

// verifiersFromFlags creates a slice of note.Verifier based on the provided flags.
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
		v, err := f_note.NewVerifier(strings.TrimSpace(string(b)))
		if err != nil {
			slog.ErrorContext(ctx, "Invalid verifier", slog.String("pubkey", pk), slog.Any("error", err))
			os.Exit(1)
		}
		vs = append(vs, v)
	}
	return vs
}

// multiStringFlag allows a flag to be specified multiple times on the command
// line, and stores all of these values.
type multiStringFlag []string

func (ms *multiStringFlag) String() string {
	return strings.Join(*ms, ",")
}

func (ms *multiStringFlag) Set(w string) error {
	*ms = append(*ms, w)
	return nil
}
