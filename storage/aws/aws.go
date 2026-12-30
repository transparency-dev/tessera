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

// Package aws contains an AWS-based storage implementation for Tessera.
//
// Deprecated: use [github.com/transparency-dev/tessera/storage/objstore]. This
// package is a compatibility wrapper that opens an s3blob bucket and delegates.
package aws

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	aaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/storage/objstore"
	"gocloud.dev/blob"
	"gocloud.dev/blob/s3blob"
)

// DefaultPushbackMaxOutstanding is the default value used if no override is
// provided via tessera options.
//
// Deprecated: use [objstore.DefaultPushbackMaxOutstanding].
const DefaultPushbackMaxOutstanding = objstore.DefaultPushbackMaxOutstanding

// DefaultIntegrationSizeLimit is the default maximum number of entries to
// integrate in a single call.
//
// Deprecated: use [objstore.DefaultIntegrationSizeLimit].
const DefaultIntegrationSizeLimit = objstore.DefaultIntegrationSizeLimit

// SchemaCompatibilityVersion represents the expected version (e.g. layout &
// serialisation) of stored data.
//
// Deprecated: use [objstore.SchemaCompatibilityVersion].
const SchemaCompatibilityVersion = objstore.SchemaCompatibilityVersion

// Storage is an AWS based storage implementation for Tessera.
//
// Deprecated: use [objstore.Storage].
type Storage = objstore.Storage

// Appender is an implementation of the Tessera appender lifecycle contract.
//
// Deprecated: use [objstore.Appender].
type Appender = objstore.Appender

// MigrationStorage implements the tessera.MigrationStorage lifecycle contract.
//
// Deprecated: use [objstore.MigrationStorage].
type MigrationStorage = objstore.MigrationStorage

// Config holds AWS project and resource configuration for a storage instance.
//
// Deprecated: use [objstore.Config], which takes an already-opened
// gocloud.dev/blob bucket instead of AWS SDK configuration.
type Config struct {
	// SDKConfig is an optional AWS config to use when configuring service clients, e.g. to
	// use non-AWS S3 or MySQL services.
	//
	// If nil, the value from config.LoadDefaultConfig() will be used - this is the only
	// supported configuration.
	SDKConfig *aaws.Config
	// S3Options is an optional function which can be used to configure the S3 library.
	// This is primarily useful when configuring the use of non-AWS S3 or MySQL services.
	//
	// If nil, the default options will be used - this is the only supported configuration.
	S3Options func(*s3.Options)
	// Bucket is the name of the S3 bucket to use for storing log state.
	Bucket string
	// BucketPrefix is an optional prefix to prepend to all log resource paths.
	// This can be used e.g. to store multiple logs in the same bucket.
	BucketPrefix string
	// DSN is the DSN of the MySQL instance to use.
	// Avoid setting interpolateParams=true as this can inflate the wire size of data
	// sent to MySQL leading to operational issues.
	DSN string
	// MaxOpenConns is the maximum number of open connections to the MySQL database.
	// If zero or negative, the number of open connections is not limited.
	MaxOpenConns int
	// MaxIdleConns is the maximum number of idle connections kept in the MySQL connection pool.
	// If zero, the database/sql default is used (currently 2).
	// If negative, no idle connections are kept, so every query opens a new connection.
	MaxIdleConns int

	// HTTPClient will be used for other HTTP requests. If unset, Tessera will use the net/http DefaultClient.
	HTTPClient *http.Client
}

// New creates a new instance of the AWS based Storage.
//
// Storage instances created via this c'tor will participate in integrating newly sequenced entries into the log
// and periodically publishing a new checkpoint which commits to the state of the tree.
//
// Deprecated: use [objstore.New] with an s3blob-backed bucket. This wrapper builds
// the S3 client from cfg and delegates to [objstore.New].
func New(ctx context.Context, cfg Config) (tessera.Driver, error) {
	bkt, err := openBucket(ctx, cfg)
	if err != nil {
		return nil, err
	}

	// s3blob.OpenBucket's Close is a no-op because it does not own the S3 client,
	// so not closing bkt on a returned Driver leaks no background resources.
	d, err := objstore.New(ctx, objstore.Config{
		Bucket:       bkt,
		BucketPrefix: cfg.BucketPrefix,
		DSN:          cfg.DSN,
		MaxOpenConns: cfg.MaxOpenConns,
		MaxIdleConns: cfg.MaxIdleConns,
		HTTPClient:   cfg.HTTPClient,
	})
	if err != nil {
		_ = bkt.Close()
		return nil, err
	}
	return d, nil
}

func openBucket(ctx context.Context, cfg Config) (*blob.Bucket, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("bucket name must be provided")
	}
	if cfg.SDKConfig == nil {
		sdkConfig, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to load default AWS configuration: %v", err)
		}
		cfg.SDKConfig = &sdkConfig
	} else {
		slog.InfoContext(ctx, "Running in non-AWS mode - see storage/aws/README.md for more details.")
	}
	optFns := make([]func(*s3.Options), 0, 1)
	if cfg.S3Options != nil {
		optFns = append(optFns, cfg.S3Options)
	}
	client := s3.NewFromConfig(*cfg.SDKConfig, optFns...)

	bkt, err := s3blob.OpenBucket(ctx, client, cfg.Bucket, &s3blob.Options{
		RequestChecksumCalculation: client.Options().RequestChecksumCalculation,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open S3 bucket %q: %w", cfg.Bucket, err)
	}
	return bkt, nil
}
