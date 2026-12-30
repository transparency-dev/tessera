// Copyright 2026 The Tessera authors. All Rights Reserved.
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

// Package objstore contains shared bucket and MySQL DSN helpers for the
// objstore-backed command-line binaries.
package objstore

import (
	"context"
	"errors"
	"fmt"

	aaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-sql-driver/mysql"
	"gocloud.dev/blob"
	"gocloud.dev/blob/s3blob"
)

const defaultS3Region = "us-east-1"

// BucketOptions configures how OpenBucket opens a gocloud.dev/blob bucket from
// command-line flags. Either BlobURL or Bucket (with optional S3 endpoint and
// static credentials) must be set.
type BucketOptions struct {
	BlobURL           string
	Bucket            string
	S3Endpoint        string
	S3AccessKeyID     string
	S3SecretAccessKey string
}

// OpenBucket opens a bucket either from opts.BlobURL or directly via s3blob
// using the AWS SDK default config chain (without mutating process environment
// variables).
func OpenBucket(ctx context.Context, opts BucketOptions) (*blob.Bucket, error) {
	if opts.BlobURL != "" {
		if opts.Bucket != "" || opts.S3Endpoint != "" || opts.S3AccessKeyID != "" || opts.S3SecretAccessKey != "" {
			return nil, errors.New("--blob_url cannot be combined with --bucket or --s3_* flags")
		}
		return blob.OpenBucket(ctx, opts.BlobURL)
	}
	if opts.Bucket == "" {
		return nil, errors.New("either --bucket or --blob_url must be set")
	}
	if (opts.S3AccessKeyID != "") != (opts.S3SecretAccessKey != "") {
		return nil, errors.New("--s3_access_key and --s3_secret must both be set")
	}
	if opts.S3Endpoint == "" && opts.S3AccessKeyID != "" {
		return nil, errors.New("--s3_access_key and --s3_secret require --s3_endpoint")
	}

	var loadOpts []func(*config.LoadOptions) error
	if opts.S3AccessKeyID != "" {
		loadOpts = append(loadOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(opts.S3AccessKeyID, opts.S3SecretAccessKey, ""),
		))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load default AWS configuration: %w", err)
	}

	var s3Opts []func(*s3.Options)
	if opts.S3Endpoint != "" {
		if awsCfg.Region == "" {
			awsCfg.Region = defaultS3Region
		}
		endpoint := opts.S3Endpoint
		s3Opts = append(s3Opts, func(o *s3.Options) {
			o.BaseEndpoint = aaws.String(endpoint)
			o.UsePathStyle = true
		})
	}
	client := s3.NewFromConfig(awsCfg, s3Opts...)
	return s3blob.OpenBucket(ctx, client, opts.Bucket, &s3blob.Options{
		RequestChecksumCalculation: client.Options().RequestChecksumCalculation,
	})
}

// MySQLOptions configures MySQLDSN from either a verbatim URI or discrete flags.
type MySQLOptions struct {
	URI      string
	Name     string
	Host     string
	Port     int
	User     string
	Password string
}

// MySQLDSN returns opts.URI when set, or formats a DSN from the discrete fields.
func MySQLDSN(opts MySQLOptions) (string, error) {
	if opts.URI != "" {
		if opts.Name != "" || opts.Host != "" || opts.User != "" || opts.Password != "" {
			return "", errors.New("--mysql_uri cannot be combined with --db_name, --db_host, --db_user, or --db_password")
		}
		return opts.URI, nil
	}
	if opts.Name == "" {
		return "", errors.New("--db_name must be set (or pass --mysql_uri)")
	}
	if opts.Host == "" {
		return "", errors.New("--db_host must be set (or pass --mysql_uri)")
	}
	if opts.Port < 1 || opts.Port > 65535 {
		return "", errors.New("--db_port must be between 1 and 65535")
	}
	if opts.User == "" {
		return "", errors.New("--db_user must be set (or pass --mysql_uri)")
	}
	// Empty password isn't an option with AuroraDB MySQL.
	if opts.Password == "" {
		return "", errors.New("--db_password must be set (or pass --mysql_uri)")
	}
	c := mysql.Config{
		User:                    opts.User,
		Passwd:                  opts.Password,
		Net:                     "tcp",
		Addr:                    fmt.Sprintf("%s:%d", opts.Host, opts.Port),
		DBName:                  opts.Name,
		AllowCleartextPasswords: true,
		AllowNativePasswords:    true,
	}
	return c.FormatDSN(), nil
}

// AntispamMySQLDSN builds the antispam database DSN, reusing opts.URI with
// dbName substituted when opts.URI is set.
func AntispamMySQLDSN(opts MySQLOptions, dbName string) (string, error) {
	if dbName == "" {
		return "", errors.New("--antispam_db_name must be set")
	}
	if opts.URI != "" {
		if opts.Name != "" || opts.Host != "" || opts.User != "" || opts.Password != "" {
			return "", errors.New("--mysql_uri cannot be combined with --db_name, --db_host, --db_user, or --db_password")
		}
		c, err := mysql.ParseDSN(opts.URI)
		if err != nil {
			return "", fmt.Errorf("failed to parse --mysql_uri: %w", err)
		}
		c.DBName = dbName
		return c.FormatDSN(), nil
	}
	opts.Name = dbName
	return MySQLDSN(opts)
}
