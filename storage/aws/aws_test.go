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

package aws

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	aaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/transparency-dev/tessera/storage/objstore"
	"gocloud.dev/blob"
)

var (
	_ *objstore.Storage          = (*Storage)(nil)
	_ *objstore.Appender         = (*Appender)(nil)
	_ *objstore.MigrationStorage = (*MigrationStorage)(nil)
)

func TestNewWithCustomSDKConfig(t *testing.T) {
	sdkConfig := aaws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("access", "secret", ""),
	}
	driver, err := New(t.Context(), Config{
		SDKConfig: &sdkConfig,
		S3Options: func(o *s3.Options) {
			o.BaseEndpoint = aaws.String("http://127.0.0.1:9000")
			o.UsePathStyle = true
		},
		Bucket: "test-bucket",
		DSN:    "user:pass@tcp(127.0.0.1:3306)/tessera",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, ok := driver.(*Storage); !ok {
		t.Fatalf("New returned %T, want *Storage", driver)
	}
}

func TestNewRequiresBucket(t *testing.T) {
	sdkConfig := aaws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("access", "secret", ""),
	}
	if _, err := New(t.Context(), Config{SDKConfig: &sdkConfig}); err == nil {
		t.Fatal("New with empty Bucket succeeded, want error")
	}
}

func TestNewDefaultSDKConfigPreservesS3Options(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	called := false
	if _, err := New(t.Context(), Config{
		Bucket: "test-bucket",
		S3Options: func(o *s3.Options) {
			called = true
			o.UsePathStyle = true
		},
	}); err != nil {
		t.Fatalf("New: %v", err)
	}
	if !called {
		t.Fatal("S3Options was not invoked when SDKConfig was nil")
	}
}

func TestOpenBucketForwardsChecksumSettingFromSDKConfig(t *testing.T) {
	var mu sync.Mutex
	var gotChecksumHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		for k := range r.Header {
			if strings.HasPrefix(strings.ToLower(k), "x-amz-checksum-") {
				gotChecksumHeaders = append(gotChecksumHeaders, k)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sdkConfig := aaws.Config{
		Region:                     "us-east-1",
		Credentials:                credentials.NewStaticCredentialsProvider("access", "secret", ""),
		RequestChecksumCalculation: aaws.RequestChecksumCalculationWhenRequired,
	}
	bkt, err := openBucket(t.Context(), Config{
		SDKConfig: &sdkConfig,
		S3Options: func(o *s3.Options) {
			o.BaseEndpoint = aaws.String(srv.URL)
			o.UsePathStyle = true
		},
		Bucket: "test-bucket",
	})
	if err != nil {
		t.Fatalf("openBucket: %v", err)
	}
	defer func() { _ = bkt.Close() }()

	if err := bkt.WriteAll(t.Context(), "tile/0/000", []byte("data"), &blob.WriterOptions{ContentType: "application/octet-stream"}); err != nil {
		t.Fatalf("WriteAll: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(gotChecksumHeaders) != 0 {
		t.Fatalf("unexpected checksum headers %v when RequestChecksumCalculationWhenRequired was set", gotChecksumHeaders)
	}
}

func TestOpenBucketForwardsChecksumSettingFromS3Options(t *testing.T) {
	var mu sync.Mutex
	var gotChecksumHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		for k := range r.Header {
			if strings.HasPrefix(strings.ToLower(k), "x-amz-checksum-") {
				gotChecksumHeaders = append(gotChecksumHeaders, k)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sdkConfig := aaws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("access", "secret", ""),
	}
	bkt, err := openBucket(t.Context(), Config{
		SDKConfig: &sdkConfig,
		S3Options: func(o *s3.Options) {
			o.BaseEndpoint = aaws.String(srv.URL)
			o.UsePathStyle = true
			o.RequestChecksumCalculation = aaws.RequestChecksumCalculationWhenRequired
		},
		Bucket: "test-bucket",
	})
	if err != nil {
		t.Fatalf("openBucket: %v", err)
	}
	defer func() { _ = bkt.Close() }()

	if err := bkt.WriteAll(t.Context(), "tile/0/000", []byte("data"), &blob.WriterOptions{ContentType: "application/octet-stream"}); err != nil {
		t.Fatalf("WriteAll: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(gotChecksumHeaders) != 0 {
		t.Fatalf("unexpected checksum headers %v when RequestChecksumCalculationWhenRequired was set in S3Options", gotChecksumHeaders)
	}
}
