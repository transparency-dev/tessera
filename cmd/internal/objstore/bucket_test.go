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

package objstore

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"gocloud.dev/blob"

	_ "gocloud.dev/blob/memblob"
)

func TestOpenBucketMemURL(t *testing.T) {
	b, err := OpenBucket(t.Context(), BucketOptions{BlobURL: "mem://"})
	if err != nil {
		t.Fatalf("OpenBucket: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestOpenBucketRejectsUnregisteredFileURL(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{BlobURL: "file://" + t.TempDir()}); err == nil {
		t.Fatal("OpenBucket(file://) succeeded, want error")
	}
}

func TestOpenBucketRejectsEmpty(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{}); err == nil {
		t.Fatal("OpenBucket(empty) succeeded, want error")
	}
}

func TestOpenBucketRejectsBlobURLWithBucket(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{BlobURL: "mem://", Bucket: "b"}); err == nil {
		t.Fatal("OpenBucket succeeded with both BlobURL and Bucket, want error")
	}
}

func TestOpenBucketRejectsBlobURLWithS3Endpoint(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{BlobURL: "mem://", S3Endpoint: "http://127.0.0.1:9000"}); err == nil {
		t.Fatal("OpenBucket succeeded with both BlobURL and S3Endpoint, want error")
	}
}

func TestOpenBucketRejectsHalfCredentials(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{
		Bucket:        "b",
		S3Endpoint:    "http://127.0.0.1:9000",
		S3AccessKeyID: "ak",
	}); err == nil {
		t.Fatal("OpenBucket succeeded with only S3AccessKeyID, want error")
	}
}

func TestOpenBucketRejectsCredentialsWithoutEndpoint(t *testing.T) {
	if _, err := OpenBucket(t.Context(), BucketOptions{
		Bucket:            "b",
		S3AccessKeyID:     "ak",
		S3SecretAccessKey: "sk",
	}); err == nil {
		t.Fatal("OpenBucket succeeded with credentials and no endpoint, want error")
	}
}

func TestOpenBucketCustomEndpointDoesNotMutateEnv(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "ambient-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "ambient-sk")
	t.Setenv("AWS_REGION", "eu-west-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	b, err := OpenBucket(t.Context(), BucketOptions{
		Bucket:            "tessera",
		S3Endpoint:        srv.URL,
		S3AccessKeyID:     "explicit-ak",
		S3SecretAccessKey: "explicit-sk",
	})
	if err != nil {
		t.Fatalf("OpenBucket: %v", err)
	}
	defer func() { _ = b.Close() }()

	if err := b.WriteAll(t.Context(), "checkpoint", []byte("cp"), &blob.WriterOptions{ContentType: "text/plain"}); err != nil {
		t.Fatalf("WriteAll: %v", err)
	}
	if gotPath != "/tessera/checkpoint" {
		t.Errorf("request path = %q, want /tessera/checkpoint", gotPath)
	}
	if !strings.Contains(gotAuth, "explicit-ak/") || !strings.Contains(gotAuth, "/eu-west-1/s3/") {
		t.Errorf("Authorization = %q, want explicit-ak in eu-west-1", gotAuth)
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") != "ambient-ak" || os.Getenv("AWS_SECRET_ACCESS_KEY") != "ambient-sk" || os.Getenv("AWS_REGION") != "eu-west-1" {
		t.Errorf("environment was mutated: ak=%q region=%q", os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_REGION"))
	}
}

func TestOpenBucketCustomEndpointDefaultsRegion(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/missing")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	b, err := OpenBucket(t.Context(), BucketOptions{
		Bucket:            "tessera",
		S3Endpoint:        srv.URL,
		S3AccessKeyID:     "ak",
		S3SecretAccessKey: "sk",
	})
	if err != nil {
		t.Fatalf("OpenBucket: %v", err)
	}
	defer func() { _ = b.Close() }()

	if err := b.WriteAll(t.Context(), "checkpoint", []byte("cp"), &blob.WriterOptions{ContentType: "text/plain"}); err != nil {
		t.Fatalf("WriteAll: %v", err)
	}
	if !strings.Contains(gotAuth, "/us-east-1/s3/") {
		t.Errorf("Authorization = %q, want default region us-east-1", gotAuth)
	}
}

func TestMySQLDSNVerbatim(t *testing.T) {
	const want = "u:p@tcp(127.0.0.1:3306)/tessera?parseTime=true"
	got, err := MySQLDSN(MySQLOptions{URI: want, Port: 3306})
	if err != nil {
		t.Fatalf("MySQLDSN: %v", err)
	}
	if got != want {
		t.Fatalf("MySQLDSN = %q, want %q", got, want)
	}
}

func TestMySQLDSNRejectsMixedFlags(t *testing.T) {
	if _, err := MySQLDSN(MySQLOptions{URI: "u:p@tcp(127.0.0.1:3306)/db", Host: "127.0.0.1"}); err == nil {
		t.Fatal("MySQLDSN succeeded with mixed URI and Host, want error")
	}
}

func TestMySQLDSNDiscrete(t *testing.T) {
	got, err := MySQLDSN(MySQLOptions{
		Name:     "tessera",
		Host:     "127.0.0.1",
		Port:     3307,
		User:     "root",
		Password: "secret",
	})
	if err != nil {
		t.Fatalf("MySQLDSN: %v", err)
	}
	c, err := mysql.ParseDSN(got)
	if err != nil {
		t.Fatalf("ParseDSN(%q): %v", got, err)
	}
	if c.Addr != "127.0.0.1:3307" || c.DBName != "tessera" || c.User != "root" || c.Passwd != "secret" {
		t.Fatalf("parsed DSN = %+v", c)
	}
}

func TestMySQLDSNRejectsInvalidPort(t *testing.T) {
	if _, err := MySQLDSN(MySQLOptions{Name: "db", Host: "h", Port: 70000, User: "u", Password: "p"}); err == nil {
		t.Fatal("MySQLDSN succeeded with port 70000, want error")
	}
}

func TestMySQLDSNRejectsMissingPassword(t *testing.T) {
	if _, err := MySQLDSN(MySQLOptions{Name: "db", Host: "h", Port: 3306, User: "u"}); err == nil {
		t.Fatal("MySQLDSN succeeded with empty password, want error")
	}
}

func TestAntispamMySQLDSNFromURI(t *testing.T) {
	got, err := AntispamMySQLDSN(MySQLOptions{URI: "u:p@tcp(127.0.0.1:3306)/tessera?parseTime=true", Port: 3306}, "antispam")
	if err != nil {
		t.Fatalf("AntispamMySQLDSN: %v", err)
	}
	c, err := mysql.ParseDSN(got)
	if err != nil {
		t.Fatalf("ParseDSN(%q): %v", got, err)
	}
	if c.DBName != "antispam" || !c.ParseTime {
		t.Fatalf("parsed DSN = %+v, want DBName=antispam and ParseTime=true", c)
	}
}

func TestAntispamMySQLDSNRejectsEmptyDBName(t *testing.T) {
	if _, err := AntispamMySQLDSN(MySQLOptions{URI: "u:p@tcp(127.0.0.1:3306)/tessera"}, ""); err == nil {
		t.Fatal("AntispamMySQLDSN succeeded with empty dbName, want error")
	}
}
