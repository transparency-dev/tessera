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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gocloud.dev/blob/s3blob"
)

const testS3Bucket = "test-bucket"

func newFakeS3Store(t *testing.T, prefix string, h http.HandlerFunc) *blobStore {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	c := s3.New(s3.Options{
		BaseEndpoint:     aws.String(srv.URL),
		UsePathStyle:     true,
		Region:           "us-east-1",
		Credentials:      credentials.NewStaticCredentialsProvider("test", "test", ""),
		RetryMaxAttempts: 1,
	})
	bkt, err := s3blob.OpenBucket(t.Context(), c, testS3Bucket, nil)
	if err != nil {
		t.Fatalf("s3blob.OpenBucket: %v", err)
	}
	t.Cleanup(func() { _ = bkt.Close() })
	return newBlobStore(bkt, prefix)
}

func writeS3Error(w http.ResponseWriter, status int, code, requestID string) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("x-amz-request-id", requestID)
	w.Header().Set("x-amz-id-2", "ZXhhbXBsZUhvc3RJRGV4YW1wbGVIb3N0SUQ=")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>injected</Message><RequestId>%s</RequestId></Error>`, code, requestID)
}

func TestS3GetObjectNoSuchKey(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "AAAAAAAAAAAAAAAA")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want os.ErrNotExist", err)
	}
}

func TestS3GetObjectNoSuchKeyWith301RequestID(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "18C58E3010C7F943")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want os.ErrNotExist", err)
	}
}

func TestS3GetObjectPreconditionFailedWith301RequestIDNotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "18C58E3010C7F943")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3GetObjectNoSuchBucketNotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "AAAAAAAAAAAAAAAA")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3GetObjectArchivedNotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusForbidden, "ObjectNotInActiveTierError", "AAAAAAAAAAAAAAAA")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3GetObjectAccessDeniedNotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		writeS3Error(w, http.StatusForbidden, "AccessDenied", "AAAAAAAAAAAAAAAA")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3GetObjectRedirectNotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMovedPermanently)
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3GetObjectBareHTML404NotMissing(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, "<html>404 from proxy</html>")
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestS3SetObjectIfNoneMatchSendsHeaders(t *testing.T) {
	var mu sync.Mutex
	var gotIfNoneMatch, gotContentType, gotCacheControl string
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotIfNoneMatch = r.Header.Get("If-None-Match")
		gotContentType = r.Header.Get("Content-Type")
		gotCacheControl = r.Header.Get("Cache-Control")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", []byte("tile"), logContType, logCacheControl); err != nil {
		t.Fatalf("setObjectIfNoneMatch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotIfNoneMatch != "*" {
		t.Errorf("If-None-Match = %q, want *", gotIfNoneMatch)
	}
	if gotContentType != logContType {
		t.Errorf("Content-Type = %q, want %q", gotContentType, logContType)
	}
	if gotCacheControl != logCacheControl {
		t.Errorf("Cache-Control = %q, want %q", gotCacheControl, logCacheControl)
	}
}

func TestS3SetObjectIfNoneMatchIdempotentRecoveryWithPrefix(t *testing.T) {
	const (
		prefix  = "some/prefix"
		objName = "tile/0/000"
		wantKey = prefix + "/" + objName
	)
	data := []byte("tile-bytes")
	var mu sync.Mutex
	var gotReadKey string
	s := newFakeS3Store(t, prefix, func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/")
		switch r.Method {
		case http.MethodPut:
			if key != wantKey {
				t.Errorf("PUT key = %q, want %q", key, wantKey)
			}
			writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "AAAAAAAAAAAAAAAA")
		case http.MethodGet:
			mu.Lock()
			gotReadKey = key
			mu.Unlock()
			if key != wantKey {
				writeS3Error(w, http.StatusNotFound, "NoSuchKey", "AAAAAAAAAAAAAAAA")
				return
			}
			w.Header().Set("Content-Type", logContType)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.setObjectIfNoneMatch(t.Context(), objName, data, logContType, ""); err != nil {
		t.Fatalf("setObjectIfNoneMatch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotReadKey != wantKey {
		t.Fatalf("recovery GET key = %q, want %q", gotReadKey, wantKey)
	}
}

func TestS3SetObjectIfNoneMatchConflict409Idempotent(t *testing.T) {
	data := []byte("tile-bytes")
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			writeS3Error(w, http.StatusConflict, "ConditionalRequestConflict", "AAAAAAAAAAAAAAAA")
		case http.MethodGet:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", data, logContType, ""); err != nil {
		t.Fatalf("setObjectIfNoneMatch: %v", err)
	}
}

func TestS3SetObjectIfNoneMatchDifferingBytesFails(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "AAAAAAAAAAAAAAAA")
		case http.MethodGet:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("other"))
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", []byte("mine"), logContType, ""); err == nil {
		t.Fatal("setObjectIfNoneMatch succeeded on differing bytes, want error")
	}
}

func TestS3SetObjectIfNoneMatchReadbackFailureFails(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "AAAAAAAAAAAAAAAA")
		case http.MethodGet:
			writeS3Error(w, http.StatusInternalServerError, "InternalError", "AAAAAAAAAAAAAAAA")
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", []byte("mine"), logContType, ""); err == nil {
		t.Fatal("setObjectIfNoneMatch succeeded when readback failed, want error")
	}
}

func TestS3DeleteObjectsWithPrefixEmptySkipsDelete(t *testing.T) {
	var gotPrefix string
	s := newFakeS3Store(t, "logs/a", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Query().Get("list-type") != "2" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.Error(w, "unexpected", http.StatusBadRequest)
			return
		}
		gotPrefix = r.URL.Query().Get("prefix")
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><Prefix>%s</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`, testS3Bucket, gotPrefix)
	})
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
	if want := "logs/a/tile/0/000.p/"; gotPrefix != want {
		t.Fatalf("ListObjectsV2 prefix = %q, want %q", gotPrefix, want)
	}
}

func TestS3DeleteObjectsWithPrefixPaginatesAndDeletes(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/")
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			if r.URL.Query().Get("continuation-token") == "" {
				_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>true</IsTruncated><NextContinuationToken>p2</NextContinuationToken><Contents><Key>tile/0/000.p/1</Key><LastModified>2026-01-01T00:00:00Z</LastModified><Size>1</Size></Contents></ListBucketResult>`, testS3Bucket)
				return
			}
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>false</IsTruncated><Contents><Key>tile/0/000.p/2</Key><LastModified>2026-01-01T00:00:00Z</LastModified><Size>1</Size></Contents></ListBucketResult>`, testS3Bucket)
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			mu.Lock()
			deleted = append(deleted, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
	if want := []string{"tile/0/000.p/1", "tile/0/000.p/2"}; !slices.Equal(deleted, want) {
		t.Fatalf("deleted = %v, want %v", deleted, want)
	}
}

func TestS3DeleteObjectsWithPrefixIgnoresAlreadyDeleted(t *testing.T) {
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>false</IsTruncated><Contents><Key>tile/0/000.p/1</Key><LastModified>2026-01-01T00:00:00Z</LastModified><Size>1</Size></Contents></ListBucketResult>`, testS3Bucket)
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
}

func TestS3DeleteObjectsWithPrefixContinuesOnError(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	s := newFakeS3Store(t, "", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/")
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>false</IsTruncated><Contents><Key>tile/0/000.p/1</Key><LastModified>2026-01-01T00:00:00Z</LastModified><Size>1</Size></Contents><Contents><Key>tile/0/000.p/2</Key><LastModified>2026-01-01T00:00:00Z</LastModified><Size>1</Size></Contents></ListBucketResult>`, testS3Bucket)
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			if key == "tile/0/000.p/1" {
				writeS3Error(w, http.StatusInternalServerError, "InternalError", "AAAAAAAAAAAAAAAA")
				return
			}
			mu.Lock()
			deleted = append(deleted, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err == nil {
		t.Fatal("deleteObjectsWithPrefix succeeded despite delete error, want error")
	}
	if want := []string{"tile/0/000.p/2"}; !slices.Equal(deleted, want) {
		t.Fatalf("deleted = %v, want %v", deleted, want)
	}
}
