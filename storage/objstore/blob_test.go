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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sort"
	"sync"
	"testing"

	gcs "cloud.google.com/go/storage"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestMemStore(t *testing.T, bucketPrefix string) *blobStore {
	t.Helper()
	b := memblob.OpenBucket(nil)
	t.Cleanup(func() { _ = b.Close() })
	return newBlobStore(b, bucketPrefix)
}

func listBucketKeys(t *testing.T, b *blob.Bucket) []string {
	t.Helper()
	it := b.List(nil)
	var keys []string
	for {
		obj, err := it.Next(t.Context())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		keys = append(keys, obj.Key)
	}
	sort.Strings(keys)
	return keys
}

func TestNewRequiresBucket(t *testing.T) {
	if _, err := New(t.Context(), Config{}); err == nil {
		t.Fatal("New with nil Bucket succeeded, want error")
	}
}

func TestBlobGetAndSetRoundtrip(t *testing.T) {
	s := newTestMemStore(t, "")
	want := []byte("hello world")
	if err := s.setObject(t.Context(), "some/object", want, logContType, logCacheControl); err != nil {
		t.Fatalf("setObject: %v", err)
	}
	got, err := s.getObject(t.Context(), "some/object")
	if err != nil {
		t.Fatalf("getObject: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("getObject = %q, want %q", got, want)
	}
}

func TestBlobSetObjectMetadata(t *testing.T) {
	s := newTestMemStore(t, "")
	if err := s.setObject(t.Context(), "checkpoint", []byte("cp"), ckptContType, ckptCacheControl); err != nil {
		t.Fatalf("setObject: %v", err)
	}
	attrs, err := s.bucket.Attributes(t.Context(), "checkpoint")
	if err != nil {
		t.Fatalf("Attributes: %v", err)
	}
	if attrs.ContentType != ckptContType {
		t.Errorf("ContentType = %q, want %q", attrs.ContentType, ckptContType)
	}
	if attrs.CacheControl != ckptCacheControl {
		t.Errorf("CacheControl = %q, want %q", attrs.CacheControl, ckptCacheControl)
	}
}

func TestBlobSetObjectEmptyContentTypeDisablesSniffing(t *testing.T) {
	s := newTestMemStore(t, "")
	if err := s.setObject(t.Context(), "raw", []byte("<html>not sniffed</html>"), "", ""); err != nil {
		t.Fatalf("setObject: %v", err)
	}
	attrs, err := s.bucket.Attributes(t.Context(), "raw")
	if err != nil {
		t.Fatalf("Attributes: %v", err)
	}
	if attrs.ContentType != "" {
		t.Errorf("ContentType = %q, want empty", attrs.ContentType)
	}
}

func TestBlobGetObjectNotFound(t *testing.T) {
	s := newTestMemStore(t, "")
	_, err := s.getObject(t.Context(), "missing")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("getObject error = %v, want os.ErrNotExist", err)
	}
}

func TestBlobSetObjectIfNoneMatchCreate(t *testing.T) {
	s := newTestMemStore(t, "")
	want := []byte("first")
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", want, logContType, logCacheControl); err != nil {
		t.Fatalf("setObjectIfNoneMatch: %v", err)
	}
	got, err := s.getObject(t.Context(), "tile/0/000")
	if err != nil {
		t.Fatalf("getObject: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("getObject = %q, want %q", got, want)
	}
}

func TestBlobSetObjectIfNoneMatchIdempotent(t *testing.T) {
	s := newTestMemStore(t, "")
	data := []byte("same")
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", data, logContType, logCacheControl); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", data, logContType, logCacheControl); err != nil {
		t.Fatalf("idempotent rewrite: %v", err)
	}
}

func TestBlobSetObjectIfNoneMatchConflict(t *testing.T) {
	s := newTestMemStore(t, "")
	want := []byte("original")
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", want, logContType, logCacheControl); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", []byte("different"), logContType, logCacheControl); err == nil {
		t.Fatal("conflicting write succeeded, want error")
	}
	got, err := s.getObject(t.Context(), "tile/0/000")
	if err != nil {
		t.Fatalf("getObject: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("stored = %q, want %q", got, want)
	}
}

func TestBlobSetObjectIfNoneMatchBucketPrefixIdempotent(t *testing.T) {
	s := newTestMemStore(t, "logs/a")
	data := []byte("same")
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", data, logContType, logCacheControl); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", data, logContType, logCacheControl); err != nil {
		t.Fatalf("idempotent rewrite: %v", err)
	}
	if got, want := listBucketKeys(t, s.bucket), []string{"logs/a/tile/0/000"}; !slices.Equal(got, want) {
		t.Fatalf("keys = %v, want %v", got, want)
	}
}

func TestBlobSetObjectIfNoneMatchConcurrent(t *testing.T) {
	const writers = 32
	s := newTestMemStore(t, "")

	payloads := make([][]byte, writers)
	for i := range payloads {
		payloads[i] = fmt.Appendf(nil, "payload-%02d", i)
	}

	errs := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			<-start
			errs[i] = s.setObjectIfNoneMatch(t.Context(), "tile/0/000", payloads[i], logContType, logCacheControl)
		})
	}
	close(start)
	wg.Wait()

	var winners []int
	for i, err := range errs {
		if err == nil {
			winners = append(winners, i)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("winners = %v (%d of %d), want exactly 1", winners, len(winners), writers)
	}
	got, err := s.getObject(t.Context(), "tile/0/000")
	if err != nil {
		t.Fatalf("getObject: %v", err)
	}
	if !bytes.Equal(got, payloads[winners[0]]) {
		t.Fatalf("stored = %q, want %q", got, payloads[winners[0]])
	}
}

func TestBlobSetObjectIfNoneMatchCanceledContext(t *testing.T) {
	s := newTestMemStore(t, "")
	data := []byte("existing")
	if err := s.setObject(t.Context(), "tile/0/000", data, logContType, logCacheControl); err != nil {
		t.Fatalf("setObject: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := s.setObjectIfNoneMatch(ctx, "tile/0/000", data, logContType, logCacheControl)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestBlobDeleteObjectsWithPrefix(t *testing.T) {
	s := newTestMemStore(t, "")
	for _, k := range []string{"tile/0/000.p/1", "tile/0/000.p/2", "tile/0/000", "checkpoint"} {
		if err := s.setObject(t.Context(), k, []byte(k), logContType, logCacheControl); err != nil {
			t.Fatalf("setObject(%q): %v", k, err)
		}
	}
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
	if got, want := listBucketKeys(t, s.bucket), []string{"checkpoint", "tile/0/000"}; !slices.Equal(got, want) {
		t.Fatalf("remaining keys = %v, want %v", got, want)
	}
}

func TestBlobDeleteObjectsWithPrefixEmpty(t *testing.T) {
	s := newTestMemStore(t, "")
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
}

func TestBlobDeleteObjectsWithPrefixPreservesTrailingSlash(t *testing.T) {
	s := newTestMemStore(t, "logs/my-log")
	for _, k := range []string{"tile/0/000", "tile-extra/0/000"} {
		if err := s.setObject(t.Context(), k, []byte(k), logContType, logCacheControl); err != nil {
			t.Fatalf("setObject(%q): %v", k, err)
		}
	}
	if err := s.deleteObjectsWithPrefix(t.Context(), "tile/"); err != nil {
		t.Fatalf("deleteObjectsWithPrefix: %v", err)
	}
	if got, want := listBucketKeys(t, s.bucket), []string{"logs/my-log/tile-extra/0/000"}; !slices.Equal(got, want) {
		t.Fatalf("remaining keys = %v, want %v", got, want)
	}
}

func TestBlobBucketPrefixIsolation(t *testing.T) {
	b := memblob.OpenBucket(nil)
	t.Cleanup(func() { _ = b.Close() })
	a := newBlobStore(b, "log-a")
	other := newBlobStore(b, "log-b")

	if err := a.setObject(t.Context(), "checkpoint", []byte("a"), ckptContType, ckptCacheControl); err != nil {
		t.Fatalf("setObject a: %v", err)
	}
	if err := other.setObject(t.Context(), "checkpoint", []byte("b"), ckptContType, ckptCacheControl); err != nil {
		t.Fatalf("setObject b: %v", err)
	}
	got, err := other.getObject(t.Context(), "checkpoint")
	if err != nil {
		t.Fatalf("getObject b: %v", err)
	}
	if !bytes.Equal(got, []byte("b")) {
		t.Fatalf("getObject b = %q, want %q", got, "b")
	}
}

func TestIsNotFoundNil(t *testing.T) {
	if isNotFound(nil) {
		t.Fatal("isNotFound(nil) = true, want false")
	}
}

func TestIsNotFoundGCSBucketNotExist(t *testing.T) {
	if isNotFound(fmt.Errorf("wrapped: %w", gcs.ErrBucketNotExist)) {
		t.Fatal("isNotFound(ErrBucketNotExist) = true, want false")
	}
}

func TestIsNotFoundRawGRPCNotFound(t *testing.T) {
	if isNotFound(status.Error(codes.NotFound, "bucket missing")) {
		t.Fatal("isNotFound(raw gRPC NotFound) = true, want false")
	}
}

func TestIsNotFoundGCSObjectNotExistWrappingGRPC(t *testing.T) {
	err := fmt.Errorf("%w: %w", gcs.ErrObjectNotExist, status.Error(codes.NotFound, "object missing"))
	if !isNotFound(err) {
		t.Fatal("isNotFound(ErrObjectNotExist wrapping gRPC NotFound) = false, want true")
	}
}

func TestIsNotFoundDNSError(t *testing.T) {
	err := &net.DNSError{Err: "no such host", Name: "missing.example", IsNotFound: true}
	if isNotFound(err) {
		t.Fatal("isNotFound(DNSError) = true, want false")
	}
}
