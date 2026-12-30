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
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	gcs "cloud.google.com/go/storage"
	"gocloud.dev/blob/gcsblob"
	"google.golang.org/api/option"
)

const testGCSBucket = "test-bucket"

func newFakeGCSStore(t *testing.T, prefix string, h http.HandlerFunc) *blobStore {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	c, err := gcs.NewClient(t.Context(),
		option.WithoutAuthentication(),
		option.WithEndpoint(srv.URL+"/storage/v1/"),
		option.WithHTTPClient(srv.Client()),
		gcs.WithJSONReads(),
	)
	if err != nil {
		t.Fatalf("gcs.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	bkt, err := gcsblob.OpenBucket(t.Context(), nil, testGCSBucket, &gcsblob.Options{Client: c})
	if err != nil {
		t.Fatalf("gcsblob.OpenBucket: %v", err)
	}
	t.Cleanup(func() { _ = bkt.Close() })
	return newBlobStore(bkt, prefix)
}

func gcsObjectFromPath(r *http.Request) string {
	p := strings.TrimPrefix(r.URL.EscapedPath(), "/download")
	p = strings.TrimPrefix(p, "/storage/v1/b/"+testGCSBucket+"/o/")
	obj, _ := url.PathUnescape(p)
	return obj
}

func TestGCSGetObjectNotFound(t *testing.T) {
	s := newFakeGCSStore(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `{"error":{"code":404,"message":"No such object"}}`)
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want os.ErrNotExist", err)
	}
}

func TestGCSGetObjectForbiddenNotMissing(t *testing.T) {
	s := newFakeGCSStore(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"error":{"code":403,"message":"forbidden"}}`)
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestGCSGetObjectPreconditionFailedNotMissing(t *testing.T) {
	s := newFakeGCSStore(t, "", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = fmt.Fprint(w, `{"error":{"code":412,"message":"conditionNotMet"}}`)
	})
	_, err := s.getObject(t.Context(), "tile/0/000")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want non-nil error not wrapping os.ErrNotExist", err)
	}
}

func TestGCSSetObjectIfNoneMatchSendsCondition(t *testing.T) {
	var mu sync.Mutex
	var gotIfGenMatch string
	s := newFakeGCSStore(t, "", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotIfGenMatch = r.URL.Query().Get("ifGenerationMatch")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"bucket":%q,"name":"tile/0/000","generation":"1"}`, testGCSBucket)
	})
	if err := s.setObjectIfNoneMatch(t.Context(), "tile/0/000", []byte("tile"), logContType, logCacheControl); err != nil {
		t.Fatalf("setObjectIfNoneMatch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotIfGenMatch != "0" {
		t.Fatalf("ifGenerationMatch = %q, want 0", gotIfGenMatch)
	}
}

func TestGCSSetObjectIfNoneMatchIdempotentRecoveryWithPrefix(t *testing.T) {
	const (
		prefix  = "some/prefix"
		objName = "tile/0/000"
		wantObj = prefix + "/" + objName
	)
	data := []byte("tile-bytes")
	var mu sync.Mutex
	var gotReadObj string
	s := newFakeGCSStore(t, prefix, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = fmt.Fprint(w, `{"error":{"code":412,"message":"conditionNotMet"}}`)
		case http.MethodGet:
			obj := gcsObjectFromPath(r)
			mu.Lock()
			gotReadObj = obj
			mu.Unlock()
			if obj != wantObj {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprint(w, `{"error":{"code":404,"message":"No such object"}}`)
				return
			}
			w.Header().Set("Content-Type", logContType)
			w.Header().Set("X-Goog-Generation", "1")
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
	if gotReadObj != wantObj {
		t.Fatalf("recovery GET object = %q, want %q", gotReadObj, wantObj)
	}
}

func TestGCSSetObjectIfNoneMatchDifferingBytesFails(t *testing.T) {
	s := newFakeGCSStore(t, "", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = fmt.Fprint(w, `{"error":{"code":412,"message":"conditionNotMet"}}`)
		case http.MethodGet:
			w.Header().Set("X-Goog-Generation", "1")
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

func TestGCSDeleteObjectsWithPrefixIgnoresNotFoundAndReportsForbidden(t *testing.T) {
	var mu sync.Mutex
	var gotPrefix string
	var deleted []string
	s := newFakeGCSStore(t, "logs/a", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			mu.Lock()
			gotPrefix = r.URL.Query().Get("prefix")
			mu.Unlock()
			_, _ = fmt.Fprint(w, `{"items":[{"name":"logs/a/tile/0/000.p/1","updated":"2026-01-01T00:00:00Z"},{"name":"logs/a/tile/0/000.p/2","updated":"2026-01-01T00:00:00Z"},{"name":"logs/a/tile/0/000.p/3","updated":"2026-01-01T00:00:00Z"}]}`)
		case http.MethodDelete:
			obj := gcsObjectFromPath(r)
			switch obj {
			case "logs/a/tile/0/000.p/1":
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprint(w, `{"error":{"code":404,"message":"No such object"}}`)
			case "logs/a/tile/0/000.p/2":
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprint(w, `{"error":{"code":403,"message":"forbidden"}}`)
			default:
				mu.Lock()
				deleted = append(deleted, obj)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			}
		default:
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	})
	err := s.deleteObjectsWithPrefix(t.Context(), "tile/0/000.p/")
	if err == nil {
		t.Fatal("deleteObjectsWithPrefix succeeded despite 403, want error")
	}
	if errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, should not wrap os.ErrNotExist", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := "logs/a/tile/0/000.p/"; gotPrefix != want {
		t.Errorf("list prefix = %q, want %q", gotPrefix, want)
	}
	if want := []string{"logs/a/tile/0/000.p/3"}; !slices.Equal(deleted, want) {
		t.Errorf("deleted = %v, want %v", deleted, want)
	}
}
