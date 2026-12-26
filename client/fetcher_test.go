package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"

	"github.com/transparency-dev/tessera/api/layout"
)

func TestFileFetcherContextCancellation(t *testing.T) {
	d := t.TempDir()

	f := FileFetcher{
		Root: d,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	_, err := f.ReadCheckpoint(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("ReadCheckpoint: got error %v, want %v", err, context.Canceled)
	}

	_, err = f.ReadTile(ctx, 0, 0, 255)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("ReadTile: got error %v, want %v", err, context.Canceled)
	}

	_, err = f.ReadEntryBundle(ctx, 0, 255)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("ReadEntryBundle: got error %v, want %v", err, context.Canceled)
	}
}

// TestHTTPFetcherReleasesConnections checks that HTTPFetcher releases the
// connection after every response, so the next request can reuse it. A
// response body that is never closed keeps its connection, and the transport's
// goroutines, for as long as the request's context lives.
func TestHTTPFetcherReleasesConnections(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var conns atomic.Int64
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = fmt.Fprint(w, "body")
			}))
			srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
				if s == http.StateNew {
					conns.Add(1)
				}
			}
			srv.Start()
			defer srv.Close()
			u, err := url.Parse(srv.URL + "/")
			if err != nil {
				t.Fatal(err)
			}
			f, err := NewHTTPFetcher(u, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			for range 10 {
				_, _ = f.ReadCheckpoint(t.Context())
			}
			if n := conns.Load(); n != 1 {
				t.Errorf("10 sequential requests answered %d used %d connections, want 1", status, n)
			}
		})
	}
}

// TestHTTPFetcherMissingPartial checks that HTTPFetcher falls back to the full
// tile or entry bundle when a log has deleted the partial one, whether the
// server answers 404, or 403 as S3 does if the reader can't list the bucket.
// For anything else, a 403 is an error which mustn't look like a missing
// resource.
func TestHTTPFetcherMissingPartial(t *testing.T) {
	for _, test := range []struct {
		status       int // the server's answer for a missing resource
		wantNotExist bool
	}{
		{status: http.StatusNotFound, wantNotExist: true},
		{status: http.StatusForbidden, wantNotExist: false},
	} {
		t.Run(http.StatusText(test.status), func(t *testing.T) {
			// Only the full tile and entry bundle at index 0 exist.
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/" + layout.TilePath(0, 0, 0), "/" + layout.EntriesPath(0, 0):
					_, _ = fmt.Fprint(w, "full")
				default:
					w.WriteHeader(test.status)
				}
			}))
			defer srv.Close()
			u, err := url.Parse(srv.URL + "/")
			if err != nil {
				t.Fatal(err)
			}
			f, err := NewHTTPFetcher(u, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			wantMissing := func(what string, err error) {
				t.Helper()
				if err == nil || errors.Is(err, os.ErrNotExist) != test.wantNotExist {
					t.Errorf("%s: got error %v, want an error with os.ErrNotExist: %t", what, err, test.wantNotExist)
				}
			}

			if got, err := f.ReadTile(t.Context(), 0, 0, 1); err != nil || string(got) != "full" {
				t.Errorf("ReadTile of a deleted partial: got %q, %v, want the full tile", got, err)
			}
			if got, err := f.ReadEntryBundle(t.Context(), 0, 1); err != nil || string(got) != "full" {
				t.Errorf("ReadEntryBundle of a deleted partial: got %q, %v, want the full bundle", got, err)
			}
			for _, p := range []uint8{0, 1} {
				_, err := f.ReadTile(t.Context(), 0, 1, p)
				wantMissing(fmt.Sprintf("ReadTile(0, 1, %d)", p), err)
				_, err = f.ReadEntryBundle(t.Context(), 1, p)
				wantMissing(fmt.Sprintf("ReadEntryBundle(1, %d)", p), err)
			}
			_, err = f.ReadCheckpoint(t.Context())
			wantMissing("ReadCheckpoint", err)
		})
	}
}
