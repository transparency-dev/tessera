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

// fsck is a command-line tool for checking the integrity of a tlog-tiles based log.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"log/slog"

	f_note "github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/client"
	"github.com/transparency-dev/tessera/cmd/fsck/internal/tui"
	"github.com/transparency-dev/tessera/fsck"
	"golang.org/x/mod/sumdb/note"
	"golang.org/x/time/rate"
)

var (
	storageURL  = flag.String("storage_url", "", "Base tlog-tiles URL")
	bearerToken = flag.String("bearer_token", "", "The bearer token for authorizing HTTP requests to the storage URL, if needed")
	N           = flag.Uint("N", 1, "The number of workers to use when fetching/comparing resources")
	origin      = flag.String("origin", "", "Origin of the log to check, if unset, will use the name of the provided public key")
	pubKey      = flag.String("public_key", "", "Path to a file containing the log's public key")
	qps         = flag.Float64("qps", 0, "Max QPS to send to the target log. Set to zero for unlimited")
	ui          = flag.Bool("ui", true, "Set to true to use a TUI to display progress, or false for logging")
	slogLevel   = flag.Int("slog_level", 0, "The cut-off threshold for structured logging. Default is 0 (INFO). See https://pkg.go.dev/log/slog#Level for other levels.")
)

func main() {
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(*slogLevel)})))
	ctx, cancel := context.WithCancel(context.Background())
	logURL, err := url.Parse(*storageURL)
	if err != nil {
		slog.ErrorContext(ctx, "Invalid --storage_url", slog.String("param", *storageURL), slog.Any("error", err))
		os.Exit(1)
	}
	var src fsck.Fetcher

	if logURL.Scheme == "file" {
		src = &client.FileFetcher{
			Root: logURL.Path,
		}
	} else {
		httpSrc, err := client.NewHTTPFetcher(logURL, nil)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to create HTTP fetcher", slog.Any("error", err))
			os.Exit(1)
		}
		if *bearerToken != "" {
			httpSrc.SetAuthorizationHeader(fmt.Sprintf("Bearer %s", *bearerToken))
		}
		src = httpSrc
	}
	if *qps > 0 {
		src = &rateLimitedSrc{
			rl:       rate.NewLimiter(rate.Limit(*qps), 10),
			delegate: src,
		}
	}
	v := verifierFromFlags(ctx)
	if *origin == "" {
		*origin = v.Name()
	}
	f := fsck.New(*origin, v, src, defaultMerkleLeafHasher, fsck.Opts{N: *N})

	// checkResult is a channel to receive the result of the fsck check.
	// It is used to signal the main goroutine when the check is complete.
	checkResult := make(chan error, 1)
	go func() {
		err := f.Check(ctx)

		// Only log the error if we're using the TUI, otherwise it will be double logged in headless mode.
		if err != nil && *ui {
			slog.ErrorContext(ctx, "fsck failed", slog.Any("error", err))
		}
		slog.DebugContext(ctx, "Completed ranges", slog.Any("status", f.Status()))

		checkResult <- err
		close(checkResult)
		cancel() // We're done, so we can exit.
	}()

	if *ui {
		if err := tui.RunApp(ctx, f); err != nil {
			slog.ErrorContext(ctx, "App exited", slog.Any("error", err))
		}
		// User may have exited the UI, cancel the context to signal to the async fsck process too.
		cancel()
	} else {
		for {
			select {
			case err := <-checkResult:
				if err != nil {
					slog.ErrorContext(ctx, "fsck failed", slog.Any("error", err))
					os.Exit(1)
				}
				return
			case <-time.After(time.Second):
				slog.DebugContext(ctx, "Ranges", slog.Any("status", f.Status()))
			}
		}
	}
}

// defaultMerkleLeafHasher parses a C2SP tlog-tile bundle and returns the Merkle leaf hashes of each entry it contains.
func defaultMerkleLeafHasher(bundle []byte) ([][]byte, error) {
	eb := &api.EntryBundle{}
	if err := eb.UnmarshalText(bundle); err != nil {
		return nil, fmt.Errorf("unmarshal: %v", err)
	}
	r := make([][]byte, 0, len(eb.Entries))
	for _, e := range eb.Entries {
		h := rfc6962.DefaultHasher.HashLeaf(e)
		r = append(r, h[:])
	}
	return r, nil
}

func verifierFromFlags(ctx context.Context) note.Verifier {
	if *pubKey == "" {
		slog.ErrorContext(ctx, "Must provide the --public_key flag")
		os.Exit(1)
	}
	b, err := os.ReadFile(*pubKey)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to read verifier from", slog.String("pubkey", *pubKey), slog.Any("error", err))
		os.Exit(1)
	}
	v, err := f_note.NewVerifier(strings.TrimSpace(string(b)))
	if err != nil {
		slog.ErrorContext(ctx, "Invalid verifier in", slog.String("pubkey", *pubKey), slog.Any("error", err))
		os.Exit(1)
	}
	return v
}

type rateLimitedSrc struct {
	rl       *rate.Limiter
	delegate fsck.Fetcher
}

func (r *rateLimitedSrc) ReadCheckpoint(ctx context.Context) ([]byte, error) {
	if err := r.rl.Wait(ctx); err != nil {
		return nil, err
	}
	return r.delegate.ReadCheckpoint(ctx)
}

func (r *rateLimitedSrc) ReadTile(ctx context.Context, l, i uint64, p uint8) ([]byte, error) {
	if err := r.rl.Wait(ctx); err != nil {
		return nil, err
	}
	return r.delegate.ReadTile(ctx, l, i, p)
}

func (r *rateLimitedSrc) ReadEntryBundle(ctx context.Context, i uint64, p uint8) ([]byte, error) {
	if err := r.rl.Wait(ctx); err != nil {
		return nil, err
	}
	return r.delegate.ReadEntryBundle(ctx, i, p)
}
