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

package badger

import (
	"context"
	"crypto/sha256"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"log/slog"

	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/testonly"
)

type testLookup struct {
	entryHash    []byte
	wantNotFound bool
}

func TestAntispamStorage(t *testing.T) {

	for _, test := range []struct {
		name          string
		opts          AntispamOpts
		logEntries    [][]byte
		lookupEntries []testLookup
	}{
		{
			name: "roundtrip",
			logEntries: [][]byte{
				[]byte("one"),
				[]byte("two"),
				[]byte("three"),
			},
			lookupEntries: []testLookup{
				{
					entryHash: testIDHash([]byte("one")),
				}, {
					entryHash: testIDHash([]byte("two")),
				}, {
					entryHash: testIDHash([]byte("three")),
				}, {
					entryHash:    testIDHash([]byte("nowhere to be found")),
					wantNotFound: true,
				},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			as, err := NewAntispam(t.Context(), t.TempDir(), test.opts)
			if err != nil {
				t.Fatalf("NewAntispam: %v", err)
			}

			fl, shutdown := testonly.NewTestLog(t, tessera.NewAppendOptions().WithCheckpointInterval(time.Second))
			defer func() {
				if err := shutdown(t.Context()); err != nil {
					t.Logf("shutdown: %v", err)
				}
			}()

			f := as.Follower(testBundleHasher)

			go f.Follow(t.Context(), fl.LogReader)

			entryIndex := make(map[string]uint64)
			a := tessera.NewPublicationAwaiter(t.Context(), fl.LogReader.ReadCheckpoint, 100*time.Millisecond)
			for i, e := range test.logEntries {
				entry := tessera.NewEntry(e)
				f := fl.Appender.Add(t.Context(), entry)
				idx, _, err := a.Await(t.Context(), f)
				if err != nil {
					t.Fatalf("Await(%d): %v", i, err)
				}
				slog.InfoContext(context.Background(), "integrated entry", slog.Int("i", i), slog.String("identity", fmt.Sprintf("%x", entry.Identity())))
				entryIndex[string(testIDHash(e))] = idx.Index
			}

			for {
				time.Sleep(time.Second)
				pos, err := f.EntriesProcessed(t.Context())
				if err != nil {
					t.Logf("EntriesProcessed: %v", err)
					continue
				}
				sz, err := fl.LogReader.IntegratedSize(t.Context())
				if err != nil {
					t.Logf("IntegratedSize: %v", err)
					continue
				}
				slog.InfoContext(context.Background(), "Wait for follower () to catch up with tree", slog.Uint64("pos", pos), slog.Uint64("sz", sz))
				if pos >= sz {
					break
				}
			}

			for _, e := range test.lookupEntries {
				gotIndex, err := as.index(t.Context(), e.entryHash)
				if err != nil {
					t.Errorf("error looking up hash %x: %v", e.entryHash, err)
				}
				wantIndex := entryIndex[string(e.entryHash)]
				if gotIndex == nil {
					if !e.wantNotFound {
						t.Errorf("no index for hash %x, but expected index %d", e.entryHash, wantIndex)
					}
					continue
				}
				if *gotIndex != wantIndex {
					t.Errorf("got index %d, want %d from looking up hash %x", gotIndex, wantIndex, e.entryHash)
				}
			}
		})
	}
}

func TestAntispamPushbackRecovers(t *testing.T) {
	for _, test := range []struct {
		name       string
		opts       AntispamOpts
		logEntries [][]byte
	}{
		{
			name: "pushback",
			opts: AntispamOpts{
				PushbackThreshold: 1,
			},
			logEntries: [][]byte{
				[]byte("one"),
				[]byte("two"),
				[]byte("three"),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			as, err := NewAntispam(t.Context(), t.TempDir(), test.opts)
			if err != nil {
				t.Fatalf("NewAntispam: %v", err)
			}

			fl, shutdown := testonly.NewTestLog(t, tessera.NewAppendOptions().WithCheckpointInterval(time.Second))
			defer func() {
				if err := shutdown(t.Context()); err != nil {
					t.Logf("shutdown: %v", err)
				}
			}()

			f := as.Follower(testBundleHasher)

			entryIndex := make(map[string]uint64)
			a := tessera.NewPublicationAwaiter(t.Context(), fl.LogReader.ReadCheckpoint, 100*time.Millisecond)
			for i, e := range test.logEntries {
				entry := tessera.NewEntry(e)
				f := fl.Appender.Add(t.Context(), entry)
				idx, _, err := a.Await(t.Context(), f)
				if err != nil {
					t.Fatalf("Await(%d): %v", i, err)
				}
				slog.InfoContext(context.Background(), "integrated entry", slog.Int("i", i), slog.String("identity", fmt.Sprintf("%x", entry.Identity())))
				entryIndex[string(testIDHash(e))] = idx.Index
			}

			// Wait for entries te be integrated before we start the follower, so we know we'll hit the pushback condition
			go f.Follow(t.Context(), fl.LogReader)

			for {
				time.Sleep(time.Second)
				pos, err := f.EntriesProcessed(t.Context())
				if err != nil {
					t.Logf("EntriesProcessed: %v", err)
					continue
				}
				sz, err := fl.LogReader.IntegratedSize(t.Context())
				if err != nil {
					t.Logf("IntegratedSize: %v", err)
					continue
				}
				slog.InfoContext(context.Background(), "Wait for follower () to catch up with tree", slog.Uint64("pos", pos), slog.Uint64("sz", sz))
				if pos >= sz {
					break
				}
			}

			// Ensure that the follower gets itself _out_ of pushback mode once it's caught up.
			// We'll give the follower some time to do its thing and notice.
			// It runs onces a second, so this should be plenty of time.
			for i := range 5 {
				time.Sleep(time.Second)
				if !as.pushBack.Load() {
					t.Logf("Antispam caught up and out of pushback in %ds", i)
					return
				}
			}
			t.Fatalf("pushBack remains true after 5 seconds despite being caught up!")
		})
	}
}

// TestAntispamFollowerErrorBeforeStream checks that the follower copes with an error before it has
// started streaming entries: it must not panic, must retry once per tick rather than spin, and must
// return once its context is cancelled.
func TestAntispamFollowerErrorBeforeStream(t *testing.T) {
	as, err := NewAntispam(t.Context(), t.TempDir(), AntispamOpts{})
	if err != nil {
		t.Fatalf("NewAntispam: %v", err)
	}

	fl, shutdown := testonly.NewTestLog(t, tessera.NewAppendOptions().WithCheckpointInterval(time.Second))
	defer func() {
		if err := shutdown(t.Context()); err != nil {
			t.Logf("shutdown: %v", err)
		}
	}()

	f := as.Follower(testBundleHasher)

	mockLR := &failingLogReader{
		LogReader: fl.LogReader,
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.Follow(ctx, mockLR)
	}()

	// Wait for the ticker (1s) and some execution time.
	time.Sleep(1500 * time.Millisecond)

	cancel()
	// The follower should try once per tick, not spin on the error, and return once its context is done.
	elapsed := time.Since(start)
	if got, want := mockLR.calls.Load(), int64(elapsed/time.Second)+1; got > want {
		t.Errorf("IntegratedSize called %d times in %v, want at most %d", got, elapsed, want)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Follow still running 5s after its context was cancelled")
	}
}

// TestAntispamClose checks that Close releases the database, so it can be opened again in the
// same process, and stops the antispam's goroutines and Badger's.
func TestAntispamClose(t *testing.T) {
	dir := t.TempDir()
	before := goroutines()
	for i := range 3 {
		as, err := NewAntispam(t.Context(), dir, AntispamOpts{CompactionInterval: time.Millisecond})
		if err != nil {
			t.Fatalf("NewAntispam, opening %d: %v", i+1, err)
		}
		time.Sleep(10 * time.Millisecond) // let compaction run
		if err := as.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		got := antispamGoroutines(before)
		if got == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d antispam and Badger goroutines running after Close, want 0", got)
		}
	}
}

// antispamGoroutines returns the number of goroutines started since before was taken that
// NewAntispam started, or that are running in Badger and its cache.
func antispamGoroutines(before map[string]string) int {
	n := 0
	for id, stack := range goroutines() {
		if _, ok := before[id]; !ok && (strings.Contains(stack, "github.com/dgraph-io/") || strings.Contains(stack, "storage/posix/antispam.NewAntispam")) {
			n++
		}
	}
	return n
}

// goroutines returns the stack of each running goroutine, by goroutine ID. A new goroutine never
// gets an ID that was used before, so one whose ID isn't in an earlier result started after it.
func goroutines() map[string]string {
	buf := make([]byte, 1<<20)
	for {
		if n := runtime.Stack(buf, true); n < len(buf) {
			stacks := map[string]string{}
			for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
				stacks[strings.Fields(stack)[1]] = stack // "goroutine <ID> [<state>]:"
			}
			return stacks
		}
		buf = make([]byte, 2*len(buf))
	}
}

type failingLogReader struct {
	tessera.LogReader
	calls atomic.Int64
}

func (f *failingLogReader) IntegratedSize(ctx context.Context) (uint64, error) {
	f.calls.Add(1)
	return 0, fmt.Errorf("injected error")
}

func testIDHash(d []byte) []byte {
	r := sha256.Sum256(d)
	return r[:]
}

func testBundleHasher(b []byte) ([][]byte, error) {
	bun := &api.EntryBundle{}
	err := bun.UnmarshalText(b)
	if err != nil {
		return nil, err
	}
	r := make([][]byte, len(bun.Entries))
	for i, e := range bun.Entries {
		r[i] = testIDHash(e)
	}
	return r, err
}
