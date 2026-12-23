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

// This the tests for a MySQL+S3 AWS Tessera implementation.  It requires a
// MySQL database to successfully run the MySQL tests, otherwise they are
// skipped.  Run tests with `-parallel=1` to avoid concurent tests on the same
// database, and specifically runs of `mustDropTables`.
//
// Sample command to start a local MySQL database using Docker:
// $ docker run --name test-mysql -p 3306:3306 -e MYSQL_ROOT_PASSWORD=root -e MYSQL_DATABASE=test_tessera -d mysql
package aws

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"log/slog"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/go-cmp/cmp"
	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/api/layout"
	"github.com/transparency-dev/tessera/ctonly"
	"github.com/transparency-dev/tessera/fsck"
	storage "github.com/transparency-dev/tessera/storage/internal"
	"golang.org/x/mod/sumdb/note"
)

var (
	mySQLURI            = flag.String("mysql_uri", "root:root@tcp(localhost:3306)/test_tessera", "Connection string for a MySQL database")
	isMySQLTestOptional = flag.Bool("is_mysql_test_optional", true, "Boolean value to control whether the MySQL test is optional")
)

// TestMain inits flags and runs tests.
func TestMain(m *testing.M) {
	// m.Run() will parse flags
	os.Exit(m.Run())
}

// canSkipMySQLTest checks if the test MySQL db is available and, if not, if the test can be skipped.
//
// Use this method before every MySQL test, and if it returns true, skip the test.
//
// If is_mysql_test_optional is set to true and MySQL database cannot be opened or pinged,
// the test will fail immediately. Otherwise, the test will be skipped if the test is optional
// and the database is not available.
func canSkipMySQLTest(t *testing.T, ctx context.Context) bool {
	t.Helper()

	db, err := sql.Open("mysql", *mySQLURI)
	if err != nil {
		if *isMySQLTestOptional {
			return true
		}
		t.Fatalf("failed to open MySQL test db: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("failed to close MySQL database: %v", err)
		}
	}()
	if err := db.PingContext(ctx); err != nil {
		if *isMySQLTestOptional {
			return true
		}
		t.Fatalf("failed to ping MySQL test db: %v", err)
	}
	return false
}

// mustDropTables drops the `Seq`, `SeqCoord` and `IntCoord` tables.
// Call this function before every MySQL test.
func mustDropTables(t *testing.T, ctx context.Context) {
	t.Helper()

	db, err := sql.Open("mysql", *mySQLURI)
	if err != nil {
		t.Fatalf("failed to connect to db: %v", *mySQLURI)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("failed to close db: %v", err)
		}
	}()

	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS `Seq`, `SeqCoord`, `IntCoord`, `PubCoord`, `GCCoord`, `Tessera`"); err != nil {
		t.Fatalf("failed to drop all tables: %v", err)
	}
}

func TestMySQLSequencerAssignEntries(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	seq, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0)
	if err != nil {
		t.Fatalf("newMySQLSequencer: %v", err)
	}

	want := uint64(0)
	for chunks := range 10 {
		entries := []*tessera.Entry{}
		for i := range 10 + chunks {
			entries = append(entries, tessera.NewEntry(fmt.Appendf(nil, "item %d/%d", chunks, i)))
		}
		if err := seq.assignEntries(ctx, entries); err != nil {
			t.Fatalf("assignEntries: %v", err)
		}
		for i, e := range entries {
			if got := *e.Index(); got != want {
				t.Errorf("Chunk %d entry %d got seq %d, want %d", chunks, i, got, want)
			}
			want++
		}
	}
}

// TestMySQLSequencerIdleConnections checks that a sequencer created without a
// maxIdleConns setting keeps connections for reuse, rather than closing each one
// after use and opening a new one for the next query, and that a negative
// maxIdleConns keeps none.
func TestMySQLSequencerIdleConnections(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	mustDropTables(t, ctx)

	for _, test := range []struct {
		desc         string
		maxIdleConns int
		wantClosed   int64
	}{
		{desc: "unset keeps idle connections", maxIdleConns: 0, wantClosed: 0},
		{desc: "negative keeps none", maxIdleConns: -1, wantClosed: 10},
	} {
		t.Run(test.desc, func(t *testing.T) {
			seq, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, test.maxIdleConns)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			before := seq.dbPool.Stats().MaxIdleClosed
			for range 10 {
				var one int
				if err := seq.dbPool.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
					t.Fatalf("query: %v", err)
				}
			}
			if closed := seq.dbPool.Stats().MaxIdleClosed - before; closed != test.wantClosed {
				t.Errorf("%d of 10 sequential queries closed their connection, want %d", closed, test.wantClosed)
			}
		})
	}
}

// TestMySQLSequencerClosesPoolOnFailure checks that newMySQLSequencer closes the pool it opened
// when it fails, as there is then nothing the caller could close.
func TestMySQLSequencerClosesPoolOnFailure(t *testing.T) {
	ctx := t.Context()
	t.Run("unreachable", func(t *testing.T) {
		before := goroutines()
		for range 3 {
			if _, err := newMySQLSequencer(ctx, "root:root@tcp(127.0.0.1:1)/tessera", 1000, 0, 0); err == nil {
				t.Fatal("newMySQLSequencer succeeded with nothing listening")
			}
		}
		if got := waitForOpenPools(before); got != 0 {
			t.Errorf("%d pools left open after 3 failures, want 0", got)
		}
	})
	t.Run("incompatible schema", func(t *testing.T) {
		if canSkipMySQLTest(t, ctx) {
			t.Skip("MySQL not available, skipping test")
		}
		mustDropTables(t, ctx)
		seq, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0)
		if err != nil {
			t.Fatalf("newMySQLSequencer: %v", err)
		}
		setVersion := func(v uint64) {
			if _, err := seq.dbPool.ExecContext(context.Background(), "UPDATE Tessera SET compatibilityVersion = ? WHERE id = 0", v); err != nil {
				t.Fatalf("set compatibilityVersion: %v", err)
			}
		}
		setVersion(SchemaCompatibilityVersion + 1)
		t.Cleanup(func() {
			setVersion(SchemaCompatibilityVersion)
			_ = seq.close()
		})
		before := goroutines()
		for range 3 {
			if _, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0); err == nil {
				t.Fatal("newMySQLSequencer succeeded with an incompatible schema")
			}
		}
		if got := waitForOpenPools(before); got != 0 {
			t.Errorf("%d pools left open after 3 failures, want 0", got)
		}
	})
}

// TestAppenderClosesSequencer checks that an appender closes its sequencer's pool once its
// context is done, and when newAppender fails.
func TestAppenderClosesSequencer(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	mustDropTables(t, ctx)
	sk, _ := mustGenerateKeys(t)

	for _, test := range []struct {
		desc     string
		interval time.Duration
		wantErr  bool
	}{
		{desc: "when its context is done", interval: time.Second},
		{desc: "when newAppender fails", interval: minCheckpointInterval / 2, wantErr: true},
	} {
		t.Run(test.desc, func(t *testing.T) {
			seq, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			actx, cancel := context.WithCancel(ctx)
			defer cancel()
			opts := tessera.NewAppendOptions().WithCheckpointInterval(test.interval).WithCheckpointSigner(sk)
			_, _, err = (&Storage{}).newAppender(actx, newMemObjStore(), seq, opts)
			if gotErr := err != nil; gotErr != test.wantErr {
				t.Fatalf("newAppender: %v, want error %v", err, test.wantErr)
			}
			if !test.wantErr {
				if err := seq.dbPool.PingContext(ctx); err != nil {
					t.Fatalf("Ping before the context is done: %v", err)
				}
				cancel()
			}
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				err := seq.dbPool.PingContext(ctx)
				if err != nil && strings.Contains(err.Error(), "database is closed") {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the sequencer's pool is still open: Ping returns %v", err)
				}
			}
		})
	}
}

// openPools returns the number of database/sql pools opened since before was taken that are still
// open: each runs a connectionOpener goroutine.
func openPools(before map[string]string) int {
	n := 0
	for id, stack := range goroutines() {
		if _, ok := before[id]; !ok && strings.Contains(stack, "database/sql.(*DB).connectionOpener(") {
			n++
		}
	}
	return n
}

// waitForOpenPools waits up to 5 seconds for the pools opened since before was taken to close, and
// returns the number still open.
func waitForOpenPools(before map[string]string) int {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if got := openPools(before); got == 0 || time.Now().After(deadline) {
			return got
		}
	}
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

func TestMySQLSequencerPushback(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	for _, test := range []struct {
		name           string
		threshold      uint64
		initialEntries int
		wantPushback   bool
	}{
		{
			name:           "no pushback: num < threshold",
			threshold:      10,
			initialEntries: 5,
		},
		{
			name:           "no pushback: num = threshold",
			threshold:      10,
			initialEntries: 10,
		},
		{
			name:           "pushback: initial > threshold",
			threshold:      10,
			initialEntries: 15,
			wantPushback:   true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mustDropTables(t, ctx)

			seq, err := newMySQLSequencer(ctx, *mySQLURI, test.threshold, 0, 0)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			// Set up the test scenario with the configured number of initial outstanding entries
			entries := []*tessera.Entry{}
			for i := range test.initialEntries {
				entries = append(entries, tessera.NewEntry(fmt.Appendf(nil, "initial item %d", i)))
			}
			if err := seq.assignEntries(ctx, entries); err != nil {
				t.Fatalf("initial assignEntries: %v", err)
			}

			// Now perform the test with a single additional entry to check for pushback
			entries = []*tessera.Entry{tessera.NewEntry([]byte("additional"))}
			err = seq.assignEntries(ctx, entries)
			if gotPushback := errors.Is(err, tessera.ErrPushback); gotPushback != test.wantPushback {
				t.Fatalf("assignEntries: got pushback %t (%v), want pushback: %t", gotPushback, err, test.wantPushback)
			} else if !gotPushback && err != nil {
				t.Fatalf("assignEntries: %v", err)
			}
		})
	}
}

func TestMySQLSequencerRoundTrip(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	s, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0)
	if err != nil {
		t.Fatalf("newMySQLSequencer: %v", err)
	}

	seq := 0
	wantEntries := []storage.SequencedEntry{}
	for chunks := range 10 {
		entries := []*tessera.Entry{}
		for range 10 + chunks {
			e := tessera.NewEntry(fmt.Appendf(nil, "item %d", seq))
			entries = append(entries, e)
			wantEntries = append(wantEntries, storage.SequencedEntry{
				BundleData: e.MarshalBundleData(uint64(seq)),
				LeafHash:   e.LeafHash(),
			})
			seq++
		}
		if err := s.assignEntries(ctx, entries); err != nil {
			t.Fatalf("assignEntries: %v", err)
		}
	}

	seenIdx := uint64(0)
	f := func(_ context.Context, fromSeq uint64, entries []storage.SequencedEntry) ([]byte, error) {
		if fromSeq != seenIdx {
			return nil, fmt.Errorf("f called with fromSeq %d, want %d", fromSeq, seenIdx)
		}
		for i, e := range entries {

			if got, want := e, wantEntries[i]; !reflect.DeepEqual(got, want) {
				return nil, fmt.Errorf("entry %d+%d != %d", fromSeq, i, seenIdx)
			}
			seenIdx++
		}
		return []byte("newroot"), nil
	}

	more, err := s.consumeEntries(ctx, 7, f, false)
	if err != nil {
		t.Errorf("consumeEntries: %v", err)
	}
	if !more {
		t.Errorf("more: false, expected true")
	}
}

func TestAddEntryTooLarge(t *testing.T) {
	// The size check happens before the entry is queued, so no backing infrastructure is needed.
	a := &Appender{}
	ctAdd := tessera.NewCertificateTransparencyAppender(&tessera.Appender{Add: a.Add})

	for _, test := range []struct {
		desc string
		add  func(context.Context) tessera.IndexFuture
	}{
		{
			desc: "standard entry",
			add: func(ctx context.Context) tessera.IndexFuture {
				return a.Add(ctx, tessera.NewEntry(make([]byte, defaultSeqTableMaxBatchByteSize+1)))
			},
		}, {
			desc: "CT entry (Data nil prior to sequencing)",
			add: func(ctx context.Context) tessera.IndexFuture {
				return ctAdd(ctx, &ctonly.Entry{Certificate: make([]byte, defaultSeqTableMaxBatchByteSize)})
			},
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			if _, err := test.add(t.Context())(); !errors.Is(err, tessera.ErrEntryTooLarge) {
				t.Fatalf("Add: got err %v, want error wrapping ErrEntryTooLarge", err)
			}
		})
	}
}

func TestMySQLSequencerAssignEntriesBatchSplitting(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}

	const (
		entrySize = 10 << 10
		// tenEntries is a batch size limit which has room for exactly 10 entries; the per-entry allowance
		// covers the few bytes of suffix and length prefix added to each entry's data, and its leaf hash.
		tenEntries = 10 * (entrySize + 64)
	)

	for _, test := range []struct {
		name         string
		maxBatchSize int
		numEntries   int
		wantRows     int
	}{
		{
			name:         "all entries fit in one row",
			maxBatchSize: 1 << 20,
			numEntries:   50,
			wantRows:     1,
		}, {
			name:         "entries split across rows",
			maxBatchSize: tenEntries,
			numEntries:   200,
			wantRows:     20,
		}, {
			name:         "final row is partially filled",
			maxBatchSize: tenEntries,
			numEntries:   25,
			wantRows:     3,
		}, {
			// Entries larger than the limit must still be stored, in a row of their own.
			name:         "entries larger than limit get a row each",
			maxBatchSize: entrySize / 2,
			numEntries:   5,
			wantRows:     5,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Clean tables in case there's already something in there.
			mustDropTables(t, ctx)

			seq, err := newMySQLSequencer(ctx, *mySQLURI, uint64(test.numEntries+1), 0, 0)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			seq.seqTableMaxBatchByteSize = test.maxBatchSize
			t.Cleanup(func() {
				_ = seq.dbPool.Close()
			})

			var entries []*tessera.Entry
			var wantEntries []storage.SequencedEntry
			for i := range test.numEntries {
				eData := fmt.Appendf(make([]byte, entrySize), "entry-%d", i)
				e := tessera.NewEntry(eData)
				entries = append(entries, e)

				// Use a separate entry so the MarshalBundleData below doesn't set index on our to-be-appended entry above.
				wantEntry := tessera.NewEntry(eData)
				wantEntries = append(wantEntries, storage.SequencedEntry{
					BundleData: wantEntry.MarshalBundleData(uint64(i)),
					LeafHash:   wantEntry.LeafHash(),
				})
			}

			if err := seq.assignEntries(ctx, entries); err != nil {
				t.Fatalf("assignEntries: %v", err)
			}
			for i, e := range entries {
				if got, want := *e.Index(), uint64(i); got != want {
					t.Errorf("entry %d got index %d, want %d", i, got, want)
				}
			}

			var gotRows int
			if err := seq.dbPool.QueryRowContext(ctx, "SELECT COUNT(*) FROM Seq").Scan(&gotRows); err != nil {
				t.Fatalf("Failed to count rows in Seq table: %v", err)
			}
			if gotRows != test.wantRows {
				t.Errorf("got %d rows in Seq table, want %d", gotRows, test.wantRows)
			}
			if got, err := seq.nextIndex(ctx); err != nil {
				t.Fatalf("nextIndex: %v", err)
			} else if want := uint64(test.numEntries); got != want {
				t.Errorf("nextIndex = %d, want %d", got, want)
			}

			// Verify that all entries are present, contiguous, and in order by consuming them.
			var gotEntries []storage.SequencedEntry
			f := func(_ context.Context, fromSeq uint64, batch []storage.SequencedEntry) ([]byte, error) {
				if want := uint64(len(gotEntries)); fromSeq != want {
					return nil, fmt.Errorf("f called with fromSeq %d, want %d", fromSeq, want)
				}
				gotEntries = append(gotEntries, batch...)
				return fmt.Appendf(nil, "root<%d>", len(gotEntries)), nil
			}
			// Consume fewer rows at a time than were written so that reading part of a split batch is covered too.
			for len(gotEntries) < test.numEntries {
				more, err := seq.consumeEntries(ctx, 3, f, false)
				if err != nil {
					t.Fatalf("consumeEntries: %v", err)
				}
				if !more {
					t.Fatalf("consumeEntries: more = false but only seen %d/%d entries", len(gotEntries), test.numEntries)
				}
			}
			if !reflect.DeepEqual(gotEntries, wantEntries) {
				t.Error("consumed entries differ from the entries assigned")
			}

			// Assert there are no more entries to be consumed.
			wantNoEntries := func(_ context.Context, from uint64, _ []storage.SequencedEntry) ([]byte, error) {
				return nil, fmt.Errorf("unexpected call to consume func, should be no remaining entries to consume (from %d)", from)
			}
			if _, err := seq.consumeEntries(ctx, 10, wantNoEntries, false); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func makeTile(t *testing.T, size uint64) *api.HashTile {
	t.Helper()
	r := &api.HashTile{Nodes: make([][]byte, size)}
	for i := uint64(0); i < size; i++ {
		h := sha256.Sum256(fmt.Appendf(nil, "%d", i))
		r.Nodes[i] = h[:]
	}
	return r
}

func TestTileRoundtrip(t *testing.T) {
	ctx := context.Background()
	m := newMemObjStore()
	s := &logResourceStore{objStore: m}

	for _, test := range []struct {
		name     string
		level    uint64
		index    uint64
		logSize  uint64
		tileSize uint64
	}{
		{
			name:     "ok",
			level:    0,
			index:    3 * layout.TileWidth,
			logSize:  3*layout.TileWidth + 20,
			tileSize: 20,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			wantTile := makeTile(t, test.tileSize)
			if err := s.setTile(ctx, test.level, test.index, test.logSize, wantTile); err != nil {
				t.Fatalf("setTile: %v", err)
			}

			expPath := layout.TilePath(test.level, test.index, layout.PartialTileSize(test.level, test.index, test.logSize))
			if _, err := m.getObject(ctx, expPath); err != nil {
				t.Fatalf("want tile at %v but got: %v", expPath, err)
			}

			got, err := s.getTiles(ctx, []storage.TileID{{Level: test.level, Index: test.index}}, test.logSize)
			if err != nil {
				t.Fatalf("getTile: %v", err)
			}
			if !cmp.Equal(got[0], wantTile) {
				t.Fatal("roundtrip returned different data")
			}
		})
	}
}

func makeBundle(t *testing.T, idx uint64, size int) []byte {
	t.Helper()
	r := &bytes.Buffer{}
	if size == 0 {
		size = layout.EntryBundleWidth
	}
	for i := range size {
		e := tessera.NewEntry(fmt.Appendf(nil, "%d:%d", idx, i))
		if _, err := r.Write(e.MarshalBundleData(uint64(i))); err != nil {
			t.Fatalf("MarshalBundleEntry: %v", err)
		}
	}
	return r.Bytes()
}

func TestBundleRoundtrip(t *testing.T) {
	ctx := context.Background()
	m := newMemObjStore()
	s := &logResourceStore{
		objStore:    m,
		entriesPath: layout.EntriesPath,
	}

	for _, test := range []struct {
		name       string
		index      uint64
		p          uint8
		bundleSize int
	}{
		{
			name:       "ok",
			index:      3 * layout.EntryBundleWidth,
			p:          20,
			bundleSize: 20,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			wantBundle := makeBundle(t, 0, test.bundleSize)
			if err := s.setEntryBundle(ctx, test.index, test.p, wantBundle); err != nil {
				t.Fatalf("setEntryBundle: %v", err)
			}

			expPath := layout.EntriesPath(test.index, test.p)
			if _, err := m.getObject(ctx, expPath); err != nil {
				t.Fatalf("want bundle at %v but got: %v", expPath, err)
			}

			got, err := s.getEntryBundle(ctx, test.index, test.p)
			if err != nil {
				t.Fatalf("getEntryBundle: %v", err)
			}
			if !cmp.Equal(got, wantBundle) {
				t.Fatal("roundtrip returned different data")
			}
		})
	}
}

// TestLogReaderNotFound checks that the LogReader reports a missing tile, entry
// bundle or checkpoint as os.ErrNotExist, as the POSIX driver and the client
// fetchers do, and so that reading a partial tile or entry bundle which garbage
// collection has removed falls back to the full one.
func TestLogReaderNotFound(t *testing.T) {
	ctx := t.Context()
	m := newMemObjStore()
	lr := &logResourceStore{objStore: m, entriesPath: layout.EntriesPath}
	full := []byte("full resource")
	for _, p := range []string{layout.TilePath(0, 0, 0), layout.EntriesPath(0, 0)} {
		if err := m.setObject(ctx, p, full, "", ""); err != nil {
			t.Fatalf("setObject(%q): %v", p, err)
		}
	}
	for _, test := range []struct {
		name string
		read func() ([]byte, error)
		want []byte // nil: want os.ErrNotExist
	}{
		{name: "partial tile, full present", read: func() ([]byte, error) { return lr.ReadTile(ctx, 0, 0, 3) }, want: full},
		{name: "partial bundle, full present", read: func() ([]byte, error) { return lr.ReadEntryBundle(ctx, 0, 3) }, want: full},
		{name: "missing tile", read: func() ([]byte, error) { return lr.ReadTile(ctx, 0, 1, 0) }},
		{name: "missing partial tile", read: func() ([]byte, error) { return lr.ReadTile(ctx, 0, 1, 3) }},
		{name: "missing bundle", read: func() ([]byte, error) { return lr.ReadEntryBundle(ctx, 1, 0) }},
		{name: "missing checkpoint", read: func() ([]byte, error) { return lr.ReadCheckpoint(ctx) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.read()
			if test.want == nil {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("got error %v, want os.ErrNotExist", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("got error %v, want %q", err, test.want)
			}
			if !bytes.Equal(got, test.want) {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestPublishTree(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}

	for _, test := range []struct {
		name              string
		publishInterval   time.Duration
		republishInterval time.Duration
		attempts          []time.Duration
		wantUpdates       int
	}{
		{
			name:              "works ok",
			publishInterval:   100 * time.Millisecond,
			republishInterval: 100 * time.Millisecond,
			attempts:          []time.Duration{1 * time.Second},
			wantUpdates:       1,
		}, {
			name:              "too soon, skip update",
			publishInterval:   10 * time.Second,
			republishInterval: 10 * time.Second,
			attempts:          []time.Duration{100 * time.Millisecond},
			wantUpdates:       0,
		}, {
			name:              "too soon, skip update, but recovers",
			publishInterval:   2 * time.Second,
			republishInterval: 2 * time.Second,
			attempts:          []time.Duration{100 * time.Millisecond, 2 * time.Second},
			wantUpdates:       1,
		}, {
			name:              "many attempts, eventually one succeeds",
			publishInterval:   1 * time.Second,
			republishInterval: 1 * time.Second,
			attempts:          []time.Duration{300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond},
			wantUpdates:       1,
		}, {
			name:              "republish needed",
			publishInterval:   1 * time.Second,
			republishInterval: 2 * time.Second,
			attempts:          []time.Duration{1500 * time.Millisecond, 2500 * time.Millisecond},
			wantUpdates:       1,
		}, {
			name:              "publish: no growth; republish: disabled",
			publishInterval:   100 * time.Millisecond,
			republishInterval: 0,
			attempts:          []time.Duration{100 * time.Millisecond, 100 * time.Millisecond},
			wantUpdates:       0,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Clean tables in case there's already something in there.
			mustDropTables(t, ctx)

			s, err := newMySQLSequencer(ctx, *mySQLURI, 1000, 0, 0)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			m := newMemObjStore()
			storage := &Appender{
				logStore: &logResourceStore{
					objStore:    m,
					entriesPath: layout.EntriesPath,
				},
				sequencer: s,
				newCP: func(_ context.Context, size uint64, hash []byte) ([]byte, error) {
					return fmt.Appendf(nil, "%d/%x,", size, hash), nil
				},
			}
			// Call init so we've got a zero-sized checkpoint to work with.
			if err := storage.init(ctx); err != nil {
				t.Fatalf("storage.init: %v", err)
			}
			pubAt := time.Now() // Good approximation of the checkpoint's future publishedAt.
			if _, err := s.publishCheckpoint(ctx, test.publishInterval, test.republishInterval, storage.updateCheckpoint); err != nil {
				t.Fatalf("publishTree: %v", err)
			}
			cpOld := []byte("bananas")
			if err := m.setObject(ctx, layout.CheckpointPath, cpOld, "", ""); err != nil {
				t.Fatalf("setObject(bananas): %v", err)
			}
			updatesSeen := 0
			for _, d := range test.attempts {
				time.Sleep(d)
				nextPubAt, err := s.publishCheckpoint(ctx, test.publishInterval, test.republishInterval, storage.updateCheckpoint)
				notAfter := time.Now().Add(test.publishInterval)
				if err != nil {
					t.Fatalf("publishTree: %v", err)
				}
				if nextPubAt.Before(pubAt.Add(test.publishInterval)) {
					t.Errorf("nextPubAt = %v, want larger than %v", nextPubAt, pubAt.Add(test.publishInterval))
				}
				if nextPubAt.After(notAfter) {
					t.Errorf("nextPubAt = %v, want smaller than %v", nextPubAt, notAfter)
				}
				cpNew, err := m.getObject(ctx, layout.CheckpointPath)
				if err != nil {
					t.Fatalf("getObject: %v", err)
				}
				if !bytes.Equal(cpOld, cpNew) {
					updatesSeen++
					pubAt = time.Now()
					cpOld = cpNew
				}
			}
			if updatesSeen != test.wantUpdates {
				t.Fatalf("Saw %d updates, want %d", updatesSeen, test.wantUpdates)
			}
		})
	}
}

func TestGarbageCollectLimit(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	s, err := newMySQLSequencer(ctx, *mySQLURI, 1, 0, 0)
	if err != nil {
		t.Fatalf("newMySQLSequencer: %v", err)
	}
	defer func() {
		if err := s.dbPool.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	const (
		maxBundles = 10
		// Enough bundles that a few passes are needed, ending part way through a pass.
		numBundles = 3*(maxBundles+1) + 5
	)
	treeSize := uint64(numBundles * layout.EntryBundleWidth)

	m := newMemObjStore()
	entriesPath := layout.EntriesPath
	// Leave a partial entry bundle and partial tile above each bundle.
	for i := range uint64(numBundles) {
		m.mem[entriesPath(i, 0)+".p/1"] = []byte("partial")
		m.mem[layout.TilePath(0, i, 0)+".p/1"] = []byte("partial")
	}

	// Count the entry bundles removed by each call, so we can check that every call stops at exactly the limit.
	var mu sync.Mutex
	var bundles int
	deleteWithPrefix := func(ctx context.Context, prefix string) error {
		if strings.HasPrefix(prefix, "tile/entries/") {
			mu.Lock()
			bundles++
			mu.Unlock()
		}
		return m.deleteObjectsWithPrefix(ctx, prefix)
	}

	passes := 0
	for more := true; more; passes++ {
		var err error
		bundles = 0
		if more, err = s.garbageCollect(ctx, treeSize, maxBundles, deleteWithPrefix, entriesPath); err != nil {
			t.Fatalf("garbageCollect: %v", err)
		}
		if more && bundles != maxBundles {
			t.Errorf("pass %d collected %d bundles, want exactly %d", passes, bundles, maxBundles)
		}
		if !more && bundles > maxBundles {
			t.Errorf("final pass %d collected %d bundles, want at most %d", passes, bundles, maxBundles)
		}
		if passes > numBundles {
			t.Fatalf("garbageCollect still reports more work after %d passes", passes)
		}
	}
	if passes < 2 {
		t.Errorf("garbage collection completed in %d pass(es), want the limit of %d bundles to force more", passes, maxBundles)
	}
	for _, k := range m.keys() {
		if strings.Contains(k, ".p/") {
			t.Errorf("Found unwanted partial: %s", k)
		}
	}

	// Nothing left to do.
	if more, err := s.garbageCollect(ctx, treeSize, maxBundles, m.deleteObjectsWithPrefix, entriesPath); err != nil || more {
		t.Errorf("garbageCollect on collected tree = %v, %v, want false, nil", more, err)
	}
}

// countingSequencer counts the calls made to garbageCollect.
type countingSequencer struct {
	sequencer
	calls int
}

func (c *countingSequencer) garbageCollect(ctx context.Context, treeSize uint64, maxDeletes uint, removePrefix func(ctx context.Context, prefix string) error, entriesPath func(uint64, uint8) string) (bool, error) {
	c.calls++
	return c.sequencer.garbageCollect(ctx, treeSize, maxDeletes, removePrefix, entriesPath)
}

// TestGarbageCollectBacklog checks that garbageCollectBacklog keeps calling garbageCollect until the backlog is cleared.
func TestGarbageCollectBacklog(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	s, err := newMySQLSequencer(ctx, *mySQLURI, 1, 0, 0)
	if err != nil {
		t.Fatalf("newMySQLSequencer: %v", err)
	}
	defer func() {
		if err := s.dbPool.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	const (
		maxBundles = 10
		numBundles = 3*maxBundles + 5
	)
	treeSize := uint64(numBundles * layout.EntryBundleWidth)

	m := newMemObjStore()
	entriesPath := layout.EntriesPath
	for i := range uint64(numBundles) {
		m.mem[entriesPath(i, 0)+".p/1"] = []byte("partial")
		m.mem[layout.TilePath(0, i, 0)+".p/1"] = []byte("partial")
	}

	cs := &countingSequencer{sequencer: s}
	a := &Appender{sequencer: cs, logStore: &logResourceStore{objStore: m, entriesPath: entriesPath}}
	if err := a.garbageCollectBacklog(ctx, treeSize, maxBundles); err != nil {
		t.Fatalf("garbageCollectBacklog: %v", err)
	}
	if want := (numBundles + maxBundles - 1) / maxBundles; cs.calls != want {
		t.Errorf("garbageCollect called %d times, want %d", cs.calls, want)
	}
	for _, k := range m.keys() {
		if strings.Contains(k, ".p/") {
			t.Errorf("Found unwanted partial: %s", k)
		}
	}
}

func TestGarbageCollect(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	// Clean tables in case there's already something in there.
	mustDropTables(t, ctx)

	batchSize := uint64(60000)
	integrateEvery := uint64(31234)

	s, err := newMySQLSequencer(ctx, *mySQLURI, batchSize, 0, 0)
	if err != nil {
		t.Fatalf("newMySQLSequencer: %v", err)
	}
	defer func() {
		if err := s.dbPool.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	sk, vk := mustGenerateKeys(t)

	m := newMemObjStore()
	storage := &Storage{}

	opts := tessera.NewAppendOptions().
		WithCheckpointInterval(1200*time.Millisecond).
		WithBatching(uint(batchSize), 100*time.Millisecond).
		// Disable GC so we can manually invoke below.
		WithGarbageCollectionInterval(time.Duration(0)).
		WithCheckpointSigner(sk)
	appender, lr, err := storage.newAppender(ctx, m, s, opts)
	if err != nil {
		t.Fatalf("newAppender: %v", err)
	}
	if err := appender.updateCheckpoint(ctx, 0, []byte("")); err != nil {
		t.Fatalf("publishCheckpoint: %v", err)
	}

	// Build a reasonably-sized tree with a bunch of partial resouces present, and wait for
	// it to be published.
	treeSize := uint64(256 * 384)

	a := tessera.NewPublicationAwaiter(ctx, lr.ReadCheckpoint, 100*time.Millisecond)

	// grow and garbage collect the tree several times to check continued correct operation over lifetime of the log
	for size := uint64(0); size < treeSize; {
		t.Logf("Adding entries from %d", size)
		for range batchSize {
			f := appender.Add(ctx, tessera.NewEntry(fmt.Appendf(nil, "entry %d", size)))
			if size%integrateEvery == 0 {
				t.Logf("Awaiting entry  %d", size)
				if _, _, err := a.Await(ctx, f); err != nil {
					t.Fatalf("Await: %v", err)
				}
			}
			size++
		}
		t.Logf("Awaiting tree at size  %d", size)
		if _, _, err := a.Await(ctx, func() (tessera.Index, error) { return tessera.Index{Index: size - 1}, nil }); err != nil {
			t.Fatalf("Await final tree: %v", err)
		}

		t.Logf("Running GC at size  %d", size)
		if _, err := s.garbageCollect(ctx, size, 1000, m.deleteObjectsWithPrefix, appender.logStore.entriesPath); err != nil {
			t.Fatalf("garbageCollect: %v", err)
		}
		t.Logf("GC complete at size  %d", size)

		// Compare any remaining partial resources to the list of places
		// we'd expect them to be, given the tree size.
		wantPartialPrefixes := make(map[string]struct{})
		for _, p := range expectedPartialPrefixes(size, appender.logStore.entriesPath) {
			wantPartialPrefixes[p] = struct{}{}
		}
		for _, k := range m.keys() {
			if strings.Contains(k, ".p/") {
				p := strings.SplitAfter(k, ".p/")[0]
				if _, ok := wantPartialPrefixes[p]; !ok {
					t.Errorf("Found unwanted partial: %s", k)
				}
			}
		}
	}

	// And finally, for good measure, assert that all the resources implied by the log's checkpoint
	// are present.
	f := fsck.New(vk.Name(), vk, lr, defaultMerkleLeafHasher, fsck.Opts{N: 1})
	if err := f.Check(ctx); err != nil {
		t.Fatalf("FSCK failed: %v", err)
	}
}

func TestGarbageCollectOption(t *testing.T) {
	batchSize := uint64(60000)
	integrateEvery := uint64(31234)
	garbageCollectionInterval := 100 * time.Millisecond

	for _, test := range []struct {
		name                          string
		withCTLayout                  bool
		withGarbageCollectionInterval time.Duration
	}{
		{
			name:                          "on",
			withGarbageCollectionInterval: garbageCollectionInterval,
			withCTLayout:                  false,
		},
		{
			name:                          "on-ct",
			withGarbageCollectionInterval: garbageCollectionInterval,
			withCTLayout:                  true,
		},
		{
			name:                          "off",
			withGarbageCollectionInterval: time.Duration(0),
			withCTLayout:                  false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {

			ctx := t.Context()
			if canSkipMySQLTest(t, ctx) {
				slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
				t.Skip("MySQL not available, skipping test")
			}
			// Clean tables in case there's already something in there.
			mustDropTables(t, ctx)

			s, err := newMySQLSequencer(ctx, *mySQLURI, batchSize, 0, 0)
			if err != nil {
				t.Fatalf("newMySQLSequencer: %v", err)
			}
			defer func() {
				if err := s.dbPool.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}()

			sk, vk := mustGenerateKeys(t)

			m := newMemObjStore()
			storage := &Storage{}

			opts := tessera.NewAppendOptions().
				WithCheckpointInterval(1200*time.Millisecond).
				WithBatching(uint(batchSize), 100*time.Millisecond).
				// Disable GC so we can manually invoke below.
				WithGarbageCollectionInterval(test.withGarbageCollectionInterval).
				WithCheckpointSigner(sk)

			if test.withCTLayout {
				opts.WithCTLayout()
			}

			appender, lr, err := storage.newAppender(ctx, m, s, opts)
			if err != nil {
				t.Fatalf("newAppender: %v", err)
			}
			if err := appender.updateCheckpoint(ctx, 0, []byte("")); err != nil {
				t.Fatalf("publishCheckpoint: %v", err)
			}

			// Build a reasonably-sized tree with a bunch of partial resouces present, and wait for
			// it to be published.
			treeSize := uint64(256 * 384)

			a := tessera.NewPublicationAwaiter(ctx, lr.ReadCheckpoint, 100*time.Millisecond)
			wantPartialPrefixes := make(map[string]struct{})

			// Grow the tree several times to check continued correct operation over lifetime of the log.
			// Let garbage collection happen in the background.
			for size := uint64(0); size < treeSize; {
				t.Logf("Adding entries from %d", size)
				for range batchSize {
					f := appender.Add(ctx, tessera.NewEntry(fmt.Appendf(nil, "entry %d", size)))
					if size%integrateEvery == 0 {
						t.Logf("Awaiting entry  %d", size)
						if _, _, err := a.Await(ctx, f); err != nil {
							t.Fatalf("Await: %v", err)
						}
						// If garbage collection is off, we want partial tiles and bundles to stick around.
						if test.withGarbageCollectionInterval == time.Duration(0) {
							for _, p := range expectedPartialPrefixes(size, appender.logStore.entriesPath) {
								wantPartialPrefixes[p] = struct{}{}
							}
						}
					}
					size++
				}
				t.Logf("Awaiting tree at size  %d", size)
				if _, _, err := a.Await(ctx, func() (tessera.Index, error) { return tessera.Index{Index: size - 1}, nil }); err != nil {
					t.Fatalf("Await final tree: %v", err)
				}

				// Leave a bit of time for Garbage Collection to run.
				time.Sleep(3 * garbageCollectionInterval)

				// Compare any remaining partial resources to the list of places
				// we'd expect them to be, given the tree size.

				// Regardless of whether garbage collection is on, partial tiles corresponding to the last
				// checkpoint should alway be here.
				for _, p := range expectedPartialPrefixes(size, appender.logStore.entriesPath) {
					wantPartialPrefixes[p] = struct{}{}
				}
				allPartialDirs := make(map[string]struct{})
				for _, k := range m.keys() {
					if strings.Contains(k, ".p/") {
						allPartialDirs[strings.SplitAfter(k, ".p/")[0]] = struct{}{}
					}
				}
				// If gargabe collection is on, no partial tiles other than the ones we expect should be
				// present.
				for p := range allPartialDirs {
					if _, ok := wantPartialPrefixes[p]; !ok && test.withGarbageCollectionInterval > 0 {
						t.Errorf("Found unwanted partial: %s", p)
					}
					delete(wantPartialPrefixes, p)
				}
				for p := range wantPartialPrefixes {
					t.Errorf("Did not find expected partial: %s", p)
				}
			}

			// And finally, for good measure, assert that all the resources implied by the log's checkpoint
			// are present.
			f := fsck.New(vk.Name(), vk, lr, defaultMerkleLeafHasher, fsck.Opts{N: 1})
			if err := f.Check(ctx); err != nil {
				t.Fatalf("FSCK failed: %v", err)
			}
		})
	}
}

// expectedPartialPrefixes returns a slice containing resource prefixes where it's acceptable for a
// tree of the provided size to have partial resources.
//
// These are really just the right-hand tiles/entry bundle in the tree.
func expectedPartialPrefixes(size uint64, entriesPath func(uint64, uint8) string) []string {
	r := []string{}
	for l, c := uint64(0), size; c > 0; l, c = l+1, c>>8 {
		idx, p := c/256, c%256
		if p != 0 {
			if l == 0 {
				r = append(r, entriesPath(idx, 0)+".p/")
			}
			r = append(r, layout.TilePath(l, idx, 0)+".p/")
		}
	}
	return r
}

type memObjStore struct {
	sync.RWMutex
	mem map[string][]byte
}

func newMemObjStore() *memObjStore {
	return &memObjStore{
		mem: make(map[string][]byte),
	}
}

func (m *memObjStore) getObject(_ context.Context, obj string) ([]byte, error) {
	m.RLock()
	defer m.RUnlock()

	d, ok := m.mem[obj]
	if !ok {
		return nil, fmt.Errorf("obj %q not found: %w", obj, &types.NoSuchKey{})
	}
	return d, nil
}

func (m *memObjStore) keys() []string {
	m.RLock()
	defer m.RUnlock()
	r := make([]string, 0, len(m.mem))
	for k := range m.mem {
		r = append(r, k)
	}
	return r
}

// TODO(phboneff): add content type tests
func (m *memObjStore) setObject(_ context.Context, obj string, data []byte, _, _ string) error {
	m.Lock()
	defer m.Unlock()
	m.mem[obj] = data
	return nil
}

// TODO(phboneff): add content type tests
func (m *memObjStore) setObjectIfNoneMatch(_ context.Context, obj string, data []byte, _, _ string) error {
	m.Lock()
	defer m.Unlock()

	d, ok := m.mem[obj]
	if ok && !bytes.Equal(d, data) {
		return &smithy.GenericAPIError{Code: "PreconditionFailed"}
	}
	m.mem[obj] = data
	return nil
}

func (m *memObjStore) deleteObjectsWithPrefix(_ context.Context, prefix string) error {
	m.Lock()
	defer m.Unlock()

	for k := range m.mem {
		if strings.HasPrefix(k, prefix) {
			delete(m.mem, k)
		}
	}
	return nil
}

func mustGenerateKeys(t *testing.T) (note.Signer, note.Verifier) {
	sk, vk, err := note.GenerateKey(nil, "testlog")
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	s, err := note.NewSigner(sk)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	v, err := note.NewVerifier(vk)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	return s, v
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

// TestSetObjectIfNoneMatchBucketPrefixIdempotentRecovery exercises
// s3Storage.setObjectIfNoneMatch's precondition-failed recovery path with a
// non-empty BucketPrefix: the recovery getObject must read <prefix>/<name>,
// not <prefix>/<prefix>/<name>. setObjectIfNoneMatch and getObject each apply
// bucketPrefix once, so setObjectIfNoneMatch must hand getObject the
// unprefixed name. The fake server returns 412 on the write and serves
// identical bytes at the single-prefixed key, so setObjectIfNoneMatch should
// return nil (idempotent success).
func TestSetObjectIfNoneMatchBucketPrefixIdempotentRecovery(t *testing.T) {
	const (
		bucket  = "test-bucket"
		prefix  = "some/prefix"
		objName = "tile/0/000"
	)
	data := []byte("tile-bytes")
	wantKey := prefix + "/" + objName

	// This fake pins the aws-sdk-go-v2 S3 client's REST-XML wire shape
	// (path-style requests, XML error bodies). That coupling is deliberate:
	// the bug under test sits below the objStore interface, so a real
	// *s3.Client is the only way to exercise it.
	var mu sync.Mutex
	var gotReadKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/"+bucket+"/")
		switch r.Method {
		case http.MethodPut:
			if key != wantKey {
				t.Errorf("conditional write PUT key %q, want %q", key, wantKey)
			}
			// Conditional write: object already exists, precondition fails.
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`)
		case http.MethodGet:
			mu.Lock()
			gotReadKey = key
			mu.Unlock()
			if key != wantKey {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	}))
	defer srv.Close()

	c := s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})

	s := &s3Storage{s3Client: c, bucket: bucket, bucketPrefix: prefix}
	err := s.setObjectIfNoneMatch(context.Background(), objName, data, "application/octet-stream", "")
	mu.Lock()
	got := gotReadKey
	mu.Unlock()
	if err != nil {
		t.Fatalf("setObjectIfNoneMatch: want idempotent success (nil), got %v (recovery read was for %q)", err, got)
	}
	if got != wantKey {
		t.Fatalf("recovery getObject read %q, want %q (double-prefix bug)", got, wantKey)
	}
}

// TestDeleteObjectsWithPrefix exercises s3Storage.deleteObjectsWithPrefix
// against a fake S3 server which, like S3, rejects a DeleteObjects request
// that lists no objects with 400 MalformedXML. Most full tiles and entry
// bundles never had a partial, so garbage collection often asks for a prefix
// that matches nothing; that must succeed without sending a DeleteObjects
// request, or garbage collection fails on every run (#1179).
func TestDeleteObjectsWithPrefix(t *testing.T) {
	const (
		bucket = "test-bucket"
		prefix = "tile/0/000.p/"
	)
	for _, test := range []struct {
		name string
		keys []string
	}{
		{name: "no objects"},
		{name: "partials", keys: []string{"tile/0/000.p/1", "tile/0/000.p/2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			var deleted []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
					if got := r.URL.Query().Get("prefix"); got != prefix {
						t.Errorf("ListObjectsV2 prefix %q, want %q", got, prefix)
					}
					_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>`, bucket, prefix, len(test.keys))
					for _, k := range test.keys {
						_, _ = fmt.Fprintf(w, "<Contents><Key>%s</Key></Contents>", k)
					}
					_, _ = fmt.Fprint(w, "</ListBucketResult>")
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					var req struct {
						Objects []struct {
							Key string
						} `xml:"Object"`
					}
					if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Errorf("decoding DeleteObjects request: %v", err)
					}
					if len(req.Objects) == 0 {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>MalformedXML</Code><Message>The XML you provided was not well-formed or did not validate against our published schema</Message></Error>`)
						return
					}
					mu.Lock()
					for _, o := range req.Objects {
						deleted = append(deleted, o.Key)
					}
					mu.Unlock()
					_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					http.Error(w, "unexpected", http.StatusNotImplemented)
				}
			}))
			defer srv.Close()

			c := s3.New(s3.Options{
				BaseEndpoint: aws.String(srv.URL),
				UsePathStyle: true,
				Region:       "us-east-1",
				Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
			})
			s := &s3Storage{s3Client: c, bucket: bucket}
			if err := s.deleteObjectsWithPrefix(context.Background(), prefix); err != nil {
				t.Fatalf("deleteObjectsWithPrefix(%q): %v", prefix, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if diff := cmp.Diff(test.keys, deleted); diff != "" {
				t.Errorf("deleted objects mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
