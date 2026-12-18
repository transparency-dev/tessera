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

package aws

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"flag"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"log/slog"

	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/testonly"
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

func TestAntispam(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	mustDropTables(t, ctx)
	as, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{})
	if err != nil {
		t.Fatal(err)
	}
	fl, shutdown := testonly.NewTestLog(t, tessera.NewAppendOptions().WithCheckpointInterval(time.Second))
	defer func() {
		if err := shutdown(t.Context()); err != nil {
			t.Logf("shutdown: %v", err)
		}
	}()
	addFn := as.Decorator()(fl.Appender.Add)
	follower := as.Follower(testBundleHasher)
	go follower.Follow(ctx, fl.LogReader)

	pos, err := follower.EntriesProcessed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pos != 0 {
		t.Error("expected initial position to be 0")
	}

	a := tessera.NewPublicationAwaiter(t.Context(), fl.LogReader.ReadCheckpoint, time.Second)
	var idx1 tessera.Index
	idxf1 := addFn(ctx, tessera.NewEntry([]byte("one")))
	if _, _, err := a.Await(t.Context(), idxf1); err != nil {
		t.Fatalf("Await(1): %v", err)
	}

	idxf2 := addFn(ctx, tessera.NewEntry([]byte("two")))
	if _, _, err := a.Await(t.Context(), idxf2); err != nil {
		t.Fatalf("Await(2): %v", err)
	}

	if idx1, err = idxf1(); err != nil {
		t.Fatal(err)
	}
	if _, err := idxf2(); err != nil {
		t.Fatal(err)
	}
	for {
		if idx, err := follower.EntriesProcessed(ctx); err != nil {
			t.Fatal(err)
		} else if idx == 2 {
			break
		}
	}
	dupIdx, err := addFn(ctx, tessera.NewEntry([]byte("one")))()
	if err != nil {
		t.Error(err)
	}
	if !dupIdx.IsDup {
		t.Error("expected dupe but it wasn't marked as such")
	}
	if dupIdx.Index != idx1.Index {
		t.Errorf("expected idx %d but got %d", idx1.Index, dupIdx.Index)
	}
}

func TestAntispamPushbackRecovers(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	mustDropTables(t, ctx)
	as, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{
		PushbackThreshold: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	fl, shutdown := testonly.NewTestLog(t, tessera.NewAppendOptions().WithCheckpointInterval(time.Second))
	defer func() {
		if err := shutdown(t.Context()); err != nil {
			t.Logf("shutdown: %v", err)
		}
	}()
	addFn := as.Decorator()(fl.Appender.Add)
	follower := as.Follower(testBundleHasher)
	a := tessera.NewPublicationAwaiter(t.Context(), fl.LogReader.ReadCheckpoint, time.Second)
	idxf1 := addFn(ctx, tessera.NewEntry([]byte("one")))
	if _, _, err := a.Await(t.Context(), idxf1); err != nil {
		t.Fatalf("Await(1): %v", err)
	}

	idxf2 := addFn(ctx, tessera.NewEntry([]byte("two")))
	if _, _, err := a.Await(t.Context(), idxf2); err != nil {
		t.Fatalf("Await(2): %v", err)
	}

	go follower.Follow(ctx, fl.LogReader)

	for {
		time.Sleep(time.Second)
		if idx, err := follower.EntriesProcessed(ctx); err != nil {
			t.Fatal(err)
		} else if idx == 2 {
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
}

func TestAntispamIndexError(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	mustDropTables(t, ctx)
	as, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{
		PushbackThreshold: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// DB should be empty, try to read an index and expect no index and no error.
	i, err := as.index(t.Context(), []byte("hash"))
	if i != nil || err != nil {
		t.Fatalf("got %v, %v, want nil, nil", i, err)
	}

	// Close the DB, and try to read an index. Should see an error.
	if err := as.dbPool.Close(); err != nil {
		t.Fatalf("Failed to close DB: %v", err)
	}
	if _, err := as.index(t.Context(), []byte("hash")); err == nil {
		t.Fatal("Got no error, want error")
	}
}

// TestAntispamIdleConnections checks that antispam storage created without a
// MaxIdleConns setting keeps connections for reuse, rather than closing each one
// after use and opening a new one for the next query, and that a negative
// MaxIdleConns keeps none.
func TestAntispamIdleConnections(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}

	for _, test := range []struct {
		desc         string
		maxIdleConns int
		wantClosed   int64
	}{
		{desc: "unset keeps idle connections", maxIdleConns: 0, wantClosed: 0},
		{desc: "negative keeps none", maxIdleConns: -1, wantClosed: 10},
	} {
		t.Run(test.desc, func(t *testing.T) {
			as, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{MaxIdleConns: test.maxIdleConns})
			if err != nil {
				t.Fatalf("NewAntispam: %v", err)
			}
			before := as.dbPool.Stats().MaxIdleClosed
			for range 10 {
				var one int
				if err := as.dbPool.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
					t.Fatalf("query: %v", err)
				}
			}
			if closed := as.dbPool.Stats().MaxIdleClosed - before; closed != test.wantClosed {
				t.Errorf("%d of 10 sequential queries closed their connection, want %d", closed, test.wantClosed)
			}
		})
	}
}

// TestAntispamConnMaxIdleTime checks that antispam storage created with a
// ConnMaxIdleTime closes connections that sit idle for longer than that, and
// that one created without it keeps them.
func TestAntispamConnMaxIdleTime(t *testing.T) {
	ctx := context.Background()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}

	unset, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{})
	if err != nil {
		t.Fatalf("NewAntispam: %v", err)
	}
	t.Cleanup(func() { _ = unset.dbPool.Close() })
	set, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{ConnMaxIdleTime: time.Second})
	if err != nil {
		t.Fatalf("NewAntispam: %v", err)
	}
	t.Cleanup(func() { _ = set.dbPool.Close() })
	idle := set.dbPool.Stats().Idle
	if idle == 0 {
		t.Fatal("pool has no idle connections")
	}

	// database/sql looks for expired idle connections once a second, so it closes them within 2s.
	for deadline := time.Now().Add(10 * time.Second); set.dbPool.Stats().MaxIdleTimeClosed < int64(idle) && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
	}
	if closed := set.dbPool.Stats().MaxIdleTimeClosed; closed != int64(idle) {
		t.Errorf("with ConnMaxIdleTime set, %d of %d idle connections were closed, want all", closed, idle)
	}
	if closed := unset.dbPool.Stats().MaxIdleTimeClosed; closed != 0 {
		t.Errorf("without ConnMaxIdleTime, %d idle connections were closed, want none", closed)
	}
}

func TestAntispamClose(t *testing.T) {
	ctx := t.Context()
	if canSkipMySQLTest(t, ctx) {
		slog.WarnContext(ctx, "MySQL not available, skipping", slog.String("name", t.Name()))
		t.Skip("MySQL not available, skipping test")
	}
	as, err := NewAntispam(ctx, *mySQLURI, AntispamOpts{})
	if err != nil {
		t.Fatalf("NewAntispam: %v", err)
	}
	if err := as.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := as.dbPool.PingContext(ctx); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Errorf("Ping after Close: %v, want the pool closed", err)
	}
}

// TestNewAntispamClosesPoolOnFailure checks that NewAntispam closes the pool it opened when it
// fails, as there is then nothing the caller could close.
func TestNewAntispamClosesPoolOnFailure(t *testing.T) {
	before := goroutines()
	for range 3 {
		if _, err := NewAntispam(t.Context(), "root:root@tcp(127.0.0.1:1)/tessera", AntispamOpts{}); err == nil {
			t.Fatal("NewAntispam succeeded with nothing listening")
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		got := openPools(before)
		if got == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pools left open after 3 failures, want 0", got)
		}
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

	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS `AntispamMeta`, `AntispamIDSeq`, `AntispamFollowCoord`"); err != nil {
		t.Fatalf("failed to drop all tables: %v", err)
	}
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
