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

package tessera

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"errors"
	"testing"
	"testing/synctest"

	"github.com/transparency-dev/formats/log"
	"golang.org/x/mod/sumdb/note"
)

func TestAwait(t *testing.T) {
	t.Parallel()
	testTimeout := 100 * time.Millisecond
	testCases := []struct {
		desc    string
		fIndex  uint64
		fErr    error
		fDelay  time.Duration
		cpBody  []byte
		cpErr   error
		cpDelay time.Duration
		wantErr bool
	}{
		{
			desc:    "future error",
			fIndex:  0,
			fErr:    errors.New("you have no future"),
			fDelay:  0,
			wantErr: true,
		},
		{
			desc:    "future takes too long",
			fIndex:  2,
			fErr:    nil,
			fDelay:  testTimeout,
			wantErr: true,
		},
		{
			desc:    "checkpoint is big enough",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin\n3\nqINS1GRFhWHwdkUeqLEoP4yEMkTBBzxBkGwGQlVlVcs=\n"),
			cpErr:   nil,
			wantErr: false,
		},
		{
			desc:    "checkpoint is too small",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin\n2\nthisisdefinitelyahash\n"),
			cpErr:   nil,
			wantErr: true,
		},
		{
			desc:    "checkpoint takes too long",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin\n3\nthisisdefinitelyahash\n"),
			cpErr:   nil,
			cpDelay: testTimeout,
			wantErr: true,
		},
		{
			desc:    "checkpoint takes a few polls then returns",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin\n3\nqINS1GRFhWHwdkUeqLEoP4yEMkTBBzxBkGwGQlVlVcs=\n"),
			cpErr:   nil,
			cpDelay: 40 * time.Millisecond,
			wantErr: false,
		},
		{
			desc:    "checkpoint takes a few polls then fails",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  nil,
			cpErr:   errors.New("sorry but the checkpoint is in another castle"),
			cpDelay: 40 * time.Millisecond,
			wantErr: true,
		},
		{
			desc:    "checkpoint is garbled - no newlines",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin22nonewlineshere"),
			cpErr:   nil,
			wantErr: true,
		},
		{
			desc:    "checkpoint is garbled - size not parseable",
			fIndex:  2,
			fErr:    nil,
			fDelay:  0,
			cpBody:  []byte("origin\ntwo\nnonewlineshere"),
			cpErr:   nil,
			wantErr: true,
		},
	}
	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			t.Parallel()
			// Await will time out via this context, causing tests to fail
			// if the integration condition is never reached.
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
			defer cancel()

			readCheckpoint := func(ctx context.Context) ([]byte, error) {
				<-time.After(tC.cpDelay)
				return tC.cpBody, tC.cpErr
			}
			awaiter := NewPublicationAwaiter(ctx, readCheckpoint, 10*time.Millisecond)

			future := func() (Index, error) {
				<-time.After(tC.fDelay)
				return Index{Index: tC.fIndex}, tC.fErr
			}
			i, cp, err := awaiter.Await(ctx, future)
			if gotErr := err != nil; gotErr != tC.wantErr {
				t.Fatalf("gotErr != wantErr (%t != %t): %v", gotErr, tC.wantErr, err)
			}
			if err != nil {
				// Everything after here tests successful Await
				return
			}
			if i.Index != tC.fIndex {
				t.Errorf("expected index %d but got %d", tC.fIndex, i.Index)
			}
			if !bytes.Equal(cp, tC.cpBody) {
				t.Errorf("expected checkpoint %q but got %q", tC.cpBody, cp)
			}
		})
	}
}

func TestAwait_multiClient(t *testing.T) {
	s, err := note.NewSigner("PRIVATE+KEY+example.com/log/testdata+33d7b496+AeymY/SZAX0jZcJ8enZ5FY1Dz+wTML2yWSkK+9DSF3eg")
	if err != nil {
		t.Fatal(err)
	}
	v, err := note.NewVerifier("example.com/log/testdata+33d7b496+AeHTu4Q3hEIMHNqc6fASMsq3rKNx280NI+oO5xCFkkSx")
	if err != nil {
		t.Fatal(err)
	}

	t.Parallel()
	testTimeout := 1 * time.Second
	// Await will time out via this context, causing tests to fail
	// if the integration condition is never reached.
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	size := uint64(0)
	readCheckpoint := func(ctx context.Context) ([]byte, error) {
		<-time.After(3 * time.Millisecond)
		// Grow the tree every time this is called
		size += 10
		// This isn't generating a real log but can be changed if needed
		hash := sha256.Sum256(fmt.Append(nil, size))
		cpRaw := log.Checkpoint{
			Origin: "example.com/log/testdata",
			Size:   size,
			Hash:   hash[:],
		}.Marshal()
		n, err := note.Sign(&note.Note{Text: string(cpRaw)}, s)
		if err != nil {
			return nil, fmt.Errorf("note.Sign: %w", err)
		}
		return n, nil
	}
	awaiter := NewPublicationAwaiter(ctx, readCheckpoint, 10*time.Millisecond)

	wg := sync.WaitGroup{}
	for i := range 300 {
		index := uint64(i)
		future := func() (Index, error) {
			<-time.After(15 * time.Millisecond)
			return Index{Index: index}, nil
		}
		wg.Go(func() {
			i, cpRaw, err := awaiter.Await(ctx, future)
			if err != nil {
				t.Errorf("function for %d failed: %v", i.Index, err)
			}
			if i.Index != index {
				t.Errorf("got %d but expected %d", i.Index, index)
			}
			cp, _, _, err := log.ParseCheckpoint(cpRaw, "example.com/log/testdata", v)
			if err != nil {
				t.Error(err)
			}
			if cp.Size < i.Index {
				t.Errorf("got cp size of %d for index %d", cp.Size, i.Index)
			}

		})
	}
	wg.Wait()
}

func TestAwait_contextCancel(t *testing.T) {
	s, err := note.NewSigner("PRIVATE+KEY+example.com/log/testdata+33d7b496+AeymY/SZAX0jZcJ8enZ5FY1Dz+wTML2yWSkK+9DSF3eg")
	if err != nil {
		t.Fatal(err)
	}

	t.Parallel()
	testTimeout := 2 * time.Second
	// Await will time out via this context, causing tests to fail
	// if the integration condition is never reached.
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	var size atomic.Uint64
	readCheckpoint := func(ctx context.Context) ([]byte, error) {
		thisSize := size.Load()
		hash := sha256.Sum256(fmt.Append(nil, thisSize))
		cpRaw := log.Checkpoint{
			Origin: "example.com/log/testdata",
			Size:   thisSize,
			Hash:   hash[:],
		}.Marshal()
		n, err := note.Sign(&note.Note{Text: string(cpRaw)}, s)
		if err != nil {
			return nil, fmt.Errorf("note.Sign: %w", err)
		}
		return n, nil
	}
	awaiter := NewPublicationAwaiter(ctx, readCheckpoint, 10*time.Millisecond)
	awaiter.preWaitSignaller = make(chan struct{}, 2)

	wg := sync.WaitGroup{}

	// This one should succeed
	wg.Go(func() {
		future := func() (Index, error) {
			return Index{Index: 50}, nil
		}
		_, _, err := awaiter.Await(ctx, future)
		if err != nil {
			t.Error(err)
		}
	})

	timeoutSuccess := make(chan struct{})
	// This one is expected to hit deadline exceeded
	wg.Go(func() {
		cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		defer close(timeoutSuccess)
		future := func() (Index, error) {
			return Index{Index: 100}, nil
		}
		_, _, err := awaiter.Await(cctx, future)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Expected context deadline exceeded, got %v", err)
		}
	})

	// Block until both of the goroutines are waiting
	<-awaiter.preWaitSignaller
	<-awaiter.preWaitSignaller
	// Then wait until the second one has timed out
	<-timeoutSuccess
	// And finally release the final one for success
	size.Store(75)
	wg.Wait()
}

// TestAwait_noCheckpointRespectsContext checks that Await returns once its
// context expires, even if the log has not yet published a checkpoint.
//
// See https://github.com/transparency-dev/tessera/issues/1192.
func TestAwait_noCheckpointRespectsContext(t *testing.T) {
	t.Parallel()

	// Within the synctest bubble, time only advances once every goroutine is
	// durably blocked, so Await is guaranteed to be waiting on the awaiter
	// before its context deadline passes.
	synctest.Test(t, func(t *testing.T) {
		// The awaiter is long-lived, so it has its own context which outlives the
		// Await call below. Cancelling it at the end of the test lets the poll loop
		// broadcast one final time, releasing any goroutine still stuck in Await.
		awaiterCtx, cancelAwaiter := context.WithCancel(t.Context())
		defer cancelAwaiter()

		// Simulate a log which has not yet published a checkpoint.
		readCheckpoint := func(_ context.Context) ([]byte, error) {
			return nil, os.ErrNotExist
		}
		awaiter := NewPublicationAwaiter(awaiterCtx, readCheckpoint, 10*time.Millisecond)

		awaitCtx, cancelAwait := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancelAwait()

		errC := make(chan error, 1)
		go func() {
			_, _, err := awaiter.Await(awaitCtx, func() (Index, error) { return Index{Index: 0}, nil })
			errC <- err
		}()

		select {
		case err := <-errC:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Await: got err %v, want %v", err, context.DeadlineExceeded)
			}
		case <-time.After(1 * time.Second):
			t.Error("Await did not return after its context expired")
		}
	})
}

func BenchmarkAwait(b *testing.B) {
	cpFormat := "origin/\n%d\nhash\n\nsig"
	cpSize := atomic.Uint64{}
	readCP := func(_ context.Context) ([]byte, error) {
		return fmt.Appendf(nil, cpFormat, cpSize.Load()), nil
	}
	a := NewPublicationAwaiter(b.Context(), readCP, time.Millisecond)
	t := time.NewTicker(time.Millisecond)
	go func() {
		for {
			select {
			case <-b.Context().Done():
				return
			case <-t.C:
				cpSize.Add(1)
			}
		}
	}()
	f := func() (Index, error) {
		return Index{Index: cpSize.Load()}, nil
	}
	for b.Loop() {
		_, _, _ = a.Await(b.Context(), f)
	}
}

// TestAwait_noReadsWhileIdle checks that the PublicationAwaiter reads the
// checkpoint only while an Await call is waiting for one.
func TestAwait_noReadsWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int64
		readCheckpoint := func(_ context.Context) ([]byte, error) {
			reads.Add(1)
			return []byte("origin\n3\nqINS1GRFhWHwdkUeqLEoP4yEMkTBBzxBkGwGQlVlVcs=\n"), nil
		}
		awaiter := NewPublicationAwaiter(t.Context(), readCheckpoint, 10*time.Millisecond)

		time.Sleep(time.Second)
		if n := reads.Load(); n != 0 {
			t.Errorf("read the checkpoint %d times in 1s with nothing waiting, want 0", n)
		}

		if _, _, err := awaiter.Await(t.Context(), func() (Index, error) { return Index{Index: 2}, nil }); err != nil {
			t.Fatalf("Await: %v", err)
		}
		after := reads.Load()
		if after == 0 {
			t.Errorf("Await returned without the checkpoint being read")
		}

		time.Sleep(time.Second)
		if n := reads.Load() - after; n != 0 {
			t.Errorf("read the checkpoint %d times in the 1s after Await returned, want 0", n)
		}
	})
}

// TestAwait_staleErrorAfterIdle checks that an error read before the awaiter went idle doesn't count
// against a waiter that arrives after the log has recovered: it still needs two consecutive errors to fail.
func TestAwait_staleErrorAfterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		down, failures := false, 0
		readCheckpoint := func(_ context.Context) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			if down {
				return nil, errors.New("outage")
			}
			if failures > 0 {
				failures--
				return nil, errors.New("transient")
			}
			return []byte("origin\n10\nqINS1GRFhWHwdkUeqLEoP4yEMkTBBzxBkGwGQlVlVcs=\n"), nil
		}
		awaiter := NewPublicationAwaiter(t.Context(), readCheckpoint, 10*time.Millisecond)
		future := func() (Index, error) { return Index{Index: 5}, nil }

		// During an outage, a waiter fails after two consecutive errors.
		mu.Lock()
		down = true
		mu.Unlock()
		if _, _, err := awaiter.Await(t.Context(), future); err == nil || err.Error() != "outage" {
			t.Fatalf("Await during an outage: %v, want the outage error", err)
		}

		// The outage ends while nothing waits, and the next waiter meets one transient failure.
		mu.Lock()
		down, failures = false, 1
		mu.Unlock()
		time.Sleep(time.Minute)
		if _, _, err := awaiter.Await(t.Context(), future); err != nil {
			t.Errorf("Await after the outage and one transient failure: %v, want success", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if failures != 0 {
			t.Error("the transient failure was never read")
		}
	})
}
