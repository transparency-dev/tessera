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

package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeStore holds even-numbered keys and records each lookup's size.
type fakeStore struct {
	delay time.Duration
	calls atomic.Int64
	keys  atomic.Int64
	max   atomic.Int64
	fail  atomic.Bool
}

func (f *fakeStore) lookup(ctx context.Context, keys [][]byte) (map[string]uint64, error) {
	f.calls.Add(1)
	f.keys.Add(int64(len(keys)))
	for {
		m := f.max.Load()
		if int64(len(keys)) <= m || f.max.CompareAndSwap(m, int64(len(keys))) {
			break
		}
	}
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if f.fail.Load() {
		return nil, errors.New("storage unavailable")
	}
	seen := map[string]bool{}
	out := map[string]uint64{}
	for _, k := range keys {
		if seen[string(k)] {
			return nil, fmt.Errorf("key %q sent twice in one lookup", k)
		}
		seen[string(k)] = true
		var n uint64
		if _, err := fmt.Sscanf(string(k), "k%d", &n); err == nil && n%2 == 0 {
			out[string(k)] = n * 10
		}
	}
	return out, nil
}

func TestLookupBatcherResults(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeStore{delay: 2 * time.Millisecond}
	b := NewLookupBatcher(f.lookup, 64, 2, time.Second)
	defer b.Close()

	const n = 2000
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			// Every key is looked up twice to exercise duplicate keys in a batch.
			k := []byte(fmt.Sprintf("k%d", i/2))
			got, err := b.Lookup(ctx, k)
			if err != nil {
				t.Errorf("Lookup(%s): %v", k, err)
				return
			}
			want := (i/2)%2 == 0
			switch {
			case want && (got == nil || *got != uint64(i/2)*10):
				t.Errorf("Lookup(%s) = %v, want %d", k, got, (i/2)*10)
			case !want && got != nil:
				t.Errorf("Lookup(%s) = %d, want nil", k, *got)
			}
		})
	}
	wg.Wait()
	if c := f.calls.Load(); c >= n/4 {
		t.Errorf("%d concurrent lookups made %d storage calls; expected them to be batched", n, c)
	}
	if m := f.max.Load(); m > 64 {
		t.Errorf("largest lookup had %d keys, want <= 64", m)
	}
}

func TestLookupBatcherNoBatchingWhenIdle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeStore{}
	b := NewLookupBatcher(f.lookup, 64, 4, time.Second)
	defer b.Close()
	for i := range 20 {
		if _, err := b.Lookup(ctx, []byte(fmt.Sprintf("k%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if c := f.calls.Load(); c != 20 {
		t.Errorf("20 sequential lookups made %d storage calls, want 20", c)
	}
}

func TestLookupBatcherErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeStore{delay: time.Millisecond}
	f.fail.Store(true)
	b := NewLookupBatcher(f.lookup, 64, 1, time.Second)
	defer b.Close()
	var wg sync.WaitGroup
	var errs atomic.Int64
	for i := range 100 {
		wg.Go(func() {
			if _, err := b.Lookup(ctx, []byte(fmt.Sprintf("k%d", i))); err != nil {
				errs.Add(1)
			}
		})
	}
	wg.Wait()
	if errs.Load() != 100 {
		t.Errorf("%d of 100 lookups failed, want all", errs.Load())
	}
	f.fail.Store(false)
	if _, err := b.Lookup(ctx, []byte("k2")); err != nil {
		t.Errorf("after recovery: %v", err)
	}
}

func TestLookupBatcherCallerCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeStore{delay: time.Second}
	b := NewLookupBatcher(f.lookup, 64, 1, 5*time.Second)
	defer b.Close()
	cctx, ccancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer ccancel()
	if _, err := b.Lookup(cctx, []byte("k1")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want DeadlineExceeded", err)
	}
}

func TestLookupBatcherDropsCancelledRequests(t *testing.T) {
	f := &fakeStore{delay: 200 * time.Millisecond}
	b := NewLookupBatcher(f.lookup, 64, 1, 5*time.Second)
	defer b.Close()

	// Occupy the only slot, then queue lookups whose callers give up while
	// they wait for it.
	busy := make(chan error, 1)
	go func() { _, err := b.Lookup(context.Background(), []byte("k0")); busy <- err }()
	for f.calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			if _, err := b.Lookup(ctx, fmt.Appendf(nil, "k%d", 100+i)); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("cancelled lookup: got %v, want DeadlineExceeded", err)
			}
		}()
	}
	wg.Wait()
	if _, err := b.Lookup(context.Background(), []byte("k2")); err != nil {
		t.Fatalf("live lookup: %v", err)
	}
	if err := <-busy; err != nil {
		t.Fatalf("first lookup: %v", err)
	}
	if got := f.keys.Load(); got != 2 {
		t.Errorf("storage saw %d keys, want 2 (the cancelled lookups should be dropped)", got)
	}
}

func TestLookupBatcherClose(t *testing.T) {
	f := &fakeStore{}
	b := NewLookupBatcher(f.lookup, 64, 1, time.Second)
	b.Close()
	lctx, lcancel := context.WithTimeout(context.Background(), time.Second)
	defer lcancel()
	if _, err := b.Lookup(lctx, []byte("k1")); !errors.Is(err, ErrLookupClosed) {
		t.Errorf("lookup after Close: got %v, want ErrLookupClosed", err)
	}
}

// capStore models a database that serves a limited number of reads at once,
// each costing a fixed round trip plus a little per key.
type capStore struct {
	sem     chan struct{}
	perCall time.Duration
	perKey  time.Duration
	calls   atomic.Int64
}

func (s *capStore) lookup(ctx context.Context, keys [][]byte) (map[string]uint64, error) {
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-s.sem }()
	s.calls.Add(1)
	time.Sleep(s.perCall + time.Duration(len(keys))*s.perKey)
	return map[string]uint64{}, nil
}

// BenchmarkLookup compares one storage read per lookup (what antispam did
// before batching) with LookupBatcher, for many concurrent callers against
// a store that serves 16 reads at once at 1ms + 2us/key.
func BenchmarkLookup(b *testing.B) {
	for _, bm := range []struct {
		name    string
		batched bool
	}{{"PerKey", false}, {"Batched", true}} {
		b.Run(bm.name, func(b *testing.B) {
			s := &capStore{sem: make(chan struct{}, 16), perCall: time.Millisecond, perKey: 2 * time.Microsecond}
			lookup := func(ctx context.Context, k []byte) error {
				_, err := s.lookup(ctx, [][]byte{k})
				return err
			}
			if bm.batched {
				lb := NewLookupBatcher(s.lookup, 256, 16, 10*time.Second)
				defer lb.Close()
				lookup = func(ctx context.Context, k []byte) error {
					_, err := lb.Lookup(ctx, k)
					return err
				}
			}
			var n atomic.Uint64
			b.SetParallelism(64)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				ctx := context.Background()
				for pb.Next() {
					if err := lookup(ctx, fmt.Appendf(nil, "k%d", n.Add(1))); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.ReportMetric(float64(s.calls.Load())/float64(b.N), "reads/op")
		})
	}
}
