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
	"time"
)

// LookupFunc looks up a set of distinct keys in one storage operation, and
// returns the value stored for each key that is present. Keys that are absent
// must be omitted from the result.
type LookupFunc func(ctx context.Context, keys [][]byte) (map[string]uint64, error)

// ErrLookupClosed is returned by Lookup after the batcher is closed.
var ErrLookupClosed = errors.New("lookup batcher stopped")

type lookupReq struct {
	// ctx is the caller's context, so a request whose caller has given up
	// can be dropped before it's sent.
	ctx  context.Context
	key  []byte
	resp chan lookupResp
}

type lookupResp struct {
	idx *uint64
	err error
}

// LookupBatcher coalesces concurrent single-key lookups into multi-key
// lookups, group-commit style.
//
// A lookup that arrives while the batcher has spare capacity is sent on its
// own straight away, so a lightly loaded batcher adds no latency. Once
// maxInFlight lookups are outstanding, new keys queue up and go out together
// in the next lookup, up to maxBatch keys. Under heavy load this turns N
// round trips into roughly N/maxBatch, which is where a database spends its
// time when every write needs a dedup check.
type LookupBatcher struct {
	reqs   chan lookupReq
	done   chan struct{}
	cancel context.CancelFunc
}

// NewLookupBatcher starts a batcher that runs until Close is called.
// timeout bounds each storage lookup.
func NewLookupBatcher(f LookupFunc, maxBatch, maxInFlight int, timeout time.Duration) *LookupBatcher {
	ctx, cancel := context.WithCancel(context.Background())
	b := &LookupBatcher{reqs: make(chan lookupReq, maxBatch*maxInFlight), done: make(chan struct{}), cancel: cancel}
	go b.run(ctx, f, maxBatch, maxInFlight, timeout)
	return b
}

// Close stops the batcher. Lookups waiting to be sent, and any made after
// Close returns, fail with ErrLookupClosed; lookups already sent are
// cancelled.
func (b *LookupBatcher) Close() {
	b.cancel()
	<-b.done
}

// Lookup returns the value stored for key, or nil if there is none.
func (b *LookupBatcher) Lookup(ctx context.Context, key []byte) (*uint64, error) {
	r := lookupReq{ctx: ctx, key: key, resp: make(chan lookupResp, 1)}
	select {
	case b.reqs <- r:
	case <-b.done:
		return nil, ErrLookupClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case resp := <-r.resp:
		return resp.idx, resp.err
	case <-b.done:
		// The batcher may have stopped before picking this request up.
		select {
		case resp := <-r.resp:
			return resp.idx, resp.err
		default:
			return nil, ErrLookupClosed
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *LookupBatcher) run(ctx context.Context, f LookupFunc, maxBatch, maxInFlight int, timeout time.Duration) {
	defer close(b.done)
	slots := make(chan struct{}, maxInFlight)
	for {
		var first lookupReq
		select {
		case <-ctx.Done():
			b.drain()
			return
		case first = <-b.reqs:
		}
		// Wait for capacity before collecting the rest of the batch, so that
		// keys arriving while every slot is busy join this batch.
		select {
		case <-ctx.Done():
			first.resp <- lookupResp{err: ErrLookupClosed}
			b.drain()
			return
		case slots <- struct{}{}:
		}
		// Drop requests whose callers have given up while they queued, so they
		// don't spend storage capacity that live requests are waiting for.
		batch := make([]lookupReq, 0, maxBatch)
		add := func(r lookupReq) {
			if err := r.ctx.Err(); err != nil {
				r.resp <- lookupResp{err: err}
				return
			}
			batch = append(batch, r)
		}
		add(first)
	collect:
		for len(batch) < maxBatch {
			select {
			case r := <-b.reqs:
				add(r)
			default:
				break collect
			}
		}
		if len(batch) == 0 {
			<-slots
			continue
		}
		go func() {
			defer func() { <-slots }()
			lctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			doLookup(lctx, f, batch)
		}()
	}
}

func doLookup(ctx context.Context, f LookupFunc, batch []lookupReq) {
	keys := make([][]byte, 0, len(batch))
	seen := make(map[string]bool, len(batch))
	for _, r := range batch {
		if k := string(r.key); !seen[k] {
			seen[k] = true
			keys = append(keys, r.key)
		}
	}
	found, err := f(ctx, keys)
	for _, r := range batch {
		if err != nil {
			r.resp <- lookupResp{err: err}
			continue
		}
		if v, ok := found[string(r.key)]; ok {
			r.resp <- lookupResp{idx: &v}
		} else {
			r.resp <- lookupResp{}
		}
	}
}

func (b *LookupBatcher) drain() {
	for {
		select {
		case r := <-b.reqs:
			r.resp <- lookupResp{err: ErrLookupClosed}
		default:
			return
		}
	}
}
