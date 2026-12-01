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

package fsck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"log/slog"

	"github.com/transparency-dev/formats/log"
	"github.com/transparency-dev/merkle/compact"
	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/api/layout"
	"github.com/transparency-dev/tessera/client"
	"golang.org/x/mod/sumdb/note"
	"golang.org/x/sync/errgroup"
)

// Fetcher describes a struct which knows how to retrieve tlog-tiles artifacts from a log.
type Fetcher interface {
	ReadCheckpoint(ctx context.Context) ([]byte, error)
	ReadTile(ctx context.Context, l, i uint64, p uint8) ([]byte, error)
	ReadEntryBundle(ctx context.Context, i uint64, p uint8) ([]byte, error)
}

// Fsck knows how to check the integrity of tlog-tile logs.
type Fsck struct {
	origin       string
	verifier     note.Verifier
	fetcher      *countingFetcher
	bundleHasher func([]byte) ([][]byte, error)
	rangeTracker *rangeTracker
	opts         Opts

	fsckTree *fsckTree

	checkpointRaw []byte
}

type Opts struct {
	N uint
}

// New creates a new Fsck instance configured for a particular log.
//
// The log resources will be retrieved via the provided fetcher, using the provided
// bundleHasher to parse and convert entries from the log's entry bundles into leaf hashes.
//
// The leaf hashes are used to:
// 1. re-construct the root hash of the log, and compare it against the value in the log's checkpoint
// 2. re-construct the internal tiles of the log, and compare them against the log's tile resources.
//
// The checking will use the provided N parameter to control the number of concurrent workers undertaking
// this process.
func New(origin string, verifier note.Verifier, f Fetcher, bundleHasher func([]byte) ([][]byte, error), opts Opts) *Fsck {
	if opts.N == 0 {
		opts.N = 1
	}
	return &Fsck{
		origin:       origin,
		verifier:     verifier,
		fetcher:      newCountingFetcher(f),
		opts:         opts,
		bundleHasher: bundleHasher,
	}
}

// Check performs an integrity check against the log.
//
// Check may only be called once per instance of Fsck.
func (f *Fsck) Check(ctx context.Context) error {
	cp, cpRaw, _, err := client.FetchCheckpoint(ctx, f.fetcher.ReadCheckpoint, f.verifier, f.origin)
	if err != nil {
		return fmt.Errorf("failed to fetch and verify checkpoint: %v", err)
	}
	f.checkpointRaw = cpRaw

	slog.InfoContext(ctx, "Fsck: checking log", slog.Uint64("size", cp.Size))

	slog.DebugContext(ctx, "Fsck: checkpoint", slog.Any("cpraw", cpRaw))

	f.rangeTracker = newRangeTracker(cp.Size)

	f.fsckTree = &fsckTree{
		fetcher:           f.fetcher,
		bundleHasher:      f.bundleHasher,
		tree:              (&compact.RangeFactory{Hash: rfc6962.DefaultHasher.HashChildren}).NewEmptyRange(0),
		sourceSize:        cp.Size,
		pendingTiles:      make(map[compact.NodeID]*api.HashTile),
		expectedResources: make(chan resource, f.opts.N),
		rangeTracker:      f.rangeTracker,
	}

	// Set up a stream of entry bundles from the log to be checked.

	// The context is cancelled as soon as any resource worker fails, or when we cancel it ourselves on the way out,
	// which unblocks anything still trying to hand work to the (possibly no longer consumed) expectedResources channel.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	eg, ctx := errgroup.WithContext(ctx)

	// Kick off resource comparing workers
	for range f.opts.N {
		eg.Go(f.fsckTree.resourceCheckWorker(ctx))
	}

	// Whatever happens while streaming bundles, we must stop the workers and wait for them before returning.
	streamErr := f.streamBundles(ctx, cp)
	if streamErr != nil && ctx.Err() == nil {
		// Bundle streaming failed on its own account (rather than being told to stop), so tell the workers to give up.
		cancel()
		_ = eg.Wait()
		return streamErr
	}
	// Signal that there will be no more resource checking jobs coming so workers can exit when the channel is drained.
	close(f.fsckTree.expectedResources)

	// Wait for all the work to be done.
	if err := eg.Wait(); err != nil {
		return fmt.Errorf("failed: %v", err)
	}
	if streamErr != nil {
		// Stopped by the caller cancelling the context, rather than by a worker failure.
		return streamErr
	}

	// Finally, check that the claimed root hash matches what we calculated.
	gotRoot, err := f.fsckTree.GetRootHash()
	switch {
	case err != nil:
		return fmt.Errorf("failed to calculate root: %v", err)
	case !bytes.Equal(gotRoot, cp.Hash):
		return fmt.Errorf("calculated root %x, but checkpoint claims %x", gotRoot, cp.Hash)
	default:
		slog.InfoContext(ctx, "Successfully fsck'd log", slog.Uint64("size", cp.Size), slog.String("rootb64", base64.StdEncoding.EncodeToString(gotRoot)), slog.String("roothex", fmt.Sprintf("%x", gotRoot)))
	}

	return nil
}

// streamBundles streams the log's entry bundles, deriving the expected tile resources and queueing them for the workers.
//
// It returns early with an error if ctx is cancelled, which may be because a worker has failed.
func (f *Fsck) streamBundles(ctx context.Context, cp *log.Checkpoint) error {
	trackBundle := func(ctx context.Context, idx uint64, p uint8) ([]byte, error) {
		f.fsckTree.rangeTracker.Update(-1, idx, Fetching)
		r, err := f.fetcher.ReadEntryBundle(ctx, idx, p)
		if err != nil {
			f.fsckTree.rangeTracker.Update(-1, idx, FetchError)
			return nil, err
		}
		f.fsckTree.rangeTracker.Update(-1, idx, Fetched)
		return r, nil
	}

	getSize := func(_ context.Context) (uint64, error) { return cp.Size, nil }
	// Consume the stream of bundles to re-derive the other log resources.
	// TODO(al): consider chunking the log and doing each in parallel.
	for b, err := range client.EntryBundles(ctx, f.opts.N, getSize, trackBundle, 0, cp.Size) {
		if err != nil {
			return fmt.Errorf("error while streaming bundles: %v", err)
		}
		f.fsckTree.rangeTracker.Update(-1, b.RangeInfo.Index, OK)
		if err := f.fsckTree.AppendBundle(ctx, b.RangeInfo, b.Data); err != nil {
			return fmt.Errorf("failure calling AppendBundle(%v): %v", b.RangeInfo, err)
		}
		if f.fsckTree.tree.End() >= cp.Size {
			break
		}
	}

	// Ensure we see process any partial tiles too.
	return f.fsckTree.flushPartialTiles(ctx)
}

// Checkpoint returns the raw checkpoint as bytes after the checkpoint was fetched.
// This checkpoint does not guarantee the tree integrity.
func (f *Fsck) Checkpoint() []byte {
	return f.checkpointRaw
}

// Status represents the current status of an ongoing fsck check.
type Status struct {
	// EntryRanges describes the status of the entrybundles in the target log.
	EntryRanges []Range
	// TileRanges describes the status of the tiles in the target log.
	// The zeroth entry in the slice represents the lower-most tile level, just above the entry bundles.
	TileRanges [][]Range

	// BytesFetched is the total number of bytes fetched from the target log since the last time Status() was called.
	BytesFetched uint64
	// ResourcesFetched is the total number of resources fetched from the target log since the last time Status() was called.
	ResourcesFetched uint64
	// ErrorsEncountered is the total number of errors encountered since the last time Status() was called.
	ErrorsEncountered uint64
}

// Status returns a struct representing the current status of the fsck operation.
func (f *Fsck) Status() Status {
	if f.rangeTracker == nil {
		return Status{}
	}
	e, t := f.rangeTracker.Ranges()
	r := Status{
		EntryRanges:       e,
		TileRanges:        t,
		BytesFetched:      f.fsckTree.fetcher.bytesFetched.Swap(0),
		ResourcesFetched:  f.fsckTree.fetcher.resourcesFetched.Swap(0),
		ErrorsEncountered: f.fsckTree.fetcher.errorsEncountered.Swap(0),
	}
	return r
}

func (s Status) String() string {
	ret := []string{}
	for i := len(s.TileRanges) - 1; i >= 0; i-- {
		l := []string{}
		for _, tr := range s.TileRanges[i] {
			l = append(l, tr.String())
		}
		ret = append(ret, fmt.Sprintf("Tiles/%d: ", i))
		ret = append(ret, strings.Join(l, ", "))
	}
	l := []string{}
	for _, tr := range s.EntryRanges {
		l = append(l, tr.String())
	}
	ret = append(ret, "EntryBdl: ")
	ret = append(ret, strings.Join(l, ", "))
	return strings.Join(ret, "\n")
}

// resource represents a single static tile resource on the log, and the derived content we expect it to contain.
type resource struct {
	level, index uint64
	partial      uint8
	content      []byte
}

// fsckTree represents the tree we're currently checking.
type fsckTree struct {
	// fetcher knows how to retrieve static tlog-tile resources.
	fetcher *countingFetcher
	// bundleHasher knows how to convert entry bundles into leaf hashes.
	bundleHasher func([]byte) ([][]byte, error)
	// tree contains the running state of the leaves we've appended so far.
	tree *compact.Range
	// sourceSize is the size of the source log we're checking.
	sourceSize uint64

	// pendingTiles holds tlog-tile structs which we are currently populating, but which we haven't yet
	// verified.
	// Entries are removed from this map once they either a) become fully populated, or b) flushPartialTiles is called.
	pendingTiles map[compact.NodeID]*api.HashTile

	// expectedResources is a channel of derived tlog resources which need to be verified against the source log's static resources.
	// Entries in this channel are consumed by the resoruceCheckWorker functions.
	expectedResources chan resource

	rangeTracker *rangeTracker
}

// AppendBundle appends leaf hashes from the provided entry bundle.
func (f *fsckTree) AppendBundle(ctx context.Context, ri layout.RangeInfo, data []byte) error {
	if impliedSeq := ri.Index*layout.EntryBundleWidth + uint64(ri.First); impliedSeq != f.tree.End() {
		return fmt.Errorf("bundle with implied sequence number %d but expected %d", impliedSeq, f.tree.End())
	}

	hs, err := f.bundleHasher(data)
	if err != nil {
		return err
	}
	for i := ri.First; i < ri.First+ri.N; i++ {
		var sendErr error
		visit := func(id compact.NodeID, h []byte) {
			if sendErr == nil {
				sendErr = f.visit(ctx, id, h)
			}
		}
		if err := f.tree.Append(hs[i], visit); err != nil {
			return err
		}
		if sendErr != nil {
			return sendErr
		}
	}
	return nil
}

func (f *fsckTree) GetRootHash() ([]byte, error) {
	if f.tree.End() == 0 {
		return rfc6962.DefaultHasher.EmptyRoot(), nil
	}
	return f.tree.GetRootHash(nil)
}

// visit is used to populate the derived tiles as we consume entries from the log we're checking.
//
// It returns an error if ctx is cancelled while waiting to queue a completed tile.
func (f *fsckTree) visit(ctx context.Context, id compact.NodeID, h []byte) error {
	// We're only storing the lowest level of hash in the tiles, so early-out in other cases.
	if id.Level%layout.TileHeight != 0 {
		return nil
	}
	tLevel, tIdx, hIdx := id.Level/layout.TileHeight, id.Index/layout.EntryBundleWidth, id.Index%layout.EntryBundleWidth
	k := compact.NodeID{Level: tLevel, Index: tIdx}
	t, ok := f.pendingTiles[k]
	if !ok {
		t = &api.HashTile{}
		f.pendingTiles[k] = t
	}
	if hIdx != uint64(len(t.Nodes)) {
		slog.ErrorContext(context.Background(), "LOGIC ERROR", slog.Any("tlevel", tLevel), slog.Uint64("tidx", tIdx), slog.Uint64("hidx", hIdx), slog.Int("nodes", len(t.Nodes)))
		os.Exit(1)
	}
	t.Nodes = append(t.Nodes, h)
	if len(t.Nodes) == layout.EntryBundleWidth {
		c, err := t.MarshalText()
		if err != nil {
			slog.ErrorContext(context.Background(), "Failed to marshal tile", slog.Any("error", err))
			os.Exit(1)
		}
		if err := f.queue(ctx, resource{
			level:   uint64(tLevel),
			index:   tIdx,
			partial: uint8(len(t.Nodes)),
			content: c,
		}); err != nil {
			return err
		}
		delete(f.pendingTiles, k)
	}
	return nil
}

// queue sends r to the workers, or returns the context's error if ctx is done first.
func (f *fsckTree) queue(ctx context.Context, r resource) error {
	select {
	case f.expectedResources <- r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// flushPartialTiles ensures that any remaining derived tiles, which due to the size of the tree are partial, are also flushed to the
// expectedResources work queue.
func (f *fsckTree) flushPartialTiles(ctx context.Context) error {
	for k, t := range f.pendingTiles {
		c, err := t.MarshalText()
		if err != nil {
			slog.ErrorContext(context.Background(), "Failed to marshal tile", slog.Any("error", err))
			os.Exit(1)
		}
		if err := f.queue(ctx, resource{
			level:   uint64(k.Level),
			index:   k.Index,
			partial: uint8(len(t.Nodes)),
			content: c,
		}); err != nil {
			return err
		}
		delete(f.pendingTiles, k)
	}
	return nil
}

var resourceWorkerID atomic.Uint32

// resourceCheckWorker returns a func which will consume resource check jobs from the
// expectedResources channel.
func (f *fsckTree) resourceCheckWorker(ctx context.Context) func() error {
	id := fmt.Sprintf("rc-worker-%d", resourceWorkerID.Add(1))

	return func() error {
		for {
			var r resource
			select {
			case <-ctx.Done():
				return ctx.Err()
			case rr, ok := <-f.expectedResources:
				if !ok {
					return nil
				}
				r = rr
			}
			f.rangeTracker.Update(int(r.level), r.index, Fetching)
			data, err := f.fetcher.ReadTile(ctx, r.level, r.index, r.partial)
			if err != nil {
				f.rangeTracker.Update(int(r.level), r.index, FetchError)
				return err
			}
			f.rangeTracker.Update(int(r.level), r.index, Calculating)
			if l, e := uint(len(data)), uint(r.partial)*sha256.Size; r.partial != 0 && l > e {
				// We were likely given a full tile rather than a partial tile, so trim it to the expected size.
				data = data[:e]
			}
			p := layout.TilePath(r.level, r.index, r.partial)
			if !bytes.Equal(data, r.content) {
				f.rangeTracker.Update(int(r.level), r.index, Invalid)
				return fmt.Errorf("%s: log has:\n%x\nexpected:\n%x", p, data, r.content)
			}
			f.rangeTracker.Update(int(r.level), r.index, OK)
			slog.DebugContext(ctx, "OK", slog.String("id", id), slog.String("p", p))
		}
	}
}

// countingFetcher is a Fetcher which keeps track of the total number of bytes and resources fetched.
type countingFetcher struct {
	f                 Fetcher
	bytesFetched      atomic.Uint64
	resourcesFetched  atomic.Uint64
	errorsEncountered atomic.Uint64
}

func newCountingFetcher(f Fetcher) *countingFetcher {
	return &countingFetcher{
		f: f,
	}
}

func (c *countingFetcher) count(r []byte, err error) ([]byte, error) {
	if err != nil {
		c.errorsEncountered.Add(1)
		return nil, err
	}
	c.bytesFetched.Add(uint64(len(r)))
	c.resourcesFetched.Add(1)
	return r, nil
}

func (c *countingFetcher) ReadCheckpoint(ctx context.Context) ([]byte, error) {
	return c.count(c.f.ReadCheckpoint(ctx))
}

func (c *countingFetcher) ReadEntryBundle(ctx context.Context, i uint64, p uint8) ([]byte, error) {
	return c.count(c.f.ReadEntryBundle(ctx, i, p))
}

func (c *countingFetcher) ReadTile(ctx context.Context, l, i uint64, p uint8) ([]byte, error) {
	return c.count(c.f.ReadTile(ctx, l, i, p))
}
