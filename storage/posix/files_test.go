// Copyright 2025 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package posix

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/transparency-dev/merkle/rfc6962"
	"github.com/transparency-dev/tessera"
	"github.com/transparency-dev/tessera/api"
	"github.com/transparency-dev/tessera/api/layout"
	"github.com/transparency-dev/tessera/fsck"
	"golang.org/x/mod/sumdb/note"
)

func TestGarbageCollect(t *testing.T) {
	ctx := t.Context()
	appCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	batchSize := uint64(60000)
	integrateEvery := uint64(31343)

	s := &Storage{
		cfg: Config{
			HTTPClient: http.DefaultClient,
			Path:       t.TempDir(),
		},
	}
	sk, vk := mustGenerateKeys(t)

	opts := tessera.NewAppendOptions().
		WithCheckpointInterval(1200*time.Millisecond).
		WithBatching(uint(batchSize), 100*time.Millisecond).
		// Disable GC so we can manually invoke below.
		WithGarbageCollectionInterval(time.Duration(0)).
		WithCheckpointSigner(sk)
	logStorage := &logResourceStorage{
		s:           s,
		entriesPath: opts.EntriesPath(),
	}
	appender, lr, err := s.newAppender(appCtx, logStorage, opts)
	if err != nil {
		t.Fatalf("Appender: %v", err)
	}
	if _, err := appender.publishCheckpoint(ctx, 0, 0); err != nil {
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
		if _, err := s.garbageCollect(ctx, size, 1000, appender.logStorage.entriesPath); err != nil {
			t.Fatalf("garbageCollect: %v", err)
		}

		// Compare any remaining partial resources to the list of places
		// we'd expect them to be, given the tree size.
		wantPartialPrefixes := make(map[string]struct{})
		for _, p := range expectedPartialPrefixes(size, appender.logStorage.entriesPath) {
			wantPartialPrefixes[p] = struct{}{}
		}
		allPartialDirs, err := findAllPartialDirs(t, s.cfg.Path)
		if err != nil {
			t.Fatalf("findAllPartials: %v", err)
		}
		for k := range allPartialDirs {
			if _, ok := wantPartialPrefixes[k]; !ok {
				t.Errorf("Found unwanted partial: %s", k)
			}
		}
	}

	// Stop background appender jobs before running fsck and TempDir cleanup.
	cancel()

	// And finally, for good measure, assert that all the resources implied by the log's checkpoint
	// are present.
	f := fsck.New(vk.Name(), vk, lr, defaultMerkleLeafHasher, fsck.Opts{N: 1})
	if err := f.Check(ctx); err != nil {
		t.Fatalf("FSCK failed: %v", err)
	}
}

func TestGarbageCollectLimit(t *testing.T) {
	ctx := t.Context()
	const (
		maxBundles = 10
		// Enough bundles that a few passes are needed, ending part way through a pass.
		numBundles = 3*(maxBundles+1) + 5
	)
	treeSize := uint64(numBundles * layout.EntryBundleWidth)

	s := &Storage{cfg: Config{Path: t.TempDir()}}
	if err := os.MkdirAll(filepath.Join(s.cfg.Path, stateDir), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	entriesPath := layout.EntriesPath
	// Leave a partial entry bundle and partial tile above each bundle.
	for i := range uint64(numBundles) {
		for _, p := range []string{entriesPath(i, 0) + ".p/1", layout.TilePath(0, i, 0) + ".p/1"} {
			p = filepath.Join(s.cfg.Path, p)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			if err := os.WriteFile(p, []byte("partial"), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}
	}

	var passes []uint64
	for more := true; more; {
		var err error
		if more, err = s.garbageCollect(ctx, treeSize, maxBundles, entriesPath); err != nil {
			t.Fatalf("garbageCollect: %v", err)
		}
		from, err := s.readGCState()
		if err != nil {
			t.Fatalf("readGCState: %v", err)
		}
		passes = append(passes, from)
		if len(passes) > numBundles {
			t.Fatalf("garbageCollect still reports more work after %d passes", len(passes))
		}
	}
	if len(passes) < 2 {
		t.Fatalf("garbage collection completed in %d pass(es), want the limit of %d bundles to force more", len(passes), maxBundles)
	}
	// Every pass but the last must stop at the limit.
	for i, from := range passes[:len(passes)-1] {
		if want := uint64(i+1) * maxBundles * layout.EntryBundleWidth; from != want {
			t.Errorf("pass %d collected up to %d, want %d (passes: %v)", i, from, want, passes)
		}
	}
	if got := passes[len(passes)-1]; got != treeSize {
		t.Errorf("garbage collected up to %d, want %d (passes: %v)", got, treeSize, passes)
	}
	partials, err := findAllPartialDirs(t, s.cfg.Path)
	if err != nil {
		t.Fatalf("findAllPartialDirs: %v", err)
	}
	if len(partials) != 0 {
		t.Errorf("%d partial dirs remain after garbage collection, want 0", len(partials))
	}

	// Nothing left to do.
	if more, err := s.garbageCollect(ctx, treeSize, maxBundles, entriesPath); err != nil || more {
		t.Errorf("garbageCollect on collected tree = %v, %v, want false, nil", more, err)
	}
}

// TestGarbageCollectBacklogDrains exercises garbageCollectBacklog (the body of each job tick), rather than
// garbageCollect directly, with a backlog much larger than a single garbageCollect call will handle (see #1239).
func TestGarbageCollectBacklogDrains(t *testing.T) {
	ctx := t.Context()
	const numBundles = 400
	treeSize := uint64(numBundles * layout.EntryBundleWidth)

	s := &Storage{cfg: Config{Path: t.TempDir()}}
	if err := os.MkdirAll(filepath.Join(s.cfg.Path, stateDir), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	entriesPath := layout.EntriesPath
	for i := range uint64(numBundles) {
		for _, p := range []string{entriesPath(i, 0) + ".p/1", layout.TilePath(0, i, 0) + ".p/1"} {
			p = filepath.Join(s.cfg.Path, p)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			if err := os.WriteFile(p, []byte("partial"), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}
	}
	// The job only needs the size from the published checkpoint, which is not verified.
	cpPath := filepath.Join(s.cfg.Path, layout.CheckpointPath)
	if err := os.MkdirAll(filepath.Dir(cpPath), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	root := base64.StdEncoding.EncodeToString(make([]byte, 32))
	if err := os.WriteFile(cpPath, fmt.Appendf(nil, "example.com/log\n%d\n%s\n", treeSize, root), 0o644); err != nil {
		t.Fatalf("WriteFile(checkpoint): %v", err)
	}

	a := &appender{s: s, logStorage: &logResourceStorage{s: s, entriesPath: entriesPath}}
	// A single tick's worth of work must clear the whole backlog, even though each garbageCollect call is bounded to 100 bundles.
	if err := a.garbageCollectBacklog(ctx, 100); err != nil {
		t.Fatalf("garbageCollectBacklog: %v", err)
	}
	if from, err := s.readGCState(); err != nil {
		t.Fatalf("readGCState: %v", err)
	} else if from != treeSize {
		t.Fatalf("garbage collected up to %d of %d, want the whole backlog", from, treeSize)
	}

	partials, err := findAllPartialDirs(t, s.cfg.Path)
	if err != nil {
		t.Fatalf("findAllPartialDirs: %v", err)
	}
	if len(partials) != 0 {
		t.Errorf("%d partial dirs remain after garbage collection, want 0", len(partials))
	}
}

func TestGarbageCollectOption(t *testing.T) {
	batchSize := uint64(60000)
	integrateEvery := uint64(31343)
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
			appCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			s := &Storage{
				cfg: Config{
					HTTPClient: http.DefaultClient,
					Path:       t.TempDir(),
				},
			}
			sk, vk := mustGenerateKeys(t)

			opts := tessera.NewAppendOptions().
				WithCheckpointInterval(1200*time.Millisecond).
				WithBatching(uint(batchSize), 100*time.Millisecond).
				WithGarbageCollectionInterval(test.withGarbageCollectionInterval).
				WithCheckpointSigner(sk)

			if test.withCTLayout {
				opts.WithCTLayout()
			}

			logStorage := &logResourceStorage{
				s:           s,
				entriesPath: opts.EntriesPath(),
			}
			appender, lr, err := s.newAppender(appCtx, logStorage, opts)
			if err != nil {
				t.Fatalf("Appender: %v", err)
			}
			if _, err := appender.publishCheckpoint(ctx, 0, 0); err != nil {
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
							for _, p := range expectedPartialPrefixes(size, appender.logStorage.entriesPath) {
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
				for _, p := range expectedPartialPrefixes(size, appender.logStorage.entriesPath) {
					wantPartialPrefixes[p] = struct{}{}
				}
				allPartialDirs, err := findAllPartialDirs(t, s.cfg.Path)
				if err != nil {
					t.Fatalf("findAllPartials: %v", err)
				}
				// If gargabe collection is on, no partial tiles other than the ones we expect should be
				// present.
				for k := range allPartialDirs {
					if _, ok := wantPartialPrefixes[k]; !ok && test.withGarbageCollectionInterval > 0 {
						t.Errorf("Found unwanted partial: %s", k)
					}
					delete(wantPartialPrefixes, k)
				}
				for k := range wantPartialPrefixes {
					t.Errorf("Did not find expected partial: %s", k)
				}
			}

			// Stop background appender jobs before running fsck and TempDir cleanup.
			cancel()

			// And finally, for good measure, assert that all the resources implied by the log's checkpoint
			// are present.
			f := fsck.New(vk.Name(), vk, lr, defaultMerkleLeafHasher, fsck.Opts{N: 1})
			if err := f.Check(ctx); err != nil {
				t.Fatalf("FSCK failed: %v", err)
			}
		})
	}
}

func TestPublishTree(t *testing.T) {
	for _, test := range []struct {
		name              string
		publishInterval   time.Duration
		republishInterval time.Duration
		attempts          []time.Duration
		growTree          bool
		wantUpdates       int
	}{
		{
			name:            "publish: works ok",
			publishInterval: 100 * time.Millisecond,
			attempts:        []time.Duration{1 * time.Second},
			growTree:        true,
			wantUpdates:     1,
		}, {
			name:            "publish: too soon, skip update",
			publishInterval: 10 * time.Second,
			growTree:        true,
			attempts:        []time.Duration{100 * time.Millisecond},
			wantUpdates:     0,
		}, {
			name:            "publish: too soon, skip update, but recovers",
			publishInterval: 2 * time.Second,
			growTree:        true,
			attempts:        []time.Duration{100 * time.Millisecond, 2 * time.Second},
			wantUpdates:     1,
		}, {
			name:            "publish: many attempts, eventually one succeeds",
			publishInterval: 1 * time.Second,
			growTree:        true,
			attempts:        []time.Duration{300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond},
			wantUpdates:     1,
		}, {
			name:              "publish: no growth; republish: disabled",
			publishInterval:   100 * time.Millisecond,
			republishInterval: 0,
			growTree:          false,
			attempts:          []time.Duration{100 * time.Millisecond, 100 * time.Millisecond},
			wantUpdates:       0,
		}, {
			name:              "republish: works ok",
			publishInterval:   minCheckpointInterval,
			republishInterval: 100 * time.Millisecond,
			attempts:          []time.Duration{1 * time.Second},
			wantUpdates:       1,
		}, {
			name:              "republish: too soon, skip update",
			publishInterval:   minCheckpointInterval,
			republishInterval: 10 * time.Second,
			attempts:          []time.Duration{100 * time.Millisecond},
			wantUpdates:       0,
		}, {
			name:              "republish: too soon, skip update, but recovers",
			publishInterval:   minCheckpointInterval,
			republishInterval: 2 * time.Second,
			attempts:          []time.Duration{100 * time.Millisecond, 2 * time.Second},
			wantUpdates:       1,
		}, {
			name:              "republish: many attempts, eventually one succeeds",
			publishInterval:   minCheckpointInterval,
			republishInterval: 1 * time.Second,
			attempts:          []time.Duration{300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond},
			wantUpdates:       1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			s := &Storage{
				cfg: Config{
					HTTPClient: http.DefaultClient,
					Path:       t.TempDir(),
				},
			}
			sk, _ := mustGenerateKeys(t)
			opts := tessera.NewAppendOptions().
				WithCheckpointInterval(10*time.Minute). // Prevent tessera from publishing checkpoints on our behalf
				WithBatching(1, minCheckpointInterval).
				WithCheckpointSigner(sk)

			logStorage := &logResourceStorage{
				s:           s,
				entriesPath: opts.EntriesPath(),
			}
			appender, lr, err := s.newAppender(ctx, logStorage, opts)
			if err != nil {
				t.Fatalf("Appender: %v", err)
			}
			cpInfo, err := s.stat(layout.CheckpointPath)
			if err != nil {
				t.Fatalf("stat: %v", err)
			}
			pubAt := cpInfo.ModTime()

			// Add time as an extension line on the checkpoint so we can easily tell when it's been updated.
			appender.newCP = func(_ context.Context, size uint64, hash []byte) ([]byte, error) {
				return fmt.Appendf(nil, "origin\n%d\n%x\n%d\n,", size, hash, time.Now().Unix()), nil
			}

			if _, err := appender.publishCheckpoint(ctx, test.publishInterval, test.republishInterval); err != nil {
				t.Fatalf("publishTree: %v", err)
			}

			updatesSeen := 0
			cpOld, err := lr.ReadCheckpoint(ctx)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("ReadCheckpoint: %v", err)
			}

			if test.growTree {
				// Fake the tree growing here - we don't want Tessera creating a new checkpoint for us, as we'll do that
				// manually below.
				if err := appender.s.writeTreeState(ctx, 1, []byte("root)")); err != nil {
					t.Fatalf("writeTreeState: %v", err)
				}
			}

			for _, d := range test.attempts {
				time.Sleep(d)
				nextPubAt, err := appender.publishCheckpoint(ctx, test.publishInterval, test.republishInterval)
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
				cpNew, err := lr.ReadCheckpoint(ctx)
				if err != nil {
					t.Fatalf("ReadCheckpoint: %v", err)
				}
				if !bytes.Equal(cpOld, cpNew) {
					updatesSeen++
					cpInfo, err := s.stat(layout.CheckpointPath)
					if err != nil {
						t.Fatalf("stat: %v", err)
					}
					pubAt = cpInfo.ModTime()
					cpOld = cpNew
				}
			}
			if updatesSeen != test.wantUpdates {
				t.Fatalf("Saw %d updates, want %d", updatesSeen, test.wantUpdates)
			}
		})
	}
}

func findAllPartialDirs(t *testing.T, root string) (map[string]struct{}, error) {
	t.Helper()
	if !strings.HasSuffix(root, "/") {
		root += "/"
	}

	dirs := make(map[string]struct{})
	f := func(path string, d os.DirEntry, err error) error {
		if d.IsDir() && strings.Contains(d.Name(), ".p") {
			dirs[strings.TrimPrefix(path, root)] = struct{}{}
		}
		return nil
	}
	return dirs, filepath.WalkDir(root, f)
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
				r = append(r, entriesPath(idx, 0)+".p")
			}
			r = append(r, layout.TilePath(l, idx, 0)+".p")
		}
	}
	return r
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

func TestWriteTileNoSymlinks(t *testing.T) {
	ctx := t.Context()

	// Helper to check if a file path is a symlink.
	isSymlink := func(p string) bool {
		fi, err := os.Lstat(p)
		if err != nil {
			return false
		}
		return fi.Mode()&os.ModeSymlink != 0
	}

	tempDir := t.TempDir()
	s := &Storage{
		cfg: Config{
			HTTPClient: http.DefaultClient,
			Path:       tempDir,
		},
	}
	lrs := &logResourceStorage{
		s:           s,
		entriesPath: tessera.NewAppendOptions().EntriesPath(),
	}

	// 1. Write a partial tile
	if err := lrs.writeTile(ctx, 0, 0, 1, []byte("partial")); err != nil {
		t.Fatalf("writeTile (partial): %v", err)
	}

	// 2. Write the full tile
	if err := lrs.writeTile(ctx, 0, 0, 0, []byte("full")); err != nil {
		t.Fatalf("writeTile (full): %v", err)
	}

	partialPath := filepath.Join(tempDir, layout.TilePath(0, 0, 1))
	if isSymlink(partialPath) {
		t.Fatalf("partial tile was converted to a symlink; expected it to remain a regular file")
	}

	// Try reading the file contents.
	content, err := os.ReadFile(partialPath)
	if err != nil {
		t.Fatalf("failed to read partial tile: %v", err)
	}
	if string(content) != "partial" {
		t.Fatalf("expected partial tile content to remain 'partial', got %q", string(content))
	}
}

func TestCreateTemp_ErrorReturns(t *testing.T) {
	tempDir := t.TempDir()
	nonExistentDir := filepath.Join(tempDir, "nonexistent-subdir")
	prefix := filepath.Join(nonExistentDir, "prefix")

	done := make(chan struct{})
	var err error
	var name string

	go func() {
		name, err = createTemp(prefix, []byte("test data"))
		close(done)
	}()

	select {
	case <-done:
		if err == nil {
			t.Errorf("expected error opening file in non-existent directory, got nil (file: %s)", name)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Test timed out: createTemp is likely in an infinite loop")
	}
}

func TestFlockLockingCorrectness(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()

	// Create the state directory where locks are placed
	if err := os.MkdirAll(filepath.Join(dir, ".state"), 0755); err != nil {
		t.Fatal(err)
	}

	s1 := &Storage{
		cfg: Config{
			HTTPClient: http.DefaultClient,
			Path:       dir,
		},
	}
	s2 := &Storage{
		cfg: Config{
			HTTPClient: http.DefaultClient,
			Path:       dir,
		},
	}

	lockName := "test.lock"
	outputPath := filepath.Join(dir, "output.txt")

	startedA := make(chan struct{})
	proceedA := make(chan struct{})
	tryingB := make(chan struct{})
	doneB := make(chan struct{})

	// Worker A
	go func() {
		unlock1, err := s1.lockFile(ctx, lockName)
		if err != nil {
			t.Errorf("s1.lockFile failed: %v", err)
			return
		}
		close(startedA)
		<-proceedA

		// Append "A"
		f, err := os.OpenFile(outputPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			t.Errorf("Worker A failed to open output file: %v", err)
			_ = unlock1()
			return
		}
		if _, err := f.WriteString("A\n"); err != nil {
			t.Errorf("Worker A failed to write output: %v", err)
		}
		_ = f.Close()
		_ = unlock1()
	}()

	// Worker B
	go func() {
		<-startedA
		close(tryingB)
		unlock2, err := s2.lockFile(ctx, lockName)
		if err != nil {
			t.Errorf("s2.lockFile failed: %v", err)
			return
		}
		defer func() {
			_ = unlock2()
			close(doneB)
		}()

		// Append "B"
		f, err := os.OpenFile(outputPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			t.Errorf("Worker B failed to open output file: %v", err)
			return
		}
		if _, err := f.WriteString("B\n"); err != nil {
			t.Errorf("Worker B failed to write output: %v", err)
		}
		_ = f.Close()
	}()

	// Coordinator
	select {
	case <-startedA:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker A failed to start and lock")
	}

	select {
	case <-tryingB:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker B failed to start")
	}

	// Sleep briefly to allow Worker B to reach the lockFile call.
	// Under BSD flock, Worker B MUST block and should not finish yet.
	time.Sleep(100 * time.Millisecond)

	select {
	case <-doneB:
		t.Fatal("Worker B finished prematurely; lock did not block same-process concurrent access")
	default:
		// Expected: Worker B is blocked waiting for Worker A to release the lock.
	}

	// Let Worker A proceed and unlock
	close(proceedA)

	// Worker B should now unblock, acquire the lock, write "B", and finish.
	select {
	case <-doneB:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker B timed out waiting to acquire lock")
	}

	// Verify the final write sequence was correct: A then B
	content, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read output file: %v", err)
	}

	expected := "A\nB\n"
	if string(content) != expected {
		t.Fatalf("expected output file to contain %q, got %q (serialization failed)", expected, string(content))
	}
}

func TestOverwrite_CleanupOnRenameFailure(t *testing.T) {
	tmpDir := t.TempDir()
	targetDir := filepath.Join(tmpDir, "target_dir")
	if err := os.Mkdir(targetDir, 0755); err != nil {
		t.Fatal(err)
	}
	err := overwrite(targetDir, []byte("some data"))
	if err == nil {
		t.Fatal("expected overwrite to fail when target is a directory")
	}
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != "target_dir" {
			t.Errorf("found unexpected file/dir after failure: %s", entry.Name())
		}
	}
}

func TestMirrorWriter_IntegrateBundles(t *testing.T) {
	baseBundle := &api.EntryBundle{
		Entries: [][]byte{[]byte("entry1"), []byte("entry2")},
	}

	bundlesFunc := func(b *api.EntryBundle) func(yield func(*api.EntryBundle, error) bool) {
		return func(yield func(*api.EntryBundle, error) bool) {
			yield(b, nil)
		}
	}

	for _, tc := range []struct {
		name         string
		bundleIdx    uint64
		bundle       *api.EntryBundle
		expectedSize uint64
		wantErr      bool
		errSubstring string
	}{
		{
			name:         "integrate bundle with common prefix (extend)",
			bundleIdx:    0,
			bundle:       &api.EntryBundle{Entries: append(append([][]byte{}, baseBundle.Entries...), []byte("entry3"))},
			expectedSize: 3,
		},
		{
			name:         "re-integrate base bundle (idempotency)",
			bundleIdx:    0,
			bundle:       baseBundle,
			expectedSize: 2,
		},
		{
			name:         "re-integrate modified basebundle (conflict error)",
			bundleIdx:    0,
			bundle:       &api.EntryBundle{Entries: append(append([][]byte{}, baseBundle.Entries[:len(baseBundle.Entries)-1]...), []byte("entry2_modified"))},
			wantErr:      true,
			errSubstring: "different contents",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Storage{
				cfg: Config{
					HTTPClient: http.DefaultClient,
					Path:       t.TempDir(),
				},
			}
			opts := tessera.NewMirrorOptions()
			ctx := t.Context()
			mw, _, err := s.MirrorWriter(ctx, opts)
			if err != nil {
				t.Fatalf("MirrorWriter: %v", err)
			}

			// Set up the storage with the base bundle.
			if size, _, err := mw.IntegrateBundles(ctx, 0, bundlesFunc(baseBundle)); err != nil {
				t.Fatalf("Failed to set up test, IntegrateBundles: %v", err)
			} else if size != uint64(len(baseBundle.Entries)) {
				t.Fatalf("Failed to set up test, expected size %d, got %d", len(baseBundle.Entries), size)
			}

			// Now run the test case.
			size, _, err := mw.IntegrateBundles(ctx, tc.bundleIdx, bundlesFunc(tc.bundle))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.errSubstring)
				}
				if !strings.Contains(err.Error(), tc.errSubstring) {
					t.Fatalf("expected error containing %q, got %v", tc.errSubstring, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if size != tc.expectedSize {
				t.Fatalf("got size %d, want %d", size, tc.expectedSize)
			}
		})
	}
}

func TestMirrorWriter_UpdateCheckpointGeometry(t *testing.T) {
	ctx := t.Context()
	s := &Storage{
		cfg: Config{
			Path: t.TempDir(),
		},
	}
	opts := tessera.NewMirrorOptions()
	mw, lr, err := s.MirrorWriter(ctx, opts)
	if err != nil {
		t.Fatalf("MirrorWriter: %v", err)
	}

	// Create 66000 entries to span multiple tile levels and multiple tiles at level 1.
	const treeSize = 66000
	size, _, err := mw.IntegrateBundles(ctx, 0, generateBundles(t, treeSize))
	if err != nil {
		t.Fatalf("IntegrateBundles: %v", err)
	}
	if size != treeSize {
		t.Fatalf("expected integrated size %d, got %d", treeSize, size)
	}

	for _, test := range []struct {
		size uint64
		// wantRHSizes[l] is the expected node count for the rightmost tile at level l:
		//   - 1..255: partial tile with that many nodes (read via .p/N)
		//   - 256:    full tile (read via p=0, asserting 256 nodes)
		//   - 0:      no tile exists at this coordinate for this checkpoint (asserts full tile file is absent)
		wantRHSizes []int
	}{
		{0, []int{}},
		{1, []int{1}},
		{129, []int{129}},
		{256, []int{256, 1}},
		{300, []int{44, 1}},
		{600, []int{88, 2}},
		{65536, []int{256, 256, 1}},
		{65537, []int{1, 0, 1}},
		{66000, []int{208, 1, 1}},
	} {
		t.Run(fmt.Sprintf("size_%d", test.size), func(t *testing.T) {
			h := make([]byte, 32)
			cpStr1 := fmt.Sprintf("origin\n%d\n%s\nsig\n", test.size, base64.StdEncoding.EncodeToString(h))
			if err := mw.UpdateCheckpoint(ctx, func(old []byte) ([]byte, error) {
				return []byte(cpStr1), nil
			}); err != nil {
				t.Fatalf("UpdateCheckpoint (size %d): %v", test.size, err)
			}

			if test.size == 0 {
				return
			}

			idx := (test.size - 1) / layout.EntryBundleWidth
			p := uint8(test.wantRHSizes[0])
			eb := mustReadEntryBundle(t, lr, idx, p)
			if l := len(eb.Entries); l != test.wantRHSizes[0] {
				t.Fatalf("expected %d entries in partial bundle %d.%d, got %d", test.wantRHSizes[0], idx, p, l)
			}

			// Verify the existence/correctness of the partial tiles for the given size,
			// and ensure that full tiles whose range extends beyond the tree are not created.
			for level, wantNodes := range test.wantRHSizes {
				fullTilePath := layout.TilePath(uint64(level), idx, 0)
				treeP := layout.PartialTileSize(uint64(level), idx, treeSize)

				if wantNodes == 0 {
					// Tile does not exist at this checkpoint size.
					// A full tile _may_ legitimately exist in the tree if it's large enough.
					// However, since our treeSize is 66000 we know that one cannot be present for
					// these test cases, so we'll assert that it doesn't exist in order to verify that we
					// haven't incorrectly created one.
					if fi, err := os.Stat(filepath.Join(s.cfg.Path, fullTilePath)); err == nil {
						t.Fatalf("Level %d tile %d: full tile %s should not exist for size %d (found %d bytes)", level, idx, fullTilePath, test.size, fi.Size())
					} else if !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("Failed to stat %s: %v", fullTilePath, err)
					}
				} else {
					tile := mustReadTile(t, lr, uint64(level), idx, uint8(wantNodes))
					if len(tile.Nodes) != wantNodes {
						t.Errorf("Expected %d nodes in partial tile %d/%d.%d, got %d", wantNodes, level, idx, uint8(wantNodes), len(tile.Nodes))
					}
					// If the integrated tree does not have a full tile at this position (treeP > 0),
					// no full tile file should have been written.
					if treeP > 0 {
						if fi, err := os.Stat(filepath.Join(s.cfg.Path, fullTilePath)); err == nil {
							t.Errorf("Level %d tile %d: full tile %s should not exist for size %d (found %d bytes)", level, idx, fullTilePath, test.size, fi.Size())
						} else if !errors.Is(err, os.ErrNotExist) {
							t.Fatalf("Failed to stat %s: %v", fullTilePath, err)
						}
					}
				}
				idx >>= layout.TileHeight
			}
		})
	}
}

func mustReadTile(t *testing.T, lr tessera.LogReader, level, idx uint64, p uint8) *api.HashTile {
	t.Helper()
	d, err := lr.ReadTile(t.Context(), level, idx, p)
	if err != nil {
		t.Fatalf("failed to read tile: %v", err)
	}
	tile := &api.HashTile{}
	if err := tile.UnmarshalText(d); err != nil {
		t.Fatalf("failed to unmarshal tile: %v", err)
	}
	return tile
}

func mustReadEntryBundle(t *testing.T, lr tessera.LogReader, idx uint64, p uint8) *api.EntryBundle {
	t.Helper()
	d, err := lr.ReadEntryBundle(t.Context(), idx, p)
	if err != nil {
		t.Fatalf("failed to read entry bundle: %v", err)
	}
	eb := &api.EntryBundle{}
	if err := eb.UnmarshalText(d); err != nil {
		t.Fatalf("failed to unmarshal entry bundle: %v", err)
	}
	return eb
}

func BenchmarkMarshalTlogEntryBundle(b *testing.B) {
	for _, entrySize := range []int{32, 128, 1024} {
		b.Run(fmt.Sprintf("entrySize=%dB", entrySize), func(b *testing.B) {
			bundle := &api.EntryBundle{
				Entries: make([][]byte, layout.EntryBundleWidth),
			}
			for i := range bundle.Entries {
				bundle.Entries[i] = bytes.Repeat([]byte("a"), entrySize)
			}
			b.ReportAllocs()
			b.SetBytes(int64(layout.EntryBundleWidth * entrySize))
			b.ResetTimer()
			for b.Loop() {
				res, err := marshalTlogEntryBundle(bundle)
				if err != nil {
					b.Fatal(err)
				}
				_ = res
			}
		})
	}
}

func generateBundles(t *testing.T, totalEntries int) iter.Seq2[*api.EntryBundle, error] {
	t.Helper()

	return func(yield func(*api.EntryBundle, error) bool) {
		remaining := totalEntries

		N := 0
		for remaining > 0 {
			count := min(remaining, layout.EntryBundleWidth)
			entries := make([][]byte, count)
			for i := range entries {
				entries[i] = fmt.Appendf(nil, "entry %d", N+i)
			}
			if !yield(&api.EntryBundle{Entries: entries}, nil) {
				return
			}
			remaining -= count
			N += count
		}
	}
}

func TestMkdirAllSymlink(t *testing.T) {
	base := t.TempDir()

	realDir := filepath.Join(base, "real_dir")
	if err := os.Mkdir(realDir, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	dirLink := filepath.Join(base, "dir_link")
	if err := os.Symlink(realDir, dirLink); err != nil {
		t.Fatalf("Symlink(dir): %v", err)
	}
	relDirLink := filepath.Join(base, "rel_dir_link")
	if err := os.Symlink("real_dir", relDirLink); err != nil {
		t.Fatalf("Symlink(rel dir): %v", err)
	}

	realFile := filepath.Join(base, "real_file")
	if err := os.WriteFile(realFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fileLink := filepath.Join(base, "file_link")
	if err := os.Symlink(realFile, fileLink); err != nil {
		t.Fatalf("Symlink(file): %v", err)
	}

	danglingLink := filepath.Join(base, "dangling_link")
	if err := os.Symlink(filepath.Join(base, "missing"), danglingLink); err != nil {
		t.Fatalf("Symlink(dangling): %v", err)
	}

	loopLink := filepath.Join(base, "loop_link")
	if err := os.Symlink(loopLink, loopLink); err != nil {
		t.Fatalf("Symlink(loop): %v", err)
	}

	for _, tc := range []struct {
		name    string
		path    string
		wantErr bool
	}{
		{
			name: "nested dirs under symlinked ancestor",
			path: filepath.Join(dirLink, "mylog", ".state"),
		},
		{
			name: "nested dirs under relative symlinked ancestor",
			path: filepath.Join(relDirLink, "relog", ".state"),
		},
		{
			name: "existing symlink to directory",
			path: dirLink,
		},
		{
			name: "existing symlink to directory with trailing slash",
			path: dirLink + string(filepath.Separator),
		},
		{
			name:    "symlink to file",
			path:    fileLink,
			wantErr: true,
		},
		{
			name:    "subdir under symlink to file",
			path:    filepath.Join(fileLink, "sub"),
			wantErr: true,
		},
		{
			name:    "dangling symlink",
			path:    danglingLink,
			wantErr: true,
		},
		{
			name:    "subdir under dangling symlink",
			path:    filepath.Join(danglingLink, "sub"),
			wantErr: true,
		},
		{
			name:    "symlink loop",
			path:    loopLink,
			wantErr: true,
		},
		{
			name:    "subdir under symlink loop",
			path:    filepath.Join(loopLink, "sub"),
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := mkdirAll(tc.path, dirPerm)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("mkdirAll(%q) = nil, want error", tc.path)
				}
				if errors.Is(err, os.ErrExist) {
					t.Fatalf("mkdirAll(%q) error = %v; must not wrap os.ErrExist", tc.path, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("mkdirAll(%q) unexpected error: %v", tc.path, err)
			}
			fi, err := os.Stat(tc.path)
			if err != nil {
				t.Fatalf("Stat(%q): %v", tc.path, err)
			}
			if !fi.IsDir() {
				t.Fatalf("%q is not a directory", tc.path)
			}
		})
	}
}
