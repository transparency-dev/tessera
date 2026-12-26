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

package tessera

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/transparency-dev/tessera/api/layout"
)

func TestNewCopier_ZeroWorkersReturnsError(t *testing.T) {
	if _, err := newCopier(0, nil, nil, nil); err == nil {
		t.Fatal("newCopier(0, ...) = nil error, want error")
	}
}

func TestCopier_CallerCancelReturnsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	setBundle := func(context.Context, uint64, uint8, []byte) error {
		return nil
	}
	// The callbacks ignore ctx and succeed, so cancellation is detected by the copier loops rather than the callbacks.
	getEntries := func(context.Context, uint64, uint8) ([]byte, error) {
		cancel()
		return []byte("bundle"), nil
	}
	c, err := newCopier(1, setBundle, getEntries, nil)
	if err != nil {
		t.Fatalf("newCopier: %v", err)
	}

	if err := c.Copy(ctx, 0, 1000*layout.EntryBundleWidth); !errors.Is(err, context.Canceled) {
		t.Errorf("Copy() = %v, want error wrapping %v", err, context.Canceled)
	}
}

func TestCopier_WorkerErrorCancelsPopulateAndSiblings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		setBundle := func(context.Context, uint64, uint8, []byte) error {
			return nil
		}
		getEntries := func(ctx context.Context, idx uint64, _ uint8) ([]byte, error) {
			if idx == 0 {
				return nil, errors.New("fetch error")
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		c, err := newCopier(2, setBundle, getEntries, nil)
		if err != nil {
			t.Fatalf("newCopier: %v", err)
		}

		err = c.Copy(ctx, 0, 6*layout.EntryBundleWidth)
		if err == nil || !strings.Contains(err.Error(), "fetch error") {
			t.Errorf("Copy() = %v, want error containing %q", err, "fetch error")
		}

		closed := false
		for range cap(c.todo) + 1 {
			select {
			case _, ok := <-c.todo:
				if !ok {
					closed = true
				}
			default:
			}
			if closed {
				break
			}
		}
		if !closed {
			t.Errorf("copier work channel still open after Copy returned error; populateWork leaked")
			for range c.todo {
			}
		}
	})
}

// TestCopier_PartialBundleFirst checks that each bundle is copied once, and the
// partial one first: the source log may delete it when it grows.
func TestCopier_PartialBundleFirst(t *testing.T) {
	const w = layout.EntryBundleWidth
	for _, test := range []struct {
		name     string
		from, to uint64
		want     []bundle
	}{
		{name: "partial bundle", to: 2*w + 10, want: []bundle{{2, 10}, {0, 0}, {1, 0}}},
		{name: "only a partial bundle", to: 10, want: []bundle{{0, 10}}},
		{name: "no partial bundle", to: 2 * w, want: []bundle{{0, 0}, {1, 0}}},
		{name: "from within the partial bundle", from: w + 5, to: w + 10, want: []bundle{{1, 10}}},
		{name: "from within a full bundle", from: 5, to: w + 10, want: []bundle{{1, 10}, {0, 0}}},
		{name: "nothing to copy", from: w + 10, to: w + 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			var got []bundle
			getEntries := func(_ context.Context, index uint64, partial uint8) ([]byte, error) {
				got = append(got, bundle{Index: index, Partial: partial})
				return make([]byte, partial), nil
			}
			setBundle := func(context.Context, uint64, uint8, []byte) error { return nil }
			// A bundle here is one byte per entry.
			hasher := func(b []byte) ([][]byte, error) { return make([][]byte, len(b)), nil }
			c, err := newCopier(1, setBundle, getEntries, hasher)
			if err != nil {
				t.Fatalf("newCopier: %v", err)
			}
			if err := c.Copy(t.Context(), test.from, test.to); err != nil {
				t.Fatalf("Copy: %v", err)
			}
			if !slices.Equal(got, test.want) {
				t.Errorf("copied bundles %v, want %v", got, test.want)
			}
		})
	}
}
