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
	"fmt"
	"testing"
)

func TestEntryMarshalBundleDelegates(t *testing.T) {
	const wantIdx = uint64(143)
	wantBundle := fmt.Appendf(nil, "Yes %d", wantIdx)

	e := NewEntry([]byte("this is data"))
	e.marshalForBundle = func(gotIdx uint64) []byte {
		if gotIdx != wantIdx {
			t.Fatalf("Got idx %d, want %d", gotIdx, wantIdx)
		}
		return wantBundle
	}

	if got, want := e.MarshalBundleData(wantIdx), wantBundle; !bytes.Equal(got, want) {
		t.Fatalf("Got %q, want %q", got, want)
	}
}

func TestEntrySize(t *testing.T) {
	for _, test := range []struct {
		desc string
		data []byte
	}{
		{
			desc: "nil",
			data: nil,
		}, {
			desc: "empty",
			data: []byte{},
		}, {
			desc: "non-empty",
			data: []byte("hello tessera"),
		}, {
			desc: "large",
			data: make([]byte, 64<<10),
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			e := NewEntry(test.data)
			if got, want := e.Size(), uint(len(test.data)); got != want {
				t.Errorf("Size() = %d, want %d", got, want)
			}
		})
	}
}

func TestEntryIdentity(t *testing.T) {
	for _, test := range []struct {
		desc  string
		entry *Entry
		want  []byte
	}{
		{
			desc:  "zero value",
			entry: &Entry{},
			want:  nil,
		}, {
			desc:  "empty",
			entry: NewEntry(nil),
			want:  identityHash(nil),
		}, {
			desc:  "non-empty",
			entry: NewEntry([]byte("hello tessera")),
			want:  identityHash([]byte("hello tessera")),
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			got := test.entry.Identity()
			if !bytes.Equal(got, test.want) {
				t.Errorf("Identity() = %x, want %x", got, test.want)
			}
			// Calling Identity a second time should return the same cached value.
			if got2 := test.entry.Identity(); !bytes.Equal(got2, got) {
				t.Errorf("second Identity() = %x, want %x", got2, got)
			}
		})
	}
}
