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

package ctonly

import (
	"crypto/sha256"
	"testing"
)

func TestSerializedLen(t *testing.T) {
	for _, test := range []struct {
		name  string
		entry Entry
	}{
		{
			name:  "cert: empty",
			entry: Entry{},
		}, {
			name:  "cert",
			entry: Entry{Timestamp: 1234, Certificate: []byte("I'm a cert")},
		}, {
			name: "cert: with chain",
			entry: Entry{
				Timestamp:         1234,
				Certificate:       make([]byte, 2048),
				FingerprintsChain: [][32]byte{{1}, {2}, {3}},
			},
		}, {
			// These fields are only serialised for precerts, so must not be counted here.
			name: "cert: ignores precert-only fields",
			entry: Entry{
				Certificate:    []byte("I'm a cert"),
				Precertificate: []byte("I should be ignored"),
				IssuerKeyHash:  make([]byte, sha256.Size),
			},
		}, {
			name:  "precert: empty",
			entry: Entry{IsPrecert: true},
		}, {
			name: "precert",
			entry: Entry{
				Timestamp:      1234,
				IsPrecert:      true,
				IssuerKeyHash:  make([]byte, sha256.Size),
				Certificate:    []byte("I'm a TBS"),
				Precertificate: []byte("I'm a precert"),
			},
		}, {
			name: "precert: with chain",
			entry: Entry{
				Timestamp:         1234,
				IsPrecert:         true,
				IssuerKeyHash:     make([]byte, sha256.Size),
				Certificate:       make([]byte, 1024),
				Precertificate:    make([]byte, 2048),
				FingerprintsChain: [][32]byte{{1}, {2}, {3}},
			},
		}, {
			name: "cert: largest serialisable",
			entry: Entry{
				Certificate:       make([]byte, 1<<24-1),
				FingerprintsChain: make([][32]byte, (1<<16-1)/sha256.Size),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := test.entry.SerializedLen()
			// The serialised size must be the same regardless of the index assigned to the entry.
			for _, idx := range []uint64{0, 1, 1 << 20, 1<<40 - 1} {
				if want := uint(len(test.entry.LeafData(idx))); got != want {
					t.Errorf("SerializedLen() = %d, want %d (len(LeafData(%d)))", got, want, idx)
				}
			}
		})
	}
}

func TestSerializedLenUnserialisable(t *testing.T) {
	// SerializedLen must be usable to reject entries which are too large for LeafData to serialise.
	for _, test := range []struct {
		name  string
		entry Entry
		want  uint
	}{
		{
			name:  "cert too large for length prefix",
			entry: Entry{Certificate: make([]byte, 1<<24)},
			want:  8 + 2 + 3 + 1<<24 + extensionsLen + 2,
		}, {
			name:  "precert too large for length prefix",
			entry: Entry{IsPrecert: true, IssuerKeyHash: make([]byte, sha256.Size), Precertificate: make([]byte, 1<<24)},
			want:  8 + 2 + sha256.Size + 3 + extensionsLen + 3 + 1<<24 + 2,
		}, {
			name:  "fingerprints too large for length prefix",
			entry: Entry{FingerprintsChain: make([][32]byte, 1<<16/sha256.Size)},
			want:  8 + 2 + 3 + extensionsLen + 2 + 1<<16,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.entry.SerializedLen(); got != test.want {
				t.Errorf("SerializedLen() = %d, want %d", got, test.want)
			}
		})
	}
}
