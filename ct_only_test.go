// Copyright 2024 Google LLC. All Rights Reserved.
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
	"errors"
	"fmt"
	"testing"

	"github.com/transparency-dev/tessera/ctonly"
)

func TestCTEntriesPath(t *testing.T) {
	for _, test := range []struct {
		N        uint64
		p        uint8
		wantPath string
	}{
		{
			N:        0,
			wantPath: "tile/data/000",
		},
		{
			N:        0,
			p:        8,
			wantPath: "tile/data/000.p/8",
		}, {
			N:        255,
			wantPath: "tile/data/255",
		}, {
			N:        255,
			p:        253,
			wantPath: "tile/data/255.p/253",
		}, {
			N:        256,
			wantPath: "tile/data/256",
		}, {
			N:        123456789000,
			wantPath: "tile/data/x123/x456/x789/000",
		},
	} {
		desc := fmt.Sprintf("N %d", test.N)
		t.Run(desc, func(t *testing.T) {
			gotPath := ctEntriesPath(test.N, test.p)
			if gotPath != test.wantPath {
				t.Errorf("got file %q want %q", gotPath, test.wantPath)
			}
		})
	}
}

var (
	testCert              = []byte("I am a Certificate")
	testPrecert           = []byte("I am a Precertificate")
	testPrecertTBS        = []byte("I am a Precertificate TBS")
	testIssuerKeyHash     = sha256.Sum256([]byte("I'm an IssuerKey"))
	testFingerprintsChain = [][32]byte{
		sha256.Sum256([]byte("one")),
		sha256.Sum256([]byte("two")),
	}
)

func TestCTIdentityHasher(t *testing.T) {
	for _, test := range []struct {
		name    string
		entries []ctonly.Entry
	}{
		{
			name: "Single Certificate",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         false,
					Certificate:       testCert,
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
		{
			name: "Single Preertificate",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         true,
					Certificate:       testPrecertTBS,
					Precertificate:    testPrecert,
					IssuerKeyHash:     testIssuerKeyHash[:],
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
		{
			name: "Mixed bag",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         true,
					Certificate:       testPrecertTBS,
					Precertificate:    testPrecert,
					IssuerKeyHash:     testIssuerKeyHash[:],
					FingerprintsChain: testFingerprintsChain,
				}, {
					Timestamp:         1234,
					IsPrecert:         false,
					Certificate:       testCert,
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			bundle := []byte{}
			wantIDs := [][]byte{}
			for _, e := range test.entries {
				bundle = append(bundle, e.LeafData(123)...)
				wantIDs = append(wantIDs, e.Identity())
			}

			gotIDs, gotErr := ctBundleIDHasher(bundle)
			if gotErr != nil {
				t.Fatalf("ctBundleIDHasher: %v", gotErr)
			}
			if lg, lw := len(gotIDs), len(wantIDs); lg != lw {
				t.Fatalf("got %d hashes, want %d", lg, lw)
			}
			for i := range gotIDs {
				if !bytes.Equal(gotIDs[i], wantIDs[i]) {
					t.Fatalf("%d: got ID hash %x, want %x", i, gotIDs[i], wantIDs[i])
				}
			}

		})
	}
}

func TestCTMerkleLeafHasher(t *testing.T) {
	for _, test := range []struct {
		name    string
		entries []ctonly.Entry
	}{
		{
			name: "Single Certificate",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         false,
					Certificate:       testCert,
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
		{
			name: "Single Preertificate",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         true,
					Certificate:       testPrecertTBS,
					Precertificate:    testPrecert,
					IssuerKeyHash:     testIssuerKeyHash[:],
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
		{
			name: "Mixed bag",
			entries: []ctonly.Entry{
				{
					Timestamp:         1234,
					IsPrecert:         true,
					Certificate:       testPrecertTBS,
					Precertificate:    testPrecert,
					IssuerKeyHash:     testIssuerKeyHash[:],
					FingerprintsChain: testFingerprintsChain,
				}, {
					Timestamp:         1234,
					IsPrecert:         false,
					Certificate:       testCert,
					FingerprintsChain: testFingerprintsChain,
				},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			bundle := []byte{}
			wantIDs := [][]byte{}
			for _, e := range test.entries {
				bundle = append(bundle, e.LeafData(123)...)
				wantIDs = append(wantIDs, e.MerkleLeafHash(123))
			}

			gotIDs, gotErr := ctMerkleLeafHasher(bundle)
			if gotErr != nil {
				t.Fatalf("ctMerkleLeafHasher: %v", gotErr)
			}
			if lg, lw := len(gotIDs), len(wantIDs); lg != lw {
				t.Fatalf("got %d hashes, want %d", lg, lw)
			}
			for i := range gotIDs {
				if !bytes.Equal(gotIDs[i], wantIDs[i]) {
					t.Fatalf("%d: got ID hash %x, want %x", i, gotIDs[i], wantIDs[i])
				}
			}

		})
	}
}

type fakeAppendDriver struct {
	add AddFn
}

func (d *fakeAppendDriver) Appender(_ context.Context, _ *AppendOptions) (*Appender, LogReader, error) {
	return &Appender{Add: d.add}, &fakeLogReader{}, nil
}

func TestCTEntrySizeLimit(t *testing.T) {
	// Work out the serialisation overhead for each entry type so the cases below can sit exactly on the limit.
	certOverhead := ctonly.Entry{}.SerializedLen()
	precertOverhead := ctonly.Entry{IsPrecert: true, IssuerKeyHash: make([]byte, sha256.Size)}.SerializedLen()
	signer := mustCreateSigner(t, testSignerKey)

	for _, test := range []struct {
		name    string
		entry   *ctonly.Entry
		wantErr bool
	}{
		{
			name:  "cert: small",
			entry: &ctonly.Entry{Certificate: make([]byte, 2048)},
		}, {
			name:  "cert: == limit",
			entry: &ctonly.Entry{Certificate: make([]byte, ctEntrySizeLimit-certOverhead)},
		}, {
			name:    "cert: > limit",
			entry:   &ctonly.Entry{Certificate: make([]byte, ctEntrySizeLimit-certOverhead+1)},
			wantErr: true,
		}, {
			name:    "cert: padded well beyond limit",
			entry:   &ctonly.Entry{Certificate: make([]byte, 390<<10)},
			wantErr: true,
		}, {
			name: "precert: == limit",
			entry: &ctonly.Entry{
				IsPrecert:      true,
				IssuerKeyHash:  make([]byte, sha256.Size),
				Certificate:    make([]byte, 1024),
				Precertificate: make([]byte, ctEntrySizeLimit-precertOverhead-1024),
			},
		}, {
			name: "precert: > limit",
			entry: &ctonly.Entry{
				IsPrecert:      true,
				IssuerKeyHash:  make([]byte, sha256.Size),
				Certificate:    make([]byte, 1024),
				Precertificate: make([]byte, ctEntrySizeLimit-precertOverhead-1024+1),
			},
			wantErr: true,
		}, {
			name: "precert: TBS and precert individually under limit, but over when combined",
			entry: &ctonly.Entry{
				IsPrecert:      true,
				IssuerKeyHash:  make([]byte, sha256.Size),
				Certificate:    make([]byte, 200<<10),
				Precertificate: make([]byte, 200<<10),
			},
			wantErr: true,
		}, {
			// Entries this large can't be serialised at all, they must be rejected cleanly rather than causing a panic.
			name:    "cert: too large for uint24 length prefix",
			entry:   &ctonly.Entry{Certificate: make([]byte, 1<<24)},
			wantErr: true,
		}, {
			name: "cert: fingerprints chain pushes entry over limit",
			entry: &ctonly.Entry{
				Certificate:       make([]byte, ctEntrySizeLimit-certOverhead),
				FingerprintsChain: make([][32]byte, 1),
			},
			wantErr: true,
		}, {
			name: "cert: chain length == limit",
			entry: &ctonly.Entry{
				Certificate:       make([]byte, 1024),
				FingerprintsChain: make([][32]byte, ctMaxChainLen),
			},
		}, {
			name: "cert: chain length > limit",
			entry: &ctonly.Entry{
				Certificate:       make([]byte, 1024),
				FingerprintsChain: make([][32]byte, ctMaxChainLen+1),
			},
			wantErr: true,
		}, {
			name: "cert: chain length too large for uint16 length prefix",
			entry: &ctonly.Entry{
				Certificate:       make([]byte, 1024),
				FingerprintsChain: make([][32]byte, 1<<16/sha256.Size),
			},
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The underlying driver and any inner decorators (such as antispam) should only ever see
			// entries which are within the limits.
			delegateCalled := false
			decoratorCalled := false
			d := &fakeAppendDriver{
				add: func(_ context.Context, _ *Entry) IndexFuture {
					delegateCalled = true
					return func() (Index, error) {
						return Index{}, nil
					}
				},
			}
			opts := NewAppendOptions().WithCheckpointSigner(signer).WithCTLayout()
			opts.addDecorators = append(opts.addDecorators, func(next AddFn) AddFn {
				return func(ctx context.Context, e *Entry) IndexFuture {
					decoratorCalled = true
					return next(ctx, e)
				}
			})
			a, _, _, err := NewAppender(t.Context(), d, opts)
			if err != nil {
				t.Fatalf("NewAppender: %v", err)
			}
			add := NewCertificateTransparencyAppender(a)

			_, err = add(t.Context(), test.entry)()
			if gotErr := err != nil; gotErr != test.wantErr {
				t.Fatalf("Got err %v, want err? %t", err, test.wantErr)
			}
			if test.wantErr && !errors.Is(err, ErrEntryTooLarge) {
				t.Fatalf("Got err %v, want error wrapping ErrEntryTooLarge", err)
			}
			if delegateCalled == test.wantErr {
				t.Fatalf("Underlying Add called = %t, want %t", delegateCalled, !test.wantErr)
			}
			if decoratorCalled == test.wantErr {
				t.Fatalf("Inner decorator called = %t, want %t", decoratorCalled, !test.wantErr)
			}
		})
	}
}

func TestCTEntryRejectedAfterShutdown(t *testing.T) {
	signer := mustCreateSigner(t, testSignerKey)
	for _, test := range []struct {
		desc  string
		entry *ctonly.Entry
	}{
		{
			desc:  "valid entry",
			entry: &ctonly.Entry{Certificate: []byte("cert")},
		}, {
			desc:  "oversized entry",
			entry: &ctonly.Entry{Certificate: make([]byte, ctEntrySizeLimit)},
		}, {
			desc:  "excessive chain length",
			entry: &ctonly.Entry{Certificate: []byte("cert"), FingerprintsChain: make([][32]byte, ctMaxChainLen+1)},
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			d := &fakeAppendDriver{
				add: func(_ context.Context, _ *Entry) IndexFuture {
					t.Error("underlying Add called after shutdown")
					return func() (Index, error) { return Index{}, nil }
				},
			}
			a, shutdown, _, err := NewAppender(t.Context(), d, NewAppendOptions().WithCheckpointSigner(signer).WithCTLayout())
			if err != nil {
				t.Fatalf("NewAppender: %v", err)
			}
			if err := shutdown(t.Context()); err != nil {
				t.Fatalf("shutdown: %v", err)
			}
			add := NewCertificateTransparencyAppender(a)

			_, err = add(t.Context(), test.entry)()
			if err == nil {
				t.Fatal("Got nil error after shutdown, want error")
			}
			if errors.Is(err, ErrEntryTooLarge) {
				t.Fatalf("Got %v after shutdown, want shutdown error", err)
			}
		})
	}
}

func TestConvertCTEntrySnapshotsStruct(t *testing.T) {
	origCert := []byte("original cert")
	in := &ctonly.Entry{
		Timestamp:   1234,
		Certificate: origCert,
	}
	wantData := in.LeafData(7)
	wantID := in.Identity()

	e := convertCTEntry(in)

	// Mutating fields on the caller's struct after conversion must not affect the converted Entry.
	in.Timestamp = 9999
	in.IsPrecert = true
	in.Certificate = []byte("mutated cert")

	if got := e.Identity(); !bytes.Equal(got, wantID) {
		t.Errorf("Identity() = %x, want %x", got, wantID)
	}
	if got := e.MarshalBundleData(7); !bytes.Equal(got, wantData) {
		t.Errorf("MarshalBundleData(7) = %x, want %x", got, wantData)
	}
}

// TestCTEntrySizeIndependentOfIndex checks the property that the size limit enforced by the Appender
// relies on: the limit is checked via Entry.Size() before an index has been assigned to the entry, so
// the size of the serialised entry must match Entry.Size() regardless of the index it's eventually assigned.
func TestCTEntrySizeIndependentOfIndex(t *testing.T) {
	for _, test := range []struct {
		name  string
		entry *ctonly.Entry
	}{
		{
			name:  "cert",
			entry: &ctonly.Entry{Timestamp: 1234, Certificate: []byte("I'm a cert")},
		}, {
			name: "precert",
			entry: &ctonly.Entry{
				Timestamp:         1234,
				IsPrecert:         true,
				IssuerKeyHash:     make([]byte, sha256.Size),
				Certificate:       []byte("I'm a TBS"),
				Precertificate:    []byte("I'm a precert"),
				FingerprintsChain: [][32]byte{{1}, {2}},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			wantSize := test.entry.SerializedLen()
			e := convertCTEntry(test.entry)
			if got := e.Size(); got != wantSize {
				t.Errorf("e.Size() before sequencing = %d, want %d", got, wantSize)
			}
			for _, idx := range []uint64{0, 1, 1 << 20, 1<<40 - 1} {
				got := e.MarshalBundleData(idx)
				if want := test.entry.LeafData(idx); !bytes.Equal(got, want) {
					t.Errorf("MarshalBundleData(%d) = %x, want %x", idx, got, want)
				}
				if uint(len(got)) != wantSize {
					t.Errorf("len(MarshalBundleData(%d)) = %d, want %d (size checked before index assignment)", idx, len(got), wantSize)
				}
			}
		})
	}
}
