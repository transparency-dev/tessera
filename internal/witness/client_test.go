// Copyright 2025 Google LLC. All Rights Reserved.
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

package witness_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/transparency-dev/formats/log"
	f_note "github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/tessera/api/layout"
	"github.com/transparency-dev/tessera/internal/witness"
	"golang.org/x/mod/sumdb/note"
)

const (
	logVkey     = "example.com/log/testdata+33d7b496+AeHTu4Q3hEIMHNqc6fASMsq3rKNx280NI+oO5xCFkkSx"
	wit1Vkey    = "Wit1+55ee4561+AVhZSmQj9+SoL+p/nN0Hh76xXmF7QcHfytUrI1XfSClk"
	wit1Skey    = "PRIVATE+KEY+Wit1+55ee4561+AeadRiG7XM4XiieCHzD8lxysXMwcViy5nYsoXURWGrlE"
	wit2Vkey    = "Wit2+85ecc407+AWVbwFJte9wMQIPSnEnj4KibeO6vSIOEDUTDp3o63c2x"
	wit2Skey    = "PRIVATE+KEY+Wit2+85ecc407+AfPTvxw5eUcqSgivo2vaiC7JPOMUZ/9baHPSDrWqgdGm"
	wit2AltSKey = "PRIVATE+KEY+Wit2+36009101+ASWI6XB1l1/fPORsXVxCbMvxfrvh7bXtYkNNlD1NYe2H"
	wit2AltVKey = "Wit2+112f0455+BCy8NYvyk7N1dkxNxgrI3YAJzQDc0FIfs0q7q8U/cwOF"
	witBadVkey  = "WitBad+b82b4b16+AY5FLOcqxs5lD+OpC6cVTrxsyNJktaCGYHNfnE5vKBQX"
	witBadSkey  = "PRIVATE+KEY+WitBad+b82b4b16+AYSil2PKfSN1a0LhdbzmK1uXqDFZbp+P1OyR54k3gdJY"
)

var (
	logVerifier = mustCreateVerifier(logVkey)
)

func collectSigs(t *testing.T, cs <-chan []byte) (sigs []byte, fromWitnesses int) {
	t.Helper()
	for sig := range cs {
		sigs = append(sigs, sig...)
		fromWitnesses++
	}
	return
}

func TestWitnessGateway(t *testing.T) {
	const logSignedCheckpointSize = 9
	logSignedCheckpoint, cp := loadCheckpoint(t, logSignedCheckpointSize)

	// Set up a fake server hosting the witnesses.
	// The witnesses just sign the checkpoint with whatever key is requested, they don't check the body at all.
	// An improvement on this would be to make the fake witnesses more realistic, but it's a non-trivial
	// amount of code to add to this already long test!
	var witCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/wit1/add-checkpoint":
			witCalls.Add(1)
			_, _ = w.Write(sigForSigner(t, cp, wit1Skey))
		case "/wit2/add-checkpoint":
			witCalls.Add(1)
			_, _ = w.Write(sigForSigner(t, cp, wit2Skey))
		case "/add-checkpoint":
			witCalls.Add(1)
			_, _ = w.Write([]byte("this is not a signature\n"))
		case "/wit_multi/add-checkpoint":
			witCalls.Add(1)
			res := append(sigForSigner(t, cp, wit1Skey), sigForSigner(t, cp, wit2Skey)...)
			_, _ = w.Write(res)
		default:
			t.Fatalf("Unknown case: %s", r.URL.String())
		}
	}))
	baseURL, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	wit1URL := baseURL.JoinPath("wit1")
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	wit2URL := baseURL.JoinPath("wit2")
	wit2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}
	witMulti1URL := baseURL.JoinPath("wit_multi")
	witMulti1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	witMulti2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}
	witBadVerifier, err := f_note.NewVerifierForCosignatureV1(witBadVkey)
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		desc             string
		witnesses        []witness.Witness
		wantSigs         int
		wantErr          bool
		wantWitnessCalls func(actual int32) error
	}{
		{
			desc:             "no witnesses",
			witnesses:        []witness.Witness{},
			wantSigs:         0,
			wantWitnessCalls: exactly(0),
		},
		{
			desc:             "one witness",
			witnesses:        []witness.Witness{{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}}},
			wantSigs:         1,
			wantWitnessCalls: exactly(1),
		},
		{
			desc: "two witnesses",
			witnesses: []witness.Witness{
				{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}},
				{URL: wit2URL, Verifiers: []note.Verifier{wit2Verifier}},
			},
			wantSigs:         2,
			wantWitnessCalls: exactly(2),
		},
		{
			desc: "one required witness twice",
			witnesses: []witness.Witness{
				{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}},
				{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}},
			},
			wantSigs:         1,
			wantWitnessCalls: exactly(1),
		},
		{
			desc:             "one witness with two keys",
			witnesses:        []witness.Witness{{URL: witMulti1URL, Verifiers: []note.Verifier{witMulti1Verifier, witMulti2Verifier}}},
			wantSigs:         2,
			wantWitnessCalls: exactly(1),
		},
		{
			desc:             "one witness with two keys (one unknown)",
			witnesses:        []witness.Witness{{URL: witMulti1URL, Verifiers: []note.Verifier{witMulti1Verifier}}},
			wantSigs:         1,
			wantWitnessCalls: exactly(1),
		},
		{
			desc: "two witnesses with same URL but different keys",
			witnesses: []witness.Witness{
				{URL: witMulti1URL, Verifiers: []note.Verifier{witMulti1Verifier}},
				{URL: witMulti1URL, Verifiers: []note.Verifier{witMulti2Verifier}},
			},
			wantSigs:         2,
			wantWitnessCalls: exactly(1),
		},
		{
			desc:             "bad witness",
			witnesses:        []witness.Witness{{URL: wit1URL, Verifiers: []note.Verifier{witBadVerifier}}},
			wantSigs:         0,
			wantWitnessCalls: exactly(1),
		}, {
			desc: "two bad witnesses",
			witnesses: []witness.Witness{
				{URL: wit1URL, Verifiers: []note.Verifier{witBadVerifier}},
				{URL: wit2URL, Verifiers: []note.Verifier{witBadVerifier}},
			},
			wantSigs:         0,
			wantWitnessCalls: exactly(2),
		}, {
			desc: "one good, one bad witness",
			witnesses: []witness.Witness{
				{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}},
				{URL: wit2URL, Verifiers: []note.Verifier{witBadVerifier}},
			},
			wantSigs:         1,
			wantWitnessCalls: exactly(2),
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			ctx := t.Context()
			witCalls.Store(0)

			g, err := witness.NewGateway(ctx, witness.Options{
				HTTPClient: ts.Client(),
				Witnesses:  test.witnesses,
				FetchTiles: testLogTileFetcher,
			})
			if err != nil {
				t.Fatalf("NewGateway() error: %v", err)
			}

			cpSigs, _ := collectSigs(t, g.CosignCheckpoint(ctx, logSignedCheckpoint, logSignedCheckpointSize))
			witnessedCP := append(slices.Clone(logSignedCheckpoint), cpSigs...)
			// Set up the expected verifiers: the log, plus all configured verifiers for all configured witnesses in the test case.
			verifiers := []note.Verifier{logVerifier}
			for _, w := range test.witnesses {
				for _, v := range w.Verifiers {
					if !slices.Contains(verifiers, v) {
						verifiers = append(verifiers, v)
					}
				}
			}
			n, err := note.Open(witnessedCP, note.VerifierList(verifiers...))
			if err != nil {
				t.Fatalf("failed to open note %q: %v", witnessedCP, err)
			}
			if got := len(n.Sigs) - 1; got != test.wantSigs {
				t.Errorf("wanted %d sigs but got %d", test.wantSigs, got)
			}
			if len(n.UnverifiedSigs) > 0 {
				t.Fatalf("Accepted unverified witness sig(s): %+v", n.UnverifiedSigs)
			}
			if test.wantWitnessCalls != nil {
				if err := test.wantWitnessCalls(witCalls.Load()); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// TestWitnessGatewayReportsUnknownWitnessSigs checks that the gateway reports, as unknown
// signatures from a witness, only signatures the witness returned that its verifiers don't
// know, and never the log's own signatures on the checkpoint.
func TestWitnessGatewayReportsUnknownWitnessSigs(t *testing.T) {
	const logSignedCheckpointSize = 9
	logSignedCheckpoint, cp := loadCheckpoint(t, logSignedCheckpointSize)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/wit1/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, cp, wit1Skey))
		case "/wit_multi/add-checkpoint":
			_, _ = w.Write(append(sigForSigner(t, cp, wit1Skey), sigForSigner(t, cp, wit2Skey)...))
		default:
			t.Errorf("Unknown case: %s", r.URL.String())
		}
	}))
	defer ts.Close()
	baseURL := mustURL(t, ts.URL)
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	wit2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		desc         string
		path         string
		wantReported []string
	}{
		{
			desc: "witness returns only its known signature",
			path: "wit1",
		},
		{
			desc:         "witness returns a signature with an unknown key",
			path:         "wit_multi",
			wantReported: []string{"Wit2"},
		},
	} {
		t.Run(test.desc, func(t *testing.T) {
			logs := &logRecorder{}
			old := slog.Default()
			slog.SetDefault(slog.New(logs))
			t.Cleanup(func() { slog.SetDefault(old) })

			g, err := witness.NewGateway(t.Context(), witness.Options{
				HTTPClient: ts.Client(),
				Witnesses:  []witness.Witness{{URL: baseURL.JoinPath(test.path), Verifiers: []note.Verifier{wit1Verifier}}},
				FetchTiles: testLogTileFetcher,
			})
			if err != nil {
				t.Fatalf("NewGateway() error: %v", err)
			}
			if _, n := collectSigs(t, g.CosignCheckpoint(t.Context(), logSignedCheckpoint, logSignedCheckpointSize)); n != 1 {
				t.Fatalf("got signatures from %d witnesses, want 1", n)
			}
			var gotNames []string
			for _, r := range logs.get() {
				if r.Level != slog.LevelWarn || r.Message != "WitnessGateway: unknown signature from witness" {
					continue
				}
				var (
					name, sig string
					cpSize    uint64
				)
				r.Attrs(func(a slog.Attr) bool {
					switch a.Key {
					case "name":
						name = a.Value.String()
					case "cpSize":
						cpSize = a.Value.Uint64()
					case "signature":
						sig = a.Value.String()
					}
					return true
				})
				gotNames = append(gotNames, name)
				if cpSize != logSignedCheckpointSize {
					t.Errorf("reported cpSize = %d, want %d", cpSize, logSignedCheckpointSize)
				}
				reconstructed := fmt.Sprintf("%s\n— %s %s\n", cp, name, sig)
				if _, err := note.Open([]byte(reconstructed), note.VerifierList(wit2Verifier)); err != nil {
					t.Errorf("logged unknown signature failed to verify: %v", err)
				}
			}
			if !slices.Equal(gotNames, test.wantReported) {
				t.Errorf("reported unknown signatures from %q, want %q", gotNames, test.wantReported)
			}
		})
	}
}

// logRecorder is an slog.Handler that records cloned slog.Records for inspection in tests.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *logRecorder) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *logRecorder) WithGroup(string) slog.Handler            { return h }

func (h *logRecorder) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r.Clone())
	h.mu.Unlock()
	return nil
}

func (h *logRecorder) get() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.records)
}

func exactly(x int32) func(actual int32) error {
	return func(actual int32) error {
		if actual != x {
			return fmt.Errorf("got %d calls, want %d", actual, x)
		}
		return nil
	}
}

func TestSlipperyWitness(t *testing.T) {
	logSize := 9
	logSignedCheckpoint, _ := loadCheckpoint(t, logSize)

	// Set up a fake server hosting the witness.
	// This witness will always reply that a different size is required.
	var count int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.URL.Path, "/add-checkpoint"; got != want {
			t.Fatalf("Got request to URL %q but expected %q", got, want)
		}

		w.Header().Add("Content-Type", "text/x.tlog.size")
		w.WriteHeader(409)

		// Keep telling the log that we were at a different size
		_, _ = w.Write(fmt.Appendf(nil, "%d", count%logSize))
		count++
	}))
	baseURL := mustURL(t, ts.URL)
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()

	g, err := witness.NewGateway(ctx, witness.Options{
		Witnesses:  []witness.Witness{{URL: baseURL, Verifiers: []note.Verifier{wit1Verifier}}},
		HTTPClient: ts.Client(),
		FetchTiles: testLogTileFetcher,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	sigs, N := collectSigs(t, g.CosignCheckpoint(ctx, logSignedCheckpoint, uint64(logSize)))
	if N != 0 || len(sigs) != 0 {
		t.Errorf("Expected 0 signatures from slippery witness, got %d (%s)", N, sigs)
	}

}

func TestWitnessReusesProofs(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		_, checkpoint, ok := bytes.Cut(body, []byte("\n\n"))
		if !ok {
			t.Fatalf("expected two newlines in body, got: %q", body)
		}

		_, _, n, err := log.ParseCheckpoint(checkpoint, logVerifier.Name(), logVerifier)
		if err != nil {
			t.Fatal(err)
		}

		switch r.URL.Path {
		case "/wit1/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, n.Text, wit1Skey))
		case "/wit2/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, n.Text, wit2Skey))
		default:
			t.Fatalf("Unknown case: %s", r.URL.String())
		}
	}))
	baseURL := mustURL(t, ts.URL)
	wit1URL := baseURL.JoinPath("wit1")
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	wit2URL := baseURL.JoinPath("wit2")
	wit2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	var tf1 atomic.Int32
	var tf2 atomic.Int32
	cf1 := func(ctx context.Context, level, index uint64, p uint8) ([]byte, error) {
		tf1.Add(1)
		return testLogTileFetcher(ctx, level, index, p)
	}
	cf2 := func(ctx context.Context, level, index uint64, p uint8) ([]byte, error) {
		tf2.Add(1)
		return testLogTileFetcher(ctx, level, index, p)
	}
	g1, err := witness.NewGateway(ctx, witness.Options{
		HTTPClient: ts.Client(),
		Witnesses:  []witness.Witness{{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}}},
		FetchTiles: cf1,
	})
	if err != nil {
		t.Fatal(err)
	}
	g2, err := witness.NewGateway(ctx, witness.Options{
		HTTPClient: ts.Client(),
		Witnesses: []witness.Witness{
			{URL: wit1URL, Verifiers: []note.Verifier{wit1Verifier}},
			{URL: wit2URL, Verifiers: []note.Verifier{wit2Verifier}},
		},
		FetchTiles: cf2,
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := range 10 {
		logSignedCheckpoint, _ := loadCheckpoint(t, i)
		_, N1 := collectSigs(t, g1.CosignCheckpoint(ctx, logSignedCheckpoint, uint64(i)))
		_, N2 := collectSigs(t, g2.CosignCheckpoint(ctx, logSignedCheckpoint, uint64(i)))
		if N1 != 1 {
			t.Fatalf("expected 1 signature from g1 but got %d", N1)
		}
		if N2 != 2 {
			t.Fatalf("expected 2 signatures from g2 but got %d", N2)
		}
	}

	if got1, got2 := tf1.Load(), tf2.Load(); got1 != got2 {
		t.Errorf("expected same number of tiles loaded for 1 witness or 2 witnesses but got (%d != %d)", got1, got2)
	}
}

// TestWitnessGatewayUnreadUpdates checks, under -race, that the gateway can send out the next
// checkpoint while a witness's update for the previous one hasn't been read. A log whose policy
// is met by either of two witnesses stops reading at the first cosignature.
func TestWitnessGatewayUnreadUpdates(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		_, checkpoint, ok := bytes.Cut(body, []byte("\n\n"))
		if !ok {
			t.Errorf("expected two newlines in body, got: %q", body)
			return
		}
		_, _, n, err := log.ParseCheckpoint(checkpoint, logVerifier.Name(), logVerifier)
		if err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case "/wit1/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, n.Text, wit1Skey))
		case "/wit2/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, n.Text, wit2Skey))
		default:
			t.Errorf("Unknown case: %s", r.URL.String())
		}
	}))
	defer ts.Close()
	baseURL := mustURL(t, ts.URL)
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	wit2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}
	g, err := witness.NewGateway(t.Context(), witness.Options{
		HTTPClient: ts.Client(),
		Witnesses: []witness.Witness{
			{URL: baseURL.JoinPath("wit1"), Verifiers: []note.Verifier{wit1Verifier}},
			{URL: baseURL.JoinPath("wit2"), Verifiers: []note.Verifier{wit2Verifier}},
		},
		FetchTiles: testLogTileFetcher,
	})
	if err != nil {
		t.Fatal(err)
	}

	var unread []<-chan []byte
	for size := 1; size < 10; size++ {
		logSignedCheckpoint, _ := loadCheckpoint(t, size)
		sigs := g.CosignCheckpoint(t.Context(), logSignedCheckpoint, uint64(size))
		if _, ok := <-sigs; !ok {
			t.Fatalf("size %d: got no signatures", size)
		}
		unread = append(unread, sigs)
		// Give the other witness's update time to finish, as a log's checkpoint interval does.
		time.Sleep(10 * time.Millisecond)
	}
	for i, sigs := range unread {
		if _, n := collectSigs(t, sigs); n != 1 {
			t.Errorf("size %d: got %d more signatures, want 1", i+1, n)
		}
	}
}

func TestWitnessGatewayLateUpdate(t *testing.T) {
	// The old and checkpoint sizes of each request that wit2 receives, in order.
	type request struct{ old, size uint64 }
	var (
		mu       sync.Mutex
		requests []request
	)
	held := make(chan struct{})
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		head, checkpoint, ok := bytes.Cut(body, []byte("\n\n"))
		if !ok {
			t.Errorf("expected two newlines in body, got: %q", body)
			return
		}
		var old uint64
		if _, err := fmt.Sscanf(string(head), "old %d", &old); err != nil {
			t.Errorf("parsing old size from %q: %v", head, err)
			return
		}
		cp, _, n, err := log.ParseCheckpoint(checkpoint, logVerifier.Name(), logVerifier)
		if err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case "/wit1/add-checkpoint":
			_, _ = w.Write(sigForSigner(t, n.Text, wit1Skey))
		case "/wit2/add-checkpoint":
			mu.Lock()
			requests = append(requests, request{old: old, size: cp.Size})
			mu.Unlock()
			// Hold wit2's first update until the next checkpoint has gone out.
			if cp.Size == 1 {
				close(held)
				<-release
			}
			_, _ = w.Write(sigForSigner(t, n.Text, wit2Skey))
		default:
			t.Errorf("Unknown case: %s", r.URL.String())
		}
	}))
	defer ts.Close()
	baseURL := mustURL(t, ts.URL)
	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}
	wit2Verifier, err := f_note.NewVerifierForCosignatureV1(wit2Vkey)
	if err != nil {
		t.Fatal(err)
	}
	g, err := witness.NewGateway(t.Context(), witness.Options{
		HTTPClient: ts.Client(),
		Witnesses: []witness.Witness{
			{URL: baseURL.JoinPath("wit1"), Verifiers: []note.Verifier{wit1Verifier}},
			{URL: baseURL.JoinPath("wit2"), Verifiers: []note.Verifier{wit2Verifier}},
		},
		FetchTiles: testLogTileFetcher,
	})
	if err != nil {
		t.Fatal(err)
	}
	cp1, _ := loadCheckpoint(t, 1)
	cp2, _ := loadCheckpoint(t, 2)
	cp3, _ := loadCheckpoint(t, 3)

	// Send checkpoint 2 while wit2's update for checkpoint 1 is still running, so that update finishes late.
	sigs1 := g.CosignCheckpoint(t.Context(), cp1, 1)
	<-held
	sigs2 := g.CosignCheckpoint(t.Context(), cp2, 2)
	time.Sleep(10 * time.Millisecond)
	close(release)
	for i, sigs := range []<-chan []byte{sigs1, sigs2} {
		if _, n := collectSigs(t, sigs); n != 2 {
			t.Errorf("size %d: got %d signatures, want 2", i+1, n)
		}
	}
	if _, n := collectSigs(t, g.CosignCheckpoint(t.Context(), cp3, 3)); n != 2 {
		t.Errorf("size 3: got %d signatures, want 2", n)
	}

	// Each update must start from the size the last one left, and the late update mustn't set it back.
	want := []request{{old: 0, size: 1}, {old: 1, size: 2}, {old: 2, size: 3}}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(requests, want) {
		t.Errorf("wit2 got requests (old, size) %v, want %v", requests, want)
	}
}

func TestWitnessGatewayContextCancellation(t *testing.T) {
	const logSignedCheckpointSize = 9
	logSignedCheckpoint, _ := loadCheckpoint(t, logSignedCheckpointSize)

	wit1Verifier, err := f_note.NewVerifierForCosignatureV1(wit1Vkey)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name           string
		cancelInFlight bool
		preCancel      bool
		timeout        time.Duration
		wantCalls      int32
		wantLogLevel   slog.Level
		wantLogMsg     string
	}{
		{
			name:           "in-flight cancel",
			cancelInFlight: true,
			wantCalls:      1,
			wantLogLevel:   slog.LevelDebug,
			wantLogMsg:     "WitnessGateway: witness update canceled",
		},
		{
			name:         "pre-canceled context",
			preCancel:    true,
			wantCalls:    0,
			wantLogLevel: slog.LevelDebug,
			wantLogMsg:   "WitnessGateway: witness update canceled",
		},
		{
			name:         "deadline exceeded",
			timeout:      100 * time.Millisecond,
			wantCalls:    1,
			wantLogLevel: slog.LevelError,
			wantLogMsg:   "WitnessGateway: failed to update witness",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				ctx    context.Context
				cancel context.CancelFunc
			)
			if tc.timeout > 0 {
				ctx, cancel = context.WithTimeout(t.Context(), tc.timeout)
			} else {
				ctx, cancel = context.WithCancel(t.Context())
			}
			defer cancel()
			if tc.preCancel {
				cancel()
			}

			var calls atomic.Int32
			release := make(chan struct{})
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.cancelInFlight {
					cancel()
				}
				<-release
			}))
			defer ts.Close()
			defer close(release)

			logs := &logRecorder{}
			old := slog.Default()
			slog.SetDefault(slog.New(logs))
			t.Cleanup(func() { slog.SetDefault(old) })

			g, err := witness.NewGateway(t.Context(), witness.Options{
				HTTPClient: ts.Client(),
				Witnesses:  []witness.Witness{{URL: mustURL(t, ts.URL), Verifiers: []note.Verifier{wit1Verifier}}},
				FetchTiles: testLogTileFetcher,
			})
			if err != nil {
				t.Fatal(err)
			}

			if _, n := collectSigs(t, g.CosignCheckpoint(ctx, logSignedCheckpoint, logSignedCheckpointSize)); n != 0 {
				t.Fatalf("got %d sigs, want 0", n)
			}

			if got := calls.Load(); got != tc.wantCalls {
				t.Errorf("HTTP calls = %d, want %d", got, tc.wantCalls)
			}

			var gotExpectedLog bool
			for _, r := range logs.get() {
				if tc.wantLogLevel < slog.LevelError && r.Level >= slog.LevelError {
					t.Errorf("unexpected error log: %+v", r)
				}
				if r.Level == tc.wantLogLevel && r.Message == tc.wantLogMsg {
					gotExpectedLog = true
				}
			}
			if !gotExpectedLog {
				t.Errorf("expected log (%v, %q), got %+v", tc.wantLogLevel, tc.wantLogMsg, logs.get())
			}
		})
	}
}

func loadCheckpoint(t *testing.T, size int) (signed []byte, unsigned string) {
	t.Helper()
	path := fmt.Sprintf("../../testdata/log/checkpoint.%d", size)
	cp, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, _, n, err := log.ParseCheckpoint(cp, logVerifier.Name(), logVerifier)
	if err != nil {
		t.Fatal(err)
	}
	return cp, n.Text
}

// testLogTileFetcher is a fetcher which reads tiles from the checked-in golden test log
// data stored in $REPO_ROOT/testdata/log
func testLogTileFetcher(ctx context.Context, l, i uint64, p uint8) ([]byte, error) {
	path := filepath.Join("../../testdata/log", layout.TilePath(l, i, p))
	return os.ReadFile(path)
}

func mustURL(t *testing.T, u string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(u)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func sigForSigner(t *testing.T, cp, skey string) []byte {
	t.Helper()
	s, err := f_note.NewSignerForCosignatureV1(skey)
	if err != nil {
		t.Fatal(err)
	}
	witSignedCheckpoint, err := note.Sign(&note.Note{Text: cp}, s)
	if err != nil {
		t.Fatal(err)
	}
	return append(bytes.Trim(witSignedCheckpoint[len(cp):], "\n"), '\n')
}

func mustCreateVerifier(vkey string) note.Verifier {
	verifier, err := note.NewVerifier(vkey)
	if err != nil {
		panic(err)
	}
	return verifier
}
