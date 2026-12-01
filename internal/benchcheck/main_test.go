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

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestFindRegressions(t *testing.T) {
	const sampleCSV = `goos: linux
goarch: amd64
pkg: github.com/transparency-dev/tessera/internal/parse
cpu: AMD EPYC 7B13
,base,,head,,,
,sec/op,CI,sec/op,CI,vs base,P
CheckpointUnsafe-64,3.434e-07,18%,3.445e-07,13%,~,p=0.818 n=6
FastPath-64,1.000e-06,2%,1.250e-06,2%,+25.00%,p=0.002 n=6
SlowPath-64,1.000e-06,2%,1.450e-06,2%,+45.00%,p=0.002 n=6
Improved-64,1.000e-06,2%,5.000e-07,2%,-50.00%,p=0.002 n=6
NewBench-64,,,1.000e-06,∞,,
geomean,1.000e-06,,1.500e-06,,+50.00%,

,base,,head,,,
,B/s,CI,B/s,CI,vs base,P
SlowPath-64,2000000000,2%,1000000000,2%,-50.00%,p=0.002 n=6
geomean,2000000000,,1000000000,,-50.00%,

,base,,head,,,
,B/op,CI,B/op,CI,vs base,P
CheckpointUnsafe-64,224,0%,224,0%,~,p=1.000 n=6
SlowPath-64,100,0%,115,0%,+15.00%,p=0.002 n=6
ZeroToNonZero-64,0,0%,64,0%,?,p=0.002 n=6
ZeroToZero-64,0,0%,0,0%,~,p=1.000 n=6
geomean,150,,160,,+6.67%,

,base,,head,,,
,allocs/op,CI,allocs/op,CI,vs base,P
CheckpointUnsafe-64,5,0%,5,0%,~,p=1.000 n=6
SlowPath-64,10,0%,12,0%,+20.00%,p=0.002 n=6
SmallAllocIncrease-64,100,0%,105,0%,+5.00%,p=0.002 n=6
ZeroToNonZero-64,0,0%,1,0%,?,p=0.002 n=6
geomean,10,,11,,+10.00%,

pkg: github.com/transparency-dev/tessera/storage/posix
,base,,head,,,
,sec/op,CI,sec/op,CI,vs base,P
MarshalTlogEntryBundle/entrySize=32B-64,5.870e-06,3%,9.000e-06,3%,+53.32%,p=0.002 n=6
geomean,5.870e-06,,9.000e-06,,+53.32%,
`

	got, err := findRegressions(strings.NewReader(sampleCSV), 30.0, 10.0, true)
	if err != nil {
		t.Fatalf("findRegressions: %v", err)
	}

	want := []regression{
		{
			pkg:    "github.com/transparency-dev/tessera/internal/parse",
			name:   "SlowPath-64",
			metric: "sec/op",
			delta:  "+45.00%",
			pValue: "p=0.002 n=6",
		},
		{
			pkg:    "github.com/transparency-dev/tessera/internal/parse",
			name:   "SlowPath-64",
			metric: "B/op",
			delta:  "+15.00%",
			pValue: "p=0.002 n=6",
		},
		{
			pkg:    "github.com/transparency-dev/tessera/internal/parse",
			name:   "ZeroToNonZero-64",
			metric: "B/op",
			delta:  "0 -> 64",
			pValue: "p=0.002 n=6",
		},
		{
			pkg:    "github.com/transparency-dev/tessera/internal/parse",
			name:   "SlowPath-64",
			metric: "allocs/op",
			delta:  "+20.00%",
			pValue: "p=0.002 n=6",
		},
		{
			pkg:    "github.com/transparency-dev/tessera/internal/parse",
			name:   "ZeroToNonZero-64",
			metric: "allocs/op",
			delta:  "0 -> 1",
			pValue: "p=0.002 n=6",
		},
		{
			pkg:    "github.com/transparency-dev/tessera/storage/posix",
			name:   "MarshalTlogEntryBundle/entrySize=32B-64",
			metric: "sec/op",
			delta:  "+53.32%",
			pValue: "p=0.002 n=6",
		},
	}

	if diff := cmp.Diff(want, got, cmp.AllowUnexported(regression{})); diff != "" {
		t.Errorf("findRegressions mismatch (-want +got):\n%s", diff)
	}
}

func TestFindRegressionsEmptyBase(t *testing.T) {
	// When base.txt is empty, benchstat emits a 3-column table with no "vs base" column.
	const emptyBaseCSV = `goos: linux
goarch: amd64
pkg: github.com/transparency-dev/tessera/internal/parse
,head,,
,sec/op,CI
CheckpointUnsafe-64,3.445e-07,13%
`
	got, err := findRegressions(strings.NewReader(emptyBaseCSV), 30.0, 10.0, false)
	if err != nil {
		t.Fatalf("findRegressions: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("got %v, want no regressions", got)
	}

	// If a comparison was expected, missing the "vs base" header should error instead of failing open.
	if _, err := findRegressions(strings.NewReader(emptyBaseCSV), 30.0, 10.0, true); err == nil {
		t.Error("expected error when requireComparison=true and no comparison header is present")
	}
}

func TestResolvePackagesFlag(t *testing.T) {
	got, err := resolvePackages(t.Context(), " ./api , ./client, , ./internal/parse ")
	if err != nil {
		t.Fatalf("resolvePackages: %v", err)
	}
	want := []string{"./api", "./client", "./internal/parse"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("resolvePackages mismatch (-want +got):\n%s", diff)
	}
}

func TestWriteSummary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "summary.md")
	cfg := config{count: 6, benchTime: "500ms"}
	regs := []regression{{
		pkg:    "example.com/pkg",
		name:   "Foo-4",
		metric: "sec/op",
		delta:  "+42.00%",
		pValue: "p=0.002 n=6",
	}}

	if err := writeSummary(path, cfg, []byte("table-body"), regs); err != nil {
		t.Fatalf("writeSummary: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	s := string(got)
	for _, wantSubstr := range []string{
		"Interleaved `-p=1 -count=6 -benchtime=500ms`",
		"table-body",
		"### Regressions detected",
		"`example.com/pkg Foo-4 (sec/op): +42.00% (p=0.002 n=6)`",
	} {
		if !strings.Contains(s, wantSubstr) {
			t.Errorf("summary missing %q:\n%s", wantSubstr, s)
		}
	}
}
