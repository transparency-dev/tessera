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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestParseGovulncheckJSONCalledOnly(t *testing.T) {
	const stream = `
{"config":{"protocol_version":"v1.0.0","scanner_name":"govulncheck","scanner_version":"v1.11.0","db":"https://vuln.go.dev","db_last_modified":"2026-12-11T21:51:05Z","go_version":"go1.26.11","scan_level":"symbol","scan_mode":"source"}}
{"SBOM":{"go_version":"go1.26.11","roots":["github.com/transparency-dev/tessera"]}}
{"osv":{"id":"GO-2026-7037","aliases":["CVE-2026-97048","GHSA-xxxx"],"summary":"Excessive allocations in mime/multipart","database_specific":{"url":"https://pkg.go.dev/vuln/GO-2026-7037"}}}
{"osv":{"id":"GO-2026-7051","aliases":["CVE-2026-97044"],"summary":"IDNA CPU consumption","database_specific":{"url":"https://pkg.go.dev/vuln/GO-2026-7051"}}}
{"osv":{"id":"GO-2026-9999","summary":"Uncalled imported package vuln"}}
{"finding":{"osv":"GO-2026-9999","fixed_version":"v1.2.3","trace":[{"module":"example.com/pkg","version":"v1.0.0","package":"example.com/pkg/sub"}]}}
{"finding":{"osv":"GO-2026-9999","fixed_version":"v1.2.3","trace":[{"module":"example.com/pkg","version":"v1.0.0"}]}}
{"finding":{"osv":"GO-2026-7037","fixed_version":"v1.26.12","trace":[
  {"module":"stdlib","version":"v1.26.11","package":"mime/multipart","function":"ReadForm","receiver":"*Reader"},
  {"module":"stdlib","version":"v1.26.11","package":"net/http","function":"FormValue","receiver":"*Request"},
  {"module":"github.com/transparency-dev/tessera","package":"github.com/transparency-dev/tessera/cmd/mirror","function":"ServeHTTP","receiver":"*Mirror","position":{"filename":"cmd/mirror/mirror.go","line":76}}
]}}
{"finding":{"osv":"GO-2026-7051","fixed_version":"v0.64.0","trace":[
  {"module":"golang.org/x/net","version":"v0.63.0","package":"golang.org/x/net/idna","function":"ToASCII"},
  {"module":"github.com/transparency-dev/tessera","package":"github.com/transparency-dev/tessera/client","function":"Sync","receiver":"*Client","position":{"filename":"client/client.go","line":42}}
]}}
`
	got, err := parseGovulncheckJSON(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("parseGovulncheckJSON: %v", err)
	}

	want := &report{
		GoVersion:      "go1.26.11",
		ScannerVersion: "v1.11.0",
		DB:             "https://vuln.go.dev",
		DBLastModified: "2026-12-11T21:51:05Z",
		Vulns: []vuln{
			{
				ID:      "GO-2026-7037",
				URL:     "https://pkg.go.dev/vuln/GO-2026-7037",
				Aliases: []string{"CVE-2026-97048", "GHSA-xxxx"},
				Summary: "Excessive allocations in mime/multipart",
				Modules: []affectedModule{{
					Module:       "stdlib",
					FoundVersion: "go1.26.11",
					FixedVersion: "go1.26.12",
				}},
				ExampleTrace: "cmd/mirror/mirror.go:76: (*Mirror).ServeHTTP -> ... -> mime/multipart.(*Reader).ReadForm",
			},
			{
				ID:      "GO-2026-7051",
				URL:     "https://pkg.go.dev/vuln/GO-2026-7051",
				Aliases: []string{"CVE-2026-97044"},
				Summary: "IDNA CPU consumption",
				Modules: []affectedModule{{
					Module:       "golang.org/x/net",
					FoundVersion: "v0.63.0",
					FixedVersion: "v0.64.0",
				}},
				ExampleTrace: "client/client.go:42: (*Client).Sync -> golang.org/x/net/idna.ToASCII",
			},
		},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("parseGovulncheckJSON mismatch (-want +got):\n%s", diff)
	}
}

func TestParseGovulncheckJSONNoFindings(t *testing.T) {
	const stream = `{"config":{"go_version":"go1.26.12","scanner_version":"v1.11.0"}}`
	got, err := parseGovulncheckJSON(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("parseGovulncheckJSON: %v", err)
	}
	if len(got.Vulns) != 0 {
		t.Errorf("got %d vulns, want 0", len(got.Vulns))
	}
}

func TestParseGovulncheckJSONMissingConfig(t *testing.T) {
	if _, err := parseGovulncheckJSON(strings.NewReader("")); err == nil {
		t.Error("expected error for empty stream without config")
	}
}

func TestParseGovulncheckJSONMalformed(t *testing.T) {
	if _, err := parseGovulncheckJSON(strings.NewReader(`{"config":`)); err == nil {
		t.Error("expected error for malformed JSON")
	}
}

func TestDiffReports(t *testing.T) {
	base := &report{Vulns: []vuln{
		{ID: "GO-2026-0001"},
		{ID: "GO-2026-0002"},
	}}
	head := &report{Vulns: []vuln{
		{ID: "GO-2026-0002"},
		{ID: "GO-2026-0003"},
	}}

	got := diffReports(base, head)
	want := diffResult{
		Added:    []vuln{{ID: "GO-2026-0003"}},
		Existing: []vuln{{ID: "GO-2026-0002"}},
		Fixed:    []vuln{{ID: "GO-2026-0001"}},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("diffReports mismatch (-want +got):\n%s", diff)
	}
}

func TestIsVulnRelevantPath(t *testing.T) {
	for _, p := range []string{
		"main.go",
		"storage/gcp/gcp.go",
		"go.mod",
		"go.sum",
		"cmd/tool/go.mod",
		"go.work",
		".github/workflows/govulncheck.yml",
		".github/workflows/govulncheck-main.yml",
	} {
		if !isVulnRelevantPath(p) {
			t.Errorf("isVulnRelevantPath(%q) = false, want true", p)
		}
	}

	for _, p := range []string{
		"",
		"README.md",
		"docs/design/philosophy.md",
		"deployment/modules/aws/main.tf",
		".github/workflows/codeql.yml",
	} {
		if isVulnRelevantPath(p) {
			t.Errorf("isVulnRelevantPath(%q) = true, want false", p)
		}
	}
}

func TestRenderDiffSummary(t *testing.T) {
	head := &report{
		GoVersion: "go1.26.11",
		Vulns: []vuln{
			{
				ID:      "GO-2026-0002",
				URL:     "https://pkg.go.dev/vuln/GO-2026-0002",
				Summary: "Pre-existing vuln",
				Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: "go1.26.12"}},
			},
			{
				ID:      "GO-2026-0003",
				URL:     "https://pkg.go.dev/vuln/GO-2026-0003",
				Aliases: []string{"CVE-2026-00003"},
				Summary: "Bad | pipe\nsummary",
				Modules: []affectedModule{{Module: "example.com/mod", FoundVersion: "v1.0.0", FixedVersion: ""}},
			},
		},
	}
	diff := diffResult{
		Added:    []vuln{head.Vulns[1]},
		Existing: []vuln{head.Vulns[0]},
		Fixed: []vuln{{
			ID:      "GO-2026-0001",
			URL:     "https://pkg.go.dev/vuln/GO-2026-0001",
			Summary: "Fixed vuln",
			Modules: []affectedModule{{Module: "golang.org/x/net", FoundVersion: "v0.63.0", FixedVersion: "v0.64.0"}},
		}},
	}

	got := renderDiffSummary("abc1234", head, diff)
	for _, want := range []string{
		"### New vulnerabilities introduced (1)",
		`Bad \| pipe summary`,
		"`example.com/mod` | `v1.0.0` | N/A",
		"### Vulnerabilities fixed (1)",
		"Pre-existing vulnerabilities on base (1, non-blocking)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("summary missing %q:\n%s", want, got)
		}
	}
}
