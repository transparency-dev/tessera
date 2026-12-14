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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakeGitHub struct {
	openIssues []githubIssue
	created    []map[string]string
	patched    []map[string]string
	comments   []string
}

func (f *fakeGitHub) server(t *testing.T) (*httptest.Server, *githubClient) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/owner/repo/issues":
			page := 1
			if p := r.URL.Query().Get("page"); p == "2" {
				page = 2
			}
			const perPage = 100
			start := (page - 1) * perPage
			if start >= len(f.openIssues) {
				_ = json.NewEncoder(w).Encode([]githubIssue{})
				return
			}
			end := min(start+perPage, len(f.openIssues))
			_ = json.NewEncoder(w).Encode(f.openIssues[start:end])
		case r.Method == http.MethodPost && r.URL.Path == "/repos/owner/repo/issues":
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.created = append(f.created, body)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(githubIssue{Number: 42})
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/repos/owner/repo/issues/"):
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.patched = append(f.patched, body)
			_ = json.NewEncoder(w).Encode(githubIssue{Number: 42})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/comments"):
			var body struct {
				Body string `json:"body"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.comments = append(f.comments, body.Body)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]int{"id": 1})
		default:
			http.Error(w, "unexpected request: "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	gh := &githubClient{
		baseURL: srv.URL,
		repo:    "owner/repo",
		token:   "test-token",
		http:    srv.Client(),
	}
	return srv, gh
}

func sampleReport() *report {
	return &report{
		GoVersion:      "go1.26.11",
		DBLastModified: "2026-12-11T21:51:05Z",
		Vulns: []vuln{
			{
				ID:      "GO-2026-7037",
				URL:     "https://pkg.go.dev/vuln/GO-2026-7037",
				Aliases: []string{"CVE-2026-97048"},
				Summary: "Excessive allocations in mime/multipart",
				Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: "go1.26.12"}},
			},
		},
	}
}

func TestSyncTrackingIssueCreatesWhenMissing(t *testing.T) {
	fg := &fakeGitHub{
		openIssues: []githubIssue{
			{Number: 1, Title: "unrelated issue", Body: "hello"},
			{Number: 2, Title: "PR mentioning marker", Body: trackingIssueMarker, PullRequest: json.RawMessage(`{"url":"https://example.com"}`)},
		},
	}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, sampleReport(), "bb4417a12345", "https://github.com/owner/repo/actions/runs/99"); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.created) != 1 {
		t.Fatalf("created %d issues, want 1", len(fg.created))
	}
	if fg.created[0]["title"] != trackingIssueTitle {
		t.Errorf("title = %q, want %q", fg.created[0]["title"], trackingIssueTitle)
	}
	body := fg.created[0]["body"]
	for _, want := range []string{
		trackingIssueMarker,
		"<!-- govulncheck-osvs: GO-2026-7037 -->",
		"<!-- govulncheck-state: GO-2026-7037:stdlib@go1.26.11->go1.26.12 -->",
		"[GO-2026-7037](https://pkg.go.dev/vuln/GO-2026-7037)",
		"commit `bb4417a`",
		"[workflow run](https://github.com/owner/repo/actions/runs/99)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("issue body missing %q:\n%s", want, body)
		}
	}
}

func TestSyncTrackingIssueNoopWhenStateUnchanged(t *testing.T) {
	rep := sampleReport()
	fg := &fakeGitHub{
		openIssues: []githubIssue{{
			Number: 10,
			Title:  trackingIssueTitle,
			Body:   renderTrackingIssueBody(rep, "oldsha12", "https://github.com/owner/repo/actions/runs/1"),
		}},
	}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, rep, "newsha34", "https://github.com/owner/repo/actions/runs/2"); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.created) != 0 || len(fg.patched) != 0 || len(fg.comments) != 0 {
		t.Errorf("expected no mutations, got created=%d patched=%d comments=%d", len(fg.created), len(fg.patched), len(fg.comments))
	}
}

func TestSyncTrackingIssueUpdatesAndCommentsOnDelta(t *testing.T) {
	oldRep := &report{
		GoVersion: "go1.26.11",
		Vulns: []vuln{
			{ID: "GO-2026-7037", URL: "https://pkg.go.dev/vuln/GO-2026-7037", Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: "go1.26.12"}}},
			{ID: "GO-2026-7039", URL: "https://pkg.go.dev/vuln/GO-2026-7039", Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: "go1.26.12"}}},
		},
	}
	newRep := &report{
		GoVersion: "go1.26.11",
		Vulns: []vuln{
			{ID: "GO-2026-7037", URL: "https://pkg.go.dev/vuln/GO-2026-7037", Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: "go1.26.12"}}},
			{ID: "GO-2026-7051", URL: "https://pkg.go.dev/vuln/GO-2026-7051", Modules: []affectedModule{{Module: "golang.org/x/net", FoundVersion: "v0.63.0", FixedVersion: "v0.64.0"}}},
		},
	}

	fg := &fakeGitHub{
		openIssues: []githubIssue{{
			Number: 10,
			Title:  trackingIssueTitle,
			Body:   renderTrackingIssueBody(oldRep, "oldsha12", ""),
		}},
	}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, newRep, "newsha34", "https://github.com/owner/repo/actions/runs/5"); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.patched) != 1 {
		t.Fatalf("patched %d times, want 1", len(fg.patched))
	}
	if !strings.Contains(fg.patched[0]["body"], "<!-- govulncheck-osvs: GO-2026-7037,GO-2026-7051 -->") {
		t.Errorf("updated body missing new OSV list:\n%s", fg.patched[0]["body"])
	}
	if len(fg.comments) != 1 {
		t.Fatalf("posted %d comments, want 1", len(fg.comments))
	}
	for _, want := range []string{
		"**Added:** [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051)",
		"**Resolved:** [GO-2026-7039](https://pkg.go.dev/vuln/GO-2026-7039)",
	} {
		if !strings.Contains(fg.comments[0], want) {
			t.Errorf("comment missing %q:\n%s", want, fg.comments[0])
		}
	}
}

func TestSyncTrackingIssueUpdatesBodyOnlyWhenFixVersionChanges(t *testing.T) {
	oldRep := &report{
		GoVersion: "go1.26.11",
		Vulns: []vuln{{
			ID:      "GO-2026-7037",
			URL:     "https://pkg.go.dev/vuln/GO-2026-7037",
			Modules: []affectedModule{{Module: "stdlib", FoundVersion: "go1.26.11", FixedVersion: ""}},
		}},
	}
	newRep := sampleReport()

	fg := &fakeGitHub{
		openIssues: []githubIssue{{
			Number: 10,
			Title:  trackingIssueTitle,
			Body:   renderTrackingIssueBody(oldRep, "oldsha12", ""),
		}},
	}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, newRep, "newsha34", ""); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.patched) != 1 {
		t.Fatalf("patched %d times, want 1", len(fg.patched))
	}
	if len(fg.comments) != 0 {
		t.Errorf("posted %d comments, want 0 when OSV set is unchanged", len(fg.comments))
	}
}

func TestSyncTrackingIssueClosesWhenResolved(t *testing.T) {
	fg := &fakeGitHub{
		openIssues: []githubIssue{{
			Number: 10,
			Title:  trackingIssueTitle,
			Body:   renderTrackingIssueBody(sampleReport(), "oldsha12", ""),
		}},
	}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, &report{GoVersion: "go1.26.12"}, "fixsha99", "https://github.com/owner/repo/actions/runs/7"); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.comments) != 1 || !strings.Contains(fg.comments[0], "commit `fixsha9`") {
		t.Errorf("unexpected close comments: %v", fg.comments)
	}
	if len(fg.patched) != 1 || fg.patched[0]["state"] != "closed" || fg.patched[0]["state_reason"] != "completed" {
		t.Errorf("unexpected close patch: %v", fg.patched)
	}
}

func TestSyncTrackingIssueNoopWhenCleanAndNoIssue(t *testing.T) {
	fg := &fakeGitHub{}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, &report{GoVersion: "go1.26.12"}, "cleansha", ""); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.created) != 0 || len(fg.patched) != 0 || len(fg.comments) != 0 {
		t.Errorf("expected no mutations, got created=%d patched=%d comments=%d", len(fg.created), len(fg.patched), len(fg.comments))
	}
}

func TestSyncTrackingIssuePagination(t *testing.T) {
	rep := sampleReport()
	issues := make([]githubIssue, 100)
	for i := range issues {
		issues[i] = githubIssue{Number: i + 1, Title: "other", Body: "body"}
	}
	issues = append(issues, githubIssue{
		Number: 101,
		Title:  trackingIssueTitle,
		Body:   renderTrackingIssueBody(rep, "oldsha12", ""),
	})

	fg := &fakeGitHub{openIssues: issues}
	_, gh := fg.server(t)

	if err := syncTrackingIssue(t.Context(), gh, rep, "newsha34", ""); err != nil {
		t.Fatalf("syncTrackingIssue: %v", err)
	}
	if len(fg.created) != 0 || len(fg.patched) != 0 {
		t.Errorf("expected tracking issue on page 2 to be found with no writes, got created=%d patched=%d", len(fg.created), len(fg.patched))
	}
}
