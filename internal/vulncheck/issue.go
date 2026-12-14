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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
)

const (
	trackingIssueTitle  = "govulncheck: vulnerabilities detected on main"
	trackingIssueMarker = "<!-- govulncheck-main -->"
	osvMarkerPrefix     = "<!-- govulncheck-osvs: "
	stateMarkerPrefix   = "<!-- govulncheck-state: "
	markerSuffix        = " -->"
)

type githubIssue struct {
	Number      int             `json:"number"`
	Title       string          `json:"title"`
	Body        string          `json:"body"`
	State       string          `json:"state"`
	PullRequest json.RawMessage `json:"pull_request"`
}

type githubClient struct {
	baseURL string
	repo    string
	token   string
	http    *http.Client
}

func validRepo(repo string) bool {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return false
	}
	return !strings.ContainsAny(repo, " \t\r\n?#")
}

func (c *githubClient) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "tessera-vulncheck")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("GitHub API %s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	if respBody != nil {
		if err := json.NewDecoder(resp.Body).Decode(respBody); err != nil {
			return fmt.Errorf("decoding GitHub API response for %s %s: %w", method, path, err)
		}
	}
	return nil
}

func (c *githubClient) findOpenTrackingIssue(ctx context.Context) (*githubIssue, error) {
	const perPage = 100
	for page := 1; ; page++ {
		path := fmt.Sprintf("/repos/%s/issues?state=open&per_page=%d&page=%d", c.repo, perPage, page)
		var batch []githubIssue
		if err := c.doJSON(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, err
		}
		for i := range batch {
			if len(batch[i].PullRequest) > 0 && string(batch[i].PullRequest) != "null" {
				continue
			}
			if strings.Contains(batch[i].Body, trackingIssueMarker) {
				return &batch[i], nil
			}
		}
		if len(batch) < perPage {
			return nil, nil
		}
	}
}

func (c *githubClient) createIssue(ctx context.Context, title, body string) (int, error) {
	payload := struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}{Title: title, Body: body}
	var created githubIssue
	if err := c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues", c.repo), payload, &created); err != nil {
		return 0, err
	}
	return created.Number, nil
}

func (c *githubClient) updateIssue(ctx context.Context, number int, body, state, stateReason string) error {
	payload := make(map[string]string)
	if body != "" {
		payload["body"] = body
	}
	if state != "" {
		payload["state"] = state
	}
	if stateReason != "" {
		payload["state_reason"] = stateReason
	}
	return c.doJSON(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/%d", c.repo, number), payload, nil)
}

func (c *githubClient) commentIssue(ctx context.Context, number int, body string) error {
	payload := struct {
		Body string `json:"body"`
	}{Body: body}
	return c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", c.repo, number), payload, nil)
}

func syncTrackingIssue(ctx context.Context, gh *githubClient, rep *report, commit, runURL string) error {
	existing, err := gh.findOpenTrackingIssue(ctx)
	if err != nil {
		return fmt.Errorf("finding open tracking issue: %w", err)
	}

	if len(rep.Vulns) == 0 {
		if existing == nil {
			fmt.Println("No open tracking issue to close.")
			return nil
		}
		if err := gh.commentIssue(ctx, existing.Number, formatResolvedComment(commit, runURL)); err != nil {
			return fmt.Errorf("commenting on issue #%d: %w", existing.Number, err)
		}
		if err := gh.updateIssue(ctx, existing.Number, "", "closed", "completed"); err != nil {
			return fmt.Errorf("closing issue #%d: %w", existing.Number, err)
		}
		fmt.Printf("Closed tracking issue #%d.\n", existing.Number)
		return nil
	}

	body := renderTrackingIssueBody(rep, commit, runURL)
	if existing == nil {
		num, err := gh.createIssue(ctx, trackingIssueTitle, body)
		if err != nil {
			return fmt.Errorf("creating tracking issue: %w", err)
		}
		fmt.Printf("Created tracking issue #%d.\n", num)
		return nil
	}

	prevState, _ := parseMarker(existing.Body, stateMarkerPrefix)
	if prevState == vulnStateFingerprint(rep.Vulns) {
		fmt.Printf("Tracking issue #%d is already up to date.\n", existing.Number)
		return nil
	}

	if err := gh.updateIssue(ctx, existing.Number, body, "", ""); err != nil {
		return fmt.Errorf("updating issue #%d: %w", existing.Number, err)
	}

	prevOSVs := parseCSVMarker(existing.Body, osvMarkerPrefix)
	added, resolved := diffStringSets(prevOSVs, vulnOSVList(rep.Vulns))
	if len(added) > 0 || len(resolved) > 0 {
		if err := gh.commentIssue(ctx, existing.Number, formatDeltaComment(added, resolved, commit, runURL)); err != nil {
			return fmt.Errorf("commenting on issue #%d: %w", existing.Number, err)
		}
	}

	fmt.Printf("Updated tracking issue #%d.\n", existing.Number)
	return nil
}

func vulnStateFingerprint(vulns []vuln) string {
	var parts []string
	for _, v := range vulns {
		var mods []string
		for _, m := range v.Modules {
			fixed := m.FixedVersion
			if fixed == "" {
				fixed = "N/A"
			}
			mods = append(mods, fmt.Sprintf("%s@%s->%s", m.Module, m.FoundVersion, fixed))
		}
		parts = append(parts, fmt.Sprintf("%s:%s", v.ID, strings.Join(mods, "+")))
	}
	return strings.Join(parts, ",")
}

func vulnOSVList(vulns []vuln) []string {
	ids := make([]string, 0, len(vulns))
	for _, v := range vulns {
		ids = append(ids, v.ID)
	}
	return ids
}

func renderTrackingIssueBody(rep *report, commit, runURL string) string {
	var b strings.Builder
	b.WriteString(trackingIssueMarker + "\n")
	fmt.Fprintf(&b, "%s%s%s\n", osvMarkerPrefix, strings.Join(vulnOSVList(rep.Vulns), ","), markerSuffix)
	fmt.Fprintf(&b, "%s%s%s\n\n", stateMarkerPrefix, vulnStateFingerprint(rep.Vulns), markerSuffix)

	if rep.GoVersion != "" {
		fmt.Fprintf(&b, "`govulncheck` detected called vulnerabilities on `main` (Go `%s`).\n\n", rep.GoVersion)
	} else {
		b.WriteString("`govulncheck` detected called vulnerabilities on `main`.\n\n")
	}

	writeVulnTable(&b, rep.Vulns)

	var traces []string
	for _, v := range rep.Vulns {
		if v.ExampleTrace != "" {
			traces = append(traces, fmt.Sprintf("- **%s**: `%s`", v.ID, v.ExampleTrace))
		}
	}
	if len(traces) > 0 {
		b.WriteString("\n<details>\n<summary>Example call paths</summary>\n\n")
		for _, t := range traces {
			b.WriteString(t + "\n")
		}
		b.WriteString("\n</details>\n")
	}

	b.WriteString("\n---\n")
	if meta := formatRefMeta(commit, rep.DBLastModified, runURL); meta != "" {
		fmt.Fprintf(&b, "_Last updated from %s. This issue is automatically updated when active vulnerabilities change and closed once `main` is clean._\n", meta)
	} else {
		b.WriteString("_This issue is automatically updated when active vulnerabilities change and closed once `main` is clean._\n")
	}
	return b.String()
}

func formatRefMeta(commit, dbLastMod, runURL string) string {
	var parts []string
	if commit != "" {
		if len(commit) > 7 {
			commit = commit[:7]
		}
		parts = append(parts, fmt.Sprintf("commit `%s`", commit))
	}
	if dbLastMod != "" {
		parts = append(parts, fmt.Sprintf("vuln DB `%s`", dbLastMod))
	}
	if runURL != "" {
		parts = append(parts, fmt.Sprintf("[workflow run](%s)", runURL))
	}
	return strings.Join(parts, ", ")
}

func formatResolvedComment(commit, runURL string) string {
	if meta := formatRefMeta(commit, "", runURL); meta != "" {
		return fmt.Sprintf("All called vulnerabilities on `main` have been resolved (%s). Closing this issue.", meta)
	}
	return "All called vulnerabilities on `main` have been resolved. Closing this issue."
}

func formatDeltaComment(added, resolved []string, commit, runURL string) string {
	var b strings.Builder
	b.WriteString("Active vulnerabilities on `main` changed")
	if meta := formatRefMeta(commit, "", runURL); meta != "" {
		fmt.Fprintf(&b, " (%s)", meta)
	}
	b.WriteString(":\n")
	if len(added) > 0 {
		fmt.Fprintf(&b, "- **Added:** %s\n", formatVulnLinks(added))
	}
	if len(resolved) > 0 {
		fmt.Fprintf(&b, "- **Resolved:** %s\n", formatVulnLinks(resolved))
	}
	return b.String()
}

func parseMarker(body, prefix string) (string, bool) {
	_, rest, ok := strings.Cut(body, prefix)
	if !ok {
		return "", false
	}
	val, _, ok := strings.Cut(rest, markerSuffix)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(val), true
}

func parseCSVMarker(body, prefix string) []string {
	raw, ok := parseMarker(body, prefix)
	if !ok || raw == "" {
		return nil
	}
	var out []string
	for item := range strings.SplitSeq(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func diffStringSets(prev, curr []string) (added, removed []string) {
	prevSet := make(map[string]struct{}, len(prev))
	for _, s := range prev {
		prevSet[s] = struct{}{}
	}
	currSet := make(map[string]struct{}, len(curr))
	for _, s := range curr {
		currSet[s] = struct{}{}
	}
	for _, s := range curr {
		if _, ok := prevSet[s]; !ok {
			added = append(added, s)
		}
	}
	for _, s := range prev {
		if _, ok := currSet[s]; !ok {
			removed = append(removed, s)
		}
	}
	slices.Sort(added)
	slices.Sort(removed)
	return added, removed
}

func formatVulnLinks(ids []string) string {
	links := make([]string, 0, len(ids))
	for _, id := range ids {
		links = append(links, fmt.Sprintf("[%s](https://pkg.go.dev/vuln/%s)", id, id))
	}
	return strings.Join(links, ", ")
}
