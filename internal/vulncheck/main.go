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

// Command vulncheck runs govulncheck and either compares called vulnerabilities
// against a base git ref (failing only on newly introduced vulnerabilities) or
// syncs a GitHub tracking issue for active vulnerabilities on main.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

type config struct {
	base        string
	pkgs        string
	summaryPath string
	syncIssue   bool
	repo        string
	runURL      string
	commit      string
	apiURL      string
	token       string
}

type report struct {
	GoVersion      string
	ScannerVersion string
	DB             string
	DBLastModified string
	Vulns          []vuln
}

type vuln struct {
	ID           string
	URL          string
	Aliases      []string
	Summary      string
	Modules      []affectedModule
	ExampleTrace string
}

type affectedModule struct {
	Module       string
	FoundVersion string
	FixedVersion string
}

type diffResult struct {
	Added    []vuln
	Existing []vuln
	Fixed    []vuln
}

func (v vuln) String() string {
	var parts []string
	for _, m := range v.Modules {
		fixed := m.FixedVersion
		if fixed == "" {
			fixed = "N/A"
		}
		parts = append(parts, fmt.Sprintf("%s@%s (fixed in %s)", m.Module, m.FoundVersion, fixed))
	}
	if v.Summary != "" {
		return fmt.Sprintf("%s: %s [%s]", v.ID, v.Summary, strings.Join(parts, ", "))
	}
	return fmt.Sprintf("%s [%s]", v.ID, strings.Join(parts, ", "))
}

func main() {
	var cfg config
	flag.StringVar(&cfg.base, "base", "", "Base git ref or SHA to compare against (PR diff mode)")
	flag.StringVar(&cfg.pkgs, "pkgs", "./...", "Comma-separated package patterns passed to govulncheck")
	flag.StringVar(&cfg.summaryPath, "summary", os.Getenv("GITHUB_STEP_SUMMARY"), "Optional path to append a Markdown summary report")
	flag.BoolVar(&cfg.syncIssue, "sync_issue", false, "Create, update, or close a GitHub tracking issue with current findings")
	flag.StringVar(&cfg.repo, "repo", os.Getenv("GITHUB_REPOSITORY"), "GitHub repository (owner/name) used with -sync_issue")
	flag.StringVar(&cfg.runURL, "run_url", defaultRunURL(), "Optional workflow run URL linked in the tracking issue")
	flag.StringVar(&cfg.commit, "commit", os.Getenv("GITHUB_SHA"), "Optional commit SHA referenced in the tracking issue")
	flag.StringVar(&cfg.apiURL, "api_url", defaultAPIURL(), "GitHub REST API base URL")
	flag.Parse()

	cfg.token = os.Getenv("GITHUB_TOKEN")

	if cfg.base != "" && cfg.syncIssue {
		fmt.Fprintln(os.Stderr, "error: -base and -sync_issue cannot be used together")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "vulncheck: %v\n", err)
		os.Exit(1)
	}
}

func defaultAPIURL() string {
	if u := os.Getenv("GITHUB_API_URL"); u != "" {
		return u
	}
	return "https://api.github.com"
}

func defaultRunURL() string {
	server := os.Getenv("GITHUB_SERVER_URL")
	repo := os.Getenv("GITHUB_REPOSITORY")
	runID := os.Getenv("GITHUB_RUN_ID")
	if server == "" || repo == "" || runID == "" {
		return ""
	}
	return fmt.Sprintf("%s/%s/actions/runs/%s", strings.TrimRight(server, "/"), repo, runID)
}

func run(ctx context.Context, cfg config) error {
	if _, err := exec.LookPath("govulncheck"); err != nil {
		return fmt.Errorf("govulncheck not found in PATH: %w", err)
	}

	pkgs := parsePackages(cfg.pkgs)
	if len(pkgs) == 0 {
		return errors.New("no package patterns specified")
	}

	if cfg.base != "" {
		return runDiff(ctx, cfg, pkgs)
	}
	if cfg.syncIssue {
		return runSyncIssue(ctx, cfg, pkgs)
	}
	return runScanOnly(ctx, cfg, pkgs)
}

func runDiff(ctx context.Context, cfg config, pkgs []string) error {
	changed, err := hasGoChanges(ctx, cfg.base)
	if err != nil {
		return fmt.Errorf("checking changed files against %q: %w", cfg.base, err)
	}
	if !changed {
		fmt.Printf("No Go files changed relative to %s; skipping govulncheck.\n", cfg.base)
		if cfg.summaryPath != "" {
			summary := fmt.Sprintf("## govulncheck (base vs PR)\n\nNo Go source or module files changed relative to `%s`; skipped.\n", cfg.base)
			if err := appendFile(cfg.summaryPath, summary); err != nil {
				return fmt.Errorf("writing summary: %w", err)
			}
		}
		return nil
	}

	headReport, err := scanDir(ctx, "", pkgs)
	if err != nil {
		return fmt.Errorf("scanning head: %w", err)
	}

	if len(headReport.Vulns) == 0 {
		fmt.Println("No vulnerabilities found.")
		if cfg.summaryPath != "" {
			if err := appendFile(cfg.summaryPath, renderDiffSummary(cfg.base, headReport, diffResult{})); err != nil {
				return fmt.Errorf("writing summary: %w", err)
			}
		}
		return nil
	}

	tmpDir, err := os.MkdirTemp("", "tessera-vulncheck-*")
	if err != nil {
		return fmt.Errorf("creating temp dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	baseDir := filepath.Join(tmpDir, "base")
	if _, err := cmdOutput(ctx, "", "git", "worktree", "add", "--detach", baseDir, cfg.base); err != nil {
		return fmt.Errorf("creating base worktree at %q: %w", cfg.base, err)
	}
	defer func() {
		_, _ = cmdOutput(context.Background(), "", "git", "worktree", "remove", "--force", baseDir)
	}()

	baseReport, err := scanDir(ctx, baseDir, pkgs)
	if err != nil {
		return fmt.Errorf("scanning base (%s): %w", cfg.base, err)
	}

	diff := diffReports(baseReport, headReport)
	fmt.Print(formatDiffText(cfg.base, diff))

	if cfg.summaryPath != "" {
		if err := appendFile(cfg.summaryPath, renderDiffSummary(cfg.base, headReport, diff)); err != nil {
			return fmt.Errorf("writing summary: %w", err)
		}
	}

	if len(diff.Added) > 0 {
		isGHA := os.Getenv("GITHUB_ACTIONS") == "true"
		for _, v := range diff.Added {
			if isGHA {
				fmt.Printf("::error::New vulnerability %s\n", v)
			} else {
				fmt.Fprintf(os.Stderr, "NEW VULNERABILITY: %s\n", v)
			}
		}
		return fmt.Errorf("introduced %d new vulnerability(ies)", len(diff.Added))
	}

	fmt.Printf("No new vulnerabilities introduced compared to %s (%d pre-existing).\n", cfg.base, len(diff.Existing))
	return nil
}

func runSyncIssue(ctx context.Context, cfg config, pkgs []string) error {
	if cfg.token == "" {
		return errors.New("GITHUB_TOKEN is required with -sync_issue")
	}
	if !validRepo(cfg.repo) {
		return fmt.Errorf("invalid -repo %q: expected owner/name", cfg.repo)
	}

	rep, err := scanDir(ctx, "", pkgs)
	if err != nil {
		return fmt.Errorf("scanning working tree: %w", err)
	}

	fmt.Print(formatScanText(rep))
	if cfg.summaryPath != "" {
		if err := appendFile(cfg.summaryPath, renderScanSummary(rep)); err != nil {
			return fmt.Errorf("writing summary: %w", err)
		}
	}

	gh := &githubClient{
		baseURL: strings.TrimRight(cfg.apiURL, "/"),
		repo:    cfg.repo,
		token:   cfg.token,
		http:    &http.Client{Timeout: 30 * time.Second},
	}
	return syncTrackingIssue(ctx, gh, rep, cfg.commit, cfg.runURL)
}

func runScanOnly(ctx context.Context, cfg config, pkgs []string) error {
	rep, err := scanDir(ctx, "", pkgs)
	if err != nil {
		return fmt.Errorf("scanning working tree: %w", err)
	}

	fmt.Print(formatScanText(rep))
	if cfg.summaryPath != "" {
		if err := appendFile(cfg.summaryPath, renderScanSummary(rep)); err != nil {
			return fmt.Errorf("writing summary: %w", err)
		}
	}

	if len(rep.Vulns) > 0 {
		return fmt.Errorf("found %d called vulnerability(ies)", len(rep.Vulns))
	}
	return nil
}

func parsePackages(flagVal string) []string {
	var pkgs []string
	for p := range strings.SplitSeq(flagVal, ",") {
		if p = strings.TrimSpace(p); p != "" {
			pkgs = append(pkgs, p)
		}
	}
	return pkgs
}

func hasGoChanges(ctx context.Context, base string) (bool, error) {
	diffOut, err := cmdOutput(ctx, "", "git", "diff", "--name-only", base, "--")
	if err != nil {
		return false, err
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(diffOut)), "\n") {
		if isVulnRelevantPath(strings.TrimSpace(line)) {
			return true, nil
		}
	}

	untrackedOut, err := cmdOutput(ctx, "", "git", "ls-files", "--others", "--exclude-standard")
	if err != nil {
		return false, err
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(untrackedOut)), "\n") {
		if isVulnRelevantPath(strings.TrimSpace(line)) {
			return true, nil
		}
	}
	return false, nil
}

func isVulnRelevantPath(p string) bool {
	if p == "" {
		return false
	}
	if strings.HasSuffix(p, ".go") || strings.HasPrefix(p, ".github/workflows/govulncheck") {
		return true
	}
	switch filepath.Base(p) {
	case "go.mod", "go.sum", "go.work", "go.work.sum":
		return true
	default:
		return false
	}
}

func scanDir(ctx context.Context, dir string, pkgs []string) (*report, error) {
	args := append([]string{"-format=json"}, pkgs...)
	out, err := cmdOutput(ctx, dir, "govulncheck", args...)
	if err != nil {
		return nil, err
	}
	return parseGovulncheckJSON(bytes.NewReader(out))
}

type govulnMessage struct {
	Config  *govulnConfig  `json:"config"`
	OSV     *govulnOSV     `json:"osv"`
	Finding *govulnFinding `json:"finding"`
}

type govulnConfig struct {
	ScannerVersion string `json:"scanner_version"`
	DB             string `json:"db"`
	DBLastModified string `json:"db_last_modified"`
	GoVersion      string `json:"go_version"`
	ScanLevel      string `json:"scan_level"`
}

type govulnOSV struct {
	ID               string   `json:"id"`
	Aliases          []string `json:"aliases"`
	Summary          string   `json:"summary"`
	Details          string   `json:"details"`
	DatabaseSpecific struct {
		URL string `json:"url"`
	} `json:"database_specific"`
}

type govulnFinding struct {
	OSV          string        `json:"osv"`
	FixedVersion string        `json:"fixed_version"`
	Trace        []govulnFrame `json:"trace"`
}

type govulnFrame struct {
	Module   string `json:"module"`
	Version  string `json:"version"`
	Package  string `json:"package"`
	Function string `json:"function"`
	Receiver string `json:"receiver"`
	Position *struct {
		Filename string `json:"filename"`
		Line     int    `json:"line"`
	} `json:"position"`
}

func parseGovulncheckJSON(r io.Reader) (*report, error) {
	dec := json.NewDecoder(r)
	var (
		sawConfig bool
		rep       report
		osvs      = make(map[string]*govulnOSV)
		called    = make(map[string][]*govulnFinding)
	)

	for {
		var msg govulnMessage
		err := dec.Decode(&msg)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decoding govulncheck JSON: %w", err)
		}
		if msg.Config != nil {
			sawConfig = true
			rep.GoVersion = msg.Config.GoVersion
			rep.ScannerVersion = msg.Config.ScannerVersion
			rep.DB = msg.Config.DB
			rep.DBLastModified = msg.Config.DBLastModified
		}
		if msg.OSV != nil && msg.OSV.ID != "" {
			osvs[msg.OSV.ID] = msg.OSV
		}
		if msg.Finding != nil && msg.Finding.OSV != "" && len(msg.Finding.Trace) > 0 && msg.Finding.Trace[0].Function != "" {
			called[msg.Finding.OSV] = append(called[msg.Finding.OSV], msg.Finding)
		}
	}

	if !sawConfig {
		return nil, errors.New("invalid govulncheck JSON stream: missing config message")
	}

	ids := make([]string, 0, len(called))
	for id := range called {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	for _, id := range ids {
		findings := called[id]
		v := vuln{
			ID:  id,
			URL: "https://pkg.go.dev/vuln/" + id,
		}
		if entry := osvs[id]; entry != nil {
			if entry.DatabaseSpecific.URL != "" {
				v.URL = entry.DatabaseSpecific.URL
			}
			v.Summary = strings.TrimSpace(entry.Summary)
			if v.Summary == "" {
				v.Summary = firstLine(entry.Details)
			}
			if len(entry.Aliases) > 0 {
				v.Aliases = slices.Clone(entry.Aliases)
				slices.Sort(v.Aliases)
				v.Aliases = slices.Compact(v.Aliases)
			}
		}

		modSet := make(map[affectedModule]struct{})
		bestLen := 0
		for _, f := range findings {
			first := f.Trace[0]
			modSet[affectedModule{
				Module:       first.Module,
				FoundVersion: formatModuleVersion(first.Module, first.Version),
				FixedVersion: formatModuleVersion(first.Module, f.FixedVersion),
			}] = struct{}{}

			traceStr := formatTrace(f.Trace)
			if bestLen == 0 || len(f.Trace) < bestLen || (len(f.Trace) == bestLen && traceStr < v.ExampleTrace) {
				bestLen = len(f.Trace)
				v.ExampleTrace = traceStr
			}
		}

		for am := range modSet {
			v.Modules = append(v.Modules, am)
		}
		slices.SortFunc(v.Modules, func(a, b affectedModule) int {
			if c := strings.Compare(a.Module, b.Module); c != 0 {
				return c
			}
			if c := strings.Compare(a.FoundVersion, b.FoundVersion); c != 0 {
				return c
			}
			return strings.Compare(a.FixedVersion, b.FixedVersion)
		})

		rep.Vulns = append(rep.Vulns, v)
	}

	return &rep, nil
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if line, _, ok := strings.Cut(s, "\n"); ok {
		return strings.TrimSpace(line)
	}
	return s
}

func formatModuleVersion(mod, ver string) string {
	if ver == "" {
		return ""
	}
	if mod == "stdlib" && strings.HasPrefix(ver, "v") {
		return "go" + strings.TrimPrefix(ver, "v")
	}
	return ver
}

func formatSymbol(f govulnFrame, includePkg bool) string {
	sym := f.Function
	if f.Receiver != "" {
		sym = fmt.Sprintf("(%s).%s", f.Receiver, f.Function)
	}
	if includePkg && f.Package != "" {
		return f.Package + "." + sym
	}
	return sym
}

func formatTrace(trace []govulnFrame) string {
	if len(trace) == 0 {
		return ""
	}
	callee := formatSymbol(trace[0], true)
	entry := trace[len(trace)-1]
	caller := formatSymbol(entry, false)
	if entry.Position != nil && entry.Position.Filename != "" && entry.Position.Line > 0 {
		caller = fmt.Sprintf("%s:%d: %s", entry.Position.Filename, entry.Position.Line, caller)
	} else {
		caller = formatSymbol(entry, true)
	}
	switch len(trace) {
	case 1:
		return caller
	case 2:
		return fmt.Sprintf("%s -> %s", caller, callee)
	default:
		return fmt.Sprintf("%s -> ... -> %s", caller, callee)
	}
}

func diffReports(base, head *report) diffResult {
	baseIDs := make(map[string]struct{}, len(base.Vulns))
	for _, v := range base.Vulns {
		baseIDs[v.ID] = struct{}{}
	}
	headIDs := make(map[string]struct{}, len(head.Vulns))
	for _, v := range head.Vulns {
		headIDs[v.ID] = struct{}{}
	}

	var res diffResult
	for _, v := range head.Vulns {
		if _, ok := baseIDs[v.ID]; ok {
			res.Existing = append(res.Existing, v)
		} else {
			res.Added = append(res.Added, v)
		}
	}
	for _, v := range base.Vulns {
		if _, ok := headIDs[v.ID]; !ok {
			res.Fixed = append(res.Fixed, v)
		}
	}
	return res
}

func formatDiffText(base string, diff diffResult) string {
	var b strings.Builder
	if len(diff.Added) > 0 {
		fmt.Fprintf(&b, "New vulnerabilities introduced (compared to %s):\n", base)
		for _, v := range diff.Added {
			fmt.Fprintf(&b, "  - %s\n", v)
			if v.ExampleTrace != "" {
				fmt.Fprintf(&b, "    trace: %s\n", v.ExampleTrace)
			}
		}
	}
	if len(diff.Fixed) > 0 {
		fmt.Fprintf(&b, "Vulnerabilities fixed (compared to %s):\n", base)
		for _, v := range diff.Fixed {
			fmt.Fprintf(&b, "  - %s\n", v)
		}
	}
	if len(diff.Existing) > 0 {
		fmt.Fprintf(&b, "Pre-existing vulnerabilities on %s (ignored for PR gating):\n", base)
		for _, v := range diff.Existing {
			fmt.Fprintf(&b, "  - %s\n", v)
		}
	}
	return b.String()
}

func formatScanText(rep *report) string {
	if len(rep.Vulns) == 0 {
		return "No vulnerabilities found.\n"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Found %d called vulnerability(ies):\n", len(rep.Vulns))
	for _, v := range rep.Vulns {
		fmt.Fprintf(&b, "  - %s\n", v)
		if v.ExampleTrace != "" {
			fmt.Fprintf(&b, "    trace: %s\n", v.ExampleTrace)
		}
	}
	return b.String()
}

func renderDiffSummary(base string, head *report, diff diffResult) string {
	var b strings.Builder
	b.WriteString("## govulncheck (base vs PR)\n\n")
	if len(head.Vulns) == 0 {
		b.WriteString("No called vulnerabilities found in PR.\n")
		return b.String()
	}
	if len(diff.Added) > 0 {
		fmt.Fprintf(&b, "### New vulnerabilities introduced (%d)\n\n", len(diff.Added))
		writeVulnTable(&b, diff.Added)
		b.WriteByte('\n')
	} else {
		fmt.Fprintf(&b, "No new vulnerabilities introduced compared to `%s`.\n\n", base)
	}
	if len(diff.Fixed) > 0 {
		fmt.Fprintf(&b, "### Vulnerabilities fixed (%d)\n\n", len(diff.Fixed))
		writeVulnTable(&b, diff.Fixed)
		b.WriteByte('\n')
	}
	if len(diff.Existing) > 0 {
		fmt.Fprintf(&b, "<details>\n<summary>Pre-existing vulnerabilities on base (%d, non-blocking)</summary>\n\n", len(diff.Existing))
		writeVulnTable(&b, diff.Existing)
		b.WriteString("\n</details>\n")
	}
	return b.String()
}

func renderScanSummary(rep *report) string {
	var b strings.Builder
	b.WriteString("## govulncheck (main)\n\n")
	if len(rep.Vulns) == 0 {
		b.WriteString("No called vulnerabilities found.\n")
		return b.String()
	}
	fmt.Fprintf(&b, "Detected %d called vulnerability(ies) (Go `%s`).\n\n", len(rep.Vulns), rep.GoVersion)
	writeVulnTable(&b, rep.Vulns)
	return b.String()
}

func writeVulnTable(b *strings.Builder, vulns []vuln) {
	b.WriteString("| Vulnerability | Aliases | Module | Found | Fixed | Summary |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
	for _, v := range vulns {
		aliases := strings.Join(v.Aliases, ", ")
		if aliases == "" {
			aliases = "-"
		}
		var mods, founds, fixeds []string
		for _, m := range v.Modules {
			mods = append(mods, "`"+m.Module+"`")
			if m.FoundVersion != "" {
				founds = append(founds, "`"+m.FoundVersion+"`")
			} else {
				founds = append(founds, "-")
			}
			if m.FixedVersion != "" {
				fixeds = append(fixeds, "`"+m.FixedVersion+"`")
			} else {
				fixeds = append(fixeds, "N/A")
			}
		}
		fmt.Fprintf(b, "| [%s](%s) | %s | %s | %s | %s | %s |\n",
			v.ID,
			v.URL,
			escapeMarkdownCell(aliases),
			strings.Join(mods, "<br>"),
			strings.Join(founds, "<br>"),
			strings.Join(fixeds, "<br>"),
			escapeMarkdownCell(v.Summary),
		)
	}
}

func escapeMarkdownCell(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "|", `\|`)
	return strings.TrimSpace(s)
}

func appendFile(path, content string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func cmdOutput(ctx context.Context, dir, name string, args ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		var details strings.Builder
		if s := strings.TrimSpace(stderr.String()); s != "" {
			details.WriteString("\n" + s)
		}
		if s := strings.TrimSpace(stdout.String()); s != "" {
			details.WriteString("\n" + s)
		}
		return nil, fmt.Errorf("%s %s: %w%s", name, strings.Join(args, " "), err, details.String())
	}
	return stdout.Bytes(), nil
}
