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

// Command benchcheck runs Go benchmarks interleaved between a base git commit
// and the current working tree on the same machine, compares them with
// benchstat, and exits non-zero if any statistically significant regression
// exceeds the configured thresholds.
package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

type config struct {
	base           string
	count          int
	benchTime      string
	secOpThreshold float64
	allocThreshold float64
	summaryPath    string
	pkgs           string
}

type regression struct {
	pkg    string
	name   string
	metric string
	delta  string
	pValue string
}

func (r regression) String() string {
	return fmt.Sprintf("%s %s (%s): %s (%s)", r.pkg, r.name, r.metric, r.delta, r.pValue)
}

func main() {
	var cfg config
	flag.StringVar(&cfg.base, "base", "", "Base git ref or SHA to compare against (required)")
	flag.IntVar(&cfg.count, "count", 6, "Number of interleaved benchmark iterations")
	flag.StringVar(&cfg.benchTime, "benchtime", "500ms", "Value passed to go test -benchtime")
	flag.Float64Var(&cfg.secOpThreshold, "sec_op_threshold", 30.0, "Fail on statistically significant sec/op regressions above this percentage")
	flag.Float64Var(&cfg.allocThreshold, "alloc_threshold", 10.0, "Fail on statistically significant B/op or allocs/op regressions above this percentage")
	flag.StringVar(&cfg.summaryPath, "summary", os.Getenv("GITHUB_STEP_SUMMARY"), "Optional path to append a Markdown summary report")
	flag.StringVar(&cfg.pkgs, "pkgs", "", "Optional comma-separated list of packages to benchmark (auto-discovered if empty)")
	flag.Parse()

	if cfg.base == "" {
		fmt.Fprintln(os.Stderr, "error: -base is required")
		os.Exit(2)
	}
	if cfg.count < 1 {
		fmt.Fprintln(os.Stderr, "error: -count must be >= 1")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "benchcheck: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config) error {
	if _, err := exec.LookPath("benchstat"); err != nil {
		return fmt.Errorf("benchstat not found in PATH: %w", err)
	}

	headPkgs, err := resolvePackages(ctx, cfg.pkgs)
	if err != nil {
		return fmt.Errorf("discovering benchmark packages: %w", err)
	}
	if len(headPkgs) == 0 {
		fmt.Println("No benchmark packages found.")
		return nil
	}

	tmpDir, err := os.MkdirTemp("", "tessera-benchcheck-*")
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

	basePkgs, err := existingPackages(ctx, baseDir, headPkgs)
	if err != nil {
		return fmt.Errorf("resolving base packages: %w", err)
	}

	type target struct {
		label string
		dir   string
		pkgs  []string
		buf   bytes.Buffer
	}
	base := &target{label: "base", dir: baseDir, pkgs: basePkgs}
	head := &target{label: "head", dir: "", pkgs: headPkgs}

	// Warm up the Go build cache in both trees so compilation does not skew iteration 1.
	for _, t := range []*target{head, base} {
		if len(t.pkgs) == 0 {
			continue
		}
		if _, err := cmdOutput(ctx, t.dir, "go", append([]string{"test", "-run=^$", "-bench=^$"}, t.pkgs...)...); err != nil {
			return fmt.Errorf("warming %s build cache: %w", t.label, err)
		}
	}

	// Run packages sequentially (-p=1) to prevent cross-package CPU contention, and
	// alternate base/head order each iteration to cancel transient VM noise and drift.
	benchArgs := []string{"test", "-p=1", "-run=^$", "-bench=.", "-benchmem", "-benchtime=" + cfg.benchTime, "-count=1"}
	for i := 1; i <= cfg.count; i++ {
		fmt.Printf("=== Iteration %d/%d ===\n", i, cfg.count)
		order := []*target{base, head}
		if i%2 == 0 {
			order = []*target{head, base}
		}
		for _, t := range order {
			if len(t.pkgs) == 0 {
				continue
			}
			out, err := cmdOutput(ctx, t.dir, "go", append(slices.Clone(benchArgs), t.pkgs...)...)
			if err != nil {
				return fmt.Errorf("%s benchmark iteration %d: %w", t.label, i, err)
			}
			t.buf.Write(out)
		}
	}

	baseOut := filepath.Join(tmpDir, "base.txt")
	headOut := filepath.Join(tmpDir, "head.txt")
	if err := os.WriteFile(baseOut, base.buf.Bytes(), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(headOut, head.buf.Bytes(), 0o600); err != nil {
		return err
	}

	tableOut, err := cmdOutput(ctx, "", "benchstat", "base="+baseOut, "head="+headOut)
	if err != nil {
		return fmt.Errorf("running benchstat: %w", err)
	}
	fmt.Print(string(tableOut))

	csvOut, err := cmdOutput(ctx, "", "benchstat", "-format=csv", "base="+baseOut, "head="+headOut)
	if err != nil {
		return fmt.Errorf("running benchstat -format=csv: %w", err)
	}

	regressions, err := findRegressions(bytes.NewReader(csvOut), cfg.secOpThreshold, cfg.allocThreshold, len(basePkgs) > 0)
	if err != nil {
		return fmt.Errorf("parsing benchstat CSV: %w", err)
	}

	if cfg.summaryPath != "" {
		if err := writeSummary(cfg.summaryPath, cfg, tableOut, regressions); err != nil {
			return fmt.Errorf("writing summary: %w", err)
		}
	}

	if len(regressions) > 0 {
		isGHA := os.Getenv("GITHUB_ACTIONS") == "true"
		for _, r := range regressions {
			if isGHA {
				fmt.Printf("::error::%s\n", r)
			} else {
				fmt.Fprintf(os.Stderr, "REGRESSION: %s\n", r)
			}
		}
		return fmt.Errorf("detected %d statistically significant performance regression(s)", len(regressions))
	}

	fmt.Println("No statistically significant performance regressions detected.")
	return nil
}

func resolvePackages(ctx context.Context, flagVal string) ([]string, error) {
	if flagVal != "" {
		var pkgs []string
		for p := range strings.SplitSeq(flagVal, ",") {
			if p = strings.TrimSpace(p); p != "" {
				pkgs = append(pkgs, p)
			}
		}
		return pkgs, nil
	}

	out, err := exec.CommandContext(ctx, "git", "grep", "-l", "^func Benchmark", "--", "*_test.go").Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return nil, nil
		}
		return nil, err
	}

	var pkgs []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if line == "" {
			continue
		}
		dir := filepath.Dir(line)
		if dir == "." {
			pkgs = append(pkgs, ".")
		} else {
			pkgs = append(pkgs, "./"+filepath.ToSlash(dir))
		}
	}
	slices.Sort(pkgs)
	return slices.Compact(pkgs), nil
}

// existingPackages returns the subset of pkgs that resolve to valid Go packages in dir.
func existingPackages(ctx context.Context, dir string, pkgs []string) ([]string, error) {
	out, err := cmdOutput(ctx, dir, "go", append([]string{"list", "-e", "-f", "{{if not .Error}}{{.ImportPath}}{{end}}"}, pkgs...)...)
	if err != nil {
		return nil, err
	}

	var valid []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			valid = append(valid, line)
		}
	}
	return valid, nil
}

// findRegressions parses `benchstat -format=csv` output and returns any
// statistically significant regressions exceeding secOpLimit (for sec/op) or
// allocLimit (for B/op and allocs/op).
//
// If requireComparison is true and no "vs base" comparison table is found,
// an error is returned rather than silently passing.
//
// Throughput metrics like B/s are intentionally ignored because they are the
// inverse of sec/op and would double-report the same regression.
func findRegressions(r io.Reader, secOpLimit, allocLimit float64, requireComparison bool) ([]regression, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1

	var pkg, metric string
	var regs []regression
	var sawComparison bool

	for {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(row) == 1 {
			if p, ok := strings.CutPrefix(row[0], "pkg: "); ok {
				pkg = strings.TrimSpace(p)
				metric = ""
			}
			continue
		}
		if row[0] == "" && len(row) >= 7 && strings.TrimSpace(row[5]) == "vs base" {
			metric = strings.TrimSpace(row[1])
			sawComparison = true
			continue
		}
		if metric == "" || len(row) < 7 {
			continue
		}
		name := strings.TrimSpace(row[0])
		if name == "" || name == "geomean" {
			continue
		}

		// benchstat prints "~" when the difference is not statistically significant,
		// and "?" when base is 0 and head is non-zero (percentage is undefined).
		deltaStr := strings.TrimSpace(row[5])
		pVal := strings.TrimSpace(row[6])

		if deltaStr == "?" && (metric == "B/op" || metric == "allocs/op") {
			baseVal, err1 := strconv.ParseFloat(strings.TrimSpace(row[1]), 64)
			headVal, err2 := strconv.ParseFloat(strings.TrimSpace(row[3]), 64)
			if err1 == nil && err2 == nil && baseVal == 0 && headVal > 0 {
				regs = append(regs, regression{
					pkg:    pkg,
					name:   name,
					metric: metric,
					delta:  fmt.Sprintf("0 -> %s", strings.TrimSpace(row[3])),
					pValue: pVal,
				})
			}
			continue
		}

		if !strings.HasPrefix(deltaStr, "+") || !strings.HasSuffix(deltaStr, "%") {
			continue
		}
		delta, err := strconv.ParseFloat(deltaStr[1:len(deltaStr)-1], 64)
		if err != nil {
			return nil, fmt.Errorf("parsing delta %q for %s: %w", deltaStr, name, err)
		}

		switch metric {
		case "sec/op":
			if delta > secOpLimit {
				regs = append(regs, regression{pkg: pkg, name: name, metric: metric, delta: deltaStr, pValue: pVal})
			}
		case "B/op", "allocs/op":
			if delta > allocLimit {
				regs = append(regs, regression{pkg: pkg, name: name, metric: metric, delta: deltaStr, pValue: pVal})
			}
		}
	}
	if requireComparison && !sawComparison {
		return nil, errors.New("unexpected benchstat CSV format: no \"vs base\" comparison header found")
	}
	return regs, nil
}

func writeSummary(path string, cfg config, table []byte, regs []regression) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "## Go Benchmark Comparison (base vs PR)\n\n")
	fmt.Fprintf(&b, "Interleaved `-p=1 -count=%d -benchtime=%s` on the same runner.\n\n", cfg.count, cfg.benchTime)
	b.WriteString("```\n")
	b.Write(table)
	if len(table) > 0 && table[len(table)-1] != '\n' {
		b.WriteByte('\n')
	}
	b.WriteString("```\n")

	if len(regs) > 0 {
		b.WriteString("\n### Regressions detected\n\n")
		for _, r := range regs {
			fmt.Fprintf(&b, "- `%s`\n", r)
		}
	}

	if _, err := f.WriteString(b.String()); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// cmdOutput runs a command, returning its stdout. On failure, both stdout and
// stderr are included in the error so diagnostics (such as go test failures) are
// never lost.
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
