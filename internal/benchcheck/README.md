# `benchcheck`

`benchcheck` runs Go benchmarks interleaved between a base git commit and the current working tree on the same machine, compares them with [`benchstat`](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat), and exits non-zero if any statistically significant regression exceeds the configured thresholds.

## Local Usage

Requires `benchstat` in your `PATH`:

```sh
go install golang.org/x/perf/cmd/benchstat@latest
```

Compare your current working tree against `main`:

```sh
go run ./internal/benchcheck -base=main
```

Target specific packages or shorten iterations while iterating locally:

```sh
go run ./internal/benchcheck -base=main -pkgs=./internal/parse,./client -count=6 -benchtime=200ms
```

Run `go run ./internal/benchcheck -h` for all flags and defaults.

## Why This Exists

Previously, CI ran `go test -bench` once on a GitHub-hosted runner and compared `ns/op` against historical runs stored in `gh-pages` from different VMs on different days. Without dedicated hardware, wall-clock comparisons across runners produced mostly false positives (`fail-on-alert` had to be disabled on PRs) while still spamming PR comments and breaking fork PRs due to `pull-requests: write` permissions.

`benchcheck` improves signal-to-noise on shared runners without needing dedicated hardware:
- **Same-VM, interleaved runs (`-p=1`):** Both `base` and `head` run sequentially and in alternating order on the same CPU/time window, cancelling out cross-runner variance and transient noisy-neighbor drift.
- **Statistical filtering (`benchstat`):** Uses Mann-Whitney U significance testing (`n=6`), ignoring noisy (`~`) differences.
- **Deterministic allocation gating:** `B/op` and `allocs/op` are hardware-independent, so tighter thresholds (`10%` and `0 -> non-zero`) catch real regressions reliably even on shared VMs.
- **Local reproducibility:** Contributors can run the exact same check locally when CI flags a regression.
- **Minimal YAML:** Keeps [`.github/workflows/benchmark-go-pr.yml`](../../.github/workflows/benchmark-go-pr.yml) free of inline bash/Python and automatically vets/tests the tooling with `go test ./...`.

## Alternatives Considered

1. **Pure YAML + `benchstat` (report-only, no Go code):**
   Two `actions/checkout` steps (`base` and `head`), a short interleaved `for` loop in the workflow, and `benchstat >> $GITHUB_STEP_SUMMARY`. Requires zero custom Go code, but `benchstat` always exits `0` — regressions would never fail CI and would be missed unless someone manually inspects the Job Summary on every PR.

2. **Hybrid (YAML handles checkouts + loop + `benchstat`; Go only gates CSV):**
   Moves the two checkouts and benchmark loop into the workflow YAML and shrinks `benchcheck` to ~90 lines reading `benchstat -format=csv` on stdin. This was a close runner-up because it eliminates the `git worktree` and `go list` orchestration, but it sacrifices the ability to reproduce and debug a CI benchmark failure locally with a single command.

3. **Existing third-party tools / services:**
   - `WillAbides/benchdiff` / `benchdiff-action`: closest standalone Go CLI, but unmaintained since 2023 and does not interleave base/head iterations.
   - Continuous benchmarking platforms (e.g. CodSpeed, Bencher): solid options if microbenchmarking becomes a major focus, but add external service/dependency overhead beyond what Tessera's current microbenchmark suite needs.
