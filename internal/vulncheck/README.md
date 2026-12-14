# `vulncheck`

`vulncheck` wraps [`govulncheck`](https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck) for CI:

- **PR diff mode (`-base=<ref>`):** Scans called (symbol-level) vulnerabilities on the PR and compares against the base commit in a temporary `git worktree`, exiting non-zero only if the PR introduces new vulnerability IDs not already present on the base branch.
- **Main issue-sync mode (`-sync_issue`):** Scans `main` and creates, updates, or closes a single GitHub tracking issue so pre-existing vulnerabilities are surfaced without blocking unrelated PRs.

## Local Usage

Requires `govulncheck` in your `PATH`:

```sh
go install golang.org/x/vuln/cmd/govulncheck@latest
```

Check whether your current working tree introduces any new vulnerabilities relative to `main`:

```sh
go run ./internal/vulncheck -base=main
```

Scan only the current working tree (exits non-zero if any called vulnerabilities exist):

```sh
go run ./internal/vulncheck
```

Run `go run ./internal/vulncheck -h` for all flags and defaults.

## Why This Exists

Running plain `govulncheck ./...` as a required PR check blocks every unrelated PR whenever a new Go toolchain or dependency advisory is published against `main`.

- **Diff-only PR gating:** Unrelated PRs remain green when `main` has pre-existing vulnerabilities, while PRs that introduce a newly called vulnerability still fail CI.
- **Fast path:** PRs that do not touch Go files or module files skip scanning, and PRs with zero called vulnerabilities skip scanning the base worktree.
- **Deduplicated main tracking:** [`.github/workflows/govulncheck-main.yml`](../../.github/workflows/govulncheck-main.yml) runs on pushes to `main` and daily on a schedule, maintaining one tracking issue that updates only when the active vulnerability set or fix version changes and closes automatically once `main` is clean.
