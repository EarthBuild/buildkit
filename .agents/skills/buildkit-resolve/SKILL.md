---
name: buildkit-resolve
description: Builds 2-layer `gh-stack` PRs for `moby/buildkit` tags, resolves merge conflicts with minimal diff, and retires patches.
argument-hint: "[moby-tag]"
context: fork
user-invocable: false
---

## ROE
- **Scope**: `WRITE_WORKSPACE`
- **Allowed**: `gh-stack` branches, `git add`, `git commit`, conflict edits, patch retirement, `make generated-files`, `make vendor`, `codebase-memory-mcp`, `gopls-mcp-server` (`go_diagnostics`).
- **Forbidden**: Unnecessary divergence from `moby/buildkit`; resolving conflicts in Layer 1.

## Protocol
1. **Layer 1 (`gh stack init chore-buildkit-merge-<target>-unresolved --base "$fork"`)**: Require clean `git status --short` (else `STATUS: ESCALATE`); capture `fork=$(git branch --show-current)` first. Read `<base>` from `custom-patches.md` (default `<target>`: next minor, latest patch). Run `rc=0; out=$(git merge-tree --write-tree --merge-base=<base> "$fork" <target>) || rc=$?; [ "$rc" -le 1 ] && tree=${out%%$'\n'*} && commit=$(printf 'chore: merge <target> (unresolved)\n%s' "${out#"$tree"}" | git commit-tree "${tree:?}" -p "$fork" -p "<target>^{commit}") && git reset --hard "${commit:?}"` (retains upstream history + conflict report; merge-commit PR #1).
2. **Layer 2 (`gh stack add chore-buildkit-merge-<target>`)**: Branch atop Layer 1; follow `buildkit-audit` plan and `.agents/skills/buildkit-sync/references/custom-patches.md`.
3. Resolve every conflict in Layer 1's commit body (incl. modify/delete) and markers: keep active ADRs & `version.Package` (`github.com/EarthBuild/buildkit`), drop retired patches, run codegen/vendor.
4. Apply `custom-patches.md` Resolution Rules (workflow pins, unused/superseded code, fork markers).
5. Clean auto-merges can break fork code -> compile packages + tests in container.
6. Run `go_diagnostics` on modified `.go` files; return `BLUF-SBAR`.
