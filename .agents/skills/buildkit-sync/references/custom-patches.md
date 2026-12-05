# EarthBuild Custom Patches (MADR-Lite)

Baseline: `moby/buildkit` **`v0.20.2`**

## Active Patches

| ID | Feature / Context | Primary Files | Retirement Criteria |
| :--- | :--- | :--- | :--- |
| **ADR-001** | Embedded registry proxy & `earthlyoutputs` exporter (PR #24 half-close fix) | `exporter/earthlyoutputs/export.go`, `exporter/earthlyoutputs/registry/eodriver/eodriver.go`, `api/services/registry/registry.proto`, `api/services/registry/server.go`, `api/services/registry/copy.go`, `client/registry.go` | Keep while `earthbuild` uses `earthlyoutputs` & `/earthly.registry.v1.Registry`. |
| **ADR-002** | Session providers (`localhost`, `pullping`, `socketforward`) & gRPC timeout interceptor | `session/localhost/localhost.go`, `session/pullping/pullping.go`, `session/socketforward/socket.go`, `session/configurabletimeout.go`, `session/grpc.go`, `session/manager.go`, `cmd/buildkitd/timeout_interceptor.go` | Keep while `earthbuild` uses `LOCALLY`, `pullping`, and `socketforward`. |
| **ADR-003** | Solver caps, exec timeouts/`SOCKET`/`HOST_BIND` mounts & graph error tracker (`helpMe`/`dgstTrackerInst`) | `solver/pb/ops.proto`, `solver/pb/caps.go`, `solver/llbsolver/ops/exec.go`, `solver/llbsolver/mounts/mount.go`, `solver/llbsolver/bridge.go`, `solver/inconsistent_graph_state_error_tracker.go`, `solver/scheduler.go`, `solver/debug.go`, `solver/progress.go` | Audit `solver/scheduler.go` (`helpMe`/`dgstTrackerInst`) & `solver/llbsolver/ops/exec.go` (`SOCKET`/`HOST_BIND`) on each bump; edge merge (`v0.14.1`) & `SECRET`/`SSH`/`TMPFS` (`v0.15.2`, `v0.16.0` `3c87ba1bd`) upstreamed; `SOCKET` mounts keep `Input` 0 (upstream sets `pb.Empty` on secret/ssh since `v0.16.0`), so daemon skip stays; `helpMe` kept; `desired_state`/`actives_history` fields folded into upstream's `debugSchedulerInconsistentGraphState` (`v0.17.0` `2f18b835c`) so it logs once, retire via decoupled PR (FORK-REVIEW D1). |
| **ADR-004** | Runc container stats monitor & cache GC analytics | `executor/runcexecutor/monitor_stats.go`, `cache/gcanalytics.go`, `cache/manager.go`, `api/services/control/control.proto`, `api/types/worker.proto`, `control/control.go`, `client/workers.go`, `client/shutdown.go` | Keep while `earthbuild` queries worker stats & GC analytics. |
| **ADR-005** | Anonymous auth token detection, URL credential redaction, weighted sem & Git CLI | `session/auth/auth.proto`, `util/resolver/authorizer.go`, `util/urlutil/redact.go`, `util/semutil/weighted.go`, `worker/containerd/containerd.go` (`WorkerOptions.ParallelismSem`), `util/gitutil/git_cli.go`, `source/git/source.go` | Drop individual helpers when upstream adds native equivalents. |
| **ADR-006** | Client hook used by `earthbuild`: nil-safe `FrontendAttrs` when gateway builds pass cache imports | `client/solve.go` | Drop when upstream `client/solve.go` handles nil `opt.FrontendAttrs`. |
| **ADR-007** | Upstream bug fixes not yet in `moby/buildkit`: per-call words buffer in dockerfile shell lexer (`4c935cf9a` regression; `ProcessWords` dropped text before `${var:-default}`) | `frontend/dockerfile/shell/lex.go`, `frontend/dockerfile/shell/wordsTest` | Drop each fix when upstream fixes it; `git fetch moby` then check `git log <base>..moby/master -- <file>` on each bump. |

## Retired Patches

- **RET-001 (`earthbuild/fsutil`)**: Dropped in `5fe7531de` (#49, `v0.14.1`) -> superseded by upstream `github.com/tonistiigi/fsutil`.
- **RET-002 (`getMountDeps` `SECRET`/`SSH`/`TMPFS` skip)**: Dropped in `v0.15.2` sync -> upstreamed by `d1d3ad8da`; fork keeps only `SOCKET`/`HOST_BIND` case (ADR-003).
- **RET-003 (`dockerui.Client.SetBuildContext`)**: Dropped (`v0.15.2`) -> the CLI (`EarthBuild/earthbuild` #1127) `FROM DOCKERFILE` uses upstream `dockerfile2llb.ConvertOpt.MainContext` (since `v0.13.0`); `frontend/dockerui/` now matches upstream.

## Resolution Rules

- **Workflows**: Conflict -> keep fork full-SHA pins + `TODO(jhorsts)` deviations; take upstream action version bumps and newly auto-merged jobs/steps, re-pinned to full SHA (`# vX.Y.Z`; verify with `git grep -n 'uses:' .github/workflows/ | grep -vE '@[0-9a-f]{40}' | grep -vE 'uses:\s+\./'`). Resolve `vN` -> commit SHA with `git ls-remote <action> 'refs/tags/vN*'` using the peeled `^{}` line for annotated tags or the direct ref for lightweight tags, and name the exact `vN.x.y` tag resolving to that commit SHA (via `^{}` if annotated, or direct ref if lightweight). Fork pin a major behind upstream = bump lost in resolution.
- **Unused/superseded code**: No callers in `.` or `../earthbuild`, or superseded by upstream API -> delete instead of carrying forward. Deletion needs `../earthbuild` change -> keep in sync; retire via separate decoupled PRs (`buildkit-audit` suggests these).
- **Dockerfile `buildkit-version`**: Keep `RELEASE_VERSION` + `version.Package=github.com/EarthBuild/buildkit`; drop upstream's hard `exit 1` without git dir (`earth` builds from git refs/worktrees, `.git` outside context).
- **`snapshot/diffapply_linux.go`**: Keep `uint64(stat.Dev)` & `Rdev: 0`; linux/mips64 `Stat_t.Dev`/`Rdev` are `uint32`, upstream form fails to compile there.
- **Fork-delta check**: `git diff --no-ext-diff <base> <fork>` vs `git diff --no-ext-diff <target> <layer2>` (excl. `vendor/`, `*.pb.go`, `go.sum`); every difference intentional.
- **Protos (`v0.17.3`, gogoproto removed `1a3fc0aa1`)**: fork `.proto` need full `option go_package = "github.com/moby/buildkit/<pkg>"` (`;earthly_registry_v1` keeps the registry Go package name); no `gogoproto.*` options (`google.protobuf.Timestamp` -> `timestamppb`); no `//go:generate protoc` stubs, `make generated-files` finds every `*.proto`. Generated renames to port: enum `X` -> `Msg_X`, `GetSize_` -> `GetSize`, `Size_:` -> `Size:`, `_Svc_serviceDesc` -> `Svc_ServiceDesc`, `Mount.Input`/`Output` are `int64` (`int64(pb.Empty)`).
- **Worker/executor args (`v0.20.2`, CDI)**: fork-only `runc.NewWorkerOpt` args (`hooks`, `sampleFrequency`) stay last; upstream-added args (`cdiManager`) go in upstream's position so call sites diff minimally. Same for `runcexecutor.Opt`/struct fields: upstream field + fork field, both kept.
- **Upstream unpins (`@main`)**: upstream sometimes swaps a SHA pin for a branch (`13d1368a2`, `docs-upstream.yml`); auto-merges silently. Re-pin to the branch's commit as of the upstream change.
- **Markers**: New fork-only code -> `// earth-specific: <why>`; leave legacy `earthly-specific` markers.
