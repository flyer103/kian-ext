# ADR-001 — Code tasks and reconcile live in the reference bundle

- **Status**: accepted (owner gate, 2026-12-05) — follows kian-runtime ADR-129
- **Date**: 2026-12-05
- **Context**: [kian-runtime ADR-129](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-129-local-coding-tasks-worktree-pr-reconcile.md), [kian-runtime ADR-125](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-125-worker-delegated-local-agents.md), [kian-runtime ADR-049](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-049-harness-bridge-axis.md), the dependency rule in [README](../../README.md)

## Context

The runtime decides what a local coding task is: a worktree, a one-shot coding CLI,
a gate, a commit, a pull request and a later reconcile (kian-runtime ADR-129). This
repository decides where that capability lives. The repository, the coding CLIs and the
`gh` credential are on the `kian serve` host, so the tool must run in the serve process,
not on a worker and not in a kernel crate.

The extension repository has one composition root (`kian-ext-host`) and one reference
super-agent assembly (`kian-bundle`). The bundle already owns the pieces this tool needs:

- the selfdev publish port: worktree creation, commit, gate, push, pull request and the
  credential discipline (`crates/kian-bundle/src/selfdev_publish.rs:28-59`);
- the tool-scope hook: `JobBundlePolicy::tool_scope` returns a scope the kernel mounts on
  worker sessions (`crates/kian-bundle/src/job_policy.rs:139-146`);
- the host verb surface: `kian self`, `kian job`, `kian cron` and the other moved verbs
  (`crates/kian-ext-host/src/main.rs:190-200`).

The runtime deliberately keeps no coding-tool behavior in the kernel. The kernel keeps the
config section and the tool-scope seam; the bundle owns what the tool does.

## Decision

### D1 — Ownership

`kian-bundle` owns the coding capability in a new `code` module:

- `CodeTaskTool`: the `ToolProvider` for `code_task`;
- `CodeReconciler`: the receipt scanner and PR-state machine;
- `CodeConfig`: the typed view of the `code:` section, built from
  `kian_cli::config::CodeSection`;
- the receipt schema and the advisory lock.

`kian-ext-host` owns only the operator verb dispatch: `kian code reconcile` calls
`kian_bundle::code::reconcile(...)`, prints text or `--json`, and maps the result to an exit
code. It owns no PR logic.

The kernel owns the `code:` config section (`kian-cli/src/config.rs`), because the assembly
crate already owns the `selfdev:` and `cron:` sections and the bundle receives the parsed
`ServeConfig`. The kernel does not act on it.

### D2 — Dependency direction

`kian-bundle` is the reference assembly, not a capability crate. It already links
`kian-cli`, `kian-core`, `kian-exec`, `kian-store` and the other kernel crates; the
"capability crate depends only on `kian-abi`" rule in the README applies to optional
capability crates such as `kian-ext-web`, not to this assembly.

The one new dependency is `kian-endpoint`, and only for `kian_endpoint::agent::run`, the
single-sourced adapter launcher that already contains the five full-access invocation
shapes, the resume mapping, the answer extraction and the process-group kill. Copying
those flags into the bundle is rejected: two copies of a CLI invocation drift, and the
worker path would silently disagree with the serve path. If a future optional capability
crate needs the adapter runner, it gets its own ADR and a narrower seam; this ADR does not
widen the capability rule.

### D3 — Mounting

`BundleJobPolicy` gains an optional `CodeConfig`. Its `tool_scope` builds a chain:

1. the base worker provider;
2. the selfdev publish scope, when `selfdev.publish` exists;
3. the code-task scope, when `code:` exists.

Each scope wraps the previous one with `CombinedTools`; the resulting schema is the base
tools plus `publish` (if configured) plus `code_task` (if configured). With neither
section the hook returns `None` and the worker schema is byte-identical to today. With
only `code:` the schema carries `code_task`; with only `selfdev.publish` it carries
`publish` exactly as before.

`code_task` is mounted for every worker session, not only for selfdev jobs. The tool schema
names no agent and no model; the agent is resolved at call time. A deployment without
`code:` is byte-identical to the current one.

### D4 — Credentials and environment

The tool reads the push credential from `code.token_env` at call time and passes it only to
the push and the `gh` children. The coding agent and the gate get the variable removed.
The token is never written to a receipt, a tool result, a log or an event. The rest of the
serve process environment is inherited by the agent, so the operator must run `kian serve`
with only the credentials coding CLIs need. The bundle does not add a general environment
allowlist; that is a worker-side concern (kian-runtime ADR-128 T1).

The agent runs with the same full-access flags as the worker path. The worktree and the
gate are review bounds, not a security sandbox. This is the same declared boundary as
ADR-125; the bundle does not invent a sandbox the runtime does not have.

### D5 — The operator verb

`kian code reconcile [--config <path>] [--once] [--json]`:

- `--once` is the default and the only mode in this version; the flag exists so a cron
  entry can be explicit and a future watch mode can be opted into without changing the
  default.
- It reads the `code:` section, takes the repository from it, scans
  `<repo>/.agents/code/*.json` and applies the state machine in ADR-129 D5.
- Exit codes: `0` when every receipt is settled or waiting; `2` when at least one receipt
  is `needs_operator` or the config is invalid; the text/JSON output names each receipt's
  state and the concrete blocker.
- It never creates a task, never pushes, never merges and never deletes a branch whose PR
  is not proven merged.

### D6 — Tests

- L1: config parsing and validation; task-id derivation; receipt schema; the PR-state
  matrix with a fake `gh` (OPEN/BLOCKED/MERGED/CLOSED/cross-repository/missing); lock
  behaviour.
- L2: a scratch git repository and a local bare remote; a fake adapter that writes files;
  worktree creation, scope/artifact refusal, commit, a fake gate, push and cleanup; a
  second reconcile is a no-op.
- L3: one real `gh` pull request against a scratch GitHub repository, merged by the
  operator, then one real reconcile (env-gated, manual; the fake `gh` stays the CI proof).

## Invariants

- The runtime's event stream, job model and worker protocol are untouched.
- The tool and the verb live in the extension repository; the kernel only carries config.
- The capability dependency rule is not widened: only the reference assembly links the
  adapter runner.
- Merge authority stays outside the runtime; neither the tool nor reconcile merges.

## Non-goals

- A second coding tool on the worker path.
- Auto-merge, auto-rebase or review-comment handling.
- A general agent sandbox or a per-agent environment policy.
- A long-running reconcile watch; cron plus `--once` is the durable form.

## Consequences

- The extension repository gains one module, one host verb and one dependency.
- The kernel gains one config section and no behavior.
- A future optional capability that wants the adapter runner needs its own ADR rather than
  importing this one.
