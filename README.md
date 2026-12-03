# kian-ext

Out-of-tree capability extensions for [kian-runtime](https://github.com/flyer103/kian-runtime).
The runtime is a durable execution kernel; this repository carries the capability that is
*policy and edge*, not kernel semantics.

## The dependency rule

```text
capability crate  -->  kian-abi  -->  kian-core (concepts, seam traits, hook ports)
                                -->  kian-sdk  (frozen wire client)

host binary       -->  kian-cli (the assembly crate)  +  capability crates
```

- A capability crate depends on `kian-abi` and on no other crate of the kernel.
- A **host binary** is the composition root of an installation: it links the kernel's assembly
  crate (`kian-cli`), contributes its capability crates through `ExtensionHost`, and then runs.
  That is the one named exception to the rule above, and it is confined to one binary.
- The dependency is one-way: kian-runtime never depends on an extension.
- An extension is optional. Without it the runtime behaves exactly as it does with it
  installed, minus that capability: the kernel's promises (durable execution, byte-exact
  replay, cost-stable caching) are not delegated here.
- A component whose only kernel contact is a documented wire/ABI contract may link **no kernel
  crate at all**. The macOS iMessage bridge is the first: the kernel reaches it over loopback
  HTTP, so it moved here as a standalone daemon while the ABI contract stayed in the kernel
  ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md)).

## Layout

| Path | Role |
|---|---|
| `crates/kian-ext-core` | Shared substrate: the hook-port wiring an extension implements
  (`NullHookBus` as the observe-nothing default, `ClosedSettleCtl` as the admit-nothing
  settle control). Later phases add one module per externalized capability. |
| `crates/kian-ext-web` | The client-side web tools (`web_search` / `web_fetch`) as a
  `kian-abi`-only `ToolProvider`, with its own config parsing and fail-closed key read (moved
  out of the kernel per [ADR-098](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-098-extension-host-composition-root.md)). |
| `crates/kian-ext-lark` | The Feishu/Lark channel transport as a `kian-abi`-only
  `ChannelAdapter` (moved out per [ADR-101](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-101-lark-transport-out-of-tree.md)):
  it parses its own `lark:` section (opaque to the kernel), polls chat history and sends replies
  over the Open APIs, and reads `KIAN_LARK_APP_ID` / `KIAN_LARK_APP_SECRET` fail-closed. |
| `crates/kian-ext-wechat` | The WeChat iLink channel transport plus the QR credential flow as
  `kian-abi`-only code (moved out per
  [ADR-102](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-102-wechat-transport-out-of-tree.md)):
  it parses its own `wechat:` section, long-polls iLink, sends reply-only messages, and owns the
  `0600` credential file and the reply-token state file. |
| `crates/kian-ext-imessage` | The iMessage channel transport as a `kian-abi`-only
  `ChannelAdapter` over the macOS bridge HTTP ABI (moved out per
  [ADR-103](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-103-imessage-transport-out-of-tree.md)):
  it parses its own `imessage:` section, long-polls the bridge, carries attachment rows onto the
  media edge, and reads `KIAN_IMESSAGE_BRIDGE_TOKEN` fail-closed. |
| `crates/kian-ext-media` | The client-side media tools (`image_ocr` / `audio_transcribe` /
  `speech_synthesize`) as a `kian-abi`-only `ToolProvider`, contributed through
  `ExtensionHost::media` (moved out per
  [ADR-104](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-104-media-tools-out-of-tree.md)):
  it owns the media HTTP client, writes synthesized audio through the kernel's artifact store,
  and parses its own `media:` section fail-closed. |
| `crates/kian-ext-harness` | The shared harness-bridge skeleton: the protocol-neutral session vocabulary
  (`HarnessSession`, capabilities, approvals), the `BridgeDriver` loop state machine and its
  drain-port mirror, plus the erased `ExtensionLoopDriver` wrapper the host hands the kernel
  (moved out per [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)); it names only
  `kian-abi` types. |
| `crates/kian-ext-claude` | The Claude Code bridge adapter (projection-only: no `step/request`,
  no cache accounting) over the skeleton, with its scripted fixture peer (moved out per
  [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-codex` | The Codex app-server bridge adapter (JSON-RPC over stdio,
  projection-only) over the skeleton, with its scripted fixture peer (moved out per
  [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-dsh` | The dsh v0 bridge: its own loop driver, event mapping, tool/post port
  and scripted fixture peer as `kian-abi`-only code (moved out per
  [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-loop` | An out-of-tree loop driver over the kernel's drain port: the control flow inside a drain as an `ExtensionLoopDriver`, with the engine keeping the claim, the fencing CAS, the single end write and the recovery outcome (moved out per [ADR-105](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-105-out-of-tree-loop-drivers.md)); it drives one recorded turn over a fake drain in its tests and names only `kian-abi` types. |
| `crates/kian-ext-host` | The composition-root binary: implements `ExtensionHost`, reads the
  kernel's opaque `extensions:` map, serves the kernel assembly with this workspace's
  capabilities installed, contributes the harness bridges through a capture proxy
  (`ExtensionHost::harnesses`, ADR-119/122), links this workspace's `kian-bundle` and
  delegates `ExtensionHost::assemble` to it (ADR-112/113, ADR-123), and exposes the moved
  kernel verbs (`wechat login`, `imessage check`, `job ...`, `cron ...`, `self evidence`,
  `self verify`). |
| `crates/kian-bundle` | The reference super-agent bundle assembly: `BundleHost` over the
  kernel's assembly seam, owning plugin registration, the loop construction, the cron policy
  loop and its worktree executor, the job policy and the trigger coordinator, the job/self
  verbs, the conductor store and port adapters, the publish tool and the harness mount
  reconciliation (moved out of the kernel repository per
  [ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md));
  the kernel keeps every durable semantic (store tables, the ticks that consume its fields,
  channel admission/receipts/outbox, read planes). |
| `crates/kian-testkit` | Test-only e2e fixtures for this workspace (`publish = false`): the
  scripted mock openai-compat provider, the `kian.yaml` writer with its drain/lease tuning
  knobs, the `NO_PROXY`/key bootstrap and the boot helpers; a dev-dependency only, never part
  of a product graph. |
| `crates/kian-ext-imessage-bridge` | The macOS-side iMessage bridge: a standalone daemon behind the
  kernel's loopback HTTP ABI (health/updates/attachment/send). Links no kernel crate; the ABI
  contract stays in the kernel's
  [CHANNEL-IMESSAGE §3](https://github.com/flyer103/kian-runtime/blob/main/design/CHANNEL-IMESSAGE.md#3-the-bridge)
  (moved out per [ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md)). |

## Build

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The `kian-abi` and `kian-cli` path dependencies point at a sibling clone of `kian-runtime`
(`../kian-runtime/crates/kian-abi`, `../kian-runtime/crates/kian-cli`); `kian-store` is a path dependency of the
host (the media provider receives its `ArtifactStore`), and `kian-core` is used by its integration
tests. That is the development-time shape; a published release replaces it once the facade's
version policy is settled.

`kian-ext-imessage-bridge` is the exception with no path dependency at all — it clones and builds
independently (`cargo build -p kian-ext-imessage-bridge --release`), which is what lets it run as a
LaunchAgent on a Mac that has no kernel checkout.

## Continuous integration

The gates above run in `.github/workflows/gates.yml` on every push to `main` and every pull
request. Because crates reach the kernel through `../kian-runtime/crates/...`, the workflow checks this
repository out at `kian-ext/` and the kernel at `kian/`, then runs cargo from `kian-ext/`.

- `fmt` checks formatting on every change. It is cheap and unconditional.
- `scope` classifies the diff; a change that touches no crate cannot break the workspace, so
  the build/lint/test sweep only runs when it does. Any diff it cannot classify falls back
  to the full sweep.
- `build` builds the workspace and runs clippy with `-D warnings`. Splitting the compile from
  the tests fails a broken build once instead of once per test job, and populates the cache
  the test jobs reuse.
- `tests-fast` runs every crate except the host: the capability crates, the bundle and its
  unit/integration suites.
- `tests-host` runs the host's end-to-end suites, which boot the composition root (kernel +
  `KianExtHost` + bundle) and dominate the wall clock; it gets its own job and its own
  timeout.
- Every suite runs with `--test-threads=1`: the harness suites spawn fixture peers and pace
  themselves with short waits, and two concurrent tests on a two-core runner starve those
  waits.
- `kernel-drift` runs weekly and on demand against the pinned kernel without `--locked`, so a
  kernel seam change or version bump surfaces as a job to update the pin and the lock in a
  conscious change instead of a stale-lock failure on an unrelated pull request.

Each job declares an explicit `timeout-minutes`. A timeout means the runner is too small for
the suite we chose to keep, not that the code is broken; raise the budget deliberately rather
than dropping coverage. The host job is the first to hit it: 35 integration test binaries boot the full
assembly, so it is budgeted at 120 minutes where the rest of the sweep gets 60.

The suite is not only unit tests. `crates/kian-ext-host/tests/serve_l3.rs` boots the full
composition root — the kernel plus `KianExtHost` — against a mock provider and a local search
endpoint, submits a turn whose tool call can only be served by the host-contributed `web_search`,
and asserts the `tool/call` → `tool/result` → `assistant/message` → `session/ended` chain on the
real SSE stream. The env-gated harness suites in `kian-ext-claude` / `kian-ext-codex` /
`kian-ext-dsh` are the external-binary leg: they skip unless their `KIAN_*_BIN` variable is set,
and a live run reports its honest outcome (a model-side failure stays a failure).

The kernel revision is the repository variable `KIAN_EXT_KERNEL_REF` (Settings -> Secrets and
variables -> Actions -> Variables), default `main`. While a kernel change is unmerged, set it
to that branch, or pass `kian_ref` to a manual run; the host and the capability crates are
developed against the kernel extension contract, so the pin is explicit. `workflow_dispatch`
also accepts `kian_ref` for a one-off probe without editing repository settings. A private
kernel checkout additionally needs the `KIAN_EXT_KERNEL_TOKEN` secret; a public one uses the
workflow token, and `KIAN_EXT_KERNEL_REPOSITORY` overrides the default repository coordinate.

## Live verification

The external-binary leg is opt-in by environment variable so the default sweep stays
hermetic, and the run's honest outcome is the evidence. The truth table as of the last live
run (2026-12-02) is:

| Harness | Command | Outcome |
|---|---|---|
| Codex | `KIAN_CODEX_BIN=$(command -v codex) cargo test -p kian-ext-codex --test live` | **positive** — `input/admitted` → `turn/start` → `assistant/message` (`text: "pong"`) → `turn/end` (`final_answer`) on the kernel event stream |
| Claude | `KIAN_CLAUDE_BIN=$(command -v claude) cargo test -p kian-ext-claude --test live` | **honest failure** — the local Claude CLI was blocked on its login state, so the run ended at `turn/end` with `outcome: error` and no assistant message; the suite reports the failure rather than skipping it |
| dsh | `KIAN_DSH_PEER="node $(pwd)/contrib/dsh-v0-peer/dsh-v0-peer.mjs" cargo test -p kian-ext-dsh --test live` | **peer protocol positive, model step error** — the v0 contract peer answered the handshake and forwarded frames, the model step returned an error, and the suite accepts that only as the honest `turn/end` `outcome: error` branch; a missing frame chain still fails it |

A live suite that is not given its binary skips with a message naming the variable. A live
suite that runs and cannot complete is a failure, not a skip: an unavailable model is a
model-side error, never a pass. This is deliberate — the kernel's rule is that interrupted is
not failed and a failed turn is not completed, and the harness leg measures the same thing.

## Run

```bash
cargo run --release -p kian-ext-host -- serve --config /path/to/kian.yaml
```

The host takes the same config file as the `kian` binary and serves the kernel assembly plus
this workspace's reference bundle: a `superagent:` section boots the Router/Worker bundle here
and is refused by the kernel-only `kian` binary. It also carries the bundle's operator verbs —
`job list|status|run|resume|cancel`, `cron list|run-now|logs|rm`, `self evidence` and
`self verify`. A capability that is configured in that file contributes its tool providers; a
capability that is not configured contributes nothing, and the served tool list stays what the
kernel alone mounts.
The web tools are enabled by the host's block:

```yaml
extensions:
  web:
    api_key_env: DEEPSEEK_API_KEY
    search:
      max_results: 10
```

The kernel refuses the retired top-level `web:` key at load rather than silently dropping it.

The media tools take a second contribution point, `ExtensionHost::media`, because they need the
artifact store, which the assembly builds after the tool slot. The host parses the `media:` block
(the kernel keeps it only as an opaque presence flag for shaping and the channel edge):

```yaml
artifacts:
  dir: .kian/artifacts
media:
  base_url: https://api.deepseek.com
  api_key_env: DEEPSEEK_API_KEY   # read at host assembly; missing = the host refuses startup
```

Run `kian-ext-host serve` to mount the three tools; the `kian` binary never mounts a media tool.

Channel transports are assembled the same way. The lark transport is claimed when a channel of
`type: lark` is declared; the host owns the `lark:` block's grammar, so the kernel keeps the
channel name, routing, trust, admission, dedupe, receipts and the outbox, and treats the block as
opaque:

```yaml
superagent:
  channels:
    lark-im:
      type: lark
      lark:                       # parsed by the host, not the kernel (ADR-101)
        topics: { "oc_xxxxxxxxxxxxxxxx": "team-im" }
        poll_interval_ms: 2000
```

The credentials are env-only and fail closed at host assembly; with the kernel binary alone the
`type: lark` entry is refused, because no host claims it.

The WeChat transport is claimed the same way, and its interactive login moved into the host binary
(the kernel has no `wechat` subcommand):

```yaml
superagent:
  channels:
    wechat-ops:
      type: wechat
      wechat:                     # parsed by the host, not the kernel (ADR-102)
        credentials_file: /path/to/wechat-credentials.json
        topics: { "user@example.com": "ops" }
```

```bash
cargo run --release -p kian-ext-host -- wechat login --config /path/to/kian.yaml
```

The QR flow writes the same `0600` JSON credential file the kernel contract describes; the file
is read at host assembly, so a stale token pauses that channel exactly as before.

Harness bridges are contributed the same way. A `superagent.harness.claude` / `.codex` / `.dsh`
section is parsed by the kernel into an adapter-neutral launch plan (ADR-121); this host turns it
into a driver, erases it behind the kernel's out-of-tree loop port and contributes it by name, so
the kernel keeps the selection, the marker bytes and the honest end (ADR-119/122):

```yaml
superagent:
  harness:
    claude:
      command: claude
      args: ["--print"]
      max_steps: 48
    capture:                    # optional: the host serves the loopback recorder
      max_body_bytes: 8388608
  worker:
    harness: claude
```

```bash
cargo run --release -p kian-ext-host -- serve --config /path/to/kian.yaml
```

The capture listener is host-owned: adapters point their provider base URL at it, the body is
recorded before it is forwarded, and an unrecordable request is refused rather than sent. Live
smoke suites (`KIAN_CLAUDE_BIN` / `KIAN_CODEX_BIN` / `KIAN_DSH_BIN`) run in this repository; the
kernel's own binary refuses a harness section it cannot mount.

## Capabilities and their phase

| Phase | Capability | Status | Where the kernel keeps its own semantics |
|---|---|---|---|
| P1 | Web tools (`web_search` / `web_fetch`) | **landed** | tool calls, results, spill and replay stay kernel semantics; the provider and its config live here |
| P1 | Media tools (`image_ocr` / `audio_transcribe` / `speech_synthesize`) | **landed** ([ADR-104](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-104-media-tools-out-of-tree.md)) | tool calls, results, spill, replay, the artifact store, the media/voice channel edges and `kian artifacts put` stay in the kernel; the provider and its `media:` block live here |
| P1 | iMessage bridge (macOS daemon) | **landed** ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md)) | the bridge owns the macOS side behind an unchanged HTTP ABI; the kernel keeps admission, dedupe and receipts |
| P1 | iMessage channel transport + preflight | **landed** ([ADR-103](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-103-imessage-transport-out-of-tree.md)) | the seam, admission, dedupe, the `channel/delivered` receipt, the outbox, the untrusted policy and the answer gate stay in the kernel; the transport parses its own `imessage:` section and owns `imessage check` |
| P1 | Lark channel transport | **landed** ([ADR-101](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-101-lark-transport-out-of-tree.md)) | the seam, admission, dedupe, the `channel/delivered` receipt, the outbox and routing stay in the kernel; the transport maps Feishu events onto the seam and owns its cursor |
| P1 | WeChat iLink channel transport + QR login | **landed** ([ADR-102](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-102-wechat-transport-out-of-tree.md)) | the seam, admission, dedupe, the `channel/delivered` receipt, the outbox and routing stay in the kernel; the transport maps iLink updates onto the seam and the host owns `wechat login` |
| P1 | GitHub webhook channel | planned | admission, dedupe and the inbox stay in the kernel; the channel maps platform events onto one idempotent submit |
| P1 | Declarative scheduling (cron) | **landed** through the linked bundle ([ADR-115](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-115-cron-policy-in-the-bundle.md)) | a firing is an ordinary session input; the schedule cursor, the DST/misfire policy and the claim-first `cron_schedules`/`cron_firings` tables stay in the kernel. This host serves cron by linking `kian-bundle`, whose assembly arms the 1s ticker in-process - never by running a separate scheduler (CRON-MODEL §7.3 forbids that) |
| P1 | Read surface and export (read-model, archive) | **kernel semantics** ([ADR-118](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md)) | versions, delta reads, verified snapshots, views and export-only archive are the serving form the kernel guarantees over the event stream; an extension consumes the export/SSE surface and owns its own eventual consistency |
| P1 | Economics and off-peak policies | **kernel semantics** ([ADR-118](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md)) | the cost projection renders the frozen job-status/metrics read plane with no bundle assembled, and off-peak is an inbox eligibility decision that commits with the admitted row; an extension still picks its own `defer` and timing from outside |
| P2 (prerequisite) | Out-of-tree loop driver (drain port) | **landed** ([ADR-105](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-105-out-of-tree-loop-drivers.md)) | the engine keeps the claim, the fencing epoch, the `expectedSeq` CAS, the single atomic end write and recovery; a host driver owns only the control flow, and a contribution plus the `superagent:` bundle are refused together |
| P2 | Harness bridges (Claude Code / Codex / dsh) + request capture | **landed**
([ADR-119](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-119-harness-contribution-seam.md), [ADR-120](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-120-bundle-owned-capture-and-tool-pre-port.md),
[ADR-121](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-121-adapter-neutral-harness-launch-plans.md), [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)) | the kernel keeps the
`superagent.harness.*` grammar, its validation and error strings, per-agent selection, the
`session/created.bridge` marker bytes, the advisory tool/pre port, admission and the honest
end; the adapters, the shared skeleton, the request-capture listener and `request_bytes`
classification live here. This host contributes the named drivers through
`ExtensionHost::harnesses`, so the kernel binary alone refuses a harness section. |
| P2 | Reference super-agent bundle assembly | **landed** ([ADR-112](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-112-host-owned-bundle-assembly.md), [ADR-113](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-113-bundle-assembly-crate.md), [ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)) | this workspace's `crates/kian-bundle` owns the reference assembly and the host delegates `ExtensionHost::assemble` to it, so a `superagent:` config served here boots the Router/Worker bundle while a kernel-only `kian serve` refuses it; the kernel keeps the drain, claim, fencing, end write, inbox, channels admission and receipts |
| P2 | Multi-agent bundle policy (task board internals, evidence gate, delivery routing) | planned | sessions and turns stay kernel primitives; the bundle composes them |
| P3 | Jobs and self-evolution as an external conductor | **landed** ([ADR-117](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-117-job-policy-in-the-bundle.md)) | the kernel exposes a `JobBundlePolicy` seam (wire, catalog install, one-time initialize, channel observer, worker tool scope) and names no job or selfdev type: the conductor, its store/port adapters, the trigger coordinator, the `job`/`self` verbs and the publish tool are the reference bundle's policy, mounted through that seam. This host serves them by linking its own `kian-bundle`; a host that contributes no policy keeps the honest unmounted-run path |
| P4 | Memory and dreaming (evaluated) | **evaluated** ([ADR-110](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-110-memory-plane-stays-in-the-kernel.md)) | the note kind, its fold, the non-context rule, creation-time injection, the dream admission and idempotency keys, the injection caps and the frozen prompt stay kernel semantics; the only extractable layer is the read-time views, and it is not extracted |

## Constraints

- No new event kind: an extension can only use the kernel's event vocabulary and wire API.
- Out-of-process extensions cannot append arbitrary events; their authority is what the kernel
  API expresses.
- Additive changes only on the wire; a breaking `kian-abi` change is a major version.

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
