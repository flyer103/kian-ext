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

- A capability crate depends on `kian-abi` and on no other kernel crate.
- A **host binary** is the composition root: it links `kian-cli`, contributes its capability
  crates through `ExtensionHost`, and runs. That is the one named exception, confined to one
  binary.
- The dependency is one-way, and every extension is optional: without it the runtime behaves
  exactly as it does with it installed, minus that capability.
- A component whose only kernel contact is a documented wire/ABI contract may link **no kernel
  crate at all** — the macOS iMessage bridge, reached over loopback HTTP
  ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md)).

## Layout

| Path | Role |
|---|---|
| `crates/kian-ext-core` | Shared substrate: the hook-port wiring an extension implements (`NullHookBus`, `ClosedSettleCtl`), one module per externalized capability. |
| `crates/kian-ext-web` | `web_search` / `web_fetch` as a `kian-abi`-only `ToolProvider`, with its own config and fail-closed key read ([ADR-098](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-098-extension-host-composition-root.md)). |
| `crates/kian-ext-lark` | Feishu/Lark channel transport as a `kian-abi`-only `ChannelAdapter`; parses its own `lark:` block, long-polls and sends over the Open APIs, reads `KIAN_LARK_APP_ID` / `KIAN_LARK_APP_SECRET` fail-closed ([ADR-101](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-101-lark-transport-out-of-tree.md)). |
| `crates/kian-ext-wechat` | WeChat iLink transport plus the QR login flow; owns the `0600` credential file and the reply-token state file ([ADR-102](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-102-wechat-transport-out-of-tree.md)). |
| `crates/kian-ext-imessage` | iMessage channel transport over the macOS bridge HTTP ABI; carries attachment rows onto the media edge and reads `KIAN_IMESSAGE_BRIDGE_TOKEN` fail-closed ([ADR-103](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-103-imessage-transport-out-of-tree.md)). |
| `crates/kian-ext-media` | `image_ocr` / `audio_transcribe` / `speech_synthesize` through `ExtensionHost::media`, writing synthesized audio through the kernel artifact store ([ADR-104](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-104-media-tools-out-of-tree.md)). |
| `crates/kian-ext-harness` | Protocol-neutral bridge skeleton: `HarnessSession`, capabilities, approvals, the `BridgeDriver` state machine and the erased `ExtensionLoopDriver` ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-claude` | Claude Code bridge (projection-only) over the skeleton, with a scripted fixture peer ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-codex` | Codex app-server bridge (JSON-RPC over stdio, projection-only), with a scripted fixture peer ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-dsh` | dsh v0 bridge: its own loop driver, event mapping and tool/post port ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-loop` | Out-of-tree loop driver over the drain port; the engine keeps the claim, the fencing CAS, the single end write and recovery ([ADR-105](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-105-out-of-tree-loop-drivers.md)). |
| `crates/kian-ext-host` | Composition-root binary: implements `ExtensionHost`, reads `extensions:`, serves the assembly with these capabilities, contributes harnesses and the capture proxy ([ADR-119](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-119-harness-contribution-seam.md)/[ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)), links `kian-bundle` ([ADR-112](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-112-host-owned-bundle-assembly.md)/[ADR-113](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-113-bundle-assembly-crate.md)/[ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)), and exposes the moved verbs (`wechat login`, `imessage check`, `job`, `cron`, `self evidence`, `self verify`). |
| `crates/kian-bundle` | Reference super-agent assembly: plugin registration, loop construction, cron policy and worktree executor, job policy, trigger coordinator, job/self verbs, conductor store and publish tool; the kernel keeps every durable semantic ([ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)). |
| `crates/kian-testkit` | Test-only e2e fixtures (`publish = false`): mock openai-compat provider, the `kian.yaml` writer, `NO_PROXY`/key bootstrap and boot helpers. |
| `crates/kian-ext-imessage-bridge` | macOS iMessage bridge daemon behind the loopback HTTP ABI (health/updates/attachment/send); links no kernel crate ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md), [CHANNEL-IMESSAGE §3](https://github.com/flyer103/kian-runtime/blob/main/design/CHANNEL-IMESSAGE.md#3-the-bridge)). |

## Build

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The `kian-abi` and `kian-cli` path dependencies point at a sibling clone of `kian-runtime`
(`../kian-runtime/crates/...`); `kian-store` is a host path dependency and `kian-core` appears
only in integration tests. That is the development-time shape until the facade's version policy
is settled. `kian-ext-imessage-bridge` has no path dependency at all and builds independently
(`cargo build -p kian-ext-imessage-bridge --release`), which lets it run as a LaunchAgent on a
Mac with no kernel checkout.

## Continuous integration

`.github/workflows/gates.yml` runs on every push to `main` and every pull request. Because
crates reach the kernel through `../kian-runtime/crates/...`, the workflow checks this
repository out at `kian-ext/` and the kernel at `kian/`.

- `fmt` is unconditional; `scope` classifies the diff, and only a crate change runs the full
  sweep (an unclassifiable diff falls back to it).
- `build` compiles and runs clippy with `-D warnings`; `tests-fast` covers every crate except
  the host; `tests-host` boots the full composition root in its own job with a 120-minute
  budget.
- Every suite runs with `--test-threads=1`: fixture peers pace themselves with short waits, and
  concurrent tests starve them on a two-core runner.
- `kernel-drift` runs weekly against the pinned kernel without `--locked`, so a seam change
  surfaces as a deliberate pin update rather than a stale-lock failure on an unrelated PR.

The kernel pin is the `KIAN_EXT_KERNEL_REF` repository variable (default `main`);
`workflow_dispatch` also accepts `kian_ref` for a one-off probe. A private kernel checkout needs
the `KIAN_EXT_KERNEL_TOKEN` secret; `KIAN_EXT_KERNEL_REPOSITORY` overrides the coordinate.

`crates/kian-ext-host/tests/serve_l3.rs` boots kernel plus host against a mock provider and a
local search endpoint, submits a turn whose tool call only the host-contributed `web_search` can
serve, and asserts `tool/call` → `tool/result` → `assistant/message` → `session/ended` on the
real SSE stream. The harness live suites skip unless their `KIAN_*_BIN` is set.

## Live verification

External-binary suites are opt-in by environment variable so the default sweep stays hermetic,
and a run that cannot complete is a failure, not a skip. Last live run (2026-12-02):

| Harness | Command | Outcome |
|---|---|---|
| Codex | `KIAN_CODEX_BIN=$(command -v codex) cargo test -p kian-ext-codex --test live` | **positive** — `input/admitted` → `turn/start` → `assistant/message` (`text: "pong"`) → `turn/end` (`final_answer`) |
| Claude | `KIAN_CLAUDE_BIN=$(command -v claude) cargo test -p kian-ext-claude --test live` | **honest failure** — the CLI was blocked on login, so the run ended at `turn/end` with `outcome: error` and no assistant message |
| dsh | `KIAN_DSH_PEER="node $(pwd)/contrib/dsh-v0-peer/dsh-v0-peer.mjs" cargo test -p kian-ext-dsh --test live` | **peer positive, model step error** — the peer completed the handshake and forwarded frames; the model error is accepted only as the honest `turn/end` branch |

## Run

```bash
cargo run --release -p kian-ext-host -- serve --config /path/to/kian.yaml
```

The host takes the same config as `kian` and serves the assembly plus the reference bundle: a
`superagent:` section boots Router/Worker here and is refused by the kernel-only `kian` binary.
It also carries the bundle's operator verbs — `job list|status|run|resume|cancel`,
`cron list|run-now|logs|rm`, `self evidence` and `self verify`.

The web tools are enabled by the host's `extensions:` block (the kernel refuses the retired
top-level `web:` key):

```yaml
extensions:
  web:
    api_key_env: DEEPSEEK_API_KEY
    search:
      max_results: 10
```

Media tools use a second contribution point, `ExtensionHost::media`, because they need the
artifact store built after the tool slot:

```yaml
artifacts:
  dir: .kian/artifacts
media:
  base_url: https://api.deepseek.com
  api_key_env: DEEPSEEK_API_KEY   # read at host assembly; missing = the host refuses startup
```

Channel transports are claimed by channel type. The host owns each block's grammar; the kernel
keeps routing, trust, admission, dedupe, receipts and the outbox, and treats the block as opaque:

```yaml
superagent:
  channels:
    lark-im:
      type: lark
      lark:                       # parsed by the host, not the kernel (ADR-101)
        topics: { "oc_xxxxxxxxxxxxxxxx": "team-im" }
        poll_interval_ms: 2000
```

The WeChat transport also owns the interactive login (the kernel has no `wechat` subcommand):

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

Credentials are env-only and fail closed at host assembly; with the kernel binary alone a
`type: lark` or `type: wechat` entry is refused, because no host claims it.

Harness bridges follow the same pattern: the kernel parses `superagent.harness.*` into an
adapter-neutral launch plan ([ADR-121](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-121-adapter-neutral-harness-launch-plans.md)), and this host turns it into a driver
contributed by name ([ADR-119](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-119-harness-contribution-seam.md)/[ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)):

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

The capture listener is host-owned: adapters point their provider base URL at it, the body is
recorded before it is forwarded, and an unrecordable request is refused rather than sent.

## Capabilities and their phase

| Phase | Capability | Status | Where the kernel keeps its own semantics |
|---|---|---|---|
| P1 | Web tools (`web_search` / `web_fetch`) | **landed** | tool calls, results, spill and replay stay kernel semantics; the provider and its config live here |
| P1 | Media tools (`image_ocr` / `audio_transcribe` / `speech_synthesize`) | **landed** ([ADR-104](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-104-media-tools-out-of-tree.md)) | tool calls, results, spill, replay, the artifact store and the media/voice edges stay in the kernel |
| P1 | iMessage bridge (macOS daemon) | **landed** ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md)) | the bridge owns the macOS side behind an unchanged HTTP ABI; the kernel keeps admission, dedupe and receipts |
| P1 | iMessage channel transport + preflight | **landed** ([ADR-103](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-103-imessage-transport-out-of-tree.md)) | the seam, admission, dedupe, `channel/delivered`, the outbox and the untrusted policy stay in the kernel |
| P1 | Lark channel transport | **landed** ([ADR-101](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-101-lark-transport-out-of-tree.md)) | the seam, admission, dedupe, `channel/delivered`, the outbox and routing stay in the kernel |
| P1 | WeChat iLink channel transport + QR login | **landed** ([ADR-102](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-102-wechat-transport-out-of-tree.md)) | the seam, admission, dedupe, `channel/delivered`, the outbox and routing stay in the kernel |
| P1 | GitHub webhook channel | planned | admission, dedupe and the inbox stay in the kernel; the channel maps platform events onto one idempotent submit |
| P1 | Declarative scheduling (cron) | **landed** ([ADR-115](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-115-cron-policy-in-the-bundle.md)) | a firing is an ordinary session input; the cursor, DST/misfire policy and claim-first tables stay in the kernel, and this host serves cron by linking `kian-bundle` (no separate scheduler, CRON-MODEL §7.3) |
| P1 | Read surface and export (read-model, archive) | **kernel semantics** ([ADR-118](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md)) | versions, delta reads, verified snapshots, views and export-only archive are the serving form the kernel guarantees |
| P1 | Economics and off-peak policies | **kernel semantics** ([ADR-118](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md)) | the cost projection renders the frozen job-status/metrics read plane; off-peak is an inbox eligibility decision that commits with the admitted row |
| P2 (prerequisite) | Out-of-tree loop driver (drain port) | **landed** ([ADR-105](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-105-out-of-tree-loop-drivers.md)) | the engine keeps the claim, the fencing epoch, the `expectedSeq` CAS, the single end write and recovery |
| P2 | Harness bridges (Claude Code / Codex / dsh) + request capture | **landed** ([ADR-119](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-119-harness-contribution-seam.md), [ADR-120](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-120-bundle-owned-capture-and-tool-pre-port.md), [ADR-121](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-121-adapter-neutral-harness-launch-plans.md), [ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)) | the kernel keeps the `superagent.harness.*` grammar, validation, selection, `session/created.bridge` marker bytes and the honest end; the adapters, skeleton and capture listener live here |
| P2 | Reference super-agent bundle assembly | **landed** ([ADR-112](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-112-host-owned-bundle-assembly.md), [ADR-113](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-113-bundle-assembly-crate.md), [ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)) | the host delegates `ExtensionHost::assemble` to `kian-bundle`; the kernel keeps drain, claim, fencing, end write, inbox, channel admission and receipts |
| P2 | Multi-agent bundle policy (task board, evidence gate, delivery routing) | planned | sessions and turns stay kernel primitives; the bundle composes them |
| P3 | Jobs and self-evolution as an external conductor | **landed** ([ADR-117](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-117-job-policy-in-the-bundle.md)) | the kernel exposes a `JobBundlePolicy` seam and names no job/selfdev type; the conductor, its stores and the publish tool are bundle policy |
| P4 | Memory and dreaming (evaluated) | **evaluated** ([ADR-110](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-110-memory-plane-stays-in-the-kernel.md)) | the note kind, its fold, the non-context rule, creation-time injection and the dream admission stay kernel semantics; views are not extracted |

## Constraints

- No new event kind: an extension can only use the kernel's event vocabulary and wire API.
- Out-of-process extensions cannot append arbitrary events; their authority is what the kernel
  API expresses.
- Additive changes only on the wire; a breaking `kian-abi` change is a major version.

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
