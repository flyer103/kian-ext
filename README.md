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
| `crates/kian-ext-dsh-channel` | DSH channel transport as a `kian-abi`-only `ChannelAdapter`: long-polls the Mac bridge, spools outbound deliveries store-and-forward so a closed DSH panel never parks a reply, reads `KIAN_DSH_BRIDGE_TOKEN` fail-closed ([ADR-133](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-133-dsh-transport-out-of-tree.md), [CHANNEL-DSH](https://github.com/flyer103/kian-runtime/blob/main/design/CHANNEL-DSH.md)). |
| `crates/kian-ext-media` | `image_ocr` / `audio_transcribe` / `speech_synthesize` through `ExtensionHost::media`, writing synthesized audio through the kernel artifact store ([ADR-104](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-104-media-tools-out-of-tree.md)). |
| `crates/kian-ext-harness` | Protocol-neutral bridge skeleton: `HarnessSession`, capabilities, approvals, the `BridgeDriver` state machine and the erased `ExtensionLoopDriver` ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-claude` | Claude Code bridge (projection-only) over the skeleton, with a scripted fixture peer ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-codex` | Codex app-server bridge (JSON-RPC over stdio, projection-only), with a scripted fixture peer ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-dsh` | dsh v0 bridge: its own loop driver, event mapping and tool/post port ([ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)). |
| `crates/kian-ext-loop` | Out-of-tree loop driver over the drain port; the engine keeps the claim, the fencing CAS, the single end write and recovery ([ADR-105](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-105-out-of-tree-loop-drivers.md)). |
| `crates/kian-ext-host` | Composition-root binary: implements `ExtensionHost`, reads `extensions:`, serves the assembly with these capabilities, contributes harnesses and the capture proxy ([ADR-119](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-119-harness-contribution-seam.md)/[ADR-122](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-122-harness-bridges-out-of-tree.md)), links `kian-bundle` ([ADR-112](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-112-host-owned-bundle-assembly.md)/[ADR-113](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-113-bundle-assembly-crate.md)/[ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)), and exposes the moved verbs (`wechat login`, `imessage check`, `dsh check`, `job`, `cron`, `self evidence`, `self verify`). |
| `crates/kian-bundle` | Reference super-agent assembly: plugin registration, loop construction, cron policy and worktree executor, job policy, trigger coordinator, job/self verbs, conductor store and publish tool; the kernel keeps every durable semantic ([ADR-123](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-123-reference-bundle-leaves-the-kernel-repo.md)). |
| `crates/kian-testkit` | Test-only e2e fixtures (`publish = false`): mock openai-compat provider, the `kian.yaml` writer, `NO_PROXY`/key bootstrap and boot helpers. |
| `crates/kian-ext-imessage-bridge` | macOS iMessage bridge daemon behind the loopback HTTP ABI (health/updates/attachment/send); links no kernel crate ([ADR-099](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-099-imessage-bridge-out-of-tree.md), [CHANNEL-IMESSAGE §3](https://github.com/flyer103/kian-runtime/blob/main/design/CHANNEL-IMESSAGE.md#3-the-bridge)). |
| `crates/kian-ext-dsh-bridge` | macOS DSH bridge daemon behind the loopback HTTP ABI (health/updates/panel updates/send): the durable panel-to-kernel queue and the send target of the `type: dsh` channel; links no kernel crate ([ADR-133](https://github.com/flyer103/kian-runtime/blob/main/design/decisions/ADR-133-dsh-transport-out-of-tree.md), [CHANNEL-DSH §3](https://github.com/flyer103/kian-runtime/blob/main/design/CHANNEL-DSH.md#3-the-bridge)). |

## Build

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The `kian-abi` and `kian-cli` path dependencies point at a sibling clone of `kian-runtime`
(`../kian-runtime/crates/...`); `kian-store` is a host path dependency and `kian-core` appears
only in integration tests. That is the development-time shape until the facade's version policy
is settled. CI pins that sibling checkout to `KIAN_EXT_KERNEL_PIN` in
[`.github/workflows/gates.yml`](.github/workflows/gates.yml) (currently
`50381e5080861250ce07eb49a30077cf662c831f`). To bump it, check out the new kernel SHA, run
`cargo build --workspace` so `Cargo.lock` records any new kernel dependency, handle any new
seam variants, then update the pin. The weekly kernel-drift job still builds against kernel
`main`. `kian-ext-imessage-bridge` has no path dependency at all and builds independently
(`cargo build -p kian-ext-imessage-bridge --release`), which lets it run as a LaunchAgent on a
Mac with no kernel checkout.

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

The DSH transport is a `type: dsh` channel over the Mac-local DSH bridge; the DSH GUI is one
client of that bridge, but the bridge owns the queue, so a reply handed to a closed panel is
delivered when it reopens instead of parking in the kernel outbox:

```yaml
superagent:
  channels:
    dsh:
      type: dsh
      dsh:                        # parsed by the host, not the kernel (ADR-133)
        bridge_url: "http://127.0.0.1:7421"
        topics: { "main": "dsh" }
        state_dir: /srv/kian/.state/dsh
```

```bash
KIAN_DSH_BRIDGE_TOKEN=... cargo run --release -p kian-ext-host -- dsh check --config /path/to/kian.yaml
```

Credentials are env-only and fail closed at host assembly; with the kernel binary alone a
`type: lark`, `type: wechat` or `type: dsh` entry is refused, because no host claims it.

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

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
