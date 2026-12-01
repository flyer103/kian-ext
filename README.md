# kian-ext

Out-of-tree capability extensions for [kian](https://github.com/flyer103/kian-runtime).
The runtime is a durable execution kernel; this repository carries the capability that is
*policy and edge*, not kernel semantics.

## The one rule

```text
kian-ext  --->  kian-abi  --->  kian-core (concepts, seam traits, hook ports)
                          --->  kian-sdk  (frozen wire client)
```

- An extension depends on `kian-abi` and on no other kian crate.
- The dependency is one-way: kian never depends on an extension.
- An extension is optional. Without it the runtime behaves exactly as it does with it
  installed, minus that capability: the kernel's promises (durable execution, byte-exact
  replay, cost-stable caching) are not delegated here.

## Layout

| Path | Role |
|---|---|
| `crates/kian-ext-core` | Shared substrate: the hook-port wiring an extension implements
  (`NullHookBus` as the observe-nothing default, `ClosedSettleCtl` as the admit-nothing
  settle control). Later phases add one module per externalized capability. |

## Build

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The `kian-abi` path dependency points at a sibling `kian` checkout (`../kian/crates/kian-abi`).
That is the development-time shape; a published `kian-abi` release replaces it once the
facade's version policy is settled.

## Capabilities and their phase

| Phase | Capability | Where the kernel keeps its own semantics |
|---|---|---|
| P1 | Channels (WeChat/iLink, iMessage bridge, Lark, GitHub webhooks) | admission, dedupe and the inbox stay in the kernel; the channel maps platform events onto one idempotent submit |
| P1 | Declarative scheduling (cron) | a firing is an ordinary session input; the schedule cursor and DST/misfire policy live here |
| P1 | Read surface and export (read-model, archive) | the event stream is truth; views and exports are derived, rebuildable, eventually consistent |
| P1 | Economics and off-peak policies | cost projections and eligibility gates over kernel events, no kernel write |
| P1 | Media and web tools | tools and providers, served to the loop through the extension's own tool provider |
| P2 | Multi-agent bundle (Router/Worker, task board, evidence gate) | sessions and turns stay kernel primitives; the bundle composes them |
| P3 | Jobs and self-evolution as an external conductor | a run is an ordinary session; the frozen plan, evidence pack and publish ladder live here |
| P4 | Memory and dreaming (evaluated) | notes stay non-context events in the kernel; injection policy is the open seam |

## Constraints

- No new event kind: an extension can only use the kernel's event vocabulary and wire API.
- Out-of-process extensions cannot append arbitrary events; their authority is what the kian
  API expresses.
- Additive changes only on the wire; a breaking `kian-abi` change is a major version.

## License

Apache-2.0.
