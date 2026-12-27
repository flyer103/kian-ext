# kian-pool — Docker worker pool for Kian job runs

`pool_controller.py` keeps a pool of local Docker containers registered as Kian
workers. It scales between `min_workers` and `max_workers` from the demand of
active job runs, and never calls a cloud API or creates machines.

```text
channel / Router run_job
        │  durable job run (session + plan)
        ▼
  Kian conductor / placement
        │  capable workers offline or busy → defer (defer_budget_ms)
        ▼
  pool controller ── reads active job status + worker board
        │  demand = ready/dispatched steps whose requires name `capability`
        ├─ docker run  kian-worker-<slot>   (slot has its own home + repo clones)
        └─ docker rm   idle container + workspace after idle_grace_ms
        ▼
  kiand registers as <worker_id_prefix><slot> with declared capabilities
```

The controller only observes; it never writes the Kian event store. The Kian
job model remains the durable queue and the authority for placement, retries
and verdicts.

## Files

| File | Role |
|---|---|
| `pool_controller.py` | reconcile loop, slot lifecycle, warmup/once entry points |
| `Dockerfile` | worker image (OS packages + builder user; toolchains are host mounts) |
| `pool.yaml.example` | deployment configuration |
| `kian-pool.service` | systemd unit |

## Requirements

- Docker Engine on the host.
- A host user (default `builder`, uid 996) that owns the agent home, the git
  checkouts, `/srv/work/.cargo` and `/srv/work/.rustup`, and has `gh` auth.
- A running `kian` with `workers:` listening on `127.0.0.1:7400` and the worker
  token in `/etc/kian/kian.env`.
- A template home at `home_template` (default `/srv/kian-pool/template`): the
  agent CLI configs, `.agents` (AGENTS.md + skills), `kiand.yaml`, `.config/gh`
  and `.gitconfig` copied from the host builder home. Large caches
  (`.codex` runtime stores, `.cargo`, `.rustup`, cloned repositories) are not
  copied into the template.

A slot's workspace is a copy of the template plus a fresh local clone of each
configured repository on its own `pool/slot-<slot>-<timestamp>` branch. Clones
are used instead of git worktrees because a worktree's absolute gitdir path is
not present inside the container. The slot is deleted with its container when
the pool scales down; a branch an agent pushed survives on the remote.

## Setup

```bash
sudo docker build -t kian-worker:local contrib/kian-pool
sudo install -d -m 755 /opt/kian/pool
sudo install -m 755 contrib/kian-pool/pool_controller.py /opt/kian/pool/
sudo install -m 644 contrib/kian-pool/pool.yaml.example /opt/kian/pool/pool.yaml
# edit /opt/kian/pool/pool.yaml for the host
sudo install -m 644 contrib/kian-pool/kian-pool.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo python3 /opt/kian/pool/pool_controller.py --config /opt/kian/pool/pool.yaml --warmup
sudo systemctl enable --now kian-pool
```

`--warmup` starts each slot once so its worker id and capabilities land in the
Kian registry, then removes the container. The registry keeps the id after the
worker goes offline, which is what lets a queued step wait for a capable worker
while the pool scales from zero. On a fresh deployment run `--warmup` once.

`--once` performs one reconcile cycle, for tests and manual operation.

## Demand and scaling

- **Demand** is the number of unfinished plan steps whose `requires` contains
  `capability` and whose plan dependencies are settled (or which are already
  `dispatched`). A step deferred because every capable worker is offline or busy
  emits no event, so the stream-only status view shows it as `pending`; the
  controller therefore derives readiness from the plan's `depends_on` plus the
  status states instead of trusting a `ready` spelling. A step blocked behind an
  unfinished dependency does not add demand.
- **Scale up** starts the lowest free slot while running containers are below
  `min(max_workers, max(min_workers, demand))`.
- **Scale down** removes idle containers above target, highest slot first,
  only after `idle_grace_ms`. A worker with a live job attempt or a CLI-reported
  `bound_session` is never removed. If the worker board, job status or binding
  read fails, the cycle makes no scaling decision.
- Every container worker declares the `pool.ephemeral` capability (the controller
  always appends it). Kian keeps the worker id in its durable registry so queued
  placement can wait for a capable worker and the pool can scale it back; clients
  that understand the capability, such as dsh-kian, hide the id while it is offline
  so a scaled-to-zero pool does not appear as a row of offline workers.
- **Unhealthy container**: a running container whose worker has not been online
  for `unhealthy_after_ms` is removed and recreated on the same slot; the
  workspace is kept. A non-running container is removed and its slot is
  re-created on demand.

## Failure semantics

| Situation | Behaviour |
|---|---|
| kian is down | `/workers`, job status or store read fails → no scaling decisions |
| controller restarts | containers are discovered by the `kian.pool=container` label; idle timers reset to now |
| container crashes | next demand cycle restarts the same worker id; the slot workspace is reused |
| job step fails while worker is removed after grace | the job model owns the verdict and retry; the workspace was idle with no live binding |
| template or repo missing | slot preparation fails loudly in the journal; the slot is retried after `start_backoff_ms` |

## Limits

- The pool is bounded by the host's CPU and memory (the reference deployment is
  2 vCPU / 7.7 GiB, `max_workers: 2`). Containers share the host kernel and the
  mounted toolchains; they are not a security boundary for untrusted code.
- The controller does not manage Kian credentials: it passes the existing
  host env file to the container and never logs its values.
- Long-lived per-slot state that has not been pushed to a remote is lost when
  its idle container and workspace are removed. Agents are expected to push and
  report a PR link as part of their task.
