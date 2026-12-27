#!/usr/bin/env python3
"""Elastic Docker worker pool for Kian job runs.

The controller owns local Docker containers only. It never calls a cloud API
and never creates machines. Its reconcile loop reads active job runs, counts
container-capable steps that are ready or dispatched, and keeps between
min_workers and max_workers containers running. Idle containers are removed
with their per-slot workspace after a grace period.

A slot is one worker id (`<worker_id_prefix><slot>`) and one isolated
workspace: a copy of the agent home template plus fresh local clones of the
configured repositories. The controller never writes to the Kian event store.
"""

from __future__ import annotations

import argparse
import json
import pwd
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

PROXY_FREE_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
TERMINAL_JOB_STATUSES = {"succeeded", "failed", "cancelled"}
RUN_WINDOW_MS = 12 * 60 * 60 * 1000
MAX_CANDIDATE_RUNS = 2000
GIT_TIMEOUT_S = 120
FETCH_TIMEOUT_S = 25


def log(message: str) -> None:
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(f"{stamp} {message}", flush=True)


class ControllerError(RuntimeError):
    pass


class PoolController:
    def __init__(self, config_path: Path):
        with config_path.open() as handle:
            config = yaml.safe_load(handle)
        self.kian = config["kian"]
        self.pool = config["pool"]
        self.kian_config = str(self.kian["config"])
        self.kian_db = str(self.kian["db"])
        self.kian_url = str(self.kian["url"]).rstrip("/")
        self.kian_cli = str(self.kian.get("cli", "/opt/kian/bin/kian"))
        self.request_timeout_s = float(self.kian.get("request_timeout_ms", 5000)) / 1000.0

        self.image = str(self.pool["image"])
        self.worker_id_prefix = str(self.pool["worker_id_prefix"])
        self.container_prefix = str(self.pool["container_prefix"])
        self.max_workers = int(self.pool["max_workers"])
        self.min_workers = int(self.pool["min_workers"])
        if self.min_workers < 0 or self.max_workers < self.min_workers:
            raise ControllerError("min_workers/max_workers are out of order")
        self.capability = str(self.pool.get("capability", "container"))
        self.capabilities = [str(item) for item in self.pool.get("capabilities", ["container"])]
        if "pool.ephemeral" not in self.capabilities:
            self.capabilities.append("pool.ephemeral")
        self.description = str(self.pool.get("description", "Kian container worker"))
        self.network = str(self.pool.get("network", "host"))
        self.mounts = [str(item) for item in self.pool.get("mounts", [])]
        self.env_file = str(self.pool["env_file"])
        self.register_to = str(self.pool.get("register_to", "127.0.0.1:7400"))
        self.workspace_root = str(self.pool.get("workspace_root", "/srv/work"))
        self.home_template = Path(self.pool["home_template"])
        self.slots_dir = Path(self.pool["slots_dir"])
        self.code_root_host = Path(self.pool["code_root_host"])
        self.code_root_guest = str(self.pool["code_root_guest"])
        self.repos = [str(item) for item in self.pool.get("repos", [])]
        self.task_user = str(self.pool.get("task_user", "builder"))
        self.task_uid = pwd.getpwnam(self.task_user).pw_uid
        self.task_gid = pwd.getpwnam(self.task_user).pw_gid
        self.idle_grace_s = float(self.pool.get("idle_grace_ms", 300000)) / 1000.0
        self.unhealthy_after_s = float(self.pool.get("unhealthy_after_ms", 180000)) / 1000.0
        self.poll_interval_s = float(self.pool.get("poll_interval_ms", 4000)) / 1000.0
        self.startup_timeout_s = float(self.pool.get("startup_timeout_ms", 120000)) / 1000.0
        self.start_backoff_s = float(self.pool.get("start_backoff_ms", 30000)) / 1000.0

        self.last_busy: dict[int, float] = {}
        self.started_at: dict[int, float] = {}
        self.start_failed_at: dict[int, float] = {}
        self.not_online_since: dict[int, float] = {}
        self.last_summary: tuple[int, int, int, str] | None = None
        self.last_summary_at = 0.0

    # -- process helpers ---------------------------------------------------

    def as_task_user(self, args: list[str], timeout: float = 60.0) -> subprocess.CompletedProcess:
        environment = {
            "HOME": str(Path(self.workspace_root)),
            "PATH": "/opt/kian/bin:/opt/node/bin:/srv/work/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "LANG": "C.UTF-8",
        }
        return subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout,
            user=self.task_uid,
            group=self.task_gid,
            extra_groups=[],
            env=environment,
            check=False,
        )

    def docker(self, args: list[str], timeout: float = 60.0) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["docker", *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def worker_id(self, slot: int) -> str:
        return f"{self.worker_id_prefix}{slot}"

    def slot_home(self, slot: int) -> Path:
        return self.slots_dir / str(slot) / "home"

    # -- Kian observation --------------------------------------------------

    def active_jobs(self) -> list[dict] | None:
        """Every active job run: its run id, plan steps, and status view.

        Returns None when the store or the status surface cannot be read, so
        the caller can skip scaling decisions for this cycle.
        """
        cutoff = int(time.time() * 1000) - RUN_WINDOW_MS
        try:
            connection = sqlite3.connect(
                f"file:{self.kian_db}?mode=ro", uri=True, timeout=5.0
            )
        except sqlite3.Error as error:
            log(f"store unavailable: {error}")
            return None
        try:
            rows = connection.execute(
                "select session, ts, envelope from events "
                "where kind='input/admitted' and ts>=? and envelope like '%\"job\":{%' "
                "order by ts desc limit ?",
                (cutoff, MAX_CANDIDATE_RUNS),
            ).fetchall()
            jobs = []
            for session, ts, envelope in rows:
                try:
                    marker = json.loads(envelope).get("bytes", {}).get("job")
                except (ValueError, AttributeError):
                    continue
                if not isinstance(marker, dict):
                    continue
                last = connection.execute(
                    "select kind from events where session=? order by seq desc limit 1",
                    (session,),
                ).fetchone()
                if last is not None and last[0] == "session/ended":
                    continue
                plan = marker.get("plan") if isinstance(marker.get("plan"), dict) else {}
                jobs.append(
                    {
                        "session": session,
                        "run_id": marker.get("run_id"),
                        "plan_steps": plan.get("steps") or [],
                        "admitted_ms": ts,
                    }
                )
        except sqlite3.Error as error:
            log(f"store read failed: {error}")
            return None
        finally:
            connection.close()

        active = []
        for job in jobs:
            run_id = job.get("run_id")
            if not isinstance(run_id, str) or not run_id:
                continue
            view = self.job_status(run_id)
            if view is None:
                return None
            if view.get("ended_ms") is not None:
                continue
            if view.get("status") in TERMINAL_JOB_STATUSES:
                continue
            job["view"] = view
            active.append(job)
        return active

    def job_status(self, run_id: str) -> dict | None:
        url = f"{self.kian_url}/jobs/{urllib.parse.quote(run_id, safe='')}"
        try:
            with PROXY_FREE_OPENER.open(url, timeout=self.request_timeout_s) as response:
                body = json.load(response)
        except Exception as error:  # noqa: BLE001 - any read failure makes demand unknown
            log(f"job status read failed for {run_id}: {error}")
            return None
        view = body.get("view")
        return view if isinstance(view, dict) else None

    def online_workers(self) -> set[str] | None:
        try:
            with PROXY_FREE_OPENER.open(
                f"{self.kian_url}/workers", timeout=self.request_timeout_s
            ) as response:
                body = json.load(response)
        except Exception as error:  # noqa: BLE001
            log(f"workers board read failed: {error}")
            return None
        online = set()
        for worker in body.get("workers") or []:
            if worker.get("state") == "online" and isinstance(worker.get("id"), str):
                online.add(worker["id"])
        return online

    def bound_workers_from_cli(self) -> set[str] | None:
        try:
            result = subprocess.run(
                [self.kian_cli, "workers", "--config", self.kian_config, "--json"],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            if result.returncode != 0:
                log(f"worker binding read failed: {result.stderr.strip()[:160]}")
                return None
            body = json.loads(result.stdout)
        except Exception:  # noqa: BLE001 - the live board and job attempts still work
            return None
        bound = set()
        for worker in body.get("workers") or []:
            worker_id = worker.get("id")
            if worker.get("bound_session") and isinstance(worker_id, str):
                bound.add(worker_id)
        return bound

    def container_states(self) -> dict[int, dict] | None:
        try:
            result = self.docker(
                [
                    "ps",
                    "-a",
                    "--filter",
                    "label=kian.pool=container",
                    "--format",
                    "{{json .}}",
                ],
                timeout=20,
            )
        except Exception as error:  # noqa: BLE001
            log(f"docker ps failed: {error}")
            return None
        if result.returncode != 0:
            log(f"docker ps failed: {result.stderr.strip()[:200]}")
            return None
        states = {}
        for line in result.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except ValueError:
                continue
            labels = {}
            for item in str(raw.get("Labels") or "").split(","):
                if "=" in item:
                    key, value = item.split("=", 1)
                    labels[key] = value
            slot = labels.get("kian.slot")
            if not slot or not slot.isdigit():
                continue
            states[int(slot)] = {
                "name": raw.get("Names", ""),
                "state": str(raw.get("State", "")).lower(),
                "labels": labels,
            }
        return states

    # -- workspace lifecycle ----------------------------------------------

    def git_fetch(self, repo: Path) -> None:
        try:
            result = self.as_task_user(
                ["git", "-C", str(repo), "fetch", "--quiet", "origin"],
                timeout=FETCH_TIMEOUT_S,
            )
            if result.returncode != 0:
                log(f"git fetch failed for {repo.name}: {result.stderr.strip()[:160]}")
        except subprocess.TimeoutExpired:
            log(f"git fetch timed out for {repo.name}")

    def prepare_slot(self, slot: int) -> None:
        home = self.slot_home(slot)
        marker = home / ".kian-pool-slot"
        if marker.exists():
            return
        slot_dir = self.slots_dir / str(slot)
        log(f"preparing isolated workspace for slot {slot}")
        if slot_dir.exists():
            shutil.rmtree(slot_dir)
        if not self.home_template.is_dir():
            raise ControllerError(f"home template is missing: {self.home_template}")
        make = self.as_task_user(["mkdir", "-p", str(slot_dir)], timeout=30)
        if make.returncode != 0:
            raise ControllerError(f"mkdir failed: {make.stderr.strip()[:200]}")
        copy = self.as_task_user(["cp", "-a", str(self.home_template), str(home)], timeout=120)
        if copy.returncode != 0:
            raise ControllerError(f"home copy failed: {copy.stderr.strip()[:200]}")
        relative_root = Path(self.code_root_guest).relative_to(self.workspace_root)
        for repo_name in self.repos:
            source = self.code_root_host / repo_name
            if not (source / ".git").exists():
                raise ControllerError(f"repository is missing or not a git checkout: {source}")
            self.git_fetch(source)
            destination = home / relative_root / repo_name
            parent = self.as_task_user(["mkdir", "-p", str(destination.parent)], timeout=30)
            if parent.returncode != 0:
                raise ControllerError(f"workspace mkdir failed: {parent.stderr.strip()[:200]}")
            clone = self.as_task_user(
                ["git", "clone", "--quiet", "--local", str(source), str(destination)],
                timeout=GIT_TIMEOUT_S,
            )
            if clone.returncode != 0:
                raise ControllerError(
                    f"clone of {repo_name} failed: {clone.stderr.strip()[:200]}"
                )
            has_origin_main = self.as_task_user(
                ["git", "-C", str(destination), "rev-parse", "--verify", "--quiet", "origin/main"],
                timeout=15,
            )
            base = "origin/main" if has_origin_main.returncode == 0 else "HEAD"
            branch = f"pool/slot-{slot}-{int(time.time())}"
            checkout = self.as_task_user(
                ["git", "-C", str(destination), "checkout", "--quiet", "-b", branch, base],
                timeout=60,
            )
            if checkout.returncode != 0:
                raise ControllerError(
                    f"checkout of {repo_name} failed: {checkout.stderr.strip()[:200]}"
                )
        mark = self.as_task_user(
            ["sh", "-c", f"printf '%s\\n' '{int(time.time())}' > '{marker}'"], timeout=15
        )
        if mark.returncode != 0:
            raise ControllerError(f"slot marker failed: {mark.stderr.strip()[:160]}")

    def cleanup_slot(self, slot: int) -> None:
        slot_dir = (self.slots_dir / str(slot)).resolve()
        root = self.slots_dir.resolve()
        if slot_dir == root or root not in slot_dir.parents:
            raise ControllerError(f"refusing to remove a path outside slots_dir: {slot_dir}")
        shutil.rmtree(slot_dir, ignore_errors=True)

    def remove_container(self, slot: int, cleanup: bool) -> bool:
        name = f"{self.container_prefix}{slot}"
        result = self.docker(["rm", "-f", name], timeout=60)
        if result.returncode != 0 and "No such container" not in result.stderr:
            log(f"docker rm failed for {name}: {result.stderr.strip()[:200]}")
            return False
        self.started_at.pop(slot, None)
        self.not_online_since.pop(slot, None)
        self.last_busy.pop(slot, None)
        if cleanup:
            try:
                self.cleanup_slot(slot)
            except ControllerError as error:
                log(str(error))
                return False
        log(f"removed container {name}" + (" and its workspace" if cleanup else ""))
        return True

    def start_container(self, slot: int) -> bool:
        name = f"{self.container_prefix}{slot}"
        worker_id = self.worker_id(slot)
        home = self.slot_home(slot)
        if not Path(self.env_file).is_file():
            log(f"env file is missing: {self.env_file}")
            return False
        try:
            self.prepare_slot(slot)
        except (ControllerError, subprocess.TimeoutExpired) as error:
            log(f"slot {slot} preparation failed: {error}")
            return False
        self.docker(["rm", "-f", name], timeout=60)
        args = [
            "run",
            "-d",
            "--name",
            name,
            "--label",
            "kian.pool=container",
            "--label",
            f"kian.slot={slot}",
            "--label",
            f"kian.worker.id={worker_id}",
            "--network",
            self.network,
            "-v",
            f"{home}:{self.workspace_root}",
        ]
        for mount in self.mounts:
            args += ["-v", mount]
        args += [
            "--env-file",
            self.env_file,
            self.image,
            "--register-to",
            self.register_to,
            "--endpoint-id",
            worker_id,
            "--workspace-root",
            self.workspace_root,
            "--description",
            self.description,
        ]
        for capability in self.capabilities:
            args += ["--capability", capability]
        try:
            result = self.docker(args, timeout=90)
        except subprocess.TimeoutExpired:
            log(f"docker run timed out for {name}")
            return False
        if result.returncode != 0:
            log(f"docker run failed for {name}: {result.stderr.strip()[:300]}")
            self.docker(["rm", "-f", name], timeout=60)
            return False
        now = time.time()
        self.started_at[slot] = now
        self.last_busy[slot] = now
        self.not_online_since[slot] = now
        log(f"started container {name} as worker {worker_id} ({result.stdout.strip()[:12]})")
        return True

    # -- demand and reconciliation ----------------------------------------

    def compute_demand(self) -> tuple[int, set[str]] | None:
        jobs = self.active_jobs()
        if jobs is None:
            return None
        demand = 0
        busy: set[str] = set()
        for job in jobs:
            status_steps = {
                step.get("id"): step for step in job["view"].get("steps") or []
            }
            for plan_step in job["plan_steps"]:
                if not isinstance(plan_step, dict):
                    continue
                requires = plan_step.get("requires") or []
                if self.capability not in requires:
                    continue
                status = status_steps.get(plan_step.get("id"))
                if not status:
                    continue
                state = status.get("state")
                if state in ("settled", "skipped"):
                    continue
                if state == "dispatched":
                    demand += 1
                    continue
                dependencies = plan_step.get("depends_on") or []
                if isinstance(dependencies, list) and all(
                    (status_steps.get(dependency) or {}).get("state") == "settled"
                    for dependency in dependencies
                ):
                    demand += 1
            for status in job["view"].get("steps") or []:
                for attempt in status.get("attempts") or []:
                    worker = attempt.get("worker")
                    if worker and attempt.get("ended_ms") is None:
                        busy.add(worker)
        return demand, busy

    def reconcile(self) -> None:
        containers = self.container_states()
        online = self.online_workers()
        if containers is None or online is None:
            log("observation incomplete; skipping this cycle")
            return
        demand_result = self.compute_demand()
        if demand_result is None:
            log("demand is unknown; keeping the current pool")
            return
        demand, busy = demand_result
        bound = self.bound_workers_from_cli()
        if bound is not None:
            busy |= {item for item in bound if item.startswith(self.worker_id_prefix)}
        now = time.time()

        running: dict[int, dict] = {}
        for slot, info in sorted(containers.items()):
            if info["state"] == "running":
                running[slot] = info
            else:
                log(f"clearing non-running container {info['name']} ({info['state']})")
                self.docker(["rm", "-f", info["name"]], timeout=60)

        for slot in list(running):
            worker_id = self.worker_id(slot)
            if worker_id in busy:
                self.last_busy[slot] = now
            if worker_id in online:
                self.not_online_since.pop(slot, None)
                self.started_at.setdefault(slot, now)
                continue
            since = self.not_online_since.setdefault(slot, now)
            if now - since > self.unhealthy_after_s:
                log(f"worker {worker_id} has not been online for {int(now - since)}s; restarting it")
                self.docker(["rm", "-f", running[slot]["name"]], timeout=60)
                self.start_failed_at[slot] = now
                self.started_at.pop(slot, None)
                self.not_online_since.pop(slot, None)
                running.pop(slot, None)

        target = max(self.min_workers, min(self.max_workers, demand))

        if len(running) < target:
            for slot in range(1, self.max_workers + 1):
                if len(running) >= target:
                    break
                if slot in running:
                    continue
                if now - self.start_failed_at.get(slot, 0.0) < self.start_backoff_s:
                    continue
                if self.start_container(slot):
                    running[slot] = {
                        "name": f"{self.container_prefix}{slot}",
                        "state": "running",
                        "labels": {},
                    }
                else:
                    self.start_failed_at[slot] = now

        if len(running) > target and bound is not None:
            idle = sorted(
                (
                    slot
                    for slot in running
                    if self.worker_id(slot) not in busy
                ),
                reverse=True,
            )
            for slot in idle:
                if len(running) <= target:
                    break
                last_busy = self.last_busy.get(slot, now)
                if now - last_busy < self.idle_grace_s:
                    continue
                if self.remove_container(slot, cleanup=True):
                    running.pop(slot, None)

        summary = (
            demand,
            target,
            len(running),
            ",".join(str(slot) for slot in sorted(running)) or "-",
        )
        if summary != self.last_summary or now - self.last_summary_at >= 60.0:
            log(
                "demand=%d target=%d running=%d workers=%s"
                % (summary[0], summary[1], summary[2], summary[3])
            )
            self.last_summary = summary
            self.last_summary_at = now

    # -- operator entry points --------------------------------------------

    def warmup(self) -> int:
        for slot in range(1, self.max_workers + 1):
            name = f"{self.container_prefix}{slot}"
            worker_id = self.worker_id(slot)
            containers = self.container_states() or {}
            if slot in containers and containers[slot]["state"] == "running":
                log(f"slot {slot} already has a running container; skipping")
                continue
            if not self.start_container(slot):
                return 1
            deadline = time.time() + self.startup_timeout_s
            registered = False
            while time.time() < deadline:
                online = self.online_workers()
                if online and worker_id in online:
                    registered = True
                    break
                time.sleep(2.0)
            if not registered:
                log(f"warmup: worker {worker_id} did not register in time")
                self.docker(["rm", "-f", name], timeout=60)
                self.cleanup_slot(slot)
                return 1
            log(f"warmup: worker {worker_id} registered")
            self.remove_container(slot, cleanup=True)
        return 0

    def run_forever(self) -> None:
        log(
            "kian pool controller starting: min=%d max=%d capability=%s"
            % (self.min_workers, self.max_workers, self.capability)
        )
        while True:
            try:
                self.reconcile()
            except Exception as error:  # noqa: BLE001 - the loop must survive a bad cycle
                log(f"reconcile failed: {error!r}")
            time.sleep(self.poll_interval_s)


def main() -> int:
    parser = argparse.ArgumentParser(description="Kian Docker worker pool controller")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--once", action="store_true", help="reconcile once and exit")
    parser.add_argument(
        "--warmup",
        action="store_true",
        help="start each slot once so its worker id is registered, then remove it",
    )
    args = parser.parse_args()
    try:
        controller = PoolController(args.config)
    except (OSError, KeyError, ValueError, ControllerError) as error:
        log(f"cannot load configuration: {error}")
        return 2
    if args.warmup:
        return controller.warmup()
    if args.once:
        try:
            controller.reconcile()
        except Exception as error:  # noqa: BLE001
            log(f"reconcile failed: {error!r}")
            return 1
        return 0
    controller.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
