"""Multi-provider fleet scheduler, concurrent drainer, crash reconciler, and emergency stop."""

from __future__ import annotations

import math
import os
import secrets
import signal
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass
from typing import Any

from runr import config as pool_config
from runr import github
from runr.fleet.auth import GitHubAppAuth
from runr.fleet.models import (
    AccessHandle,
    FleetConfig,
    IdleStopPolicy,
    JobOutcome,
    JobStatus,
    MemberMode,
    MemberSpec,
    PermanentError,
    RateLimitError,
    TransientError,
    WorkerState,
    redact,
)
from runr.fleet.provider import Provider, classify_github_error, retry_transient
from runr.fleet.providers import build_providers
from runr.fleet.reconciler import FleetReconciler
from runr.fleet.state import FleetStore


class FleetCoordinator:
    """Coordinates provisioning, draining, health, reconciliation, and stop across providers."""

    def __init__(
        self,
        fleet: FleetConfig,
        store: FleetStore | None = None,
        providers: dict[str, Provider] | None = None,
        *,
        queue_fn: Callable[[dict[str, Any]], list[int]] = github.queued_jobs,
        list_runners_fn: Callable[[str], list[dict[str, Any]]] = github.list_runners,
        delete_runner_fn: Callable[[str, int], bool] = github.delete_runner,
        dispatch_fn: Callable[..., str] = github.dispatch,
        authorize_fn: Callable[..., None] = github.authorize,
        get_job_fn: Callable[[str, int], dict[str, Any] | None] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        entry_point: str | None = None,
    ) -> None:
        self.fleet = fleet
        self.store = store or FleetStore()
        self.providers = providers if providers is not None else build_providers(fleet)
        self._queue = queue_fn
        self._list_runners = list_runners_fn
        self._delete_runner = delete_runner_fn
        self._dispatch = dispatch_fn
        self._authorize = authorize_fn
        self._get_job = get_job_fn
        self._sleep = sleep
        self._clock = clock
        self._entry_point = entry_point or os.environ.get("RUNR_ENTRY_POINT") or "cli"
        self._github_auth = (
            GitHubAppAuth(fleet.github_app, clock=self._clock)
            if fleet.github_app is not None
            else None
        )
        self.reconciler = FleetReconciler(
            self.fleet,
            self.store,
            self.providers,
            list_runners_fn=self._list_runners,
            delete_runner_fn=self._delete_runner,
            get_job_fn=self._get_job,
            sleep=self._sleep,
            clock=self._clock,
            entry_point=self._entry_point,
        )

    def refresh_github_auth(self) -> None:
        if self._github_auth is not None:
            self._github_auth.apply_env()

    def _provider(self, member: MemberSpec) -> Provider:
        prov = self.providers.get(member.provider)
        if prov is None:
            raise PermanentError(
                f"No provider adapter registered for {member.provider!r}"
            )
        return prov

    def _authorize_pool(self, pool: dict[str, Any]) -> None:
        if pool.get("trusted_writers"):
            self._authorize(pool["repo"], trusted_writers=pool["trusted_writers"])
        else:
            self._authorize(pool["repo"])

    def _select_members(
        self, names: list[str] | None = None, *, orchestrated_only: bool = False
    ) -> list[MemberSpec]:
        selected = []
        for member in (
            [self.fleet.member_by_name(n) for n in names]
            if names
            else self.fleet.members
        ):
            if (
                not member.enabled
                or not self.fleet.provider_config(member.provider).enabled
            ):
                if names:
                    raise PermanentError(f"{member.name} is disabled")
                continue
            if orchestrated_only and member.mode != MemberMode.ORCHESTRATED:
                if names:
                    raise PermanentError(
                        f"{member.name} runs native CI. Its provider controls the lifecycle."
                    )
                continue
            selected.append(member)
        return selected

    def wake(self, member, run_id, *, fence_token: int | None = None):
        recorded = False

        def before_start():
            nonlocal recorded
            if self.store.is_paused()[0]:
                raise PermanentError("Fleet paused")
            self.store.record_vm_started(
                member.name,
                member.provider,
                run_id,
                target=member.target,
                fence_token=fence_token,
            )
            recorded = True

        # A timed-out wake can still succeed. Never submit it twice.
        result = self._provider(member).start(member, before_start=before_start)
        if recorded and not result.started_by_us:
            self.store.clear_vm_started(member.name)
        return result

    def setup(self, member_names=None, pools=(), *, apply=False):
        if not apply:
            return self._setup(member_names, pools, apply=False)
        with self.store.flock("fleet-drain"):
            if (
                self.store.is_paused()[0]
                or self.store.load()["leases"]
                or self.store.orphaned_started_vms()
            ):
                raise PermanentError(
                    "Check fleet status and reconcile pending work before setup"
                )
            return self._setup(member_names, pools, apply=True)

    def _setup(
        self,
        member_names: list[str] | None = None,
        pools: list[dict[str, Any]] = (),
        *,
        apply: bool = False,
    ) -> dict[str, Any]:
        run_id = secrets.token_hex(6)
        members = self._select_members(member_names, orchestrated_only=True)
        if not members:
            raise PermanentError(
                "No enabled managed workers. Native CI needs no setup."
            )
        for pool in pools:
            if not any(member.matches_pool(pool) for member in members):
                raise PermanentError(
                    f"No matching worker for {_key(pool)}. Check pools and capabilities."
                )
        results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for member in members:
            prov = self._provider(member)
            try:
                selected = [pool for pool in pools if member.matches_pool(pool)]
                if pools and not selected:
                    continue
                owned = apply and self.wake(member, run_id).started_by_us
                try:
                    res = prov.provision(member, selected, apply=apply)
                finally:
                    if owned:
                        prov.stop(member)
                        self.store.clear_vm_started(member.name)
                results.append(asdict(res))
                self.store.emit_event(
                    "member_provisioned",
                    run_id=run_id,
                    entry_point=self._entry_point,
                    provider=member.provider,
                    member=member.name,
                    mode=res.mode,
                )
            except Exception as err:
                msg = redact(str(err), max_len=250)
                errors.append(
                    {"member": member.name, "provider": member.provider, "error": msg}
                )
                self.store.emit_event(
                    "member_provision_failed",
                    level="error",
                    run_id=run_id,
                    entry_point=self._entry_point,
                    provider=member.provider,
                    member=member.name,
                    error=msg,
                )
        return {
            "mode": "applied" if apply else "preview",
            "results": results,
            "errors": errors,
        }

    def status(self, pools: list[dict[str, Any]] = ()) -> dict[str, Any]:
        self.refresh_github_auth()
        state = self.store.load()
        paused, pause_reason = (
            bool(state.get("paused")),
            str(state.get("pause_reason") or ""),
        )
        now = self._clock()
        expired = self.store.expired_or_dead_leases(now=now)
        orphans = self.store.orphaned_started_vms()

        pool_views: list[dict[str, Any]] = []
        runners_by_repo: dict[str, list[dict[str, Any]]] = {}
        batched_queues: dict[str, list[int]] = {}
        batched_errors: dict[str, Exception] = {}
        if self._queue is github.queued_jobs:
            by_repo: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for pool in pools:
                by_repo[pool["repo"].lower()].append(pool)
            for group in by_repo.values():
                if len(group) > 1:
                    try:
                        snap = github.queued_jobs_by_pool(group)
                        for p in group:
                            batched_queues[_key(p)] = snap.get(p["label"], [])
                    except Exception as err:
                        for p in group:
                            batched_errors[_key(p)] = err
        for pool in pools:
            try:
                key = _key(pool)
                if key in batched_errors:
                    raise batched_errors[key]
                queued = (
                    batched_queues[key] if key in batched_queues else self._queue(pool)
                )
                labels = {label.lower() for label in pool_config.labels(pool)}
                repo_key = pool["repo"].lower()
                if repo_key not in runners_by_repo:
                    runners_by_repo[repo_key] = self._list_runners(pool["repo"])
                runners = [
                    runner
                    for runner in runners_by_repo[repo_key]
                    if labels <= {label.lower() for label in runner["labels"]}
                ]
                pool_views.append(
                    {
                        "label": pool["label"],
                        "repo": pool["repo"],
                        "runs_on": pool_config.runs_on(pool),
                        "queued_count": len(queued),
                        "queued_jobs": queued[:20],
                        "runners_online": sum(
                            1 for r in runners if r["status"] == "online"
                        ),
                        "runners_busy": sum(1 for r in runners if r["busy"]),
                        "runners_offline": sum(
                            1
                            for r in runners
                            if r["status"] == "offline" and not r["busy"]
                        ),
                    }
                )
            except Exception as err:
                pool_views.append(
                    {
                        "label": pool["label"],
                        "repo": pool["repo"],
                        "runs_on": pool_config.runs_on(pool),
                        "error": redact(str(err), max_len=200),
                    }
                )

        quotas: dict[str, dict[str, Any]] = {}
        orchestrated_views: list[dict[str, Any]] = []
        native_views: list[dict[str, Any]] = []

        for member in self._select_members():
            prov = self._provider(member)
            if member.mode == MemberMode.ORCHESTRATED:
                if member.provider not in quotas:
                    try:
                        quotas[member.provider] = asdict(prov.quota(member))
                    except Exception as err:
                        quotas[member.provider] = {
                            "provider": member.provider,
                            "error": redact(str(err), max_len=200),
                        }
                circuit_open = self.store.circuit_open_until(member.name, now=now)
                member_state = state.get("members", {}).get(member.name, {})
                try:
                    health = prov.health(member)
                    view = {
                        "name": member.name,
                        "provider": member.provider,
                        "enabled": member.enabled,
                        "priority": member.priority,
                        "max_concurrency": member.max_concurrency,
                        "scale_min_queue": member.scale_min_queue,
                        "hourly_usd": member.hourly_usd,
                        "idle_stop_policy": member.idle_stop_policy.value,
                        "pools": list(member.pools),
                        "active_containers": list(health.active_containers),
                        "state": health.state,
                        "healthy": health.healthy,
                        "warnings": list(health.warnings),
                        "error": health.error,
                        "circuit_open_seconds": (
                            round(circuit_open - now, 1) if circuit_open else 0.0
                        ),
                        "started_by_fleet": bool(member_state.get("started_by_fleet")),
                        "worker_state": member_state.get("worker_state"),
                    }
                except Exception as err:
                    view = {
                        "name": member.name,
                        "provider": member.provider,
                        "enabled": member.enabled,
                        "priority": member.priority,
                        "state": "error",
                        "healthy": False,
                        "error": redact(str(err), max_len=200),
                        "circuit_open_seconds": (
                            round(circuit_open - now, 1) if circuit_open else 0.0
                        ),
                        "started_by_fleet": bool(member_state.get("started_by_fleet")),
                        "worker_state": member_state.get("worker_state"),
                    }
                orchestrated_views.append(view)
            else:
                try:
                    report = prov.inspect_native(member, list(member.repos))
                    native_views.append(
                        {
                            "name": member.name,
                            "provider": member.provider,
                            "enabled": member.enabled,
                            "repos": list(report.repos),
                            "labels": list(member.labels),
                            "healthy": report.healthy,
                            "queued_count": len(report.queued_jobs),
                            "running_count": len(report.running_jobs),
                            "jobs": [*report.queued_jobs, *report.running_jobs],
                            "warnings": list(report.warnings),
                        }
                    )
                except Exception as err:
                    native_views.append(
                        {
                            "name": member.name,
                            "provider": member.provider,
                            "enabled": member.enabled,
                            "repos": list(member.repos),
                            "healthy": False,
                            "error": redact(str(err), max_len=200),
                        }
                    )

        day_spend = self.store.daily_spend()
        return {
            "config": str(self.fleet.path),
            "paused": paused,
            "pause_reason": pause_reason,
            "controller_heartbeat": self.store.controller_heartbeat(),
            "daily_spend_usd": round(day_spend, 4),
            "daily_budget_usd": self.fleet.defaults.max_daily_usd,
            "cost_reconciliation": {
                prov: self.store.reconcile_cost(prov) for prov in sorted(quotas)
            },
            "leases": list(state["leases"].values()),
            "active_leases": len(state.get("leases", {})),
            "stale_leases": len(expired),
            "orphaned_started_vms": [name for name, _ in orphans],
            "pools": pool_views,
            "quotas": quotas,
            "orchestrated": orchestrated_views,
            "native": native_views,
        }

    def release(self, lease, access=None, *, timeout=False):
        return self.reconciler.release(lease, access=access, timeout=timeout)

    def reconcile(self, pools=(), *, apply=False, run_id=None, check_inventory=False):
        return self.reconciler.reconcile(
            pools, apply=apply, run_id=run_id, check_inventory=check_inventory
        )

    def emergency_stop(
        self,
        member_names: list[str] | None = None,
        pools: list[dict[str, Any]] = (),
        *,
        force: bool = False,
        pause: bool = False,
        pause_reason: str = "emergency stop",
        apply: bool = False,
    ) -> dict[str, Any]:
        members = self._select_members(member_names, orchestrated_only=True)
        return self.reconciler.emergency_stop(
            members,
            pools=pools,
            force=force,
            pause=pause,
            pause_reason=pause_reason,
            apply=apply,
        )

    def drain(
        self,
        pools,
        *,
        watch=False,
        max_jobs=None,
        max_minutes=None,
        max_usd=None,
        keep_warm=False,
        member_names=None,
        dry_run=False,
        stop_event=None,
        wake_event=None,
    ):
        if not pools or len({_key(p) for p in pools}) != len(pools):
            raise PermanentError("Specify distinct pools to drain")
        if max_jobs is not None and max_jobs < 1:
            raise PermanentError("--max-jobs must be positive")
        if max_minutes is not None and (
            not math.isfinite(max_minutes) or max_minutes <= 0
        ):
            raise PermanentError("--max-minutes must be positive and finite")
        if max_usd is not None and (not math.isfinite(max_usd) or max_usd < 0):
            raise PermanentError("--max-usd must be non-negative and finite")
        members = self._select_members(member_names, orchestrated_only=True)
        with self.store.flock("fleet-drain"):
            paused, reason = self.store.is_paused()
            if paused:
                raise PermanentError(
                    f"Fleet is paused ({reason}). Run 'runr fleet unpause' to resume."
                )
            session = _Drain(
                self,
                members,
                stop_event or threading.Event(),
                max_jobs,
                max_minutes,
                max_usd,
                keep_warm,
                wake_event=wake_event,
            )
            handlers = {}
            try:
                if threading.current_thread() is threading.main_thread():
                    for sig in (signal.SIGTERM, signal.SIGINT):
                        handlers[sig] = signal.signal(
                            sig, lambda *_: session.shutdown.set()
                        )
                return session.run(pools, watch, dry_run)
            finally:
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)


def _key(pool):
    return pool["repo"].lower() + ":" + pool["label"]


@dataclass
class _Host:
    member: MemberSpec
    since: float
    owned: bool = False
    access: AccessHandle | None = None
    expires_at: float | None = None


@dataclass
class _Slot:
    host: _Host
    pool: dict
    demand: int
    container: str
    runner: int | None = None
    runner_name: str = ""
    lease_written: bool = False
    registered: float = 0
    picked: bool = False
    picked_at: float = 0.0
    cancelled: bool = False
    future: Future | None = None


class _Drain:
    """Only the poll loop allocates slots and releases hosts. Each worker owns one host."""

    def __init__(
        self,
        coord,
        members,
        shutdown,
        max_jobs,
        max_minutes,
        max_usd,
        keep_warm,
        *,
        wake_event=None,
    ):
        self.c = coord
        self.store = coord.store
        self.clock = coord._clock
        self.members = members
        self.defaults = coord.fleet.defaults
        self.shutdown = shutdown
        self.wake_event = wake_event
        self.deadline = self.clock() + max_minutes * 60 if max_minutes else math.inf
        self.limit = max_jobs or math.inf
        self.budget = self.defaults.max_run_usd
        if max_usd is not None:
            self.budget = min(self.budget, max_usd)
        self.keep_warm = keep_warm
        self.fence_token = 0
        self._report_lock = threading.Lock()
        self.hosts: dict[str, _Host] = {}
        self.active: dict[str, _Slot] = {}
        self.blocked = set()
        self.throttle = {}
        self.report = dict(
            run_id=secrets.token_hex(6),
            queued_initial={},
            dispatched=0,
            completed=0,
            failed=0,
            timed_out=0,
            transport_lost=0,
            cancelled=0,
            cost_usd=0.0,
            stopped_members=[],
            stop_errors=[],
            errors=[],
            planned=[],
        )
        self.warned = set()
        self.uncertain = set()
        self.queue_failures = defaultdict(int)
        self.pool_retry_at: dict[str, float] = {}

    def event(self, event, **fields):
        self.store.emit_event(
            event,
            run_id=self.report["run_id"],
            entry_point=self.c._entry_point,
            **fields,
        )

    def error(self, detail):
        text = redact(detail)
        with self._report_lock:
            if text not in self.report["errors"]:
                self.report["errors"].append(text)
                self.event("drain_error", level="error", detail=text)

    def _record_balance_snapshots(self, *, skip_throttled: bool = False) -> None:
        seen: set[str] = set()
        now = self.clock()
        for member in self.members:
            if member.provider in seen:
                continue
            seen.add(member.provider)
            if skip_throttled and self.throttle.get(member.provider, 0) > now:
                continue
            prov = self.c.providers.get(member.provider)
            if prov is None or not hasattr(prov, "quota"):
                continue
            try:
                snap = prov.quota(member)
            except Exception as err:
                self.event(
                    "balance_snapshot_failed",
                    level="warn",
                    provider=member.provider,
                    error=str(err),
                )
                continue
            bal = getattr(snap, "balance_usd", None)
            if isinstance(bal, (int, float)) and not isinstance(bal, bool):
                self.store.record_balance_snapshot(member.provider, float(bal), now=now)

    def stopping(self):
        return (
            self.shutdown.is_set()
            or self.clock() >= self.deadline
            or self.store.is_paused()[0]
        )

    def timeout(self, member):
        return member.max_job_seconds or self.defaults.max_job_seconds

    def _lifetime_bounds(self, host: _Host) -> tuple[float | None, float | None]:
        m = host.member
        provider = self.c._provider(m)
        rem = provider.remaining_lifetime(
            m, started_at=host.since, expires_at=host.expires_at, owned=host.owned
        )
        req = provider.required_lifetime(m, self.timeout(m))
        if (
            isinstance(rem, (int, float))
            and not isinstance(rem, bool)
            and isinstance(req, (int, float))
            and not isinstance(req, bool)
        ):
            return float(rem), float(req)
        return None, None

    def _rotate_expiring_hosts(self) -> None:
        for name in list(self.hosts.keys() - self.active.keys()):
            host = self.hosts.get(name)
            if host is None:
                continue
            rem, req = self._lifetime_bounds(host)
            if rem is None or req is None or rem >= req:
                continue
            m = host.member
            self.event(
                "host_rotating",
                member=name,
                provider=m.provider,
                remaining_s=round(max(0.0, rem), 1),
                required_s=round(req, 1),
            )
            if host.owned or m.idle_stop_policy == IdleStopPolicy.ALWAYS:
                self.close(name)
            else:
                self.hosts.pop(name, None)
                self.blocked.add(name)
                self.error(
                    f"{name}: remaining lifetime ({int(max(0, rem))}s) below required {int(req)}s for unowned host"
                )

    def affordable(self, member):
        if not member.hourly_usd:
            return True
        reserved = defaultdict(float)
        for host in self.hosts.values():
            m = host.member
            reserved[m.provider] += (
                m.hourly_usd * max(0, self.clock() - host.since) / 3600
            )
        for m in [s.host.member for s in self.active.values()] + [member]:
            reserved[m.provider] += m.hourly_usd * self.timeout(m) / 3600
        total = sum(reserved.values())
        provider_limit = self.c.fleet.provider_config(member.provider).max_daily_usd
        if (
            self.report["cost_usd"] + total > self.budget
            or self.store.daily_spend() + total > self.defaults.max_daily_usd
            or (
                provider_limit is not None
                and self.store.daily_spend(provider=member.provider)
                + reserved[member.provider]
                > provider_limit
            )
        ):
            if member.name not in self.warned:
                self.event(
                    "budget_blocked", provider=member.provider, member=member.name
                )
                self.warned.add(member.name)
            return False
        return True

    def select(self, pool, depth):
        now = self.clock()
        candidates = []
        for m in self.members:
            cfg = self.c.fleet.provider_config(m.provider)
            if (
                not cfg.enabled
                or not m.matches_pool(pool)
                or m.name in self.active
                or m.name in self.blocked
            ):
                continue
            if (
                self.throttle.get(m.provider, 0) > now
                or self.store.provider_cooldown_until(m.provider, now=now)
                or self.store.circuit_open_until(m.name, now=now)
            ):
                continue
            if depth < m.scale_min_queue and m.name not in self.hosts:
                continue
            if (
                sum(s.host.member.provider == m.provider for s in self.active.values())
                >= cfg.max_concurrency
            ):
                continue
            if self.affordable(m):
                candidates.append(m)
        return min(
            candidates,
            key=lambda m: (m.name not in self.hosts, m.priority, m.hourly_usd, m.name),
            default=None,
        )

    def schedule(self, executor, pool, queue, dry_run):
        pending = [
            s
            for s in self.active.values()
            if _key(s.pool) == _key(pool) and not s.picked
        ]
        queue = [job for job in queue if (pool["repo"], job) not in self.uncertain]
        depth = len(queue) - len(pending)
        claims = {s.demand for s in pending}
        for demand in queue:
            if demand in claims:
                continue
            if (
                depth <= 0
                or self.report["dispatched"] + len(self.report["planned"]) >= self.limit
                or self.stopping()
            ):
                break
            member = self.select(pool, depth)
            if not member:
                break
            host = self.hosts.setdefault(member.name, _Host(member, self.clock()))
            slot = _Slot(host, pool, demand, "runr-" + secrets.token_hex(8))
            self.active[member.name] = slot
            if dry_run:
                self.report["planned"].append(
                    dict(
                        pool=pool["label"],
                        repo=pool["repo"],
                        member=member.name,
                        provider=member.provider,
                        priority=member.priority,
                        hourly_usd=member.hourly_usd,
                    )
                )
            else:
                self.report["dispatched"] += 1
                slot.future = executor.submit(self.execute, slot)
            depth -= 1

    def prepare(self, slot, provider):
        host = slot.host
        m = host.member
        started = self.clock()
        if host.access is None:
            self.store.set_worker_state(
                m.name,
                WorkerState.STARTING,
                provider=m.provider,
                target=m.target,
                operation="start",
                deadline=started + 180.0,
                now=started,
            )
            wake_res = self.c.wake(
                m, self.report["run_id"], fence_token=self.fence_token
            )
            host.owned = wake_res.started_by_us
            host.since = self.clock()
            if isinstance(wake_res.expires_at, (int, float)) and not isinstance(
                wake_res.expires_at, bool
            ):
                host.expires_at = float(wake_res.expires_at)

        def check():
            if self.stopping():
                raise PermanentError("Drain stopped during preparation")
            access = host.access or provider.refresh_access(m)
            health = provider.health(m, access, pools=[slot.pool])
            if isinstance(health.expires_at, (int, float)) and not isinstance(
                health.expires_at, bool
            ):
                host.expires_at = float(health.expires_at)
            if not health.healthy or health.state == "stopped":
                host.access = None
                if not health.healthy and health.caps is not None:
                    raise PermanentError(health.error or "Host failed health checks")
                raise TransientError(health.error or health.state)
            if health.active_containers:
                raise PermanentError(
                    "Host still has a managed container. Check fleet status."
                )
            host.access = access

        retry_transient(check, sleep=self.c._sleep)
        rem, req = self._lifetime_bounds(host)
        if rem is not None and req is not None and rem < req:
            raise PermanentError(
                f"Insufficient remaining lifetime for {m.name} ({int(max(0, rem))}s < {int(req)}s required)"
            )
        self.store.set_worker_state(
            m.name,
            WorkerState.READY,
            provider=m.provider,
            target=m.target,
            operation="ready",
            now=self.clock(),
        )
        self.event(
            "member_ready",
            member=m.name,
            provider=m.provider,
            wake_ms=round((self.clock() - started) * 1000, 1),
        )

    def execute(self, slot):
        m = slot.host.member
        provider = self.c._provider(m)
        pool = slot.pool
        repo = pool["repo"]
        lease_id = slot.container.removeprefix("runr-")
        runner_name = f"runr-{pool_config.labels(pool)[-1]}-{lease_id[:12]}"
        slot.runner_name = runner_name

        def lease_record(state, *, runner_id=None, container_started=False):
            now = self.clock()
            return dict(
                lease_id=lease_id,
                run_id=self.report["run_id"],
                fence_token=self.fence_token,
                pid=os.getpid(),
                member=m.name,
                provider=m.provider,
                target=m.target,
                repo=repo,
                pool=pool["label"],
                job_id=slot.demand,
                runner_name=runner_name,
                runner_id=runner_id,
                container_name=slot.container,
                container_started=container_started,
                state=state,
                started_at=slot.registered or now,
                expires_at=now
                + max(self.defaults.lease_ttl_seconds, self.timeout(m) + 60),
            )

        def registered(runner_id):
            now = self.clock()
            slot.registered = now
            slot.runner = runner_id
            try:
                self.store.upsert_lease(
                    lease_record(
                        "registered", runner_id=runner_id, container_started=False
                    )
                )
            except Exception as err:
                deleted = False
                try:
                    deleted = bool(self.c._delete_runner(repo, runner_id))
                except Exception:
                    deleted = False
                self.event(
                    "lease_persist_failed",
                    level="error",
                    member=m.name,
                    provider=m.provider,
                    repo=repo,
                    runner_id=runner_id,
                    runner_name=runner_name,
                    deleted=deleted,
                    error=str(err),
                )
                if deleted:
                    try:
                        self.store.close_lease(lease_id, "persist_failed_deleted")
                        slot.lease_written = False
                    except Exception as close_err:
                        self.error(f"{m.name} close_lease failed: {close_err}")
                    slot.runner = None
                raise

        def pending(p):
            return slot.demand if slot.demand in self.c._queue(p) else None

        if self.stopping():
            return JobOutcome(JobStatus.CANCELLED)
        self.prepare(slot, provider)
        if self.stopping() or pending(pool) != slot.demand:
            return JobOutcome(JobStatus.CANCELLED)
        self.store.set_worker_state(
            m.name,
            WorkerState.REGISTERING,
            provider=m.provider,
            target=m.target,
            operation="register",
            deadline=self.clock() + 90.0,
            now=self.clock(),
        )
        self.store.upsert_lease(
            lease_record("registering", runner_id=None, container_started=False)
        )
        slot.lease_written = True
        try:
            jit = self.c._dispatch(
                pool,
                queue=pending,
                expected_job=slot.demand,
                wait=90,
                alive=lambda: not self.stopping(),
                on_registered=registered,
                runner_name=runner_name,
            )
        except TimeoutError as err:
            if "left the queue" in str(err):
                self.store.close_lease(lease_id, "cancelled")
                slot.lease_written = False
                return JobOutcome(JobStatus.CANCELLED)
            raise
        self.event(
            "job_dispatched",
            member=m.name,
            provider=m.provider,
            repo=repo,
            pool=pool["label"],
            demand_id=slot.demand,
            runner_id=slot.runner,
            container_name=slot.container,
        )
        if self.stopping():
            return JobOutcome(JobStatus.CANCELLED)
        timeout = self.timeout(m)
        rem, _ = self._lifetime_bounds(slot.host)
        if rem is not None:
            timeout = min(timeout, int(rem - 30))
            if timeout < 1:
                raise PermanentError(
                    f"Remaining lifetime exhausted before pickup on {m.name}"
                )
        self.store.set_worker_state(
            m.name,
            WorkerState.RUNNING,
            provider=m.provider,
            target=m.target,
            operation="execute_job",
            deadline=self.clock() + timeout,
            result=f"runner={slot.runner}",
            now=self.clock(),
        )
        self.store.upsert_lease(
            lease_record("running", runner_id=slot.runner, container_started=True)
        )
        outcome = provider.execute_job(
            m,
            slot.host.access,
            pool,
            jit,
            container_name=slot.container,
            timeout=timeout,
        )
        if slot.cancelled:
            return JobOutcome(JobStatus.CANCELLED, detail="Pickup timeout")
        return outcome

    def monitor(self):
        by_repo = {}
        for slot in self.active.values():
            if (
                slot.runner is None
                or slot.picked
                or slot.cancelled
                or slot.future.done()
            ):
                continue
            repo = slot.pool["repo"]
            if repo not in by_repo:
                try:
                    by_repo[repo] = {r["id"]: r for r in self.c._list_runners(repo)}
                except Exception as err:
                    self.event("github_poll_failed", repo=repo, error=str(err))
                    by_repo[repo] = {}
            runner = by_repo[repo].get(slot.runner)
            if runner and runner["busy"]:
                slot.picked = True
                slot.picked_at = self.clock()
            elif (
                runner
                and self.clock() - slot.registered
                >= self.defaults.pickup_timeout_seconds
            ):
                m = slot.host.member
                try:
                    slot.cancelled = self.c._provider(m).cancel_job(
                        m, slot.host.access, slot.container
                    )
                except Exception as err:
                    self.error(f"{m.name} pickup cancellation: {err}")

    def finish(self, slot):
        m = slot.host.member
        limited = False
        try:
            outcome = slot.future.result()
        except Exception as err:
            if isinstance(err, RateLimitError):
                limited = (
                    not self.store.load()["members"]
                    .get(m.name, {})
                    .get("started_by_fleet")
                )
                until = self.clock() + (err.retry_after or 30)
                self.throttle[m.provider] = max(self.throttle.get(m.provider, 0), until)
                self.store.set_provider_cooldown(
                    m.provider, until=until, reason=str(err)
                )
                self.event(
                    "rate_limited", provider=m.provider, retry_after_s=err.retry_after
                )
            outcome = JobOutcome(JobStatus.FAILED, detail=redact(str(err)))
        status = outcome.status
        job_conclusion: str | None = None
        if slot.runner is not None and self.c._get_job is not None:
            try:
                job_info = self.c._get_job(slot.pool["repo"], slot.demand)
                if isinstance(job_info, dict) and job_info.get("conclusion"):
                    job_conclusion = str(job_info["conclusion"])
            except Exception:
                job_conclusion = None
        if slot.runner is not None or slot.lease_written:
            lease_id = slot.container.removeprefix("runr-")
            if status == JobStatus.COMPLETED:
                self.store.close_lease(lease_id, status.value)
            else:
                self.store.set_worker_state(
                    m.name,
                    WorkerState.CLEANING,
                    provider=m.provider,
                    target=m.target,
                    operation="release",
                    now=self.clock(),
                )
                try:
                    self.uncertain.add((slot.pool["repo"], slot.demand))
                    saved_lease = self.store.load()["leases"].get(lease_id)
                    if (
                        saved_lease
                        and slot.runner is not None
                        and saved_lease.get("runner_id") is None
                    ):
                        saved_lease = {**saved_lease, "runner_id": slot.runner}
                    self.c.release(
                        saved_lease,
                        slot.host.access,
                        timeout=status == JobStatus.TIMEOUT,
                    )
                except Exception as err:
                    self.error(f"{m.name} cleanup pending: {err}")
                    self.blocked.add(m.name)
        pickup_s = (
            round(max(0.0, slot.picked_at - slot.registered), 3)
            if slot.picked_at and slot.registered
            else None
        )
        self.report["timed_out" if status == JobStatus.TIMEOUT else status.value] += 1
        self.event(
            "job_finished",
            provider=m.provider,
            member=m.name,
            repo=slot.pool["repo"],
            runner_id=slot.runner,
            status=status.value,
            job_conclusion=job_conclusion,
            pickup_s=pickup_s,
            duration_s=outcome.duration_seconds,
            detail=outcome.detail,
        )
        if status == JobStatus.COMPLETED:
            self.store.record_member_success(m.name)
        elif status != JobStatus.CANCELLED or slot.cancelled:
            self.error(f"{m.name}: {outcome.detail or status.value}")
            if limited:
                return
            self.blocked.add(m.name)
            if self.store.record_member_failure(
                m.name,
                outcome.detail,
                threshold=self.defaults.circuit_breaker_threshold,
                cooldown_seconds=self.defaults.circuit_breaker_cooldown_seconds,
                now=self.clock(),
            ):
                self.event("circuit_opened", member=m.name, provider=m.provider)

    def close(self, name):
        with self._report_lock:
            host = self.hosts.pop(name, None)
        if host is None:
            return
        m = host.member
        provider = self.c._provider(m)
        should_stop = m.idle_stop_policy == IdleStopPolicy.ALWAYS or (
            host.owned and m.idle_stop_policy == IdleStopPolicy.IF_STARTED
        )
        try:
            if any(
                record["member"] == name
                for record in self.store.load()["leases"].values()
            ):
                raise PermanentError(
                    "Lease still open. Run 'runr fleet reconcile' before reusing this host."
                )
            if should_stop and not self.keep_warm:
                self.store.set_worker_state(
                    name,
                    WorkerState.STOPPING,
                    provider=m.provider,
                    target=m.target,
                    operation="stop",
                    deadline=self.clock() + 120.0,
                    now=self.clock(),
                )
                result = retry_transient(lambda: provider.stop(m), sleep=self.c._sleep)
                with self._report_lock:
                    self.report["stopped_members"].append(asdict(result))
                self.store.set_worker_state(
                    name,
                    WorkerState.STOPPED
                    if result.state == "stopped"
                    else WorkerState.READY,
                    provider=m.provider,
                    target=m.target,
                    operation="stop",
                    result=result.state,
                    now=self.clock(),
                )
            else:
                self.store.set_worker_state(
                    name,
                    WorkerState.READY,
                    provider=m.provider,
                    target=m.target,
                    operation="idle",
                    now=self.clock(),
                )
            if host.owned:
                self.store.clear_vm_started(name)
        except Exception as err:
            with self._report_lock:
                self.blocked.add(name)
                self.report["stop_errors"].append(
                    dict(member=name, provider=m.provider, error=redact(str(err)))
                )
            self.store.set_worker_state(
                name,
                WorkerState.UNKNOWN,
                provider=m.provider,
                target=m.target,
                operation="stop",
                result=redact(str(err), max_len=200),
                now=self.clock(),
            )
            self.event(
                "vm_stop_failed", member=name, provider=m.provider, error=str(err)
            )
        elapsed = max(0, self.clock() - host.since)
        cost = round(m.hourly_usd * elapsed / 3600, 6)
        if cost:
            with self._report_lock:
                self.report["cost_usd"] = round(self.report["cost_usd"] + cost, 6)
            self.store.add_spend(m.provider, cost)
            self.event(
                "cost_recorded",
                member=name,
                provider=m.provider,
                cost_usd=cost,
                elapsed_s=elapsed,
            )

    def close_hosts(self, names: list[str]) -> None:
        if len(names) <= 1:
            for name in names:
                self.close(name)
            return
        with ThreadPoolExecutor(max_workers=min(8, len(names))) as executor:
            futures = [executor.submit(self.close, name) for name in names]
            for fut in futures:
                fut.result()

    def _handle_queue_error(self, pool, eligible, watch, err, now):
        key = _key(pool)
        classified = classify_github_error(err)
        self.queue_failures[key] += 1
        if watch and classified.retryable:
            if isinstance(classified, RateLimitError):
                backoff = min(
                    600.0,
                    max(
                        float(classified.retry_after or 60.0),
                        float(self.defaults.poll_interval_seconds),
                    ),
                )
            else:
                backoff = min(
                    300.0,
                    float(self.defaults.poll_interval_seconds)
                    * (2 ** min(self.queue_failures[key] - 1, 4)),
                )
            self.pool_retry_at[key] = now + backoff
            self.event(
                "queue_retry",
                pool=key,
                attempt=self.queue_failures[key],
                error_code=classified.code,
                retry_after_s=round(backoff, 1),
                error=str(classified),
            )
            return
        self.error(f"{pool['repo']} queue ({classified.code}): {classified}")
        if pool in eligible:
            eligible.remove(pool)
        self.pool_retry_at.pop(key, None)

    def _fetch_repo_group(
        self, group: list[dict[str, Any]]
    ) -> list[tuple[dict[str, Any], list[int] | None, Exception | None]]:
        if self.c._queue is github.queued_jobs and len(group) > 1:
            try:
                snap = github.queued_jobs_by_pool(group)
                return [(pool, snap.get(pool["label"], []), None) for pool in group]
            except Exception as err:
                return [(pool, None, err) for pool in group]
        results = []
        for pool in group:
            try:
                results.append((pool, self.c._queue(pool), None))
            except Exception as err:
                results.append((pool, None, err))
        return results

    def read_queues(self, eligible, watch):
        queues = {}
        now = self.clock()
        ready = [
            pool
            for pool in eligible[:]
            if not (watch and self.pool_retry_at.get(_key(pool), 0.0) > now)
        ]
        if not ready:
            return queues
        by_repo: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for pool in ready:
            by_repo[pool["repo"].lower()].append(pool)
        groups = list(by_repo.values())
        if len(groups) == 1:
            batches = [self._fetch_repo_group(groups[0])]
        else:
            with ThreadPoolExecutor(max_workers=min(4, len(groups))) as executor:
                futs = [executor.submit(self._fetch_repo_group, g) for g in groups]
                batches = [fut.result() for fut in futs]
        for batch in batches:
            for pool, jobs, err in batch:
                key = _key(pool)
                if err is not None:
                    self._handle_queue_error(pool, eligible, watch, err, now)
                else:
                    queues[key] = jobs or []
                    self.queue_failures.pop(key, None)
                    self.pool_retry_at.pop(key, None)
        return queues

    def run(self, pools, watch, dry_run):
        self.report["dry_run"] = dry_run
        self.event(
            "drain_started",
            pools=[_key(p) for p in pools],
            watch=watch,
            dry_run=dry_run,
        )
        if not dry_run:
            self.c.refresh_github_auth()
            self.fence_token = self.store.acquire_fence_token()
            self.store.record_heartbeat(self.report["run_id"], now=self.clock())
            self._record_balance_snapshots()
            recovery = self.c.reconcile(apply=True, run_id=self.report["run_id"])
            for err in recovery["errors"]:
                self.error(err)
        for record in self.store.load()["leases"].values():
            self.blocked.add(record["member"])
            if "job_id" in record:
                self.uncertain.add((record["repo"], record["job_id"]))
        self.blocked.update(name for name, _ in self.store.orphaned_started_vms())
        eligible = []
        for p in pools:
            try:
                self.c._authorize_pool(p)
                eligible.append(p)
            except Exception as err:
                self.error(f"{p['repo']} authorization: {err}")
        reason = "drained" if eligible else "authorization_failed"
        first = True
        idle_polls = 0
        try:
            with ThreadPoolExecutor(max_workers=max(1, len(self.members))) as executor:
                while eligible and not self.stopping():
                    self.c.refresh_github_auth()
                    if not dry_run:
                        self.store.record_heartbeat(
                            self.report["run_id"], now=self.clock()
                        )
                    for name, slot in list(self.active.items()):
                        if slot.future.done():
                            self.finish(self.active.pop(name))
                    self.monitor()
                    if self.report["dispatched"] >= self.limit and not self.active:
                        reason = "max_jobs_reached"
                        break
                    queues = {}
                    if self.report["dispatched"] < self.limit:
                        self._rotate_expiring_hosts()
                        queues = self.read_queues(eligible, watch)
                        if first:
                            self.report["queued_initial"] = queues
                            first = False
                        for pool in eligible:
                            if _key(pool) in queues:
                                self.schedule(
                                    executor, pool, queues[_key(pool)], dry_run
                                )
                    if dry_run:
                        reason = "dry_run"
                        break
                    idle_hosts = list(self.hosts.keys() - self.active.keys())
                    if idle_hosts:
                        self.close_hosts(idle_hosts)
                    if not eligible:
                        reason = "queue_unavailable"
                        break
                    if not self.active:
                        if any(queues.values()):
                            reason = "no_eligible_members"
                            self.error(
                                "Queued jobs have no eligible worker. Check limits, capabilities, leases and budget."
                            )
                            if not watch:
                                break
                        elif not watch:
                            reason = (
                                "drained"
                                if self.report["dispatched"]
                                else "empty_queue"
                            )
                            break
                    if eligible:
                        eligible.append(eligible.pop(0))
                    if not self.active and not any(queues.values()):
                        idle_polls += 1
                    else:
                        idle_polls = 0
                    base_interval = float(self.defaults.poll_interval_seconds)
                    if (
                        self.defaults.max_poll_interval_seconds is not None
                        and not self.active
                        and idle_polls >= 1
                    ):
                        interval = min(
                            float(self.defaults.max_poll_interval_seconds),
                            base_interval * (2 ** min(idle_polls - 1, 4)),
                        )
                    else:
                        interval = base_interval
                    now = self.clock()
                    if eligible and all(
                        self.pool_retry_at.get(_key(p), 0.0) > now for p in eligible
                    ):
                        soonest = min(
                            self.pool_retry_at[_key(p)] - now for p in eligible
                        )
                        interval = max(base_interval, soonest)
                    delay = min(interval, max(0.0, self.deadline - now))
                    if self.active and self.c._sleep is time.sleep:
                        wait(
                            [s.future for s in self.active.values()],
                            timeout=delay,
                            return_when=FIRST_COMPLETED,
                        )
                    elif self.c._sleep is time.sleep:
                        if self.wake_event is not None:
                            end = time.monotonic() + delay
                            while not self.shutdown.is_set() and time.monotonic() < end:
                                if self.wake_event.wait(
                                    min(0.25, max(0.0, end - time.monotonic()))
                                ):
                                    self.wake_event.clear()
                                    idle_polls = 0
                                    break
                        else:
                            self.shutdown.wait(delay)
                    else:
                        self.c._sleep(delay)
                if self.stopping():
                    reason = (
                        "max_minutes_reached"
                        if self.clock() >= self.deadline
                        else "interrupted"
                    )
        finally:
            if not dry_run:
                for slot in self.active.values():
                    self.finish(slot)
                if self.hosts:
                    self.close_hosts(list(self.hosts))
                self._record_balance_snapshots(skip_throttled=True)
        self.report["reason"] = reason
        self.event(
            "drain_finished",
            reason=reason,
            dispatched=self.report["dispatched"],
            completed=self.report["completed"],
            failed=self.report["failed"],
        )
        return self.report
