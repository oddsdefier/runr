"""Multi-provider fleet coordinator: setup, status, drain orchestration, and recovery delegation."""

from __future__ import annotations

import math
import os
import secrets
import signal
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import asdict
from typing import Any, cast

from runr import config as pool_config
from runr import github
from runr.fleet.auth import GitHubAppAuth
from runr.fleet.drain import _Drain, pool_key
from runr.fleet.ha import open_store
from runr.fleet.models import (
    AuthError,
    CapacityError,
    FleetConfig,
    MemberMode,
    MemberSpec,
    PermanentError,
    RateLimitError,
    StaleLeaderError,
    redact,
)
from runr.fleet.protocols import ManagedWorker, QueueSource
from runr.fleet.provider import Provider
from runr.fleet.providers import build_providers
from runr.fleet.reconciler import FleetReconciler, preview_emergency_stop
from runr.fleet.state import EmptyReadOnlyState, has_sqlite_state


class FleetCoordinator:
    """Coordinates provisioning, draining, health, reconciliation, and stop across providers."""

    def __init__(
        self,
        fleet: FleetConfig,
        store: Any | None = None,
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
        self._store = store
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
        self._reconciler: FleetReconciler | None = None

    @property
    def store(self) -> Any:
        if self._store is None:
            self._store = open_store(self.fleet)
        return self._store

    @store.setter
    def store(self, value: Any) -> None:
        self._store = value
        self._reconciler = None

    @property
    def reconciler(self) -> FleetReconciler:
        if self._reconciler is None:
            self._reconciler = FleetReconciler(
                self.fleet,
                self.store,
                self._provider,
                list_runners_fn=self._authenticated_runners,
                delete_runner_fn=self._delete_runner,
                get_job_fn=self._get_job,
                sleep=self._sleep,
                clock=self._clock,
                entry_point=self._entry_point,
            )
        return self._reconciler

    @reconciler.setter
    def reconciler(self, value: FleetReconciler) -> None:
        self._reconciler = value

    def refresh_github_auth(self) -> None:
        if self._github_auth is not None:
            self._github_auth.apply_env()

    def _authenticated_runners(self, repo: str) -> list[dict[str, Any]]:
        # Refresh on demand so a GitHub outage cannot prevent emergency shutdown.
        self.refresh_github_auth()
        return self._list_runners(repo)

    def _provider(self, member: MemberSpec) -> ManagedWorker:
        prov = self.providers.get(member.provider)
        if prov is None:
            raise PermanentError(
                f"No provider adapter registered for {member.provider!r}"
            )
        return cast(ManagedWorker, prov)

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

    def wake(
        self,
        member: MemberSpec,
        run_id: str,
        *,
        fence_token: int | None = None,
        require_fence_token: int | None = None,
    ) -> Any:
        recorded = False
        recorded_token: int | None = None

        def before_start() -> None:
            nonlocal recorded, recorded_token
            if self.store.is_paused()[0]:
                raise PermanentError("Fleet paused")
            recorded_token = (
                self.store.current_fence_token() if fence_token is None else fence_token
            )
            self.store.record_vm_started(
                member.name,
                member.provider,
                run_id,
                target=member.target,
                fence_token=recorded_token,
                require_fence_token=require_fence_token,
            )
            recorded = True

        # A timed-out wake can still succeed. Never submit it twice.
        try:
            result = self._provider(member).start(member, before_start=before_start)
        except (AuthError, CapacityError, RateLimitError):
            if recorded:
                try:
                    self.store.clear_vm_started(
                        member.name,
                        run_id=run_id,
                        fence_token=recorded_token,
                        require_fence_token=require_fence_token,
                    )
                except StaleLeaderError:
                    pass
            raise
        if recorded and not result.started_by_us:
            self.store.clear_vm_started(
                member.name,
                run_id=run_id,
                fence_token=recorded_token,
                require_fence_token=require_fence_token,
            )
        return result

    def setup(
        self,
        member_names: list[str] | None = None,
        pools: list[dict[str, Any]] = (),
        *,
        apply: bool = False,
    ) -> dict[str, Any]:
        if not apply:
            return self._setup(member_names, pools, apply=False)
        with self.store.flock("fleet-setup"):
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
                    f"No matching worker for {pool_key(pool)}. Check pools and capabilities."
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
                        self.store.clear_vm_started(member.name, run_id=run_id)
                results.append(asdict(res))
                if apply:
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
                if apply:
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
                            batched_queues[pool_key(p)] = snap.get(p["label"], [])
                    except Exception as err:
                        for p in group:
                            batched_errors[pool_key(p)] = err
        for pool in pools:
            try:
                key = pool_key(pool)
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
            if member.mode == MemberMode.ORCHESTRATED:
                prov = self._provider(member)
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
                    source = cast(QueueSource, self.providers[member.provider])
                    report = source.inspect_native(member, list(member.repos))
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
        leader = self.store.current_leader("fleet-drain", now=now)
        return {
            "config": str(self.fleet.path),
            "storage_backend": self.fleet.storage.backend,
            "leader": asdict(leader) if leader is not None else None,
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

    def release(
        self, lease: dict[str, Any] | None, access: Any = None, *, timeout: bool = False
    ) -> None:
        return self.reconciler.release(lease, access=access, timeout=timeout)

    def _preview_store(self) -> Any:
        if (
            self._store is None
            and self.fleet.storage.backend == "sqlite"
            and not has_sqlite_state()
        ):
            return EmptyReadOnlyState()
        return self.store

    def reconcile(
        self,
        pools: list[dict[str, Any]] = (),
        *,
        apply: bool = False,
        run_id: str | None = None,
        check_inventory: bool = False,
    ) -> dict[str, Any]:
        if (
            not apply
            and self._store is None
            and self.fleet.storage.backend == "sqlite"
            and not has_sqlite_state()
        ):
            reconciler = FleetReconciler(
                self.fleet,
                EmptyReadOnlyState(),
                self._provider,
                list_runners_fn=self._authenticated_runners,
                delete_runner_fn=self._delete_runner,
                get_job_fn=self._get_job,
                sleep=self._sleep,
                clock=self._clock,
                entry_point=self._entry_point,
            )
            return reconciler.reconcile(
                pools, apply=False, run_id=run_id, check_inventory=check_inventory
            )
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
        if not apply:
            return preview_emergency_stop(
                members, pools=pools, force=force, pause=pause
            )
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
        pools: list[dict[str, Any]],
        *,
        watch: bool = False,
        max_jobs: int | None = None,
        max_minutes: float | None = None,
        max_usd: float | None = None,
        keep_warm: bool = False,
        member_names: list[str] | None = None,
        dry_run: bool = False,
        stop_event: threading.Event | None = None,
        wake_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        if not pools or len({pool_key(p) for p in pools}) != len(pools):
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
        lock_ctx = nullcontext() if dry_run else self.store.flock("fleet-drain")
        with lock_ctx:
            store = self._preview_store() if dry_run else self.store
            paused, reason = store.is_paused()
            if paused:
                raise PermanentError(
                    f"Fleet is paused ({reason}). Run 'runr fleet unpause --apply' to resume."
                )
            session = _Drain(
                self,
                members,
                stop_event or threading.Event(),
                max_jobs,
                max_minutes,
                max_usd,
                keep_warm,
                store=store,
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
