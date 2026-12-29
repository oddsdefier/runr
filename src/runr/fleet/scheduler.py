"""Multi-provider fleet coordinator: GitHub port, setup, status, drain, and recovery."""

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
from runr.fleet.models import (
    AuthError,
    CapacityError,
    FleetConfig,
    GitHubAppConfig,
    MemberMode,
    MemberSpec,
    PermanentError,
    RateLimitError,
    StaleLeaderError,
    redact,
)
from runr.fleet.provider import ManagedHost
from runr.fleet.providers import GitHubHostedProvider, ProviderAdapter, build_providers
from runr.fleet.reconciler import FleetReconciler, preview_emergency_stop
from runr.fleet.state import FleetStore, open_store


class GitHubPort:
    """Cohesive GitHub adapter owning auth refresh, repo-batched queues, and runner lifecycle."""

    def __init__(
        self,
        *,
        app_config: GitHubAppConfig | None = None,
        queue_fn: Callable[[dict[str, Any]], list[int]] = github.queued_jobs,
        list_runners_fn: Callable[[str], list[dict[str, Any]]] = github.list_runners,
        delete_runner_fn: Callable[[str, int], bool] = github.delete_runner,
        dispatch_fn: Callable[..., str] = github.dispatch,
        authorize_fn: Callable[..., None] = github.authorize,
        get_job_fn: Callable[[str, int], dict[str, Any] | None] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._app_auth = (
            GitHubAppAuth(app_config, clock=clock) if app_config is not None else None
        )
        self._queue_fn = queue_fn
        self._list_runners_fn = list_runners_fn
        self._delete_runner_fn = delete_runner_fn
        self._dispatch_fn = dispatch_fn
        self._authorize_fn = authorize_fn
        self._get_job_fn = get_job_fn
        self.rechecks_pending = dispatch_fn is github.dispatch

    def refresh_auth(self) -> None:
        if self._app_auth is not None:
            self._app_auth.apply_env()

    def queued_jobs(self, pool: dict[str, Any]) -> list[int]:
        return self._queue_fn(pool)

    def queued_jobs_by_repo(
        self, group: list[dict[str, Any]]
    ) -> list[tuple[dict[str, Any], list[int] | None, Exception | None]]:
        if self._queue_fn is github.queued_jobs and len(group) > 1:
            try:
                snap = github.queued_jobs_by_pool(group)
                return [(pool, snap.get(pool["label"], []), None) for pool in group]
            except Exception as err:
                return [(pool, None, err) for pool in group]
        results = []
        for pool in group:
            try:
                results.append((pool, self._queue_fn(pool), None))
            except Exception as err:
                results.append((pool, None, err))
        return results

    def list_runners(
        self, repo: str, *, refresh_auth: bool = False
    ) -> list[dict[str, Any]]:
        if refresh_auth:
            self.refresh_auth()
        return self._list_runners_fn(repo)

    def delete_runner(self, repo: str, runner_id: int) -> bool:
        return bool(self._delete_runner_fn(repo, runner_id))

    def dispatch(self, pool: dict[str, Any], **kwargs: Any) -> str:
        return self._dispatch_fn(pool, **kwargs)

    def authorize_pool(self, pool: dict[str, Any]) -> None:
        if pool.get("trusted_writers"):
            self._authorize_fn(pool["repo"], trusted_writers=pool["trusted_writers"])
        else:
            self._authorize_fn(pool["repo"])

    def runner_job(
        self, repo: str, job_id: int | None, runner_id: int | None
    ) -> dict[str, Any] | None:
        # A queued job signals demand. GitHub may assign it to another runner.
        if self._get_job_fn is None or job_id is None or runner_id is None:
            return None
        try:
            job = self._get_job_fn(repo, int(job_id))
        except Exception:
            return None
        if (
            isinstance(job, dict)
            and job.get("runner_id") == runner_id
            and job.get("id", job_id) == job_id
        ):
            return job
        return None


class FleetCoordinator:
    """Coordinates provisioning, draining, health, reconciliation, and stop across providers."""

    def __init__(
        self,
        fleet: FleetConfig,
        store: FleetStore | None = None,
        providers: dict[str, ProviderAdapter] | None = None,
        *,
        gh: GitHubPort | None = None,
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
        self._sleep = sleep
        self._clock = clock
        self._entry_point = entry_point or os.environ.get("RUNR_ENTRY_POINT") or "cli"
        self.gh = (
            gh
            if gh is not None
            else GitHubPort(
                app_config=fleet.github_app,
                queue_fn=queue_fn,
                list_runners_fn=list_runners_fn,
                delete_runner_fn=delete_runner_fn,
                dispatch_fn=dispatch_fn,
                authorize_fn=authorize_fn,
                get_job_fn=get_job_fn,
                clock=self._clock,
            )
        )
        self._reconciler: FleetReconciler | None = None

    @property
    def store(self) -> FleetStore:
        if self._store is None:
            self._store = open_store(self.fleet)
        return self._store

    @property
    def reconciler(self) -> FleetReconciler:
        if self._reconciler is None:
            self._reconciler = FleetReconciler(
                self.fleet,
                self.store,
                self._provider,
                self.gh,
                sleep=self._sleep,
                clock=self._clock,
                entry_point=self._entry_point,
            )
        return self._reconciler

    def refresh_github_auth(self) -> None:
        self.gh.refresh_auth()

    def _provider(self, member: MemberSpec) -> ManagedHost:
        prov = self.providers.get(member.provider)
        if prov is None:
            raise PermanentError(
                f"No provider adapter registered for {member.provider!r}"
            )
        return cast(ManagedHost, prov)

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
            state = self.store.load()
            if (
                state.get("paused")
                or state["leases"]
                or self.store.orphaned_started_vms(state=state)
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
        now = self._clock()
        selected_members = self._select_members()
        orchestrated_providers = sorted(
            {
                member.provider
                for member in selected_members
                if member.mode == MemberMode.ORCHESTRATED
            }
        )
        snap = self.store.snapshot(now=now, providers=orchestrated_providers)
        state = snap["state"]
        paused, pause_reason = (
            bool(state.get("paused")),
            str(state.get("pause_reason") or ""),
        )
        expired = snap["expired_leases"]
        orphans = snap["orphaned_vms"]

        pool_views: list[dict[str, Any]] = []
        runners_by_repo: dict[str, list[dict[str, Any]]] = {}
        by_repo: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for pool in pools:
            by_repo[pool["repo"].lower()].append(pool)
        queue_results: dict[str, tuple[list[int] | None, Exception | None]] = {}
        for group in by_repo.values():
            for pool, jobs, err in self.gh.queued_jobs_by_repo(group):
                queue_results[pool_key(pool)] = (jobs, err)

        for pool in pools:
            try:
                queued, q_err = queue_results[pool_key(pool)]
                if q_err is not None:
                    raise q_err
                labels = {label.lower() for label in pool_config.labels(pool)}
                repo_key = pool["repo"].lower()
                if repo_key not in runners_by_repo:
                    runners_by_repo[repo_key] = self.gh.list_runners(pool["repo"])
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
                        "queued_count": len(queued or ()),
                        "queued_jobs": (queued or [])[:20],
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

        for member in selected_members:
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
                circuit_open = self.store.circuit_open_until(
                    member.name, now=now, state=state
                )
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
                    source = cast(GitHubHostedProvider, self.providers[member.provider])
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

        day_spend = snap["daily_spend_usd"]
        leader = snap["leader"]
        return {
            "config": str(self.fleet.path),
            "storage_backend": self.fleet.storage.backend,
            "leader": asdict(leader) if leader is not None else None,
            "paused": paused,
            "pause_reason": pause_reason,
            "controller_heartbeat": snap["heartbeat"],
            "daily_spend_usd": round(day_spend, 4),
            "daily_budget_usd": self.fleet.defaults.max_daily_usd,
            "cost_reconciliation": snap["cost_reconciliation"],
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

    def reconcile(
        self,
        pools: list[dict[str, Any]] = (),
        *,
        apply: bool = False,
        run_id: str | None = None,
        check_inventory: bool = False,
    ) -> dict[str, Any]:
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
            store = self.store
            paused, reason = store.is_paused()
            if paused:
                raise PermanentError(
                    f"Fleet is paused ({reason}). Run 'runr fleet unpause --apply' to resume."
                )
            session = _Drain(
                self.fleet,
                store,
                self.providers,
                self.gh,
                members,
                stop_event or threading.Event(),
                max_jobs,
                max_minutes,
                max_usd,
                keep_warm,
                wake_fn=self.wake,
                release_fn=self.release,
                reconcile_fn=self.reconcile,
                sleep=self._sleep,
                clock=self._clock,
                entry_point=self._entry_point,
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
