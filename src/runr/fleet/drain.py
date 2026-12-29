"""Concurrent drain loop, slot scheduling, leader renewal, and fenced execution."""

from __future__ import annotations

import math
import os
import secrets
import socket
import threading
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass
from typing import Any

from runr import config as pool_config
from runr import github
from runr.fleet.models import (
    AccessHandle,
    IdleStopPolicy,
    JobOutcome,
    JobStatus,
    MemberSpec,
    PermanentError,
    RateLimitError,
    StaleLeaderError,
    TransientError,
    WorkerState,
    redact,
)
from runr.fleet.protocols import WorkerProvider
from runr.fleet.provider import classify_github_error, retry_transient


def pool_key(pool: dict[str, Any]) -> str:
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
    pool: dict[str, Any]
    demand: int
    container: str
    runner: int | None = None
    runner_name: str = ""
    lease_written: bool = False
    registered: float = 0.0
    picked: bool = False
    picked_at: float = 0.0
    cancelled: bool = False
    future: Future | None = None


class _Drain:
    """Only the poll loop allocates slots and releases hosts. Each worker owns one host."""

    def __init__(
        self,
        coord: Any,
        members: list[MemberSpec],
        shutdown: threading.Event,
        max_jobs: int | None,
        max_minutes: float | None,
        max_usd: float | None,
        keep_warm: bool,
        *,
        store: Any | None = None,
        wake_event: threading.Event | None = None,
    ) -> None:
        self.c = coord
        self.store = coord.store if store is None else store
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
        self.leader_id = ""
        self.leadership_lost = False
        self._report_lock = threading.Lock()
        self.hosts: dict[str, _Host] = {}
        self.active: dict[str, _Slot] = {}
        self.blocked: set[str] = set()
        self.throttle: dict[str, float] = {}
        self.report: dict[str, Any] = dict(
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
        self.warned: set[str] = set()
        self.reserved: set[str] = set()
        self.uncertain: set[tuple[str, int]] = set()
        self.queue_failures: dict[str, int] = defaultdict(int)
        self.pool_retry_at: dict[str, float] = {}

    def event(self, event: str, **fields: Any) -> None:
        if self.report.get("dry_run"):
            return
        self.store.emit_event(
            event,
            run_id=self.report["run_id"],
            entry_point=self.c._entry_point,
            **fields,
        )

    def error(self, detail: str) -> None:
        text = redact(detail)
        with self._report_lock:
            if text not in self.report["errors"]:
                self.report["errors"].append(text)
                self.event("drain_error", level="error", detail=text)

    def _upsert_lease_fenced(self, lease: dict[str, Any]) -> None:
        self.store.upsert_lease(lease, require_fence_token=self.fence_token)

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

    def _leader_time(self) -> float | None:
        # Shared controllers must all use the database clock.
        return None if self.c.fleet.storage.backend == "postgres" else self.clock()

    def stopping(self) -> bool:
        return (
            self.leadership_lost
            or self.shutdown.is_set()
            or self.clock() >= self.deadline
            or self.store.is_paused()[0]
        )

    def timeout(self, member: MemberSpec) -> int:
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

    def affordable(self, member: MemberSpec) -> bool:
        if not member.hourly_usd:
            return True
        reserved: dict[str, float] = defaultdict(float)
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

    def select(self, pool: dict[str, Any], depth: int) -> MemberSpec | None:
        now = self.clock()
        candidates = []
        for m in self.members:
            cfg = self.c.fleet.provider_config(m.provider)
            if (
                not cfg.enabled
                or not m.matches_pool(pool)
                or m.name in self.active
                or m.name in self.reserved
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

    def _refresh_reservations(self) -> None:
        # Another controller may have reconciled a lease since our previous poll.
        self.reserved = {name for name, _ in self.store.orphaned_started_vms()}
        self.uncertain.clear()
        for record in self.store.load()["leases"].values():
            if record["member"] in self.active:
                continue
            self.reserved.add(record["member"])
            if "job_id" in record:
                self.uncertain.add((record["repo"], record["job_id"]))

    def schedule(
        self,
        executor: ThreadPoolExecutor,
        pool: dict[str, Any],
        queue: list[int],
        dry_run: bool,
    ) -> None:
        pending = [
            s
            for s in self.active.values()
            if pool_key(s.pool) == pool_key(pool) and not s.picked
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

    def prepare(self, slot: _Slot, provider: WorkerProvider) -> None:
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
                require_fence_token=self.fence_token or None,
            )
            wake_res = self.c.wake(
                m,
                self.report["run_id"],
                fence_token=self.fence_token,
                require_fence_token=self.fence_token or None,
            )
            host.owned = wake_res.started_by_us
            host.since = self.clock()
            if isinstance(wake_res.expires_at, (int, float)) and not isinstance(
                wake_res.expires_at, bool
            ):
                host.expires_at = float(wake_res.expires_at)

        def check() -> None:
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
            require_fence_token=self.fence_token or None,
        )
        self.event(
            "member_ready",
            member=m.name,
            provider=m.provider,
            wake_ms=round((self.clock() - started) * 1000, 1),
        )

    def execute(self, slot: _Slot) -> JobOutcome:
        m = slot.host.member
        provider = self.c._provider(m)
        pool = slot.pool
        repo = pool["repo"]
        lease_id = slot.container.removeprefix("runr-")
        runner_name = f"runr-{pool_config.labels(pool)[-1]}-{lease_id[:12]}"
        slot.runner_name = runner_name

        def lease_record(
            state: str, *, runner_id: int | None = None, container_started: bool = False
        ) -> dict[str, Any]:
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

        def registered(runner_id: int) -> None:
            now = self.clock()
            slot.registered = now
            slot.runner = runner_id
            try:
                self._upsert_lease_fenced(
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

        def pending(p: dict[str, Any]) -> int | None:
            return slot.demand if slot.demand in self.c._queue(p) else None

        if self.stopping():
            return JobOutcome(JobStatus.CANCELLED)
        self.prepare(slot, provider)
        if self.stopping():
            return JobOutcome(JobStatus.CANCELLED)
        # github.dispatch rechecks pending right before generate-jitconfig; avoid double-querying.
        if self.c._dispatch is not github.dispatch and pending(pool) != slot.demand:
            return JobOutcome(JobStatus.CANCELLED)
        self.store.set_worker_state(
            m.name,
            WorkerState.REGISTERING,
            provider=m.provider,
            target=m.target,
            operation="register",
            deadline=self.clock() + 90.0,
            now=self.clock(),
            require_fence_token=self.fence_token or None,
        )
        self._upsert_lease_fenced(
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
            require_fence_token=self.fence_token or None,
        )
        self._upsert_lease_fenced(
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

    def monitor(self) -> None:
        by_repo: dict[str, dict[int, dict[str, Any]]] = {}
        for slot in self.active.values():
            if (
                slot.runner is None
                or slot.picked
                or slot.cancelled
                or slot.future is None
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

    def finish(self, slot: _Slot) -> None:
        m = slot.host.member
        limited = False
        try:
            assert slot.future is not None
            outcome = slot.future.result()
        except Exception as err:
            if isinstance(err, StaleLeaderError):
                self.leadership_lost = True
                self.shutdown.set()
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
        job_info = self.c.reconciler.runner_job(
            slot.pool["repo"], slot.demand, slot.runner
        )
        job_conclusion = (job_info or {}).get("conclusion")
        if slot.runner is not None or slot.lease_written:
            lease_id = slot.container.removeprefix("runr-")
            if status == JobStatus.COMPLETED:
                self.store.close_lease(lease_id, status.value)
            else:
                if not self.leadership_lost:
                    try:
                        self.store.set_worker_state(
                            m.name,
                            WorkerState.CLEANING,
                            provider=m.provider,
                            target=m.target,
                            operation="release",
                            now=self.clock(),
                            require_fence_token=self.fence_token or None,
                        )
                    except StaleLeaderError:
                        self.leadership_lost = True
                        self.shutdown.set()
                try:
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
            if not self.leadership_lost:
                self.store.record_member_success(m.name)
        elif status != JobStatus.CANCELLED or slot.cancelled:
            self.error(f"{m.name}: {outcome.detail or status.value}")
            if limited or self.leadership_lost:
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

    def _assert_close_authorized(self, name: str, host: _Host) -> bool:
        if self.leadership_lost:
            raise StaleLeaderError(f"Leadership lost before closing {name}")

        def _check(state: dict[str, Any]) -> bool:
            if any(
                record["member"] == name for record in state.get("leases", {}).values()
            ):
                raise PermanentError(
                    "Lease still open. Run 'runr fleet reconcile' before reusing this host."
                )
            started = state.get("members", {}).get(name, {}).get("started_by_fleet")
            if isinstance(started, dict):
                if started.get("run_id") != self.report["run_id"] or (
                    self.fence_token and started.get("fence_token") != self.fence_token
                ):
                    raise StaleLeaderError(
                        f"Worker {name} is now owned by another controller"
                    )
                return True
            return False

        return bool(
            self.store.update(_check, require_fence_token=self.fence_token or None)
        )

    def close(self, name: str) -> None:
        with self._report_lock:
            host = self.hosts.pop(name, None)
        if host is None or self.leadership_lost:
            return
        m = host.member
        provider = self.c._provider(m)
        fence = self.fence_token or None
        try:
            if self._assert_close_authorized(name, host):
                host.owned = True
            should_stop = m.idle_stop_policy == IdleStopPolicy.ALWAYS or (
                host.owned and m.idle_stop_policy == IdleStopPolicy.IF_STARTED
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
                    require_fence_token=fence,
                )

                def _stop_owned():
                    self._assert_close_authorized(name, host)
                    return provider.stop(m)

                result = retry_transient(_stop_owned, sleep=self.c._sleep)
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
                    require_fence_token=fence,
                )
            else:
                self.store.set_worker_state(
                    name,
                    WorkerState.READY,
                    provider=m.provider,
                    target=m.target,
                    operation="idle",
                    now=self.clock(),
                    require_fence_token=fence,
                )
            if host.owned:
                self.store.clear_vm_started(
                    name,
                    run_id=self.report["run_id"],
                    fence_token=fence,
                    require_fence_token=fence,
                )
        except StaleLeaderError as err:
            self.error(str(err))
            self.leadership_lost = True
            self.shutdown.set()
            return
        except Exception as err:
            with self._report_lock:
                self.blocked.add(name)
                self.report["stop_errors"].append(
                    dict(member=name, provider=m.provider, error=redact(str(err)))
                )
            try:
                self.store.set_worker_state(
                    name,
                    WorkerState.UNKNOWN,
                    provider=m.provider,
                    target=m.target,
                    operation="stop",
                    result=redact(str(err), max_len=200),
                    now=self.clock(),
                    require_fence_token=fence,
                )
            except StaleLeaderError as stale_err:
                self.error(str(stale_err))
                self.leadership_lost = True
                self.shutdown.set()
                return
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

    def _handle_queue_error(
        self,
        pool: dict[str, Any],
        eligible: list[dict[str, Any]],
        watch: bool,
        err: Exception,
        now: float,
    ) -> None:
        key = pool_key(pool)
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

    def read_queues(
        self, eligible: list[dict[str, Any]], watch: bool
    ) -> dict[str, list[int]]:
        queues: dict[str, list[int]] = {}
        now = self.clock()
        ready = [
            pool
            for pool in eligible[:]
            if not (watch and self.pool_retry_at.get(pool_key(pool), 0.0) > now)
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
                key = pool_key(pool)
                if err is not None:
                    self._handle_queue_error(pool, eligible, watch, err, now)
                else:
                    queues[key] = jobs or []
                    self.queue_failures.pop(key, None)
                    self.pool_retry_at.pop(key, None)
        return queues

    def _renew(self, ttl: float) -> None:
        self.store.renew_leader(
            "fleet-drain",
            leader_id=self.leader_id,
            fence_token=self.fence_token,
            ttl_seconds=ttl,
            now=self._leader_time(),
        )

    def _keep_leader(self, done: threading.Event, ttl: float) -> None:
        # A provider or GitHub call can outlast the entire lease.
        while not done.wait(ttl / 3):
            try:
                self._renew(ttl)
            except Exception as err:
                self.leadership_lost = True
                self.shutdown.set()
                self.error(f"Leader renewal failed: {err}")
                return

    def run(
        self, pools: list[dict[str, Any]], watch: bool, dry_run: bool
    ) -> dict[str, Any]:
        self.report["dry_run"] = dry_run
        self.event(
            "drain_started",
            pools=[pool_key(p) for p in pools],
            watch=watch,
            dry_run=dry_run,
        )
        leader_ttl = float(self.c.fleet.storage.leader_ttl_seconds)
        self.c.refresh_github_auth()
        if not dry_run:
            self.leader_id = (
                f"{socket.gethostname()}:{os.getpid()}:{self.report['run_id']}"
            )
            lease = self.store.acquire_leader(
                "fleet-drain",
                leader_id=self.leader_id,
                ttl_seconds=leader_ttl,
                now=self._leader_time(),
            )
            self.fence_token = lease.fence_token
        done = threading.Event()
        keeper = None
        try:
            if not dry_run and self.c.fleet.storage.backend == "postgres":
                keeper = threading.Thread(
                    target=self._keep_leader, args=(done, leader_ttl)
                )
                keeper.start()
            return self._poll(pools, watch, dry_run, leader_ttl)
        finally:
            done.set()
            if keeper is not None:
                keeper.join()
            if self.fence_token:
                try:
                    self.store.release_leader(
                        "fleet-drain",
                        leader_id=self.leader_id,
                        fence_token=self.fence_token,
                    )
                except StaleLeaderError:
                    pass

    def _poll(
        self, pools: list[dict[str, Any]], watch: bool, dry_run: bool, leader_ttl: float
    ) -> dict[str, Any]:
        if not dry_run:
            self.store.record_heartbeat(self.report["run_id"], now=self.clock())
            self._record_balance_snapshots()
            recovery = self.c.reconcile(apply=True, run_id=self.report["run_id"])
            for err in recovery["errors"]:
                self.error(err)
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
                        try:
                            self._renew(leader_ttl)
                        except StaleLeaderError as err:
                            self.error(str(err))
                            self.leadership_lost = True
                            self.shutdown.set()
                            reason = "leadership_lost"
                            break
                        self.store.record_heartbeat(
                            self.report["run_id"], now=self.clock()
                        )
                    for name, slot in list(self.active.items()):
                        if slot.future is not None and slot.future.done():
                            self.finish(self.active.pop(name))
                    self.monitor()
                    if self.leadership_lost:
                        reason = "leadership_lost"
                        break
                    if self.report["dispatched"] >= self.limit and not self.active:
                        reason = "max_jobs_reached"
                        break
                    queues: dict[str, list[int]] = {}
                    if self.report["dispatched"] < self.limit:
                        self._rotate_expiring_hosts()
                        queues = self.read_queues(eligible, watch)
                        self._refresh_reservations()
                        if first:
                            self.report["queued_initial"] = queues
                            first = False
                        for pool in eligible:
                            if pool_key(pool) in queues:
                                self.schedule(
                                    executor, pool, queues[pool_key(pool)], dry_run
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
                        self.pool_retry_at.get(pool_key(p), 0.0) > now for p in eligible
                    ):
                        soonest = min(
                            self.pool_retry_at[pool_key(p)] - now for p in eligible
                        )
                        interval = max(base_interval, soonest)
                    delay = min(interval, max(0.0, self.deadline - now))
                    if self.active and self.c._sleep is time.sleep:
                        wait(
                            [
                                s.future
                                for s in self.active.values()
                                if s.future is not None
                            ],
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
                if self.leadership_lost:
                    reason = "leadership_lost"
                elif self.stopping():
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
