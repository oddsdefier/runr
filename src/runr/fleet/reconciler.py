"""Crash recovery, lease release, inventory sweep, and bounded parallel emergency stop."""

from __future__ import annotations

import secrets
import time
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import asdict
from typing import Any

from runr import github
from runr.fleet.models import (
    AccessHandle,
    FleetConfig,
    MemberMode,
    MemberSpec,
    PermanentError,
    WorkerState,
    redact,
)
from runr.fleet.protocols import ManagedWorker
from runr.fleet.provider import retry_transient
from runr.fleet.state import FleetStore

MAX_PARALLEL_SHUTDOWNS = 8


def preview_emergency_stop(
    members: list[MemberSpec],
    *,
    pools: list[dict[str, Any]] = (),
    force: bool = False,
    pause: bool = False,
) -> dict[str, Any]:
    return {
        "mode": "preview",
        "pause": pause,
        "force": force,
        "members": [
            {
                "name": m.name,
                "provider": m.provider,
                "policy": m.idle_stop_policy.value,
            }
            for m in members
        ],
        "pools": [p["repo"] for p in pools],
    }


class FleetReconciler:
    """Handles independent crash recovery, release, inventory sweeps, and emergency shutdown."""

    def __init__(
        self,
        fleet: FleetConfig,
        store: FleetStore,
        provider_for: Callable[[MemberSpec], ManagedWorker],
        *,
        list_runners_fn: Callable[[str], list[dict[str, Any]]] = github.list_runners,
        delete_runner_fn: Callable[[str, int], bool] = github.delete_runner,
        get_job_fn: Callable[[str, int], dict[str, Any] | None] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        entry_point: str = "cli",
    ) -> None:
        self.fleet = fleet
        self.store = store
        self._provider = provider_for
        self._list_runners = list_runners_fn
        self._delete_runner = delete_runner_fn
        self._get_job = get_job_fn
        self._sleep = sleep
        self._clock = clock
        self._entry_point = entry_point

    def _verify_lease_identity(self, member: MemberSpec, lease: dict[str, Any]) -> None:
        if lease["provider"] != member.provider or lease.get("target") != member.target:
            raise PermanentError(
                "Worker identity changed. Restore the original fleet entry before cleanup."
            )

    def _verify_member_state_identity(
        self, member: MemberSpec, info: dict[str, Any] | None
    ) -> None:
        if not isinstance(info, dict) or not info.get("started_by_fleet"):
            return
        if (
            info.get("provider") != member.provider
            or info.get("target") != member.target
        ):
            raise PermanentError(
                "Worker identity changed. Restore the original fleet entry before cleanup."
            )

    def _runner_leased(self, repo: str, runner: dict[str, Any]) -> bool:
        return any(
            lease["repo"].lower() == repo.lower()
            and (
                lease.get("runner_id") == runner["id"]
                or lease.get("runner_name") == runner["name"]
            )
            for lease in self.store.load()["leases"].values()
        )

    def _find_lease_runner(self, lease: dict[str, Any]) -> dict[str, Any] | None:
        repo = lease["repo"]
        rid = lease.get("runner_id")
        rname = lease.get("runner_name")
        runners = self._list_runners(repo)
        if rid is not None:
            match = next((r for r in runners if r["id"] == rid), None)
            if match is not None:
                return match
        if rname:
            return next((r for r in runners if r["name"] == rname), None)
        return None

    def runner_job(
        self, repo: str, job_id: int | None, runner_id: int | None
    ) -> dict[str, Any] | None:
        # A queued job signals demand. GitHub may assign it to another runner.
        if self._get_job is None or job_id is None or runner_id is None:
            return None
        try:
            job = self._get_job(repo, int(job_id))
        except Exception:
            return None
        if (
            isinstance(job, dict)
            and job.get("runner_id") == runner_id
            and job.get("id", job_id) == job_id
        ):
            return job
        return None

    def _cancel_lease_container(
        self,
        member: MemberSpec,
        lease: dict[str, Any],
        access: AccessHandle | None = None,
    ) -> None:
        self._verify_lease_identity(member, lease)
        if lease.get("container_removed") or lease.get("container_started") is False:
            return
        prov = self._provider(member)
        if (
            access is None
            and member.provider == "boat"
            and prov.health(member).state == "stopped"
        ):
            raise PermanentError(
                "Inspect the stopped sandbox before clearing its lease"
            )
        handle = access or prov.refresh_access(member)
        if not prov.cancel_job(member, handle, lease["container_name"]):
            raise PermanentError("Could not confirm container removal")
        self.store.upsert_lease({**lease, "container_removed": True})

    def _cleanup_lease_github(self, lease: dict[str, Any]) -> dict[str, Any] | None:
        runner = self._find_lease_runner(lease)
        if not runner:
            return None
        rid = runner["id"]
        if runner["busy"] or not self._delete_runner(lease["repo"], rid):
            raise PermanentError(f"Recheck runner {rid} after it disconnects")
        return {"repo": lease["repo"], "id": rid, "name": runner["name"]}

    def release(
        self,
        lease: dict[str, Any] | None,
        access: AccessHandle | None = None,
        *,
        timeout: bool = False,
    ) -> None:
        if not lease:
            return
        member = self.fleet.member_by_name(lease["member"])
        self._verify_lease_identity(member, lease)
        if not timeout:
            runner = self._find_lease_runner(lease)
            if runner and runner["busy"]:
                raise PermanentError(f"Runner {runner['id']} is busy")
        self._cancel_lease_container(member, lease, access=access)
        self._cleanup_lease_github(lease)
        self.store.close_lease(lease["lease_id"], "reconciled")

    def reconcile(
        self,
        pools: list[dict[str, Any]] = (),
        *,
        apply: bool = False,
        run_id: str | None = None,
        check_inventory: bool = False,
    ) -> dict[str, Any]:
        with self.store.flock("fleet-reconcile") if apply else nullcontext():
            return self._reconcile(
                pools, apply, run_id or secrets.token_hex(6), check_inventory
            )

    def _reconcile(
        self,
        pools: list[dict[str, Any]],
        apply: bool,
        run_id: str,
        check_inventory: bool,
    ) -> dict[str, Any]:
        report: dict[str, Any] = dict(
            mode="applied" if apply else "preview",
            reconciled_leases=[],
            skipped_busy=[],
            stopped_vms=[],
            deleted_runners=[],
            offline_runners=[],
            stray_containers=[],
            errors=[],
        )
        now = self._clock()
        stale = self.store.expired_or_dead_leases(now=now)
        for lease in stale:
            try:
                repo = lease["repo"]
                runner = self._find_lease_runner(lease)
                rid = runner["id"] if runner else lease.get("runner_id")
                if runner and runner["busy"]:
                    report["skipped_busy"].append(lease)
                    continue
                job_info = self.runner_job(repo, lease.get("job_id"), rid)
                if apply:
                    self.store.set_worker_state(
                        lease["member"],
                        WorkerState.RECONCILING,
                        provider=lease.get("provider"),
                        target=lease.get("target"),
                        operation="reconcile_lease",
                        now=now,
                    )
                    self.release(lease)
                    self.store.emit_event(
                        "lease_reconciled",
                        run_id=run_id,
                        entry_point=self._entry_point,
                        member=lease["member"],
                        provider=lease.get("provider"),
                        runner_id=rid,
                        job_status=(job_info or {}).get("status"),
                        job_conclusion=(job_info or {}).get("conclusion"),
                    )
                    if runner:
                        report["deleted_runners"].append(
                            dict(repo=repo, runner_id=rid, name=runner["name"])
                        )
                report["reconciled_leases"].append(lease)
            except Exception as err:
                report["errors"].append(redact(f"Lease {lease['lease_id']}: {err}"))

        for name, info in self.store.orphaned_started_vms():
            current = self.store.load()
            owner = current["members"].get(name, {}).get("started_by_fleet")
            if owner != info.get("started_by_fleet") or any(
                record["member"] == name for record in current["leases"].values()
            ):
                continue
            try:
                member = self.fleet.member_by_name(name)
                if (
                    info.get("target") != member.target
                    or info.get("provider") != member.provider
                ):
                    raise PermanentError(
                        "Worker identity changed. Restore the original fleet entry."
                    )
                if apply:
                    self.store.set_worker_state(
                        name,
                        WorkerState.STOPPING,
                        provider=member.provider,
                        target=member.target,
                        operation="reconcile_stop",
                        now=self._clock(),
                    )
                    self._provider(member).stop(member)
                    self.store.clear_vm_started(
                        name,
                        run_id=owner.get("run_id") if isinstance(owner, dict) else None,
                        fence_token=(
                            owner.get("fence_token")
                            if isinstance(owner, dict)
                            else None
                        ),
                    )
                    self.store.set_worker_state(
                        name,
                        WorkerState.STOPPED,
                        provider=member.provider,
                        target=member.target,
                        operation="reconcile_stop",
                        result="stopped",
                        now=self._clock(),
                    )
                report["stopped_vms"].append(name)
            except Exception as err:
                report["errors"].append(redact(f"stop({name}): {err}"))

        if check_inventory:
            leased_members = {
                record["member"] for record in self.store.load()["leases"].values()
            }
            for member in self.fleet.members:
                if (
                    not member.enabled
                    or member.mode != MemberMode.ORCHESTRATED
                    or not self.fleet.provider_config(member.provider).enabled
                    or member.name in leased_members
                ):
                    continue
                prov = self._provider(member)
                try:
                    pre = prov.health(member)
                    if pre.state == "stopped":
                        continue
                    if not pre.healthy:
                        raise PermanentError(
                            pre.error or f"Host unhealthy (state={pre.state})"
                        )
                    if apply:
                        access = prov.refresh_access(member)
                        health = prov.health(member, access=access)
                    else:
                        cached = getattr(type(prov), "cached_access", None)
                        access = cached(prov, member) if cached is not None else None
                        if access is not None:
                            health = prov.health(member, access=access)
                        elif pre.caps is not None or pre.active_containers:
                            health = pre
                        else:
                            raise PermanentError(
                                "Preview cannot refresh host SSH access; pass --apply to inspect containers"
                            )
                    if not health.healthy:
                        raise PermanentError(
                            health.error or f"Host unhealthy (state={health.state})"
                        )
                    for cname in health.active_containers:
                        # Registration intent precedes both Docker and GitHub discovery.
                        if any(
                            lease.get("container_name") == cname
                            for lease in self.store.load()["leases"].values()
                        ):
                            continue
                        item = {"member": member.name, "container_name": cname}
                        report["stray_containers"].append(item)
                        if apply:
                            if not prov.cancel_job(member, access, cname):
                                raise PermanentError(
                                    f"Could not remove stray container {cname}"
                                )
                            self.store.emit_event(
                                "stray_container_removed",
                                level="warn",
                                run_id=run_id,
                                entry_point=self._entry_point,
                                member=member.name,
                                provider=member.provider,
                                container_name=cname,
                            )
                except Exception as err:
                    report["errors"].append(redact(f"inventory({member.name}): {err}"))

        for repo in sorted({p["repo"] for p in pools}):
            try:
                for runner in github.stale_runners(
                    self._list_runners(repo), prefixes=("runr-",)
                ):
                    if self._runner_leased(repo, runner):
                        continue
                    item = dict(repo=repo, runner_id=runner["id"], name=runner["name"])
                    report["offline_runners"].append(item)
                    if apply:
                        if not self._delete_runner(repo, runner["id"]):
                            raise PermanentError(
                                f"Could not remove runner {runner['id']}"
                            )
                        report["deleted_runners"].append(item)
            except Exception as err:
                report["errors"].append(redact(f"{repo}: {err}"))
        return report

    def _stop_one_member(
        self,
        member: MemberSpec,
        member_state: dict[str, Any] | None,
        member_leases: list[dict[str, Any]],
        *,
        force: bool,
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]], list[dict[str, Any]]]:
        prov = self._provider(member)
        member_errors: list[dict[str, Any]] = []
        member_cleanup: list[dict[str, Any]] = []

        try:
            self._verify_member_state_identity(member, member_state)
            for lease in member_leases:
                self._verify_lease_identity(member, lease)
        except Exception as err:
            member_errors.append(
                {
                    "member": member.name,
                    "provider": member.provider,
                    "stage": "identity",
                    "error": redact(str(err), max_len=240),
                }
            )
            return None, member_cleanup, member_errors

        # Stage A: cancel leased containers on the host before shutting it down.
        cancelled_leases: list[dict[str, Any]] = []
        for lease in member_leases:
            try:
                self._cancel_lease_container(member, lease)
                cancelled_leases.append(lease)
            except Exception as err:
                member_errors.append(
                    {
                        "member": member.name,
                        "provider": member.provider,
                        "stage": "container_cancel",
                        "lease_id": lease["lease_id"],
                        "error": redact(str(err), max_len=240),
                    }
                )

        # Stage B: stop the provider independently of container or GitHub errors.
        stopped_item: dict[str, Any] | None = None
        try:
            self.store.set_worker_state(
                member.name,
                WorkerState.STOPPING,
                provider=member.provider,
                target=member.target,
                operation="emergency_stop",
                now=self._clock(),
            )
            res = retry_transient(
                lambda p=prov, m=member: p.stop(m, force=force),
                attempts=2,
                sleep=self._sleep,
            )
            self.store.clear_vm_started(member.name)
            self.store.set_worker_state(
                member.name,
                WorkerState.STOPPED if res.state == "stopped" else WorkerState.READY,
                provider=member.provider,
                target=member.target,
                operation="emergency_stop",
                result=res.state,
                now=self._clock(),
            )
            stopped_item = asdict(res)
        except Exception as err:
            self.store.set_worker_state(
                member.name,
                WorkerState.UNKNOWN,
                provider=member.provider,
                target=member.target,
                operation="emergency_stop",
                result=redact(str(err), max_len=200),
                now=self._clock(),
            )
            member_errors.append(
                {
                    "member": member.name,
                    "provider": member.provider,
                    "stage": "provider_stop",
                    "error": redact(str(err), max_len=240),
                }
            )

        # Stage C: clean up GitHub registrations for leases whose containers are gone.
        for lease in cancelled_leases:
            try:
                removed = self._cleanup_lease_github(lease)
                self.store.close_lease(lease["lease_id"], "emergency_stopped")
                if removed:
                    member_cleanup.append(removed)
            except Exception as err:
                member_errors.append(
                    {
                        "member": member.name,
                        "provider": member.provider,
                        "stage": "github_cleanup",
                        "lease_id": lease["lease_id"],
                        "error": redact(str(err), max_len=240),
                    }
                )
        return stopped_item, member_cleanup, member_errors

    def emergency_stop(
        self,
        members: list[MemberSpec],
        pools: list[dict[str, Any]] = (),
        *,
        force: bool = False,
        pause: bool = False,
        pause_reason: str = "emergency stop",
        apply: bool = False,
    ) -> dict[str, Any]:
        run_id = secrets.token_hex(6)
        if not apply:
            return preview_emergency_stop(
                members, pools=pools, force=force, pause=pause
            )

        if pause:
            self.store.set_paused(True, pause_reason)

        stopped: list[dict[str, Any]] = []
        cleanup_results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        state = self.store.load()
        leases_by_member: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for lease in state.get("leases", {}).values():
            leases_by_member[str(lease.get("member") or "")].append(lease)

        if members:
            workers = min(MAX_PARALLEL_SHUTDOWNS, len(members))
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [
                    executor.submit(
                        self._stop_one_member,
                        member,
                        state.get("members", {}).get(member.name),
                        leases_by_member.get(member.name, []),
                        force=force,
                    )
                    for member in members
                ]
                for fut in futures:
                    s_item, c_items, m_errs = fut.result()
                    if s_item is not None:
                        stopped.append(s_item)
                    cleanup_results.extend(c_items)
                    errors.extend(m_errs)

        busy_runners: list[dict[str, Any]] = []
        for repo in sorted({p["repo"] for p in pools}):
            try:
                runners = self._list_runners(repo)
                for r in runners:
                    if r["busy"]:
                        busy_runners.append(
                            {"repo": repo, "id": r["id"], "name": r["name"]}
                        )
                for r in github.stale_runners(runners, prefixes=("runr-",)):
                    if self._runner_leased(repo, r):
                        continue
                    if self._delete_runner(repo, r["id"]):
                        cleanup_results.append(
                            {"repo": repo, "id": r["id"], "name": r["name"]}
                        )
            except Exception as err:
                errors.append({"repo": repo, "error": redact(str(err), max_len=240)})

        self.store.emit_event(
            "emergency_stop",
            level="warn",
            run_id=run_id,
            entry_point=self._entry_point,
            paused=pause,
            forced=force,
            stopped_count=len(stopped),
            error_count=len(errors),
        )
        return {
            "mode": "applied",
            "paused": pause,
            "forced": force,
            "stopped": stopped,
            "deleted_runners": cleanup_results,
            "busy_runners": busy_runners,
            "errors": errors,
        }
