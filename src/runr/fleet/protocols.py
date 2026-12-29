"""Focused structural protocols separating queue observers, worker providers, and executors."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable

from runr.fleet.models import (
    AccessHandle,
    HealthReport,
    JobOutcome,
    MemberSpec,
    NativeReport,
    ProvisionResult,
    QuotaSnapshot,
    StartResult,
    StopResult,
)


@runtime_checkable
class QueueSource(Protocol):
    """Read-only observer for queues owned by an external CI provider."""

    name: str

    def inspect_native(self, member: MemberSpec, repos: list[str]) -> NativeReport: ...


@runtime_checkable
class WorkerProvider(Protocol):
    """Lifecycle and power controller for a managed compute host."""

    name: str

    def start(
        self, member: MemberSpec, *, before_start: Callable[[], None]
    ) -> StartResult: ...

    def refresh_access(self, member: MemberSpec) -> AccessHandle: ...

    def health(
        self,
        member: MemberSpec,
        access: AccessHandle | None = None,
        pools: list[dict[str, Any]] = (),
    ) -> HealthReport: ...

    def stop(self, member: MemberSpec, *, force: bool = False) -> StopResult: ...

    def quota(self, member: MemberSpec) -> QuotaSnapshot: ...

    def remaining_lifetime(
        self,
        member: MemberSpec,
        *,
        started_at: float | None = None,
        expires_at: float | None = None,
        owned: bool = False,
    ) -> float | None: ...

    def required_lifetime(
        self, member: MemberSpec, job_timeout: int
    ) -> float | None: ...


@runtime_checkable
class Executor(Protocol):
    """Execution backend that prepares and runs one isolated single-job worker."""

    def provision(
        self,
        member: MemberSpec,
        pools: list[dict[str, Any]],
        *,
        apply: bool = False,
    ) -> ProvisionResult: ...

    def execute_job(
        self,
        member: MemberSpec,
        access: AccessHandle,
        pool: dict[str, Any],
        jit: str,
        *,
        container_name: str,
        timeout: int,
    ) -> JobOutcome: ...

    def cancel_job(
        self, member: MemberSpec, access: AccessHandle, container_name: str
    ) -> bool: ...


class ManagedWorker(WorkerProvider, Executor, Protocol):
    """An orchestrated provider owns both the host and its job executor."""
