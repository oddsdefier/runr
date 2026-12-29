"""Typed data contracts, error taxonomy, and secret redaction for runr fleet."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

_SECRET_PATTERNS = re.compile(
    r"(?i)(?:"
    r"Bearer\s+[A-Za-z0-9._~+/=-]+"
    r"|Authorization:\s*\S+(?:\s+\S+)?"
    r"|ya29\.[A-Za-z0-9._-]+"
    r"|gh[pousr]_[A-Za-z0-9_]+"
    r"|github_pat_[A-Za-z0-9_]+"
    r"|tskey-[A-Za-z0-9_-]+"
    r"|(?:boat|bxk|sk_live|sk_test)_[A-Za-z0-9_-]{8,}"
    r"|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"|ACTIONS_RUNNER_INPUT_JITCONFIG=\S+"
    r")"
)


def redact(text: str, *, max_len: int = 400) -> str:
    """Strip credentials and tokens from logs or error details."""
    if not isinstance(text, str):
        text = str(text)
    cleaned = _SECRET_PATTERNS.sub("[redacted]", text)
    if len(cleaned) > max_len:
        return cleaned[: max_len - 3] + "..."
    return cleaned


class MemberMode(StrEnum):
    ORCHESTRATED = "orchestrated"
    NATIVE = "native"


class IdleStopPolicy(StrEnum):
    IF_STARTED = "if_started"
    ALWAYS = "always"
    NEVER = "never"


class JobStatus(StrEnum):
    COMPLETED = "completed"
    FAILED = "failed"
    TRANSPORT_LOST = "transport_lost"
    TIMEOUT = "timeout"
    CANCELLED = "cancelled"


class WorkerState(StrEnum):
    STOPPED = "stopped"
    STARTING = "starting"
    READY = "ready"
    REGISTERING = "registering"
    RUNNING = "running"
    CLEANING = "cleaning"
    STOPPING = "stopping"
    UNKNOWN = "unknown"
    RECONCILING = "reconciling"


class FleetError(Exception):
    """Base error with uniform retry semantics across all providers."""

    code: str = "fleet_error"
    retryable: bool = False

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(redact(message))
        if code is not None:
            self.code = code
        self.retry_after = retry_after


class TransientError(FleetError):
    code = "transient_error"
    retryable = True


class RateLimitError(TransientError):
    code = "rate_limited"
    retryable = True

    def __init__(self, message: str, *, retry_after: float | None = 30.0) -> None:
        super().__init__(message, code="rate_limited", retry_after=retry_after)


class CapacityError(FleetError):
    code = "capacity_exhausted"
    retryable = False


class AuthError(FleetError):
    code = "auth_error"
    retryable = False


class PermanentError(FleetError):
    code = "permanent_error"
    retryable = False


class StaleLeaderError(FleetError):
    code = "stale_leader"
    retryable = False


@dataclass(frozen=True)
class Capabilities:
    arch: str = "x64"
    gpu: bool = False
    docker: bool = True
    cpu: int | None = None
    ram_gib: int | None = None
    disk_gib: int | None = None

    def matches_pool(self, pool: dict[str, Any]) -> bool:
        if self.arch != pool.get("arch", "x64"):
            return False
        if pool.get("gpu") and not self.gpu:
            return False
        if not self.docker:
            return False
        if self.cpu is not None and self.cpu < pool.get("cpu", 1):
            return False
        if self.ram_gib is not None and self.ram_gib < pool.get("ram_gib", 1):
            return False
        if self.disk_gib is not None and self.disk_gib < pool.get("disk_gib", 1):
            return False
        return True


@dataclass(frozen=True)
class FleetDefaults:
    poll_interval_seconds: int = 20
    max_poll_interval_seconds: int | None = None
    pickup_timeout_seconds: int = 120
    max_job_seconds: int = 3600
    idle_stop_policy: IdleStopPolicy = IdleStopPolicy.IF_STARTED
    max_daily_usd: float = 5.0
    max_run_usd: float = 1.0
    circuit_breaker_threshold: int = 3
    circuit_breaker_cooldown_seconds: int = 300
    lease_ttl_seconds: int = 3900


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    enabled: bool = True
    max_concurrency: int = 2
    max_daily_usd: float | None = None
    settings: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class MemberSpec:
    name: str
    provider: str
    mode: MemberMode
    enabled: bool = True
    pools: tuple[str, ...] = ()
    repos: tuple[str, ...] = ()
    labels: tuple[str, ...] = ()
    priority: int = 100
    max_concurrency: int = 1
    hourly_usd: float = 0.0
    scale_min_queue: int = 1
    idle_stop_policy: IdleStopPolicy = IdleStopPolicy.IF_STARTED
    ttl_seconds: int = 3600
    max_job_seconds: int | None = None
    capabilities: Capabilities = field(default_factory=Capabilities)
    settings: dict[str, Any] = field(default_factory=dict)

    @property
    def target(self):
        return self.settings.get("sandbox_id") or self.settings.get("target")

    def matches_pool(self, pool: dict[str, Any]) -> bool:
        if self.mode != MemberMode.ORCHESTRATED or not self.enabled:
            return False
        if "*" not in self.pools:
            candidates = {pool["label"].lower(), pool["repo"].lower()}
            if not any(entry.lower() in candidates for entry in self.pools):
                return False
        return self.capabilities.matches_pool(pool)


@dataclass(frozen=True)
class GitHubAppConfig:
    app_id: str
    installation_id: str
    private_key_path: str
    api_url: str = "https://api.github.com"


@dataclass(frozen=True)
class StorageConfig:
    backend: str = "sqlite"
    dsn_env: str = "RUNR_FLEET_DSN"
    leader_ttl_seconds: int = 60


@dataclass(frozen=True)
class LeaderLease:
    scope: str
    leader_id: str
    fence_token: int
    acquired_at: float
    expires_at: float


@dataclass(frozen=True)
class FleetConfig:
    version: int
    path: Path
    defaults: FleetDefaults
    providers: dict[str, ProviderConfig]
    members: tuple[MemberSpec, ...]
    github_app: GitHubAppConfig | None = None
    storage: StorageConfig = field(default_factory=StorageConfig)

    def member_by_name(self, name: str) -> MemberSpec:
        for member in self.members:
            if member.name == name:
                return member
        raise PermanentError(f"Unknown fleet member: {name!r}")

    def provider_config(self, name: str) -> ProviderConfig:
        return self.providers.get(name, ProviderConfig(name=name))


@dataclass(frozen=True)
class AccessHandle:
    ssh_target: str
    ssh_config_file: Path | None = None
    endpoint: str | None = None
    refreshed_at: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ProvisionResult:
    mode: str
    member: str
    provider: str
    detail: str
    images: tuple[str, ...] = ()
    caps: dict[str, Any] | None = None


@dataclass(frozen=True)
class StartResult:
    member: str
    provider: str
    state: str
    started_by_us: bool
    detail: str = ""
    expires_at: float | None = None


@dataclass(frozen=True)
class HealthReport:
    member: str
    provider: str
    healthy: bool
    state: str
    caps: dict[str, Any] | None = None
    active_containers: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    error: str | None = None
    expires_at: float | None = None


@dataclass(frozen=True)
class JobOutcome:
    status: JobStatus
    exit_code: int | None = None
    duration_seconds: float = 0.0
    detail: str = ""


@dataclass(frozen=True)
class StopResult:
    member: str
    provider: str
    was_running: bool
    state: str
    forced: bool = False
    detail: str = ""


@dataclass(frozen=True)
class QuotaSnapshot:
    provider: str
    can_start: bool = True
    active_instances: int = 0
    max_active_instances: int | None = None
    starts_remaining_minute: int | None = None
    starts_remaining_hour: int | None = None
    starts_remaining_day: int | None = None
    balance_usd: float | None = None
    hourly_usd: float | None = None
    blocked_reason: str | None = None
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class NativeReport:
    member: str
    provider: str
    healthy: bool
    repos: tuple[str, ...] = ()
    queued_jobs: tuple[dict[str, Any], ...] = ()
    running_jobs: tuple[dict[str, Any], ...] = ()
    warnings: tuple[str, ...] = ()
