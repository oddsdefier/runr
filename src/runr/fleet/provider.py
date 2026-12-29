"""Deep Provider interface, retry helper, and shared SSH+Docker execution primitives."""

from __future__ import annotations

import random
import re
import shlex
import subprocess
import time
from abc import ABC
from collections.abc import Callable
from typing import Any

from runr import ssh, worker
from runr.fleet.models import (
    AccessHandle,
    AuthError,
    FleetError,
    HealthReport,
    JobOutcome,
    JobStatus,
    MemberMode,
    MemberSpec,
    NativeReport,
    PermanentError,
    ProviderConfig,
    ProvisionResult,
    QuotaSnapshot,
    RateLimitError,
    StartResult,
    StopResult,
    TransientError,
    redact,
)

CONTAINER_NAME_RE = worker.CONTAINER_NAME_RE


def retry_transient[T](
    fn: Callable[[], T],
    *,
    attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
    jitter: Callable[[float, float], float] = random.uniform,
) -> T:
    """Retry temporary failures. Let the scheduler handle provider cooldowns."""
    last_error: Exception | None = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            return fn()
        except FleetError as err:
            last_error = err
            if (
                isinstance(err, RateLimitError)
                or not err.retryable
                or attempt >= attempts
            ):
                raise
            delay = (
                err.retry_after
                if err.retry_after is not None
                else min(max_delay, base_delay * (2 ** (attempt - 1)))
            )
            delay = min(
                max_delay, max(0.0, delay + jitter(0.0, min(1.0, delay * 0.25)))
            )
            sleep(delay)
    assert last_error is not None
    raise last_error


def classify_ssh_failure(
    error: subprocess.SubprocessError,
) -> FleetError:
    if isinstance(error, subprocess.TimeoutExpired):
        return TransientError(f"SSH command timed out after {error.timeout}s")
    if isinstance(error, subprocess.CalledProcessError):
        stderr = redact(str(error.stderr or ""), max_len=240)
        lower = stderr.lower()
        if any(
            marker in lower
            for marker in (
                "permission denied",
                "publickey",
                "authentication failed",
                "too many authentication failures",
                "unprotected private key",
                "bad permissions",
            )
        ):
            return AuthError(
                f"SSH authentication failed: {stderr or 'permission denied'}"
            )
        if any(
            marker in lower
            for marker in (
                "host key verification failed",
                "remote host identification has changed",
                "no hostkey alg",
            )
        ):
            return AuthError(f"SSH host key verification failed: {stderr}")
        if any(
            marker in lower
            for marker in (
                "bad configuration option",
                "garbage at end of line",
                "can't open user config file",
                "no such identity",
            )
        ):
            return PermanentError(f"SSH configuration error: {stderr}")
        if error.returncode == 255:
            return TransientError(
                f"SSH transport lost (exit 255): {stderr or 'connection closed'}"
            )
        return PermanentError(
            f"Remote command failed (exit {error.returncode}): {stderr or 'no stderr'}"
        )
    return TransientError(f"SSH subprocess error: {error}")


_RETRY_AFTER_RE = re.compile(r"retry[- ]after\s*[:=]\s*(\d+(?:\.\d+)?)", re.IGNORECASE)


def classify_github_error(error: Exception) -> FleetError:
    """Classify GitHub CLI/API failures into auth, rate-limit, transient, or permanent."""
    if isinstance(error, FleetError):
        return error
    if isinstance(error, (subprocess.TimeoutExpired, TimeoutError)):
        return TransientError(f"GitHub API timed out: {error}")
    if isinstance(error, FileNotFoundError):
        return PermanentError("GitHub CLI ('gh') not found on PATH")
    if isinstance(error, OSError):
        return TransientError(f"GitHub API transport error: {error}")
    if isinstance(error, subprocess.CalledProcessError):
        detail = redact(str(error.stderr or error.output or error).strip(), max_len=240)
        lower = detail.lower()
        retry_match = _RETRY_AFTER_RE.search(detail)
        retry_after = float(retry_match.group(1)) if retry_match else None
        if any(
            marker in lower
            for marker in (
                "http 429",
                "rate limit",
                "secondary rate limit",
                "abuse detection",
            )
        ):
            return RateLimitError(
                f"GitHub rate limit: {detail}",
                retry_after=retry_after if retry_after is not None else 60.0,
            )
        if any(
            marker in lower
            for marker in (
                "http 401",
                "bad credentials",
                "not logged into",
                "gh auth login",
                "requires authentication",
                "saml",
                "resource not accessible",
                "http 403",
            )
        ):
            return AuthError(f"GitHub auth error: {detail}")
        if any(
            marker in lower
            for marker in ("http 404", "not found", "http 422", "unprocessable")
        ):
            return PermanentError(f"GitHub resource error: {detail}")
        return TransientError(f"GitHub temporary error: {detail}")
    return PermanentError(str(error))


def ssh_cmd_for_access(access: AccessHandle) -> list[str]:
    return ssh.ssh_command(access.ssh_target, config_file=access.ssh_config_file)


def list_managed_containers(
    access: AccessHandle,
    *,
    member_name: str | None = None,
    pools: tuple[str, ...] | list[str] | None = None,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> tuple[str, ...]:
    cmd = [
        *ssh_cmd_for_access(access),
        'docker ps --filter label=runr.managed=1 --format \'{{.Names}}|{{.Label "runr.member"}}|{{.Label "runr.pool"}}|{{.Label "runr.repo"}}\'',
    ]
    try:
        res = command(
            cmd,
            text=True,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
        )
    except subprocess.SubprocessError as err:
        raise classify_ssh_failure(err) from None
    allowed_pools: set[str] | None = None
    if pools is not None and "*" not in pools:
        allowed_pools = {p.lower() for p in pools}
    names = []
    for raw_line in (res.stdout or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split("|") if "|" in line else line.split("\t")
        name = parts[0].strip()
        if not CONTAINER_NAME_RE.fullmatch(name):
            continue
        c_member = parts[1].strip() if len(parts) > 1 else ""
        c_pool = parts[2].strip().lower() if len(parts) > 2 else ""
        if c_member and member_name is not None and c_member != member_name:
            continue
        c_repo = parts[3].strip().lower() if len(parts) > 3 else ""
        if (
            (c_pool or c_repo)
            and allowed_pools is not None
            and not allowed_pools.intersection((c_pool, c_repo))
        ):
            continue
        names.append(name)
    return tuple(sorted(names))


def kill_managed_container(
    access: AccessHandle,
    container_name: str,
    *,
    work_dir: str | None = None,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> bool:
    if not CONTAINER_NAME_RE.fullmatch(container_name):
        raise PermanentError(
            f"Refusing to kill non-managed container: {container_name!r}"
        )
    quoted_name = shlex.quote(container_name)
    if work_dir is None:
        script = (
            f"ids=$(docker ps -aq --filter label=runr.managed=1 --filter name=^/{quoted_name}$) "
            '&& { [ -z "$ids" ] || docker rm -f "$ids"; }'
        )
        timeout = 20
    else:
        clean_dir = worker.validate_work_dir(work_dir)
        prefix = f"{clean_dir}/{container_name}-"
        quoted_prefix = shlex.quote(prefix)
        script = (
            f"ids=$(docker ps -aq --filter label=runr.managed=1 --filter name=^/{quoted_name}$) || exit 1; "
            'img=""; '
            'if [ -n "$ids" ]; then '
            "img=$(docker inspect --format '{{.Config.Image}}' $ids 2>/dev/null | head -n1); "
            'docker rm -f "$ids" || exit 1; '
            "fi; "
            f"for d in {quoted_prefix}*; do "
            '[ -L "$d" ] && continue; [ -d "$d" ] || continue; '
            'rm -rf -- "$d" 2>/dev/null || true; '
            'if [ -d "$d" ]; then '
            "if [ -z \"$img\" ]; then img=$(docker images --format '{{.Repository}}:{{.Tag}}' 'runr-*' | head -n1); fi; "
            'if [ -n "$img" ]; then '
            'garg=""; [ "$(id -u)" -ne 0 ] && [ "$(id -g)" -ne 0 ] && garg="--group-add $(id -g)"; '
            'mounts=""; targets=""; '
            "for sub in work cache tmp; do "
            '[ -d "$d/$sub" ] && [ ! -L "$d/$sub" ] && mounts="$mounts -v $d/$sub:/cleanup/$sub" && targets="$targets /cleanup/$sub"; '
            "done; "
            'if [ -n "$mounts" ]; then '
            "docker run --rm --network=none --cap-drop=ALL --security-opt=no-new-privileges --pids-limit=128 --user=runner $garg $mounts "
            '--entrypoint=/bin/sh "$img" -ec '
            '\'chmod -R u+w "$@" 2>/dev/null || true; for t in "$@"; do rm -rf "$t"/* "$t"/.[!.]* "$t"/..?*; done\' -- $targets >/dev/null 2>&1 || true; '
            "fi; "
            "fi; "
            'rm -rf -- "$d" || exit 1; '
            "fi; "
            "done"
        )
        timeout = 60
    cmd = [*ssh_cmd_for_access(access), script]
    try:
        command(
            cmd,
            text=True,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
        return True
    except (OSError, subprocess.SubprocessError):
        return False


def execute_ssh_docker_job(
    access: AccessHandle,
    pool: dict[str, Any],
    jit: str,
    *,
    container_name: str,
    timeout: int,
    work_dir: str | None = None,
    member_name: str | None = None,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> JobOutcome:
    if not CONTAINER_NAME_RE.fullmatch(container_name):
        raise PermanentError(f"Invalid managed container name: {container_name!r}")
    started = time.monotonic()
    cmd = ssh_cmd_for_access(access)
    try:
        ssh.run_worker_job(
            cmd,
            pool,
            jit,
            command,
            container_name=container_name,
            timeout=timeout,
            work_dir=work_dir,
            member_name=member_name,
            stream_to_stderr=True,
        )
        return JobOutcome(
            status=JobStatus.COMPLETED,
            exit_code=0,
            duration_seconds=round(time.monotonic() - started, 3),
        )
    except subprocess.TimeoutExpired:
        return JobOutcome(
            status=JobStatus.TIMEOUT,
            exit_code=None,
            duration_seconds=round(time.monotonic() - started, 3),
            detail=f"Job exceeded max_job_seconds ({timeout}s)",
        )
    except subprocess.CalledProcessError as err:
        elapsed = round(time.monotonic() - started, 3)
        stderr = redact(str(err.stderr or ""), max_len=240)
        if err.returncode == 124:
            return JobOutcome(
                status=JobStatus.TIMEOUT,
                exit_code=124,
                duration_seconds=elapsed,
                detail=f"Job exceeded max_job_seconds ({timeout}s)",
            )
        if err.returncode == 255 or err.returncode < 0:
            return JobOutcome(
                status=JobStatus.TRANSPORT_LOST,
                exit_code=err.returncode,
                duration_seconds=elapsed,
                detail=stderr or f"SSH connection dropped (exit {err.returncode})",
            )
        return JobOutcome(
            status=JobStatus.FAILED,
            exit_code=err.returncode,
            duration_seconds=elapsed,
            detail=stderr or f"Worker exited with status {err.returncode}",
        )
    except OSError as err:
        return JobOutcome(
            status=JobStatus.TRANSPORT_LOST,
            exit_code=None,
            duration_seconds=round(time.monotonic() - started, 3),
            detail=redact(str(err), max_len=240),
        )


class Provider(ABC):
    """Minimal common base for queue observers and managed worker providers."""

    name: str
    mode: MemberMode

    def __init__(self, config: ProviderConfig | None = None) -> None:
        self.config = config or ProviderConfig(name=getattr(self, "name", "unknown"))


class NativeProvider(Provider):
    """Read-only queue observer for native CI providers (QueueSource)."""

    def inspect_native(self, member: MemberSpec, repos: list[str]) -> NativeReport:
        raise PermanentError(
            f"Provider {self.name!r} ({self.mode.value}) does not support inspect_native()"
        )


class ManagedProvider(Provider):
    """Lifecycle and power controller for managed worker hosts (WorkerProvider)."""

    def start(
        self, member: MemberSpec, *, before_start: Callable[[], None]
    ) -> StartResult:
        raise PermanentError(
            f"Provider {self.name!r} ({self.mode.value}) does not support start()"
        )

    def refresh_access(self, member: MemberSpec) -> AccessHandle:
        raise PermanentError(
            f"Provider {self.name!r} ({self.mode.value}) does not support refresh_access()"
        )

    def health(
        self,
        member: MemberSpec,
        access: AccessHandle | None = None,
        pools: list[dict[str, Any]] = (),
    ) -> HealthReport:
        raise PermanentError(
            f"Provider {self.name!r} ({self.mode.value}) does not support health()"
        )

    def stop(self, member: MemberSpec, *, force: bool = False) -> StopResult:
        raise PermanentError(
            f"Provider {self.name!r} ({self.mode.value}) does not support stop()"
        )

    def quota(self, member: MemberSpec) -> QuotaSnapshot:
        return QuotaSnapshot(provider=self.name)

    def remaining_lifetime(
        self,
        member: MemberSpec,
        *,
        started_at: float | None = None,
        expires_at: float | None = None,
        owned: bool = False,
    ) -> float | None:
        return None

    def required_lifetime(self, member: MemberSpec, job_timeout: int) -> float | None:
        return None


class DockerProvider(ManagedProvider):
    """Prepare a dedicated SSH host and run one disposable Docker worker."""

    def _probe_docker_health(
        self,
        member: MemberSpec,
        access: AccessHandle,
        pools: list[dict[str, Any]],
        *,
        state: str = "running",
        warnings: tuple[str, ...] = (),
        expires_at: float | None = None,
    ) -> HealthReport:
        work_dir = member.settings.get("work_dir")
        try:
            caps = ssh.check_host(
                ssh_cmd_for_access(access),
                list(pools),
                self._command,
                work_dir=work_dir,
            )
        except (ValueError, subprocess.SubprocessError) as err:
            classified = (
                classify_ssh_failure(err)
                if isinstance(err, subprocess.SubprocessError)
                else PermanentError(str(err))
            )
            return HealthReport(
                member=member.name,
                provider=self.name,
                healthy=False,
                state=state,
                warnings=warnings,
                error=str(classified),
                expires_at=expires_at,
            )
        if (
            member.settings.get("require_firewall", True)
            and caps.get("ci_guard") is not True
        ):
            return HealthReport(
                member=member.name,
                provider=self.name,
                healthy=False,
                state=state,
                caps=caps,
                warnings=warnings,
                error="Host ci_guard firewall rules are missing or inactive. Run 'runr fleet setup --apply'.",
                expires_at=expires_at,
            )
        containers = list_managed_containers(
            access,
            member_name=member.name,
            pools=member.pools,
            command=self._command,
        )
        return HealthReport(
            member=member.name,
            provider=self.name,
            healthy=True,
            state=state,
            caps=caps,
            active_containers=containers,
            warnings=warnings,
            expires_at=expires_at,
        )

    def provision(self, member, pools, *, apply=False):
        if not apply:
            images = tuple(
                ssh.setup(member.target, pools=pools, apply=False, ssh_cmd=[])["images"]
            )
            return ProvisionResult(
                mode="preview",
                member=member.name,
                provider=self.name,
                detail=f"Prepare {member.target} with Docker and ci_guard",
                images=images,
            )
        try:
            cmd = ssh_cmd_for_access(self.refresh_access(member))
            applied = ssh.setup(
                member.target,
                pools=pools,
                apply=True,
                command=self._command,
                ssh_cmd=cmd,
                work_dir=member.settings.get("work_dir"),
            )
        except subprocess.SubprocessError as err:
            raise classify_ssh_failure(err) from None
        return ProvisionResult(
            mode="applied",
            member=member.name,
            provider=self.name,
            detail=f"Prepared {member.target}",
            images=tuple(applied["images"]),
            caps=applied["caps"],
        )

    def execute_job(
        self,
        member: MemberSpec,
        access: AccessHandle,
        pool: dict[str, Any],
        jit: str,
        *,
        container_name: str,
        timeout: int,
    ) -> JobOutcome:
        return execute_ssh_docker_job(
            access,
            pool,
            jit,
            container_name=container_name,
            timeout=timeout,
            work_dir=member.settings.get("work_dir"),
            member_name=member.name,
            command=self._command,
        )

    def cancel_job(
        self, member: MemberSpec, access: AccessHandle, container_name: str
    ) -> bool:
        return kill_managed_container(
            access,
            container_name,
            work_dir=member.settings.get("work_dir"),
            command=self._command,
        )
