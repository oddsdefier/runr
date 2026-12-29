"""Generic orchestrated SSH host provider (Instabox, bare-metal, cloud VMs with lifecycle hooks)."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr import ssh
from runr.fleet.models import (
    AccessHandle,
    AuthError,
    HealthReport,
    MemberMode,
    MemberSpec,
    PermanentError,
    ProviderConfig,
    StartResult,
    StopResult,
    TransientError,
    redact,
)
from runr.fleet.provider import (
    DockerProvider,
    classify_ssh_failure,
    ssh_cmd_for_access,
)

_STATE_ALIASES = {
    "running": "running",
    "ready": "running",
    "idle": "running",
    "online": "running",
    "up": "running",
    "stopped": "stopped",
    "off": "stopped",
    "halted": "stopped",
    "down": "stopped",
    "starting": "starting",
    "stopping": "stopping",
    "pending": "pending",
}


def _parse_hook_output(stdout: str) -> tuple[str | None, bool | None]:
    raw = (stdout or "").strip()
    if not raw:
        return None, None
    payload: dict[str, Any] | None = None
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            payload = parsed
    except json.JSONDecodeError:
        for line in reversed(raw.splitlines()):
            line = line.strip()
            if line.startswith("{"):
                try:
                    candidate = json.loads(line)
                    if isinstance(candidate, dict):
                        payload = candidate
                        break
                except json.JSONDecodeError:
                    pass
    if payload is not None:
        raw_state = payload.get("state")
        state = (
            _STATE_ALIASES.get(str(raw_state).strip().lower())
            if raw_state is not None
            else None
        )
        changed: bool | None = None
        if isinstance(payload.get("changed"), bool):
            changed = payload["changed"]
        elif isinstance(payload.get("started"), bool):
            changed = payload["started"]
        elif isinstance(payload.get("already_running"), bool):
            changed = not payload["already_running"]
        return state, changed
    token = raw.splitlines()[-1].strip().lower()
    return _STATE_ALIASES.get(token), None


class SshProvider(DockerProvider):
    """Dedicated Linux host reachable over verified SSH, with optional power hooks."""

    name = "ssh"
    mode = MemberMode.ORCHESTRATED

    def __init__(
        self,
        config: ProviderConfig | None = None,
        *,
        command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(config)
        self._command = command
        self._clock = clock

    def _access(self, member: MemberSpec) -> AccessHandle:
        target = str(member.settings["target"])
        ssh.validate_target(target)
        cfg = member.settings.get("config_file")
        cfg_path = Path(cfg).expanduser() if cfg else None
        return AccessHandle(
            ssh_target=target,
            ssh_config_file=cfg_path,
            endpoint=target,
            refreshed_at=self._clock(),
        )

    def _power_state(self, member: MemberSpec) -> str | None:
        status_cmd = member.settings.get("status_cmd")
        if not status_cmd:
            return None
        try:
            res = self._command(
                list(status_cmd),
                text=True,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=30,
            )
        except subprocess.TimeoutExpired:
            raise TransientError(f"status_cmd timed out for {member.name}") from None
        except subprocess.CalledProcessError as err:
            raise TransientError(
                f"status_cmd failed for {member.name}: {redact(str(err.stderr or ''), max_len=200)}"
            ) from None
        except OSError as err:
            raise PermanentError(
                f"Invalid status_cmd for {member.name}: {err}"
            ) from None
        state, _ = _parse_hook_output(res.stdout or "")
        if state is None:
            raise PermanentError(
                f"Unexpected status_cmd output for {member.name}: {redact(str(res.stdout or ''), max_len=120)}"
            )
        return state

    def _probe_reachable(self, access: AccessHandle) -> bool:
        try:
            self._command(
                [*ssh_cmd_for_access(access), "true"],
                text=True,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=15,
            )
            return True
        except subprocess.SubprocessError as err:
            classified = classify_ssh_failure(err)
            if isinstance(classified, (AuthError, PermanentError)):
                raise classified from None
            return False
        except OSError as err:
            raise PermanentError(f"SSH client error: {err}") from None

    def start(
        self, member: MemberSpec, *, before_start: Callable[[], None]
    ) -> StartResult:
        access = self._access(member)
        start_cmd = member.settings.get("start_cmd")
        power = self._power_state(member)
        if power == "running":
            return StartResult(
                member=member.name,
                provider=self.name,
                state="running",
                started_by_us=False,
                detail=f"SSH host {member.name} already running (status_cmd)",
            )
        if power not in (None, "stopped"):
            raise TransientError(f"SSH host {member.name} is in state {power!r}")
        if power is None and self._probe_reachable(access):
            return StartResult(
                member=member.name,
                provider=self.name,
                state="running",
                started_by_us=False,
                detail=f"SSH host {access.ssh_target} already reachable",
            )
        if not start_cmd:
            raise TransientError(
                f"SSH host {access.ssh_target} is unreachable and has no start_cmd"
            )
        before_start()
        try:
            res = self._command(
                list(start_cmd),
                text=True,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=180,
            )
        except subprocess.TimeoutExpired:
            raise TransientError(f"start_cmd timed out for {member.name}") from None
        except subprocess.CalledProcessError as err:
            raise TransientError(
                f"start_cmd failed for {member.name}: {redact(str(err.stderr or ''), max_len=200)}"
            ) from None
        except OSError as err:
            raise PermanentError(
                f"Invalid start_cmd for {member.name}: {err}"
            ) from None

        state, changed = _parse_hook_output(res.stdout or "")
        started_by_us = True if changed is None else changed
        return StartResult(
            member=member.name,
            provider=self.name,
            state=state or "running",
            started_by_us=started_by_us,
            detail=(
                f"Started {member.name} via start_cmd"
                if started_by_us
                else f"Host {member.name} already running (start_cmd)"
            ),
        )

    def refresh_access(self, member: MemberSpec) -> AccessHandle:
        access = self._access(member)
        try:
            self._command(
                [*ssh_cmd_for_access(access), "true"],
                text=True,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=15,
            )
        except subprocess.SubprocessError as err:
            raise classify_ssh_failure(err) from None
        except OSError as err:
            raise TransientError(f"SSH client error for {member.name}: {err}") from None
        return access

    def health(
        self,
        member: MemberSpec,
        access: AccessHandle | None = None,
        pools: list[dict[str, Any]] = (),
    ) -> HealthReport:
        if access is None and member.settings.get("status_cmd"):
            try:
                power = self._power_state(member)
            except Exception as err:
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=False,
                    state="error",
                    error=redact(str(err), max_len=240),
                )
            if power == "stopped":
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=True,
                    state="stopped",
                )
            if power != "running":
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=False,
                    state=power or "unknown",
                    error=f"state={power}",
                )
        handle = access or self._access(member)
        report = self._probe_docker_health(member, handle, list(pools))
        if not report.healthy and report.caps is None:
            return HealthReport(
                member=report.member,
                provider=report.provider,
                healthy=False,
                state="unreachable",
                error=report.error,
            )
        return report

    def stop(self, member: MemberSpec, *, force: bool = False) -> StopResult:
        stop_cmd = member.settings.get("stop_cmd")
        if not stop_cmd:
            return StopResult(
                member=member.name,
                provider=self.name,
                was_running=False,
                state="always_on",
                detail="No stop_cmd configured; host stays running",
            )
        try:
            self._command(
                list(stop_cmd),
                text=True,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=120,
            )
        except subprocess.TimeoutExpired:
            raise TransientError(f"stop_cmd timed out for {member.name}") from None
        except subprocess.CalledProcessError as err:
            raise TransientError(
                f"stop_cmd failed for {member.name}: {redact(str(err.stderr or ''), max_len=200)}"
            ) from None
        except OSError as err:
            raise PermanentError(f"Invalid stop_cmd for {member.name}: {err}") from None
        return StopResult(
            member=member.name,
            provider=self.name,
            was_running=True,
            state="stopped",
            forced=force,
            detail=f"Stopped {member.name} via stop_cmd",
        )
