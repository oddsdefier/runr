"""Boat.dev orchestrated sandbox provider."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import ssl
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr import ssh
from runr.fleet.models import (
    AccessHandle,
    AuthError,
    CapacityError,
    HealthReport,
    MemberMode,
    MemberSpec,
    PermanentError,
    ProviderConfig,
    QuotaSnapshot,
    RateLimitError,
    StartResult,
    StopResult,
    TransientError,
    redact,
)
from runr.fleet.provider import DockerProvider
from runr.fleet.state import fleet_state_dir

DEFAULT_BOAT_API_URL = "https://boat.dev"
MAX_BOAT_CONFIG_BYTES = 65536


def _default_boat_config() -> Path:
    return Path.home() / ".config/ascii/boat/config.json"


MAX_PUBKEY_BYTES = 16384
MAX_API_RESPONSE_BYTES = 262144
HOST_KEY_RE = re.compile(
    r"^(ssh-ed25519|ecdsa-sha2-nistp(?:256|384|521)|ssh-rsa) [A-Za-z0-9+/=]{16,}(?: [^\r\n\x00]{1,120})?$"
)
RUNNING_STATES = frozenset({"running", "ready", "idle"})
TRANSITION_STATES = frozenset(
    {
        "stopping",
        "pending",
        "init",
        "provisioning",
        "provisioned",
        "cloning",
        "resuming",
    }
)


class _RejectRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise PermanentError("Refusing redirect from Boat API")


def _http_post_json(
    url: str,
    payload: dict[str, Any],
    token: str,
    *,
    timeout: int = 20,
) -> dict[str, Any]:
    if urllib.parse.urlparse(url).scheme != "https":
        raise PermanentError("Boat API URL must use HTTPS")
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "runr-fleet",
        },
    )
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    opener = urllib.request.build_opener(
        _RejectRedirects, urllib.request.HTTPSHandler(context=ctx)
    )
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read(MAX_API_RESPONSE_BYTES + 1)
    except urllib.error.HTTPError as err:
        detail = ""
        try:
            detail = redact(
                err.read(4096).decode("utf-8", errors="replace"), max_len=200
            )
        except OSError:
            detail = ""
        if err.code in (401, 403):
            raise AuthError(
                f"Boat API rejected credentials (HTTP {err.code}): {detail}"
            ) from None
        if err.code == 429:
            retry_after = 30.0
            header = err.headers.get("Retry-After") if err.headers else None
            if header and header.isdigit():
                retry_after = float(header)
            raise RateLimitError(
                f"Boat API rate-limited (HTTP 429): {detail}",
                retry_after=retry_after,
            ) from None
        if err.code >= 500:
            raise TransientError(
                f"Boat API server error (HTTP {err.code}): {detail}"
            ) from None
        raise PermanentError(
            f"Boat API request failed (HTTP {err.code}): {detail}"
        ) from None
    except urllib.error.URLError as err:
        raise TransientError(f"Boat API connection failed: {err.reason}") from None
    except TimeoutError:
        raise TransientError("Boat API request timed out") from None

    if len(raw) > MAX_API_RESPONSE_BYTES:
        raise PermanentError("Boat API response exceeded safety limit")
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as err:
        raise PermanentError(f"Boat API returned invalid JSON: {err}") from None
    if not isinstance(parsed, dict):
        raise PermanentError("Boat API response must be a JSON object")
    return parsed


def _parse_ssh_endpoint(
    endpoint: str | None, machine_ip: str | None
) -> tuple[str, int]:
    if isinstance(endpoint, str) and endpoint.strip():
        raw = endpoint.strip()
        if "://" in raw:
            parsed = urllib.parse.urlparse(raw)
            host = parsed.hostname or ""
            port = parsed.port or 22
        elif raw.startswith("["):
            match = re.fullmatch(r"\[([^\]]+)\]:(\d+)", raw)
            if not match:
                raise PermanentError(f"Invalid Boat SSH endpoint: {raw!r}")
            host, port = match.group(1), int(match.group(2))
        else:
            host, sep, port_str = raw.rpartition(":")
            if not sep or not port_str.isdigit():
                raise PermanentError(f"Invalid Boat SSH endpoint: {raw!r}")
            port = int(port_str)
    elif isinstance(machine_ip, str) and machine_ip.strip():
        host, port = machine_ip.strip(), 22
    else:
        raise TransientError("Boat SSH endpoint is not ready yet")

    try:
        ssh.validate_target(host)
    except ValueError as err:
        raise PermanentError(
            f"Boat returned disallowed SSH host {host!r}: {err}"
        ) from None
    if not (1 <= port <= 65535):
        raise PermanentError(f"Boat returned invalid SSH port: {port}")
    return host, port


def _parse_iso_timestamp(value: Any) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        cleaned = value.replace("Z", "+00:00")
        return dt.datetime.fromisoformat(cleaned).timestamp()
    except ValueError:
        return None


def _atomic_write_private(path: Path, content: str) -> None:
    parent = path.parent
    for candidate in (parent.parent, parent):
        if candidate.is_symlink():
            raise PermanentError(f"Refusing symlinked SSH directory: {candidate}")
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    parent.chmod(0o700)
    if path.is_symlink():
        raise PermanentError(f"Refusing symlinked SSH file: {path}")
    fd, tmp_name = tempfile.mkstemp(prefix=".boat.", dir=parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def _classify_boat_cli_error(stdout: str, stderr: str, returncode: int) -> Exception:
    combined = (stdout or "").strip() or (stderr or "").strip()
    payload: dict[str, Any] | None = None
    for line in reversed(combined.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                candidate = json.loads(line)
                if isinstance(candidate, dict):
                    payload = candidate
                    break
            except json.JSONDecodeError:
                pass
    code = str((payload or {}).get("code") or "").lower()
    message = str(
        (payload or {}).get("error") or combined or f"boat exited {returncode}"
    )
    status = (payload or {}).get("status")
    lower = message.lower()
    if (
        status in (401, 403)
        or "forbidden" in code
        or "unauthorized" in code
        or "not signed in" in lower
    ):
        return AuthError(f"Boat auth error ({code or status or returncode}): {message}")
    if (
        status == 429
        or "rate_limit" in code
        or "start_limit" in code
        or "too many" in lower
    ):
        return RateLimitError(
            f"Boat rate limit ({code or 429}): {message}", retry_after=30.0
        )
    if (
        "no_ready_machine" in code
        or "limit" in code
        or "maxactive" in lower
        or "quota" in lower
    ):
        return CapacityError(f"Boat capacity limit ({code or returncode}): {message}")
    if (
        (isinstance(status, int) and status >= 500)
        or "timeout" in lower
        or "connection" in lower
    ):
        return TransientError(
            f"Boat transient error ({code or status or returncode}): {message}"
        )
    return PermanentError(f"Boat command failed ({code or returncode}): {message}")


def _run_boat_json(
    args: list[str],
    *,
    org: str | None = None,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
    timeout: int = 120,
) -> dict[str, Any]:
    cmd = ["boat", "--json", "--no-update", "--api-url", DEFAULT_BOAT_API_URL]
    if org:
        cmd.extend(["--org", org])
    cmd.extend(args)
    try:
        res = command(
            cmd,
            text=True,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
    except FileNotFoundError:
        raise PermanentError(
            "Boat CLI ('boat') not found on PATH. Install it before using Boat members."
        ) from None
    except subprocess.TimeoutExpired:
        raise TransientError(
            f"Boat CLI timed out after {timeout}s: {' '.join(args)}"
        ) from None
    except OSError as err:
        raise TransientError(f"Failed to invoke boat CLI: {err}") from None

    if res.returncode != 0:
        raise _classify_boat_cli_error(
            res.stdout or "", res.stderr or "", res.returncode
        )

    raw = (res.stdout or "").strip()
    if not raw:
        return {}
    # Boat may emit JSONL progress frames; take the last complete JSON object.
    last_obj: dict[str, Any] | None = None
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        for line in raw.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                item = json.loads(line)
                if isinstance(item, dict):
                    last_obj = item
            except json.JSONDecodeError:
                continue
    if last_obj is not None:
        return last_obj
    raise PermanentError(
        f"Boat CLI returned unexpected non-JSON output for {' '.join(args)}"
    )


def _parse_boat_limits(data: dict[str, Any]) -> QuotaSnapshot:
    starts = data.get("starts") or {}
    minute_rem = (starts.get("minute") or {}).get("remaining")
    hour_rem = (starts.get("hour") or {}).get("remaining")
    day_rem = (starts.get("day") or {}).get("remaining")
    wallet_usd = (data.get("wallet") or {}).get("balanceDollars")
    pack_usd = data.get("packBalanceDollars")
    balance = pack_usd if isinstance(pack_usd, (int, float)) else wallet_usd
    hourly = (data.get("overagePrices") or {}).get("vmHourDollars")
    blocked = data.get("blockedReason") or data.get("startBlockedReason")
    can_start = bool(data.get("canStart", True)) and not blocked
    warnings: list[str] = []
    if data.get("startWindowFull"):
        warnings.append(f"Boat start window full: {data['startWindowFull']}")
    if isinstance(balance, (int, float)) and balance < 2.0:
        warnings.append(f"Low Boat credit balance: ${balance:.2f}")
    return QuotaSnapshot(
        provider="boat",
        can_start=can_start,
        active_instances=int(data.get("activeSandboxes", 0)),
        max_active_instances=(
            int(data["maxActiveSandboxes"])
            if isinstance(data.get("maxActiveSandboxes"), int)
            else None
        ),
        starts_remaining_minute=int(minute_rem)
        if isinstance(minute_rem, int)
        else None,
        starts_remaining_hour=int(hour_rem) if isinstance(hour_rem, int) else None,
        starts_remaining_day=int(day_rem) if isinstance(day_rem, int) else None,
        balance_usd=float(balance) if isinstance(balance, (int, float)) else None,
        hourly_usd=float(hourly) if isinstance(hourly, (int, float)) else None,
        blocked_reason=str(blocked) if blocked else None,
        warnings=tuple(warnings),
    )


class BoatProvider(DockerProvider):
    """Orchestrated Boat.dev sandbox runner lifecycle adapter."""

    name = "boat"
    mode = MemberMode.ORCHESTRATED

    def __init__(
        self,
        config: ProviderConfig | None = None,
        *,
        command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
        http_post: Callable[..., dict[str, Any]] = _http_post_json,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(config)
        self._command = command
        self._http_post = http_post
        self._sleep = sleep
        self._clock = clock
        self._quota_cache: dict[str | None, tuple[float, QuotaSnapshot]] = {}

    def _org(self, member: MemberSpec) -> str | None:
        return member.settings.get("org") or self.config.settings.get("org")

    def _resolve_token(self) -> str:
        env_keys = ["BOAT_API_KEY", "BOAT_TOKEN"]
        for env_key in env_keys:
            val = os.environ.get(env_key, "").strip()
            if val:
                return val

        cfg_path = _default_boat_config()
        if not cfg_path.exists():
            raise AuthError(
                f"Boat API credential not found in {', '.join(env_keys)} or {cfg_path}"
            )
        try:
            fd = os.open(cfg_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_size > MAX_BOAT_CONFIG_BYTES
                ):
                    raise AuthError(f"Invalid Boat config file: {cfg_path}")
                raw = stream.read(MAX_BOAT_CONFIG_BYTES + 1)
                if len(raw) > MAX_BOAT_CONFIG_BYTES:
                    raise AuthError(
                        f"Boat config file exceeds safety limit: {cfg_path}"
                    )
        except OSError as err:
            raise AuthError(f"Cannot read Boat config {cfg_path}: {err}") from None
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise AuthError(f"Corrupt Boat config JSON: {cfg_path}") from None
        token = str(data.get("token") or "").strip()
        if not token:
            raise AuthError(
                f"Boat config {cfg_path} has no active token. Run 'boat login' or set BOAT_API_KEY."
            )
        return token

    def _ssh_paths(self, member: MemberSpec) -> tuple[Path, Path, Path]:
        pubkey_raw = (
            member.settings.get("ssh_pubkey_path")
            or self.config.settings.get("ssh_pubkey_path")
            or "~/.ssh/id_ed25519.pub"
        )
        identity_raw = (
            member.settings.get("ssh_identity_path")
            or self.config.settings.get("ssh_identity_path")
            or "~/.ssh/id_ed25519"
        )
        return (
            Path(pubkey_raw).expanduser(),
            Path(identity_raw).expanduser(),
            fleet_state_dir() / "ssh",
        )

    def _info(
        self, member: MemberSpec, sandbox_id: str | None = None
    ) -> dict[str, Any]:
        sid = sandbox_id or member.target
        data = _run_boat_json(
            ["info", sid],
            org=self._org(member),
            command=self._command,
            timeout=30,
        )
        sandbox = data.get("sandbox") if isinstance(data.get("sandbox"), dict) else data
        state = str(sandbox.get("state") or "unknown").lower()
        sandbox["state"] = {"archived": "stopped", "archiving": "stopping"}.get(
            state, state
        )
        return sandbox

    def _extract_expires_at(
        self, info: dict[str, Any] | None, *, ttl_fallback: int | None = None
    ) -> float | None:
        if isinstance(info, dict):
            for key in ("expiresAt", "ttlExpiresAt", "expires_at"):
                ts = _parse_iso_timestamp(info.get(key))
                if ts is not None:
                    return ts
            started_ts = _parse_iso_timestamp(info.get("startedAt"))
            raw_ttl = info.get("ttlSeconds", info.get("ttl"))
            if (
                started_ts is not None
                and isinstance(raw_ttl, (int, float))
                and not isinstance(raw_ttl, bool)
                and raw_ttl > 0
            ):
                return started_ts + float(raw_ttl)
        if ttl_fallback is not None:
            return self._clock() + float(ttl_fallback)
        return None

    def remaining_lifetime(
        self,
        member: MemberSpec,
        *,
        started_at: float | None = None,
        expires_at: float | None = None,
        owned: bool = False,
    ) -> float | None:
        if expires_at is not None:
            return expires_at - self._clock()
        if owned and started_at is not None:
            return member.ttl_seconds - (self._clock() - started_at)
        return None

    def required_lifetime(self, member: MemberSpec, job_timeout: int) -> float | None:
        margin = min(60, max(10, member.ttl_seconds // 10))
        return float(
            min(job_timeout + margin, max(margin, member.ttl_seconds - margin))
        )

    def quota(self, member: MemberSpec) -> QuotaSnapshot:
        now = self._clock()
        org = self._org(member)
        cached = self._quota_cache.get(org)
        if cached is not None and (now - cached[0]) < 10.0:
            return cached[1]
        data = _run_boat_json(
            ["limits"],
            org=org,
            command=self._command,
            timeout=20,
        )
        snap = _parse_boat_limits(data)
        self._quota_cache[org] = (now, snap)
        return snap

    def start(
        self, member: MemberSpec, *, before_start: Callable[[], None]
    ) -> StartResult:
        sid = member.target
        info = self._info(member, sid)
        state = str(info.get("state") or "unknown").lower()
        health = str(info.get("health") or "ok").lower()

        if state in RUNNING_STATES and health == "ok":
            return StartResult(
                member=member.name,
                provider=self.name,
                state=state,
                started_by_us=False,
                detail=f"Sandbox {sid} already {state}",
                expires_at=self._extract_expires_at(info),
            )

        if state in TRANSITION_STATES:
            deadline = self._clock() + 60.0
            while state in TRANSITION_STATES and self._clock() < deadline:
                self._sleep(2.0)
                info = self._info(member, sid)
                state = str(info.get("state") or "unknown").lower()
            if state in RUNNING_STATES and info.get("health", "ok") == "ok":
                return StartResult(
                    member=member.name,
                    provider=self.name,
                    state=state,
                    started_by_us=False,
                    detail=f"Sandbox {sid} transitioned to {state}",
                    expires_at=self._extract_expires_at(info),
                )
            if state in TRANSITION_STATES:
                raise TransientError(
                    f"Sandbox {sid} remained in transitional state {state!r} after 60s"
                )

        if state != "stopped":
            raise PermanentError(
                f"Inspect sandbox {sid} before resume (state={state}, health={health})"
            )
        snap = self.quota(member)
        if not snap.can_start:
            raise CapacityError(
                f"Boat cannot start {sid}: {snap.blocked_reason or 'plan limit reached'}"
            )
        if (
            snap.max_active_instances is not None
            and snap.active_instances >= snap.max_active_instances
        ):
            raise CapacityError(
                f"Boat active sandbox cap reached ({snap.active_instances}/{snap.max_active_instances})"
            )
        if snap.starts_remaining_minute == 0:
            raise RateLimitError(
                "Boat per-minute start limit reached", retry_after=60.0
            )
        if snap.starts_remaining_hour == 0 or snap.starts_remaining_day == 0:
            raise RateLimitError(
                "Boat hourly/daily start quota exhausted", retry_after=300.0
            )

        ttl = member.ttl_seconds
        resume_args = ["resume", sid, "--ttl", str(ttl)]
        if member.settings.get("fail_fast") or self.config.settings.get("fail_fast"):
            resume_args.append("--fail-fast")
        before_start()
        self._quota_cache.pop(self._org(member), None)
        res = _run_boat_json(
            resume_args,
            org=self._org(member),
            command=self._command,
            timeout=180,
        )
        res_info = res.get("sandbox") if isinstance(res.get("sandbox"), dict) else res
        return StartResult(
            member=member.name,
            provider=self.name,
            state="running",
            started_by_us=True,
            detail=f"Resumed sandbox {sid} with TTL {ttl}s",
            expires_at=self._extract_expires_at(res_info, ttl_fallback=ttl),
        )

    def cached_access(self, member: MemberSpec) -> AccessHandle | None:
        """Return existing Boat SSH access files without uploading keys or writing disk."""
        sid = member.target
        _, _, ssh_dir = self._ssh_paths(member)
        known_hosts = ssh_dir / f"{sid}.known_hosts"
        conf_path = ssh_dir / f"{sid}.conf"
        for candidate in (ssh_dir.parent, ssh_dir, known_hosts, conf_path):
            if candidate.is_symlink():
                return None
        if not (conf_path.is_file() and known_hosts.is_file()):
            return None
        return AccessHandle(
            ssh_target=sid,
            ssh_config_file=conf_path,
            metadata={"sandbox_id": sid, "known_hosts": str(known_hosts)},
        )

    def refresh_access(self, member: MemberSpec) -> AccessHandle:
        sid = member.target
        token = self._resolve_token()
        pubkey_path, identity_path, ssh_dir = self._ssh_paths(member)
        if not pubkey_path.is_file() or pubkey_path.is_symlink():
            raise AuthError(f"SSH public key not found or invalid: {pubkey_path}")
        pubkey = pubkey_path.read_text(encoding="utf-8").strip()
        if len(pubkey) > MAX_PUBKEY_BYTES or not HOST_KEY_RE.fullmatch(pubkey):
            raise AuthError(
                f"SSH public key must be a single valid key line: {pubkey_path}"
            )

        url = f"{DEFAULT_BOAT_API_URL}/api/v1/sandboxes/{sid}/sshkey"
        resp = self._http_post(url, {"key": pubkey}, token, timeout=20)
        host, port = _parse_ssh_endpoint(resp.get("sshEndpoint"), resp.get("machineIp"))
        host_key = str(resp.get("hostKey") or "").strip()
        if not HOST_KEY_RE.fullmatch(host_key):
            raise PermanentError(f"Boat returned invalid SSH host key for {sid}")

        known_hosts = ssh_dir / f"{sid}.known_hosts"
        conf_path = ssh_dir / f"{sid}.conf"
        for path_val, label in (
            (identity_path, "ssh_identity_path"),
            (known_hosts, "known_hosts"),
        ):
            raw_path = str(path_val)
            if any(ch in raw_path for ch in ("\n", "\r", '"', "\x00")):
                raise PermanentError(f"Invalid characters in {label}: {raw_path!r}")

        _atomic_write_private(known_hosts, f"{sid} {host_key}\n")
        conf_body = (
            f"Host {sid}\n"
            f"  HostName {host}\n"
            f"  Port {port}\n"
            f"  User user\n"
            f'  IdentityFile "{identity_path}"\n'
            f"  IdentitiesOnly yes\n"
            f"  HostKeyAlias {sid}\n"
            f'  UserKnownHostsFile "{known_hosts}"\n'
            f"  StrictHostKeyChecking yes\n"
        )
        _atomic_write_private(conf_path, conf_body)
        return AccessHandle(
            ssh_target=sid,
            ssh_config_file=conf_path,
            endpoint=f"{host}:{port}",
            refreshed_at=self._clock(),
            metadata={"sandbox_id": sid, "known_hosts": str(known_hosts)},
        )

    def health(
        self,
        member: MemberSpec,
        access: AccessHandle | None = None,
        pools: list[dict[str, Any]] = (),
    ) -> HealthReport:
        sid = member.target
        info = self._info(member, sid)
        state = str(info.get("state") or "unknown").lower()
        boat_health = str(info.get("health") or "unknown").lower()
        warnings: list[str] = []

        warn_days = int(member.settings.get("snapshot_warn_days", 10))
        if state == "stopped":
            stopped_ts = _parse_iso_timestamp(info.get("stoppedAt"))
            if stopped_ts is not None:
                age_days = (self._clock() - stopped_ts) / 86400.0
                if age_days >= warn_days:
                    warnings.append(
                        f"Snapshot for {sid} is {age_days:.1f}d old. "
                        "Check retention and back up any required data."
                    )
            return HealthReport(
                member=member.name,
                provider=self.name,
                healthy=(
                    boat_health == "ok" and bool(info.get("snapshotAvailable", True))
                ),
                state=state,
                warnings=tuple(warnings),
                error=None
                if boat_health == "ok"
                else str(info.get("healthReason") or boat_health),
            )

        if state not in RUNNING_STATES or boat_health != "ok":
            return HealthReport(
                member=member.name,
                provider=self.name,
                healthy=False,
                state=state,
                warnings=tuple(warnings),
                error=str(
                    info.get("healthReason") or info.get("error") or f"state={state}"
                ),
            )

        expires_at = self._extract_expires_at(info)
        if access is None:
            return HealthReport(
                member=member.name,
                provider=self.name,
                healthy=True,
                state=state,
                warnings=tuple(warnings),
                expires_at=expires_at,
            )

        return self._probe_docker_health(
            member,
            access,
            list(pools),
            state=state,
            warnings=tuple(warnings),
            expires_at=expires_at,
        )

    def stop(self, member: MemberSpec, *, force: bool = False) -> StopResult:
        sid = member.target
        info = self._info(member, sid)
        state = str(info.get("state") or "unknown").lower()
        if state == "stopped":
            return StopResult(
                member=member.name,
                provider=self.name,
                was_running=False,
                state=state,
                forced=False,
                detail=f"Sandbox {sid} already {state}",
            )
        args = ["stop", sid, "--yes"]
        if force:
            args.append("--force")
        if state != "stopping":
            self._quota_cache.pop(self._org(member), None)
            _run_boat_json(
                args,
                org=self._org(member),
                command=self._command,
                timeout=120,
            )
        deadline = self._clock() + 120
        while self._info(member)["state"] != "stopped":
            if self._clock() >= deadline:
                raise PermanentError(
                    f"Could not confirm stop for {sid}. Check boat info before retrying."
                )
            self._sleep(3)
        return StopResult(
            member=member.name,
            provider=self.name,
            was_running=True,
            state="stopped",
            forced=force,
            detail=f"Stopped sandbox {sid}{' (forced)' if force else ''}",
        )
