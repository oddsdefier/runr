"""Shared controller-side safety primitives: file I/O, locking, redaction, time, and HTTPS."""

from __future__ import annotations

import datetime as dt
import fcntl
import ipaddress
import json
import os
import re
import ssl
import stat
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import Any

TAILNET_NET = ipaddress.ip_network("100.64.0.0/10")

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


def is_tailnet_ip(value: str | ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True if value is an IPv4 address in the Tailscale CGNAT range (100.64.0.0/10)."""
    try:
        ip = (
            value
            if isinstance(value, (ipaddress.IPv4Address, ipaddress.IPv6Address))
            else ipaddress.ip_address(value)
        )
    except ValueError:
        return False
    return isinstance(ip, ipaddress.IPv4Address) and ip in TAILNET_NET


def redact(text: str, *, max_len: int = 400) -> str:
    """Strip credentials and tokens from logs or error details."""
    if not isinstance(text, str):
        text = str(text)
    cleaned = _SECRET_PATTERNS.sub("[redacted]", text)
    if len(cleaned) > max_len:
        return cleaned[: max_len - 3] + "..."
    return cleaned


def wire_pool(pool: dict[str, Any]) -> dict[str, Any]:
    """Strip controller-local filesystem paths before sending pool metadata to a worker."""
    return {k: v for k, v in pool.items() if k != "dockerfile"}


def parse_iso_epoch(value: Any) -> float | None:
    """Parse an ISO-8601 timestamp (including trailing 'Z') into a Unix epoch float."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _check_regular_stat(
    info: os.stat_result,
    path: Path,
    *,
    max_bytes: int,
    owner_only: bool,
    require_non_empty: bool,
    label: str,
) -> None:
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{label} must be a regular file: {path}")
    if owner_only and (info.st_uid != os.getuid() or (info.st_mode & 0o077)):
        raise ValueError(f"{label} must be owner-only (chmod 600): {path}")
    if (require_non_empty and info.st_size == 0) or info.st_size > max_bytes:
        raise ValueError(
            f"{label} must be a {'non-empty ' if require_non_empty else ''}"
            f"regular file <= {max_bytes} bytes: {path}"
        )


def validate_private_file(
    path: Path | str, *, max_bytes: int, label: str = "file"
) -> Path:
    """Verify an existing private file via O_NOFOLLOW + fstat without following symlinks."""
    target = Path(path).expanduser()
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(target, flags), "rb") as stream:
        _check_regular_stat(
            os.fstat(stream.fileno()),
            target,
            max_bytes=max_bytes,
            owner_only=True,
            require_non_empty=True,
            label=label,
        )
    return target


def read_regular_file(
    path: Path | str,
    *,
    max_bytes: int,
    nofollow: bool = True,
    owner_only: bool = False,
    require_non_empty: bool = False,
    label: str = "file",
) -> str:
    """Read a bounded UTF-8 regular file safely using O_NOFOLLOW (optional) and fstat."""
    target = Path(path)
    flags = os.O_RDONLY | os.O_NONBLOCK
    if nofollow:
        flags |= os.O_NOFOLLOW
    with os.fdopen(os.open(target, flags), "rb") as stream:
        _check_regular_stat(
            os.fstat(stream.fileno()),
            target,
            max_bytes=max_bytes,
            owner_only=owner_only,
            require_non_empty=require_non_empty,
            label=label,
        )
        raw = stream.read(max_bytes + 1)
    if (require_non_empty and not raw) or len(raw) > max_bytes:
        raise ValueError(
            f"{label} must be a {'non-empty ' if require_non_empty else ''}"
            f"regular file <= {max_bytes} bytes: {target}"
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError(f"{label} is not valid UTF-8: {target}") from None


def atomic_write(
    path: Path,
    content: str,
    *,
    mode: int = 0o600,
    dir_mode: int = 0o700,
    prefix: str = ".runr.",
    check_ancestors: int = 2,
    label: str = "file",
) -> Path:
    """Atomically write UTF-8 text via temp file + fsync + replace, rejecting symlinks."""
    dest = Path(path)
    parent = dest.parent
    ancestors: list[Path] = []
    cur = parent
    for _ in range(max(1, check_ancestors)):
        ancestors.append(cur)
        cur = cur.parent
    for candidate in reversed(ancestors):
        if candidate.is_symlink():
            raise ValueError(f"Refusing symlinked {label} directory: {candidate}")
    parent.mkdir(mode=dir_mode, parents=True, exist_ok=True)
    if dir_mode == 0o700:
        parent.chmod(dir_mode)
    if dest.is_symlink():
        raise ValueError(f"Refusing symlinked {label}: {dest}")
    fd, tmp_name = tempfile.mkstemp(prefix=prefix, dir=parent)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, dest)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    return dest


@contextmanager
def advisory_lock(
    folder: Path,
    name: str,
    *,
    blocking: bool = False,
    pid_body: bool = False,
    busy_message: str | None = None,
):
    """Hold an exclusive flock on a private non-symlinked lock file."""
    for candidate in (folder.parent, folder):
        if candidate.is_symlink():
            raise ValueError(f"Refusing symlinked lock directory: {candidate}")
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    folder.chmod(0o700)
    lock_path = folder / name
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+") as handle:
        flags = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            fcntl.flock(handle, flags)
        except BlockingIOError:
            raise BlockingIOError(
                busy_message or f"Another runr process holds lock {name!r}"
            ) from None
        if pid_body:
            handle.seek(0)
            handle.truncate()
            handle.write(f"{os.getpid()}\n")
            handle.flush()
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


class HttpsPostError(Exception):
    """Typed HTTPS POST failure for callers to map into domain errors."""

    def __init__(
        self,
        kind: str,
        message: str,
        *,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(redact(message))
        self.kind = kind
        self.status = status
        self.retry_after = retry_after


class _RejectRedirects(urllib.request.HTTPRedirectHandler):
    def __init__(self, service: str) -> None:
        self._service = service

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise HttpsPostError("permanent", f"Refusing redirect from {self._service}")


def https_post_json(
    url: str,
    payload: dict[str, Any] | bytes,
    *,
    headers: dict[str, str],
    max_bytes: int = 65536,
    timeout: int = 20,
    service: str = "API",
) -> dict[str, Any]:
    """POST JSON over TLS 1.2+ with redirect rejection, bounded reads, and error classification."""
    if urllib.parse.urlparse(url).scheme != "https":
        raise HttpsPostError("permanent", f"{service} URL must use HTTPS")
    body = (
        payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
    )
    req = urllib.request.Request(url, data=body, method="POST", headers=headers)
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    opener = urllib.request.build_opener(
        _RejectRedirects(service), urllib.request.HTTPSHandler(context=ctx)
    )
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read(max_bytes + 1)
    except HttpsPostError:
        raise
    except urllib.error.HTTPError as err:
        detail = ""
        try:
            detail = redact(
                err.read(4096).decode("utf-8", errors="replace"), max_len=200
            )
        except OSError:
            detail = ""
        if err.code in (401, 403):
            raise HttpsPostError(
                "auth",
                f"{service} rejected credentials (HTTP {err.code}): {detail}",
                status=err.code,
            ) from None
        if err.code == 429:
            retry_after = 30.0
            header = err.headers.get("Retry-After") if err.headers else None
            if header and header.isdigit():
                retry_after = float(header)
            raise HttpsPostError(
                "rate_limit",
                f"{service} rate-limited (HTTP 429): {detail}",
                status=429,
                retry_after=retry_after,
            ) from None
        if err.code >= 500:
            raise HttpsPostError(
                "transient",
                f"{service} server error (HTTP {err.code}): {detail}",
                status=err.code,
            ) from None
        raise HttpsPostError(
            "permanent",
            f"{service} request failed (HTTP {err.code}): {detail}",
            status=err.code,
        ) from None
    except urllib.error.URLError as err:
        raise HttpsPostError(
            "transient", f"{service} connection failed: {err.reason}"
        ) from None
    except TimeoutError:
        raise HttpsPostError("transient", f"{service} request timed out") from None

    if len(raw) > max_bytes:
        raise HttpsPostError("permanent", f"{service} response exceeded safety limit")
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise HttpsPostError(
            "permanent", f"{service} returned invalid JSON: {err}"
        ) from None
    if not isinstance(parsed, dict):
        raise HttpsPostError("permanent", f"{service} response must be a JSON object")
    return parsed
