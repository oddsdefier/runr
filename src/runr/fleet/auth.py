"""Short-lived GitHub App installation token authentication using stdlib and openssl."""

from __future__ import annotations

import base64
import datetime as dt
import json
import os
import ssl
import stat
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr.fleet.models import (
    AuthError,
    GitHubAppConfig,
    PermanentError,
    RateLimitError,
    TransientError,
    redact,
)

MAX_KEY_BYTES = 32768
MAX_RESPONSE_BYTES = 65536
REFRESH_MARGIN_SECONDS = 300.0


class _RejectRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise PermanentError("Refusing redirect from GitHub API")


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _parse_iso_epoch(value: Any) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _post_installation_token(
    url: str, jwt_token: str, *, timeout: int = 20
) -> dict[str, Any]:
    if urllib.parse.urlparse(url).scheme != "https":
        raise PermanentError("GitHub API URL must use HTTPS")
    req = urllib.request.Request(
        url,
        data=b"{}",
        method="POST",
        headers={
            "Authorization": f"Bearer {jwt_token}",
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "X-GitHub-Api-Version": "2022-11-28",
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
            raw = resp.read(MAX_RESPONSE_BYTES + 1)
    except urllib.error.HTTPError as err:
        detail = redact(err.read(2048).decode("utf-8", errors="replace"), max_len=200)
        if err.code in (401, 403):
            raise AuthError(
                f"GitHub App token exchange rejected (HTTP {err.code}): {detail}"
            ) from None
        if err.code == 429:
            raise RateLimitError(
                f"GitHub App token exchange rate-limited (HTTP 429): {detail}"
            ) from None
        if err.code >= 500:
            raise TransientError(
                f"GitHub App API error (HTTP {err.code}): {detail}"
            ) from None
        raise PermanentError(
            f"GitHub App token exchange failed (HTTP {err.code}): {detail}"
        ) from None
    except (urllib.error.URLError, TimeoutError) as err:
        raise TransientError(f"GitHub App token exchange error: {err}") from None
    if len(raw) > MAX_RESPONSE_BYTES:
        raise PermanentError("GitHub App response exceeded safety limit")
    parsed = json.loads(raw.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise PermanentError("GitHub App response must be a JSON object")
    return parsed


class GitHubAppAuth:
    """Mints and caches short-lived GitHub App installation access tokens."""

    def __init__(
        self,
        config: GitHubAppConfig,
        *,
        http_post: Callable[..., dict[str, Any]] = _post_installation_token,
        command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self._http_post = http_post
        self._command = command
        self._clock = clock
        self._lock = threading.Lock()
        self._cached_token: str | None = None
        self._expires_at: float = 0.0

    def _validated_key_path(self) -> Path:
        path = Path(self.config.private_key_path).expanduser()
        try:
            info = os.lstat(path)
        except OSError as err:
            raise AuthError(
                f"GitHub App private key unreadable: {path}: {err}"
            ) from None
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise AuthError(f"GitHub App private key must be a regular file: {path}")
        if info.st_uid != os.getuid() or (info.st_mode & 0o077):
            raise AuthError(
                f"GitHub App private key must be owner-only (chmod 600): {path}"
            )
        if info.st_size == 0 or info.st_size > MAX_KEY_BYTES:
            raise AuthError(f"GitHub App private key size invalid: {path}")
        return path

    def _sign_jwt(self) -> str:
        key_path = self._validated_key_path()
        now = int(self._clock())
        header = _b64url(
            json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode()
        )
        payload = _b64url(
            json.dumps(
                {"iat": now - 60, "exp": now + 540, "iss": self.config.app_id},
                separators=(",", ":"),
            ).encode()
        )
        signing_input = f"{header}.{payload}".encode("ascii")
        try:
            res = self._command(
                ["openssl", "dgst", "-sha256", "-sign", str(key_path)],
                input=signing_input,
                capture_output=True,
                check=True,
                timeout=15,
            )
        except FileNotFoundError:
            raise AuthError(
                "openssl not found on PATH for GitHub App JWT signing"
            ) from None
        except subprocess.SubprocessError as err:
            raise AuthError(f"Failed to sign GitHub App JWT: {err}") from None
        return f"{header}.{payload}.{_b64url(res.stdout)}"

    def token(self) -> str:
        with self._lock:
            now = self._clock()
            if self._cached_token and self._expires_at - now > REFRESH_MARGIN_SECONDS:
                return self._cached_token
            jwt_token = self._sign_jwt()
            url = (
                f"{self.config.api_url.rstrip('/')}/app/installations/"
                f"{self.config.installation_id}/access_tokens"
            )
            resp = self._http_post(url, jwt_token, timeout=20)
            tok = resp.get("token")
            if not isinstance(tok, str) or not tok.strip():
                raise AuthError("GitHub App response missing installation token")
            exp = _parse_iso_epoch(resp.get("expires_at"))
            self._cached_token = tok.strip()
            self._expires_at = exp if exp is not None else now + 3600.0
            return self._cached_token

    def apply_env(self) -> str:
        tok = self.token()
        os.environ["GH_TOKEN"] = tok
        return tok
