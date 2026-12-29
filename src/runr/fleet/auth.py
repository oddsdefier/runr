"""Short-lived GitHub App installation token authentication using stdlib and openssl."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr import safety
from runr.fleet.models import AuthError, GitHubAppConfig, fleet_error_from_https

MAX_KEY_BYTES = 32768
MAX_RESPONSE_BYTES = 65536
REFRESH_MARGIN_SECONDS = 300.0


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _post_installation_token(
    url: str, jwt_token: str, *, timeout: int = 20
) -> dict[str, Any]:
    try:
        return safety.https_post_json(
            url,
            b"{}",
            headers={
                "Authorization": f"Bearer {jwt_token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "runr-fleet",
            },
            max_bytes=MAX_RESPONSE_BYTES,
            timeout=timeout,
            service="GitHub App API",
        )
    except safety.HttpsPostError as err:
        raise fleet_error_from_https(err) from None


class GitHubAppAuth:
    """Mints and caches short-lived GitHub App installation access tokens."""

    def __init__(
        self,
        config: GitHubAppConfig,
        *,
        http_post: Callable[..., dict[str, Any]] = _post_installation_token,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self._http_post = http_post
        self._clock = clock
        self._lock = threading.Lock()
        self._cached_token: str | None = None
        self._expires_at: float = 0.0

    def _validated_key_path(self) -> Path:
        try:
            return safety.validate_private_file(
                self.config.private_key_path,
                max_bytes=MAX_KEY_BYTES,
                label="GitHub App private key",
            )
        except (OSError, ValueError) as err:
            raise AuthError(str(err)) from None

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
            res = subprocess.run(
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
            exp = safety.parse_iso_epoch(resp.get("expires_at"))
            self._cached_token = tok.strip()
            self._expires_at = exp if exp is not None else now + 3600.0
            return self._cached_token

    def apply_env(self) -> str:
        tok = self.token()
        os.environ["GH_TOKEN"] = tok
        return tok
