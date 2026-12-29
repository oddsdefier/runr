"""HMAC-SHA256 verified GitHub webhook receiver that wakes watch-mode polling immediately."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import os
import stat
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from runr.fleet.models import AuthError, PermanentError

MAX_WEBHOOK_BYTES = 262144
MAX_SECRET_BYTES = 4096
TAILNET_NET = ipaddress.ip_network("100.64.0.0/10")


def load_webhook_secret() -> str:
    env_val = os.environ.get("RUNR_WEBHOOK_SECRET", "").strip()
    if env_val:
        return env_val
    path_raw = os.environ.get("RUNR_WEBHOOK_SECRET_FILE", "").strip()
    if not path_raw:
        raise AuthError(
            "Set RUNR_WEBHOOK_SECRET or RUNR_WEBHOOK_SECRET_FILE before enabling --webhook-bind"
        )
    path = Path(path_raw).expanduser()
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise AuthError(f"Webhook secret file must be a regular file: {path}")
            if info.st_uid != os.getuid() or (info.st_mode & 0o077):
                raise AuthError(
                    f"Webhook secret file must be owner-only (chmod 600): {path}"
                )
            if info.st_size == 0 or info.st_size > MAX_SECRET_BYTES:
                raise AuthError(f"Webhook secret file size invalid: {path}")
            raw = stream.read(MAX_SECRET_BYTES + 1)
    except OSError as err:
        raise AuthError(f"Webhook secret file unreadable: {path}: {err}") from None
    if not raw or len(raw) > MAX_SECRET_BYTES:
        raise AuthError(f"Webhook secret file size invalid: {path}")
    try:
        secret = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise AuthError(f"Webhook secret file is not valid UTF-8: {path}") from None
    if not secret:
        raise AuthError(f"Webhook secret file is empty: {path}")
    return secret


def parse_bind_address(bind: str) -> tuple[str, int]:
    raw = (bind or "").strip()
    if not raw:
        raise PermanentError("Expected HOST:PORT for --webhook-bind")
    if raw.startswith("["):
        host, sep, port_str = raw[1:].partition("]:")
    else:
        host, sep, port_str = raw.rpartition(":")
    if not sep or not port_str.isdigit():
        raise PermanentError(f"Expected HOST:PORT for --webhook-bind, got {bind!r}")
    port = int(port_str)
    if not (0 <= port <= 65535):
        raise PermanentError(f"Invalid webhook port: {port}")
    if host.lower() == "localhost":
        return "127.0.0.1", port
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        raise PermanentError(
            f"Webhook bind host must be a loopback or Tailscale IP, got {host!r}"
        ) from None
    if ip.is_unspecified or not (
        ip.is_loopback or (isinstance(ip, ipaddress.IPv4Address) and ip in TAILNET_NET)
    ):
        raise PermanentError(
            f"Refusing non-private webhook bind address {host!r}; bind to 127.0.0.1 or a Tailscale IP behind TLS."
        )
    return str(ip), port


def verify_signature(secret: bytes, body: bytes, signature_header: str) -> bool:
    if not isinstance(signature_header, str) or not signature_header.startswith(
        "sha256="
    ):
        return False
    expected = "sha256=" + hmac.new(secret, body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)


class WebhookWakeServer:
    """Runs an HTTP webhook receiver in a background thread that sets wake_event on valid queued jobs."""

    def __init__(
        self,
        bind: str,
        *,
        secret: str,
        allowed_repos: set[str] | None = None,
        wake_event: threading.Event | None = None,
    ) -> None:
        if not secret or len(secret.encode("utf-8")) < 8:
            raise AuthError("Webhook secret must be at least 8 bytes")
        self.host, self._requested_port = parse_bind_address(bind)
        self._secret = secret.encode("utf-8")
        self._allowed = (
            {r.lower() for r in allowed_repos} if allowed_repos is not None else None
        )
        self.wake_event = wake_event or threading.Event()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        if self._server is None:
            return self._requested_port
        return int(self._server.server_address[1])

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        secret = self._secret
        allowed = self._allowed
        wake_event = self.wake_event

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _send_json(self, code: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def do_POST(self) -> None:
                if self.path != "/webhook":
                    self._send_json(404, {"error": "not_found"})
                    return
                raw_len = self.headers.get("Content-Length")
                if not raw_len or not raw_len.isdigit():
                    self._send_json(411, {"error": "length_required"})
                    return
                length = int(raw_len)
                if length > MAX_WEBHOOK_BYTES:
                    self._send_json(413, {"error": "payload_too_large"})
                    return
                body = self.rfile.read(length)
                sig = self.headers.get("X-Hub-Signature-256", "")
                if not verify_signature(secret, body, sig):
                    self._send_json(401, {"error": "invalid_signature"})
                    return
                try:
                    payload = json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._send_json(400, {"error": "invalid_json"})
                    return
                if not isinstance(payload, dict):
                    self._send_json(400, {"error": "invalid_payload"})
                    return
                event = (self.headers.get("X-GitHub-Event") or "").strip().lower()
                if event == "ping":
                    self._send_json(200, {"ok": True, "event": "ping"})
                    return
                if event == "workflow_job" and payload.get("action") == "queued":
                    repo = str(
                        ((payload.get("repository") or {}).get("full_name")) or ""
                    ).lower()
                    if allowed is None or (repo and repo in allowed):
                        wake_event.set()
                        self._send_json(202, {"ok": True, "woke": True})
                        return
                self._send_json(200, {"ok": True, "woke": False})

        return _Handler

    def start(self) -> None:
        if self._server is not None:
            return
        self._server = ThreadingHTTPServer(
            (self.host, self._requested_port), self._make_handler()
        )
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="runr-fleet-webhook",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=3)
            self._thread = None

    def __enter__(self) -> WebhookWakeServer:
        self.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.stop()
