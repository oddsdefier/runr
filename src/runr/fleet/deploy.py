"""Render and install systemd user units for a dedicated Linux fleet controller."""

from __future__ import annotations

import os
import shlex
import subprocess
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr.fleet.models import PermanentError


def _safe_unit_value(value: str, label: str) -> str:
    if not value or any(ch in value for ch in ("\n", "\r", "\x00")):
        raise PermanentError(f"Invalid characters in {label}")
    return value


def render_systemd_units(
    *,
    pools: list[str],
    executable: str,
    config_path: Path,
    state_dir: Path,
    webhook_bind: str | None = None,
    reconcile_interval: str = "2min",
    health_interval: str = "1min",
) -> dict[str, str]:
    """Render runr-fleet.service, runr-reconcile.timer/.service, and runr-health.timer/.service."""
    if not pools:
        raise PermanentError("Specify at least one pool to render controller units")
    exe = _safe_unit_value(str(executable), "executable")
    cfg = _safe_unit_value(str(config_path), "config_path")
    state = _safe_unit_value(str(state_dir), "state_dir")
    pool_args = " ".join(shlex.quote(_safe_unit_value(p, "pool")) for p in pools)
    pool_flags = " ".join(
        f"--pool {shlex.quote(_safe_unit_value(p, 'pool'))}" for p in pools
    )
    webhook_flag = (
        f" --webhook-bind {shlex.quote(_safe_unit_value(webhook_bind, 'webhook_bind'))}"
        if webhook_bind
        else ""
    )
    env_block = (
        "Environment=RUNR_ENTRY_POINT=systemd\n"
        f"Environment=RUNR_FLEET_CONFIG={shlex.quote(cfg)}\n"
        f"Environment=RUNR_FLEET_STATE_DIR={shlex.quote(state)}\n"
    )

    fleet_service = (
        "[Unit]\n"
        "Description=runr fleet continuous scheduler\n"
        "After=network-online.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        f"{env_block}"
        "UMask=0077\n"
        "NoNewPrivileges=yes\n"
        f"ExecStart={shlex.quote(exe)} fleet drain {pool_args} --watch --apply{webhook_flag}\n"
        "Restart=on-failure\n"
        "RestartSec=5\n"
        "TimeoutStopSec=180\n\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )
    reconcile_service = (
        "[Unit]\n"
        "Description=runr fleet independent reconciler\n"
        "After=network-online.target\n\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"{env_block}"
        "UMask=0077\n"
        "NoNewPrivileges=yes\n"
        f"ExecStart={shlex.quote(exe)} fleet reconcile --inventory --apply {pool_flags}\n"
    )
    reconcile_timer = (
        "[Unit]\n"
        "Description=Periodic runr fleet reconciliation\n\n"
        "[Timer]\n"
        "OnBootSec=1min\n"
        f"OnUnitActiveSec={_safe_unit_value(reconcile_interval, 'reconcile_interval')}\n"
        "Persistent=true\n\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )
    health_service = (
        "[Unit]\n"
        "Description=runr fleet independent health check\n"
        "After=network-online.target\n\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"{env_block}"
        "UMask=0077\n"
        "NoNewPrivileges=yes\n"
        f"ExecStart={shlex.quote(exe)} fleet health --require-heartbeat {pool_flags}\n"
    )
    health_timer = (
        "[Unit]\n"
        "Description=Periodic runr fleet health check\n\n"
        "[Timer]\n"
        "OnBootSec=1min\n"
        f"OnUnitActiveSec={_safe_unit_value(health_interval, 'health_interval')}\n"
        "Persistent=true\n\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )
    return {
        "runr-fleet.service": fleet_service,
        "runr-reconcile.service": reconcile_service,
        "runr-reconcile.timer": reconcile_timer,
        "runr-health.service": health_service,
        "runr-health.timer": health_timer,
    }


def install_systemd_units(
    units: dict[str, str],
    *,
    unit_dir: Path | None = None,
    apply: bool = False,
    enable: bool = False,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> dict[str, Any]:
    target_dir = (
        Path.home() / ".config/systemd/user" if unit_dir is None else Path(unit_dir)
    )
    if not apply:
        return {
            "mode": "preview",
            "unit_dir": str(target_dir),
            "units": dict(units),
        }
    for ancestor in (target_dir.parent, target_dir):
        if ancestor.is_symlink():
            raise PermanentError(
                f"Refusing symlinked systemd unit directory: {ancestor}"
            )
    target_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    written: list[str] = []
    for name, content in units.items():
        dest = target_dir / name
        if dest.is_symlink():
            raise PermanentError(f"Refusing symlinked systemd unit file: {dest}")
        fd, tmp_name = tempfile.mkstemp(prefix=".runr-unit.", dir=target_dir)
        try:
            os.fchmod(fd, 0o644)
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_name, dest)
        except BaseException:
            Path(tmp_name).unlink(missing_ok=True)
            raise
        written.append(str(dest))
    command(["systemctl", "--user", "daemon-reload"], check=True, timeout=30)
    if enable:
        command(
            [
                "systemctl",
                "--user",
                "enable",
                "--now",
                "runr-fleet.service",
                "runr-reconcile.timer",
                "runr-health.timer",
            ],
            check=True,
            timeout=30,
        )
    return {
        "mode": "applied",
        "unit_dir": str(target_dir),
        "written": written,
        "enabled": enable,
    }
