"""Render and install systemd user units for a dedicated Linux fleet controller."""

from __future__ import annotations

import shlex
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any

from runr import safety
from runr.fleet.models import PermanentError
from runr.fleet.webhook import parse_bind_address

_ENABLED_UNITS = (
    "runr-fleet.service",
    "runr-reconcile.timer",
    "runr-health.timer",
)


def _safe_unit_value(value: str, label: str) -> str:
    if not value or any(ch in value for ch in ("\n", "\r", "\x00")):
        raise PermanentError(f"Invalid characters in {label}")
    return value


def _render_systemd_units(
    *,
    pools: list[str],
    executable: str,
    config_path: Path,
    state_dir: Path,
    webhook_bind: str | None = None,
) -> dict[str, str]:
    if not pools:
        raise PermanentError("Specify at least one pool to render controller units")
    exe = _safe_unit_value(str(executable), "executable")
    cfg = _safe_unit_value(str(config_path), "config_path")
    state = _safe_unit_value(str(state_dir), "state_dir")
    pool_args = " ".join(shlex.quote(_safe_unit_value(p, "pool")) for p in pools)
    pool_flags = " ".join(
        f"--pool {shlex.quote(_safe_unit_value(p, 'pool'))}" for p in pools
    )
    if webhook_bind is not None:
        parse_bind_address(webhook_bind)
    webhook_flag = (
        f" --webhook-bind {shlex.quote(_safe_unit_value(webhook_bind, 'webhook_bind'))}"
        if webhook_bind is not None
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
        "OnUnitActiveSec=2min\n"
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
        "OnUnitActiveSec=1min\n"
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


def deploy_systemd_units(
    *,
    pools: list[str],
    executable: str,
    config_path: Path,
    state_dir: Path,
    webhook_bind: str | None = None,
    unit_dir: Path | None = None,
    apply: bool = False,
    enable: bool = False,
    command: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
) -> dict[str, Any]:
    """Preview or install systemd user units for runr-fleet, reconciler, and health checks."""
    units = _render_systemd_units(
        pools=pools,
        executable=executable,
        config_path=config_path,
        state_dir=state_dir,
        webhook_bind=webhook_bind,
    )
    target_dir = (
        Path.home() / ".config/systemd/user" if unit_dir is None else Path(unit_dir)
    )
    if not apply:
        return {
            "mode": "preview",
            "unit_dir": str(target_dir),
            "units": units,
        }
    written: list[str] = []
    for name, content in units.items():
        try:
            dest = safety.atomic_write(
                target_dir / name,
                content,
                mode=0o644,
                dir_mode=0o755,
                prefix=".runr-unit.",
                label="systemd unit",
            )
        except ValueError as err:
            raise PermanentError(str(err)) from None
        written.append(str(dest))
    command(["systemctl", "--user", "daemon-reload"], check=True, timeout=30)
    if enable:
        command(
            ["systemctl", "--user", "enable", "--now", *_ENABLED_UNITS],
            check=True,
            timeout=30,
        )
    return {
        "mode": "applied",
        "unit_dir": str(target_dir),
        "written": written,
        "enabled": enable,
    }
