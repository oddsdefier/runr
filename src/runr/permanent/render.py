"""Assemble only the files for the selected worker roles."""

import json
import re
import sys
from pathlib import Path

from runr import ASSETS, PACKAGE_ROOT
from runr.permanent import PERMANENT_ASSETS


def worker_script(files):
    lines = []
    for name, data in files.items():
        if name.startswith("worker/") or name == "target":
            lines.append(
                f"cat > \"$stage/{Path(name).name}\" <<'CI_EOF'\n{data.rstrip()}\nCI_EOF"
            )
    script = (PERMANENT_ASSETS / "worker.sh.in").read_text()
    return script.replace("# BUNDLE", "\n".join(lines))


def bundle(a):
    """Assemble the complete controller, worker, unit, and installer bundle."""
    files = render(a)
    files["install-worker.sh"] = worker_script(files)
    if a.bootstrap:
        files["bootstrap.sh"] = (PERMANENT_ASSETS / "bootstrap.sh").read_text()
    return files


def render(a):
    prefix = f"ci-{a.host}"
    folder = f"%h/.local/share/runr/{a.host}/controller"
    python = sys.executable
    if not python or not re.fullmatch(r"/[a-zA-Z0-9_./+-]+", python):
        raise ValueError("Expected an absolute Python executable path without spaces")
    files = {"target": f"{a.user}@{a.host} {a.ip or 'preview'} {a.repo}\n"}
    names = {role: f"{prefix}-{role}" for role in a.roles}
    endpoints = {
        role: f"repos/{repo}/actions/runners" for role, repo in a.roles.items()
    }
    trust = {
        role: ([repo, *a.writers] if a.trusted_writer else ["--owner-only", repo])
        for role, repo in a.roles.items()
    }
    arch_label = "ARM64" if getattr(a, "arch", "x64") == "arm64" else "X64"
    files["controller/runner-health.py"] = (
        (PERMANENT_ASSETS / "health.py.in")
        .read_text()
        .replace("ROLE_NAMES", json.dumps(names))
        .replace("ROLE_REPOS", json.dumps(endpoints))
    )
    files["controller/trust.py"] = (PACKAGE_ROOT / "trust.py").read_text()
    files["controller/runner-supervisor.py"] = (
        (PERMANENT_ASSETS / "supervisor.py.in")
        .read_text()
        .replace("TARGET_USER", f"{a.user}@{a.ip or a.host}")
        .replace("NODE_IP", a.ip or "preview")
        .replace("NODE_ID", getattr(a, "node_id", "preview"))
        .replace("NODE_ALIAS", a.host)
        .replace("__TRUST_ARGS__", json.dumps(trust))
        .replace("__ROLE_LABELS__", json.dumps(a.labels))
        .replace("__ROLE_ARCH__", json.dumps(arch_label))
    )
    for name in ["ci-control", "update.sh", "ci-images.service", "ci-images.timer"]:
        files["worker/" + name] = (PERMANENT_ASSETS / name).read_text()
    for role in a.roles:
        for suffix in ("yaml", "conf"):
            name = f"{role}.{suffix}"
            files["worker/" + name] = (PERMANENT_ASSETS / name).read_text()
        if role != "db":
            recipe = f"{role}.Dockerfile"
            files["worker/" + recipe] = (ASSETS / "images" / recipe).read_text()
    files["worker/ci-guard.nft"] = (ASSETS / "guard.nft").read_text()
    files["worker/ci-guard.service"] = """[Unit]
Description=Restrict Docker bridge traffic
Before=docker.service
After=local-fs.target nftables.service
[Service]
Type=oneshot
ExecStart=/usr/sbin/nft -f /opt/ci-worker/ci-guard.nft
RemainAfterExit=yes
[Install]
RequiredBy=docker.service
"""
    files[f"units/{prefix}-worker@.service"] = f"""[Unit]
Description=Supervise {a.host} runner %i
StartLimitIntervalSec=0
[Service]
WorkingDirectory={folder}
ExecStart={python} -IB runner-supervisor.py %i
Restart=always
RestartSec=15
NoNewPrivileges=yes
TimeoutStopSec=30
[Install]
WantedBy=default.target
"""
    files[f"units/{prefix}-health.service"] = f"""[Unit]
Description=Check {a.host} runners
[Service]
Type=oneshot
ExecStart={python} -IB {folder}/runner-health.py
TimeoutStartSec=40
NoNewPrivileges=yes
"""
    files[f"units/{prefix}-health.timer"] = f"""[Unit]
Description=Check {a.host} runners every minute
[Timer]
Unit={prefix}-health.service
OnStartupSec=15
OnUnitActiveSec=60
AccuracySec=5
[Install]
WantedBy=timers.target
"""
    return files
