"""Restrict fresh VPS SSH only after an independent administrative session works."""

import shlex

from runr.permanent import PERMANENT_ASSETS


def tail_admin(login, ip, command):
    user = login.split("@")[0]
    return [
        "tailscale",
        "ssh",
        f"{user}@{ip}",
        ("" if user == "root" else "sudo -n ") + command,
    ]


def secure(login, ip, run):
    script = shlex.quote(
        (PERMANENT_ASSETS / "access.sh")
        .read_text()
        .replace("# VERIFY_SCRIPT", (PERMANENT_ASSETS / "verify.sh").read_text())
    )
    for phase in ("prepare", "confirm", "verify"):
        run(tail_admin(login, ip, f"bash -c {script} -- {phase} {ip}"))
