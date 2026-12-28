import argparse
import ipaddress
import json
import os
import re
import secrets
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from runr import config, github, trust, worker
from runr.permanent import PERMANENT_ASSETS, access
from runr.permanent.render import render


class Once(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest, None) is not None:
            parser.error(f"duplicate {option_string}")
        setattr(namespace, self.dest, values)


def arguments(argv=None):
    parser = argparse.ArgumentParser(prog="runr permanent", allow_abbrev=False)
    parser.add_argument("--host", action=Once, help="unique Tailscale machine name")
    parser.add_argument("--repo", action=Once, help="private GitHub owner/repository")
    parser.add_argument("--user", action=Once, help="SSH account (default user)")
    parser.add_argument(
        "--admin",
        action=Once,
        help="Tailscale SSH admin account used for --upgrade on bootstrapped hosts",
    )
    parser.add_argument(
        "--arch",
        choices=["x64", "arm64"],
        default="x64",
        help="worker CPU architecture (default x64)",
    )
    parser.add_argument(
        "--bootstrap",
        action=Once,
        metavar="ADMIN@IP",
        help="prepare a fresh Debian or Ubuntu VPS through provider SSH",
    )
    parser.add_argument(
        "--auth-key-file",
        type=Path,
        action=Once,
        help="optional private Tailscale key file for unattended enrollment",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--output", type=Path, action=Once, help="render offline into a new directory"
    )
    modes.add_argument(
        "--upgrade",
        action="store_true",
        help="preview or apply an in-place update to an existing permanent installation",
    )
    modes.add_argument(
        "--retire",
        action="store_true",
        help="preview or retire controller units and offline registrations for this host",
    )
    parser.add_argument(
        "--apply", action="store_true", help="apply installation, upgrade or retirement"
    )
    parser.add_argument(
        "--ip",
        action=Once,
        help="expected Tailscale IPv4 address for a prepared worker",
    )
    parser.add_argument(
        "--browser-repo",
        action=Once,
        help="add browser jobs for another private repository",
    )
    parser.add_argument(
        "--trusted-writer",
        action="append",
        default=[],
        help="allow reviewed writers on repositories with forking disabled",
    )
    a = parser.parse_args(argv)
    if a.output and a.apply:
        parser.error("Cannot combine --output with --apply")
    if not a.host or not a.repo:
        parser.error("Provide --host and --repo")
    a.roles = {"general": a.repo, "db": a.repo}
    if a.browser_repo:
        a.roles["browser"] = a.browser_repo
    try:
        owners = {worker.validate_repo(repo).lower() for repo in a.roles.values()}
    except ValueError as error:
        parser.error(str(error))
    if len(owners) != 1:
        parser.error("Use repositories with the same owner")
    a.labels = {
        role: repo.split("/")[1].lower() + ("-db" if role == "db" else "")
        for role, repo in a.roles.items()
    }
    for label in a.labels.values():
        if worker.reserved_label(label):
            parser.error("Repository name conflicts with a runner label")
    if len(set(a.labels.values())) != len(a.labels):
        parser.error("Use distinct labels for all roles")
    if any(not re.fullmatch(r"[A-Za-z0-9-]{1,39}", name) for name in a.trusted_writer):
        parser.error("invalid trusted GitHub login")
    a.writers = sorted(set(a.trusted_writer + [a.repo.split("/")[0]]))
    if a.admin and not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}", a.admin):
        parser.error("invalid --admin user")
    if a.admin and not a.upgrade:
        parser.error("--admin is only used with --upgrade")
    if (a.upgrade or a.retire) and a.bootstrap:
        parser.error("Cannot combine --bootstrap with --upgrade or --retire")
    if a.auth_key_file and not (a.bootstrap and a.apply):
        parser.error("--auth-key-file requires --bootstrap and --apply")
    if a.bootstrap is not None:
        if a.ip is not None or a.user is not None:
            parser.error("--bootstrap discovers --ip and creates the worker user")
        if not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}@[0-9.]+", a.bootstrap):
            parser.error("expected SSH admin@IPv4")
        try:
            public = ipaddress.IPv4Address(a.bootstrap.split("@")[1])
        except ValueError:
            parser.error("invalid bootstrap IP")
        if (
            public.is_loopback
            or public.is_link_local
            or public.is_multicast
            or public.is_unspecified
            or public in ipaddress.ip_network("100.64.0.0/10")
        ):
            parser.error("use the VPS provider address")
        a.user = "ciworker"

    a.user_explicit = a.user is not None
    a.user = "user" if a.user is None else a.user
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,30}[a-z0-9]", a.host) or a.host in {
        "localhost"
    }:
        parser.error(
            "use a new dedicated host alias (2 to 32 lowercase letters, digits or hyphens)"
        )
    if not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}", a.user) or a.user == "root":
        parser.error("use a non-root SSH user")
    if a.apply and not a.ip and not a.bootstrap and not a.upgrade and not a.retire:
        parser.error("--apply requires --ip")
    if a.ip is not None:
        check_ip(a.ip, parser.error)
    return a


def check_ip(address, fail=sys.exit):
    try:
        ip = ipaddress.IPv4Address(address)
    except ValueError:
        fail("invalid IPv4 address")
    if ip not in ipaddress.ip_network("100.64.0.0/10"):
        fail("Expected a Tailscale IPv4 address")


def read_tree(folder):
    paths = list(folder.rglob("*"))
    if any(p.is_symlink() for p in paths):
        sys.exit(f"refusing symlink inside {folder}")
    return {str(p.relative_to(folder)): p.read_bytes() for p in paths if p.is_file()}


def diff_bundle(folder, files):
    existing = read_tree(folder)
    desired = {name: content.encode() for name, content in files.items()}
    added = sorted(desired.keys() - existing.keys())
    removed = sorted(existing.keys() - desired.keys())
    changed = sorted(
        k for k in desired.keys() & existing.keys() if desired[k] != existing[k]
    )
    return {"added": added, "removed": removed, "changed": changed}


def stage(folder, files):
    if folder.is_symlink():
        sys.exit(f"refusing symlink {folder}")
    if folder.exists():
        changes = diff_bundle(folder, files)
        if any(changes.values()):
            sys.exit(
                f"conflicting installation or changed files in {folder}. Pass --upgrade to update it."
            )
        print(f"{folder} unchanged")
        return
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder.parent) as temp:
        for name, content in files.items():
            path = Path(temp) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        Path(temp).rename(folder)
    print(f"Created {folder}")


def command(argv, **kwargs):
    kwargs.setdefault("text", True)
    return subprocess.check_output(argv, **kwargs).strip()


def worker_script(files):
    lines = []
    for name, data in files.items():
        if name.startswith("worker/") or name == "target":
            lines.append(
                f"cat > \"$stage/{Path(name).name}\" <<'CI_EOF'\n{data.rstrip()}\nCI_EOF"
            )
    prepare_images = (PERMANENT_ASSETS / "prepare-images.sh").read_text()
    enable_images = (PERMANENT_ASSETS / "enable-images.sh").read_text()
    script = (
        (PERMANENT_ASSETS / "worker.sh.in")
        .read_text()
        .replace("# PREPARE_IMAGES", prepare_images)
        .replace("# ENABLE_IMAGES", enable_images)
    )
    return script.replace("# BUNDLE", "\n".join(lines))


def matching_peers(host):
    peers = (
        json.loads(command(["tailscale", "status", "--json"])).get("Peer") or {}
    ).values()
    return [p for p in peers if (p.get("DNSName") or "").split(".")[0] == host]


def provider_ssh(a, remote):
    if getattr(a, "resume_ip", None):
        return access.tail_admin(a.bootstrap, a.resume_ip, remote)
    admin, address = a.bootstrap.split("@")
    if admin != "root":
        remote = "sudo -n " + remote
    return [
        "ssh",
        "-T",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "ForwardAgent=no",
        "-o",
        "ClearAllForwardings=yes",
        "-o",
        f"HostName={address}",
        a.bootstrap,
        remote,
    ]


def bundle(a):
    files = render(a)
    files["install-worker.sh"] = worker_script(files)
    if a.bootstrap:
        files["bootstrap.sh"] = (PERMANENT_ASSETS / "bootstrap.sh").read_text()
    return files


def read_auth_key(path):
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    ) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_size > 4096
        ):
            sys.exit("use an owner-only regular auth key file")
        key = stream.read().strip()
    if not re.fullmatch(r"tskey-auth-[A-Za-z0-9_-]+", key):
        sys.exit("invalid Tailscale auth key file")
    return key


def _read_regular(path, max_bytes=4096):
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > max_bytes:
            sys.exit(f"Refusing unexpected file: {path}")
        raw = stream.read(max_bytes + 1)
    if len(raw) > max_bytes:
        sys.exit(f"Refusing oversized file: {path}")
    return raw.decode("utf-8")


def _verified_controller_dir(a):
    home = Path.home()
    local_dir = home / ".local"
    share_dir = local_dir / "share"
    root_raw = share_dir / "runr"
    for candidate in (local_dir, share_dir, root_raw):
        if candidate.is_symlink():
            sys.exit(f"Refusing symlinked controller path: {candidate}")
    base = root_raw / a.host
    if base.is_symlink():
        sys.exit(f"Refusing symlinked controller directory: {base}")
    if not base.exists():
        return None, None
    root = root_raw.resolve()
    resolved = base.resolve()
    if (
        not resolved.is_dir()
        or resolved.parent != root
        or resolved.stat().st_uid != os.getuid()
    ):
        sys.exit(f"Refusing controller directory outside {root}: {resolved}")
    marker = resolved / "target"
    try:
        previous = _read_regular(marker, max_bytes=4096).split()
    except OSError:
        sys.exit(f"Refusing unverified controller directory without target: {resolved}")
    if len(previous) != 3:
        sys.exit(f"Invalid target marker in {marker}")
    saved_user, _, saved_host = previous[0].partition("@")
    if saved_host != a.host or previous[2].lower() != a.repo.lower():
        sys.exit(
            f"Refusing controller directory whose target differs from --host or --repo: {resolved}"
        )
    return resolved, (saved_user, previous[1])


def load_saved_target(base, a):
    resolved, info = _verified_controller_dir(a)
    if resolved is None:
        sys.exit(f"No existing installation found at {base}")
    saved_user, saved_ip = info
    if not a.user_explicit:
        a.user = saved_user
    if a.ip is None:
        a.ip = saved_ip
    elif a.ip != saved_ip:
        sys.exit("Worker IP differs from existing installation")
    check_ip(a.ip)
    return saved_user


def saved_node_id(base):
    supervisor = base / "controller/runner-supervisor.py"
    if not supervisor.exists() or supervisor.is_symlink():
        return None
    match = re.search(
        r'p\.get\("ID"\) == "([a-zA-Z0-9_-]+)"',
        _read_regular(supervisor, max_bytes=65536),
    )
    return match.group(1) if match else None


def prepare(a, base):
    if base.is_symlink():
        sys.exit("refusing a linked controller directory")
    if base.exists():
        previous = (base / "target").read_text().split()
        if (
            len(previous) != 3
            or previous[0] != f"{a.user}@{a.host}"
            or previous[2] != a.repo
        ):
            sys.exit("existing controller assignment differs")
        a.ip = previous[1]
        check_ip(a.ip)
        pin_node(a)
        stage(base, bundle(a))
        a.resume_ip = a.ip
    mode = "resume" if base.exists() or matching_peers(a.host) else "new"
    key = ""
    if a.auth_key_file and not base.exists():
        key = read_auth_key(a.auth_key_file)
    script = shlex.quote((PERMANENT_ASSETS / "bootstrap.sh").read_text())
    remote = f"bash -c {script} -- prepare-ci-worker {a.host} {a.repo} {mode}"
    address = command(provider_ssh(a, remote), input=key + "\n")
    check_ip(address)
    if a.ip and a.ip != address:
        sys.exit("worker address changed")
    a.ip = address
    for attempt in range(16):
        if any(
            p["Online"] and address in p["TailscaleIPs"] for p in matching_peers(a.host)
        ):
            return
        if attempt < 15:
            time.sleep(2)
    sys.exit("worker has not joined the controller tailnet under the expected name")


def pin_node(a):
    matches = matching_peers(a.host)
    if (
        len(matches) != 1
        or not matches[0]["Online"]
        or a.ip not in matches[0]["TailscaleIPs"]
    ):
        sys.exit("expected one online Tailscale peer matching both alias and IP")
    a.node_id = matches[0].get("ID", "")
    if not re.fullmatch("[a-zA-Z0-9_-]+", a.node_id):
        sys.exit("invalid node ID")


def check_repo(project, a):
    repo = command(
        [
            "gh",
            "api",
            f"repos/{project}",
            "--jq",
            "select(.private and .permissions.admin) | .full_name",
        ]
    )
    if repo.lower() != project.lower():
        sys.exit("use the exact private repository name with admin access")
    if not a.trusted_writer:
        trust.owner_only(project, command)
    else:
        trust.verify(project, a.writers, command)
    command(["gh", "api", f"repos/{project}/actions/runners", "--silent"])


def wait_for_health(a, base, action_word):
    prefix = f"ci-{a.host}"
    health = [sys.executable, "-IB", str(base / "controller/runner-health.py")]
    deadline = time.monotonic() + 150
    while True:
        try:
            report = command(health)
        except subprocess.CalledProcessError as error:
            if error.returncode != 1 or not error.output:
                raise
            report = error.output.strip()
        states = json.loads(report)
        if all(states.get(role) in {"busy", "idle"} for role in a.roles):
            print(f"Worker {action_word}. GitHub reports {report}")
            return
        if time.monotonic() >= deadline:
            sys.exit(
                f"Registration pending {report}. Inspect journalctl --user -u '{prefix}-worker@*'"
            )
        time.sleep(5)


def install(a):
    for project in sorted(set(a.roles.values())):
        check_repo(project, a)
    if (
        command(["loginctl", "show-user", str(os.getuid()), "-p", "Linger", "--value"])
        != "yes"
    ):
        sys.exit("enable user lingering on the controller first")
    base = Path.home() / ".local/share/runr" / a.host
    command(["systemctl", "--user", "show", "--property=Version"])
    if a.bootstrap:
        prepare(a, base)
    pin_node(a)
    files = bundle(a)
    unitdir = Path.home() / ".config/systemd/user"
    links = {unitdir / Path(k).name: base / k for k in files if k.startswith("units/")}
    for link, source in links.items():
        if link.is_symlink() and link.readlink() == source and base.exists():
            continue
        if link.is_symlink() or link.exists():
            sys.exit(f"conflicting unit {link}")
    stage(base, files)
    ssh = ["tailscale", "ssh", f"{a.user}@{a.ip}"]
    check = (
        f'test "$(tailscale ip -4)" = "{a.ip}" && '
        'test "$(docker context show)" = default && test -z "$DOCKER_HOST" && '
        "docker info >/dev/null"
    )
    if a.bootstrap:
        command(
            ssh
            + [f'test "$(tailscale ip -4)" = "{a.ip}" && ! id -nG | grep -qw docker']
        )
        worker_cmd = provider_ssh(a, "bash -s -- install-ci-worker")
        worker_cmd[-1] = f'test "$(tailscale ip -4)" = "{a.ip}" && ' + worker_cmd[-1]
    else:
        worker_cmd = ssh + [check + " && sudo -n bash -s -- install-ci-worker"]
    script = files["install-worker.sh"]
    result = command(worker_cmd, input=script)
    if result not in {"installed", "unchanged"}:
        sys.exit("unexpected worker response, check its installation before continuing")
    if a.bootstrap:
        access.secure(a.bootstrap, a.ip, command)
    prefix = f"ci-{a.host}"
    services = [f"{prefix}-worker@{role}.service" for role in a.roles]
    services.append(f"{prefix}-health.timer")
    ctl = ["systemctl", "--user"]
    if result == "installed" or any(not link.is_symlink() for link in links):
        unitdir.mkdir(parents=True, exist_ok=True)
        for link, source in links.items():
            if not link.is_symlink():
                link.symlink_to(source)
        command(ctl + ["daemon-reload"])
        command(ctl + ["enable", "--now", *services])
    for service in services:
        command(ctl + ["is-enabled", "--quiet", service])
        command(ctl + ["is-active", "--quiet", service])
    wait_for_health(a, base, result)


def upgrade(a):
    base = Path.home() / ".local/share/runr" / a.host
    load_saved_target(base, a)
    old_node = saved_node_id(base)
    if old_node:
        a.node_id = old_node
    files = bundle(a)
    changes = diff_bundle(base, files)
    if not a.apply:
        if not any(changes.values()):
            print(f"{base} is already up to date.")
            return
        for key in ("added", "changed", "removed"):
            if changes[key]:
                print(f"{key.capitalize()}: {', '.join(changes[key])}")
        print(
            "Offline upgrade preview only. Pass --apply to upgrade the controller and worker."
        )
        return

    for project in sorted(set(a.roles.values())):
        check_repo(project, a)
    if (
        command(["loginctl", "show-user", str(os.getuid()), "-p", "Linger", "--value"])
        != "yes"
    ):
        sys.exit("enable user lingering on the controller first")
    command(["systemctl", "--user", "show", "--property=Version"])
    pin_node(a)
    if old_node and a.node_id != old_node:
        sys.exit("Worker Tailscale node ID changed; refusing in-place upgrade")
    files = bundle(a)
    admin_user = a.admin or a.user
    if admin_user == "ciworker":
        sys.exit(
            "Bootstrapped hosts restrict ciworker. Pass --admin USER (for example --admin root) with --upgrade --apply."
        )
    prefix_cmd = "" if admin_user == "root" else "sudo -n "
    remote_cmd = (
        f'test "$(tailscale ip -4)" = "{a.ip}" && '
        f"{prefix_cmd}bash -s -- upgrade-ci-worker"
    )
    result = command(
        ["tailscale", "ssh", f"{admin_user}@{a.ip}", remote_cmd],
        input=files["install-worker.sh"],
    )
    if result != "upgraded":
        sys.exit("Unexpected worker upgrade response")

    resolved, _ = _verified_controller_dir(a)
    if resolved is None:
        sys.exit(f"No existing installation found at {base}")
    backup = resolved.parent / f".{a.host}.prev.{secrets.token_hex(6)}"
    if backup.exists() or backup.is_symlink():
        sys.exit(f"Refusing existing backup path: {backup}")
    with tempfile.TemporaryDirectory(dir=resolved.parent) as temp:
        for name, content in files.items():
            path = Path(temp) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        resolved.rename(backup)
        try:
            Path(temp).rename(resolved)
        except OSError:
            backup.rename(resolved)
            raise
    if (
        backup.is_symlink()
        or backup.resolve().parent != resolved.parent
        or backup.stat().st_uid != os.getuid()
    ):
        sys.exit(f"Refusing to delete unexpected backup path: {backup}")
    shutil.rmtree(backup)

    unitdir = Path.home() / ".config/systemd/user"
    unitdir.mkdir(parents=True, exist_ok=True)
    links = {unitdir / Path(k).name: base / k for k in files if k.startswith("units/")}
    for link, source in links.items():
        if not link.is_symlink():
            link.symlink_to(source)
    prefix = f"ci-{a.host}"
    services = [f"{prefix}-worker@{role}.service" for role in a.roles]
    services.append(f"{prefix}-health.timer")
    ctl = ["systemctl", "--user"]
    command(ctl + ["daemon-reload"])
    if "browser" not in a.roles:
        try:
            command(ctl + ["disable", "--now", f"{prefix}-worker@browser.service"])
        except subprocess.CalledProcessError:
            pass
    command(ctl + ["enable", "--now", *services])
    command(ctl + ["restart", *[f"{prefix}-worker@{role}.service" for role in a.roles]])
    for service in services:
        command(ctl + ["is-enabled", "--quiet", service])
        command(ctl + ["is-active", "--quiet", service])
    wait_for_health(a, base, "upgraded")


def retire(a):
    base = Path.home() / ".local/share/runr" / a.host
    prefix = f"ci-{a.host}"
    unitdir = Path.home() / ".config/systemd/user"
    services = [
        f"{prefix}-worker@{role}.service" for role in ("general", "db", "browser")
    ]
    services.append(f"{prefix}-health.timer")
    unit_files = [
        unitdir / f"{prefix}-worker@.service",
        unitdir / f"{prefix}-health.service",
        unitdir / f"{prefix}-health.timer",
    ]
    if not a.apply:
        print(f"Retire plan for {a.host}:")
        print(f"  Stop/disable controller units: {', '.join(services)}")
        print(f"  Remove controller directory: {base}")
        print(
            f"  Delete offline {prefix}-* runners in {', '.join(sorted(set(a.roles.values())))}"
        )
        print("  Worker cleanup (run on worker after active jobs finish):")
        print("    sudo systemctl disable --now ci-images.timer ci-guard.service")
        print(
            "    sudo rm -rf /opt/ci-worker /var/lib/ci-worker /usr/local/sbin/ci-control"
        )
        print("Offline preview only. Pass --apply to retire controller services.")
        return

    resolved, _ = _verified_controller_dir(a)
    expected_root = (Path.home() / ".local/share/runr").resolve()
    expected_base = resolved if resolved is not None else expected_root / a.host

    ctl = ["systemctl", "--user"]
    for service in services:
        try:
            command(ctl + ["disable", "--now", service])
        except subprocess.CalledProcessError:
            pass
    for link in unit_files:
        if link.is_symlink():
            link_target = (link.parent / link.readlink()).resolve()
            if (
                link_target.is_relative_to(expected_base)
                and link_target != expected_base
            ):
                link.unlink()
    command(ctl + ["daemon-reload"])

    for repo in sorted(set(a.roles.values())):
        runners = github.list_runners(repo, gh=command)
        busy = [r for r in runners if r["name"].startswith(prefix + "-") and r["busy"]]
        if busy:
            names = ", ".join(r["name"] for r in busy)
            print(
                f"Warning: active busy runners remain in {repo}: {names}",
                file=sys.stderr,
            )
        removed = github.cleanup_stale(
            repo, prefixes=(prefix + "-",), apply=True, gh=command
        )
        print(
            f"Deleted {len(removed['deleted'])} offline {prefix}-* runners in {repo}."
        )

    if resolved is not None:
        shutil.rmtree(resolved)
        print(f"Removed {resolved}")
    print(
        "Controller retired. Once jobs drain, clean /opt/ci-worker and /var/lib/ci-worker on the worker."
    )


def main(argv=None):
    a = arguments(argv)
    if a.retire:
        retire(a)
        return
    if a.upgrade:
        upgrade(a)
        return
    print(f"Target {a.user}@{a.host}  Repository {a.repo}", flush=True)
    if a.bootstrap:
        print(f"Bootstrap via {a.bootstrap}", flush=True)
    for role, label in a.labels.items():
        selector = config.runs_on({"label": label, "arch": a.arch})
        print(f"{role}  {a.roles[role]}  {selector}")
    if a.bootstrap:
        print("This blocks public SSH on port 22 after the Tailscale sign-in check.")
    if a.apply:
        install(a)
        return
    if a.output:
        stage(a.output, bundle(a))
    else:
        print(
            "Offline preview only. Use --output DIR to review files or --apply to install."
        )


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(
            f"{error.cmd[0]} exited with status {error.returncode}. Check the error above."
        )
    except (ValueError, OSError) as error:
        sys.exit(str(error))
