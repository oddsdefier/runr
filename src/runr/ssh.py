"""Send one Docker job over a verified SSH connection."""

import argparse
import hashlib
import ipaddress
import json
import re
import shlex
import socket
import subprocess
import sys
from pathlib import Path

from runr import ASSETS, PACKAGE_ROOT, config, github, lock, safety, worker

REMOTE_WORKER = """
import hashlib, json, pathlib, runpy, subprocess, sys, tempfile, pwd, os
os.umask(0o077)
data = json.load(sys.stdin)
identity = pathlib.Path("/etc/machine-id").read_bytes()
if not identity.strip() or hashlib.sha256(identity).hexdigest() == data["controller"]:
    raise RuntimeError("Refusing to run jobs on the controller")
if pwd.getpwuid(os.getuid()).pw_name == "ciworker" or pathlib.Path("/opt/ci-worker").exists():
    raise RuntimeError("Refusing a permanent worker")
with tempfile.TemporaryDirectory() as tmp:
    root = pathlib.Path(tmp)
    (root/'images').mkdir()
    for name, source in data['files'].items():
        if not isinstance(name, str) or not isinstance(source, str):
            raise ValueError("Invalid worker payload")
        if name != 'worker.py' and not (
            name.startswith('images/') and '/' not in name[7:] and name[7:] not in ('', '.', '..')
        ):
            raise ValueError("Invalid worker payload path")
        (root/name).write_text(source)
    worker = runpy.run_path(str(root/'worker.py'))
    work_dir = data.get('work_dir')
    caps = worker['probe'](work_dir=work_dir) if work_dir is not None else worker['probe']()
    if 'ticket' in data:
        try:
            worker['join'](json.dumps(data['ticket']), caps, 'docker')
        except subprocess.TimeoutExpired:
            sys.exit(124)
    else:
        if not caps['docker']:
            raise RuntimeError("Docker unavailable")
        profiles = [worker['validate'](pool, caps) for pool in data['pools']]
        for profile in dict.fromkeys(profiles):
            worker['prepare_image'](profile)
        print(json.dumps(caps))
"""


def controller_id():
    return hashlib.sha256(Path("/etc/machine-id").read_bytes()).hexdigest()


def _recipe_source(pool, profile):
    if pool["image"] == "custom":
        return config.read_dockerfile(pool["dockerfile"], pool["dockerfile_hash"])
    return (ASSETS / "images" / f"{profile}.Dockerfile").read_text()


def _worker_payload(pools, *, work_dir=None):
    if work_dir is not None:
        work_dir = worker.validate_work_dir(work_dir)
    files = {"worker.py": (PACKAGE_ROOT / "worker.py").read_text()}
    for pool in pools:
        profile = worker.validate_pool(pool)
        recipe = f"images/{profile}.Dockerfile"
        if recipe not in files:
            files[recipe] = _recipe_source(pool, profile)
    wire_pools = [safety.wire_pool(pool) for pool in pools]
    data = {"files": files, "pools": wire_pools, "controller": controller_id()}
    if work_dir is not None:
        data["work_dir"] = work_dir
    return data, wire_pools, work_dir


def probe_host(ssh, pools, command, *, work_dir=None, timeout=None):
    """Probe remote host resources and pre-build required pool images."""
    data, _, _ = _worker_payload(pools, work_dir=work_dir)
    effective_timeout = timeout if timeout is not None else (1800 if pools else 45)
    return command(
        [*ssh, "python3 -IB -c " + shlex.quote(REMOTE_WORKER)],
        input=json.dumps(data),
        text=True,
        check=True,
        stdout=subprocess.PIPE,
        timeout=effective_timeout,
    )


def run_worker_job(
    ssh,
    pool,
    jit,
    command,
    *,
    container_name=None,
    timeout=None,
    work_dir=None,
    member_name=None,
    stream_to_stderr=False,
):
    """Run one disposable Docker worker job on a verified SSH host."""
    data, wire_pools, clean_work_dir = _worker_payload([pool], work_dir=work_dir)
    ticket = {"pool": wire_pools[0], "jit": jit}
    if container_name is not None:
        ticket["container_name"] = container_name
        if timeout is not None:
            ticket["timeout_seconds"] = int(timeout)
    if clean_work_dir is not None:
        ticket["work_dir"] = clean_work_dir
    if member_name is not None:
        ticket["member_name"] = member_name
    data["ticket"] = ticket
    effective_timeout = (
        int(timeout) + 90
        if timeout is not None and container_name is not None
        else (timeout if timeout is not None else 3600)
    )
    return command(
        [*ssh, "python3 -IB -c " + shlex.quote(REMOTE_WORKER)],
        input=json.dumps(data),
        text=True,
        check=True,
        stdout=sys.stderr if stream_to_stderr else None,
        timeout=effective_timeout,
    )


def send_worker(
    ssh,
    pools,
    command,
    jit=None,
    *,
    container_name=None,
    timeout=None,
    work_dir=None,
    member_name=None,
):
    if jit is None:
        return probe_host(ssh, pools, command, work_dir=work_dir, timeout=timeout)
    return run_worker_job(
        ssh,
        pools[0],
        jit,
        command,
        container_name=container_name,
        timeout=timeout,
        work_dir=work_dir,
        member_name=member_name,
        stream_to_stderr=container_name is not None,
    )


def validate_target(target):
    if not isinstance(target, str) or not target or any(c.isspace() for c in target):
        raise ValueError("Expected a verified SSH target")
    user, sep, host = target.rpartition("@")
    if sep:
        if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", user, re.ASCII):
            raise ValueError("Expected a verified SSH target")
    if user == "ciworker":
        raise ValueError("Refusing protected host or restricted ciworker account")
    raw_host = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    if ":" in raw_host:
        try:
            ip = ipaddress.IPv6Address(raw_host)
        except ValueError:
            raise ValueError("Expected a verified SSH target") from None
        mapped = ip.ipv4_mapped
        if (
            ip.is_loopback
            or ip.is_unspecified
            or ip.is_multicast
            or (
                mapped is not None
                and (mapped.is_loopback or mapped.is_unspecified or mapped.is_multicast)
            )
        ):
            raise ValueError("Refusing protected host or restricted ciworker account")
        return
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", host, re.ASCII):
        raise ValueError("Expected a verified SSH target")
    host = host.lower().rstrip(".")
    try:
        ipv4 = ipaddress.IPv4Address(host)
    except ValueError:
        ipv4 = None
    if (
        (
            ipv4 is not None
            and (ipv4.is_loopback or ipv4.is_unspecified or ipv4.is_multicast)
        )
        or host in {socket.gethostname().lower(), "localhost"}
        or host.startswith("localhost.")
    ):
        raise ValueError("Refusing protected host or restricted ciworker account")


def ssh_command(target, *, config_file=None):
    cmd = ["ssh"]
    if config_file is not None:
        cmd.extend(["-F", str(config_file)])
    cmd.extend(
        [
            "-T",
            "-a",
            "-x",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
            "-o",
            "ConnectTimeout=12",
            "-o",
            "ServerAliveInterval=30",
            "-o",
            "ServerAliveCountMax=3",
            "--",
            target,
        ]
    )
    return cmd


ELEVATE = (
    'sh -c \'if [ "$(id -u)" -eq 0 ]; then exec bash -s -- prepare-remote-host root; '
    'else exec sudo -n bash -s -- prepare-remote-host "$(id -un)"; fi\''
)


def prepare_script():
    template = (ASSETS / "prepare-host.sh").read_text()
    rules = (ASSETS / "guard.nft").read_text()
    return template.replace("# CI_GUARD_NFT", rules).replace(
        "CONTROLLER_HASH", controller_id()
    )


def prepare_host(ssh, command):
    prepared = command(
        [*ssh, ELEVATE],
        input=prepare_script(),
        text=True,
        check=True,
        stdout=subprocess.PIPE,
        timeout=600,
    )
    if prepared.stdout.strip() != "prepared":
        raise ValueError("Unexpected host preparation response")


def check_host(ssh, pools, command, *, work_dir=None):
    probe = probe_host(ssh, pools, command, work_dir=work_dir)
    caps = json.loads(probe.stdout)
    if caps.get("arch") not in ("x86_64", "aarch64") or caps.get("docker") is not True:
        raise ValueError("Host needs Linux x86_64/arm64 and Docker access")
    for pool in pools:
        worker.validate(pool, caps)
    return caps


def setup(
    target,
    pools=(),
    apply=False,
    command=subprocess.run,
    *,
    ssh_cmd=None,
    work_dir=None,
):
    if ssh_cmd is None:
        validate_target(target)
    projects = []
    for pool in pools:
        if "exclusive_label" in pool:
            raise ValueError("Expected a regular runner pool")
        project = worker.validate_pool(pool)
        if project not in projects:
            projects.append(project)
    images = [worker.image_tag(project) for project in projects]
    if not apply:
        return {"mode": "preview", "target": target, "images": images}
    cmd = ssh_command(target) if ssh_cmd is None else ssh_cmd
    prepare_host(cmd, command)
    caps = check_host(cmd, pools, command, work_dir=work_dir)
    return {"mode": "applied", "target": target, "caps": caps, "images": images}


def run(
    pool,
    target,
    queue=github.pending,
    issue=github.dispatch,
    command=subprocess.run,
    *,
    prepare=False,
    authorize=github.authorize,
):
    if "exclusive_label" in pool:
        raise ValueError("Expected a normal pool and verified SSH target")
    validate_target(target)
    job = queue(pool)
    if job is None:
        config.no_job(pool, "SSH")
        return
    if pool.get("trusted_writers"):
        authorize(pool["repo"], trusted_writers=pool["trusted_writers"])
    else:
        authorize(pool["repo"])

    ssh = ssh_command(target)
    if prepare:
        prepare_host(ssh, command)
    check_host(ssh, [pool], command)
    github.require_pending(pool, job, queue)
    registered = []
    jit = issue(
        pool,
        queue=queue,
        expected_job=job,
        wait=90,
        on_registered=registered.append,
    )
    try:
        run_worker_job(ssh, pool, jit, command)
    except BaseException:
        if registered:
            github.delete_runner(pool["repo"], registered[0])
        raise


def setup_main(argv):
    parser = argparse.ArgumentParser(prog="runr setup", allow_abbrev=False)
    path = config.config_path()
    parser.add_argument("target", help="verified SSH alias or user@host")
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="check resources and build the image (repeatable)",
    )
    parser.add_argument(
        "--apply", action="store_true", help="prepare the remote host over SSH"
    )
    args = parser.parse_args(argv)
    pools = [config.load_pool(path, name) for name in args.pool]
    result = setup(args.target, pools=pools, apply=args.apply)
    if result["mode"] == "preview":
        print(f"Target {args.target}")
        print(
            "Check Linux arch and install missing Python, Docker, BuildKit and nftables packages."
        )
        print("Setup can restart Docker and add a non-root login to the Docker group.")
        print("That group gives the login administrator access to the host.")
        print("Load the ci_guard firewall rules and check the host's resources.")
        for pool in pools:
            print(f"{pool['repo']}  {config.runs_on(pool)}")
        if result["images"]:
            print("Pre-build images: " + ", ".join(result["images"]))
        print("Offline preview only. Pass --apply to prepare the host.")
        return
    print(f"Prepared {args.target}: {json.dumps(result['caps'])}")
    if result["images"]:
        print("Ready images: " + ", ".join(result["images"]))
    print("Queue a workflow and run the matching command.")
    for name in args.pool or ["OWNER/REPO"]:
        print(shlex.join([sys.argv[0], "remote", name, args.target]))


def main(argv):
    parser = argparse.ArgumentParser(prog="runr remote", allow_abbrev=False)
    path = config.config_path()
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument("target", help="verified SSH alias or user@host")
    parser.add_argument(
        "--setup",
        action="store_true",
        help="install Docker and firewall rules on a dedicated host if a job is queued",
    )
    parser.add_argument(
        "--trusted-writer",
        action="append",
        default=[],
        help="allow reviewed GitHub writers on private repositories with forks disabled",
    )
    args = parser.parse_args(argv)
    pool = config.load_pool(
        path, args.pool, trusted_writers=args.trusted_writer or None
    )
    with lock.pool_lock(pool, scope=args.target):
        run(pool, args.target, prepare=args.setup)
