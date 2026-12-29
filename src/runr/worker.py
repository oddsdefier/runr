#!/usr/bin/env python3
"""Standalone temporary worker. Uses only the Python standard library."""

import base64
import hashlib
import ipaddress
import json
import os
import platform
import re
import shutil
import signal
import socket
import ssl
import subprocess
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

MAX_RUNNER_ARCHIVE_BYTES = 512 * 1024 * 1024


class _HTTPSOnlyRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        if urllib.parse.urlparse(resolved).scheme != "https":
            raise ValueError("Refusing non-HTTPS redirect")
        return super().redirect_request(req, fp, code, msg, headers, resolved)


def _open_https(url, timeout=60):
    if urllib.parse.urlparse(url).scheme != "https":
        raise ValueError("Expected an HTTPS URL")
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    opener = urllib.request.build_opener(
        _HTTPSOnlyRedirectHandler, urllib.request.HTTPSHandler(context=ctx)
    )
    return opener.open(url, timeout=timeout)


def decode(ticket):
    data = json.loads(base64.urlsafe_b64decode(ticket))
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("host"), str)
        or type(data.get("port")) is not int
        or not (1 <= data["port"] <= 65535)
        or not isinstance(data.get("cert"), str)
        or not data["cert"]
        or not isinstance(data.get("secret"), str)
        or not data["secret"]
    ):
        raise ValueError("Invalid invitation payload")
    if data["host"] != "127.0.0.1" and ipaddress.ip_address(
        data["host"]
    ) not in ipaddress.ip_network("100.64.0.0/10"):
        raise ValueError("Expected a private controller")
    return data


def receive(ticket, caps):
    data = decode(ticket)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_verify_locations(cadata=data["cert"])
    with (
        socket.create_connection((data["host"], data["port"]), timeout=10) as conn,
        ctx.wrap_socket(conn, server_hostname=data["host"]) as tls,
    ):
        tls.sendall(
            json.dumps({"secret": data["secret"], "caps": caps}).encode() + b"\n"
        )
        tls.settimeout(900)
        with tls.makefile("rb") as reader:
            while True:
                line = reader.readline(262144)
                if not line:
                    raise ValueError("Invitation rejected or no job available")
                reply = json.loads(line)
                if not isinstance(reply, dict):
                    raise ValueError("Invalid controller reply")
                if reply.get("ping") is not True:
                    return reply["jit"]
                tls.sendall(b"1")


VERSION = "2.339.1"
DIGESTS = {
    "x86_64": (
        "x64",
        "54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f",
    ),
    "aarch64": (
        "arm64",
        "e281e58381a03c67a5f4387b0323ac57c879e24872a46e14570b1ef0690f49d0",
    ),
}
DIGEST = DIGESTS["x86_64"][1]
ARCH_MAP = {"x64": "x86_64", "arm64": "aarch64"}


def _free_gib(path):
    target = Path(path)
    while True:
        try:
            return shutil.disk_usage(target).free // 2**30
        except OSError:
            if target.parent == target:
                return 0
            target = target.parent


_BLOCKED_WORK_TOP = frozenset(
    {
        "etc",
        "proc",
        "sys",
        "dev",
        "boot",
        "usr",
        "bin",
        "sbin",
        "lib",
        "lib64",
        "root",
        "run",
    }
)
_BLOCKED_WORK_PREFIXES = (
    ("var", "run"),
    ("var", "lib", "docker"),
)


def validate_work_dir(path):
    if (
        not isinstance(path, str)
        or not path
        or not path.startswith("/")
        or "\x00" in path
        or ":" in path
        or any(c.isspace() for c in path)
    ):
        raise ValueError("work_dir must be an absolute POSIX host path without colons")
    if "//" in path or not re.fullmatch(r"/[A-Za-z0-9._/-]+", path):
        raise ValueError("work_dir contains unsupported characters")
    cleaned = path.rstrip("/")
    parts = [part for part in cleaned.split("/") if part]
    if len(parts) < 2 or any(part in (".", "..") for part in parts):
        raise ValueError(
            "work_dir must be a dedicated subdirectory at least two levels below '/'"
        )
    if parts[0] in _BLOCKED_WORK_TOP or any(
        tuple(parts[: len(prefix)]) == prefix for prefix in _BLOCKED_WORK_PREFIXES
    ):
        raise ValueError(f"Refusing protected system path for work_dir: {cleaned}")
    return "/" + "/".join(parts)


def _check_work_dir_symlinks(base):
    if base.is_symlink():
        raise ValueError(f"Refusing symlinked work_dir: {base}")
    cur = base
    while cur != cur.parent:
        if cur.exists() and cur.is_symlink() and str(cur) not in ("/tmp", "/var"):
            raise ValueError(f"Refusing symlink in work_dir path: {cur}")
        cur = cur.parent


def _runner_uid_gid(image, run):
    try:
        res = run(
            [
                "docker",
                "run",
                "--rm",
                "--network=none",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=64",
                "--user=runner",
                "--entrypoint=/bin/sh",
                image,
                "-ec",
                'printf "%s %s\\n" "$(id -u)" "$(id -g)"',
            ],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=20,
        )
        out = getattr(res, "stdout", "")
        if isinstance(out, str):
            pieces = out.strip().split()
            if len(pieces) == 2 and all(p.isdigit() for p in pieces):
                return int(pieces[0]), int(pieces[1])
    except (OSError, subprocess.SubprocessError):
        pass
    return 1001, 1001


def _prepare_job_dir(work_dir, container_name, image, run):
    base = Path(validate_work_dir(work_dir))
    _check_work_dir_symlinks(base)
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.is_symlink() or not base.is_dir():
        raise ValueError(f"work_dir must be a real directory: {base}")
    validate_work_dir(str(base.resolve()))
    prefix = f"{container_name}-" if container_name else "runr-job-"
    job_dir = Path(tempfile.mkdtemp(prefix=prefix, dir=base))
    subdirs = {}
    extra_groups = []
    if os.geteuid() == 0:
        r_uid, r_gid = _runner_uid_gid(image, run)
        for name in ("work", "cache", "tmp"):
            sub = job_dir / name
            sub.mkdir(mode=0o700)
            os.chown(sub, r_uid, r_gid)
            subdirs[name] = sub
    else:
        egid = os.getegid()
        if egid != 0:
            extra_groups.append(str(egid))
        for name in ("work", "cache", "tmp"):
            sub = job_dir / name
            sub.mkdir(mode=0o700)
            os.chmod(sub, 0o2770)  # noqa: S103 - Inside 0700 job_dir; group-only for container --group-add.
            subdirs[name] = sub
    return job_dir, subdirs, extra_groups


def _cleanup_job_dir(job_dir, subdirs, image, extra_groups, run):
    if not job_dir.exists():
        return
    try:
        shutil.rmtree(job_dir)
        return
    except OSError:
        pass
    cleanup_cmd = [
        "docker",
        "run",
        "--rm",
        "--network=none",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--pids-limit=128",
        "--user=runner",
    ]
    for gid in extra_groups:
        cleanup_cmd.extend(["--group-add", gid])
    mounted = []
    for name in ("work", "cache", "tmp"):
        sub = subdirs[name]
        if sub.exists():
            cleanup_cmd.extend(["-v", f"{sub}:/cleanup/{name}"])
            mounted.append(f"/cleanup/{name}")
    if mounted:
        targets = " ".join(mounted)
        globs = " ".join(f"{m}/* {m}/.[!.]* {m}/..?*" for m in mounted)
        cleanup_cmd.extend(
            [
                "--entrypoint=/bin/sh",
                image,
                "-ec",
                f"chmod -R u+w {targets} 2>/dev/null || true; rm -rf {globs}",
            ]
        )
        try:
            run(
                cleanup_cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=60,
            )
        except (OSError, subprocess.SubprocessError):
            pass
    shutil.rmtree(job_dir, ignore_errors=False)


_REQUIRED_EGRESS = {
    ipaddress.ip_network(cidr)
    for cidr in (
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.0.0.0/24",
        "192.168.0.0/16",
        "198.18.0.0/15",
        "224.0.0.0/4",
        "240.0.0.0/4",
        "::/128",
        "::1/128",
        "::ffff:0:0/96",
        "64:ff9b::/96",
        "64:ff9b:1::/48",
        "100::/64",
        "fc00::/7",
        "fe80::/10",
        "fec0::/10",
        "ff00::/8",
    )
}


def _parse_nft_chains(rules):
    chains = {}
    current = None
    depth = 0
    for raw in rules.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if current is None:
            match = re.match(r"^chain\s+([A-Za-z0-9_.-]+)\s*\{(.*)$", line)
            if match:
                current = match.group(1)
                chains[current] = []
                depth = 1 + match.group(2).count("{") - match.group(2).count("}")
                if depth <= 0:
                    current = None
            continue
        depth += line.count("{") - line.count("}")
        if depth <= 0:
            body = line.rstrip("}").strip()
            if body:
                chains[current].append(body)
            current = None
        else:
            chains[current].append(line)
    return chains


def _guard_rules(lines):
    for line in lines:
        yield re.sub(r"\bcounter(?: packets \d+ bytes \d+)? ", "", line)


def _input_chain_isolates_bridges(lines):
    hooked = default_drop = False
    dropped = set()
    for line in _guard_rules(lines):
        if re.fullmatch(
            r"type filter hook input priority [^;]+; policy (accept|drop);", line
        ):
            hooked = True
            default_drop = "policy drop" in line
        elif line in (
            'iifname "lo" accept',
            "ct state established,related accept",
            "drop",
        ):
            continue
        elif match := re.fullmatch(r'iifname "(docker0|br-\*)" drop', line):
            dropped.add(match[1])
        else:
            return False
    return hooked and (default_drop or len(dropped) == 2)


def _egress_chain_blocks_private(lines):
    blocked_v4 = []
    blocked_v6 = []
    tailscale = False
    for line in _guard_rules(lines):
        if line == 'oifname "tailscale0" drop':
            tailscale = True
            continue
        match = re.fullmatch(r"(ip6?) daddr (?:\{ ([^{}]+) \}|(\S+)) drop", line)
        if not match:
            return False
        want_v6 = match[1] == "ip6"
        bucket = blocked_v6 if want_v6 else blocked_v4
        for item in (match[2] or match[3]).split(","):
            entry = item.strip()
            try:
                if "-" in entry:
                    start_raw, end_raw = entry.split("-", 1)
                    start = ipaddress.ip_address(start_raw.strip())
                    end = ipaddress.ip_address(end_raw.strip())
                    if (
                        (start.version == 6) != want_v6
                        or start.version != end.version
                        or start > end
                    ):
                        return False
                    bucket.extend(ipaddress.summarize_address_range(start, end))
                else:
                    network = ipaddress.ip_network(entry)
                    if (network.version == 6) != want_v6:
                        return False
                    bucket.append(network)
            except ValueError:
                return False
    if not tailscale:
        return False
    v4 = list(ipaddress.collapse_addresses(blocked_v4))
    v6 = list(ipaddress.collapse_addresses(blocked_v6))
    return all(
        any(req.subnet_of(net) for net in (v6 if req.version == 6 else v4))
        for req in _REQUIRED_EGRESS
    )


def _forward_chain_isolates_bridges(lines, chains):
    hooked = default_drop = False
    egress = set()
    inbound = set()
    for line in _guard_rules(lines):
        if re.fullmatch(
            r"type filter hook forward priority [^;]+; policy (accept|drop);", line
        ):
            hooked = True
            default_drop = "policy drop" in line
        elif match := re.fullmatch(r'iifname "(docker0|br-\*)" jump ([\w.-]+)', line):
            if not _egress_chain_blocks_private(chains.get(match[2], ())):
                return False
            egress.add(match[1])
        elif match := re.fullmatch(
            r'oifname "(docker0|br-\*)" ct state new drop', line
        ):
            inbound.add(match[1])
        else:
            return False
    return hooked and len(egress) == 2 and (default_drop or len(inbound) == 2)


def _has_bridge_guard(rules):
    chains = _parse_nft_chains(rules)
    if not chains:
        return False
    has_input = any(_input_chain_isolates_bridges(lines) for lines in chains.values())
    has_forward = any(
        _forward_chain_isolates_bridges(lines, chains) for lines in chains.values()
    )
    return has_input and has_forward


def _ci_guard_active():
    env = dict(os.environ)
    path = env.get("PATH", "/usr/bin:/bin")
    for extra in ("/usr/sbin", "/sbin"):
        if extra not in path.split(":"):
            path = f"{path}:{extra}"
    env["PATH"] = path
    prefix = ["nft"] if os.geteuid() == 0 else ["sudo", "-n", "nft"]

    def run_nft(*args):
        return subprocess.check_output(
            [*prefix, *args], stderr=subprocess.DEVNULL, text=True, timeout=6, env=env
        )

    try:
        if _has_bridge_guard(run_nft("list", "table", "inet", "ci_guard")):
            return True
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        tables = run_nft("list", "tables")
    except (OSError, subprocess.SubprocessError):
        return False
    for line in tables.splitlines():
        match = re.fullmatch(r"\s*table\s+inet\s+([A-Za-z0-9_.-]+)\s*", line)
        if not match or match.group(1) == "ci_guard":
            continue
        try:
            if _has_bridge_guard(run_nft("list", "table", "inet", match.group(1))):
                return True
        except (OSError, subprocess.SubprocessError):
            continue
    return False


def probe(work_dir=None):
    def works(command):
        try:
            output = subprocess.check_output(
                command, stderr=subprocess.DEVNULL, timeout=6
            )
            return command[0] != "nvidia-smi" or b"GPU 0:" in output
        except (OSError, subprocess.SubprocessError):
            return False

    has_docker = works(["docker", "info"])
    disk_path = "/tmp"
    if work_dir is not None:
        disk_path = validate_work_dir(work_dir)
    elif has_docker:
        disk_path = "/var/lib/docker"
        try:
            root = subprocess.check_output(
                ["docker", "info", "--format", "{{.DockerRootDir}}"],
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=6,
            ).strip()
            if root:
                disk_path = root
        except (OSError, subprocess.SubprocessError):
            pass

    cpu = len(os.sched_getaffinity(0))
    ram = (
        int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])
        * 1024
    )
    cg = Path("/sys/fs/cgroup")
    if (cg / "cpu.max").exists():
        quota, period = (cg / "cpu.max").read_text().split()
        if quota != "max":
            cpu = min(cpu, int(quota) // int(period))
    if (cg / "memory.max").exists():
        limit = (cg / "memory.max").read_text().strip()
        if limit != "max":
            ram = min(ram, int(limit) - int((cg / "memory.current").read_text()))
    return {
        "cpu": cpu,
        "ram_gib": max(0, ram // 2**30),
        "disk_gib": _free_gib(disk_path),
        "gpu": works(["nvidia-smi", "-L"]),
        "docker": has_docker,
        "ci_guard": _ci_guard_active(),
        "arch": platform.machine() if platform.system() == "Linux" else "unsupported",
    }


def prepare(directory):
    arch = platform.machine()
    if arch not in DIGESTS:
        raise ValueError(f"Unsupported architecture: {arch}")
    runner_arch, expected = DIGESTS[arch]
    name = f"actions-runner-linux-{runner_arch}-{VERSION}.tar.gz"
    url = f"https://github.com/actions/runner/releases/download/v{VERSION}/{name}"
    with (
        tempfile.TemporaryFile() as archive,
        _open_https(url, timeout=60) as source,
    ):
        digest = hashlib.sha256()
        total = 0
        for block in iter(lambda: source.read(1024 * 1024), b""):
            total += len(block)
            if total > MAX_RUNNER_ARCHIVE_BYTES:
                raise ValueError("Runner archive exceeds size limit")
            digest.update(block)
            archive.write(block)
        if digest.hexdigest() != expected:
            raise ValueError("Runner download failed checksum verification")
        archive.seek(0)
        with tarfile.open(fileobj=archive, mode="r:gz") as bundle:
            bundle.extractall(directory, filter="data")
    if os.geteuid() == 0:
        for item in directory.rglob("*"):
            os.chown(item, 65534, 65534, follow_symlinks=False)
        os.chown(directory, 65534, 65534)
    result = subprocess.check_output(
        [directory / "bin/Runner.Listener", "--version"],
        cwd=directory,
        text=True,
        timeout=20,
        env=runtime_env(directory),
        **identity(),
    )
    if result.strip() != VERSION:
        raise ValueError("Unexpected Actions runner version")


def identity():
    return (
        {"user": 65534, "group": 65534, "extra_groups": []} if os.geteuid() == 0 else {}
    )


def runtime_env(directory):
    return {
        "HOME": str(directory),
        "PATH": "/usr/local/cuda/bin:/usr/local/bin:/usr/bin:/bin",
        "LANG": "C.UTF-8",
    }


def launch(directory, jit, run=subprocess.run):
    env = runtime_env(directory)
    env["ACTIONS_RUNNER_INPUT_JITCONFIG"] = jit
    run(
        [directory / "bin/Runner.Listener", "run"],
        cwd=directory,
        env=env,
        check=True,
        stdin=subprocess.DEVNULL,
        **identity(),
    )


def validate_repo(repo):
    if not isinstance(repo, str) or not re.fullmatch(
        r"[a-zA-Z0-9][a-zA-Z0-9-]{0,38}/[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,99}", repo
    ):
        raise ValueError("Expected owner/repository")
    return repo.split("/")[0]


def reserved_label(label):
    return label.startswith("colab-") or label in {
        "linux",
        "x64",
        "self-hosted",
        "single-job",
        "windows",
        "macos",
        "arm",
        "arm64",
    }


def image_key(pool):
    profile = pool["image"]
    if profile == "custom":
        digest = pool.get("dockerfile_hash", "")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{12}", digest):
            raise ValueError("Custom image requires a valid dockerfile_hash")
        return f"custom-{digest}"
    if profile not in ("general", "browser"):
        raise ValueError("Unknown image profile")
    return profile


def validate_pool(pool):
    validate_repo(pool["repo"])
    label = pool["label"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,31}", label) or reserved_label(label):
        raise ValueError(
            f"Invalid or reserved label {label!r}. Choose a short, distinct pool name in pools.json."
        )
    arch = pool.get("arch", "x64")
    if (
        pool["image"] not in ("general", "browser", "custom")
        or arch not in ARCH_MAP
        or type(pool["gpu"]) is not bool
        or any(
            type(pool[k]) is not int or pool[k] < 1
            for k in ("cpu", "ram_gib", "disk_gib")
        )
    ):
        raise ValueError(
            "Use image general, browser or custom, arch x64 or arm64, positive integer limits and a boolean gpu flag"
        )
    key = image_key(pool)
    writers = pool.get("trusted_writers")
    if writers is not None:
        if (
            not isinstance(writers, list)
            or not writers
            or any(
                not isinstance(w, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,39}", w)
                for w in writers
            )
        ):
            raise ValueError("Use valid GitHub logins for trusted_writers")
    return key


def validate(pool, caps):
    project = validate_pool(pool)
    expected_arch = ARCH_MAP[pool.get("arch", "x64")]
    if (
        caps["arch"] != expected_arch
        or (pool["gpu"] and caps["gpu"] is not True)
        or any(
            type(caps[k]) is not int or caps[k] < pool[k]
            for k in ("cpu", "ram_gib", "disk_gib")
        )
    ):
        raise ValueError("Invalid pool or insufficient resources")
    return project


def image_tag(profile):
    if profile not in ("general", "browser") and not re.fullmatch(
        r"custom-[0-9a-f]{12}", profile
    ):
        raise ValueError("Unknown image profile")
    return f"runr-{profile}:{VERSION}"


def _find_recipe(profile):
    base = Path(__file__).resolve().parent
    filename = f"{profile}.Dockerfile"
    for candidate in (
        base / "images" / filename,
        base / "assets" / "images" / filename,
    ):
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"Dockerfile not found for image profile {profile!r}")


def prepare_image(profile, run=subprocess.run):
    image = image_tag(profile)
    recipe = None
    expected_hash = None
    try:
        recipe = _find_recipe(profile)
        expected_hash = hashlib.sha256(recipe.read_bytes()).hexdigest()
    except FileNotFoundError:
        recipe = None
    needs_build = False
    try:
        inspected = run(
            [
                "docker",
                "image",
                "inspect",
                image,
                "--format",
                '{{index .Config.Labels "runr.recipe_sha256"}}',
            ],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        out = getattr(inspected, "stdout", None)
        if expected_hash is not None and isinstance(out, str):
            if out.strip() != expected_hash:
                needs_build = True
    except subprocess.CalledProcessError as error:
        if error.returncode != 1:
            raise
        needs_build = True
    if needs_build:
        if recipe is None:
            recipe = _find_recipe(profile)
            expected_hash = hashlib.sha256(recipe.read_bytes()).hexdigest()
        with tempfile.TemporaryDirectory() as context:
            shutil.copyfile(recipe, Path(context) / "Dockerfile")
            cmd = [
                "docker",
                "build",
                "--build-arg",
                f"RUNNER_VERSION={VERSION}",
                "--label",
                f"runr.recipe_sha256={expected_hash}",
                "-t",
                image,
                context,
            ]
            run(cmd, check=True, stdout=subprocess.DEVNULL)
    return image


def _container_running(cname, run):
    try:
        res = run(
            ["docker", "inspect", "--format", "{{.State.Running}}", cname],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if res.returncode:
        if re.search(
            r"No such (object|container): " + re.escape(cname) + r"$", res.stderr or ""
        ):
            return False
        return None
    return {"true": True, "false": False}.get((res.stdout or "").strip())


def _force_remove_container(cname, run):
    try:
        run(
            ["docker", "rm", "-f", cname],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        pass


def join(ticket, caps, mode, run=subprocess.run):
    manual = ticket.startswith("{")
    data = json.loads(ticket) if manual else decode(ticket)
    pool = data["pool"]
    project = validate(pool, caps)

    def registration():
        jit = data["jit"] if manual else receive(ticket, caps)
        if not isinstance(jit, str) or not jit or any(c.isspace() for c in jit):
            raise ValueError("Invalid registration")
        return jit

    if mode == "docker":
        if not caps["docker"]:
            raise ValueError("Docker unavailable")
        cname = data.get("container_name")
        if cname is not None and (
            not isinstance(cname, str)
            or not re.fullmatch(r"runr-[0-9a-f]{12,32}", cname)
        ):
            raise ValueError("Invalid container name")
        member_name = data.get("member_name")
        if member_name is not None and (
            not isinstance(member_name, str)
            or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,39}", member_name)
        ):
            raise ValueError("Invalid member name")
        timeout_seconds = data.get("timeout_seconds")
        if timeout_seconds is not None and (
            type(timeout_seconds) is not int or timeout_seconds < 1
        ):
            raise ValueError("Invalid timeout_seconds")
        work_dir = data.get("work_dir")
        if work_dir is not None:
            work_dir = validate_work_dir(work_dir)
            _check_work_dir_symlinks(Path(work_dir))
            if cname is None:
                cname = "runr-" + os.urandom(12).hex()
        image = prepare_image(project, run)
        job_dir = None
        subdirs = None
        extra_groups = []
        needs_inspection = False
        if work_dir is not None:
            job_dir, subdirs, extra_groups = _prepare_job_dir(
                work_dir, cname, image, run
            )
        try:
            cmd = [
                "docker",
                "run",
                "--rm",
                "-i",
                "--init",
                "--pull=never",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=768",
                "--user=runner",
                f"--cpus={pool['cpu']}",
                f"--memory={pool['ram_gib']}g",
                f"--memory-swap={pool['ram_gib']}g",
                "--workdir=/home/runner",
                "--entrypoint=/bin/bash",
            ]
            for gid in extra_groups:
                cmd.extend(["--group-add", gid])
            if subdirs is not None:
                cmd.extend(
                    [
                        "-v",
                        f"{subdirs['work']}:/home/runner/_work",
                        "-v",
                        f"{subdirs['cache']}:/home/runner/.cache",
                        "-v",
                        f"{subdirs['tmp']}:/tmp",
                        "-e",
                        "XDG_CACHE_HOME=/home/runner/.cache",
                        "-e",
                        "TMPDIR=/tmp",
                        "-e",
                        "npm_config_cache=/home/runner/.cache/npm",
                    ]
                )
            if cname is not None:
                cmd.extend(
                    [
                        "--name",
                        cname,
                        "--label",
                        "runr.managed=1",
                        "--label",
                        f"runr.pool={pool['label']}",
                        "--label",
                        f"runr.repo={pool['repo']}",
                    ]
                )
                if member_name is not None:
                    cmd.extend(["--label", f"runr.member={member_name}"])
            if pool["gpu"]:
                cmd.extend(["--gpus", "all"])
            cmd.extend(
                [
                    image,
                    "-ec",
                    "read -r ACTIONS_RUNNER_INPUT_JITCONFIG; export ACTIONS_RUNNER_INPUT_JITCONFIG; exec ./bin/Runner.Listener run",
                ]
            )
            run_kwargs = {"input": registration() + "\n", "text": True, "check": True}
            if timeout_seconds is not None:
                run_kwargs["timeout"] = timeout_seconds
            old_hup = None
            if cname is not None and hasattr(signal, "SIGHUP"):
                try:
                    old_hup = signal.signal(signal.SIGHUP, signal.SIG_IGN)
                except ValueError:
                    old_hup = None
            started_at = time.monotonic()
            try:
                needs_inspection = True
                run(cmd, **run_kwargs)
                needs_inspection = False
            except subprocess.TimeoutExpired:
                if cname is not None:
                    _force_remove_container(cname, run)
                raise
            except (OSError, subprocess.CalledProcessError):
                if cname is not None and _container_running(cname, run):
                    wait_kwargs = {
                        "stdout": subprocess.DEVNULL,
                        "stderr": subprocess.DEVNULL,
                        "check": False,
                    }
                    if timeout_seconds is not None:
                        wait_kwargs["timeout"] = max(
                            1, int(timeout_seconds - (time.monotonic() - started_at))
                        )
                    try:
                        run(["docker", "wait", cname], **wait_kwargs)
                    except subprocess.TimeoutExpired:
                        _force_remove_container(cname, run)
                        raise
                    except (OSError, subprocess.SubprocessError):
                        pass
                raise
            finally:
                if old_hup is not None and hasattr(signal, "SIGHUP"):
                    try:
                        signal.signal(signal.SIGHUP, old_hup)
                    except ValueError:
                        pass
        finally:
            if (
                job_dir is not None
                and subdirs is not None
                and (not needs_inspection or _container_running(cname, run) is False)
            ):
                _cleanup_job_dir(job_dir, subdirs, image, extra_groups, run)
    elif mode == "native":
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            directory = Path(tmp)
            prepare(directory)
            launch(directory, registration(), run)
    else:
        raise ValueError("Choose docker or native")


def main(argv):
    import argparse
    import stat

    parser = argparse.ArgumentParser(prog="runr")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("probe")
    joiner = sub.add_parser("join")
    joiner.add_argument("--file", type=Path, required=True)
    joiner.add_argument("--mode", choices=["docker", "native"], default="docker")
    joiner.add_argument("--disposable", action="store_true")
    args = parser.parse_args(argv)
    caps = probe()
    print(json.dumps(caps), flush=True)
    if args.action == "probe":
        return
    if args.mode == "native" and not args.disposable:
        parser.error(
            "Native execution requires an isolated disposable VM and --disposable"
        )
    with os.fdopen(
        os.open(args.file, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    ) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_size > 262144
        ):
            parser.error("Use a private owner-only handoff file")
        ticket = stream.read().strip()
    join(ticket, caps, args.mode)


if __name__ == "__main__":
    import sys

    try:
        main(sys.argv[1:])
    except (
        ValueError,
        KeyError,
        TypeError,
        OSError,
        subprocess.SubprocessError,
        tarfile.TarError,
    ) as error:
        sys.exit(
            f"Worker stopped ({type(error).__name__}). Check the invitation, resources and runtime."
        )
