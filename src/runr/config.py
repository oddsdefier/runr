"""Pool configuration loading, validation, label generation, and workflow templates."""

import argparse
import hashlib
import json
import os
import stat
from pathlib import Path

from runr import PACKAGE_ROOT, worker

DEFAULTS = {
    "image": "general",
    "cpu": 2,
    "ram_gib": 4,
    "disk_gib": 6,
    "gpu": False,
    "arch": "x64",
}
MAX_DOCKERFILE_BYTES = 65536
MAX_CONFIG_BYTES = 262144


def checkout_root():
    parent = PACKAGE_ROOT.parent
    if parent.name == "src":
        return parent.parent
    return PACKAGE_ROOT


def config_path():
    if "RUNR_CONFIG" in os.environ:
        return Path(os.environ["RUNR_CONFIG"])
    local = checkout_root() / "pools.json"
    return local if local.is_file() else Path.home() / ".config/runr/pools.json"


def _read_regular_file(
    path, *, max_bytes, nofollow=True, require_non_empty=False, label="file"
):
    flags = os.O_RDONLY | os.O_NONBLOCK
    if nofollow:
        flags |= os.O_NOFOLLOW
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or (require_non_empty and info.st_size == 0)
            or info.st_size > max_bytes
        ):
            raise ValueError(
                f"{label} must be a {'non-empty ' if require_non_empty else ''}regular file <= {max_bytes} bytes: {path}"
            )
        raw = stream.read(max_bytes + 1)
    if (require_non_empty and not raw) or len(raw) > max_bytes:
        raise ValueError(
            f"{label} must be a {'non-empty ' if require_non_empty else ''}regular file <= {max_bytes} bytes: {path}"
        )
    return raw.decode("utf-8")


def _resolve_dockerfile(raw, base_dir):
    if not isinstance(raw, str) or not raw.strip() or "\x00" in raw:
        raise ValueError("Set dockerfile to a readable file path")
    rel = Path(raw)
    if rel.is_absolute():
        if rel.is_symlink():
            raise ValueError(f"Refusing symlinked dockerfile: {rel}")
        candidate = rel
    else:
        cur = base_dir.resolve()
        for part in rel.parts:
            if part == ".":
                continue
            if part == "..":
                cur = cur.parent
                continue
            cur = cur / part
            if cur.is_symlink():
                raise ValueError(f"Refusing symlink in dockerfile path: {cur}")
        candidate = cur
    content = _read_regular_file(
        candidate,
        max_bytes=MAX_DOCKERFILE_BYTES,
        nofollow=True,
        require_non_empty=True,
        label="Custom dockerfile",
    )
    digest = hashlib.sha256(content.encode()).hexdigest()[:12]
    return str(candidate), digest


def read_dockerfile(path, expected_hash):
    candidate = Path(path)
    if candidate.is_symlink():
        raise ValueError(f"Refusing symlinked dockerfile: {candidate}")
    content = _read_regular_file(
        candidate,
        max_bytes=MAX_DOCKERFILE_BYTES,
        nofollow=True,
        require_non_empty=True,
        label="Custom dockerfile",
    )
    digest = hashlib.sha256(content.encode()).hexdigest()[:12]
    if digest != expected_hash:
        raise ValueError(f"Custom dockerfile changed after load: {candidate}")
    return content


def load_pool(path, name, *, colab=False, trusted_writers=None):
    if "/" in name:
        settings = {"repo": name}
        name = name.partition("/")[2].lower()
    else:
        if not path.is_file():
            raise ValueError(f"Use OWNER/REPO or define pool {name!r} in {path}")
        pools = json.loads(
            _read_regular_file(
                path,
                max_bytes=MAX_CONFIG_BYTES,
                nofollow=False,
                label="Pool configuration",
            )
        )
        if not isinstance(pools, dict) or name not in pools:
            raise ValueError(
                f"Unknown pool {name!r} in {path}. You can also pass OWNER/REPO."
            )
        settings = pools[name]
        if not isinstance(settings, dict) or "repo" not in settings:
            raise ValueError(f"Set repo to OWNER/REPO for pool {name!r} in {path}")
        unknown = settings.keys() - {*DEFAULTS, "repo", "trusted_writers", "dockerfile"}
        if unknown:
            raise ValueError(
                f"Unknown fields in pool {name!r}: {', '.join(sorted(unknown))}"
            )
    pool = {**DEFAULTS, **settings, "label": name}
    if "dockerfile" in settings:
        if "image" in settings and settings["image"] != "custom":
            raise ValueError("Do not combine custom dockerfile with built-in image")
        resolved, digest = _resolve_dockerfile(
            settings["dockerfile"], path.resolve().parent
        )
        pool["image"] = "custom"
        pool["dockerfile"] = resolved
        pool["dockerfile_hash"] = digest
    if trusted_writers:
        pool["trusted_writers"] = sorted(set(trusted_writers))
    worker.validate_pool(pool)
    if colab:
        pool["exclusive_label"] = "colab-" + name
    return pool


def labels(pool):
    if "exclusive_label" in pool:
        return [pool["exclusive_label"]]
    return [
        "self-hosted",
        "linux",
        pool.get("arch", "x64"),
        "single-job",
        pool["label"],
    ]


def runs_on(pool):
    names = labels(pool)
    if len(names) == 1:
        return "runs-on: " + names[0]
    names[-1] = json.dumps(names[-1])
    return "runs-on: [" + ", ".join(names) + "]"


def no_job(pool, target):
    print(f"No matching queued job in {pool['repo']}. Skipping {target}.")
    who = "a trusted writer" if pool.get("trusted_writers") else "the repository owner"
    print(f"Use this runs-on line and queue the job as {who}.")
    print(runs_on(pool))


def workflow(pool):
    print(f"""name: Check runr
on: workflow_dispatch
permissions: {{}}
jobs:
  check:
    {runs_on(pool)}
    timeout-minutes: 5
    steps:
      - run: uname -sm""")


def workflow_main(argv):
    parser = argparse.ArgumentParser(
        prog="runr workflow",
        description="Print a test workflow without contacting GitHub.",
    )
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    args = parser.parse_args(argv)
    workflow(load_pool(config_path(), args.pool))
