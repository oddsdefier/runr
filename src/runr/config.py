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


def _resolve_dockerfile(raw, base_dir):
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("Set dockerfile to a readable file path")
    candidate = Path(raw)
    if not candidate.is_absolute():
        candidate = (base_dir / candidate).resolve()
    else:
        candidate = candidate.resolve()
    with os.fdopen(
        os.open(candidate, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    ) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_size == 0
            or info.st_size > MAX_DOCKERFILE_BYTES
        ):
            raise ValueError(
                f"Custom dockerfile must be a non-empty regular file <= 64 KiB: {candidate}"
            )
        content = stream.read()
    digest = hashlib.sha256(content.encode()).hexdigest()[:12]
    return str(candidate), digest


def load_pool(path, name, *, colab=False, trusted_writers=None):
    if "/" in name:
        settings = {"repo": name}
        name = name.partition("/")[2].lower()
    else:
        if not path.is_file():
            raise ValueError(f"Use OWNER/REPO or define pool {name!r} in {path}")
        pools = json.loads(path.read_text())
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
