#!/usr/bin/env python3
"""Verify or synchronize pinned versions, hashes, and Colab worker digest from pins.json."""

import argparse
import hashlib
import json
import re
import ssl
import subprocess
import sys
import tomllib
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PINS_FILE = ROOT / "pins.json"
MAX_KEY_BYTES = 1024 * 1024


class _HTTPSOnlyRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        if urllib.parse.urlparse(resolved).scheme != "https":
            raise ValueError("Refusing non-HTTPS redirect")
        return super().redirect_request(req, fp, code, msg, headers, resolved)


def load_pins():
    return json.loads(PINS_FILE.read_text())


def worker_sha256():
    return hashlib.sha256((ROOT / "src/runr/worker.py").read_bytes()).hexdigest()


def _pin_rules(pins):
    app = pins["app_version"]
    runner = pins["actions_runner"]
    return (
        (
            "pyproject.toml",
            r'^version = "[^"]+"$',
            f'version = "{app}"',
            "pyproject.toml version",
        ),
        (
            "src/runr/__init__.py",
            r'^__version__ = "[^"]+"$',
            f'__version__ = "{app}"',
            "src/runr/__init__.py __version__",
        ),
        (
            "src/runr/worker.py",
            r'^VERSION = "[^"]+"$',
            f'VERSION = "{runner["version"]}"',
            "src/runr/worker.py VERSION",
        ),
        (
            "src/runr/worker.py",
            r'("x86_64": \(\s*"x64",\s*")[0-9a-f]{64}(")',
            rf"\g<1>{runner['sha256']['x86_64']}\g<2>",
            "src/runr/worker.py x86_64 digest",
        ),
        (
            "src/runr/worker.py",
            r'("aarch64": \(\s*"arm64",\s*")[0-9a-f]{64}(")',
            rf"\g<1>{runner['sha256']['aarch64']}\g<2>",
            "src/runr/worker.py aarch64 digest",
        ),
        (
            "src/runr/assets/prepare-host.sh",
            r'echo "[0-9a-f]{64}  \$key_pending"',
            f'echo "{pins["docker_gpg_sha256"]}  $key_pending"',
            "prepare-host.sh docker_gpg_sha256",
        ),
        (
            "src/runr/permanent/assets/bootstrap.sh",
            r'echo "[0-9a-f]{64}  /etc/apt/keyrings/ci-docker\.asc\.pending"',
            f'echo "{pins["docker_gpg_sha256"]}  /etc/apt/keyrings/ci-docker.asc.pending"',
            "bootstrap.sh docker_gpg_sha256",
        ),
        (
            "src/runr/permanent/assets/bootstrap.sh",
            r'echo "[0-9a-f]{64}  /etc/apt/keyrings/ci-tailscale\.gpg\.pending"',
            f'echo "{pins["tailscale_gpg_sha256"]}  /etc/apt/keyrings/ci-tailscale.gpg.pending"',
            "bootstrap.sh tailscale_gpg_sha256",
        ),
        (
            "src/runr/permanent/assets/db.yaml",
            r"image: docker@sha256:[0-9a-f]{64}",
            f"image: {pins['dind_rootless_image']}",
            "db.yaml dind_rootless_image",
        ),
        (
            "colab/README.md",
            r"google-colab-cli==[0-9A-Za-z._-]+",
            f"google-colab-cli=={pins['colab_cli_version']}",
            "colab/README.md colab_cli_version",
        ),
    )


def _notebook_rule():
    digest = worker_sha256()
    return (
        "colab/Colab.ipynb",
        r"!= '[0-9a-f]{64}':",
        f"!= '{digest}':",
        f"colab/Colab.ipynb worker.py SHA-256 (expected {digest})",
    )


def _apply_rule(rel_path, pattern, replacement):
    path = ROOT / rel_path
    text = path.read_text()
    updated, count = re.subn(pattern, replacement, text, count=1, flags=re.MULTILINE)
    if count != 1:
        raise RuntimeError(f"Expected 1 match in {path} for {pattern}")
    if updated != text:
        path.write_text(updated)


def _check_rule(rel_path, pattern, replacement, label):
    path = ROOT / rel_path
    text = path.read_text()
    updated, count = re.subn(pattern, replacement, text, count=1, flags=re.MULTILINE)
    if count != 1:
        return f"{label} pattern missing in {rel_path}"
    if updated != text:
        return f"{label} does not match pins.json"
    return None


def check_local(pins):
    errors = []
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    if pyproject["project"]["version"] != pins["app_version"]:
        errors.append(
            f"pyproject.toml version {pyproject['project']['version']!r} != pins.json {pins['app_version']!r}"
        )
    for rule in (*_pin_rules(pins), _notebook_rule()):
        err = _check_rule(*rule)
        if err:
            errors.append(err)
    return errors


def apply_local(pins):
    for rel_path, pattern, replacement, _ in _pin_rules(pins):
        _apply_rule(rel_path, pattern, replacement)
    rel_path, pattern, replacement, _ = _notebook_rule()
    _apply_rule(rel_path, pattern, replacement)


def _fetch_sha256(url):
    if urllib.parse.urlparse(url).scheme != "https":
        raise ValueError("Expected an HTTPS URL")
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    opener = urllib.request.build_opener(
        _HTTPSOnlyRedirectHandler, urllib.request.HTTPSHandler(context=ctx)
    )
    with opener.open(url, timeout=30) as resp:
        data = resp.read(MAX_KEY_BYTES + 1)
    if len(data) > MAX_KEY_BYTES:
        raise ValueError(f"Response exceeded {MAX_KEY_BYTES} bytes: {url}")
    return hashlib.sha256(data).hexdigest()


def check_upstream(pins):
    errors = []
    warnings = []
    for distro in ("ubuntu", "debian"):
        got = _fetch_sha256(f"https://download.docker.com/linux/{distro}/gpg")
        if got != pins["docker_gpg_sha256"]:
            errors.append(
                f"Docker GPG key changed for {distro}: {got} (pinned {pins['docker_gpg_sha256']})"
            )
    for distro, codename in (
        ("ubuntu", "jammy"),
        ("ubuntu", "noble"),
        ("debian", "bookworm"),
        ("debian", "trixie"),
    ):
        got = _fetch_sha256(
            f"https://pkgs.tailscale.com/stable/{distro}/{codename}.noarmor.gpg"
        )
        if got != pins["tailscale_gpg_sha256"]:
            errors.append(
                f"Tailscale GPG key changed for {distro}:{codename}: {got} (pinned {pins['tailscale_gpg_sha256']})"
            )
    latest = subprocess.check_output(
        [
            "gh",
            "api",
            "repos/actions/runner/releases?per_page=30",
            "--jq",
            '[.[] | select((.draft or .prerelease | not) and (.published_at | fromdateiso8601) < now - 7*86400) | .tag_name | ltrimstr("v") | select(test("^[0-9]+[.][0-9]+[.][0-9]+$"))] | max_by(split(".") | map(tonumber))',
        ],
        text=True,
        timeout=30,
    ).strip()
    pinned = pins["actions_runner"]["version"]
    if latest and latest != pinned:
        warnings.append(
            f"Newer actions/runner available (>7d old): {latest} (pinned {pinned})"
        )
    return errors, warnings


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Verify or sync pins.json across runr."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true", help="verify pins across files")
    group.add_argument(
        "--apply",
        action="store_true",
        help="propagate pins.json and worker.py SHA-256 into repo files",
    )
    parser.add_argument(
        "--upstream",
        action="store_true",
        help="with --check, also verify live GPG keys and actions/runner currency",
    )
    args = parser.parse_args(argv)
    pins = load_pins()
    if args.apply:
        apply_local(pins)
        errors = check_local(pins)
        if errors:
            for e in errors:
                print("ERROR:", e, file=sys.stderr)
            return 1
        print("Synced all local pins and Colab.ipynb worker checksum.")
        return 0

    errors = check_local(pins)
    warnings = []
    if args.upstream:
        up_errors, warnings = check_upstream(pins)
        errors.extend(up_errors)
    for w in warnings:
        print("WARNING:", w)
    if errors:
        for e in errors:
            print("ERROR:", e, file=sys.stderr)
        return 1
    print("All pins verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
