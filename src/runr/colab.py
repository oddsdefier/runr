"""Run one queued job on a fresh Google Colab runtime."""

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path

from runr import PACKAGE_ROOT, config, github, lock


def detect_auth(choice):
    if choice in ("adc", "oauth2"):
        return choice
    if (
        os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        or (
            Path.home() / ".config/gcloud/application_default_credentials.json"
        ).is_file()
    ):
        return "adc"
    return None


def main(argv):
    parser = argparse.ArgumentParser(prog=Path(sys.argv[0]).name, allow_abbrev=False)
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument("--auth", choices=["auto", "adc", "oauth2"], default="auto")
    parser.add_argument(
        "--gpu",
        choices=["T4", "L4", "G4", "A100"],
        help="request a specific Colab GPU runtime",
    )
    parser.add_argument(
        "--trusted-writer",
        action="append",
        default=[],
        help="allow reviewed GitHub writers on private repositories with forks disabled",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--workflow", action="store_true", help="print a test workflow offline"
    )
    mode.add_argument(
        "--manual",
        action="store_true",
        help="save a private registration for the notebook",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.manual != bool(args.output):
        parser.error("Use --manual and --output together")
    pool = config.load_pool(
        config.config_path(),
        args.pool,
        colab=True,
        trusted_writers=args.trusted_writer or None,
    )
    if args.gpu:
        pool["gpu"] = True
    if args.workflow:
        return config.workflow(pool)
    with lock.pool_lock(pool):
        if not args.manual:
            return run(pool, auth=detect_auth(args.auth), gpu=args.gpu)
        if args.output.resolve().is_relative_to(config.checkout_root()):
            parser.error("Keep private registrations outside the runr directory")
        created = False
        registered = []
        try:
            with args.output.open("x") as out:
                created = True
                os.fchmod(out.fileno(), 0o600)
                print(
                    "Waiting up to ten minutes for a matching queued job.", flush=True
                )
                source = (PACKAGE_ROOT / "worker.py").read_text()
                jit = github.dispatch(pool, on_registered=registered.append)
                wire_pool = {k: v for k, v in pool.items() if k != "dockerfile"}
                json.dump({"pool": wire_pool, "worker": source, "jit": jit}, out)
        except BaseException:
            if registered:
                github.delete_runner(pool["repo"], registered[0])
            if created:
                args.output.unlink(missing_ok=True)
            raise
        print(f"Private handoff ready at {args.output}", flush=True)


def run(
    pool,
    queue=github.pending,
    issue=github.dispatch,
    command=subprocess.run,
    auth=None,
    authorize=github.authorize,
    gpu=None,
):
    if config.labels(pool) != ["colab-" + pool["label"]]:
        raise ValueError("Expected a dedicated Colab label")
    if auth not in (None, "adc", "oauth2"):
        raise ValueError("Expected auth to be adc, oauth2 or None")
    if gpu is not None and gpu not in ("T4", "L4", "G4", "A100"):
        raise ValueError("Expected gpu to be T4, L4, G4, A100 or None")
    prefix = ["colab"] if auth is None else ["colab", f"--auth={auth}"]
    job = queue(pool)
    if job is None:
        config.no_job(pool, "Colab")
        return
    if pool.get("trusted_writers"):
        authorize(pool["repo"], trusted_writers=pool["trusted_writers"])
    else:
        authorize(pool["repo"])
    usage = command(
        [*prefix, "usage"],
        check=True,
        text=True,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        timeout=60,
    )
    balance = re.search(
        r"^Current balance:\s*(\d+(?:\.\d+)?)\s+compute units$",
        usage.stdout,
        re.MULTILINE,
    )
    if not balance or float(balance[1]) <= 0:
        raise ValueError("No verified paid balance")

    github.require_pending(pool, job, queue)
    name = "runner-" + secrets.token_hex(8)
    print(f"Colab session {name}", flush=True)

    def call(action, *args, code=None, timeout=90):
        command(
            [*prefix, action, "-s", name, *args],
            input=code,
            text=True,
            check=True,
            capture_output=True,
            timeout=timeout,
        )

    directory = "/tmp/" + name
    wire_pool = {k: v for k, v in pool.items() if k != "dockerfile"}
    pool_json = json.dumps(wire_pool)
    setup = f"""
import json, runpy, pathlib
worker = runpy.run_path('/content/worker.py')
directory = pathlib.Path({directory!r})
worker['validate'](json.loads({pool_json!r}), worker['probe']())
directory.mkdir(mode=0o700)
worker['prepare'](directory)
"""
    launch = f"""
import runpy, pathlib, json
ticket = pathlib.Path('/content/job.json')
with ticket.open() as stream:
    ticket.unlink()
    runpy.run_path('/content/worker.py')['launch'](pathlib.Path({directory!r}), json.load(stream)['jit'])
"""
    gpu_flag = ["--gpu", gpu or "G4"] if (gpu or pool["gpu"]) else []
    started = False
    registered = []
    launched = False
    failed = False
    try:
        try:
            call("new", *gpu_flag, timeout=180)
            started = True
        except subprocess.TimeoutExpired:
            started = True
            raise
        call("upload", str(PACKAGE_ROOT / "worker.py"), "content/worker.py")
        call("exec", "--timeout", "0", code=setup, timeout=300)
        github.require_pending(pool, job, queue)
        jit = issue(
            pool,
            queue=queue,
            expected_job=job,
            wait=90,
            on_registered=registered.append,
        )
        with tempfile.TemporaryDirectory() as tmp:
            ticket = Path(tmp) / "job.json"
            with ticket.open("x") as stream:
                os.fchmod(stream.fileno(), 0o600)
                json.dump({"jit": jit}, stream)
            call("upload", str(ticket), "content/job.json")
        print("Registration sent. Check GitHub Actions for job results.", flush=True)
        launched = True
        call("exec", "--timeout", "0", code=launch, timeout=2700)
    except BaseException:
        failed = True
        if registered and not launched:
            github.delete_runner(pool["repo"], registered[0])
        raise
    finally:
        if started:
            try:
                call("stop")
            except (OSError, subprocess.SubprocessError):
                stop_cmd = " ".join([*prefix, "stop", "-s", name])
                print(
                    f"Check active runtimes now. Cleanup failed for {stop_cmd}",
                    file=sys.stderr,
                )
                if not failed:
                    raise


def _step_name(error):
    if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
        cmd = error.cmd if isinstance(error.cmd, (list, tuple)) else [str(error.cmd)]
        for arg in cmd[1:]:
            if not str(arg).startswith("-"):
                return str(arg)
        if cmd:
            return str(cmd[0])
    return type(error).__name__


_SECRET_PATTERNS = re.compile(
    r"(?i)(?:"
    r"Bearer\s+[A-Za-z0-9._~+/=-]+"
    r"|ya29\.[A-Za-z0-9._-]+"
    r"|gh[pousr]_[A-Za-z0-9_]+"
    r"|github_pat_[A-Za-z0-9_]+"
    r"|tskey-[A-Za-z0-9_-]+"
    r"|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"|ACTIONS_RUNNER_INPUT_JITCONFIG=\S+"
    r")"
)


def _sanitize_detail(text):
    return _SECRET_PATTERNS.sub("[redacted]", text)[:200]


def main_entry(argv=None):
    os.umask(0o077)
    sys.dont_write_bytecode = True
    args = sys.argv[1:] if argv is None else argv
    try:
        main(args)
    except (ValueError, FileNotFoundError, FileExistsError, TimeoutError) as error:
        sys.exit(str(error))
    except (KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        step = _step_name(error)
        detail = ""
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            lines = [
                line.strip() for line in str(error.stderr).splitlines() if line.strip()
            ]
            if lines:
                detail = f" ({_sanitize_detail(lines[-1])})"
        sys.exit(
            f"Colab stopped ({step}){detail}. Check colab usage, queue, access and active runtimes."
        )
