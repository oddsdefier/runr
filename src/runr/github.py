"""GitHub Actions REST API helpers for queueing, JIT registration, status, and cleanup."""

import argparse
import json
import secrets
import subprocess
import time

from runr import config, trust


def pages(path):
    return json.loads(
        subprocess.check_output(
            ["gh", "api", "--paginate", "--slurp", path + "&per_page=100"], timeout=20
        )
    )


def pending(pool, read=pages):
    repo = pool["repo"]
    repo_lower = repo.lower()
    actors = (
        {w.lower() for w in pool["trusted_writers"]}
        if pool.get("trusted_writers")
        else {repo.split("/")[0].lower()}
    )
    base = f"repos/{repo}/actions/runs"
    required = {v.lower() for v in config.labels(pool)}
    runs = []
    for status in ("queued", "in_progress"):
        for page in read(f"{base}?status={status}"):
            for run in page["workflow_runs"]:
                if not (
                    (run.get("repository") or {}).get("private") is True
                    and (
                        (run.get("head_repository") or {}).get("full_name") or ""
                    ).lower()
                    == repo_lower
                    and all(
                        ((run.get(k) or {}).get("login") or "").lower() in actors
                        for k in ("actor", "triggering_actor")
                    )
                ):
                    continue
                runs.append(run)
    # Check oldest runs first so newly queued jobs never shadow an older queued job.
    runs.sort(key=lambda r: int(r["id"]))
    for run in runs:
        matched = []
        for jobs in read(f"{base}/{int(run['id'])}/jobs?filter=latest"):
            for job in jobs["jobs"]:
                if (
                    job["status"] == "queued"
                    and {v.lower() for v in job["labels"]} == required
                ):
                    matched.append(int(job["id"]))
        if matched:
            return min(matched)
    return None


def list_runners(repo, gh=subprocess.check_output):
    raw = gh(
        [
            "gh",
            "api",
            "--paginate",
            "--slurp",
            f"repos/{repo}/actions/runners?per_page=100",
        ],
        text=True,
        timeout=20,
    )
    runners = []
    for page in json.loads(raw):
        for runner in page.get("runners", []):
            runners.append(
                {
                    "id": int(runner["id"]),
                    "name": runner["name"],
                    "status": runner["status"],
                    "busy": bool(runner["busy"]),
                    "labels": [item["name"] for item in runner.get("labels", [])],
                }
            )
    return runners


def authorize(repo, gh=subprocess.check_output, *, trusted_writers=None):
    def read(args):
        return gh(args, text=True, timeout=18)

    if trusted_writers:
        trust.verify(repo, trusted_writers, read)
    else:
        trust.owner_only(repo, read)


def delete_runner(repo, runner_id, gh=subprocess.check_output):
    try:
        gh(
            [
                "gh",
                "api",
                "-X",
                "DELETE",
                f"repos/{repo}/actions/runners/{int(runner_id)}",
            ],
            text=True,
            timeout=18,
            stderr=subprocess.DEVNULL,
        )
        return True
    except (OSError, subprocess.SubprocessError, ValueError):
        return False


def require_pending(pool, job, queue):
    if queue(pool) != job:
        raise TimeoutError(f"Job {job} left the queue")


def dispatch(
    pool,
    queue=pending,
    gh=subprocess.check_output,
    wait=600,
    alive=lambda: True,
    *,
    expected_job=None,
    on_registered=None,
):
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline and alive():
        job = queue(pool) if expected_job is None else expected_job
        if not alive() or time.monotonic() >= deadline:
            break
        if job is None:
            time.sleep(min(30, max(0, deadline - time.monotonic())))
            continue
        repo = pool["repo"]
        authorize(repo, gh, trusted_writers=pool.get("trusted_writers"))
        if not alive() or time.monotonic() >= deadline:
            break
        if expected_job is not None:
            require_pending(pool, job, queue)
        elif queue(pool) != job:
            continue
        if not alive() or time.monotonic() >= deadline:
            break
        name = f"runr-{config.labels(pool)[-1]}-{secrets.token_hex(6)}"
        request = {
            "name": name,
            "runner_group_id": 1,
            "labels": config.labels(pool),
            "work_folder": "_work",
        }
        result = json.loads(
            gh(
                [
                    "gh",
                    "api",
                    f"repos/{repo}/actions/runners/generate-jitconfig",
                    "--input",
                    "-",
                ],
                input=json.dumps(request),
                text=True,
                timeout=25,
            )
        )
        jit = result["encoded_jit_config"]
        runner_id = result["runner"]["id"]
        if not isinstance(jit, str) or not jit or type(runner_id) is not int:
            raise ValueError("Invalid GitHub registration")
        if on_registered is not None:
            on_registered(runner_id)
        print(
            f"Created {name} (runner {runner_id}) after finding queued job {job}.",
            flush=True,
        )
        return jit
    raise TimeoutError("Worker disconnected or no matching queue demand")


def stale_runners(runners, prefixes=("runr-", "ci-")):
    return [
        r
        for r in runners
        if r["status"] == "offline"
        and not r["busy"]
        and any(r["name"].startswith(p) for p in prefixes)
    ]


def cleanup_stale(
    repo, *, prefixes=("runr-", "ci-"), apply=False, gh=subprocess.check_output
):
    matches = stale_runners(list_runners(repo, gh=gh), prefixes=prefixes)
    deleted = []
    if apply:
        for runner in matches:
            if delete_runner(repo, runner["id"], gh=gh):
                deleted.append(runner)
    return {
        "mode": "applied" if apply else "preview",
        "matches": matches,
        "deleted": deleted,
    }


def status_main(argv):
    parser = argparse.ArgumentParser(
        prog="runr status",
        description="Show registered runners and matching queued jobs for a repository or pool.",
        allow_abbrev=False,
    )
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument("--trusted-writer", action="append", default=[])
    args = parser.parse_args(argv)
    pool = config.load_pool(
        config.config_path(), args.pool, trusted_writers=args.trusted_writer or None
    )
    runners = list_runners(pool["repo"])
    queued = pending(pool)
    print(f"Repository: {pool['repo']}")
    print(f"Selector:   {config.runs_on(pool)}")
    print(f"Queued job: {queued if queued is not None else 'none'}")
    if not runners:
        print("Runners:    none")
        return
    print("Runners:")
    for r in runners:
        state = "busy" if r["busy"] else r["status"]
        lbls = ",".join(r["labels"])
        print(f"  {r['id']}  {r['name']}  {state}  [{lbls}]")


def cleanup_main(argv):
    parser = argparse.ArgumentParser(
        prog="runr cleanup",
        description="Remove offline runr-/ci- runner registrations on GitHub.",
        allow_abbrev=False,
    )
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument(
        "--prefix",
        action="append",
        default=[],
        help="runner name prefix to match (default: runr-, ci-)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="delete matching offline registrations (default is preview only)",
    )
    args = parser.parse_args(argv)
    pool = config.load_pool(config.config_path(), args.pool)
    prefixes = tuple(args.prefix) if args.prefix else ("runr-", "ci-")
    result = cleanup_stale(pool["repo"], prefixes=prefixes, apply=args.apply)
    if not result["matches"]:
        print(f"No offline runners matching {', '.join(prefixes)} in {pool['repo']}.")
        return
    for r in result["matches"]:
        print(f"  {r['id']}  {r['name']}  ({r['status']})")
    if not args.apply:
        print("Preview only. Pass --apply to delete these offline registrations.")
        return
    print(
        f"Deleted {len(result['deleted'])} of {len(result['matches'])} offline registrations."
    )
