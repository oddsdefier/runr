"""CLI commands under `runr fleet`."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any

from runr import config as pool_config
from runr import github
from runr.fleet.config import (
    audit_security_posture,
    default_fleet_template,
    fleet_config_path,
    load_fleet,
)
from runr.fleet.deploy import install_systemd_units, render_systemd_units
from runr.fleet.ha import open_store
from runr.fleet.health import evaluate_health
from runr.fleet.models import MemberMode, PermanentError
from runr.fleet.scheduler import FleetCoordinator
from runr.fleet.state import FleetStore, fleet_state_dir, has_sqlite_state
from runr.fleet.webhook import (
    WebhookWakeServer,
    load_webhook_secret,
    parse_bind_address,
)


def _load_pools(
    raw_pools: list[str], *, trusted_writers: list[str] | None = None
) -> list[dict[str, Any]]:
    cfg = pool_config.config_path()
    return [
        pool_config.load_pool(cfg, item, trusted_writers=trusted_writers or None)
        for item in raw_pools
    ]


def _init_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet init",
        description="Preview or write a starter fleet.json configuration.",
        allow_abbrev=False,
    )
    parser.add_argument("--repo", default="alex/widget", help="primary OWNER/REPO")
    parser.add_argument("--boat-id", help="existing Boat sandbox ID (bx_...)")
    parser.add_argument("--ssh", help="verified SSH alias or user@host")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="destination path (default: ~/.config/runr/fleet.json)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="write fleet.json to disk (default prints preview only)",
    )
    args = parser.parse_args(argv)
    template = default_fleet_template(
        repo=args.repo, boat_sandbox_id=args.boat_id, ssh_target=args.ssh
    )
    rendered = json.dumps(template, indent=2) + "\n"
    dest = args.output or fleet_config_path()
    if not args.apply:
        print(rendered, end="")
        print(f"Preview only. Pass --apply to write {dest}.", file=sys.stderr)
        return
    if dest.exists():
        raise FileExistsError(f"Refusing to overwrite existing fleet config: {dest}")
    if dest.is_symlink() or dest.parent.is_symlink():
        raise PermanentError(f"Refusing symlinked fleet config path: {dest}")
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with dest.open("x", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(rendered)
    print(f"Wrote fleet configuration to {dest}")


def _setup_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet setup",
        description="Preview or provision orchestrated fleet members.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "members", nargs="*", help="specific member names (default: all orchestrated)"
    )
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="pool image to verify/prebuild (repeatable)",
    )
    parser.add_argument("--apply", action="store_true", help="provision remote members")
    args = parser.parse_args(argv)
    fleet = load_fleet()
    pools = _load_pools(args.pool)
    coord = FleetCoordinator(fleet)
    report = coord.setup(args.members or None, pools=pools, apply=args.apply)
    for item in report["results"]:
        print(
            f"[{item['mode']}] {item['member']} ({item['provider']}): {item['detail']}"
        )
        if item.get("images"):
            print("  images: " + ", ".join(item["images"]))
    for err in report["errors"]:
        print(
            f"[error] {err['member']} ({err['provider']}): {err['error']}",
            file=sys.stderr,
        )
    if report["mode"] == "preview":
        print("Offline preview only. Pass --apply to provision members.")
    if report["errors"]:
        sys.exit(1)


def _status_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet status",
        description="Show unified health, queue depth, spend, quotas, and leases across all providers.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="pool queue to inspect (repeatable)",
    )
    parser.add_argument("--trusted-writer", action="append", default=[])
    parser.add_argument(
        "--json", action="store_true", help="emit machine-readable JSON"
    )
    args = parser.parse_args(argv)
    fleet = load_fleet()
    pools = _load_pools(args.pool, trusted_writers=args.trusted_writer)
    coord = FleetCoordinator(fleet)
    report = coord.status(pools=pools)
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return

    pause_label = f"PAUSED ({report['pause_reason']})" if report["paused"] else "active"
    print(f"Fleet:   {report['config']} [{pause_label}]")
    print(
        f"Estimated spend:   ${report['daily_spend_usd']:.4f} / ${report['daily_budget_usd']:.2f} today"
    )
    print(
        f"Leases:  {report['active_leases']} active, {report['stale_leases']} stale"
        + (
            f", leaked VMs: {', '.join(report['orphaned_started_vms'])}"
            if report["orphaned_started_vms"]
            else ""
        )
    )
    if report["pools"]:
        print("Queues:")
        for p in report["pools"]:
            if "error" in p:
                print(f"  {p['label']} ({p['repo']}): error: {p['error']}")
            else:
                print(
                    f"  {p['label']} ({p['repo']}): {p['queued_count']} queued | "
                    f"runners: {p['runners_busy']} busy, {p['runners_online']} online, {p['runners_offline']} offline"
                )
    if report["orchestrated"]:
        print("Orchestrated members:")
        for m in report["orchestrated"]:
            circuit = (
                f" circuit=OPEN({int(m['circuit_open_seconds'])}s)"
                if m.get("circuit_open_seconds")
                else ""
            )
            health = "ok" if m.get("healthy") else "unhealthy"
            print(
                f"  {m['name']} ({m['provider']}) state={m['state']} health={health} "
                f"prio={m.get('priority', '-')} max={m.get('max_concurrency', '-')} "
                f"${m.get('hourly_usd', 0.0):.3f}/h{circuit}"
            )
            if m.get("error"):
                print(f"    error: {m['error']}")
            for w in m.get("warnings", ()):
                print(f"    warn: {w}")
    if report["native"]:
        print("Native CI providers:")
        for n in report["native"]:
            if "error" in n:
                print(f"  {n['name']} ({n['provider']}): error: {n['error']}")
                continue
            print(
                f"  {n['name']} ({n['provider']}) health={'ok' if n['healthy'] else 'degraded'} "
                f"queued={n['queued_count']} running={n['running_count']} "
            )
            for w in n.get("warnings", ()):
                print(f"    warn: {w}")


def _drain_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet drain",
        description="Resume fleet members, refresh access, drain queued jobs concurrently, and stop idle VMs.",
        allow_abbrev=False,
    )
    parser.add_argument("pools", nargs="+", metavar="OWNER/REPO|POOL")
    parser.add_argument(
        "--watch",
        action="store_true",
        help="keep polling for new jobs until Ctrl-C, --max-jobs, or --max-minutes",
    )
    parser.add_argument("--max-jobs", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--max-usd", type=float, default=None)
    parser.add_argument(
        "--keep-warm",
        action="store_true",
        help="skip idle VM stop after drain (useful while iterating)",
    )
    parser.add_argument(
        "--member",
        action="append",
        default=[],
        help="restrict dispatch to named fleet member(s)",
    )
    parser.add_argument("--trusted-writer", action="append", default=[])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--apply",
        dest="dry_run",
        action="store_false",
        help="dispatch jobs and manage workers",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="preview dispatch without waking workers or registering runners (default)",
    )
    parser.set_defaults(dry_run=True)
    parser.add_argument(
        "--webhook-bind",
        default=None,
        help="with --watch, listen on loopback/Tailscale HOST:PORT for HMAC-verified GitHub workflow_job wakeups",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON summary")
    args = parser.parse_args(argv)
    if args.webhook_bind is not None:
        if not args.watch:
            parser.error("--webhook-bind requires --watch")
        parse_bind_address(args.webhook_bind)
    fleet = load_fleet()
    pools = _load_pools(args.pools, trusted_writers=args.trusted_writer)
    coord = FleetCoordinator(fleet, get_job_fn=github.get_job)
    webhook_server = None
    if args.webhook_bind and not args.dry_run:
        webhook_server = WebhookWakeServer(
            args.webhook_bind,
            secret=load_webhook_secret(),
            allowed_repos={p["repo"] for p in pools},
        )
        webhook_server.start()
    try:
        report = coord.drain(
            pools,
            watch=args.watch,
            max_jobs=args.max_jobs,
            max_minutes=args.max_minutes,
            max_usd=args.max_usd,
            keep_warm=args.keep_warm,
            member_names=args.member or None,
            dry_run=args.dry_run,
            wake_event=webhook_server.wake_event if webhook_server else None,
        )
    finally:
        if webhook_server is not None:
            webhook_server.stop()
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(
            f"Drain {report['run_id']} ({report['reason']}): "
            f"dispatched={report['dispatched']} completed={report['completed']} "
            f"failed={report['failed']} timeout={report['timed_out']} "
            f"transport_lost={report['transport_lost']} cost=${report['cost_usd']:.4f}"
        )
        if args.dry_run:
            print("Preview only. Pass --apply to dispatch jobs.")
        for p in report.get("planned", ()):
            print(
                f"  plan: pool={p['pool']} -> {p['member']} ({p['provider']}, prio={p['priority']}, ${p['hourly_usd']:.3f}/h)"
            )
        for s in report.get("stopped_members", ()):
            print(f"  stopped: {s['member']} ({s['provider']}): {s['detail']}")
        for err in report.get("stop_errors", ()):
            print(
                f"  STOP ERROR: {err['member']} ({err['provider']}): {err['error']}",
                file=sys.stderr,
            )
        for message in report["errors"]:
            print(message, file=sys.stderr)
    if (
        report["stop_errors"]
        or report["errors"]
        or report["reason"] in ("interrupted", "leadership_lost")
    ):
        sys.exit(1)


def _stop_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet stop",
        description="Stop orchestrated fleet members and optionally pause automated drains.",
        allow_abbrev=False,
    )
    parser.add_argument("members", nargs="*", help="member names to stop")
    parser.add_argument(
        "--all", action="store_true", help="target all orchestrated members"
    )
    parser.add_argument(
        "--force", action="store_true", help="force stop even if snapshot fails"
    )
    parser.add_argument(
        "--pause",
        action="store_true",
        help="pause new drains until you run fleet unpause --apply",
    )
    parser.add_argument(
        "--reason", default="emergency stop", help="reason recorded with --pause"
    )
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="also clean up offline runr registrations on these pools",
    )
    parser.add_argument("--apply", action="store_true", help="execute stop actions")
    args = parser.parse_args(argv)
    if args.all and args.members:
        parser.error("Choose --all or specific members")
    if not args.all and not args.members:
        parser.error("Specify member name(s) or --all")
    fleet = load_fleet()
    pools = _load_pools(args.pool)
    coord = FleetCoordinator(fleet)
    report = coord.emergency_stop(
        None if args.all else args.members,
        pools=pools,
        force=args.force,
        pause=args.pause,
        pause_reason=args.reason,
        apply=args.apply,
    )
    if report["mode"] == "preview":
        print("Emergency stop preview:")
        for m in report["members"]:
            print(f"  stop {m['name']} ({m['provider']})")
        if report["pause"]:
            print("  pause new drains")
        print("Preview only. Pass --apply to execute.")
        return
    if report["paused"]:
        print(
            "Fleet paused. Run 'runr fleet unpause --apply' when ready to resume drains."
        )
    for item in report["stopped"]:
        print(f"  {item['member']} ({item['provider']}): {item['detail']}")
    for r in report["deleted_runners"]:
        print(f"  deleted offline runner {r['id']} ({r['name']}) in {r['repo']}")
    for b in report["busy_runners"]:
        print(
            f"  warning: busy runner {b['id']} ({b['name']}) still active in {b['repo']}"
        )
    for err in report["errors"]:
        print(f"  ERROR: {err}", file=sys.stderr)
    if report["errors"]:
        sys.exit(1)


def _default_store():
    cfg = fleet_config_path()
    if cfg.is_file():
        return open_store(load_fleet(cfg))
    return FleetStore()


def _unpause_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet unpause",
        allow_abbrev=False,
        description="Clear the fleet emergency pause latch.",
    )
    parser.add_argument("--apply", action="store_true", help="resume scheduling")
    args = parser.parse_args(argv)
    if not args.apply:
        cfg = fleet_config_path()
        backend = load_fleet(cfg).storage.backend if cfg.is_file() else "sqlite"
        if backend == "sqlite" and not has_sqlite_state():
            print("Fleet is not paused.")
            return
    store = _default_store()
    paused, reason = store.is_paused()
    if not paused:
        print("Fleet is not paused.")
        return
    if not args.apply:
        print("Preview only. Pass --apply to resume scheduling.")
        return
    store.set_paused(False)
    print(f"Resumed fleet (was: {reason or 'paused'}).")


def _reconcile_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet reconcile",
        description="Detect and clean up crashed leases, orphaned GitHub registrations, and leaked VMs.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="additional pools to scan for offline runr registrations",
    )
    parser.add_argument(
        "--inventory",
        action="store_true",
        help="also inspect running workers for untracked runr-* containers",
    )
    parser.add_argument("--apply", action="store_true", help="apply cleanup actions")
    args = parser.parse_args(argv)
    fleet = load_fleet()
    pools = _load_pools(args.pool)
    coord = FleetCoordinator(fleet, get_job_fn=github.get_job)
    report = coord.reconcile(
        pools=pools, apply=args.apply, check_inventory=args.inventory
    )
    print(
        f"Reconcile [{report['mode']}]: "
        f"stale_leases={len(report['reconciled_leases'])} "
        f"skipped_busy={len(report['skipped_busy'])} "
        f"leaked_vms={len(report['stopped_vms'])} "
        f"stray_containers={len(report.get('stray_containers', []))} "
        f"offline_runners={len(report['offline_runners'])}"
    )
    for vm in report["stopped_vms"]:
        print(f"  vm: {vm}")
    for r in report["deleted_runners"]:
        print(f"  deleted runner {r['runner_id']} ({r['name']}) in {r['repo']}")
    for b in report["skipped_busy"]:
        print(f"  kept busy lease {b['lease_id']} (runner {b['runner_id']})")
    for err in report["errors"]:
        print(f"  ERROR: {err}", file=sys.stderr)
    if report["mode"] == "preview":
        print("Preview only. Pass --apply to clean up.")
    if report["errors"]:
        sys.exit(1)


def _metrics_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet metrics",
        description="Summarize job outcomes, latency percentiles, circuit trips, and spend from the fleet state store.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--since", type=float, default=24.0, help="window in hours (default: 24)"
    )
    parser.add_argument("--json", action="store_true", help="emit JSON metrics")
    args = parser.parse_args(argv)
    summary = _default_store().summarize_metrics(since_hours=args.since)
    if args.json:
        print(json.dumps(summary, indent=2, sort_keys=True))
        return
    t = summary["totals"]
    lat = summary["latency"]
    print(
        f"Window: {summary['since_hours']}h ({summary['events_scanned']} events) | "
        f"cost=${t['cost_usd']:.4f}"
    )
    print(
        f"Jobs:   completed={t['completed']} failed={t['failed']} "
        f"timeout={t['timeout']} transport_lost={t['transport_lost']} cancelled={t['cancelled']}"
    )
    if lat["wake_ms_p50"] is not None:
        print(f"Wake:   p50={lat['wake_ms_p50']}ms p95={lat['wake_ms_p95']}ms")
    if lat["job_s_p50"] is not None:
        print(
            f"Job:    p50={lat['job_s_p50']}s p95={lat['job_s_p95']}s p99={lat['job_s_p99']}s"
        )
    print(
        f"Guards: budget_blocks={t['budget_blocks']} reconciled={t['reconciled_leases']} "
        f"emergency_stops={t['emergency_stops']}"
    )
    for prov, pstats in summary["providers"].items():
        print(
            f"  {prov}: ok={pstats['completed']} fail={pstats['failed']} "
            f"timeout={pstats['timeout']} transport_lost={pstats['transport_lost']} "
            f"rate_limits={pstats['rate_limits']} circuit_trips={pstats['circuit_trips']} ${pstats['cost_usd']:.4f}"
        )


def _workflow_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet workflow",
        description="Print a GitHub Actions routing snippet for orchestrated, native Boat, or hybrid CI.",
        allow_abbrev=False,
    )
    parser.add_argument("pool", metavar="OWNER/REPO|POOL")
    parser.add_argument(
        "--mode",
        choices=["hybrid", "orchestrated", "native-boat", "github"],
        default="hybrid",
    )
    args = parser.parse_args(argv)
    pool = pool_config.load_pool(pool_config.config_path(), args.pool)
    orch = json.dumps(pool_config.labels(pool))
    if args.mode == "orchestrated":
        print(pool_config.runs_on(pool))
        return
    if args.mode == "native-boat":
        print("runs-on: boat")
        return
    if args.mode == "github":
        print("runs-on: ubuntu-latest")
        return
    print(
        f"""# Switch runner provider without editing YAML by setting repository variable CI_RUNS_ON:
#   GitHub-hosted: '["ubuntu-latest"]'
#   Boat native:   '["boat"]'
#   runr fleet:    '{orch}'
jobs:
  ci:
    runs-on: ${{{{ fromJSON(github.event_name == 'push' && github.ref == 'refs/heads/main' && vars.CI_RUNS_ON || '["ubuntu-latest"]') }}}}
    timeout-minutes: 30
    steps:
      - run: uname -sm"""
    )


def _doctor_main(argv: list[str]) -> None:
    argparse.ArgumentParser(
        prog="runr fleet doctor",
        description="Check fleet configuration, state directory, and provider prerequisites.",
    ).parse_args(argv)
    for tool, note in (
        ("gh", "required for GitHub Actions API"),
        ("ssh", "required for orchestrated SSH/Boat workers"),
        ("boat", "required for orchestrated Boat sandboxes"),
    ):
        found = shutil.which(tool)
        print(f"{tool}: {'ok (' + found + ')' if found else 'missing (' + note + ')'}")
    cfg_path = fleet_config_path()
    print(
        f"fleet config: {cfg_path} ({'present' if cfg_path.is_file() else 'missing'})"
    )
    print(f"state dir:    {fleet_state_dir()}")
    if cfg_path.is_file():
        fleet = load_fleet(cfg_path)
        orch = sum(1 for m in fleet.members if m.mode == MemberMode.ORCHESTRATED)
        nat = sum(1 for m in fleet.members if m.mode == MemberMode.NATIVE)
        print(
            f"members:      {len(fleet.members)} valid ({orch} orchestrated, {nat} native)"
        )
        for finding in audit_security_posture(fleet):
            print(
                f"security [{finding['severity']}]: {finding['code']} - {finding['detail']}"
            )


def _health_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet health",
        description="Evaluate fleet SLO alerts, heartbeat, GitHub API allowance, and cost drift.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pool",
        action="append",
        default=[],
        metavar="OWNER/REPO|POOL",
        help="pool queue to inspect for oldest queued job (repeatable)",
    )
    parser.add_argument(
        "--since",
        type=float,
        default=24.0,
        help="metrics window in hours (default: 24)",
    )
    parser.add_argument(
        "--require-heartbeat",
        action="store_true",
        help="alert if no controller heartbeat has been recorded",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON health report")
    args = parser.parse_args(argv)
    fleet = load_fleet()
    pools = _load_pools(args.pool)
    coord = FleetCoordinator(fleet)
    coord.refresh_github_auth()
    report = evaluate_health(
        fleet,
        coord.store,
        pools=pools,
        since_hours=args.since,
        require_heartbeat=args.require_heartbeat,
    )
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        status = "OK" if report["ok"] else "DEGRADED"
        print(
            f"Health: {status} | spend=${report['daily_spend_usd']:.4f}/${report['daily_budget_usd']:.2f} "
            f"| alerts={len(report['alerts'])}"
        )
        if report["github_rate_limit"]:
            rl = report["github_rate_limit"]
            print(
                f"GitHub API: {rl['remaining']}/{rl['limit']} remaining ({rl['remaining_pct']}%)"
            )
        for alert in report["alerts"]:
            print(
                f"  [{alert['severity']}] {alert['code']}: {alert['detail']}",
                file=sys.stderr if alert["severity"] == "critical" else sys.stdout,
            )
    if not report["ok"]:
        sys.exit(1)


def _deploy_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet deploy",
        description="Preview or install systemd user units for runr-fleet, reconciler, and health checks.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pool",
        action="append",
        required=True,
        metavar="OWNER/REPO|POOL",
        help="pool for the fleet controller to manage (repeatable)",
    )
    parser.add_argument(
        "--webhook-bind",
        default=None,
        help="optional HOST:PORT for HMAC-verified GitHub webhook wakeups in runr-fleet.service",
    )
    parser.add_argument(
        "--unit-dir",
        type=Path,
        default=None,
        help="systemd user unit directory (default: ~/.config/systemd/user)",
    )
    parser.add_argument(
        "--apply", action="store_true", help="write unit files and reload systemd"
    )
    parser.add_argument(
        "--enable",
        action="store_true",
        help="with --apply, also enable and start the controller service and timers",
    )
    args = parser.parse_args(argv)
    # Validate config & pools before rendering units.
    fleet = load_fleet()
    _load_pools(args.pool)
    exe = shutil.which("runr") or str(Path(sys.argv[0]).resolve())
    units = render_systemd_units(
        pools=args.pool,
        executable=exe,
        config_path=fleet.path,
        state_dir=fleet_state_dir(),
        webhook_bind=args.webhook_bind,
    )
    result = install_systemd_units(
        units, unit_dir=args.unit_dir, apply=args.apply, enable=args.enable
    )
    if result["mode"] == "preview":
        for name, body in result["units"].items():
            print(f"# --- {name} ---")
            print(body)
        print(
            f"Offline preview only. Pass --apply to write units into {result['unit_dir']}."
        )
        return
    for path in result["written"]:
        print(f"Wrote {path}")
    if result["enabled"]:
        print(
            "Enabled runr-fleet.service, runr-reconcile.timer, and runr-health.timer."
        )
    else:
        print(
            "Reloaded systemd user daemon. Run 'systemctl --user enable --now runr-fleet.service runr-reconcile.timer runr-health.timer' when ready."
        )


def _backup_main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog="runr fleet backup",
        description="Write an atomic consistent SQLite backup of the fleet state database.",
        allow_abbrev=False,
    )
    parser.add_argument("output", type=Path, help="destination .db file path")
    parser.add_argument("--apply", action="store_true", help="write the SQLite backup")
    args = parser.parse_args(argv)
    if not args.apply:
        print(f"Preview only. Pass --apply to write a SQLite backup to {args.output}.")
        return
    dest = _default_store().backup(args.output)
    print(f"Wrote consistent fleet state backup to {dest}")


def main(argv: list[str]) -> None:
    if not argv or argv[0] in ("-h", "--help"):
        print(
            """Operate a multi-provider GitHub Actions runner fleet.

  runr fleet init [--repo OWNER/REPO] [--apply]     Generate starter fleet.json
  runr fleet setup [MEMBER...] [--pool P] [--apply] Provision orchestrated members
  runr fleet status [--pool P] [--json]             Unified health, queues, quotas, spend
  runr fleet health [--pool P] [--json]             Evaluate SLO alerts, API budget, cost drift
  runr fleet drain POOL... [--watch] [--apply]      Preview or dispatch queued jobs
  runr fleet stop [MEMBER...] [--all] [--pause] [--apply]
                                                    Stop VMs and optionally pause drains
  runr fleet unpause [--apply]                      Clear emergency pause latch
  runr fleet reconcile [--pool P] [--inventory] [--apply]
                                                    Clean up crashed leases and leaked VMs
  runr fleet metrics [--since HOURS] [--json]       Job outcomes, percentiles, and spend
  runr fleet deploy --pool P [--apply]              Preview/install systemd controller units
  runr fleet backup OUTPUT.db [--apply]             Write atomic SQLite state backup
  runr fleet workflow POOL [--mode hybrid]          Print hybrid/native/orchestrated runs-on
  runr fleet doctor                                 Check fleet config and provider CLIs

Run runr fleet COMMAND --help for options."""
        )
        return
    sub, *rest = argv
    commands = {
        "init": _init_main,
        "setup": _setup_main,
        "status": _status_main,
        "health": _health_main,
        "drain": _drain_main,
        "stop": _stop_main,
        "unpause": _unpause_main,
        "reconcile": _reconcile_main,
        "metrics": _metrics_main,
        "deploy": _deploy_main,
        "backup": _backup_main,
        "workflow": _workflow_main,
        "doctor": _doctor_main,
    }
    if sub not in commands:
        sys.exit("Unknown fleet command. Run runr fleet --help")
    commands[sub](rest)
