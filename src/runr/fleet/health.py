"""Operational SLO and alert evaluation for runr fleet."""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Callable
from typing import Any

from runr import config as pool_config
from runr import github
from runr.fleet.config import audit_security_posture
from runr.fleet.models import FleetConfig, MemberMode, redact
from runr.fleet.state import FleetStore


def _iso_to_epoch(value: Any) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def evaluate_health(
    fleet: FleetConfig,
    store: FleetStore,
    *,
    pools: list[dict[str, Any]] = (),
    since_hours: float = 24.0,
    require_heartbeat: bool = False,
    rate_limit_fn: Callable[[], dict[str, Any]] = github.rate_limit,
    list_jobs_fn: Callable[[str], list[dict[str, Any]]] = github.list_repo_jobs,
    clock: Callable[[], float] = time.time,
    day: str | None = None,
) -> dict[str, Any]:
    """Evaluate all operational SLO alerts, cost drift, API allowance, and security posture."""
    now = clock()
    alerts: list[dict[str, Any]] = []
    state = store.load()
    metrics = store.summarize_metrics(since_hours=since_hours)

    # 1. Controller heartbeat (> 60s missing/stale)
    hb = store.controller_heartbeat()
    hb_age: float | None = None
    if hb is not None and isinstance(hb.get("epoch"), (int, float)):
        hb_age = max(0.0, now - float(hb["epoch"]))
        if hb_age > 60.0:
            alerts.append(
                {
                    "severity": "critical",
                    "code": "controller_heartbeat_stale",
                    "detail": f"Controller heartbeat is {int(hb_age)}s old (> 60s).",
                }
            )
    elif require_heartbeat:
        alerts.append(
            {
                "severity": "critical",
                "code": "controller_heartbeat_stale",
                "detail": "Controller heartbeat has never been recorded.",
            }
        )

    # 2. Unresolved worker ownership (> 5 minutes)
    unresolved: list[str] = []
    for lease in store.expired_or_dead_leases(now=now, state=state):
        started = float(lease.get("started_at") or 0.0)
        if started == 0.0 or (now - started) > 300.0:
            unresolved.append(f"lease:{lease['lease_id']}({lease['member']})")
    for name, info in store.orphaned_started_vms(state=state):
        started = float((info.get("started_by_fleet") or {}).get("started_at") or 0.0)
        if started == 0.0 or (now - started) > 300.0:
            unresolved.append(f"vm:{name}")
    if unresolved:
        alerts.append(
            {
                "severity": "critical",
                "code": "unresolved_ownership",
                "detail": f"Unresolved worker ownership > 5m: {', '.join(unresolved)}",
            }
        )

    # 3. Failed shutdowns (immediate alert for recent vm_stop_failed)
    recent_stop_failures = store.read_events(
        since_hours=min(since_hours, 1.0), event="vm_stop_failed"
    )
    if recent_stop_failures:
        latest = recent_stop_failures[-1]
        alerts.append(
            {
                "severity": "critical",
                "code": "failed_shutdown",
                "detail": (
                    f"{len(recent_stop_failures)} failed VM shutdown(s) in the last hour "
                    f"(latest: {latest.get('member')}: {latest.get('error', '')})."
                ),
            }
        )

    # 4. Queue pickup p95 (> 60s)
    pickup_p95 = metrics["latency"].get("pickup_s_p95")
    if isinstance(pickup_p95, (int, float)) and pickup_p95 > 60.0:
        alerts.append(
            {
                "severity": "warn",
                "code": "pickup_p95_high",
                "detail": f"Queue pickup p95 is {pickup_p95}s (> 60s target).",
            }
        )

    # 5. Oldest eligible queued job (> 120s)
    oldest_queued_s: float | None = None
    jobs_by_repo: dict[str, list[dict[str, Any]]] = {}
    for pool in pools:
        repo = pool["repo"]
        required = {v.lower() for v in pool_config.labels(pool)}
        if repo not in jobs_by_repo:
            try:
                jobs_by_repo[repo] = list_jobs_fn(repo)
            except Exception as err:
                alerts.append(
                    {
                        "severity": "warn",
                        "code": "queue_inspection_failed",
                        "detail": f"Failed to inspect queue for {repo}: {redact(str(err), max_len=160)}",
                    }
                )
                jobs_by_repo[repo] = []
        for job in jobs_by_repo[repo]:
            if job.get("status") != "queued":
                continue
            if {v.lower() for v in job.get("labels", [])} != required:
                continue
            created = _iso_to_epoch(job.get("created_at"))
            if created is None:
                continue
            age = max(0.0, now - created)
            if oldest_queued_s is None or age > oldest_queued_s:
                oldest_queued_s = age
    if oldest_queued_s is not None and oldest_queued_s > 120.0:
        alerts.append(
            {
                "severity": "critical",
                "code": "oldest_queued_job",
                "detail": f"Oldest eligible queued job has waited {int(oldest_queued_s)}s (> 120s).",
            }
        )

    # 6. Remaining GitHub API allowance (< 20%)
    rate_info: dict[str, Any] | None = None
    try:
        rate_info = rate_limit_fn()
        if (
            isinstance(rate_info, dict)
            and float(rate_info.get("limit") or 0) > 0
            and float(rate_info.get("remaining_pct", 100.0)) < 20.0
        ):
            alerts.append(
                {
                    "severity": "critical",
                    "code": "github_rate_limit_low",
                    "detail": (
                        f"GitHub API allowance is {rate_info['remaining']}/{rate_info['limit']} "
                        f"({rate_info['remaining_pct']}% < 20%)."
                    ),
                }
            )
    except Exception as err:
        alerts.append(
            {
                "severity": "warn",
                "code": "github_rate_limit_unavailable",
                "detail": f"Could not query GitHub rate limit: {redact(str(err), max_len=160)}",
            }
        )

    # 7. Daily spending (> 80% of daily budget) and cost reconciliation drift
    total_spend = store.daily_spend(day=day, state=state)
    daily_budget = fleet.defaults.max_daily_usd
    if daily_budget > 0 and (total_spend / daily_budget) >= 0.80:
        pct = round((total_spend / daily_budget) * 100.0, 1)
        alerts.append(
            {
                "severity": "critical" if pct >= 100.0 else "warn",
                "code": "daily_spend_high",
                "detail": f"Daily estimated spend ${total_spend:.4f} is {pct}% of ${daily_budget:.2f} budget.",
            }
        )

    providers = sorted(
        {m.provider for m in fleet.members if m.mode == MemberMode.ORCHESTRATED}
    )
    cost_reconciliation: dict[str, dict[str, Any]] = {}
    for prov in providers:
        recon = store.reconcile_cost(prov, day=day, state=state)
        cost_reconciliation[prov] = recon
        delta = recon.get("provider_delta_usd")
        drift = recon.get("drift_usd")
        estimated = float(recon.get("estimated_usd") or 0.0)
        if isinstance(delta, (int, float)) and isinstance(drift, (int, float)):
            if drift > max(0.10, estimated * 0.20):
                alerts.append(
                    {
                        "severity": "warn",
                        "code": "cost_drift",
                        "detail": (
                            f"Provider {prov} actual balance drop (${delta:.4f}) exceeds "
                            f"recorded estimate (${estimated:.4f}) by ${drift:.4f}."
                        ),
                    }
                )

    # 8. Consecutive provider/member failures (>= threshold)
    threshold = fleet.defaults.circuit_breaker_threshold
    for name, info in state.get("members", {}).items():
        circuit = info.get("circuit")
        if not isinstance(circuit, dict):
            continue
        failures = int(circuit.get("consecutive_failures") or 0)
        open_until = float(circuit.get("open_until") or 0.0)
        if failures >= threshold or open_until > now:
            alerts.append(
                {
                    "severity": "critical",
                    "code": "consecutive_failures",
                    "detail": (
                        f"Member {name} has {failures} consecutive failure(s): "
                        f"{circuit.get('last_error', '')}"
                    ),
                }
            )

    has_critical = any(a["severity"] == "critical" for a in alerts)
    return {
        "ok": not has_critical,
        "paused": bool(state.get("paused")),
        "heartbeat_age_s": round(hb_age, 1) if hb_age is not None else None,
        "oldest_queued_s": round(oldest_queued_s, 1)
        if oldest_queued_s is not None
        else None,
        "daily_spend_usd": round(total_spend, 4),
        "daily_budget_usd": daily_budget,
        "github_rate_limit": rate_info,
        "cost_reconciliation": cost_reconciliation,
        "alerts": alerts,
        "security": audit_security_posture(fleet),
        "metrics": metrics,
    }
