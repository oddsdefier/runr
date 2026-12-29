"""SQLite WAL fleet state store, advisory locks, fencing tokens, circuit breakers, cost reconciliation, and telemetry."""

from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import json
import math
import os
import secrets
import socket
import sqlite3
import stat
import tempfile
import threading
import time
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Callable
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from runr.fleet.models import (
    LeaderLease,
    PermanentError,
    StaleLeaderError,
    WorkerState,
    redact,
)

MAX_EVENT_LOG_BYTES = 10 * 1024 * 1024
MAX_EVENT_ROTATIONS = 3
MAX_STATE_BYTES = 2 * 1024 * 1024
EVENT_RETENTION_DAYS = 90

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leader_leases (
    scope TEXT PRIMARY KEY,
    leader_id TEXT NOT NULL,
    fence_token INTEGER NOT NULL,
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    lease_id TEXT PRIMARY KEY,
    member TEXT NOT NULL,
    repo TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT '',
    pid INTEGER,
    expires_at REAL NOT NULL DEFAULT 0,
    data_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_leases_member ON leases(member);
CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(expires_at);
CREATE TABLE IF NOT EXISTS members (
    name TEXT PRIMARY KEY,
    data_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS daily_spend (
    day TEXT NOT NULL,
    provider TEXT NOT NULL,
    usd REAL NOT NULL,
    PRIMARY KEY (day, provider)
);
CREATE TABLE IF NOT EXISTS provider_cooldowns (
    provider TEXT PRIMARY KEY,
    until_epoch REAL NOT NULL,
    reason TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS balance_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL,
    day TEXT NOT NULL,
    epoch REAL NOT NULL,
    balance_usd REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_balance_provider_day ON balance_snapshots(provider, day, epoch);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch REAL NOT NULL,
    ts TEXT NOT NULL,
    level TEXT NOT NULL,
    event TEXT NOT NULL,
    run_id TEXT NOT NULL,
    entry_point TEXT NOT NULL,
    provider TEXT,
    member TEXT,
    data_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_epoch ON events(epoch);
CREATE INDEX IF NOT EXISTS idx_events_name_epoch ON events(event, epoch);
"""


def fleet_state_dir() -> Path:
    if "RUNR_FLEET_STATE_DIR" in os.environ:
        return Path(os.environ["RUNR_FLEET_STATE_DIR"])
    return Path.home() / ".local/state/runr/fleet"


def has_sqlite_state(root: Path | None = None) -> bool:
    base = fleet_state_dir() if root is None else Path(root)
    return (base / "fleet.db").exists() or (base / "state.json").exists()


class EmptyReadOnlyState:
    """In-memory empty state view used for previews before any SQLite DB exists."""

    def load(self) -> dict[str, Any]:
        return _empty_state()

    def is_paused(self) -> tuple[bool, str]:
        return False, ""

    def daily_spend(
        self, *, provider: str | None = None, day: str | None = None
    ) -> float:
        return 0.0

    def circuit_open_until(
        self, member: str, *, now: float | None = None
    ) -> float | None:
        return None

    def provider_cooldown_until(
        self, provider: str, *, now: float | None = None
    ) -> float | None:
        return None

    def expired_or_dead_leases(self, now: float | None = None) -> list[dict[str, Any]]:
        return []

    def orphaned_started_vms(self) -> list[tuple[str, dict[str, Any]]]:
        return []


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _utc_day(now: float | None = None) -> str:
    ts = time.time() if now is None else now
    return dt.datetime.fromtimestamp(ts, tz=dt.UTC).strftime("%Y-%m-%d")


def _pid_alive(pid: int) -> bool:
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil(len(ordered) * pct / 100.0) - 1))
    return round(ordered[idx], 3)


def _empty_state() -> dict[str, Any]:
    return {
        "version": 1,
        "paused": False,
        "pause_reason": "",
        "paused_at": None,
        "leases": {},
        "members": {},
        "daily_spend": {},
    }


def _sanitize_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact(value, max_len=500)
    if isinstance(value, dict):
        return {str(k): _sanitize_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(v) for v in value]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact(str(value), max_len=500)


def _heartbeat_payload(
    run_id: str, *, pid: int | None = None, now: float | None = None
) -> dict[str, Any]:
    ts = time.time() if now is None else float(now)
    return {
        "run_id": run_id,
        "pid": os.getpid() if pid is None else pid,
        "epoch": round(ts, 3),
        "ts": _utc_now(),
    }


@contextmanager
def sqlite_backup(destination: Path):
    """Publish a private SQLite snapshot only after the entire copy succeeds."""
    dest = Path(destination)
    for candidate in (dest.parent, dest):
        if candidate.is_symlink():
            raise PermanentError(f"Refusing symlinked backup path: {candidate}")
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".fleet-backup.", dir=dest.parent)
    os.close(fd)
    try:
        with closing(sqlite3.connect(tmp_name)) as dst, dst:
            yield dst
        os.replace(tmp_name, dest)
    finally:
        Path(tmp_name).unlink(missing_ok=True)


class FleetState(ABC):
    """State changes and reporting shared by both transaction backends."""

    @abstractmethod
    def load(self) -> dict[str, Any]: ...

    @abstractmethod
    def update(
        self,
        fn: Callable[[dict[str, Any]], Any],
        *,
        require_fence_token: int | None = None,
    ) -> Any: ...

    @abstractmethod
    def current_fence_token(self) -> int: ...

    @abstractmethod
    def _balance_snapshots(self, provider: str, day: str) -> list[float]: ...

    @abstractmethod
    def _write_event(self, record: dict[str, Any], payload: str) -> None: ...

    @abstractmethod
    def _fetch_event_rows(
        self, cutoff: float, *, event: str | None = None
    ) -> list[tuple[str]]: ...

    def reconcile_cost(
        self, provider: str, *, day: str | None = None
    ) -> dict[str, Any]:
        bucket = _utc_day() if day is None else day
        estimated = self.daily_spend(provider=provider, day=bucket)
        balances = self._balance_snapshots(provider, bucket)
        if len(balances) < 2:
            return {
                "provider": provider,
                "day": bucket,
                "samples": len(balances),
                "estimated_usd": round(estimated, 6),
                "provider_delta_usd": None,
                "drift_usd": None,
            }
        # Sum positive drops so wallet top-ups do not mask actual provider spend.
        delta = sum(
            max(0.0, balances[i] - balances[i + 1]) for i in range(len(balances) - 1)
        )
        return {
            "provider": provider,
            "day": bucket,
            "samples": len(balances),
            "first_balance_usd": round(balances[0], 6),
            "last_balance_usd": round(balances[-1], 6),
            "estimated_usd": round(estimated, 6),
            "provider_delta_usd": round(delta, 6),
            "drift_usd": round(delta - estimated, 6),
        }

    def emit_event(
        self,
        event: str,
        *,
        level: str = "info",
        run_id: str = "",
        entry_point: str | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        ep = entry_point or os.environ.get("RUNR_ENTRY_POINT") or "cli"
        epoch = round(time.time(), 3)
        ts = _utc_now()
        rid = run_id or secrets.token_hex(6)
        record: dict[str, Any] = {
            "ts": ts,
            "epoch": epoch,
            "level": level,
            "event": event,
            "run_id": rid,
            "entry_point": ep,
        }
        for key, value in fields.items():
            if value is not None:
                record[key] = _sanitize_value(value)
        payload = json.dumps(record, sort_keys=True)
        self._write_event(record, payload)
        return record

    def read_events(
        self, *, since_hours: float = 24.0, event: str | None = None
    ) -> list[dict[str, Any]]:
        cutoff = time.time() - (since_hours * 3600.0)
        out: list[dict[str, Any]] = []
        for (raw,) in self._fetch_event_rows(cutoff, event=event):
            try:
                rec = json.loads(raw)
                if isinstance(rec, dict):
                    out.append(rec)
            except json.JSONDecodeError:
                continue
        return out

    def set_worker_state(
        self,
        member: str,
        state: WorkerState | str,
        *,
        provider: str | None = None,
        target: str | None = None,
        operation: str = "",
        deadline: float | None = None,
        result: str = "",
        now: float | None = None,
        require_fence_token: int | None = None,
    ) -> None:
        ts = time.time() if now is None else float(now)
        state_val = state.value if isinstance(state, WorkerState) else str(state)

        def _mut(doc: dict[str, Any]) -> None:
            entry = doc["members"].setdefault(member, {})
            if provider is not None:
                entry["provider"] = provider
            if target is not None:
                entry["target"] = target
            entry["worker_state"] = {
                "state": state_val,
                "operation": redact(operation, max_len=120),
                "deadline": round(deadline, 3) if deadline is not None else None,
                "result": redact(result, max_len=240),
                "updated_at": round(ts, 3),
            }

        self.update(_mut, require_fence_token=require_fence_token)

    def is_paused(self) -> tuple[bool, str]:
        state = self.load()
        return bool(state.get("paused")), str(state.get("pause_reason") or "")

    def set_paused(self, paused: bool, reason: str = "") -> None:
        def _mut(state: dict[str, Any]) -> None:
            state["paused"] = bool(paused)
            state["pause_reason"] = redact(reason, max_len=200) if paused else ""
            state["paused_at"] = _utc_now() if paused else None

        self.update(_mut)

    def record_vm_started(
        self,
        member: str,
        provider: str,
        run_id: str,
        *,
        target: str,
        pid: int | None = None,
        fence_token: int | None = None,
        require_fence_token: int | None = None,
    ) -> None:
        owner_pid = os.getpid() if pid is None else pid
        token = self.current_fence_token() if fence_token is None else fence_token

        def _mut(state: dict[str, Any]) -> None:
            entry = state["members"].setdefault(member, {})
            entry["provider"] = provider
            entry["target"] = target
            entry["started_by_fleet"] = {
                "run_id": run_id,
                "pid": owner_pid,
                "fence_token": token,
                "started_at": time.time(),
            }

        self.update(_mut, require_fence_token=require_fence_token)

    def clear_vm_started(
        self,
        member: str,
        *,
        run_id: str | None = None,
        fence_token: int | None = None,
        require_fence_token: int | None = None,
    ) -> bool:
        def _mut(state: dict[str, Any]) -> bool:
            entry = state["members"].get(member)
            if not entry:
                return False
            started = entry.get("started_by_fleet")
            if not isinstance(started, dict):
                return False
            if run_id is not None and started.get("run_id") != run_id:
                return False
            if fence_token is not None and started.get("fence_token") != fence_token:
                return False
            entry.pop("started_by_fleet", None)
            return True

        return bool(self.update(_mut, require_fence_token=require_fence_token))

    def upsert_lease(
        self,
        lease: dict[str, Any],
        *,
        require_fence_token: int | None = None,
    ) -> None:
        lease_id = str(lease["lease_id"])

        def _mut(state: dict[str, Any]) -> None:
            state["leases"][lease_id] = dict(lease)

        self.update(_mut, require_fence_token=require_fence_token)

    def close_lease(self, lease_id: str, status: str, detail: str = "") -> None:
        def _mut(state: dict[str, Any]) -> None:
            state["leases"].pop(lease_id, None)

        self.update(_mut)

    def record_member_success(
        self, member: str, *, health: dict[str, Any] | None = None
    ) -> None:
        def _mut(state: dict[str, Any]) -> None:
            entry = state["members"].setdefault(member, {})
            entry["circuit"] = {
                "consecutive_failures": 0,
                "open_until": 0.0,
                "last_error": "",
                "last_ok_at": _utc_now(),
            }
            if health is not None:
                entry["last_health"] = health

        self.update(_mut)

    def record_member_failure(
        self,
        member: str,
        error: str,
        *,
        threshold: int = 3,
        cooldown_seconds: int = 300,
        now: float | None = None,
    ) -> bool:
        ts = time.time() if now is None else now
        opened = False

        def _mut(state: dict[str, Any]) -> None:
            nonlocal opened
            entry = state["members"].setdefault(member, {})
            circuit = entry.setdefault(
                "circuit",
                {
                    "consecutive_failures": 0,
                    "open_until": 0.0,
                    "last_error": "",
                    "last_ok_at": None,
                },
            )
            failures = int(circuit.get("consecutive_failures", 0)) + 1
            circuit["consecutive_failures"] = failures
            circuit["last_error"] = redact(error, max_len=250)
            if failures >= threshold:
                circuit["open_until"] = ts + cooldown_seconds
                opened = True

        self.update(_mut)
        return opened

    def circuit_open_until(
        self, member: str, *, now: float | None = None
    ) -> float | None:
        ts = time.time() if now is None else now
        state = self.load()
        circuit = state.get("members", {}).get(member, {}).get("circuit")
        if not isinstance(circuit, dict):
            return None
        open_until = float(circuit.get("open_until", 0.0))
        return open_until if open_until > ts else None

    def add_spend(self, provider: str, usd: float, *, day: str | None = None) -> float:
        if usd <= 0:
            return self.daily_spend(provider=provider, day=day)
        bucket = _utc_day() if day is None else day

        def _mut(state: dict[str, Any]) -> float:
            spend = state["daily_spend"].setdefault(bucket, {})
            spend[provider] = round(float(spend.get(provider, 0.0)) + usd, 6)
            spend["_total"] = round(float(spend.get("_total", 0.0)) + usd, 6)
            keys = sorted(state["daily_spend"].keys())
            while len(keys) > 60:
                state["daily_spend"].pop(keys.pop(0), None)
            return spend[provider]

        return float(self.update(_mut))

    def daily_spend(
        self, *, provider: str | None = None, day: str | None = None
    ) -> float:
        bucket = _utc_day() if day is None else day
        state = self.load()
        spend = state.get("daily_spend", {}).get(bucket, {})
        if provider is None:
            return float(spend.get("_total", 0.0))
        return float(spend.get(provider, 0.0))

    def summarize_metrics(self, *, since_hours: float = 24.0) -> dict[str, Any]:
        events = self.read_events(since_hours=since_hours)
        by_provider: dict[str, dict[str, Any]] = defaultdict(
            lambda: {
                "completed": 0,
                "failed": 0,
                "timeout": 0,
                "transport_lost": 0,
                "cancelled": 0,
                "wake_ms": [],
                "pickup_s": [],
                "job_s": [],
                "cost_usd": 0.0,
                "circuit_trips": 0,
                "rate_limits": 0,
            }
        )
        conclusions: dict[str, int] = defaultdict(int)
        counted_conclusions: set[tuple[str, Any, Any]] = set()
        totals: dict[str, Any] = {
            "completed": 0,
            "failed": 0,
            "timeout": 0,
            "transport_lost": 0,
            "cancelled": 0,
            "budget_blocks": 0,
            "reconciled_leases": 0,
            "emergency_stops": 0,
            "vm_stop_failures": 0,
            "cost_usd": 0.0,
            "conclusions": {},
        }
        all_wake: list[float] = []
        all_pickup: list[float] = []
        all_job: list[float] = []

        def _record_conclusion(rec: dict[str, Any], prov: str) -> None:
            conclusion = rec.get("job_conclusion")
            if not (isinstance(conclusion, str) and conclusion):
                return
            rid = rec.get("runner_id")
            key = (prov, rec.get("member"), rid) if rid is not None else None
            if key is None or key not in counted_conclusions:
                conclusions[conclusion] += 1
                if key is not None:
                    counted_conclusions.add(key)

        for rec in events:
            ev = rec.get("event")
            prov = str(rec.get("provider") or "unknown")
            if ev == "job_finished":
                status = str(rec.get("status") or "failed")
                if status in totals:
                    totals[status] += 1
                    by_provider[prov][status] += 1
                _record_conclusion(rec, prov)
                if isinstance(rec.get("duration_s"), (int, float)):
                    val = float(rec["duration_s"])
                    all_job.append(val)
                    by_provider[prov]["job_s"].append(val)
                if isinstance(rec.get("pickup_s"), (int, float)):
                    val = float(rec["pickup_s"])
                    all_pickup.append(val)
                    by_provider[prov]["pickup_s"].append(val)
            elif ev == "member_ready" and isinstance(rec.get("wake_ms"), (int, float)):
                val = float(rec["wake_ms"])
                all_wake.append(val)
                by_provider[prov]["wake_ms"].append(val)
            elif ev == "cost_recorded" and isinstance(
                rec.get("cost_usd"), (int, float)
            ):
                usd = float(rec["cost_usd"])
                totals["cost_usd"] = round(totals["cost_usd"] + usd, 6)
                by_provider[prov]["cost_usd"] = round(
                    by_provider[prov]["cost_usd"] + usd, 6
                )
            elif ev == "circuit_opened":
                by_provider[prov]["circuit_trips"] += 1
            elif ev == "rate_limited":
                by_provider[prov]["rate_limits"] += 1
            elif ev == "budget_blocked":
                totals["budget_blocks"] += 1
            elif ev == "lease_reconciled":
                totals["reconciled_leases"] += 1
                _record_conclusion(rec, prov)
            elif ev == "emergency_stop":
                totals["emergency_stops"] += 1
            elif ev == "vm_stop_failed":
                totals["vm_stop_failures"] += 1

        totals["conclusions"] = dict(sorted(conclusions.items()))
        providers_out = {}
        for prov, stats in sorted(by_provider.items()):
            providers_out[prov] = {
                "completed": stats["completed"],
                "failed": stats["failed"],
                "timeout": stats["timeout"],
                "transport_lost": stats["transport_lost"],
                "cancelled": stats["cancelled"],
                "circuit_trips": stats["circuit_trips"],
                "rate_limits": stats["rate_limits"],
                "cost_usd": stats["cost_usd"],
                "wake_ms_p50": _percentile(stats["wake_ms"], 50),
                "wake_ms_p95": _percentile(stats["wake_ms"], 95),
                "pickup_s_p50": _percentile(stats["pickup_s"], 50),
                "pickup_s_p95": _percentile(stats["pickup_s"], 95),
                "job_s_p50": _percentile(stats["job_s"], 50),
                "job_s_p95": _percentile(stats["job_s"], 95),
                "job_s_p99": _percentile(stats["job_s"], 99),
            }

        return {
            "since_hours": since_hours,
            "events_scanned": len(events),
            "totals": totals,
            "latency": {
                "wake_ms_p50": _percentile(all_wake, 50),
                "wake_ms_p95": _percentile(all_wake, 95),
                "pickup_s_p50": _percentile(all_pickup, 50),
                "pickup_s_p95": _percentile(all_pickup, 95),
                "job_s_p50": _percentile(all_job, 50),
                "job_s_p95": _percentile(all_job, 95),
                "job_s_p99": _percentile(all_job, 99),
            },
            "providers": providers_out,
        }


class FleetStore(FleetState):
    """Durable SQLite WAL state + indexed telemetry + atomic state.json/events.jsonl mirrors."""

    def __init__(self, root: Path | None = None) -> None:
        self.root = fleet_state_dir() if root is None else Path(root)
        self._lock = threading.RLock()
        self._ensure_dir()
        with self._lock, self.flock("state-io", blocking=True):
            with self._connect() as conn:
                conn.executescript(_SCHEMA)
                self._sync_from_legacy_json(conn)

    def _ensure_dir(self) -> None:
        parent = self.root.parent
        for candidate in (parent, self.root):
            if candidate.is_symlink():
                raise PermanentError(
                    f"Refusing symlinked fleet state path: {candidate}"
                )
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root.chmod(0o700)

    @property
    def db_path(self) -> Path:
        return self.root / "fleet.db"

    @property
    def state_path(self) -> Path:
        return self.root / "state.json"

    @property
    def events_path(self) -> Path:
        return self.root / "events.jsonl"

    def _check_no_symlinks(self) -> None:
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{self.db_path}{suffix}")
            if p.is_symlink():
                raise PermanentError(f"Refusing symlinked fleet DB file: {p}")

    @contextmanager
    def _connect(self):
        self._ensure_dir()
        self._check_no_symlinks()
        existed = self.db_path.exists()
        conn = sqlite3.connect(self.db_path, timeout=15.0, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA busy_timeout=5000")
            if not existed and self.db_path.exists():
                self.db_path.chmod(0o600)
            yield conn
        finally:
            conn.close()

    @contextmanager
    def flock(self, scope: str = "fleet", *, blocking: bool = False):
        if scope == "fleet-setup":
            with (
                self.flock("fleet-drain", blocking=blocking),
                self.flock("fleet-reconcile", blocking=blocking),
            ):
                yield
            return
        self._ensure_dir()
        safe = hashlib.sha256(scope.encode()).hexdigest()[:16]
        lock_file = self.root / f"{safe}.lock"
        fd = os.open(lock_file, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a+") as handle:
            flags = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                fcntl.flock(handle, flags)
            except BlockingIOError:
                raise PermanentError(
                    f"Another runr fleet process already holds lock {scope!r}"
                ) from None
            handle.seek(0)
            handle.truncate()
            handle.write(f"{os.getpid()}\n")
            handle.flush()
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _get_meta(self, conn: sqlite3.Connection, key: str, default: Any = None) -> Any:
        row = conn.execute(
            "SELECT value_json FROM meta WHERE key = ?", (key,)
        ).fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except ValueError:
            return default

    def _set_meta(self, conn: sqlite3.Connection, key: str, value: Any) -> None:
        conn.execute(
            "INSERT INTO meta(key, value_json) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            (key, json.dumps(value)),
        )

    def _read_legacy_json(self) -> tuple[dict[str, Any], int] | None:
        if not self.state_path.exists():
            return None
        fd = os.open(self.state_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_STATE_BYTES:
                raise PermanentError(f"Invalid fleet state file: {self.state_path}")
            raw = stream.read(MAX_STATE_BYTES + 1)
            mtime_ns = info.st_mtime_ns
        try:
            data = json.loads(raw)
        except ValueError:
            raise PermanentError(f"Malformed fleet state: {self.state_path}") from None
        if (
            not isinstance(data, dict)
            or data.get("version") != 1
            or any(
                not isinstance(data.get(k, {}), dict)
                for k in ("leases", "members", "daily_spend")
            )
        ):
            raise PermanentError(f"Invalid fleet state: {self.state_path}")
        merged = _empty_state()
        merged.update(data)
        return merged, mtime_ns

    def _write_state_to_db(
        self, conn: sqlite3.Connection, state: dict[str, Any]
    ) -> None:
        self._set_meta(conn, "paused", bool(state.get("paused", False)))
        self._set_meta(conn, "pause_reason", str(state.get("pause_reason") or ""))
        self._set_meta(conn, "paused_at", state.get("paused_at"))

        conn.execute("DELETE FROM leases")
        for lease_id, lease in state.get("leases", {}).items():
            conn.execute(
                "INSERT INTO leases(lease_id, member, repo, state, pid, expires_at, data_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    str(lease_id),
                    str(lease.get("member") or ""),
                    str(lease.get("repo") or ""),
                    str(lease.get("state") or ""),
                    lease.get("pid") if isinstance(lease.get("pid"), int) else None,
                    float(lease.get("expires_at") or 0.0),
                    json.dumps(lease, sort_keys=True),
                ),
            )

        conn.execute("DELETE FROM members")
        for name, info in state.get("members", {}).items():
            conn.execute(
                "INSERT INTO members(name, data_json) VALUES (?, ?)",
                (str(name), json.dumps(info, sort_keys=True)),
            )

        conn.execute("DELETE FROM daily_spend")
        for day, buckets in state.get("daily_spend", {}).items():
            if not isinstance(buckets, dict):
                continue
            for provider, usd in buckets.items():
                if isinstance(usd, (int, float)) and not isinstance(usd, bool):
                    conn.execute(
                        "INSERT INTO daily_spend(day, provider, usd) VALUES (?, ?, ?)",
                        (str(day), str(provider), float(usd)),
                    )

    def _read_state_from_db(self, conn: sqlite3.Connection) -> dict[str, Any]:
        state = _empty_state()
        state["paused"] = bool(self._get_meta(conn, "paused", False))
        state["pause_reason"] = str(self._get_meta(conn, "pause_reason", "") or "")
        state["paused_at"] = self._get_meta(conn, "paused_at", None)
        for lease_id, data_json in conn.execute(
            "SELECT lease_id, data_json FROM leases"
        ):
            state["leases"][lease_id] = json.loads(data_json)
        for name, data_json in conn.execute("SELECT name, data_json FROM members"):
            state["members"][name] = json.loads(data_json)
        for day, provider, usd in conn.execute(
            "SELECT day, provider, usd FROM daily_spend"
        ):
            state["daily_spend"].setdefault(day, {})[provider] = float(usd)
        return state

    def _sync_from_legacy_json(self, conn: sqlite3.Connection) -> None:
        if not self.state_path.exists():
            return
        recorded_mtime = self._get_meta(conn, "state_json_mtime_ns")
        try:
            st = os.lstat(self.state_path)
        except OSError:
            return
        if stat.S_ISLNK(st.st_mode):
            raise PermanentError(f"Refusing symlinked fleet state: {self.state_path}")
        if recorded_mtime == st.st_mtime_ns:
            return
        loaded = self._read_legacy_json()
        if loaded is None:
            return
        state, mtime_ns = loaded
        conn.execute("BEGIN IMMEDIATE")
        try:
            self._write_state_to_db(conn, state)
            self._set_meta(conn, "state_json_mtime_ns", mtime_ns)
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def _write_json_mirror(
        self, conn: sqlite3.Connection, state: dict[str, Any]
    ) -> None:
        self._ensure_dir()
        if self.state_path.is_symlink():
            raise PermanentError(f"Refusing symlinked fleet state: {self.state_path}")
        payload = json.dumps(state, indent=2, sort_keys=True).encode("utf-8") + b"\n"
        fd, tmp_name = tempfile.mkstemp(prefix=".state.", dir=self.root)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_name, self.state_path)
            st = os.lstat(self.state_path)
            self._set_meta(conn, "state_json_mtime_ns", st.st_mtime_ns)
        except BaseException:
            Path(tmp_name).unlink(missing_ok=True)
            raise

    def load(self) -> dict[str, Any]:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            self._sync_from_legacy_json(conn)
            return self._read_state_from_db(conn)

    def _assert_fence_unlocked(
        self,
        conn: sqlite3.Connection,
        require_fence_token: int | None,
        *,
        scope: str = "fleet-drain",
    ) -> None:
        if require_fence_token is None:
            return
        meta_token = int(self._get_meta(conn, "fence_token", 0) or 0)
        row = conn.execute(
            "SELECT leader_id, fence_token FROM leader_leases WHERE scope = ?",
            (scope,),
        ).fetchone()
        leader_token = int(row[1]) if row is not None else 0
        current = max(meta_token, leader_token)
        if row is None or require_fence_token != current or leader_token != current:
            raise StaleLeaderError(
                f"Stale controller fence token {require_fence_token} (active: {current})"
            )

    def acquire_leader(
        self,
        scope: str = "fleet-drain",
        *,
        leader_id: str | None = None,
        ttl_seconds: float = 60.0,
        now: float | None = None,
    ) -> LeaderLease:
        ts = time.time() if now is None else float(now)
        lid = leader_id or f"{socket.gethostname()}:{os.getpid()}"
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT leader_id, fence_token, acquired_at, expires_at "
                    "FROM leader_leases WHERE scope = ?",
                    (scope,),
                ).fetchone()
                if row is not None and float(row[3]) > ts and str(row[0]) != lid:
                    raise StaleLeaderError(
                        f"Leadership for {scope!r} is held by {row[0]!r}"
                    )
                meta_token = int(self._get_meta(conn, "fence_token", 0) or 0)
                existing_token = int(row[1]) if row is not None else 0
                next_token = max(meta_token, existing_token) + 1
                expires_at = ts + float(ttl_seconds)
                conn.execute(
                    "INSERT INTO leader_leases(scope, leader_id, fence_token, acquired_at, expires_at) "
                    "VALUES (?, ?, ?, ?, ?) "
                    "ON CONFLICT(scope) DO UPDATE SET "
                    "leader_id = excluded.leader_id, fence_token = excluded.fence_token, "
                    "acquired_at = excluded.acquired_at, expires_at = excluded.expires_at",
                    (scope, lid, next_token, ts, expires_at),
                )
                self._set_meta(conn, "fence_token", next_token)
                self._set_meta(conn, "controller_id", lid)
                conn.execute("COMMIT")
                return LeaderLease(
                    scope=scope,
                    leader_id=lid,
                    fence_token=next_token,
                    acquired_at=ts,
                    expires_at=expires_at,
                )
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def renew_leader(
        self,
        scope: str = "fleet-drain",
        *,
        leader_id: str,
        fence_token: int,
        ttl_seconds: float = 60.0,
        now: float | None = None,
    ) -> LeaderLease:
        ts = time.time() if now is None else float(now)
        expires_at = ts + float(ttl_seconds)
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT leader_id, fence_token, acquired_at FROM leader_leases WHERE scope = ?",
                    (scope,),
                ).fetchone()
                if (
                    row is None
                    or str(row[0]) != leader_id
                    or int(row[1]) != fence_token
                ):
                    raise StaleLeaderError(
                        f"Lost leadership for {scope!r} (token {fence_token})"
                    )
                conn.execute(
                    "UPDATE leader_leases SET expires_at = ? "
                    "WHERE scope = ? AND leader_id = ? AND fence_token = ?",
                    (expires_at, scope, leader_id, fence_token),
                )
                conn.execute("COMMIT")
                return LeaderLease(
                    scope=scope,
                    leader_id=leader_id,
                    fence_token=fence_token,
                    acquired_at=float(row[2]),
                    expires_at=expires_at,
                )
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def release_leader(
        self,
        scope: str = "fleet-drain",
        *,
        leader_id: str,
        fence_token: int,
    ) -> bool:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    "DELETE FROM leader_leases WHERE scope = ? AND leader_id = ? AND fence_token = ?",
                    (scope, leader_id, fence_token),
                )
                conn.execute("COMMIT")
                return cur.rowcount > 0
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def current_leader(
        self, scope: str = "fleet-drain", *, now: float | None = None
    ) -> LeaderLease | None:
        ts = time.time() if now is None else float(now)
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            row = conn.execute(
                "SELECT leader_id, fence_token, acquired_at, expires_at "
                "FROM leader_leases WHERE scope = ?",
                (scope,),
            ).fetchone()
            if row is None or float(row[3]) <= ts:
                return None
            return LeaderLease(
                scope=scope,
                leader_id=str(row[0]),
                fence_token=int(row[1]),
                acquired_at=float(row[2]),
                expires_at=float(row[3]),
            )

    def update(
        self,
        fn: Callable[[dict[str, Any]], Any],
        *,
        require_fence_token: int | None = None,
    ) -> Any:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            self._sync_from_legacy_json(conn)
            conn.execute("BEGIN IMMEDIATE")
            try:
                self._assert_fence_unlocked(conn, require_fence_token)
                state = self._read_state_from_db(conn)
                result = fn(state)
                self._write_state_to_db(conn, state)
                self._write_json_mirror(conn, state)
                conn.execute("COMMIT")
                return result
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def backup(self, destination: Path) -> Path:
        with (
            sqlite_backup(destination) as dst,
            self._lock,
            self.flock("state-io", blocking=True),
            self._connect() as src,
        ):
            src.backup(dst)
        return Path(destination)

    def acquire_fence_token(self, controller_id: str | None = None) -> int:
        cid = controller_id or f"{socket.gethostname()}:{os.getpid()}"
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                token = int(self._get_meta(conn, "fence_token", 0) or 0) + 1
                self._set_meta(conn, "fence_token", token)
                self._set_meta(conn, "controller_id", cid)
                conn.execute("COMMIT")
                return token
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def current_fence_token(self) -> int:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            return int(self._get_meta(conn, "fence_token", 0) or 0)

    def record_heartbeat(
        self,
        run_id: str,
        *,
        pid: int | None = None,
        now: float | None = None,
    ) -> None:
        payload = _heartbeat_payload(run_id, pid=pid, now=now)
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                self._set_meta(conn, "controller_heartbeat", payload)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def controller_heartbeat(self) -> dict[str, Any] | None:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            val = self._get_meta(conn, "controller_heartbeat")
            return dict(val) if isinstance(val, dict) else None

    def set_provider_cooldown(
        self, provider: str, *, until: float, reason: str = ""
    ) -> None:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO provider_cooldowns(provider, until_epoch, reason) VALUES (?, ?, ?) "
                    "ON CONFLICT(provider) DO UPDATE SET "
                    "until_epoch = MAX(provider_cooldowns.until_epoch, excluded.until_epoch), "
                    "reason = excluded.reason",
                    (provider, float(until), redact(reason, max_len=160)),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def provider_cooldown_until(
        self, provider: str, *, now: float | None = None
    ) -> float | None:
        ts = time.time() if now is None else float(now)
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            row = conn.execute(
                "SELECT until_epoch FROM provider_cooldowns WHERE provider = ?",
                (provider,),
            ).fetchone()
            if row is None:
                return None
            until = float(row[0])
            return until if until > ts else None

    def record_balance_snapshot(
        self,
        provider: str,
        balance_usd: float,
        *,
        day: str | None = None,
        now: float | None = None,
    ) -> None:
        ts = time.time() if now is None else float(now)
        bucket = _utc_day(ts) if day is None else day
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO balance_snapshots(provider, day, epoch, balance_usd) VALUES (?, ?, ?, ?)",
                    (provider, bucket, ts, float(balance_usd)),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def _balance_snapshots(self, provider: str, day: str) -> list[float]:
        with self._lock, self.flock("state-io", blocking=True), self._connect() as conn:
            rows = conn.execute(
                "SELECT balance_usd FROM balance_snapshots "
                "WHERE provider = ? AND day = ? ORDER BY epoch ASC, id ASC",
                (provider, day),
            ).fetchall()
        return [float(r[0]) for r in rows]

    def expired_or_dead_leases(self, now: float | None = None) -> list[dict[str, Any]]:
        ts = time.time() if now is None else now
        state = self.load()
        stale = []
        for lease in state.get("leases", {}).values():
            pid = lease.get("pid")
            expires_at = float(lease.get("expires_at", 0))
            if (isinstance(pid, int) and not _pid_alive(pid)) or ts >= expires_at:
                stale.append(dict(lease))
        return stale

    def orphaned_started_vms(self) -> list[tuple[str, dict[str, Any]]]:
        state = self.load()
        orphans = []
        for member, info in state.get("members", {}).items():
            started = info.get("started_by_fleet")
            if isinstance(started, dict):
                pid = started.get("pid")
                if not isinstance(pid, int) or not _pid_alive(pid):
                    orphans.append((member, dict(info)))
        return orphans

    def _rotate_events_if_needed(self) -> None:
        if not self.events_path.exists():
            return
        if self.events_path.is_symlink():
            raise PermanentError(f"Refusing symlinked events log: {self.events_path}")
        if self.events_path.stat().st_size < MAX_EVENT_LOG_BYTES:
            return
        for idx in range(MAX_EVENT_ROTATIONS, 0, -1):
            src = (
                self.events_path if idx == 1 else self.root / f"events.jsonl.{idx - 1}"
            )
            dst = self.root / f"events.jsonl.{idx}"
            if src.exists() and not src.is_symlink():
                os.replace(src, dst)

    def _write_event(self, record: dict[str, Any], payload: str) -> None:
        epoch = record["epoch"]
        with self._lock, self.flock("events-io", blocking=True):
            self._ensure_dir()
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        "INSERT INTO events(epoch, ts, level, event, run_id, entry_point, provider, member, data_json) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            epoch,
                            record["ts"],
                            record["level"],
                            record["event"],
                            record["run_id"],
                            record["entry_point"],
                            record.get("provider"),
                            record.get("member"),
                            payload,
                        ),
                    )
                    cutoff = epoch - EVENT_RETENTION_DAYS * 86400.0
                    conn.execute("DELETE FROM events WHERE epoch < ?", (cutoff,))
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
            self._rotate_events_if_needed()
            fd = os.open(
                self.events_path,
                os.O_CREAT | os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW,
                0o600,
            )
            with os.fdopen(fd, "a", encoding="utf-8") as stream:
                stream.write(payload + "\n")

    def _fetch_event_rows(
        self, cutoff: float, *, event: str | None = None
    ) -> list[tuple[str]]:
        with self._lock, self._connect() as conn:
            if event is not None:
                return conn.execute(
                    "SELECT data_json FROM events WHERE event = ? AND epoch >= ? ORDER BY epoch ASC, id ASC",
                    (event, cutoff),
                ).fetchall()
            return conn.execute(
                "SELECT data_json FROM events WHERE epoch >= ? ORDER BY epoch ASC, id ASC",
                (cutoff,),
            ).fetchall()
