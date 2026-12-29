"""Unified fleet state store over SQLite WAL (local) and PostgreSQL (shared HA)."""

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
import tempfile
import threading
import time
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Callable, Iterable
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from runr.fleet.models import (
    AuthError,
    FleetConfig,
    LeaderLease,
    PermanentError,
    StaleLeaderError,
    WorkerState,
    redact,
)
from runr.fleet.postgres import Connection

EVENT_RETENTION_DAYS = 90

_SCHEMA_TEMPLATES = (
    "CREATE TABLE IF NOT EXISTS {p}meta (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS {p}leader_leases ("
    "scope TEXT PRIMARY KEY, leader_id TEXT NOT NULL, fence_token INTEGER NOT NULL, "
    "acquired_at {real} NOT NULL, expires_at {real} NOT NULL)",
    "CREATE TABLE IF NOT EXISTS {p}leases ("
    "lease_id TEXT PRIMARY KEY, member TEXT NOT NULL, repo TEXT NOT NULL, "
    "state TEXT NOT NULL DEFAULT '', pid INTEGER, expires_at {real} NOT NULL DEFAULT 0, "
    "data_json TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_{p}leases_member ON {p}leases(member)",
    "CREATE INDEX IF NOT EXISTS idx_{p}leases_expires ON {p}leases(expires_at)",
    "CREATE TABLE IF NOT EXISTS {p}members (name TEXT PRIMARY KEY, data_json TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS {p}daily_spend ("
    "day TEXT NOT NULL, provider TEXT NOT NULL, usd {real} NOT NULL, "
    "PRIMARY KEY (day, provider))",
    "CREATE TABLE IF NOT EXISTS {p}provider_cooldowns ("
    "provider TEXT PRIMARY KEY, until_epoch {real} NOT NULL, reason TEXT NOT NULL DEFAULT '')",
    "CREATE TABLE IF NOT EXISTS {p}balance_snapshots ("
    "id {serial}, provider TEXT NOT NULL, day TEXT NOT NULL, "
    "epoch {real} NOT NULL, balance_usd {real} NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_{p}balance_provider_day "
    "ON {p}balance_snapshots(provider, day, epoch)",
    "CREATE TABLE IF NOT EXISTS {p}events ("
    "id {serial}, epoch {real} NOT NULL, ts TEXT NOT NULL, level TEXT NOT NULL, "
    "event TEXT NOT NULL, run_id TEXT NOT NULL, entry_point TEXT NOT NULL, "
    "provider TEXT, member TEXT, data_json TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_{p}events_epoch ON {p}events(epoch)",
    "CREATE INDEX IF NOT EXISTS idx_{p}events_name_epoch ON {p}events(event, epoch)",
)


def _compile_schema(prefix: str, *, serial: str, real: str) -> tuple[str, ...]:
    return tuple(
        stmt.replace("{p}", prefix).replace("{serial}", serial).replace("{real}", real)
        for stmt in _SCHEMA_TEMPLATES
    )


_SQLITE_STATEMENTS = _compile_schema(
    "", serial="INTEGER PRIMARY KEY AUTOINCREMENT", real="REAL"
)
_SQLITE_SCHEMA = ";\n".join(_SQLITE_STATEMENTS) + ";\n"
_PG_STATEMENTS = _compile_schema(
    "fleet_", serial="SERIAL PRIMARY KEY", real="DOUBLE PRECISION"
)

_SQL_TEMPLATES: dict[str, str] = {
    "get_meta": "SELECT value_json FROM {p}meta WHERE key = ?",
    "set_meta": (
        "INSERT INTO {p}meta(key, value_json) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json"
    ),
    "select_leases": "SELECT lease_id, data_json FROM {p}leases",
    "delete_leases": "DELETE FROM {p}leases",
    "insert_lease": (
        "INSERT INTO {p}leases"
        "(lease_id, member, repo, state, pid, expires_at, data_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)"
    ),
    "select_members": "SELECT name, data_json FROM {p}members",
    "delete_members": "DELETE FROM {p}members",
    "insert_member": "INSERT INTO {p}members(name, data_json) VALUES (?, ?)",
    "select_spend": "SELECT day, provider, usd FROM {p}daily_spend",
    "delete_spend": "DELETE FROM {p}daily_spend",
    "insert_spend": "INSERT INTO {p}daily_spend(day, provider, usd) VALUES (?, ?, ?)",
    "select_leader": (
        "SELECT leader_id, fence_token, acquired_at, expires_at "
        "FROM {p}leader_leases WHERE scope = ?"
    ),
    "upsert_leader": (
        "INSERT INTO {p}leader_leases"
        "(scope, leader_id, fence_token, acquired_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(scope) DO UPDATE SET "
        "leader_id = excluded.leader_id, fence_token = excluded.fence_token, "
        "acquired_at = excluded.acquired_at, expires_at = excluded.expires_at"
    ),
    "renew_leader": (
        "UPDATE {p}leader_leases SET expires_at = ? "
        "WHERE scope = ? AND leader_id = ? AND fence_token = ?"
    ),
    "delete_leader": (
        "DELETE FROM {p}leader_leases "
        "WHERE scope = ? AND leader_id = ? AND fence_token = ?"
    ),
    "upsert_cooldown": (
        "INSERT INTO {p}provider_cooldowns(provider, until_epoch, reason) "
        "VALUES (?, ?, ?) ON CONFLICT(provider) DO UPDATE SET "
        "until_epoch = CASE WHEN excluded.until_epoch > {p}provider_cooldowns.until_epoch "
        "THEN excluded.until_epoch ELSE {p}provider_cooldowns.until_epoch END, "
        "reason = excluded.reason"
    ),
    "select_cooldown": "SELECT until_epoch FROM {p}provider_cooldowns WHERE provider = ?",
    "insert_balance": (
        "INSERT INTO {p}balance_snapshots(provider, day, epoch, balance_usd) "
        "VALUES (?, ?, ?, ?)"
    ),
    "select_balances": (
        "SELECT balance_usd FROM {p}balance_snapshots "
        "WHERE provider = ? AND day = ? ORDER BY epoch ASC, id ASC"
    ),
    "insert_event": (
        "INSERT INTO {p}events"
        "(epoch, ts, level, event, run_id, entry_point, provider, member, data_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
    ),
    "prune_events": "DELETE FROM {p}events WHERE epoch < ?",
    "select_events": (
        "SELECT data_json FROM {p}events WHERE epoch >= ? ORDER BY epoch ASC, id ASC"
    ),
    "select_events_by_name": (
        "SELECT data_json FROM {p}events "
        "WHERE event = ? AND epoch >= ? ORDER BY epoch ASC, id ASC"
    ),
}

_SQL_BY_PREFIX: dict[str, dict[str, str]] = {
    prefix: {key: sql.replace("{p}", prefix) for key, sql in _SQL_TEMPLATES.items()}
    for prefix in ("", "fleet_")
}

_PG_BACKUP_QUERIES: tuple[tuple[str, str], ...] = (
    ("SELECT key, value_json FROM fleet_meta", "INSERT INTO meta VALUES (?, ?)"),
    (
        "SELECT scope, leader_id, fence_token, acquired_at, expires_at FROM fleet_leader_leases",
        "INSERT INTO leader_leases VALUES (?, ?, ?, ?, ?)",
    ),
    (
        "SELECT lease_id, member, repo, state, pid, expires_at, data_json FROM fleet_leases",
        "INSERT INTO leases VALUES (?, ?, ?, ?, ?, ?, ?)",
    ),
    ("SELECT name, data_json FROM fleet_members", "INSERT INTO members VALUES (?, ?)"),
    (
        "SELECT day, provider, usd FROM fleet_daily_spend",
        "INSERT INTO daily_spend VALUES (?, ?, ?)",
    ),
    (
        "SELECT provider, until_epoch, reason FROM fleet_provider_cooldowns",
        "INSERT INTO provider_cooldowns VALUES (?, ?, ?)",
    ),
    (
        "SELECT id, provider, day, epoch, balance_usd FROM fleet_balance_snapshots",
        "INSERT INTO balance_snapshots VALUES (?, ?, ?, ?, ?)",
    ),
    (
        "SELECT id, epoch, ts, level, event, run_id, entry_point, provider, member, data_json FROM fleet_events",
        "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ),
)

_PG_LOCK_SQL: dict[tuple[bool, bool], str] = {
    (False, False): "SELECT pg_try_advisory_lock(hashtext(?))",
    (True, False): "SELECT pg_advisory_lock(hashtext(?))",
    (False, True): "SELECT pg_try_advisory_lock_shared(hashtext(?))",
    (True, True): "SELECT pg_advisory_lock_shared(hashtext(?))",
}


def fleet_state_dir() -> Path:
    if "RUNR_FLEET_STATE_DIR" in os.environ:
        return Path(os.environ["RUNR_FLEET_STATE_DIR"])
    return Path.home() / ".local/state/runr/fleet"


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


def _reconcile_balances(
    provider: str, bucket: str, estimated: float, balances: list[float]
) -> dict[str, Any]:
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


def _summarize_events(
    events: list[dict[str, Any]], *, since_hours: float
) -> dict[str, Any]:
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
        elif ev == "cost_recorded" and isinstance(rec.get("cost_usd"), (int, float)):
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


class _SqlBackend(ABC):
    """Internal SQL driver seam isolating SQLite WAL and PostgreSQL differences."""

    prefix: str
    needs_leader_keepalive: bool
    uses_db_clock: bool

    @abstractmethod
    def exists(self) -> bool: ...

    @abstractmethod
    def local_now(self) -> float: ...

    @abstractmethod
    def clock_now(self, cur: Any, now: float | None = None) -> float: ...

    @abstractmethod
    def transaction(self, *, write: bool) -> Any: ...

    @abstractmethod
    def flock(self, scope: str = "fleet", *, blocking: bool = False) -> Any: ...

    @abstractmethod
    def is_lease_dead(self, lease: dict[str, Any], ts: float) -> bool: ...

    @abstractmethod
    def is_vm_orphaned(
        self, started: dict[str, Any], active_token: int | None
    ) -> bool: ...

    @abstractmethod
    def backup_to(self, dst: sqlite3.Connection) -> None: ...


class _SqliteBackend(_SqlBackend):
    prefix = ""
    needs_leader_keepalive = False
    uses_db_clock = False

    def __init__(
        self,
        root: Path | None = None,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.root = fleet_state_dir() if root is None else Path(root)
        self._clock = clock
        self._lock = threading.RLock()
        self._schema_ready = False

    @property
    def db_path(self) -> Path:
        return self.root / "fleet.db"

    def _check_symlinks(self) -> None:
        for candidate in (self.root.parent, self.root):
            if candidate.is_symlink():
                raise PermanentError(
                    f"Refusing symlinked fleet state path: {candidate}"
                )
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{self.db_path}{suffix}")
            if p.is_symlink():
                raise PermanentError(f"Refusing symlinked fleet DB file: {p}")

    def _ensure_dir(self) -> None:
        self._check_symlinks()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root.chmod(0o700)

    def exists(self) -> bool:
        self._check_symlinks()
        return self.db_path.exists()

    def local_now(self) -> float:
        return float(self._clock())

    def clock_now(self, cur: Any, now: float | None = None) -> float:
        return float(self._clock()) if now is None else float(now)

    @contextmanager
    def _open_conn(self):
        self._ensure_dir()
        existed = self.db_path.exists()
        conn = sqlite3.connect(self.db_path, timeout=15.0, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA busy_timeout=5000")
            if not existed and self.db_path.exists():
                self.db_path.chmod(0o600)
            if not self._schema_ready:
                conn.executescript(_SQLITE_SCHEMA)
                self._schema_ready = True
            yield conn
        finally:
            conn.close()

    @contextmanager
    def transaction(self, *, write: bool):
        with (
            self._lock,
            self.flock("state-io", blocking=True),
            self._open_conn() as conn,
        ):
            cur = conn.cursor()
            if not write:
                yield cur
                return
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield cur
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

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

    def is_lease_dead(self, lease: dict[str, Any], ts: float) -> bool:
        pid = lease.get("pid")
        expires_at = float(lease.get("expires_at", 0))
        return (isinstance(pid, int) and not _pid_alive(pid)) or ts >= expires_at

    def is_vm_orphaned(self, started: dict[str, Any], active_token: int | None) -> bool:
        pid = started.get("pid")
        return not isinstance(pid, int) or not _pid_alive(pid)

    def backup_to(self, dst: sqlite3.Connection) -> None:
        if not self.exists():
            dst.executescript(_SQLITE_SCHEMA)
            return
        with (
            self._lock,
            self.flock("state-io", blocking=True),
            self._open_conn() as src,
        ):
            src.backup(dst)


class _PostgresBackend(_SqlBackend):
    prefix = "fleet_"
    needs_leader_keepalive = True
    uses_db_clock = True

    def __init__(self, dsn: str) -> None:
        if not isinstance(dsn, str) or not dsn.strip():
            raise AuthError("PostgreSQL DSN is empty")
        self._dsn = dsn.strip()
        self._lock = threading.RLock()
        with self.transaction(write=True) as cur:
            for stmt in _PG_STATEMENTS:
                cur.execute(stmt)

    def exists(self) -> bool:
        return True

    def local_now(self) -> float:
        return time.time()

    def clock_now(self, cur: Any, now: float | None = None) -> float:
        if now is not None:
            return float(now)
        cur.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp())")
        return float(cur.fetchone()[0])

    @contextmanager
    def transaction(self, *, write: bool):
        with self._lock:
            conn = Connection(self._dsn)
            try:
                # Serialize snapshots and elections across connections, including the
                # first election when there is no leader row to lock yet.
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext('runr.state'))")
                    yield cur
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()

    @contextmanager
    def flock(self, scope: str = "fleet", *, blocking: bool = False):
        # Setup needs exclusive access. Drains may overlap reconciliation and
        # compete for leadership. Keep these locks outside state transactions.
        conn = Connection(self._dsn)
        try:
            with conn.cursor() as cur:

                def lock(name: str, *, shared: bool = False):
                    cur.execute(_PG_LOCK_SQL[(blocking, shared)], ("runr." + name,))
                    if not blocking and cur.fetchone()[0] != "t":
                        raise PermanentError(f"Another controller holds {name}")

                if scope in ("fleet-drain", "fleet-reconcile"):
                    lock("fleet-setup", shared=True)
                if scope != "fleet-drain":
                    lock(scope)
            conn.commit()
            yield
        finally:
            conn.close()

    def is_lease_dead(self, lease: dict[str, Any], ts: float) -> bool:
        pid = lease.get("pid")
        expires_at = float(lease.get("expires_at", 0))
        return ts >= expires_at or (isinstance(pid, int) and pid <= 0)

    def is_vm_orphaned(self, started: dict[str, Any], active_token: int | None) -> bool:
        token = started.get("fence_token")
        return active_token is None or token != active_token

    def backup_to(self, dst: sqlite3.Connection) -> None:
        dst.executescript(_SQLITE_SCHEMA)
        with self.transaction(write=False) as cur:
            for read_sql, write_sql in _PG_BACKUP_QUERIES:
                cur.execute(read_sql)
                dst.executemany(write_sql, cur.fetchall())


class FleetStore:
    """Durable fleet state, fencing, leader election, cost, and telemetry store."""

    def __init__(
        self,
        root: Path | None = None,
        *,
        clock: Callable[[], float] = time.time,
        _backend: _SqlBackend | None = None,
    ) -> None:
        self._backend: _SqlBackend = (
            _backend if _backend is not None else _SqliteBackend(root, clock=clock)
        )
        self._q = _SQL_BY_PREFIX[self._backend.prefix]

    @classmethod
    def postgres(cls, dsn: str) -> FleetStore:
        return cls(_backend=_PostgresBackend(dsn))

    @property
    def root(self) -> Path:
        if isinstance(self._backend, _SqliteBackend):
            return self._backend.root
        raise PermanentError("PostgreSQL store has no local state directory")

    @property
    def db_path(self) -> Path:
        if isinstance(self._backend, _SqliteBackend):
            return self._backend.db_path
        raise PermanentError("PostgreSQL store has no local SQLite file")

    @property
    def needs_leader_keepalive(self) -> bool:
        return self._backend.needs_leader_keepalive

    @property
    def uses_db_clock(self) -> bool:
        return self._backend.uses_db_clock

    def flock(self, scope: str = "fleet", *, blocking: bool = False):
        return self._backend.flock(scope, blocking=blocking)

    def _get_meta(self, cur: Any, key: str, default: Any = None) -> Any:
        cur.execute(self._q["get_meta"], (key,))
        row = cur.fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except ValueError:
            return default

    def _set_meta(self, cur: Any, key: str, value: Any) -> None:
        cur.execute(self._q["set_meta"], (key, json.dumps(value)))

    def _read_state(self, cur: Any) -> dict[str, Any]:
        state = _empty_state()
        state["paused"] = bool(self._get_meta(cur, "paused", False))
        state["pause_reason"] = str(self._get_meta(cur, "pause_reason", "") or "")
        state["paused_at"] = self._get_meta(cur, "paused_at", None)
        cur.execute(self._q["select_leases"])
        for lease_id, raw in cur.fetchall():
            state["leases"][lease_id] = json.loads(raw)
        cur.execute(self._q["select_members"])
        for name, raw in cur.fetchall():
            state["members"][name] = json.loads(raw)
        cur.execute(self._q["select_spend"])
        for day, provider, usd in cur.fetchall():
            state["daily_spend"].setdefault(day, {})[provider] = float(usd)
        return state

    def _write_state(self, cur: Any, state: dict[str, Any]) -> None:
        self._set_meta(cur, "paused", bool(state.get("paused", False)))
        self._set_meta(cur, "pause_reason", str(state.get("pause_reason") or ""))
        self._set_meta(cur, "paused_at", state.get("paused_at"))

        cur.execute(self._q["delete_leases"])
        for lease_id, lease in state.get("leases", {}).items():
            cur.execute(
                self._q["insert_lease"],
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

        cur.execute(self._q["delete_members"])
        for name, info in state.get("members", {}).items():
            cur.execute(
                self._q["insert_member"], (str(name), json.dumps(info, sort_keys=True))
            )

        cur.execute(self._q["delete_spend"])
        for day, buckets in state.get("daily_spend", {}).items():
            if not isinstance(buckets, dict):
                continue
            for provider, usd in buckets.items():
                if isinstance(usd, (int, float)) and not isinstance(usd, bool):
                    cur.execute(
                        self._q["insert_spend"], (str(day), str(provider), float(usd))
                    )

    def _read_leader(self, cur: Any, scope: str, ts: float) -> LeaderLease | None:
        cur.execute(self._q["select_leader"], (scope,))
        row = cur.fetchone()
        if row is None or float(row[3]) <= ts:
            return None
        return LeaderLease(
            scope=scope,
            leader_id=str(row[0]),
            fence_token=int(row[1]),
            acquired_at=float(row[2]),
            expires_at=float(row[3]),
        )

    def _assert_fence(
        self,
        cur: Any,
        require_fence_token: int | None,
        *,
        scope: str = "fleet-drain",
    ) -> None:
        if require_fence_token is None:
            return
        meta_token = int(self._get_meta(cur, "fence_token", 0) or 0)
        cur.execute(self._q["select_leader"], (scope,))
        row = cur.fetchone()
        leader_token = int(row[1]) if row is not None else 0
        current = max(meta_token, leader_token)
        if (
            row is None
            or require_fence_token != current
            or leader_token != current
            or float(row[3]) <= self._backend.clock_now(cur)
        ):
            raise StaleLeaderError(
                f"Stale controller fence token {require_fence_token} (active: {current})"
            )

    def _read_balances(self, cur: Any, provider: str, day: str) -> list[float]:
        cur.execute(self._q["select_balances"], (provider, day))
        return [float(r[0]) for r in cur.fetchall()]

    def _read_events_cur(
        self, cur: Any, cutoff: float, *, event: str | None = None
    ) -> list[dict[str, Any]]:
        if event is not None:
            cur.execute(self._q["select_events_by_name"], (event, cutoff))
        else:
            cur.execute(self._q["select_events"], (cutoff,))
        out: list[dict[str, Any]] = []
        for (raw,) in cur.fetchall():
            try:
                rec = json.loads(raw)
                if isinstance(rec, dict):
                    out.append(rec)
            except json.JSONDecodeError:
                continue
        return out

    def _expired_from_state(
        self, doc: dict[str, Any], ts: float
    ) -> list[dict[str, Any]]:
        return [
            dict(lease)
            for lease in doc.get("leases", {}).values()
            if self._backend.is_lease_dead(lease, ts)
        ]

    def _orphans_from_state(
        self, doc: dict[str, Any], active_token: int | None
    ) -> list[tuple[str, dict[str, Any]]]:
        orphans: list[tuple[str, dict[str, Any]]] = []
        for member, info in doc.get("members", {}).items():
            started = info.get("started_by_fleet")
            if isinstance(started, dict) and self._backend.is_vm_orphaned(
                started, active_token
            ):
                orphans.append((member, dict(info)))
        return orphans

    @staticmethod
    def _spend_from_state(
        doc: dict[str, Any], *, provider: str | None, day: str
    ) -> float:
        spend = doc.get("daily_spend", {}).get(day, {})
        if provider is None:
            return float(spend.get("_total", 0.0))
        return float(spend.get(provider, 0.0))

    def load(self) -> dict[str, Any]:
        if not self._backend.exists():
            return _empty_state()
        with self._backend.transaction(write=False) as cur:
            return self._read_state(cur)

    def update(
        self,
        fn: Callable[[dict[str, Any]], Any],
        *,
        require_fence_token: int | None = None,
    ) -> Any:
        with self._backend.transaction(write=True) as cur:
            self._assert_fence(cur, require_fence_token)
            state = self._read_state(cur)
            result = fn(state)
            self._write_state(cur, state)
            self._assert_fence(cur, require_fence_token)
            return result

    def snapshot(
        self,
        *,
        now: float | None = None,
        since_hours: float | None = None,
        providers: Iterable[str] = (),
        day: str | None = None,
    ) -> dict[str, Any]:
        """Read a consistent point-in-time view of state, telemetry, and cost in one transaction."""
        provider_list = sorted(set(providers))
        bucket = _utc_day() if day is None else day
        if not self._backend.exists():
            empty_metrics = (
                _summarize_events([], since_hours=since_hours)
                if since_hours is not None
                else None
            )
            return {
                "state": _empty_state(),
                "heartbeat": None,
                "leader": None,
                "expired_leases": [],
                "orphaned_vms": [],
                "daily_spend_usd": 0.0,
                "cost_reconciliation": {
                    prov: _reconcile_balances(prov, bucket, 0.0, [])
                    for prov in provider_list
                },
                "metrics": empty_metrics,
                "recent_stop_failures": [],
            }
        with self._backend.transaction(write=False) as cur:
            ts = self._backend.clock_now(cur, now)
            state = self._read_state(cur)
            hb = self._get_meta(cur, "controller_heartbeat")
            heartbeat = dict(hb) if isinstance(hb, dict) else None
            leader = self._read_leader(cur, "fleet-drain", ts)
            active_token = leader.fence_token if leader else None
            expired = self._expired_from_state(state, ts)
            orphans = self._orphans_from_state(state, active_token)
            daily_spend_usd = self._spend_from_state(state, provider=None, day=bucket)
            cost_recon = {
                prov: _reconcile_balances(
                    prov,
                    bucket,
                    self._spend_from_state(state, provider=prov, day=bucket),
                    self._read_balances(cur, prov, bucket),
                )
                for prov in provider_list
            }
            metrics = None
            recent_stop_failures: list[dict[str, Any]] = []
            if since_hours is not None:
                event_now = self._backend.local_now()
                events = self._read_events_cur(cur, event_now - since_hours * 3600.0)
                metrics = _summarize_events(events, since_hours=since_hours)
                stop_cutoff = event_now - min(since_hours, 1.0) * 3600.0
                recent_stop_failures = [
                    rec
                    for rec in events
                    if rec.get("event") == "vm_stop_failed"
                    and float(rec.get("epoch") or 0.0) >= stop_cutoff
                ]
            return {
                "state": state,
                "heartbeat": heartbeat,
                "leader": leader,
                "expired_leases": expired,
                "orphaned_vms": orphans,
                "daily_spend_usd": daily_spend_usd,
                "cost_reconciliation": cost_recon,
                "metrics": metrics,
                "recent_stop_failures": recent_stop_failures,
            }

    def acquire_leader(
        self,
        scope: str = "fleet-drain",
        *,
        leader_id: str | None = None,
        ttl_seconds: float = 60.0,
        now: float | None = None,
    ) -> LeaderLease:
        lid = leader_id or f"{socket.gethostname()}:{os.getpid()}"
        with self._backend.transaction(write=True) as cur:
            ts = self._backend.clock_now(cur, now)
            cur.execute(self._q["select_leader"], (scope,))
            row = cur.fetchone()
            if row is not None and float(row[3]) > ts:
                raise StaleLeaderError(
                    f"Leadership for {scope!r} is held by {row[0]!r}"
                )
            meta_token = int(self._get_meta(cur, "fence_token", 0) or 0)
            existing_token = int(row[1]) if row is not None else 0
            next_token = max(meta_token, existing_token) + 1
            expires_at = ts + float(ttl_seconds)
            cur.execute(
                self._q["upsert_leader"], (scope, lid, next_token, ts, expires_at)
            )
            self._set_meta(cur, "fence_token", next_token)
            return LeaderLease(
                scope=scope,
                leader_id=lid,
                fence_token=next_token,
                acquired_at=ts,
                expires_at=expires_at,
            )

    def renew_leader(
        self,
        scope: str = "fleet-drain",
        *,
        leader_id: str,
        fence_token: int,
        ttl_seconds: float = 60.0,
        now: float | None = None,
    ) -> LeaderLease:
        with self._backend.transaction(write=True) as cur:
            ts = self._backend.clock_now(cur, now)
            expires_at = ts + float(ttl_seconds)
            cur.execute(self._q["select_leader"], (scope,))
            row = cur.fetchone()
            if (
                row is None
                or str(row[0]) != leader_id
                or int(row[1]) != fence_token
                or float(row[3]) <= ts
            ):
                raise StaleLeaderError(
                    f"Lost leadership for {scope!r} (token {fence_token})"
                )
            cur.execute(
                self._q["renew_leader"], (expires_at, scope, leader_id, fence_token)
            )
            return LeaderLease(
                scope=scope,
                leader_id=leader_id,
                fence_token=fence_token,
                acquired_at=float(row[2]),
                expires_at=expires_at,
            )

    def release_leader(
        self, scope: str = "fleet-drain", *, leader_id: str, fence_token: int
    ) -> bool:
        if not self._backend.exists():
            return False
        with self._backend.transaction(write=True) as cur:
            cur.execute(self._q["delete_leader"], (scope, leader_id, fence_token))
            return cur.rowcount > 0

    def current_leader(
        self, scope: str = "fleet-drain", *, now: float | None = None
    ) -> LeaderLease | None:
        if not self._backend.exists():
            return None
        with self._backend.transaction(write=False) as cur:
            ts = self._backend.clock_now(cur, now)
            return self._read_leader(cur, scope, ts)

    def current_fence_token(self) -> int:
        if not self._backend.exists():
            return 0
        with self._backend.transaction(write=False) as cur:
            return int(self._get_meta(cur, "fence_token", 0) or 0)

    def backup(self, destination: Path) -> Path:
        with sqlite_backup(destination) as dst:
            self._backend.backup_to(dst)
        return Path(destination)

    def record_heartbeat(
        self, run_id: str, *, pid: int | None = None, now: float | None = None
    ) -> None:
        ts = self._backend.local_now() if now is None else float(now)
        payload = _heartbeat_payload(run_id, pid=pid, now=ts)
        with self._backend.transaction(write=True) as cur:
            self._set_meta(cur, "controller_heartbeat", payload)

    def controller_heartbeat(self) -> dict[str, Any] | None:
        if not self._backend.exists():
            return None
        with self._backend.transaction(write=False) as cur:
            val = self._get_meta(cur, "controller_heartbeat")
            return dict(val) if isinstance(val, dict) else None

    def set_provider_cooldown(
        self, provider: str, *, until: float, reason: str = ""
    ) -> None:
        with self._backend.transaction(write=True) as cur:
            cur.execute(
                self._q["upsert_cooldown"],
                (provider, float(until), redact(reason, max_len=160)),
            )

    def provider_cooldown_until(
        self, provider: str, *, now: float | None = None
    ) -> float | None:
        if not self._backend.exists():
            return None
        ts = self._backend.local_now() if now is None else float(now)
        with self._backend.transaction(write=False) as cur:
            cur.execute(self._q["select_cooldown"], (provider,))
            row = cur.fetchone()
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
        ts = self._backend.local_now() if now is None else float(now)
        bucket = _utc_day(ts) if day is None else day
        with self._backend.transaction(write=True) as cur:
            cur.execute(
                self._q["insert_balance"], (provider, bucket, ts, float(balance_usd))
            )

    def reconcile_cost(
        self,
        provider: str,
        *,
        day: str | None = None,
        state: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        bucket = _utc_day() if day is None else day
        if not self._backend.exists():
            estimated = (
                0.0
                if state is None
                else self._spend_from_state(state, provider=provider, day=bucket)
            )
            return _reconcile_balances(provider, bucket, estimated, [])
        with self._backend.transaction(write=False) as cur:
            doc = self._read_state(cur) if state is None else state
            estimated = self._spend_from_state(doc, provider=provider, day=bucket)
            balances = self._read_balances(cur, provider, bucket)
        return _reconcile_balances(provider, bucket, estimated, balances)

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
        epoch = round(self._backend.local_now(), 3)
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
        with self._backend.transaction(write=True) as cur:
            cur.execute(
                self._q["insert_event"],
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
            cur.execute(
                self._q["prune_events"], (epoch - EVENT_RETENTION_DAYS * 86400.0,)
            )
        return record

    def read_events(
        self, *, since_hours: float = 24.0, event: str | None = None
    ) -> list[dict[str, Any]]:
        if not self._backend.exists():
            return []
        cutoff = self._backend.local_now() - (since_hours * 3600.0)
        with self._backend.transaction(write=False) as cur:
            return self._read_events_cur(cur, cutoff, event=event)

    def summarize_metrics(self, *, since_hours: float = 24.0) -> dict[str, Any]:
        return _summarize_events(
            self.read_events(since_hours=since_hours), since_hours=since_hours
        )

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
        ts = self._backend.local_now() if now is None else float(now)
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
                "started_at": self._backend.local_now(),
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

    def close_lease(self, lease_id: str, status: str = "", detail: str = "") -> None:
        def _mut(state: dict[str, Any]) -> None:
            state["leases"].pop(lease_id, None)

        self.update(_mut)

    def record_member_success(self, member: str) -> None:
        def _mut(state: dict[str, Any]) -> None:
            entry = state["members"].setdefault(member, {})
            entry["circuit"] = {
                "consecutive_failures": 0,
                "open_until": 0.0,
                "last_error": "",
                "last_ok_at": _utc_now(),
            }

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
        ts = self._backend.local_now() if now is None else float(now)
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
        self,
        member: str,
        *,
        now: float | None = None,
        state: dict[str, Any] | None = None,
    ) -> float | None:
        ts = self._backend.local_now() if now is None else float(now)
        doc = self.load() if state is None else state
        circuit = doc.get("members", {}).get(member, {}).get("circuit")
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
        self,
        *,
        provider: str | None = None,
        day: str | None = None,
        state: dict[str, Any] | None = None,
    ) -> float:
        bucket = _utc_day() if day is None else day
        doc = self.load() if state is None else state
        return self._spend_from_state(doc, provider=provider, day=bucket)

    def expired_or_dead_leases(
        self,
        now: float | None = None,
        *,
        state: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        ts = self._backend.local_now() if now is None else float(now)
        doc = self.load() if state is None else state
        return self._expired_from_state(doc, ts)

    def orphaned_started_vms(
        self, *, state: dict[str, Any] | None = None
    ) -> list[tuple[str, dict[str, Any]]]:
        doc = self.load() if state is None else state
        active_token = None
        if self._backend.uses_db_clock:
            leader = self.current_leader()
            active_token = leader.fence_token if leader else None
        return self._orphans_from_state(doc, active_token)


def open_store(fleet: FleetConfig, root: Path | None = None) -> FleetStore:
    if fleet.storage.backend == "postgres":
        dsn = os.environ.get(fleet.storage.dsn_env, "").strip()
        if not dsn:
            raise AuthError(
                f"Set {fleet.storage.dsn_env} to a PostgreSQL DSN for storage.backend='postgres'"
            )
        return FleetStore.postgres(dsn)
    return FleetStore(root)
