"""Shared PostgreSQL HA backend with leader election and strict fencing tokens."""

from __future__ import annotations

import importlib
import json
import os
import secrets
import socket
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from contextlib import contextmanager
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
from runr.fleet.state import (
    EVENT_RETENTION_DAYS,
    FleetStore,
    _empty_state,
    _percentile,
    _pid_alive,
    _sanitize_value,
    _utc_day,
    _utc_now,
)

_PG_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS fleet_meta (
        key TEXT PRIMARY KEY,
        value_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_leader_leases (
        scope TEXT PRIMARY KEY,
        leader_id TEXT NOT NULL,
        fence_token INTEGER NOT NULL,
        acquired_at DOUBLE PRECISION NOT NULL,
        expires_at DOUBLE PRECISION NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_leases (
        lease_id TEXT PRIMARY KEY,
        member TEXT NOT NULL,
        repo TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT '',
        pid INTEGER,
        expires_at DOUBLE PRECISION NOT NULL DEFAULT 0,
        data_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_members (
        name TEXT PRIMARY KEY,
        data_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_daily_spend (
        day TEXT NOT NULL,
        provider TEXT NOT NULL,
        usd DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (day, provider)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_provider_cooldowns (
        provider TEXT PRIMARY KEY,
        until_epoch DOUBLE PRECISION NOT NULL,
        reason TEXT NOT NULL DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_balance_snapshots (
        id SERIAL PRIMARY KEY,
        provider TEXT NOT NULL,
        day TEXT NOT NULL,
        epoch DOUBLE PRECISION NOT NULL,
        balance_usd DOUBLE PRECISION NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_events (
        id SERIAL PRIMARY KEY,
        epoch DOUBLE PRECISION NOT NULL,
        ts TEXT NOT NULL,
        level TEXT NOT NULL,
        event TEXT NOT NULL,
        run_id TEXT NOT NULL,
        entry_point TEXT NOT NULL,
        provider TEXT,
        member TEXT,
        data_json TEXT NOT NULL
    )
    """,
)


def _default_pg_connect(dsn: str) -> Any:
    for mod_name in ("psycopg", "psycopg2"):
        try:
            mod = importlib.import_module(mod_name)
            return mod.connect(dsn, connect_timeout=10)
        except ImportError:
            continue
    raise PermanentError(
        "PostgreSQL HA backend requires psycopg or psycopg2. Install 'runr[ha]'."
    )


class PostgresFleetStore:
    """Shared PostgreSQL fleet state store with atomic leader election and fencing."""

    def __init__(
        self,
        dsn: str,
        *,
        connect_fn: Callable[[], Any] | None = None,
    ) -> None:
        if not isinstance(dsn, str) or not dsn.strip():
            raise AuthError("PostgreSQL DSN is empty")
        self._dsn = dsn.strip()
        self._connect_fn = connect_fn or (lambda: _default_pg_connect(self._dsn))
        self._lock = threading.RLock()
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            for stmt in _PG_STATEMENTS:
                cur.execute(stmt)

    @contextmanager
    def _connect(self):
        conn = self._connect_fn()
        try:
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def flock(self, scope: str = "fleet", *, blocking: bool = False):
        # Multi-controller coordination uses DB leader leases and transactions.
        yield

    def _get_meta(self, cur: Any, key: str, default: Any = None) -> Any:
        cur.execute("SELECT value_json FROM fleet_meta WHERE key = %s", (key,))
        row = cur.fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except ValueError:
            return default

    def _set_meta(self, cur: Any, key: str, value: Any) -> None:
        cur.execute(
            "INSERT INTO fleet_meta(key, value_json) VALUES (%s, %s) "
            "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            (key, json.dumps(value)),
        )

    def _assert_fence(
        self, cur: Any, require_fence_token: int | None, *, scope: str = "fleet-drain"
    ) -> None:
        if require_fence_token is None:
            return
        meta_token = int(self._get_meta(cur, "fence_token", 0) or 0)
        cur.execute(
            "SELECT leader_id, fence_token FROM fleet_leader_leases WHERE scope = %s",
            (scope,),
        )
        row = cur.fetchone()
        leader_token = int(row[1]) if row is not None else 0
        current = max(meta_token, leader_token)
        if require_fence_token < current or (
            row is not None and int(row[1]) != require_fence_token
        ):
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
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT leader_id, fence_token, acquired_at, expires_at "
                "FROM fleet_leader_leases WHERE scope = %s",
                (scope,),
            )
            row = cur.fetchone()
            if row is not None and float(row[3]) > ts and str(row[0]) != lid:
                raise StaleLeaderError(
                    f"Leadership for {scope!r} is held by {row[0]!r}"
                )
            meta_token = int(self._get_meta(cur, "fence_token", 0) or 0)
            existing_token = int(row[1]) if row is not None else 0
            next_token = max(meta_token, existing_token) + 1
            expires_at = ts + float(ttl_seconds)
            cur.execute(
                "INSERT INTO fleet_leader_leases(scope, leader_id, fence_token, acquired_at, expires_at) "
                "VALUES (%s, %s, %s, %s, %s) "
                "ON CONFLICT(scope) DO UPDATE SET "
                "leader_id = excluded.leader_id, fence_token = excluded.fence_token, "
                "acquired_at = excluded.acquired_at, expires_at = excluded.expires_at",
                (scope, lid, next_token, ts, expires_at),
            )
            self._set_meta(cur, "fence_token", next_token)
            self._set_meta(cur, "controller_id", lid)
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
        ts = time.time() if now is None else float(now)
        expires_at = ts + float(ttl_seconds)
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT leader_id, fence_token, acquired_at FROM fleet_leader_leases WHERE scope = %s",
                (scope,),
            )
            row = cur.fetchone()
            if row is None or str(row[0]) != leader_id or int(row[1]) != fence_token:
                raise StaleLeaderError(
                    f"Lost leadership for {scope!r} (token {fence_token})"
                )
            cur.execute(
                "UPDATE fleet_leader_leases SET expires_at = %s "
                "WHERE scope = %s AND leader_id = %s AND fence_token = %s",
                (expires_at, scope, leader_id, fence_token),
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
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM fleet_leader_leases WHERE scope = %s AND leader_id = %s AND fence_token = %s",
                (scope, leader_id, fence_token),
            )
            return cur.rowcount > 0

    def current_leader(
        self, scope: str = "fleet-drain", *, now: float | None = None
    ) -> LeaderLease | None:
        ts = time.time() if now is None else float(now)
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT leader_id, fence_token, acquired_at, expires_at "
                "FROM fleet_leader_leases WHERE scope = %s",
                (scope,),
            )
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

    def acquire_fence_token(self, controller_id: str | None = None) -> int:
        cid = controller_id or f"{socket.gethostname()}:{os.getpid()}"
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            token = int(self._get_meta(cur, "fence_token", 0) or 0) + 1
            self._set_meta(cur, "fence_token", token)
            self._set_meta(cur, "controller_id", cid)
            return token

    def current_fence_token(self) -> int:
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            return int(self._get_meta(cur, "fence_token", 0) or 0)

    def _read_state(self, cur: Any) -> dict[str, Any]:
        state = _empty_state()
        state["paused"] = bool(self._get_meta(cur, "paused", False))
        state["pause_reason"] = str(self._get_meta(cur, "pause_reason", "") or "")
        state["paused_at"] = self._get_meta(cur, "paused_at", None)
        cur.execute("SELECT lease_id, data_json FROM fleet_leases")
        for lease_id, raw in cur.fetchall():
            state["leases"][lease_id] = json.loads(raw)
        cur.execute("SELECT name, data_json FROM fleet_members")
        for name, raw in cur.fetchall():
            state["members"][name] = json.loads(raw)
        cur.execute("SELECT day, provider, usd FROM fleet_daily_spend")
        for day, prov, usd in cur.fetchall():
            state["daily_spend"].setdefault(day, {})[prov] = float(usd)
        return state

    def _write_state(self, cur: Any, state: dict[str, Any]) -> None:
        self._set_meta(cur, "paused", bool(state.get("paused", False)))
        self._set_meta(cur, "pause_reason", str(state.get("pause_reason") or ""))
        self._set_meta(cur, "paused_at", state.get("paused_at"))
        cur.execute("DELETE FROM fleet_leases")
        for lease_id, lease in state.get("leases", {}).items():
            cur.execute(
                "INSERT INTO fleet_leases(lease_id, member, repo, state, pid, expires_at, data_json) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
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
        cur.execute("DELETE FROM fleet_members")
        for name, info in state.get("members", {}).items():
            cur.execute(
                "INSERT INTO fleet_members(name, data_json) VALUES (%s, %s)",
                (str(name), json.dumps(info, sort_keys=True)),
            )
        cur.execute("DELETE FROM fleet_daily_spend")
        for day, buckets in state.get("daily_spend", {}).items():
            if not isinstance(buckets, dict):
                continue
            for prov, usd in buckets.items():
                if isinstance(usd, (int, float)) and not isinstance(usd, bool):
                    cur.execute(
                        "INSERT INTO fleet_daily_spend(day, provider, usd) VALUES (%s, %s, %s)",
                        (str(day), str(prov), float(usd)),
                    )

    def load(self) -> dict[str, Any]:
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            return self._read_state(cur)

    def update(
        self,
        fn: Callable[[dict[str, Any]], Any],
        *,
        require_fence_token: int | None = None,
    ) -> Any:
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            self._assert_fence(cur, require_fence_token)
            state = self._read_state(cur)
            result = fn(state)
            self._write_state(cur, state)
            return result

    def backup(self, destination: Path) -> Path:
        dest = Path(destination)
        if dest.is_symlink() or dest.parent.is_symlink():
            raise PermanentError(f"Refusing symlinked backup path: {dest}")
        dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        payload = json.dumps(self.load(), indent=2, sort_keys=True) + "\n"
        dest.write_text(payload, encoding="utf-8")
        dest.chmod(0o600)
        return dest

    def record_heartbeat(
        self, run_id: str, *, pid: int | None = None, now: float | None = None
    ) -> None:
        ts = time.time() if now is None else float(now)
        payload = {
            "run_id": run_id,
            "pid": os.getpid() if pid is None else pid,
            "epoch": round(ts, 3),
            "ts": _utc_now(),
        }
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            self._set_meta(cur, "controller_heartbeat", payload)

    def controller_heartbeat(self) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            val = self._get_meta(cur, "controller_heartbeat")
            return dict(val) if isinstance(val, dict) else None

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

        self.update(_mut)

    def set_provider_cooldown(
        self, provider: str, *, until: float, reason: str = ""
    ) -> None:
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO fleet_provider_cooldowns(provider, until_epoch, reason) VALUES (%s, %s, %s) "
                "ON CONFLICT(provider) DO UPDATE SET "
                "until_epoch = CASE WHEN excluded.until_epoch > fleet_provider_cooldowns.until_epoch "
                "THEN excluded.until_epoch ELSE fleet_provider_cooldowns.until_epoch END, "
                "reason = excluded.reason",
                (provider, float(until), redact(reason, max_len=160)),
            )

    def provider_cooldown_until(
        self, provider: str, *, now: float | None = None
    ) -> float | None:
        ts = time.time() if now is None else float(now)
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT until_epoch FROM fleet_provider_cooldowns WHERE provider = %s",
                (provider,),
            )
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
        ts = time.time() if now is None else float(now)
        bucket = _utc_day(ts) if day is None else day
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO fleet_balance_snapshots(provider, day, epoch, balance_usd) "
                "VALUES (%s, %s, %s, %s)",
                (provider, bucket, ts, float(balance_usd)),
            )

    def reconcile_cost(
        self, provider: str, *, day: str | None = None
    ) -> dict[str, Any]:
        bucket = _utc_day() if day is None else day
        estimated = self.daily_spend(provider=provider, day=bucket)
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT balance_usd FROM fleet_balance_snapshots "
                "WHERE provider = %s AND day = %s ORDER BY epoch ASC, id ASC",
                (provider, bucket),
            )
            rows = cur.fetchall()
        balances = [float(r[0]) for r in rows]
        if len(balances) < 2:
            return {
                "provider": provider,
                "day": bucket,
                "samples": len(balances),
                "estimated_usd": round(estimated, 6),
                "provider_delta_usd": None,
                "drift_usd": None,
            }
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

    def clear_vm_started(self, member: str) -> None:
        def _mut(state: dict[str, Any]) -> None:
            entry = state["members"].get(member)
            if entry:
                entry.pop("started_by_fleet", None)

        self.update(_mut)

    def upsert_lease(
        self, lease: dict[str, Any], *, require_fence_token: int | None = None
    ) -> None:
        lease_id = str(lease["lease_id"])

        def _mut(state: dict[str, Any]) -> None:
            state["leases"][lease_id] = dict(lease)

        self.update(_mut, require_fence_token=require_fence_token)

    def close_lease(self, lease_id: str, status: str, detail: str = "") -> None:
        self.update(lambda state: state["leases"].pop(lease_id, None))

    def expired_or_dead_leases(self, now: float | None = None) -> list[dict[str, Any]]:
        ts = time.time() if now is None else now
        state = self.load()
        stale = []
        for lease in state.get("leases", {}).values():
            pid = lease.get("pid")
            expires_at = float(lease.get("expires_at", 0))
            if ts >= expires_at or (isinstance(pid, int) and pid <= 0):
                stale.append(dict(lease))
        return stale

    def orphaned_started_vms(self) -> list[tuple[str, dict[str, Any]]]:
        state = self.load()
        leader = self.current_leader()
        active_token = leader.fence_token if leader else None
        orphans = []
        for member, info in state.get("members", {}).items():
            started = info.get("started_by_fleet")
            if isinstance(started, dict):
                token = started.get("fence_token")
                pid = started.get("pid")
                if (active_token is not None and token != active_token) or (
                    isinstance(pid, int) and not _pid_alive(pid)
                ):
                    orphans.append((member, dict(info)))
        return orphans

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
        circuit = self.load().get("members", {}).get(member, {}).get("circuit")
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
            return spend[provider]

        return float(self.update(_mut))

    def daily_spend(
        self, *, provider: str | None = None, day: str | None = None
    ) -> float:
        bucket = _utc_day() if day is None else day
        spend = self.load().get("daily_spend", {}).get(bucket, {})
        if provider is None:
            return float(spend.get("_total", 0.0))
        return float(spend.get(provider, 0.0))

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
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO fleet_events(epoch, ts, level, event, run_id, entry_point, provider, member, data_json) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    epoch,
                    ts,
                    level,
                    event,
                    rid,
                    ep,
                    record.get("provider"),
                    record.get("member"),
                    payload,
                ),
            )
            cur.execute(
                "DELETE FROM fleet_events WHERE epoch < %s",
                (epoch - EVENT_RETENTION_DAYS * 86400.0,),
            )
        return record

    def read_events(
        self, *, since_hours: float = 24.0, event: str | None = None
    ) -> list[dict[str, Any]]:
        cutoff = time.time() - (since_hours * 3600.0)
        with self._lock, self._connect() as conn, conn.cursor() as cur:
            if event is not None:
                cur.execute(
                    "SELECT data_json FROM fleet_events WHERE event = %s AND epoch >= %s "
                    "ORDER BY epoch ASC, id ASC",
                    (event, cutoff),
                )
            else:
                cur.execute(
                    "SELECT data_json FROM fleet_events WHERE epoch >= %s "
                    "ORDER BY epoch ASC, id ASC",
                    (cutoff,),
                )
            rows = cur.fetchall()
        out = []
        for (raw,) in rows:
            try:
                rec = json.loads(raw)
                if isinstance(rec, dict):
                    out.append(rec)
            except json.JSONDecodeError:
                continue
        return out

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
        for rec in events:
            ev = rec.get("event")
            prov = str(rec.get("provider") or "unknown")
            if ev == "job_finished":
                status = str(rec.get("status") or "failed")
                if status in totals:
                    totals[status] += 1
                    by_provider[prov][status] += 1
                conclusion = rec.get("job_conclusion")
                if isinstance(conclusion, str) and conclusion:
                    conclusions[conclusion] += 1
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
            elif ev == "emergency_stop":
                totals["emergency_stops"] += 1
            elif ev == "vm_stop_failed":
                totals["vm_stop_failures"] += 1
        totals["conclusions"] = dict(sorted(conclusions.items()))
        providers_out = {
            prov: {
                "completed": s["completed"],
                "failed": s["failed"],
                "timeout": s["timeout"],
                "transport_lost": s["transport_lost"],
                "cancelled": s["cancelled"],
                "circuit_trips": s["circuit_trips"],
                "rate_limits": s["rate_limits"],
                "cost_usd": s["cost_usd"],
                "wake_ms_p50": _percentile(s["wake_ms"], 50),
                "wake_ms_p95": _percentile(s["wake_ms"], 95),
                "pickup_s_p50": _percentile(s["pickup_s"], 50),
                "pickup_s_p95": _percentile(s["pickup_s"], 95),
                "job_s_p50": _percentile(s["job_s"], 50),
                "job_s_p95": _percentile(s["job_s"], 95),
                "job_s_p99": _percentile(s["job_s"], 99),
            }
            for prov, s in sorted(by_provider.items())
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


def open_store(
    fleet: FleetConfig, root: Path | None = None
) -> FleetStore | PostgresFleetStore:
    if fleet.storage.backend == "postgres":
        dsn = os.environ.get(fleet.storage.dsn_env, "").strip()
        if not dsn:
            raise AuthError(
                f"Set {fleet.storage.dsn_env} to a PostgreSQL DSN for storage.backend='postgres'"
            )
        return PostgresFleetStore(dsn)
    return FleetStore(root)
