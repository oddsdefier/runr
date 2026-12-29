"""Run two controllers against a private, socket-only PostgreSQL cluster."""

import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

from runr.config import load_pool
from runr.fleet.config import load_fleet
from runr.fleet.ha import PostgresFleetStore
from runr.fleet.models import StaleLeaderError
from runr.fleet.scheduler import FleetCoordinator
from runr.fleet.state import FleetStore


class CompetingControllers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("pg_config") or os.geteuid() == 0:
            raise unittest.SkipTest(
                "Requires PostgreSQL server tools and an unprivileged user"
            )
        binary = Path(
            subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
        )
        if not (binary / "initdb").is_file():
            raise unittest.SkipTest("PostgreSQL server tools missing")
        env = patch.dict(
            os.environ,
            {k: v for k, v in os.environ.items() if not k.startswith("PG")},
            clear=True,
        )
        env.start()
        cls.addClassCleanup(env.stop)
        cls.binary = binary
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        data = cls.root / "pg"
        subprocess.run(
            [
                binary / "initdb",
                "-D",
                data,
                "--no-sync",
                "--no-locale",
                "-E",
                "UTF8",
                "--auth-local=trust",
                "--auth-host=reject",
            ],
            stdout=subprocess.DEVNULL,
            check=True,
        )
        ctl = [binary / "pg_ctl", "-D", data, "-w", "-s"]
        subprocess.run(
            [
                *ctl,
                "-l",
                cls.root / "log",
                "-o",
                f"-c listen_addresses='' -k {cls.root} -p 5432",
                "start",
            ],
            check=True,
        )
        cls.addClassCleanup(
            subprocess.run, [*ctl, "-m", "immediate", "stop"], check=True
        )

    def setUp(self):
        database = self._testMethodName[:60]
        subprocess.run(
            [self.binary / "createdb", "-h", self.root, "-p", "5432", database],
            check=True,
        )
        dsn = f"host={self.root} dbname={database} port=5432"
        self.a = PostgresFleetStore(dsn)
        self.b = PostgresFleetStore(dsn)

    def release(self):
        leader = self.a.current_leader()
        if leader:
            self.a.release_leader(
                leader_id=leader.leader_id, fence_token=leader.fence_token
            )

    def test_one_winner_and_no_writes_after_expiry_or_release(self):
        barrier = threading.Barrier(2, timeout=5)

        def elect(pair):
            store, name = pair
            barrier.wait()
            try:
                return store.acquire_leader(leader_id=name)
            except StaleLeaderError:
                return None

        with ThreadPoolExecutor(2) as pool:
            winners = list(
                filter(None, pool.map(elect, [(self.a, "a"), (self.b, "b")]))
            )
        self.assertEqual(len(winners), 1)
        winner = winners[0]
        self.release()
        with self.assertRaises(StaleLeaderError):
            self.a.update(lambda doc: None, require_fence_token=winner.fence_token)
        expired = self.a.acquire_leader(leader_id="old", now=time.time() - 120)
        with self.assertRaises(StaleLeaderError):
            self.a.renew_leader(leader_id="old", fence_token=expired.fence_token)
        with self.assertRaises(StaleLeaderError):
            self.a.update(lambda doc: None, require_fence_token=expired.fence_token)
        self.assertGreater(
            self.b.acquire_leader(leader_id="new").fence_token, expired.fence_token
        )

    def test_concurrent_update_preserves_emergency_pause(self):
        self.a.set_paused(False)
        entered = threading.Event()
        paused = threading.Event()

        def mutate(state):
            entered.set()
            paused.wait(0.5)
            state["members"]["vm"] = {"provider": "ssh"}

        with ThreadPoolExecutor(2) as pool:
            writer = pool.submit(self.a.update, mutate)
            self.assertTrue(entered.wait(5))
            self.b.set_paused(True, "emergency")
            paused.set()
            writer.result()
        self.assertEqual(self.a.is_paused(), (True, "emergency"))
        self.assertIn("vm", self.b.load()["members"])

    def test_remote_process_ids_do_not_determine_ownership(self):
        lease = self.a.acquire_leader(leader_id="remote")
        self.a.record_vm_started(
            "remote",
            "ssh",
            "session",
            target="vm",
            pid=99999999,
            fence_token=lease.fence_token,
        )
        self.assertEqual(self.b.orphaned_started_vms(), [])
        self.a.record_vm_started(
            "remote",
            "ssh",
            "session",
            target="vm",
            pid=os.getpid(),
            fence_token=lease.fence_token,
        )
        self.release()
        self.assertIn("remote", dict(self.b.orphaned_started_vms()))

    def test_backup_restores_all_tables_in_sqlite(self):
        self.a.set_paused(True, "maintenance")
        leader = self.a.acquire_leader(leader_id="owner")
        self.a.record_heartbeat("session")
        self.a.set_provider_cooldown("ssh", until=time.time() + 3600)
        self.a.record_balance_snapshot("ssh", 10)
        self.a.emit_event("job_finished", detail="a 'quote' and a newline\n")
        self.a.add_spend("ssh", 2)
        self.a.upsert_lease(dict(lease_id="job", member="vm", repo="alex/widget"))
        restored = FleetStore(self.root / "restored")
        path = self.a.backup(restored.db_path)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM balance_snapshots").fetchone()[0], 1
            )
        self.assertEqual(self.a.load(), restored.load())
        self.assertEqual(restored.current_leader(), leader)
        self.assertEqual(restored.controller_heartbeat()["run_id"], "session")
        self.assertIsNotNone(restored.provider_cooldown_until("ssh"))
        self.assertEqual(restored.read_events(), self.a.read_events())

    def test_setup_excludes_both_drain_and_reconcile_while_drains_allow_recovery(self):
        from runr.fleet.models import PermanentError

        with self.a.flock("fleet-setup"):
            for name in ("fleet-drain", "fleet-reconcile"):
                with self.assertRaises(PermanentError), self.b.flock(name):
                    pass
        with self.a.flock("fleet-drain"), self.b.flock("fleet-reconcile"):
            with self.assertRaises(PermanentError), self.a.flock("fleet-reconcile"):
                pass

    def test_slow_queue_read_keeps_leadership(self):
        path = self.root / "fleet.json"
        path.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[
                        dict(
                            name="vm",
                            provider="ssh",
                            target="build",
                            pools=["alex/widget"],
                        )
                    ],
                )
            )
        )
        fleet = load_fleet(path)
        fleet = replace(
            fleet,
            storage=replace(fleet.storage, backend="postgres", leader_ttl_seconds=1),
        )
        observed = []

        def queue(pool):
            time.sleep(1.1)
            observed.append(self.b.current_leader())
            return []

        coord = FleetCoordinator(
            fleet,
            self.a,
            providers={"ssh": Mock()},
            queue_fn=queue,
            authorize_fn=Mock(),
        )
        report = coord.drain([load_pool(self.root / "pools.json", "alex/widget")])
        self.assertFalse(report["errors"], report)
        self.assertTrue(observed)
        self.assertIsNotNone(observed[0])
        self.assertIsNone(self.b.current_leader())
