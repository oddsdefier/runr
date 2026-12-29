import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from runr.fleet.models import WorkerState
from runr.fleet.state import FleetStore


class FleetSqliteStoreTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "state"
        self.root.mkdir()

    def test_sqlite_wal_store_persists_transactional_records_without_legacy_mirrors(
        self,
    ):
        store = FleetStore(self.root)
        store.set_paused(True, "maintenance")
        store.upsert_lease(
            {
                "lease_id": "abc123456789",
                "member": "vm",
                "provider": "ssh",
                "target": "build",
                "repo": "alex/widget",
                "runner_id": 42,
                "container_name": "runr-abc123456789",
                "pid": -1,
                "expires_at": 0,
            }
        )
        store.add_spend("boat", 0.25, day="2026-12-28")
        self.assertTrue((self.root / "fleet.db").is_file())
        self.assertFalse((self.root / "state.json").exists())
        self.assertFalse((self.root / "events.jsonl").exists())
        with sqlite3.connect(self.root / "fleet.db") as conn:
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(mode.lower(), "wal")

        loaded = store.load()
        self.assertTrue(loaded["paused"])
        self.assertEqual(loaded["pause_reason"], "maintenance")
        self.assertIn("abc123456789", loaded["leases"])
        self.assertAlmostEqual(
            store.daily_spend(provider="boat", day="2026-12-28"), 0.25
        )

        # Atomic backup creates a valid standalone SQLite database copy.
        backup_path = self.root / "backup" / "fleet-backup.db"
        store.backup(backup_path)
        self.assertTrue(backup_path.is_file())
        with sqlite3.connect(backup_path) as conn:
            rows = conn.execute("SELECT lease_id FROM leases").fetchall()
        self.assertEqual(rows, [("abc123456789",)])

    def test_heartbeat_worker_state_cooldown_and_cost_reconciliation(
        self,
    ):
        store = FleetStore(self.root)

        store.record_heartbeat(run_id="run1", now=1000.0)
        hb = store.controller_heartbeat()
        self.assertIsNotNone(hb)
        self.assertEqual(hb["run_id"], "run1")
        self.assertAlmostEqual(hb["epoch"], 1000.0)

        store.set_worker_state(
            "paid",
            WorkerState.RUNNING,
            provider="boat",
            target="bx_1234",
            operation="execute_job",
            deadline=2000.0,
            result="dispatched",
            now=1005.0,
        )
        member = store.load()["members"]["paid"]
        self.assertEqual(member["worker_state"]["state"], "running")
        self.assertEqual(member["worker_state"]["operation"], "execute_job")
        self.assertEqual(member["worker_state"]["deadline"], 2000.0)

        store.set_provider_cooldown("boat", until=1500.0, reason="rate_limited")
        self.assertEqual(store.provider_cooldown_until("boat", now=1200.0), 1500.0)
        self.assertIsNone(store.provider_cooldown_until("boat", now=1600.0))

        # Cost reconciliation compares balance drop against recorded estimated spend.
        store.record_balance_snapshot("boat", 10.00, day="2026-12-28", now=1000.0)
        store.add_spend("boat", 0.20, day="2026-12-28")
        store.record_balance_snapshot("boat", 9.40, day="2026-12-28", now=1300.0)
        recon = store.reconcile_cost("boat", day="2026-12-28")
        self.assertAlmostEqual(recon["estimated_usd"], 0.20)
        self.assertAlmostEqual(recon["provider_delta_usd"], 0.60)
        self.assertAlmostEqual(recon["drift_usd"], 0.40)

        # Indexed metrics read directly from SQLite without creating events.jsonl.
        store.emit_event(
            "job_finished",
            provider="boat",
            member="paid",
            status="completed",
            job_conclusion="failure",
            duration_s=12.5,
            pickup_s=8.0,
        )
        self.assertFalse((self.root / "events.jsonl").exists())
        metrics = store.summarize_metrics(since_hours=24.0)
        self.assertEqual(metrics["totals"]["completed"], 1)
        self.assertEqual(metrics["totals"]["conclusions"]["failure"], 1)
        self.assertEqual(metrics["latency"]["pickup_s_p95"], 8.0)


class FleetReconcilerAndProtocolTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.cfg_path = self.home / "fleet.json"
        self.state_dir = self.home / "state"
        self.state_dir.mkdir()

    def test_pure_scheduler_selection_budget_and_backoff(self):
        from runr.config import load_pool
        from runr.fleet.drain import (
            compute_poll_interval,
            compute_queue_backoff,
            is_member_affordable,
            select_member,
        )
        from runr.fleet.models import MemberMode, MemberSpec, ProviderConfig

        pool = load_pool(self.home / "pools.json", "alex/widget")
        cheap = MemberSpec(
            name="cheap",
            provider="ssh",
            mode=MemberMode.ORCHESTRATED,
            pools=("alex/widget",),
            priority=20,
            hourly_usd=0.0,
            settings={"target": "vm1"},
        )
        warm_paid = MemberSpec(
            name="paid",
            provider="boat",
            mode=MemberMode.ORCHESTRATED,
            pools=("alex/widget",),
            priority=10,
            hourly_usd=1.0,
            scale_min_queue=2,
            settings={"sandbox_id": "bx_123456"},
        )
        cfgs = {
            "ssh": ProviderConfig("ssh", max_concurrency=1),
            "boat": ProviderConfig("boat", max_concurrency=1, max_daily_usd=2.0),
        }

        # depth=1 skips cold scale_min_queue=2 member and selects cheap.
        chosen = select_member(
            [cheap, warm_paid],
            pool,
            depth=1,
            provider_config_fn=cfgs.__getitem__,
            active_names=set(),
            reserved_names=set(),
            blocked_names=set(),
            warm_names=set(),
            provider_active_counts={},
            throttled_providers=set(),
            open_circuits=set(),
            affordable_fn=lambda m: True,
        )
        self.assertEqual(chosen.name, "cheap")

        # Warm host overrides scale_min_queue and wins over cold host.
        chosen_warm = select_member(
            [cheap, warm_paid],
            pool,
            depth=1,
            provider_config_fn=cfgs.__getitem__,
            active_names=set(),
            reserved_names=set(),
            blocked_names=set(),
            warm_names={"paid"},
            provider_active_counts={},
            throttled_providers=set(),
            open_circuits=set(),
            affordable_fn=lambda m: True,
        )
        self.assertEqual(chosen_warm.name, "paid")

        # Budget check blocks when projected spend exceeds run or provider budget.
        self.assertTrue(
            is_member_affordable(
                warm_paid,
                host_accrued_by_provider={},
                active_members=[],
                timeout_fn=lambda m: 1800,
                run_cost_usd=0.0,
                run_budget_usd=1.0,
                daily_spend_usd=0.0,
                daily_budget_usd=5.0,
                provider_daily_spend_usd=0.0,
                provider_daily_limit_usd=2.0,
            )
        )
        self.assertFalse(
            is_member_affordable(
                warm_paid,
                host_accrued_by_provider={},
                active_members=[],
                timeout_fn=lambda m: 3600,
                run_cost_usd=0.2,
                run_budget_usd=1.0,
                daily_spend_usd=0.0,
                daily_budget_usd=5.0,
                provider_daily_spend_usd=0.0,
                provider_daily_limit_usd=2.0,
            )
        )

        # Backoff & poll intervals stay bounded.
        self.assertEqual(
            compute_queue_backoff(1, base_interval=20.0, rate_limited=False), 20.0
        )
        self.assertEqual(
            compute_queue_backoff(5, base_interval=20.0, rate_limited=False), 300.0
        )
        self.assertEqual(
            compute_queue_backoff(
                1, base_interval=20.0, rate_limited=True, retry_after=90.0
            ),
            90.0,
        )
        self.assertEqual(
            compute_poll_interval(20.0, 60.0, idle_polls=3, has_active=False), 60.0
        )
        self.assertEqual(
            compute_poll_interval(
                20.0, 60.0, idle_polls=3, has_active=False, soonest_retry_s=45.0
            ),
            45.0,
        )

    def test_boat_stopped_sandbox_refuses_blind_lease_clear(self):
        import json as _json
        import subprocess
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.providers.boat import BoatProvider
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "paid",
                    "provider": "boat",
                    "sandbox_id": "bx_stopped1",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(_json.dumps(cfg))
        fleet = load_fleet(self.cfg_path)
        store = FleetStore(self.state_dir)
        store.upsert_lease(
            {
                "lease_id": "stale1111111",
                "member": "paid",
                "provider": "boat",
                "target": "bx_stopped1",
                "repo": "alex/widget",
                "container_name": "runr-stale1111111",
                "container_started": True,
                "pid": -1,
                "expires_at": 0,
            }
        )
        boat = BoatProvider(
            command=lambda args, **kw: subprocess.CompletedProcess(
                args, 0, stdout=_json.dumps({"state": "stopped"}), stderr=""
            )
        )
        coord = FleetCoordinator(
            fleet,
            store,
            providers={"boat": boat},
            list_runners_fn=lambda repo: [],
            delete_runner_fn=Mock(return_value=True),
        )
        report = coord.reconcile(apply=True)
        self.assertTrue(
            any("stopped sandbox" in err for err in report["errors"]), report
        )
        self.assertIn("stale1111111", store.load()["leases"])

    def test_reconcile_runs_independently_while_drain_lock_is_held(self):
        import os
        import time
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "vm",
                    "provider": "ssh",
                    "target": "build",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        store = FleetStore(self.state_dir)
        dead_lease = dict(
            lease_id="dead00000001",
            pid=-1,
            expires_at=0,
            member="vm",
            provider="ssh",
            target="build",
            repo="alex/widget",
            runner_id=42,
            container_name="runr-dead00000001",
        )
        live_lease = dict(
            lease_id="live00000002",
            pid=os.getpid(),
            expires_at=time.time() + 3600,
            member="vm",
            provider="ssh",
            target="build",
            repo="alex/widget",
            runner_id=43,
            container_name="runr-live00000002",
        )
        store.upsert_lease(dead_lease)
        store.upsert_lease(live_lease)

        prov = Mock()
        prov.refresh_access.return_value = AccessHandle(ssh_target="build")
        prov.cancel_job.return_value = True
        deleted = []
        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            store,
            providers={"ssh": prov},
            list_runners_fn=lambda repo: [
                dict(id=42, name="runr-widget-dead", status="offline", busy=False),
                dict(id=43, name="runr-widget-live", status="online", busy=True),
            ],
            delete_runner_fn=lambda repo, rid: deleted.append((repo, rid)) or True,
        )
        # Reconcile must succeed even while a live drain holds fleet-drain lock.
        with store.flock("fleet-drain"):
            report = coord.reconcile(apply=True)
        self.assertFalse(report["errors"], report)
        self.assertEqual(deleted, [("alex/widget", 42)])
        remaining = store.load()["leases"]
        self.assertNotIn("dead00000001", remaining)
        self.assertIn("live00000002", remaining)

    def test_emergency_stop_runs_member_shutdowns_in_parallel(self):
        from threading import Barrier
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import StopResult
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "vm1",
                    "provider": "ssh",
                    "target": "build1",
                    "pools": ["alex/widget"],
                    "stop_cmd": ["off1"],
                },
                {
                    "name": "vm2",
                    "provider": "ssh",
                    "target": "build2",
                    "pools": ["alex/widget"],
                    "stop_cmd": ["off2"],
                },
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        barrier = Barrier(2, timeout=3)

        prov = Mock()

        def parallel_stop(member, *, force=False):
            barrier.wait()
            return StopResult(
                member=member.name,
                provider="ssh",
                was_running=True,
                state="stopped",
                forced=force,
                detail="Stopped",
            )

        prov.stop.side_effect = parallel_stop
        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            FleetStore(self.state_dir),
            providers={"ssh": prov},
        )
        report = coord.emergency_stop(apply=True)
        self.assertFalse(report["errors"], report)
        self.assertEqual(len(report["stopped"]), 2)

    def test_reconcile_inventory_sweeps_untracked_runr_containers(self):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle, HealthReport
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "vm",
                    "provider": "ssh",
                    "target": "build",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        prov = Mock()
        prov.refresh_access.return_value = AccessHandle(ssh_target="build")
        prov.health.return_value = HealthReport(
            member="vm",
            provider="ssh",
            healthy=True,
            state="running",
            active_containers=("runr-deadbeef1234",),
        )
        prov.cancel_job.return_value = True
        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            FleetStore(self.state_dir),
            providers={"ssh": prov},
        )
        report = coord.reconcile(apply=True, check_inventory=True)
        self.assertFalse(report["errors"], report)
        self.assertEqual(
            report["stray_containers"],
            [{"member": "vm", "container_name": "runr-deadbeef1234"}],
        )
        prov.cancel_job.assert_called_once()


class FleetSchedulerScaleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.cfg_path = self.home / "fleet.json"
        self.state_dir = self.home / "state"
        self.state_dir.mkdir()

    def test_drain_polls_repos_and_stops_hosts_in_parallel_with_telemetry(self):
        from threading import Barrier
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import (
            AccessHandle,
            HealthReport,
            JobOutcome,
            JobStatus,
            QuotaSnapshot,
            StartResult,
            StopResult,
        )
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "defaults": {"poll_interval_seconds": 1},
            "providers": {"ssh": {"max_concurrency": 2}},
            "members": [
                {
                    "name": "vm1",
                    "provider": "ssh",
                    "target": "build1",
                    "pools": ["alex/r1"],
                    "stop_cmd": ["off1"],
                    "idle_stop_policy": "always",
                },
                {
                    "name": "vm2",
                    "provider": "ssh",
                    "target": "build2",
                    "pools": ["alex/r2"],
                    "stop_cmd": ["off2"],
                    "idle_stop_policy": "always",
                },
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        p1 = load_pool(self.home / "pools.json", "alex/r1")
        p2 = load_pool(self.home / "pools.json", "alex/r2")

        poll_barrier = Barrier(2, timeout=3)
        exec_barrier = Barrier(2, timeout=3)
        stop_barrier = Barrier(2, timeout=3)
        polled_once = {"alex/r1": False, "alex/r2": False}
        queues = {"alex/r1": [101], "alex/r2": [202]}

        def parallel_queue(pool):
            repo = pool["repo"]
            if not polled_once[repo]:
                polled_once[repo] = True
                poll_barrier.wait()
            return list(queues[repo])

        def dispatch(pool, expected_job, on_registered, **kwargs):
            on_registered(1000 + expected_job)
            queues[pool["repo"]].remove(expected_job)
            return str(expected_job)

        prov = Mock()
        prov.quota.return_value = QuotaSnapshot(provider="ssh")
        prov.start.side_effect = lambda m, *, before_start: (
            before_start()
            or StartResult(
                member=m.name, provider="ssh", state="running", started_by_us=True
            )
        )
        prov.refresh_access.side_effect = lambda m: AccessHandle(ssh_target=m.target)
        prov.health.side_effect = lambda m, access=None, pools=(): HealthReport(
            member=m.name, provider="ssh", healthy=True, state="running"
        )

        def parallel_exec(member, access, pool, jit, *, container_name, timeout):
            exec_barrier.wait()
            return JobOutcome(
                status=JobStatus.COMPLETED, exit_code=0, duration_seconds=5.0
            )

        prov.execute_job.side_effect = parallel_exec

        def parallel_stop(member, *, force=False):
            stop_barrier.wait()
            return StopResult(
                member=member.name,
                provider="ssh",
                was_running=True,
                state="stopped",
            )

        prov.stop.side_effect = parallel_stop
        store = FleetStore(self.state_dir)
        import time as _time

        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            store,
            providers={"ssh": prov},
            queue_fn=parallel_queue,
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            get_job_fn=lambda repo, job_id: {
                "id": job_id,
                "runner_id": 1000 + job_id,
                "status": "completed",
                "conclusion": "failure",
            },
            sleep=lambda s: _time.sleep(0.05),
        )
        report = coord.drain([p1, p2], max_jobs=2)
        self.assertEqual(report["completed"], 2, report)
        self.assertEqual(len(report["stopped_members"]), 2)
        self.assertIsNotNone(store.controller_heartbeat())
        self.assertGreaterEqual(store.current_fence_token(), 1)
        self.assertEqual(
            store.load()["members"]["vm1"]["worker_state"]["state"], "stopped"
        )
        metrics = store.summarize_metrics(since_hours=24.0)
        self.assertEqual(metrics["totals"]["completed"], 2)
        self.assertEqual(metrics["totals"]["conclusions"]["failure"], 2)

    def test_persisted_provider_cooldown_and_balance_snapshot_reconciliation(self):
        import time
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import QuotaSnapshot
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "paid",
                    "provider": "boat",
                    "sandbox_id": "bx_test1234",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        pool = load_pool(self.home / "pools.json", "alex/widget")
        store = FleetStore(self.state_dir)
        now = time.time()
        store.set_provider_cooldown("boat", until=now + 120.0, reason="rate_limited")

        balances = iter([10.0, 9.0])
        prov = Mock()
        prov.quota.side_effect = lambda m: QuotaSnapshot(
            provider="boat", balance_usd=next(balances, 9.0)
        )
        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            store,
            providers={"boat": prov},
            queue_fn=lambda p: [1],
            authorize_fn=Mock(),
            clock=lambda: now,
        )
        report = coord.drain([pool], max_jobs=1)
        self.assertEqual(report["dispatched"], 0)
        prov.start.assert_not_called()
        recon = store.reconcile_cost("boat")
        self.assertAlmostEqual(recon["provider_delta_usd"], 1.0)


class FleetAuthAndRateLimitTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)

    def test_github_app_auth_signs_jwt_caches_token_and_rejects_loose_perms(self):
        import base64
        import subprocess

        from runr.fleet.auth import GitHubAppAuth
        from runr.fleet.models import AuthError, GitHubAppConfig

        key_path = self.home / "app.pem"
        subprocess.run(
            ["openssl", "genrsa", "-out", str(key_path), "2048"],
            check=True,
            capture_output=True,
            timeout=20,
        )
        key_path.chmod(0o644)
        cfg = GitHubAppConfig(
            app_id="12345",
            installation_id="67890",
            private_key_path=str(key_path),
        )
        now = [1_700_000_000.0]
        auth = GitHubAppAuth(cfg, clock=lambda: now[0])
        with self.assertRaises(AuthError):
            auth.token()

        key_path.chmod(0o600)
        exchanges = []

        def fake_post(url, jwt_token, *, timeout=20):
            exchanges.append((url, jwt_token))
            idx = len(exchanges)
            exp = "2023-11-14T23:13:20Z" if idx == 1 else "2023-11-15T00:13:20Z"
            return {"token": f"ghs_short_lived_{idx}", "expires_at": exp}

        auth2 = GitHubAppAuth(cfg, http_post=fake_post, clock=lambda: now[0])
        tok1 = auth2.token()
        self.assertEqual(tok1, "ghs_short_lived_1")
        self.assertEqual(len(exchanges), 1)
        self.assertIn("/app/installations/67890/access_tokens", exchanges[0][0])

        # Verify JWT structure and claims.
        parts = exchanges[0][1].split(".")
        self.assertEqual(len(parts), 3)
        padded = parts[1] + "=" * (-len(parts[1]) % 4)
        claims = json.loads(base64.urlsafe_b64decode(padded))
        self.assertEqual(claims["iss"], "12345")

        # Cached while well before expiry.
        now[0] += 100.0
        self.assertEqual(auth2.token(), "ghs_short_lived_1")
        self.assertEqual(len(exchanges), 1)

        # Refreshes automatically within 5 minutes of expiry (1700003600 - 200).
        now[0] = 1_700_003_400.0
        self.assertEqual(auth2.token(), "ghs_short_lived_2")
        self.assertEqual(len(exchanges), 2)

    def test_config_parses_github_app_and_github_rate_limit_reports_pct(self):
        from runr import github
        from runr.fleet.config import load_fleet
        from runr.fleet.models import PermanentError

        cfg_path = self.home / "fleet.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "github_app": {
                        "app_id": "12345",
                        "installation_id": "67890",
                        "private_key_path": "~/.config/runr/app.pem",
                    },
                    "members": [
                        {
                            "name": "vm",
                            "provider": "ssh",
                            "target": "build",
                            "pools": ["alex/widget"],
                        }
                    ],
                }
            )
        )
        fleet = load_fleet(cfg_path)
        self.assertIsNotNone(fleet.github_app)
        self.assertEqual(fleet.github_app.app_id, "12345")

        # Reject inline private_key in fleet.json
        cfg_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "github_app": {
                        "app_id": "12345",
                        "installation_id": "67890",
                        "private_key": "-----BEGIN RSA PRIVATE KEY-----",
                    },
                    "members": [
                        {
                            "name": "vm",
                            "provider": "ssh",
                            "target": "build",
                            "pools": ["alex/widget"],
                        }
                    ],
                }
            )
        )
        with self.assertRaises(PermanentError):
            load_fleet(cfg_path)

        rl = github.rate_limit(
            gh=lambda args, **kw: json.dumps(
                {
                    "resources": {
                        "core": {
                            "limit": 5000,
                            "used": 4200,
                            "remaining": 800,
                            "reset": 1700003600,
                        }
                    }
                }
            )
        )
        self.assertEqual(rl["remaining"], 800)
        self.assertEqual(rl["limit"], 5000)
        self.assertAlmostEqual(rl["remaining_pct"], 16.0)


class FleetImageFreshnessAndSecurityTests(unittest.TestCase):
    def test_prepare_image_rebuilds_when_cached_recipe_label_is_stale(self):
        import hashlib
        import subprocess

        from runr import ASSETS, worker

        recipe = ASSETS / "images" / "general.Dockerfile"
        expected_hash = hashlib.sha256(recipe.read_bytes()).hexdigest()

        # Case 1: cached image label matches recipe digest -> no rebuild
        calls_fresh = []

        def docker_fresh(argv, **kwargs):
            calls_fresh.append(argv)
            if argv[1:3] == ["image", "inspect"]:
                return subprocess.CompletedProcess(argv, 0, expected_hash + "\n", "")
            raise AssertionError(f"should not rebuild fresh image: {argv}")

        worker.prepare_image("general", run=docker_fresh)
        self.assertEqual(len(calls_fresh), 1)

        # Case 2: cached image label is stale -> rebuild with fresh recipe hash label
        calls_stale = []

        def docker_stale(argv, **kwargs):
            calls_stale.append(argv)
            if argv[1:3] == ["image", "inspect"]:
                return subprocess.CompletedProcess(argv, 0, "0000stale\n", "")
            return subprocess.CompletedProcess(argv, 0, "", "")

        worker.prepare_image("general", run=docker_stale)
        build_cmd = next(c for c in calls_stale if c[1] == "build")
        self.assertIn(f"runr.recipe_sha256={expected_hash}", build_cmd)

    def test_security_posture_flags_shared_kernel_and_disabled_firewall(self):
        from runr.fleet.config import audit_security_posture, load_fleet

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "fleet.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "members": [
                            {
                                "name": "shared",
                                "provider": "ssh",
                                "target": "build",
                                "pools": ["alex/app1", "alex/app2"],
                                "require_firewall": False,
                            }
                        ],
                    }
                )
            )
            fleet = load_fleet(cfg_path)
            findings = audit_security_posture(fleet)
            codes = {f["code"] for f in findings}
            self.assertIn("shared_docker_kernel", codes)
            self.assertIn("firewall_check_disabled", codes)
            self.assertIn("long_lived_github_auth", codes)


class FleetHealthAndDeployTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.cfg_path = self.home / "fleet.json"
        self.state_dir = self.home / "state"
        self.state_dir.mkdir()

    def test_evaluate_health_fires_all_eight_operational_alerts_and_cost_drift(self):
        import datetime as dt

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.health import evaluate_health

        cfg = {
            "version": 1,
            "defaults": {"max_daily_usd": 1.0, "circuit_breaker_threshold": 3},
            "members": [
                {
                    "name": "paid",
                    "provider": "boat",
                    "sandbox_id": "bx_test1234",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        fleet = load_fleet(self.cfg_path)
        pool = load_pool(self.home / "pools.json", "alex/widget")
        store = FleetStore(self.state_dir)

        now = dt.datetime(2026, 12, 28, 12, 0, 0, tzinfo=dt.UTC).timestamp()
        day = "2026-12-28"

        # 1. Missing/stale heartbeat (> 60s)
        store.record_heartbeat("run1", now=now - 120.0)
        # 2. Unresolved ownership > 5m (stale lease + orphaned VM)
        store.upsert_lease(
            dict(
                lease_id="stale0000001",
                pid=-1,
                member="paid",
                provider="boat",
                target="bx_test1234",
                repo="alex/widget",
                runner_id=10,
                container_name="runr-stale0000001",
                started_at=now - 600.0,
                expires_at=now - 10.0,
            )
        )
        # 3. Failed shutdown event
        store.emit_event("vm_stop_failed", member="paid", provider="boat", error="boom")
        # 4. Pickup p95 > 60s
        store.emit_event(
            "job_finished",
            provider="boat",
            member="paid",
            status="completed",
            duration_s=10.0,
            pickup_s=95.0,
        )
        # 5. Daily spend > 80% AND cost drift > 20%
        store.add_spend("boat", 0.85, day=day)
        store.record_balance_snapshot("boat", 10.00, day=day, now=now - 300.0)
        store.record_balance_snapshot("boat", 8.50, day=day, now=now - 10.0)
        # 6. 3 consecutive provider failures
        for _ in range(3):
            store.record_member_failure("paid", "boom", threshold=3, now=now)

        # 7. Oldest queued job > 120s
        old_created = "2026-12-28T11:55:00Z"
        repo_jobs = [
            {
                "id": 99,
                "run_id": 1,
                "name": "ci",
                "status": "queued",
                "labels": ["self-hosted", "linux", "x64", "single-job", "widget"],
                "created_at": old_created,
            }
        ]
        # 8. GitHub API remaining allowance < 20%
        rl = {
            "limit": 5000,
            "remaining": 500,
            "used": 4500,
            "reset": int(now) + 1800,
            "remaining_pct": 10.0,
        }
        report = evaluate_health(
            fleet,
            store,
            pools=[pool],
            require_heartbeat=True,
            rate_limit_fn=lambda: rl,
            list_jobs_fn=lambda repo: repo_jobs,
            clock=lambda: now,
            day=day,
        )
        self.assertFalse(report["ok"])
        alert_codes = {a["code"] for a in report["alerts"]}
        for expected in (
            "oldest_queued_job",
            "pickup_p95_high",
            "controller_heartbeat_stale",
            "unresolved_ownership",
            "failed_shutdown",
            "github_rate_limit_low",
            "daily_spend_high",
            "consecutive_failures",
            "cost_drift",
        ):
            self.assertIn(expected, alert_codes, alert_codes)

    def test_deploy_renders_and_writes_three_systemd_controller_units(self):
        from unittest.mock import Mock

        from runr.fleet.deploy import deploy_systemd_units

        unit_dir = self.home / "systemd"
        preview = deploy_systemd_units(
            pools=["alex/widget"],
            executable="/usr/local/bin/runr",
            config_path=self.cfg_path,
            state_dir=self.state_dir,
            unit_dir=unit_dir,
            apply=False,
        )
        self.assertEqual(preview["mode"], "preview")
        self.assertFalse(unit_dir.exists())
        units = preview["units"]
        self.assertEqual(
            set(units.keys()),
            {
                "runr-fleet.service",
                "runr-reconcile.service",
                "runr-reconcile.timer",
                "runr-health.service",
                "runr-health.timer",
            },
        )
        self.assertIn(
            "fleet drain alex/widget --watch --apply", units["runr-fleet.service"]
        )
        self.assertIn(
            "fleet reconcile --inventory --apply", units["runr-reconcile.service"]
        )
        self.assertIn("fleet health --require-heartbeat", units["runr-health.service"])

        calls = []
        applied = deploy_systemd_units(
            pools=["alex/widget"],
            executable="/usr/local/bin/runr",
            config_path=self.cfg_path,
            state_dir=self.state_dir,
            unit_dir=unit_dir,
            apply=True,
            command=lambda args, **kw: calls.append(args) or Mock(returncode=0),
        )
        self.assertEqual(applied["mode"], "applied")
        for name in units:
            self.assertTrue((unit_dir / name).is_file())
        self.assertEqual(calls, [["systemctl", "--user", "daemon-reload"]])

    def test_health_and_status_load_store_once(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.health import evaluate_health
        from runr.fleet.models import HealthReport, QuotaSnapshot
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "vm",
                    "provider": "ssh",
                    "target": "build",
                    "pools": ["alex/widget"],
                },
                {
                    "name": "paid",
                    "provider": "boat",
                    "sandbox_id": "bx_test1234",
                    "pools": ["alex/widget"],
                },
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        fleet = load_fleet(self.cfg_path)
        pool = load_pool(self.home / "pools.json", "alex/widget")
        store = FleetStore(self.state_dir)
        store.upsert_lease(
            dict(
                lease_id="lease1",
                member="vm",
                provider="ssh",
                target="build",
                repo="alex/widget",
                pid=-1,
                expires_at=0,
            )
        )
        store.add_spend("boat", 0.5)
        store.record_member_failure("vm", "boom", threshold=1)
        store.record_member_failure("paid", "boom", threshold=1)

        txns = [0]
        real_txn = store._backend.transaction

        def counting_txn(*, write: bool):
            txns[0] += 1
            return real_txn(write=write)

        store._backend.transaction = counting_txn
        evaluate_health(
            fleet,
            store,
            pools=[pool],
            rate_limit_fn=lambda: {
                "limit": 5000,
                "remaining": 5000,
                "remaining_pct": 100.0,
            },
            list_jobs_fn=lambda repo: [],
        )
        self.assertEqual(txns[0], 1)

        txns[0] = 0
        prov = Mock()
        prov.quota.return_value = QuotaSnapshot(provider="boat")
        prov.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        coord = FleetCoordinator(
            fleet,
            store,
            providers={"ssh": prov, "boat": prov},
            queue_fn=lambda p: [],
            list_runners_fn=lambda repo: [],
        )
        coord.status(pools=[pool])
        self.assertEqual(txns[0], 1)

    def test_sqlite_lazy_reads_do_not_create_db_or_state_dir(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.health import evaluate_health
        from runr.fleet.models import HealthReport, QuotaSnapshot
        from runr.fleet.scheduler import FleetCoordinator

        empty_dir = self.home / "never-created-state"
        store = FleetStore(empty_dir)
        self.assertEqual(store.is_paused(), (False, ""))
        self.assertIsNone(store.current_leader())
        self.assertEqual(store.current_fence_token(), 0)
        self.assertIsNone(store.controller_heartbeat())
        self.assertIsNone(store.provider_cooldown_until("boat"))
        self.assertEqual(store.read_events(), [])
        self.assertEqual(store.summarize_metrics()["events_scanned"], 0)
        self.assertFalse(empty_dir.exists())

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "vm",
                    "provider": "ssh",
                    "target": "build",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        fleet = load_fleet(self.cfg_path)
        pool = load_pool(self.home / "pools.json", "alex/widget")
        evaluate_health(
            fleet,
            store,
            pools=[pool],
            rate_limit_fn=lambda: {
                "limit": 5000,
                "remaining": 5000,
                "remaining_pct": 100.0,
            },
            list_jobs_fn=lambda repo: [],
        )
        prov = Mock()
        prov.quota.return_value = QuotaSnapshot(provider="ssh")
        prov.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        coord = FleetCoordinator(
            fleet,
            store,
            providers={"ssh": prov},
            queue_fn=lambda p: [],
            list_runners_fn=lambda repo: [],
        )
        coord.status(pools=[pool])
        coord.reconcile(pools=[pool], apply=False)
        coord.drain([pool], dry_run=True)
        self.assertFalse(empty_dir.exists())


class FleetWebhookTests(unittest.TestCase):
    def test_load_webhook_secret_validates_env_and_file_safety(self):
        import os
        from unittest.mock import patch

        from runr.fleet.models import AuthError
        from runr.fleet.webhook import MAX_SECRET_BYTES, load_webhook_secret

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.dict(
                os.environ,
                {
                    "RUNR_WEBHOOK_SECRET": "env-secret-123",
                    "RUNR_WEBHOOK_SECRET_FILE": "",
                },
            ):
                self.assertEqual(load_webhook_secret(), "env-secret-123")

            with (
                patch.dict(
                    os.environ,
                    {"RUNR_WEBHOOK_SECRET": "", "RUNR_WEBHOOK_SECRET_FILE": ""},
                ),
                self.assertRaises(AuthError),
            ):
                load_webhook_secret()

            secret_file = root / "secret.txt"
            secret_file.write_text("file-secret-123\n")
            secret_file.chmod(0o600)
            with patch.dict(
                os.environ,
                {
                    "RUNR_WEBHOOK_SECRET": "",
                    "RUNR_WEBHOOK_SECRET_FILE": str(secret_file),
                },
            ):
                self.assertEqual(load_webhook_secret(), "file-secret-123")

            link = root / "secret-link"
            link.symlink_to(secret_file)
            with (
                patch.dict(
                    os.environ,
                    {"RUNR_WEBHOOK_SECRET": "", "RUNR_WEBHOOK_SECRET_FILE": str(link)},
                ),
                self.assertRaises(AuthError),
            ):
                load_webhook_secret()

            for mode in (0o644, 0o640):
                secret_file.chmod(mode)
                with (
                    patch.dict(
                        os.environ,
                        {
                            "RUNR_WEBHOOK_SECRET": "",
                            "RUNR_WEBHOOK_SECRET_FILE": str(secret_file),
                        },
                    ),
                    self.assertRaises(AuthError),
                ):
                    load_webhook_secret()

            secret_file.chmod(0o600)
            for content in ("", "   \n", "x" * (MAX_SECRET_BYTES + 1)):
                secret_file.write_text(content)
                with (
                    patch.dict(
                        os.environ,
                        {
                            "RUNR_WEBHOOK_SECRET": "",
                            "RUNR_WEBHOOK_SECRET_FILE": str(secret_file),
                        },
                    ),
                    self.assertRaises(AuthError),
                ):
                    load_webhook_secret()

    def test_webhook_bind_validated_in_deploy_and_dry_run_drain(self):
        from unittest.mock import patch

        from runr.fleet.cli import _drain_main
        from runr.fleet.deploy import deploy_systemd_units
        from runr.fleet.models import PermanentError
        from runr.fleet.scheduler import FleetCoordinator

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root / "fleet.json"
            with self.assertRaises(PermanentError):
                deploy_systemd_units(
                    pools=["alex/widget"],
                    executable="/usr/local/bin/runr",
                    config_path=cfg,
                    state_dir=root / "state",
                    webhook_bind="0.0.0.0:9999",
                    apply=False,
                )
            units = deploy_systemd_units(
                pools=["alex/widget"],
                executable="/usr/local/bin/runr",
                config_path=cfg,
                state_dir=root / "state",
                webhook_bind="127.0.0.1:8787",
                apply=False,
            )["units"]
            self.assertIn("--webhook-bind 127.0.0.1:8787", units["runr-fleet.service"])

            with (
                patch("runr.fleet.cli.load_fleet") as mock_load,
                self.assertRaises(PermanentError),
            ):
                _drain_main(
                    ["alex/widget", "--watch", "--webhook-bind", "0.0.0.0:9999"]
                )
            mock_load.assert_not_called()

            fake_report = {
                "run_id": "dry1",
                "reason": "dry_run",
                "dispatched": 0,
                "completed": 0,
                "failed": 0,
                "timed_out": 0,
                "transport_lost": 0,
                "cost_usd": 0.0,
                "errors": [],
                "stop_errors": [],
                "planned": [],
                "stopped_members": [],
            }
            with (
                patch("runr.fleet.cli.load_fleet"),
                patch(
                    "runr.fleet.cli._load_pools", return_value=[{"repo": "alex/widget"}]
                ),
                patch("runr.fleet.cli.WebhookWakeServer") as mock_srv,
                patch.object(FleetCoordinator, "drain", return_value=fake_report),
            ):
                _drain_main(
                    [
                        "alex/widget",
                        "--watch",
                        "--dry-run",
                        "--webhook-bind",
                        "127.0.0.1:8787",
                    ]
                )
            mock_srv.assert_not_called()

    def test_webhook_verifies_hmac_rejects_bad_sig_and_wakes_watch(self):
        import hashlib
        import hmac
        import urllib.error
        import urllib.request

        from runr.fleet.models import PermanentError
        from runr.fleet.webhook import WebhookWakeServer

        # Refuses wildcard 0.0.0.0 bind
        with self.assertRaises(PermanentError):
            WebhookWakeServer("0.0.0.0:0", secret="top-secret-value")

        secret = "top-secret-value"
        with WebhookWakeServer(
            "127.0.0.1:0", secret=secret, allowed_repos={"alex/widget"}
        ) as srv:
            url = f"http://127.0.0.1:{srv.port}/webhook"
            body = json.dumps(
                {
                    "action": "queued",
                    "repository": {"full_name": "alex/widget"},
                    "workflow_job": {"id": 55, "status": "queued"},
                }
            ).encode()

            # 1. Invalid signature rejected with HTTP 401 and does not set wake_event
            bad_req = urllib.request.Request(
                url,
                data=body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "X-GitHub-Event": "workflow_job",
                    "X-Hub-Signature-256": "sha256=" + "0" * 64,
                },
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_req, timeout=5)
            self.assertEqual(ctx.exception.code, 401)
            self.assertFalse(srv.wake_event.is_set())

            # 2. Valid HMAC signature for allowed repo sets wake_event immediately
            sig = (
                "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
            )
            good_req = urllib.request.Request(
                url,
                data=body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "X-GitHub-Event": "workflow_job",
                    "X-Hub-Signature-256": sig,
                },
            )
            with urllib.request.urlopen(good_req, timeout=5) as resp:
                self.assertEqual(resp.status, 202)
                data = json.loads(resp.read().decode())
            self.assertTrue(data["woke"])
            self.assertTrue(srv.wake_event.is_set())

            # 3. Valid signature for unrelated repo does not wake
            srv.wake_event.clear()
            other_body = json.dumps(
                {
                    "action": "queued",
                    "repository": {"full_name": "other/repo"},
                    "workflow_job": {"id": 56},
                }
            ).encode()
            other_sig = (
                "sha256="
                + hmac.new(secret.encode(), other_body, hashlib.sha256).hexdigest()
            )
            other_req = urllib.request.Request(
                url,
                data=other_body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "X-GitHub-Event": "workflow_job",
                    "X-Hub-Signature-256": other_sig,
                },
            )
            with urllib.request.urlopen(other_req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
            self.assertFalse(srv.wake_event.is_set())


class FleetHighAvailabilityTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.cfg_path = self.home / "fleet.json"
        self.state_dir = self.home / "state"
        self.state_dir.mkdir()

    def test_leader_election_failover_and_fencing_prevent_duplicate_ownership(self):
        from runr.fleet.models import StaleLeaderError

        clock = [1000.0]
        store = FleetStore(self.state_dir, clock=lambda: clock[0])
        now = clock[0]

        # Controller A acquires leadership with fence_token=1.
        lease_a = store.acquire_leader(
            "fleet-drain", leader_id="ctrl-a", ttl_seconds=60.0, now=now
        )
        self.assertEqual(lease_a.leader_id, "ctrl-a")
        self.assertEqual(lease_a.fence_token, 1)

        # Controller B cannot steal leadership while A's lease is active.
        with self.assertRaises(StaleLeaderError):
            store.acquire_leader(
                "fleet-drain", leader_id="ctrl-b", ttl_seconds=60.0, now=now + 30.0
            )

        # Controller A freezes past TTL (now + 70s). Controller B takes over with fence_token=2.
        clock[0] = now + 70.0
        lease_b = store.acquire_leader(
            "fleet-drain", leader_id="ctrl-b", ttl_seconds=60.0, now=clock[0]
        )
        self.assertEqual(lease_b.leader_id, "ctrl-b")
        self.assertEqual(lease_b.fence_token, 2)

        # Stale Controller A wakes up: renewal, lease write, and VM ownership write ALL fail.
        clock[0] = now + 75.0
        with self.assertRaises(StaleLeaderError):
            store.renew_leader(
                "fleet-drain",
                leader_id="ctrl-a",
                fence_token=lease_a.fence_token,
                ttl_seconds=60.0,
                now=clock[0],
            )
        with self.assertRaises(StaleLeaderError):
            store.upsert_lease(
                dict(
                    lease_id="stale0000001",
                    member="vm",
                    provider="ssh",
                    target="build",
                    repo="alex/widget",
                    container_name="runr-stale0000001",
                    pid=123,
                    expires_at=now + 500,
                ),
                require_fence_token=lease_a.fence_token,
            )
        with self.assertRaises(StaleLeaderError):
            store.record_vm_started(
                "vm",
                "ssh",
                "run-a",
                target="build",
                fence_token=lease_a.fence_token,
                require_fence_token=lease_a.fence_token,
            )
        self.assertFalse(store.load()["leases"])

        # Controller B's fenced writes succeed and release clears leadership cleanly.
        store.upsert_lease(
            dict(
                lease_id="fresh0000002",
                member="vm",
                provider="ssh",
                target="build",
                repo="alex/widget",
                container_name="runr-fresh0000002",
                pid=456,
                expires_at=now + 500,
            ),
            require_fence_token=lease_b.fence_token,
        )
        self.assertIn("fresh0000002", store.load()["leases"])
        store.release_leader(
            "fleet-drain", leader_id="ctrl-b", fence_token=lease_b.fence_token
        )
        self.assertIsNone(store.current_leader("fleet-drain", now=clock[0]))

    def test_sqlite_fencing_and_leader_parity_with_postgres(self):
        from runr.fleet.models import StaleLeaderError

        clock = [1000.0]
        store = FleetStore(self.state_dir, clock=lambda: clock[0])
        lease = store.acquire_leader(
            "fleet-drain", leader_id="ctrl-a", ttl_seconds=60.0
        )
        # Same leader_id cannot re-acquire before expiry.
        with self.assertRaises(StaleLeaderError):
            store.acquire_leader("fleet-drain", leader_id="ctrl-a", ttl_seconds=60.0)

        # Renewal rejects an expired lease even when leader_id and fence_token match.
        clock[0] = 1060.0
        with self.assertRaises(StaleLeaderError):
            store.renew_leader(
                "fleet-drain",
                leader_id="ctrl-a",
                fence_token=lease.fence_token,
                ttl_seconds=60.0,
            )
        # Fenced update rejects an expired lease before invoking fn(state).
        called = [False]

        def should_not_run(state):
            called[0] = True

        with self.assertRaises(StaleLeaderError):
            store.update(should_not_run, require_fence_token=lease.fence_token)
        self.assertFalse(called[0])

        # Fenced update re-checks expiry after fn(state) and rolls back mutations.
        lease2 = store.acquire_leader(
            "fleet-drain", leader_id="ctrl-a", ttl_seconds=60.0
        )

        def expire_during_mutation(state):
            state["members"]["vm"] = {"provider": "ssh"}
            clock[0] += 60.0

        with self.assertRaises(StaleLeaderError):
            store.update(expire_during_mutation, require_fence_token=lease2.fence_token)
        self.assertNotIn("vm", store.load()["members"])

    def test_boat_quota_cache_is_keyed_by_org_and_invalidated_per_org(self):
        import subprocess

        from runr.fleet.models import MemberMode, MemberSpec
        from runr.fleet.providers.boat import BoatProvider

        clock = [100.0]
        calls = []

        info_states = iter(["running", "stopped"])

        def fake_cmd(cmd, **kwargs):
            org = cmd[cmd.index("--org") + 1] if "--org" in cmd else None
            calls.append((org, cmd[-1] if "stop" not in cmd else "stop"))
            if cmd[-1] == "limits":
                balance = 10.0 if org == "org-a" else 25.0
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    json.dumps(
                        {
                            "canStart": True,
                            "activeSandboxes": 0,
                            "wallet": {"balanceDollars": balance},
                        }
                    ),
                    "",
                )
            if "info" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, json.dumps({"sandbox": {"state": next(info_states)}}), ""
                )
            if "stop" in cmd:
                return subprocess.CompletedProcess(cmd, 0, "{}", "")
            raise AssertionError(f"Unexpected boat command: {cmd}")

        prov = BoatProvider(
            command=fake_cmd, sleep=lambda s: None, clock=lambda: clock[0]
        )
        m_a = MemberSpec(
            name="a",
            provider="boat",
            mode=MemberMode.ORCHESTRATED,
            settings={"sandbox_id": "bx_a", "org": "org-a"},
        )
        m_b = MemberSpec(
            name="b",
            provider="boat",
            mode=MemberMode.ORCHESTRATED,
            settings={"sandbox_id": "bx_b", "org": "org-b"},
        )
        self.assertEqual(prov.quota(m_a).balance_usd, 10.0)
        self.assertEqual(prov.quota(m_b).balance_usd, 25.0)
        self.assertEqual(prov.quota(m_a).balance_usd, 10.0)
        self.assertEqual(calls, [("org-a", "limits"), ("org-b", "limits")])

        # Stopping org-a invalidates only org-a; org-b stays cached.
        calls.clear()
        prov.stop(m_a)
        self.assertEqual(prov.quota(m_b).balance_usd, 25.0)
        self.assertEqual(prov.quota(m_a).balance_usd, 10.0)
        self.assertEqual(
            calls,
            [
                ("org-a", "bx_a"),
                ("org-a", "stop"),
                ("org-a", "bx_a"),
                ("org-a", "limits"),
            ],
        )

    def test_boat_resolve_token_rejects_oversized_config(self):
        import os
        from unittest.mock import patch

        from runr.fleet.models import AuthError
        from runr.fleet.providers.boat import MAX_BOAT_CONFIG_BYTES, BoatProvider

        fake_home = self.home / "boat-home"
        cfg = fake_home / ".config/ascii/boat/config.json"
        cfg.parent.mkdir(parents=True)
        oversized = json.dumps({"token": "tok"}) + (" " * MAX_BOAT_CONFIG_BYTES)
        cfg.write_text(oversized)
        env = {"HOME": str(fake_home), "BOAT_API_KEY": "", "BOAT_TOKEN": ""}
        with patch.dict(os.environ, env), self.assertRaises(AuthError):
            BoatProvider()._resolve_token()

        # Also reject when fstat reports a small size but read returns > MAX bytes.
        real_fstat = os.fstat

        class FakeStat:
            def __init__(self, st):
                self.st_mode = st.st_mode
                self.st_size = 16

        with (
            patch.dict(os.environ, env),
            patch("os.fstat", side_effect=lambda fd: FakeStat(real_fstat(fd))),
            self.assertRaises(AuthError),
        ):
            BoatProvider()._resolve_token()

    def test_postgres_backend_config_validation(self):
        from runr.fleet.config import load_fleet
        from runr.fleet.models import PermanentError

        # Raw DSN credentials in fleet.json are rejected; dsn_env is required.
        self.cfg_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "storage": {
                        "backend": "postgres",
                        "dsn": "postgres://user:pass@db/fleet",
                    },
                    "members": [
                        {
                            "name": "vm",
                            "provider": "ssh",
                            "target": "build",
                            "pools": ["alex/widget"],
                        }
                    ],
                }
            )
        )
        with self.assertRaises(PermanentError):
            load_fleet(self.cfg_path)

        # Valid storage block parses cleanly.
        self.cfg_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "storage": {
                        "backend": "postgres",
                        "dsn_env": "RUNR_FLEET_DSN",
                        "leader_ttl_seconds": 45,
                    },
                    "members": [
                        {
                            "name": "vm",
                            "provider": "ssh",
                            "target": "build",
                            "pools": ["alex/widget"],
                        }
                    ],
                }
            )
        )
        fleet = load_fleet(self.cfg_path)
        self.assertEqual(fleet.storage.backend, "postgres")
        self.assertEqual(fleet.storage.dsn_env, "RUNR_FLEET_DSN")
        self.assertEqual(fleet.storage.leader_ttl_seconds, 45)

    def test_drain_aborts_immediately_when_leadership_is_lost(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "defaults": {"poll_interval_seconds": 1},
            "storage": {"backend": "sqlite", "leader_ttl_seconds": 5},
            "members": [
                {
                    "name": "vm",
                    "provider": "ssh",
                    "target": "build",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        pool = load_pool(self.home / "pools.json", "alex/widget")
        now = [1000.0]
        store = FleetStore(self.state_dir, clock=lambda: now[0])

        def sleep_and_steal(seconds):
            # Advance past TTL and let another controller take over leadership.
            now[0] += 10.0
            store.acquire_leader(
                "fleet-drain", leader_id="ctrl-takeover", ttl_seconds=60.0, now=now[0]
            )

        coord = FleetCoordinator(
            load_fleet(self.cfg_path),
            store,
            queue_fn=lambda p: [],
            authorize_fn=Mock(),
            clock=lambda: now[0],
            sleep=sleep_and_steal,
        )
        report = coord.drain([pool], watch=True, max_minutes=5.0)
        self.assertEqual(report["reason"], "leadership_lost")
        self.assertTrue(report["errors"])

    def test_wake_clears_start_record_on_definite_auth_rejection_but_keeps_on_timeout(
        self,
    ):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import AuthError, TransientError
        from runr.fleet.scheduler import FleetCoordinator

        cfg = {
            "version": 1,
            "members": [
                {
                    "name": "paid",
                    "provider": "boat",
                    "sandbox_id": "bx_test1234",
                    "pools": ["alex/widget"],
                }
            ],
        }
        self.cfg_path.write_text(json.dumps(cfg))
        fleet = load_fleet(self.cfg_path)
        member = fleet.members[0]
        store = FleetStore(self.state_dir)

        def fail_auth(m, *, before_start):
            before_start()
            raise AuthError("api_key_action_forbidden: sandbox.resume")

        prov = Mock()
        prov.start.side_effect = fail_auth
        coord = FleetCoordinator(fleet, store, providers={"boat": prov})
        with self.assertRaises(AuthError):
            coord.wake(member, "run-auth")
        self.assertFalse(
            store.load()["members"].get("paid", {}).get("started_by_fleet")
        )

        def fail_timeout(m, *, before_start):
            before_start()
            raise TransientError("Boat resume timed out")

        prov.start.side_effect = fail_timeout
        with self.assertRaises(TransientError):
            coord.wake(member, "run-timeout")
        self.assertTrue(store.load()["members"]["paid"]["started_by_fleet"])
