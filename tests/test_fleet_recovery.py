import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock

from runr.fleet.config import load_fleet
from runr.fleet.models import AccessHandle, HealthReport, PermanentError
from runr.fleet.scheduler import FleetCoordinator
from runr.fleet.state import FleetStore


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = FleetStore(self.root / "state")
        self.path = self.root / "fleet.json"
        self.member = dict(
            name="vm", provider="ssh", target="build", pools=["alex/widget"]
        )
        self.path.write_text(json.dumps(dict(version=1, members=[self.member])))
        self.access = AccessHandle(ssh_target="build")
        self.name = "runr-deadbeef1234"

    def test_startup_recovery_respects_concurrent_cleanup_and_releases_leadership(self):
        from runr.config import load_pool

        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": Mock()},
            queue_fn=lambda p: [],
            authorize_fn=Mock(),
        )
        with self.store.flock("fleet-reconcile"), self.assertRaises(PermanentError):
            coord.drain([load_pool(self.root / "pools.json", "alex/widget")])
        self.assertIsNone(self.store.current_leader())

    def test_new_lease_protects_vm_during_orphan_discovery(self):
        self.store.record_vm_started("vm", "ssh", "old", target="build", pid=99999999)
        discover = self.store.orphaned_started_vms

        def discover_then_claim():
            candidates = discover()
            self.store.upsert_lease(
                dict(
                    lease_id="new",
                    member="vm",
                    repo="alex/widget",
                    pid=os.getpid(),
                    expires_at=time.time() + 600,
                )
            )
            return candidates

        self.store.orphaned_started_vms = discover_then_claim
        provider = Mock()
        coord = FleetCoordinator(
            load_fleet(self.path), self.store, providers={"ssh": provider}
        )
        report = coord.reconcile(apply=True)
        self.assertFalse(report["errors"])
        provider.stop.assert_not_called()

    def test_lease_created_during_inventory_protects_container_and_registration(self):
        provider = Mock()
        provider.health.return_value = HealthReport(
            member="vm",
            provider="ssh",
            healthy=True,
            state="running",
            active_containers=(self.name,),
        )
        runner = dict(
            id=7, name="runr-widget-deadbeef1234", status="offline", busy=False
        )

        def register(member):
            self.store.upsert_lease(
                dict(
                    lease_id="deadbeef1234",
                    member="vm",
                    repo="alex/widget",
                    container_name=self.name,
                    runner_name=runner["name"],
                    pid=os.getpid(),
                    expires_at=time.time() + 600,
                )
            )
            return self.access

        provider.refresh_access.side_effect = register
        delete = Mock()
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": provider},
            list_runners_fn=lambda repo: [runner],
            delete_runner_fn=delete,
        )
        report = coord.reconcile(
            [{"repo": "alex/widget"}], apply=True, check_inventory=True
        )
        self.assertFalse(report["errors"])
        provider.cancel_job.assert_not_called()
        delete.assert_not_called()

    def test_cancellation_preserves_files_if_docker_cannot_confirm_removal(self):
        from runr.fleet.provider import kill_managed_container

        for failure in ("ps", "rm"):
            with self.subTest(failure=failure):
                directory = self.root / (self.name + "-work")
                directory.mkdir(exist_ok=True)

                def command(args, failure=failure, **options):
                    script = """
                    docker() {
                        if [ "$1" = "$failure" ]; then return 1; fi
                        case "$1" in ps) echo container;; inspect) echo image;; esac
                    }
                    """
                    return subprocess.run(
                        ["/bin/sh", "-c", script + args[-1]],
                        env={"failure": failure, "PATH": "/usr/bin:/bin"},
                        **options,
                    )

                result = kill_managed_container(
                    self.access, self.name, work_dir=str(self.root), command=command
                )
                self.assertFalse(result)
                self.assertTrue(directory.exists())

    def test_inventory_matches_exact_repository_even_with_custom_labels(self):
        from runr.fleet.provider import list_managed_containers

        def command(args, **options):
            self.assertIn("runr.repo", args[-1])
            return subprocess.CompletedProcess(
                args,
                0,
                stdout=f"{self.name}|vm|web|Alex/Widget\nrunr-000000000000|vm|widget|other/widget\n",
            )

        self.assertEqual(
            list_managed_containers(
                self.access, member_name="vm", pools=["alex/widget"], command=command
            ),
            (self.name,),
        )

    def test_guard_requires_complete_unconditional_blocks(self):
        from runr import worker

        rules = (Path(worker.__file__).parent / "assets/guard.nft").read_text()
        for before, after in [
            ('oifname "tailscale0"', 'oifname "eth0"'),
            ("127.0.0.0/8, ", ""),
            ("::ffff:0:0/96, ", ""),
            ("10.0.0.0/8", "110.0.0.0/8"),
            ("ip daddr", "tcp dport 80 ip daddr"),
            ('iifname "docker0" jump', 'tcp dport 80 iifname "docker0" jump'),
            (
                'iifname "docker0" counter drop',
                'tcp dport 80 accept\n iifname "docker0" counter drop',
            ),
        ]:
            with self.subTest(before=before):
                self.assertFalse(worker._has_bridge_guard(rules.replace(before, after)))

    def test_guard_accepts_kernel_coalesced_nft_cidrs_and_ranges(self):
        from runr import worker

        kernel_output = """
table inet ci_guard {
\tchain input {
\t\ttype filter hook input priority filter - 10; policy accept;
\t\tiifname "docker0" counter packets 0 bytes 0 drop
\t\tiifname "br-*" counter packets 0 bytes 0 drop
\t}

\tchain container_egress {
\t\toifname "tailscale0" counter packets 0 bytes 0 drop
\t\tip daddr { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 169.254.0.0/16, 172.16.0.0/12, 192.0.0.0/24, 192.168.0.0/16, 198.18.0.0/15, 224.0.0.0/3 } counter packets 0 bytes 0 drop
\t\tip6 daddr { ::/127, ::ffff:0.0.0.0/96, 64:ff9b::/96, 64:ff9b:1::/48, 100::/64, fc00::/7, fe80::-ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff } counter packets 0 bytes 0 drop
\t}

\tchain forward {
\t\ttype filter hook forward priority filter - 10; policy accept;
\t\tiifname "docker0" jump container_egress
\t\tiifname "br-*" jump container_egress
\t\toifname "docker0" ct state new counter packets 0 bytes 0 drop
\t\toifname "br-*" ct state new counter packets 0 bytes 0 drop
\t}
}
"""
        self.assertTrue(worker._has_bridge_guard(kernel_output))
        self.assertFalse(
            worker._has_bridge_guard(kernel_output.replace("::/127, ", "::/128, "))
        )

    def test_queued_job_retries_on_another_worker_after_confirmed_cleanup(self):
        from runr.config import load_pool
        from runr.fleet.models import JobOutcome, JobStatus, StartResult

        pool = load_pool(self.root / "pools.json", "alex/widget")
        self.path.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[
                        self.member,
                        dict(self.member, name="second", target="other"),
                    ],
                )
            )
        )
        provider = Mock()
        provider.start.return_value = StartResult(
            member="vm", provider="ssh", state="running", started_by_us=False
        )
        provider.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        provider.refresh_access.return_value = self.access
        provider.cancel_job.return_value = True
        attempted = []

        def dispatch(pool, expected_job, on_registered, **kwargs):
            attempted.append(expected_job)
            if len(attempted) == 1:
                raise TimeoutError("registration failed")
            on_registered(42)
            return "ticket"

        provider.execute_job.return_value = JobOutcome(JobStatus.COMPLETED)
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": provider},
            queue_fn=lambda p: [19],
            authorize_fn=Mock(),
            dispatch_fn=dispatch,
            list_runners_fn=lambda repo: [],
            get_job_fn=lambda repo, job: dict(runner_id=7, conclusion="success"),
            sleep=lambda delay: time.sleep(0.03),
        )
        report = coord.drain([pool], max_jobs=2)
        self.assertEqual(attempted, [19, 19], report)
        self.assertEqual(report["completed"], 1)
        self.assertEqual(self.store.summarize_metrics()["totals"]["conclusions"], {})

    def test_watch_rechecks_leases_after_external_cleanup(self):
        from runr.config import load_pool

        pool = load_pool(self.root / "pools.json", "alex/widget")
        self.store.upsert_lease(
            dict(
                lease_id="old",
                repo=pool["repo"],
                member="vm",
                job_id=19,
                pid=os.getpid(),
                expires_at=time.time() + 600,
            )
        )
        now = [time.time()]

        def sleep(delay):
            self.store.close_lease("old", "reconciled")
            now[0] += delay

        provider = Mock()
        provider.start.side_effect = RuntimeError("dispatch attempted")
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": provider},
            queue_fn=lambda p: [19],
            authorize_fn=Mock(),
            clock=lambda: now[0],
            sleep=sleep,
        )
        report = coord.drain([pool], watch=True, max_jobs=1, max_minutes=1)
        self.assertEqual(report["dispatched"], 1)

    def test_independent_cleanup_and_preview_authenticate_before_github(self):
        from unittest.mock import patch

        from runr.config import load_pool
        from runr.fleet.auth import GitHubAppAuth
        from runr.fleet.models import StopResult

        pool = load_pool(self.root / "pools.json", "alex/widget")
        self.path.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[self.member],
                    github_app=dict(
                        app_id="123",
                        installation_id="456",
                        private_key_path=str(self.root / "key"),
                    ),
                )
            )
        )
        provider = Mock()
        provider.stop.return_value = StopResult(
            member="vm", provider="ssh", was_running=True, state="stopped"
        )
        for operation in ("reconcile", "emergency_stop", "drain"):
            with (
                self.subTest(operation=operation),
                patch.dict(os.environ, GH_TOKEN=""),
                patch.object(GitHubAppAuth, "token", return_value="test-auth"),
            ):
                seen = []

                def observe(repo, seen=seen):
                    seen.append(os.environ["GH_TOKEN"])
                    return []

                coord = FleetCoordinator(
                    load_fleet(self.path),
                    self.store,
                    providers={"ssh": provider},
                    queue_fn=lambda pool: [],
                    authorize_fn=observe,
                    list_runners_fn=observe,
                )
                if operation == "drain":
                    coord.drain([pool], dry_run=True)
                else:
                    getattr(coord, operation)(pools=[pool], apply=True)
                self.assertEqual(seen, ["test-auth"])

    def test_old_controller_does_not_stop_worker_after_leadership_changes(self):
        from runr.config import load_pool
        from runr.fleet.models import JobOutcome, JobStatus, StartResult

        self.path.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[dict(self.member, idle_stop_policy="always")],
                )
            )
        )
        pool = load_pool(self.root / "pools.json", "alex/widget")
        now = [1000.0]
        store = FleetStore(self.root / "state-clock", clock=lambda: now[0])
        provider = Mock()
        provider.start.return_value = StartResult(
            member="vm", provider="ssh", state="running", started_by_us=True
        )
        provider.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        provider.refresh_access.return_value = self.access

        def run_job(*args, **kwargs):
            takeover = now[0] + 120.0
            new_leader = store.acquire_leader(
                "fleet-drain", leader_id="new-ctrl", ttl_seconds=60.0, now=takeover
            )
            store.record_vm_started(
                "vm",
                "ssh",
                "new-run",
                target="build",
                fence_token=new_leader.fence_token,
                require_fence_token=new_leader.fence_token,
            )
            now[0] = takeover
            return JobOutcome(JobStatus.COMPLETED)

        provider.execute_job.side_effect = run_job
        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": provider},
            queue_fn=lambda p: [19],
            authorize_fn=Mock(),
            dispatch_fn=lambda pool, on_registered, **kw: (on_registered(7), "jit")[1],
            list_runners_fn=lambda repo: [],
            clock=lambda: now[0],
            sleep=lambda s: None,
        )
        report = coord.drain([pool], max_jobs=1)
        provider.stop.assert_not_called()
        self.assertEqual(report["stopped_members"], [])
        self.assertEqual(
            store.load()["members"]["vm"]["started_by_fleet"]["run_id"], "new-run"
        )

    def test_failed_docker_inspection_reports_inventory_error(self):
        for apply in (False, True):
            with self.subTest(apply=apply):
                provider = Mock()
                provider.health.side_effect = [
                    HealthReport(
                        member="vm", provider="ssh", healthy=True, state="running"
                    ),
                    HealthReport(
                        member="vm",
                        provider="ssh",
                        healthy=False,
                        state="running",
                        error="docker daemon unavailable",
                    ),
                ]
                provider.refresh_access.return_value = self.access
                coord = FleetCoordinator(
                    load_fleet(self.path),
                    self.store,
                    providers={"ssh": provider},
                )
                report = coord.reconcile(apply=apply, check_inventory=True)
                self.assertTrue(report["errors"], report)
                if apply:
                    self.assertIn("docker daemon unavailable", report["errors"][0])

    def test_reconciled_crash_records_github_conclusion_in_metrics(self):
        self.store.upsert_lease(
            dict(
                lease_id="deadbeef1234",
                member="vm",
                provider="ssh",
                target="build",
                repo="alex/widget",
                job_id=19,
                runner_id=42,
                runner_name="runr-widget-deadbeef1234",
                container_name=self.name,
                container_started=False,
                pid=99999999,
                expires_at=time.time() - 10,
            )
        )
        provider = Mock()
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": provider},
            list_runners_fn=lambda repo: [],
            get_job_fn=lambda repo, job_id: {
                "id": job_id,
                "runner_id": 42,
                "status": "completed",
                "conclusion": "failure",
            },
        )
        report = coord.reconcile(apply=True)
        self.assertFalse(report["errors"], report)
        self.assertEqual(
            self.store.summarize_metrics()["totals"]["conclusions"], {"failure": 1}
        )

        # A runner already counted on job_finished must not be double-counted on reconcile.
        self.store.emit_event(
            "job_finished",
            provider="ssh",
            member="vm",
            runner_id=99,
            status="failed",
            job_conclusion="timed_out",
        )
        self.store.emit_event(
            "lease_reconciled",
            provider="ssh",
            member="vm",
            runner_id=99,
            job_conclusion="timed_out",
        )
        self.assertEqual(
            self.store.summarize_metrics()["totals"]["conclusions"],
            {"failure": 1, "timed_out": 1},
        )

    def test_inventory_preview_does_not_upload_ssh_keys_or_rewrite_boat_access_files(
        self,
    ):
        from unittest.mock import patch

        from runr.fleet.providers.boat import BoatProvider

        boat_cfg = self.root / "boat-fleet.json"
        boat_cfg.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[
                        dict(
                            name="paid",
                            provider="boat",
                            sandbox_id="bx_preview1",
                            pools=["alex/widget"],
                        )
                    ],
                )
            )
        )
        http_post = Mock(side_effect=AssertionError("preview must not upload SSH key"))
        ssh_dir = self.root / "state" / "ssh"

        def boat_cmd(args, **options):
            if args[0] == "boat" and "info" in args:
                return subprocess.CompletedProcess(
                    args,
                    0,
                    stdout=json.dumps({"state": "running", "health": "ok"}),
                    stderr="",
                )
            raise AssertionError(
                f"Unexpected command during preview without files: {args}"
            )

        with patch.dict(
            os.environ,
            RUNR_FLEET_STATE_DIR=str(self.root / "state"),
            BOAT_API_KEY="boat_test_token_1234",
        ):
            provider = BoatProvider(command=boat_cmd, http_post=http_post)
            coord = FleetCoordinator(
                load_fleet(boat_cfg), self.store, providers={"boat": provider}
            )
            report = coord.reconcile(apply=False, check_inventory=True)
            http_post.assert_not_called()
            self.assertFalse((ssh_dir / "bx_preview1.conf").exists())
            self.assertFalse((ssh_dir / "bx_preview1.known_hosts").exists())
            self.assertTrue(report["errors"])

            # Existing Boat SSH access files must not be overwritten either.
            ssh_dir.mkdir(parents=True, exist_ok=True)
            conf = ssh_dir / "bx_preview1.conf"
            kh = ssh_dir / "bx_preview1.known_hosts"
            conf.write_text("# sentinel conf\n")
            kh.write_text("# sentinel known_hosts\n")

            def boat_cmd_with_cached(args, **options):
                if args[0] == "boat" and "info" in args:
                    return subprocess.CompletedProcess(
                        args,
                        0,
                        stdout=json.dumps({"state": "running", "health": "ok"}),
                        stderr="",
                    )
                if args[0] == "ssh" and "docker ps" in args[-1]:
                    return subprocess.CompletedProcess(
                        args,
                        0,
                        stdout=f"{self.name}|paid|widget|alex/widget\n",
                        stderr="",
                    )
                return subprocess.CompletedProcess(
                    args,
                    0,
                    stdout=json.dumps(
                        {
                            "os": "Linux",
                            "arch": "x86_64",
                            "docker": True,
                            "ci_guard": True,
                            "cpu": 4,
                            "ram_gib": 8,
                            "disk_gib": 40,
                        }
                    ),
                    stderr="",
                )

            provider2 = BoatProvider(command=boat_cmd_with_cached, http_post=http_post)
            coord2 = FleetCoordinator(
                load_fleet(boat_cfg), self.store, providers={"boat": provider2}
            )
            report2 = coord2.reconcile(apply=False, check_inventory=True)
            http_post.assert_not_called()
            self.assertEqual(conf.read_text(), "# sentinel conf\n")
            self.assertEqual(kh.read_text(), "# sentinel known_hosts\n")
            self.assertFalse(report2["errors"], report2)
            self.assertEqual(
                report2["stray_containers"],
                [{"member": "paid", "container_name": self.name}],
            )

    def test_setup_preview_writes_no_events_and_does_not_create_database(self):
        from unittest.mock import patch

        fresh_state = self.root / "never-created-state"
        with patch.dict(os.environ, RUNR_FLEET_STATE_DIR=str(fresh_state)):
            coord = FleetCoordinator(load_fleet(self.path))
            report = coord.setup(apply=False)
        self.assertEqual(report["mode"], "preview")
        self.assertFalse(fresh_state.exists())

        coord_with_store = FleetCoordinator(load_fleet(self.path), self.store)
        report2 = coord_with_store.setup(apply=False)
        self.assertEqual(report2["mode"], "preview")
        self.assertEqual(self.store.read_events(), [])

    def test_timed_out_wake_stops_started_vm_and_clears_ownership(self):
        from runr.config import load_pool
        from runr.fleet.models import StopResult, TransientError

        self.path.write_text(
            json.dumps(
                dict(
                    version=1,
                    members=[
                        dict(
                            self.member,
                            idle_stop_policy="if_started",
                            stop_cmd=["/bin/true"],
                        )
                    ],
                )
            )
        )
        pool = load_pool(self.root / "pools.json", "alex/widget")
        provider = Mock()

        def timed_out_start(member, *, before_start):
            before_start()
            raise TransientError("start_cmd timed out")

        provider.start.side_effect = timed_out_start
        provider.stop.return_value = StopResult(
            member="vm", provider="ssh", was_running=True, state="stopped"
        )
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": provider},
            queue_fn=lambda p: [19],
            authorize_fn=Mock(),
            sleep=lambda s: None,
        )
        coord.drain([pool], max_jobs=1)
        provider.stop.assert_called_once()
        self.assertNotIn("started_by_fleet", self.store.load()["members"].get("vm", {}))

    def test_drain_preview_succeeds_while_another_controller_holds_drain_lock(self):
        from runr.config import load_pool

        pool = load_pool(self.root / "pools.json", "alex/widget")
        coord = FleetCoordinator(
            load_fleet(self.path),
            self.store,
            providers={"ssh": Mock()},
            queue_fn=lambda p: [19],
            authorize_fn=Mock(),
        )
        with self.store.flock("fleet-drain"):
            report = coord.drain([pool], dry_run=True)
        self.assertEqual(report["reason"], "dry_run")
        self.assertEqual(len(report["planned"]), 1)

    def test_leadership_loss_during_close_exits_nonzero_in_cli(self):
        from unittest.mock import patch

        from runr.fleet.cli import _drain_main

        fake_report = {
            "run_id": "abc123",
            "reason": "leadership_lost",
            "dispatched": 1,
            "completed": 1,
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
            patch("runr.fleet.cli.load_fleet", return_value=load_fleet(self.path)),
            patch("runr.fleet.cli._load_pools", return_value=[{"repo": "alex/widget"}]),
            patch.object(FleetCoordinator, "drain", return_value=fake_report),
            self.assertRaises(SystemExit) as ctx,
        ):
            _drain_main(["alex/widget", "--apply"])
        self.assertEqual(ctx.exception.code, 1)

    def test_out_of_order_reconciled_then_finished_counts_conclusion_once(self):
        self.store.emit_event(
            "lease_reconciled",
            provider="ssh",
            member="vm",
            runner_id=77,
            job_conclusion="success",
        )
        self.store.emit_event(
            "job_finished",
            provider="ssh",
            member="vm",
            runner_id=77,
            status="completed",
            job_conclusion="success",
        )
        self.assertEqual(
            self.store.summarize_metrics()["totals"]["conclusions"], {"success": 1}
        )

    def test_boat_token_reads_current_home_not_import_time_home(self):
        from unittest.mock import patch

        from runr.fleet.providers.boat import BoatProvider

        fake_home = self.root / "boat-home"
        cfg = fake_home / ".config/ascii/boat/config.json"
        cfg.parent.mkdir(parents=True)
        cfg.write_text(json.dumps({"token": "boat_home_token_1234"}))
        with patch.dict(
            os.environ,
            {"HOME": str(fake_home), "BOAT_API_KEY": "", "BOAT_TOKEN": ""},
        ):
            self.assertEqual(BoatProvider()._resolve_token(), "boat_home_token_1234")

    def test_unpause_and_reconcile_previews_do_not_create_empty_sqlite_db(self):
        from unittest.mock import patch

        from runr.fleet.cli import _unpause_main

        fresh_state = self.root / "preview-empty-state"
        with patch.dict(
            os.environ,
            RUNR_FLEET_STATE_DIR=str(fresh_state),
            RUNR_FLEET_CONFIG=str(self.path),
        ):
            _unpause_main([])
            self.assertFalse(fresh_state.exists())

            coord = FleetCoordinator(
                load_fleet(self.path),
                providers={"ssh": Mock()},
                queue_fn=lambda p: [19],
                authorize_fn=Mock(),
                list_runners_fn=lambda repo: [],
            )
            report = coord.reconcile(pools=[{"repo": "alex/widget"}], apply=False)
            self.assertEqual(report["mode"], "preview")
            self.assertFalse(fresh_state.exists())

            from runr.config import load_pool

            pool = load_pool(self.root / "pools.json", "alex/widget")
            drain_report = coord.drain([pool], dry_run=True)
            self.assertEqual(drain_report["reason"], "dry_run")
            self.assertFalse(fresh_state.exists())
