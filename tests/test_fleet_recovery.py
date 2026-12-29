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
