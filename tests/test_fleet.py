import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPO = "alex/widget"


class FleetCommands(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.path = self.home / "fleet.json"
        self.state = self.home / "state"
        self.state.mkdir()
        self.log = self.home / "calls"
        self.log.touch()
        self.config = {
            "version": 1,
            "defaults": {"poll_interval_seconds": 1},
            "members": [
                {"name": "vm", "provider": "ssh", "target": "build", "pools": [REPO]}
            ],
        }
        self.tool(
            "gh",
            """
if 'DELETE' in args:
    print('{}')
elif 'generate-jitconfig' in cmd:
    print(json.dumps(dict(encoded_jit_config="private-ticket",runner={"id":123})))
elif 'actions/runners' in cmd:
    print('[{"runners":[{"id":88,"name":"runr-widget-other","status":"offline","busy":false}]}]')
elif 'actions/jobs/' in cmd:
    print(json.dumps(dict(runner_id=123,status='completed',conclusion='failure')))
elif 'jobs?' in cmd:
    labels = ['self-hosted','linux','x64','single-job','widget']
    print(json.dumps([{'jobs':[dict(id=i,labels=labels,status='queued') for i in range(int(os.getenv('JOBS',0)))]}]))
elif 'actions/runs?' in cmd:
    actor = dict(login='alex')
    run = dict(id=1,actor=actor,triggering_actor=actor,repository=dict(private=True),head_repository=dict(full_name='alex/widget'))
    print(json.dumps([dict(workflow_runs=[run] if 'status=queued' in cmd else [])]))
elif 'collaborators' in cmd or 'user' in args:
    print("alex")
else:
    print('{"full_name":"alex/widget","private":true,"forks_count":0,"owner":{"type":"User","login":"alex"}}')
""",
        )

    def tool(self, name, body):
        script = self.home / name
        script.write_text(
            f"""#!{sys.executable}
import sys, json, os
args = sys.argv[1:]
cmd = ' '.join(args)
with open('calls','a') as f:
    print('{name}',cmd.splitlines()[0],file=f)
"""
            + body
        )
        script.chmod(0o700)

    def cli(self, *args, **env):
        self.path.write_text(json.dumps(self.config))
        return subprocess.run(
            [sys.executable, "-B", ROOT / "runr", "fleet", *args],
            cwd=self.home,
            env=dict(
                HOME=str(self.home),
                PATH=str(self.home),
                RUNR_FLEET_CONFIG=str(self.path),
                RUNR_FLEET_STATE_DIR=str(self.state),
                **env,
            ),
            capture_output=True,
            text=True,
            timeout=12,
        )

    def test_mutating_commands_default_to_preview(self):
        from runr.fleet.state import FleetStore

        store = FleetStore(self.state)
        with self.subTest(command="unpause"):
            store.set_paused(True, "maintenance")
            self.assertEqual(self.cli("unpause").returncode, 0)
            self.assertTrue(store.is_paused()[0])
            self.assertEqual(self.cli("unpause", "--apply").returncode, 0)
            self.assertFalse(store.is_paused()[0])
        with self.subTest(command="backup"):
            backup = self.home / "backup.db"
            self.assertEqual(self.cli("backup", backup).returncode, 0)
            self.assertFalse(backup.exists())
            self.assertEqual(self.cli("backup", backup, "--apply").returncode, 0)
            self.assertTrue(backup.exists())
        with self.subTest(command="drain"):
            result = self.cli("drain", REPO, "--json", JOBS="1")
            self.assertTrue(json.loads(result.stdout)["dry_run"])
            self.assertNotIn("ssh ", self.log.read_text())
            self.assertFalse(store.read_events())

    def test_empty_drain_does_not_touch_other_registrations(self):
        result = self.cli("drain", REPO, "--apply", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["reason"], "empty_queue")
        self.assertNotIn("DELETE", self.log.read_text())

    def test_ssh_only_init_does_not_plan_a_paid_boat(self):
        result = self.cli("init", "--repo", REPO, "--ssh", "build")
        members = json.loads(result.stdout)["members"]
        self.assertEqual(
            [m["provider"] for m in members if m["mode"] == "orchestrated"], ["ssh"]
        )
        self.assertEqual(members[0]["pools"], [REPO])

    def test_drain_json_separates_worker_output_and_registration(self):
        self.tool(
            "ssh",
            """
if 'python3 -IB' in cmd:
    payload = json.load(sys.stdin)
    if 'ticket' in payload:
        assert payload['ticket']['jit'] == 'private-ticket'
        assert payload['ticket']['container_name'].startswith('runr-')
        print('worker logs')
    else:
        print('{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":true}')
""",
        )
        result = self.cli(
            "drain", REPO, "--apply", "--max-jobs", "1", "--json", JOBS="1"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["completed"], 1)
        from runr.fleet.state import FleetStore

        self.assertEqual(
            FleetStore(self.state).summarize_metrics()["totals"]["conclusions"],
            {"failure": 1},
        )
        self.assertNotIn(
            "private-ticket",
            json.dumps(FleetStore(self.state).read_events())
            + result.stdout
            + result.stderr
            + self.log.read_text(),
        )
        self.assertFalse((self.state / "events.jsonl").exists())
        self.assertFalse((self.state / "state.json").exists())

    def test_concurrent_previews_reserve_budget_before_starting(self):
        member = self.config["members"][0]
        member["hourly_usd"] = 1
        self.config["members"].append(dict(member, name="second", target="build2"))
        result = self.cli(
            "drain", REPO, "--dry-run", "--json", "--max-usd", "1", JOBS="2"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)["planned"]), 1)
        self.assertNotIn("ssh ", self.log.read_text())

    def test_reconcile_preserves_lease_when_github_cannot_confirm_idle(self):
        self.tool("gh", "sys.exit(1)")
        lease = dict(
            lease_id="abcdef123456",
            pid=-1,
            expires_at=0,
            member="vm",
            provider="ssh",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        from runr.fleet.state import FleetStore

        store = FleetStore(self.state)
        store.upsert_lease(lease)
        result = self.cli("reconcile", "--apply")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(lease["lease_id"], store.load()["leases"])
        self.assertNotIn("ssh ", self.log.read_text())

    def test_failed_ssh_job_reports_failure_and_removes_own_container(self):
        self.tool(
            "ssh",
            """
if 'python3 -IB' in cmd:
    if 'ticket' in json.load(sys.stdin):
        sys.exit(255)
    print('{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":true}')
""",
        )
        result = self.cli(
            "drain", REPO, "--apply", "--max-jobs", "1", "--json", JOBS="1"
        )
        self.assertEqual(json.loads(result.stdout)["transport_lost"], 1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "label=runr.managed=1 --filter name=^/runr-", self.log.read_text()
        )
        self.assertNotIn("DELETE", self.log.read_text())

    def test_disabled_boat_does_not_provision_or_create_resources(self):
        self.config["providers"] = {"boat": {"enabled": False}}
        self.config["members"].append(
            dict(name="paid", provider="boat", sandbox_id="bx_test1234", pools=[REPO])
        )
        result = self.cli("setup", "--pool", REPO)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("paid", result.stdout)
        self.assertIn("build", result.stdout)

    def test_reject_unsafe_fleet_settings(self):
        for props in (
            dict(hourly_usd=float("nan")),
            dict(max_concurrency=2),
            dict(provider="boat", target=None),
        ):
            with self.subTest(props=props):
                self.config["members"] = [
                    dict(name="vm", provider="ssh", target="build", pools=[REPO])
                    | props
                ]
                if not self.config["members"][0]["target"]:
                    del self.config["members"][0]["target"]
                self.assertNotEqual(self.cli("doctor").returncode, 0)

    def test_emergency_stop_preserves_lease_if_container_removal_fails(self):
        self.tool("ssh", "sys.exit(255)")
        lease = dict(
            lease_id="abcdef123456",
            pid=-1,
            expires_at=0,
            member="vm",
            target="build",
            provider="ssh",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        from runr.fleet.state import FleetStore

        store = FleetStore(self.state)
        store.upsert_lease(lease)
        result = self.cli("stop", "--all", "--pause", "--apply")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(lease["lease_id"], store.load()["leases"])
        self.assertNotEqual(self.cli("drain", REPO).returncode, 0)

    def test_boat_resumes_refreshes_pins_and_confirms_shutdown(self):
        from unittest.mock import patch

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.providers.boat import BoatProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        sid = "bx_test1234"
        self.config["members"] = [
            dict(name="paid", provider="boat", sandbox_id=sid, pools=[REPO])
        ]
        self.path.write_text(json.dumps(self.config))
        fleet = load_fleet(self.path)
        legacy = self.home / ".ssh/boat" / f"{sid}.conf"
        legacy.parent.mkdir(parents=True)
        legacy.write_text("Host existing")
        key = "ssh-ed25519 " + "A" * 44
        (self.home / ".ssh/id_ed25519.pub").write_text(key)
        state = "archived"
        actions = []

        def command(args, **options):
            nonlocal state
            if args[0] == "boat":
                action = next(
                    a for a in args if a in ("info", "limits", "resume", "stop")
                )
                actions.append(action)
                if action == "resume":
                    self.assertEqual(args[-2:], ["--ttl", "3600"])
                    state = "running"
                if action == "stop":
                    state = "archived"
                out = json.dumps(dict(state=state, health="ok", canStart=True))
            else:
                conf = Path(args[args.index("-F") + 1])
                self.assertIn("StrictHostKeyChecking yes", conf.read_text())
                self.assertEqual(
                    conf.with_suffix(".known_hosts").read_text(), f"{sid} {key}\n"
                )
                out = (
                    "prepared"
                    if "python3 -IB" not in args[-1]
                    else '{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":true}'
                )
            return subprocess.CompletedProcess(args, 0, out, "")

        def post(url, body, token, **options):
            self.assertEqual(body, dict(key=key))
            actions.append("refresh")
            return dict(hostKey=key, sshEndpoint="build.example:2222")

        with patch.dict(
            os.environ,
            HOME=str(self.home),
            RUNR_FLEET_STATE_DIR=str(self.state),
            BOAT_API_KEY="test",
        ):
            provider = BoatProvider(command=command, http_post=post)
            coord = FleetCoordinator(
                fleet, FleetStore(self.state), providers={"boat": provider}
            )
            report = coord.setup(
                pools=[load_pool(self.home / "pools.json", REPO)], apply=True
            )
        self.assertFalse(report["errors"], report)
        self.assertEqual(legacy.read_text(), "Host existing")
        self.assertEqual(
            actions, ["info", "limits", "resume", "refresh", "info", "stop", "info"]
        )
        self.assertFalse(coord.store.orphaned_started_vms())

    def test_native_queues_only_use_github_and_never_start_workers(self):
        self.config["members"] = [
            dict(name=p, provider=p, repos=[REPO]) for p in ("boat-native", "github")
        ]
        self.tool(
            "gh",
            """
if 'jobs?' in cmd:
    print(json.dumps([{'jobs':[dict(id=1,labels=['boat'],status='queued'),dict(id=2,labels=['ubuntu-latest'],status='in_progress')]}]))
else:
    print('[{"workflow_runs":[{"id":1}]}]')
""",
        )
        result = self.cli("status", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        boat, github = json.loads(result.stdout)["native"]
        self.assertEqual((boat["queued_count"], github["running_count"]), (1, 1))
        self.assertNotEqual(self.cli("stop", "boat-native", "--apply").returncode, 0)
        self.assertNotIn("generate-jitconfig", self.log.read_text())

    def test_two_workers_run_in_parallel_with_provider_limit(self):
        from threading import Barrier
        from time import sleep

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["members"] = [
            dict(self.config["members"][0], name=f"vm{i}", target=f"build{i}")
            for i in range(3)
        ]
        self.config["providers"] = {"ssh": dict(max_concurrency=2)}
        self.path.write_text(json.dumps(self.config))
        barrier = Barrier(2, timeout=3)
        waiting = [11, 12, 13]
        calls = []

        def dispatch(pool, expected_job, on_registered, **kwargs):
            on_registered(100 + expected_job)
            waiting.remove(expected_job)
            return str(expected_job)

        def command(args, **options):
            if "python3 -IB" in args[-1]:
                ticket = json.loads(options["input"]).get("ticket")
                if ticket:
                    calls.append(ticket["jit"])
                    if ticket["jit"] != "13":
                        barrier.wait()
            return subprocess.CompletedProcess(
                args,
                0,
                '{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":true}',
                "",
            )

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            providers={"ssh": SshProvider(command=command)},
            queue_fn=lambda p: waiting.copy(),
            authorize_fn=lambda r: None,
            dispatch_fn=dispatch,
            list_runners_fn=lambda r: [],
            sleep=lambda _: sleep(0.01),
        )
        pool = load_pool(self.home / "pools.json", REPO)
        self.assertEqual(len(coord.drain([pool], dry_run=True)["planned"]), 2)
        report = coord.drain([pool])
        self.assertEqual(report["completed"], 3, report)
        self.assertCountEqual(calls, ["11", "12", "13"])
        self.assertEqual(coord.store.summarize_metrics()["totals"]["completed"], 3)
        self.assertFalse(coord.store.load()["leases"])

    def test_timeout_stops_only_the_leased_container_even_during_github_outage(self):
        from runr.fleet.config import load_fleet
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        calls = []

        def command(args, **options):
            calls.append(args[-1])
            return subprocess.CompletedProcess(args, 0, "", "")

        def unavailable(repo):
            raise OSError("GitHub unavailable")

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            providers={"ssh": SshProvider(command=command)},
            list_runners_fn=unavailable,
        )
        lease = dict(
            lease_id="abcdef123456",
            member="vm",
            target="build",
            provider="ssh",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        coord.store.upsert_lease(lease)
        with self.assertRaisesRegex(OSError, "GitHub unavailable"):
            coord.release(lease, timeout=True)
        self.assertTrue(any("name=^/runr-abcdef123456$" in cmd for cmd in calls))
        self.assertIn(lease["lease_id"], coord.store.load()["leases"])

    def test_interrupted_wake_leaves_a_recovery_record(self):
        from runr.fleet.config import load_fleet
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["members"][0].update(start_cmd=["power-on"], stop_cmd=["power-off"])
        self.path.write_text(json.dumps(self.config))

        def command(args, **options):
            if args[0] == "power-on":
                raise subprocess.TimeoutExpired(args, 180)
            raise subprocess.CalledProcessError(255, args)

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            providers={"ssh": SshProvider(command=command)},
        )
        report = coord.setup(apply=True)
        self.assertTrue(report["errors"])
        self.assertTrue(coord.store.load()["members"]["vm"]["started_by_fleet"])

    def test_watch_survives_temporary_github_timeout(self):
        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        now = [0]
        samples = []

        def queue(pool):
            samples.append(now[0])
            if len(samples) == 1:
                raise subprocess.TimeoutExpired(["gh"], 20)
            return []

        def sleep(seconds):
            now[0] += seconds

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            queue_fn=queue,
            authorize_fn=lambda repo: None,
            clock=lambda: now[0],
            sleep=sleep,
        )
        report = coord.drain(
            [load_pool(self.home / "pools.json", REPO)], watch=True, max_minutes=0.05
        )
        self.assertEqual(report["reason"], "max_minutes_reached")
        self.assertEqual(samples, [0, 1, 2])
        self.assertFalse(report["errors"])

    def test_rate_limited_boat_does_not_prevent_ssh_work(self):
        self.config["members"].insert(
            0,
            dict(
                name="paid",
                provider="boat",
                priority=1,
                sandbox_id="bx_test1234",
                pools=[REPO],
            ),
        )
        self.tool(
            "boat",
            """
if 'info' in args:
    print('{"state":"stopped","health":"ok"}')
elif 'limits' in args:
    print('{"starts":{"minute":{"remaining":0}}}')
else:
    sys.exit(1)
""",
        )
        self.tool(
            "ssh",
            """
if 'python3 -IB' in cmd:
    print('{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":true}')
""",
        )
        result = self.cli(
            "drain", REPO, "--apply", "--max-jobs", "2", "--json", JOBS="2"
        )
        self.assertNotEqual(result.returncode, 0)
        report = json.loads(result.stdout)
        self.assertEqual((report["completed"], report["failed"]), (1, 1), report)
        self.assertNotIn("resume", self.log.read_text())
        self.assertEqual(self.log.read_text().count(" limits"), 1)
        metrics = json.loads(self.cli("metrics", "--json").stdout)
        self.assertEqual(metrics["providers"]["boat"]["rate_limits"], 1)

    def test_empty_metrics_do_not_show_invalid_durations(self):
        result = self.cli("metrics")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("None", result.stdout)

    def test_setup_rejects_unmatched_pools_before_contacting_hosts(self):
        result = self.cli("setup", "--pool", "alex/different", "--apply")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("No matching", result.stderr)
        self.assertEqual(self.log.read_text(), "")

    def test_emergency_stop_stops_provider_during_github_outage_and_reconciles_after(
        self,
    ):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle, HealthReport, StopResult
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["members"] = [
            dict(name="paid", provider="boat", sandbox_id="bx_test1234", pools=[REPO])
        ]
        self.path.write_text(json.dumps(self.config))
        store = FleetStore(self.state)
        store.record_vm_started("paid", "boat", "run1", target="bx_test1234", pid=-1)
        lease = dict(
            lease_id="abcdef123456",
            pid=-1,
            expires_at=0,
            member="paid",
            target="bx_test1234",
            provider="boat",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        store.upsert_lease(lease)

        prov = Mock()
        prov.health.return_value = HealthReport(
            member="paid", provider="boat", healthy=True, state="running"
        )
        prov.refresh_access.return_value = AccessHandle(ssh_target="bx_test1234")
        prov.cancel_job.return_value = True
        prov.stop.return_value = StopResult(
            member="paid",
            provider="boat",
            was_running=True,
            state="stopped",
            detail="Stopped",
        )

        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"boat": prov},
            list_runners_fn=Mock(side_effect=OSError("GitHub unavailable")),
            delete_runner_fn=Mock(return_value=True),
        )
        report = coord.emergency_stop(apply=True, pause=True)
        prov.cancel_job.assert_called_once()
        prov.stop.assert_called_once()
        self.assertEqual(len(report["stopped"]), 1)
        self.assertTrue(report["errors"])
        self.assertFalse(store.orphaned_started_vms())
        saved = store.load()["leases"][lease["lease_id"]]
        self.assertTrue(saved.get("container_removed"))

        # Once GitHub recovers, reconcile clears the lease even while Boat is stopped.
        prov.health.return_value = HealthReport(
            member="paid", provider="boat", healthy=True, state="stopped"
        )
        prov.refresh_access.reset_mock()
        deleted = []
        coord2 = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"boat": prov},
            list_runners_fn=lambda repo: [
                dict(id=42, name="runr-widget-abc", status="offline", busy=False)
            ],
            delete_runner_fn=lambda repo, rid: deleted.append((repo, rid)) or True,
        )
        rec = coord2.reconcile(apply=True)
        self.assertFalse(rec["errors"], rec)
        self.assertEqual(deleted, [(REPO, 42)])
        self.assertFalse(store.load()["leases"])
        prov.refresh_access.assert_not_called()

    def test_emergency_stop_stops_provider_even_when_container_cancel_fails(self):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import StopResult, TransientError
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["members"][0]["stop_cmd"] = ["power-off"]
        self.path.write_text(json.dumps(self.config))
        store = FleetStore(self.state)
        store.record_vm_started("vm", "ssh", "run1", target="build", pid=-1)
        lease = dict(
            lease_id="abcdef123456",
            pid=-1,
            expires_at=0,
            member="vm",
            target="build",
            provider="ssh",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        store.upsert_lease(lease)

        prov = Mock()
        prov.refresh_access.side_effect = TransientError("SSH unreachable")
        prov.stop.return_value = StopResult(
            member="vm",
            provider="ssh",
            was_running=True,
            state="stopped",
            forced=True,
            detail="Stopped",
        )
        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": prov},
            list_runners_fn=lambda repo: [
                dict(id=42, name="runr-widget-abc", status="offline", busy=False)
            ],
            delete_runner_fn=Mock(return_value=True),
        )
        report = coord.emergency_stop(apply=True, force=True)
        prov.stop.assert_called_once()
        self.assertEqual(len(report["stopped"]), 1)
        self.assertTrue(report["errors"])
        self.assertIn(lease["lease_id"], store.load()["leases"])
        self.assertFalse(
            store.load()["leases"][lease["lease_id"]].get("container_removed")
        )
        self.assertFalse(store.orphaned_started_vms())

    def test_emergency_stop_preserves_mismatched_identity_records(self):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import StopResult
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["members"][0]["target"] = "new-build"
        self.path.write_text(json.dumps(self.config))
        store = FleetStore(self.state)
        store.record_vm_started("vm", "ssh", "run1", target="old-build", pid=-1)
        lease = dict(
            lease_id="abcdef123456",
            pid=-1,
            expires_at=0,
            member="vm",
            target="old-build",
            provider="ssh",
            repo=REPO,
            runner_id=42,
            container_name="runr-abcdef123456",
        )
        store.upsert_lease(lease)

        prov = Mock()
        prov.stop.return_value = StopResult(
            member="vm", provider="ssh", was_running=False, state="always_on"
        )
        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": prov},
            list_runners_fn=Mock(return_value=[]),
            delete_runner_fn=Mock(return_value=True),
        )
        report = coord.emergency_stop(apply=True)
        self.assertTrue(report["errors"])
        prov.cancel_job.assert_not_called()
        prov.stop.assert_not_called()
        self.assertIn(lease["lease_id"], store.load()["leases"])
        self.assertTrue(store.orphaned_started_vms())

    def test_ssh_auth_failure_never_calls_start_cmd_or_claims_ownership(self):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.models import AuthError, PermanentError
        from runr.fleet.providers.ssh import SshProvider

        self.config["members"][0].update(start_cmd=["power-on"], stop_cmd=["power-off"])
        self.path.write_text(json.dumps(self.config))
        member = load_fleet(self.path).members[0]

        for stderr, exc_type in (
            ("user@build: Permission denied (publickey).", AuthError),
            ("Host key verification failed.", AuthError),
            ("Bad configuration option: bogus", PermanentError),
        ):
            with self.subTest(stderr=stderr):
                called = []
                before = Mock()

                def command(args, _called=called, _stderr=stderr, **options):
                    _called.append(args[0])
                    raise subprocess.CalledProcessError(255, args, stderr=_stderr)

                prov = SshProvider(command=command)
                with self.assertRaises(exc_type):
                    prov.start(member, before_start=before)
                before.assert_not_called()
                self.assertEqual(called, ["ssh"])

    def test_ssh_status_cmd_and_start_cmd_report_real_power_ownership(self):
        from unittest.mock import Mock

        from runr.fleet.config import load_fleet
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        # status_cmd reporting running prevents calling start_cmd and claiming ownership
        self.config["members"][0].update(
            status_cmd=["power-status"],
            start_cmd=["power-on"],
            stop_cmd=["power-off"],
        )
        self.path.write_text(json.dumps(self.config))
        member = load_fleet(self.path).members[0]
        calls = []

        def cmd_running(args, **options):
            calls.append(args[0])
            if args[0] == "power-status":
                return subprocess.CompletedProcess(args, 0, '{"state":"running"}\n', "")
            raise AssertionError(f"unexpected call: {args}")

        before = Mock()
        res = SshProvider(command=cmd_running).start(member, before_start=before)
        self.assertFalse(res.started_by_us)
        self.assertEqual(res.state, "running")
        before.assert_not_called()
        self.assertEqual(calls, ["power-status"])

        # status_cmd reporting stopped reports clean stopped state in health()
        health = SshProvider(
            command=lambda args, **kw: subprocess.CompletedProcess(
                args, 0, "stopped\n", ""
            )
        ).health(member)
        self.assertEqual(health.state, "stopped")
        self.assertTrue(health.healthy)

        # start_cmd reporting changed=false does not claim ownership and clears started_by_fleet
        del self.config["members"][0]["status_cmd"]
        self.path.write_text(json.dumps(self.config))
        fleet = load_fleet(self.path)
        member = fleet.members[0]

        def cmd_unchanged(args, **options):
            if args[0] == "ssh":
                raise subprocess.CalledProcessError(
                    255, args, stderr="Connection refused"
                )
            return subprocess.CompletedProcess(
                args, 0, '{"state":"running","changed":false}\n', ""
            )

        store = FleetStore(self.state)
        coord = FleetCoordinator(
            fleet, store, providers={"ssh": SshProvider(command=cmd_unchanged)}
        )
        res = coord.wake(member, "run1")
        self.assertFalse(res.started_by_us)
        self.assertFalse(store.load()["members"].get("vm", {}).get("started_by_fleet"))

    def test_registration_intent_failure_aborts_before_calling_github(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle, HealthReport, StartResult
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)
        prov = Mock()
        prov.start.return_value = StartResult(
            member="vm", provider="ssh", state="running", started_by_us=False
        )
        prov.refresh_access.return_value = AccessHandle(ssh_target="build")
        prov.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        store = FleetStore(self.state)
        store.upsert_lease = Mock(side_effect=OSError("disk full"))
        dispatch = Mock(return_value="ticket")

        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": prov},
            queue_fn=lambda p: [1],
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            delete_runner_fn=Mock(return_value=True),
        )
        report = coord.drain([pool], max_jobs=1)
        dispatch.assert_not_called()
        prov.execute_job.assert_not_called()
        self.assertTrue(report["errors"])

    def test_lease_persist_failure_after_registration_deletes_or_retains_intent(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle, HealthReport, StartResult
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)

        for delete_ok in (True, False):
            with self.subTest(delete_ok=delete_ok):
                state_dir = self.home / f"state-persist-{delete_ok}"
                store = FleetStore(state_dir)
                real_upsert = store.upsert_lease
                calls = [0]

                def flaky_upsert(lease, _calls=calls, _real=real_upsert, **options):
                    _calls[0] += 1
                    if _calls[0] == 1:
                        return _real(lease, **options)
                    raise OSError("disk full on runner_id save")

                store.upsert_lease = flaky_upsert
                prov = Mock()
                prov.start.return_value = StartResult(
                    member="vm", provider="ssh", state="running", started_by_us=False
                )
                prov.refresh_access.return_value = AccessHandle(ssh_target="build")
                prov.health.return_value = HealthReport(
                    member="vm", provider="ssh", healthy=True, state="running"
                )
                seen_names = []

                def dispatch(
                    pool, expected_job, on_registered, _seen=seen_names, **kwargs
                ):
                    _seen.append(kwargs.get("runner_name"))
                    on_registered(101)
                    return "ticket"

                deleted = []
                coord = FleetCoordinator(
                    load_fleet(self.path),
                    store,
                    providers={"ssh": prov},
                    queue_fn=lambda p: [1],
                    dispatch_fn=dispatch,
                    authorize_fn=Mock(),
                    list_runners_fn=Mock(side_effect=OSError("GitHub busy")),
                    delete_runner_fn=lambda repo, rid, _del=deleted, _ok=delete_ok: (
                        _del.append((repo, rid)) or _ok
                    ),
                )
                report = coord.drain([pool], max_jobs=1)
                self.assertEqual(deleted, [(REPO, 101)])
                prov.execute_job.assert_not_called()
                self.assertTrue(report["errors"])
                self.assertTrue(seen_names[0] and seen_names[0].startswith("runr-"))
                if not delete_ok:
                    leases = list(store.load()["leases"].values())
                    self.assertEqual(len(leases), 1)
                    self.assertEqual(leases[0]["runner_name"], seen_names[0])

    def test_reconcile_recovers_incomplete_registration_by_runner_name(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle, HealthReport, StartResult
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)
        store = FleetStore(self.state)
        prov = Mock()
        prov.start.return_value = StartResult(
            member="vm", provider="ssh", state="running", started_by_us=False
        )
        prov.refresh_access.return_value = AccessHandle(ssh_target="build")
        prov.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        seen_name = []

        def timed_out_dispatch(pool, expected_job, on_registered, **kwargs):
            seen_name.append(kwargs.get("runner_name"))
            raise subprocess.TimeoutExpired(["gh"], 25)

        coord = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": prov},
            queue_fn=lambda p: [1],
            dispatch_fn=timed_out_dispatch,
            authorize_fn=Mock(),
            list_runners_fn=Mock(side_effect=OSError("GitHub outage")),
            delete_runner_fn=Mock(return_value=True),
        )
        coord.drain([pool], max_jobs=1)
        leases = list(store.load()["leases"].values())
        self.assertEqual(len(leases), 1)
        self.assertEqual(leases[0]["runner_name"], seen_name[0])
        self.assertIsNone(leases[0]["runner_id"])
        self.assertFalse(leases[0]["container_started"])

        # Mark lease expired/dead and reconcile once GitHub is back.
        leases[0]["pid"] = -1
        store.upsert_lease(leases[0])
        prov.refresh_access.reset_mock()
        deleted = []
        coord2 = FleetCoordinator(
            load_fleet(self.path),
            store,
            providers={"ssh": prov},
            list_runners_fn=lambda repo: [
                dict(id=202, name=seen_name[0], status="offline", busy=False)
            ],
            delete_runner_fn=lambda repo, rid: deleted.append((repo, rid)) or True,
        )
        rec = coord2.reconcile(apply=True)
        self.assertFalse(rec["errors"], rec)
        self.assertEqual(deleted, [(REPO, 202)])
        self.assertFalse(store.load()["leases"])
        prov.refresh_access.assert_not_called()

    def test_boat_rotates_before_dispatch_when_remaining_lifetime_is_too_short(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import (
            AccessHandle,
            HealthReport,
            JobOutcome,
            JobStatus,
            StartResult,
            StopResult,
        )
        from runr.fleet.providers.boat import BoatProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.config["storage"] = {"backend": "sqlite", "leader_ttl_seconds": 7200}
        self.config["members"] = [
            dict(
                name="paid",
                provider="boat",
                sandbox_id="bx_test1234",
                pools=[REPO],
                ttl_seconds=3600,
            )
        ]
        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)
        now = [0.0]
        queue = [1, 2]
        events = []
        timeouts = []

        class FakeBoat(BoatProvider):
            def start(self, member, *, before_start):
                before_start()
                events.append(("start", now[0]))
                return StartResult(
                    member=member.name,
                    provider=self.name,
                    state="running",
                    started_by_us=True,
                )

            def refresh_access(self, member):
                return AccessHandle(ssh_target="bx_test1234")

            def health(self, member, access=None, pools=()):
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=True,
                    state="running",
                )

            def execute_job(
                self, member, access, pool, jit, *, container_name, timeout
            ):
                timeouts.append(timeout)
                events.append(("exec", jit, timeout))
                if jit == "1":
                    now[0] += 3480.0  # 58 minutes elapsed; only 120s left
                return JobOutcome(status=JobStatus.COMPLETED, exit_code=0)

            def stop(self, member, *, force=False):
                events.append(("stop", now[0]))
                return StopResult(
                    member=member.name,
                    provider=self.name,
                    was_running=True,
                    state="stopped",
                )

        def dispatch(pool, expected_job, on_registered, **kwargs):
            events.append(("dispatch", expected_job, now[0]))
            on_registered(100 + expected_job)
            queue.remove(expected_job)
            return str(expected_job)

        prov = FakeBoat(clock=lambda: now[0])
        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state, clock=lambda: now[0]),
            providers={"boat": prov},
            queue_fn=lambda p: queue.copy(),
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            clock=lambda: now[0],
            sleep=lambda s: None,
        )
        report = coord.drain([pool], max_jobs=2)
        self.assertEqual(report["completed"], 2, report)
        self.assertEqual(len(timeouts), 2)
        self.assertGreaterEqual(timeouts[1], 3500)
        # Rotation must stop and restart BEFORE dispatching job 2.
        stop_idx = next(i for i, e in enumerate(events) if e[0] == "stop")
        dispatch2_idx = next(
            i for i, e in enumerate(events) if e[:2] == ("dispatch", 2)
        )
        self.assertLess(stop_idx, dispatch2_idx, events)
        self.assertEqual(sum(1 for e in events if e[0] == "start"), 2, events)

    def test_boat_reuses_warm_within_budget_and_refuses_expiring_unowned(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import (
            AccessHandle,
            HealthReport,
            JobOutcome,
            JobStatus,
            StartResult,
            StopResult,
        )
        from runr.fleet.providers.boat import BoatProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        # Subtest 1: warm reuse when max_job_seconds=1800 and 3000s remain
        self.config["storage"] = {"backend": "sqlite", "leader_ttl_seconds": 3600}
        self.config["members"] = [
            dict(
                name="paid",
                provider="boat",
                sandbox_id="bx_test1234",
                pools=[REPO],
                ttl_seconds=3600,
                max_job_seconds=1800,
            )
        ]
        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)
        now = [0.0]
        queue = [1, 2]
        starts = []
        stops = []
        timeouts = []

        class WarmBoat(BoatProvider):
            def start(self, member, *, before_start):
                before_start()
                starts.append(now[0])
                return StartResult(
                    member=member.name,
                    provider=self.name,
                    state="running",
                    started_by_us=True,
                )

            def refresh_access(self, member):
                return AccessHandle(ssh_target="bx_test1234")

            def health(self, member, access=None, pools=()):
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=True,
                    state="running",
                )

            def execute_job(
                self, member, access, pool, jit, *, container_name, timeout
            ):
                timeouts.append(timeout)
                now[0] += 600.0  # 10 min job; 3000s remain >= 1860s required
                return JobOutcome(status=JobStatus.COMPLETED, exit_code=0)

            def stop(self, member, *, force=False):
                stops.append(now[0])
                return StopResult(
                    member=member.name,
                    provider=self.name,
                    was_running=True,
                    state="stopped",
                )

        def dispatch(pool, expected_job, on_registered, **kwargs):
            on_registered(200 + expected_job)
            queue.remove(expected_job)
            return str(expected_job)

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.home / "state-warm", clock=lambda: now[0]),
            providers={"boat": WarmBoat(clock=lambda: now[0])},
            queue_fn=lambda p: queue.copy(),
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            clock=lambda: now[0],
            sleep=lambda s: None,
        )
        report = coord.drain([pool], max_jobs=2)
        self.assertEqual(report["completed"], 2, report)
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(stops), 1)
        self.assertEqual(timeouts, [1800, 1800])

        # Subtest 2: already-running unowned sandbox with only 90s remaining is refused before registration
        dispatch_unowned = Mock(return_value="never")
        stops_unowned = []

        class ExpiringUnownedBoat(BoatProvider):
            def start(self, member, *, before_start):
                return StartResult(
                    member=member.name,
                    provider=self.name,
                    state="running",
                    started_by_us=False,
                    expires_at=now[0] + 90.0,
                )

            def refresh_access(self, member):
                return AccessHandle(ssh_target="bx_test1234")

            def health(self, member, access=None, pools=()):
                return HealthReport(
                    member=member.name,
                    provider=self.name,
                    healthy=True,
                    state="running",
                )

            def stop(self, member, *, force=False):
                stops_unowned.append(member.name)
                return StopResult(
                    member=member.name,
                    provider=self.name,
                    was_running=True,
                    state="stopped",
                )

        coord2 = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.home / "state-unowned", clock=lambda: now[0]),
            providers={"boat": ExpiringUnownedBoat(clock=lambda: now[0])},
            queue_fn=lambda p: [99],
            dispatch_fn=dispatch_unowned,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            clock=lambda: now[0],
            sleep=lambda s: None,
        )
        report2 = coord2.drain([pool], max_jobs=1)
        dispatch_unowned.assert_not_called()
        self.assertEqual(stops_unowned, [])
        self.assertTrue(report2["errors"])
        self.assertIn("lifetime", " ".join(report2["errors"]).lower())

    def test_watch_survives_github_cli_server_errors_and_recovers(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import (
            AccessHandle,
            HealthReport,
            JobOutcome,
            JobStatus,
            StartResult,
        )
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        other = "alex/other"
        self.config["members"][0]["pools"] = [REPO, other]
        self.path.write_text(json.dumps(self.config))
        p1 = load_pool(self.home / "pools.json", REPO)
        p2 = load_pool(self.home / "pools.json", other)
        now = [0.0]
        p1_calls = []
        p2_calls = []
        job_done = [False]

        def queue(pool):
            if pool["repo"] == other:
                p2_calls.append(now[0])
                return []
            p1_calls.append(now[0])
            if len(p1_calls) <= 4:
                raise subprocess.CalledProcessError(
                    1, ["gh", "api"], stderr="gh: Bad Gateway (HTTP 502)"
                )
            return [] if job_done[0] else [7]

        prov = Mock()
        prov.start.return_value = StartResult(
            member="vm", provider="ssh", state="running", started_by_us=False
        )
        prov.refresh_access.return_value = AccessHandle(ssh_target="build")
        prov.health.return_value = HealthReport(
            member="vm", provider="ssh", healthy=True, state="running"
        )
        prov.execute_job.return_value = JobOutcome(
            status=JobStatus.COMPLETED, exit_code=0
        )

        def dispatch(pool, expected_job, on_registered, **kwargs):
            on_registered(700)
            job_done[0] = True
            return "ticket"

        def sleep(seconds):
            now[0] += seconds

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state, clock=lambda: now[0]),
            providers={"ssh": prov},
            queue_fn=queue,
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
            clock=lambda: now[0],
            sleep=sleep,
        )
        report = coord.drain([p1, p2], watch=True, max_jobs=1, max_minutes=1.0)
        self.assertEqual(report["completed"], 1, report)
        # Pool 1 retried with backoff across 4 consecutive 502s and recovered on call 5.
        self.assertGreaterEqual(len(p1_calls), 5)
        self.assertGreater(p1_calls[3] - p1_calls[2], p1_calls[1] - p1_calls[0])
        # Pool 2 kept polling unaffected while Pool 1 was backed off.
        self.assertGreater(len(p2_calls), len(p1_calls))

    def test_watch_respects_github_rate_limit_retry_after_and_drops_auth_errors(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        other = "alex/other"
        self.config["members"][0]["pools"] = [REPO, other]
        self.path.write_text(json.dumps(self.config))
        p1 = load_pool(self.home / "pools.json", REPO)
        p2 = load_pool(self.home / "pools.json", other)

        # Subtest 1: HTTP 429 with Retry-After: 5 backs off only the rate-limited pool
        now = [0.0]
        p1_times = []
        p2_times = []

        def rate_limited_queue(pool):
            if pool["repo"] == other:
                p2_times.append(now[0])
                return []
            p1_times.append(now[0])
            if len(p1_times) == 1:
                raise subprocess.CalledProcessError(
                    1,
                    ["gh", "api"],
                    stderr="gh: API rate limit exceeded (HTTP 429) Retry-After: 5",
                )
            return []

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.home / "state-rl"),
            queue_fn=rate_limited_queue,
            authorize_fn=Mock(),
            clock=lambda: now[0],
            sleep=lambda s: now.__setitem__(0, now[0] + s),
        )
        report = coord.drain([p1, p2], watch=True, max_minutes=0.12)
        self.assertEqual(report["reason"], "max_minutes_reached")
        self.assertGreaterEqual(len(p1_times), 2)
        self.assertGreaterEqual(p1_times[1] - p1_times[0], 5.0)
        self.assertGreater(len(p2_times), len(p1_times))

        # Subtest 2: HTTP 401 and HTTP 404 drop the failing pool immediately
        for stderr in (
            "gh: Bad credentials (HTTP 401)",
            "gh: Not Found (HTTP 404)",
        ):
            with self.subTest(stderr=stderr):
                now2 = [0.0]
                calls = [0]

                def fatal_queue(pool, _calls=calls, _stderr=stderr):
                    _calls[0] += 1
                    raise subprocess.CalledProcessError(
                        1, ["gh", "api"], stderr=_stderr
                    )

                coord2 = FleetCoordinator(
                    load_fleet(self.path),
                    FleetStore(
                        self.home / f"state-fatal-{calls[0]}-{abs(hash(stderr))}"
                    ),
                    queue_fn=fatal_queue,
                    authorize_fn=Mock(),
                    clock=lambda _n=now2: _n[0],
                    sleep=lambda s, _n=now2: _n.__setitem__(0, _n[0] + s),
                )
                rep = coord2.drain([p1], watch=True, max_minutes=0.2)
                self.assertEqual(rep["reason"], "queue_unavailable")
                self.assertEqual(calls[0], 1)
                self.assertTrue(rep["errors"])

    def test_fleet_rejects_host_without_active_ci_guard_before_registration(self):
        from unittest.mock import Mock

        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        self.path.write_text(json.dumps(self.config))
        pool = load_pool(self.home / "pools.json", REPO)
        dispatch = Mock(return_value="never")
        probe_calls = [0]

        def command(args, **options):
            if "python3 -IB" in args[-1]:
                probe_calls[0] += 1
                return subprocess.CompletedProcess(
                    args,
                    0,
                    '{"cpu":4,"ram_gib":6,"disk_gib":42,"arch":"x86_64","docker":true,"ci_guard":false}',
                    "",
                )
            return subprocess.CompletedProcess(args, 0, "", "")

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            providers={"ssh": SshProvider(command=command)},
            queue_fn=lambda p: [1],
            dispatch_fn=dispatch,
            authorize_fn=Mock(),
            list_runners_fn=lambda repo: [],
        )
        report = coord.drain([pool], max_jobs=1)
        dispatch.assert_not_called()
        self.assertEqual(probe_calls[0], 1)
        self.assertTrue(report["errors"])
        self.assertIn("ci_guard", " ".join(report["errors"]).lower())

    def test_worker_enforces_local_timeout_and_removes_container(self):
        from runr import ssh, worker

        pool = {
            "repo": REPO,
            "label": "widget",
            "image": "general",
            "arch": "x64",
            "gpu": False,
            "cpu": 2,
            "ram_gib": 4,
            "disk_gib": 10,
        }
        sent = []

        def fake_cmd(args, **kwargs):
            sent.append(json.loads(kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, "", "")

        ssh.send_worker(
            ["ssh", "build"],
            [pool],
            fake_cmd,
            jit="private-ticket",
            container_name="runr-abcdef123456",
            timeout=123,
        )
        self.assertEqual(sent[0]["ticket"]["timeout_seconds"], 123)

        docker_calls = []

        def fake_docker(cmd, **kwargs):
            docker_calls.append((cmd, kwargs))
            if cmd[:2] == ["docker", "run"]:
                raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout"))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        caps = {
            "cpu": 4,
            "ram_gib": 8,
            "disk_gib": 30,
            "gpu": False,
            "docker": True,
            "arch": "x86_64",
        }
        with self.assertRaises(subprocess.TimeoutExpired):
            worker.join(json.dumps(sent[0]["ticket"]), caps, "docker", run=fake_docker)
        run_call = next(c for c in docker_calls if c[0][:2] == ["docker", "run"])
        self.assertEqual(run_call[1].get("timeout"), 123)
        self.assertTrue(
            any(
                c[0] == ["docker", "rm", "-f", "runr-abcdef123456"]
                for c in docker_calls
            ),
            docker_calls,
        )

    def test_shared_repo_snapshot_and_adaptive_idle_polling(self):
        from unittest.mock import Mock

        from runr import github
        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        pools_path = self.home / "pools.json"
        pools_path.write_text(
            json.dumps(
                {
                    "web": {"repo": REPO, "image": "general"},
                    "ui": {"repo": REPO, "image": "browser"},
                }
            )
        )
        p_web = load_pool(pools_path, "web")
        p_ui = load_pool(pools_path, "ui")

        api_calls = []

        def fake_read(path):
            api_calls.append(path)
            if "/jobs?" in path:
                return [
                    {
                        "jobs": [
                            {
                                "id": 10,
                                "status": "queued",
                                "labels": [
                                    "self-hosted",
                                    "linux",
                                    "x64",
                                    "single-job",
                                    "web",
                                ],
                            },
                            {
                                "id": 11,
                                "status": "queued",
                                "labels": [
                                    "self-hosted",
                                    "linux",
                                    "x64",
                                    "single-job",
                                    "ui",
                                ],
                            },
                        ]
                    }
                ]
            actor = {"login": "alex"}
            run = {
                "id": 1,
                "actor": actor,
                "triggering_actor": actor,
                "repository": {"private": True},
                "head_repository": {"full_name": REPO},
            }
            return [{"workflow_runs": [run] if "status=queued" in path else []}]

        snap = github.queued_jobs_by_pool([p_web, p_ui], read=fake_read)
        self.assertEqual(snap, {"web": [10], "ui": [11]})
        # One queued query + one in_progress query + one jobs query for BOTH pools combined.
        self.assertEqual(len(api_calls), 3, api_calls)

        # Adaptive idle polling widens delay up to max_poll_interval_seconds
        self.config["defaults"] = {
            "poll_interval_seconds": 1,
            "max_poll_interval_seconds": 8,
        }
        self.path.write_text(json.dumps(self.config))
        now = [0.0]
        poll_times = []

        def empty_queue(pool):
            poll_times.append(now[0])
            return []

        coord = FleetCoordinator(
            load_fleet(self.path),
            FleetStore(self.state),
            queue_fn=empty_queue,
            authorize_fn=Mock(),
            clock=lambda: now[0],
            sleep=lambda s: now.__setitem__(0, now[0] + s),
        )
        coord.drain([p_web], watch=True, max_minutes=0.4)
        gaps = [
            round(poll_times[i + 1] - poll_times[i], 2)
            for i in range(len(poll_times) - 1)
        ]
        self.assertEqual(gaps[:5], [1.0, 2.0, 4.0, 8.0, 8.0], gaps)

    def test_worker_ci_guard_probe_checks_required_chains_and_blocks(self):
        from unittest.mock import patch

        from runr import worker

        valid_nft = (ROOT / "src/runr/assets/guard.nft").read_text()
        with patch.object(worker.subprocess, "check_output", return_value=valid_nft):
            self.assertTrue(worker._ci_guard_active())
        with patch.object(
            worker.subprocess, "check_output", return_value="table inet ci_guard {}\n"
        ):
            self.assertFalse(worker._ci_guard_active())
        with patch.object(
            worker.subprocess,
            "check_output",
            side_effect=subprocess.CalledProcessError(1, ["nft"]),
        ):
            self.assertFalse(worker._ci_guard_active())

    def test_worker_ci_guard_probe_accepts_equivalent_inet_table_and_rejects_weak_rules(
        self,
    ):
        from unittest.mock import patch

        from runr import worker

        equivalent_nft = """table inet bridge_guard {
	chain input {
		type filter hook input priority filter - 10; policy drop;
		iifname "lo" accept
		ct state established,related accept
		counter packets 0 bytes 0 drop
	}

	chain forward {
		type filter hook forward priority filter - 10; policy accept;
		iifname "docker0" jump container_egress
		iifname "br-*" jump container_egress
		oifname "docker0" ct state new counter packets 0 bytes 0 drop
		oifname "br-*" ct state new counter packets 0 bytes 0 drop
	}

	chain container_egress {
		oifname "tailscale0" counter packets 0 bytes 0 drop
		ip daddr { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 169.254.0.0/16, 172.16.0.0/12, 192.0.0.0/24, 192.168.0.0/16, 198.18.0.0/15, 224.0.0.0/4, 240.0.0.0/4 } counter packets 0 bytes 0 drop
		ip6 daddr { ::/128, ::1, ::ffff:0.0.0.0/96, 64:ff9b::/96, 64:ff9b:1::/48, 100::/64, fc00::/7, fe80::/10, fec0::/10, ff00::/8 } counter packets 0 bytes 0 drop
	}
}
"""

        def fake_nft(cmd, **kwargs):
            tail = cmd[-4:]
            if tail == ["list", "table", "inet", "ci_guard"]:
                raise subprocess.CalledProcessError(1, cmd)
            if cmd[-2:] == ["list", "tables"]:
                return "table ip filter\ntable inet bridge_guard\n"
            if tail == ["list", "table", "inet", "bridge_guard"]:
                return equivalent_nft
            raise AssertionError(f"unexpected nft command: {cmd}")

        with patch.object(worker.subprocess, "check_output", side_effect=fake_nft):
            self.assertTrue(worker._ci_guard_active())

        # Weak ruleset: input accepts docker0 despite drop policy.
        weak_input = equivalent_nft.replace(
            'iifname "lo" accept',
            'iifname "lo" accept\n\t\tiifname "docker0" accept',
        )
        # Weak ruleset: missing metadata CIDR 169.254.0.0/16.
        weak_egress = equivalent_nft.replace("169.254.0.0/16, ", "")
        # Weak ruleset: missing inbound forward block on br-*.
        weak_forward = equivalent_nft.replace(
            'oifname "br-*" ct state new counter packets 0 bytes 0 drop', ""
        )
        # Weak ruleset: egress rule accepts instead of dropping.
        weak_verdict = equivalent_nft.replace(
            "240.0.0.0/4 } counter packets 0 bytes 0 drop",
            "240.0.0.0/4 } counter packets 0 bytes 0 accept",
        )
        for label, bad_rules in (
            ("weak_input", weak_input),
            ("weak_egress", weak_egress),
            ("weak_forward", weak_forward),
            ("weak_verdict", weak_verdict),
        ):
            with self.subTest(case=label):
                with patch.object(
                    worker.subprocess,
                    "check_output",
                    side_effect=lambda cmd, r=bad_rules, **kw: (
                        "table inet bridge_guard\n"
                        if cmd[-2:] == ["list", "tables"]
                        else (
                            r
                            if cmd[-1] == "bridge_guard"
                            else (_ for _ in ()).throw(
                                subprocess.CalledProcessError(1, cmd)
                            )
                        )
                    ),
                ):
                    self.assertFalse(worker._ci_guard_active())

    def test_ssh_member_work_dir_validation_and_propagation(self):
        from runr.config import load_pool
        from runr.fleet.config import load_fleet
        from runr.fleet.models import PermanentError
        from runr.fleet.providers.ssh import SshProvider

        cfg = json.loads(json.dumps(self.config))
        cfg["members"][0]["work_dir"] = "/mnt/ci-work/"
        self.path.write_text(json.dumps(cfg))
        fleet = load_fleet(self.path)
        member = fleet.members[0]
        self.assertEqual(member.settings["work_dir"], "/mnt/ci-work")

        # Reject unsafe work_dir values in fleet.json.
        for bad in ("relative/dir", "/tmp", "/etc/ci-work", "/mnt/a:b", "/mnt/../x"):
            with self.subTest(bad=bad):
                bad_cfg = json.loads(json.dumps(self.config))
                bad_cfg["members"][0]["work_dir"] = bad
                self.path.write_text(json.dumps(bad_cfg))
                with self.assertRaises(PermanentError):
                    load_fleet(self.path)

        # Verify health() and execute_job() forward work_dir to remote worker payload.
        payloads = []

        def fake_cmd(args, **kwargs):
            if "python3 -IB -c" in " ".join(args):
                payloads.append(json.loads(kwargs["input"]))
                return subprocess.CompletedProcess(
                    args,
                    0,
                    stdout='{"cpu":4,"ram_gib":8,"disk_gib":12,"arch":"x86_64","docker":true,"gpu":false,"ci_guard":true}\n',
                    stderr="",
                )
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        prov = SshProvider(command=fake_cmd)
        access = prov.refresh_access(member)
        pool = load_pool(self.home / "pools.json", REPO)
        report = prov.health(member, access=access, pools=[pool])
        self.assertTrue(report.healthy, report.error)
        outcome = prov.execute_job(
            member,
            access,
            pool,
            "FAKE_JIT",
            container_name="runr-abcdef012345",
            timeout=60,
        )
        self.assertEqual(outcome.status.value, "completed")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0].get("work_dir"), "/mnt/ci-work")
        self.assertEqual(payloads[1].get("work_dir"), "/mnt/ci-work")
        self.assertEqual(payloads[1]["ticket"].get("work_dir"), "/mnt/ci-work")

    def test_list_managed_containers_and_reconcile_ignore_other_fleet_members(self):
        from runr.fleet.config import load_fleet
        from runr.fleet.models import AccessHandle
        from runr.fleet.provider import list_managed_containers
        from runr.fleet.providers.ssh import SshProvider
        from runr.fleet.scheduler import FleetCoordinator
        from runr.fleet.state import FleetStore

        docker_ps_out = (
            "runr-111111111111|vm|widget|alex/widget\n"
            "runr-222222222222|other-member|other-pool\n"
            "runr-333333333333||other-pool\n"
            "runr-444444444444||\n"
        )
        killed = []

        def fake_cmd(args, **kwargs):
            joined = " ".join(args)
            if "docker ps --filter label=runr.managed=1" in joined:
                return subprocess.CompletedProcess(
                    args, 0, stdout=docker_ps_out, stderr=""
                )
            if "docker rm -f" in joined:
                killed.append(joined)
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
            if "python3 -IB -c" in joined:
                return subprocess.CompletedProcess(
                    args,
                    0,
                    stdout='{"cpu":4,"ram_gib":8,"disk_gib":42,"arch":"x86_64","docker":true,"gpu":false,"ci_guard":true}\n',
                    stderr="",
                )
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        access = AccessHandle(ssh_target="build-vm")
        scoped = list_managed_containers(
            access, member_name="vm", pools=("widget",), command=fake_cmd
        )
        self.assertEqual(scoped, ("runr-111111111111", "runr-444444444444"))

        # Reconcile --inventory --apply must never kill other-member/other-pool containers.
        self.path.write_text(json.dumps(self.config))
        fleet = load_fleet(self.path)
        prov = SshProvider(command=fake_cmd)
        coord = FleetCoordinator(
            fleet,
            FleetStore(self.state),
            providers={"ssh": prov},
            list_runners_fn=lambda repo: [],
        )
        report = coord.reconcile(pools=[], check_inventory=True, apply=True)
        stray_names = sorted(
            item["container_name"] for item in report["stray_containers"]
        )
        self.assertEqual(stray_names, ["runr-111111111111", "runr-444444444444"])
        self.assertFalse(any("runr-222222222222" in cmd for cmd in killed))
        self.assertFalse(any("runr-333333333333" in cmd for cmd in killed))

    def test_timeout_grace_exit_124_signal_transport_lost_and_cancel_work_dir_cleanup(
        self,
    ):
        from runr.config import load_pool
        from runr.fleet.models import AccessHandle, JobStatus
        from runr.fleet.provider import execute_ssh_docker_job, kill_managed_container

        access = AccessHandle(ssh_target="build-vm")
        pool = load_pool(self.home / "pools.json", REPO)
        seen_timeouts = []

        def fake_exit_124(args, **kwargs):
            seen_timeouts.append(kwargs.get("timeout"))
            payload = json.loads(kwargs["input"])
            self.assertEqual(payload["ticket"]["timeout_seconds"], 35)
            raise subprocess.CalledProcessError(124, args, stderr="timed out")

        outcome_timeout = execute_ssh_docker_job(
            access,
            pool,
            "FAKE_JIT",
            container_name="runr-abcdef012345",
            timeout=35,
            command=fake_exit_124,
        )
        self.assertEqual(outcome_timeout.status, JobStatus.TIMEOUT)
        self.assertEqual(seen_timeouts, [125])

        def fake_sigkill(args, **kwargs):
            raise subprocess.CalledProcessError(-9, args, stderr="")

        outcome_sig = execute_ssh_docker_job(
            access,
            pool,
            "FAKE_JIT",
            container_name="runr-abcdef012345",
            timeout=35,
            command=fake_sigkill,
        )
        self.assertEqual(outcome_sig.status, JobStatus.TRANSPORT_LOST)

        cancel_cmds = []

        def fake_cancel(args, **kwargs):
            cancel_cmds.append(args[-1])
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        self.assertTrue(
            kill_managed_container(
                access,
                "runr-abcdef012345",
                work_dir="/mnt/ci-work",
                command=fake_cancel,
            )
        )
        self.assertEqual(len(cancel_cmds), 1)
        self.assertIn("/mnt/ci-work/runr-abcdef012345-", cancel_cmds[0])
        self.assertIn("docker rm -f", cancel_cmds[0])
