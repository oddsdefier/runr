import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from runr import trust
from runr.permanent import install as setup

ROOT = Path(__file__).resolve().parents[1]


class Installer(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name) / "bundle"

    def setup_cli(self, *extra, host="runner-02", repo="alex/widget"):
        return subprocess.run(
            [
                ROOT / "runr",
                "permanent",
                "--host",
                host,
                "--repo",
                repo,
                "--output",
                self.out,
                *extra,
            ],
            text=True,
            capture_output=True,
            check=False,
        )

    def test_setup_output(self):
        result = self.setup_cli(
            "--ip", "100.100.20.30", "--user", "ci", "--browser-repo", "alex/site"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        script = (self.out / "install-worker.sh").read_text()
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        self.assertNotIn("# BUNDLE", script)
        self.assertIn("ci@runner-02 100.100.20.30 alex/widget", script)
        for role in ("general", "db", "browser"):
            config = json.loads(
                subprocess.check_output(
                    [
                        "docker",
                        "compose",
                        "-f",
                        self.out / f"worker/{role}.yaml",
                        "config",
                        "--format",
                        "json",
                    ]
                )
            )
            runner = config["services"]["runner"]
            self.assertNotIn("/var/run/docker.sock", str(config))
            self.assertNotIn("--jitconfig", str(runner["command"]))
            self.assertIn("ACTIONS_RUNNER_INPUT_JITCONFIG", str(runner["command"]))
            self.assertEqual(
                runner["image"],
                "runr-browser:current" if role == "browser" else "runr-general:current",
            )
        self.assertIn("OnCalendar=weekly", script)
        subprocess.run(
            [
                sys.executable,
                "-IB",
                "-c",
                """import importlib.util, pathlib
root = pathlib.Path.cwd()
spec = importlib.util.spec_from_file_location('runner_health', root / 'runner-health.py')
health = importlib.util.module_from_spec(spec)
spec.loader.exec_module(health)
assert health.NAMES['browser']
assert health.endpoint('browser') == 'repos/alex/site/actions/runners'
assert health.endpoint('db') == 'repos/alex/widget/actions/runners'
sspec = importlib.util.spec_from_file_location('runner_supervisor', root / 'runner-supervisor.py')
sup = importlib.util.module_from_spec(sspec)
sspec.loader.exec_module(sup)
check = sup.should_replace()
assert not check({'status': 'offline', 'busy': False})
assert not check({'status': 'offline', 'busy': False})
assert check({'status': 'offline', 'busy': False})
""",
            ],
            cwd=self.out / "controller",
            check=True,
        )

    def test_target(self):
        result = self.setup_cli("--user", "ci")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ci@runner-02", result.stdout)
        self.assertIn("alex/widget", result.stdout)
        for host in ("localhost", "-v", "a;id", "user@host", "runner*"):
            self.assertEqual(self.setup_cli(host=host).returncode, 2, host)
        for repo in ("../other", "team/-x", "team/a/b", "team/foo;id"):
            self.assertEqual(self.setup_cli(repo=repo).returncode, 2, repo)
        self.assertEqual(self.setup_cli("--host", "other").returncode, 2)
        self.assertEqual(self.setup_cli("--apply").returncode, 2)

    def test_safe_rerun(self):
        first = self.setup_cli()
        self.assertEqual(first.returncode, 0, first.stderr)
        marker = self.out / "target"
        stamp = marker.stat().st_mtime_ns
        again = self.setup_cli()
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertIn("unchanged", again.stdout)
        self.assertEqual(marker.stat().st_mtime_ns, stamp)
        self.assertNotEqual(self.setup_cli(repo="team/other").returncode, 0)
        marker.write_text("local edit")
        self.assertNotEqual(self.setup_cli().returncode, 0)
        self.assertEqual(marker.read_text(), "local edit")

    def test_apply_rerun_and_target_identity(self):
        args = [
            "--apply",
            "--trusted-writer",
            "team",
            "--ip",
            "100.100.20.30",
            "--host",
            "runner-02",
            "--repo",
            "team/widget",
        ]
        calls = []
        responses = iter(["installed", "unchanged"])
        peer = {
            "ID": "n1",
            "DNSName": "wrong.example.ts.net.",
            "TailscaleIPs": ["100.100.20.30"],
            "Online": True,
        }

        def command(argv, **kwargs):
            calls.append(argv)
            if argv == ["gh", "api", "repos/team/widget"]:
                return json.dumps(
                    {
                        "full_name": "team/widget",
                        "private": True,
                        "allow_forking": False,
                        "forks_count": 0,
                    }
                )
            if argv[:3] == ["gh", "api", "--paginate"]:
                return "team"
            if argv[:2] == ["tailscale", "status"]:
                return json.dumps({"Peer": {"one": peer}})
            if argv[:2] == ["gh", "api"]:
                return "team/widget"
            if argv[0] == "loginctl":
                return "yes"
            if argv[-1].endswith("runner-health.py"):
                return '{"general":"busy","db":"idle"}'
            if argv[:2] == ["tailscale", "ssh"]:
                self.assertEqual(argv[2], "user@100.100.20.30")
                return next(responses)
            return ""

        with (
            patch.object(setup, "command", command),
            patch("pathlib.Path.home", return_value=self.out),
        ):
            with self.assertRaises(SystemExit):
                setup.main(args)
            self.assertFalse(any("ssh" in c for c in calls))
            peer["DNSName"] = "runner-02.example.ts.net."
            peer["Online"] = False
            with self.assertRaises(SystemExit):
                setup.main(args)
            peer["Online"] = True
            peer["TailscaleIPs"] = ["100.100.20.31"]
            with self.assertRaises(SystemExit):
                setup.main(args)
            self.assertFalse(any("ssh" in c for c in calls))
            peer["TailscaleIPs"] = ["100.100.20.30"]
            setup.main(args)
            self.assertTrue(any("enable" in c for c in calls))
            calls.clear()
            setup.main(args)
            self.assertFalse(
                any(
                    set(c) & {"enable", "restart", "start", "stop", "daemon-reload"}
                    for c in calls
                )
            )
            self.assertTrue(any("is-active" in c for c in calls))
            self.assertTrue(any(c[-1].endswith("runner-health.py") for c in calls))

    def test_fresh_preview_and_target(self):
        args = ("--bootstrap", "ubuntu@203.0.113.8")
        result = self.setup_cli(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ubuntu@203.0.113.8", result.stdout)
        self.assertIn("ciworker@runner-02", result.stdout)
        script = self.out / "bootstrap.sh"
        subprocess.run(["bash", "-n", script], check=True)
        for text in (
            "docker-compose-plugin",
            "tailscale up",
            "nftables",
            "ciworker",
            "visudo",
        ):
            self.assertIn(text, script.read_text())
        self.assertNotIn("tskey-auth-", script.read_text())
        for target in (
            "root@127.0.0.1",
            "root@100.80.0.2",
            "root@1.1.1.1;id",
            "-oProxyCommand=evil",
        ):
            self.assertEqual(self.setup_cli("--bootstrap", target).returncode, 2)
        for opt in ("--ip", "--user"):
            self.assertEqual(self.setup_cli(*args, opt, "other").returncode, 2)

    def test_fresh_install_and_rerun(self):
        self.simulate_install(False)

    def test_browser_install_and_rerun(self):
        self.simulate_install(True)

    def simulate_install(self, browser):
        args = [
            "--apply",
            "--bootstrap",
            "ubuntu@203.0.113.8",
            "--host",
            "runner-02",
            "--repo",
            "team/widget",
        ]
        if browser:
            args.extend(["--browser-repo", "team/site"])
        calls = []
        health = iter(
            [
                '{"general":"idle","db":"busy"}',
                '{"general":"idle","db":"busy","browser":"idle"}',
                '{"general":"idle","db":"busy","browser":"busy"}',
            ]
        )
        peer = {
            "ID": "n1",
            "DNSName": "runner-02.example.ts.net.",
            "TailscaleIPs": ["100.100.20.30"],
            "Online": True,
        }
        peers = {}
        results = iter(["installed", "unchanged"])
        key = self.out.parent / "key"
        key.write_text("tskey-auth-sample")
        key.chmod(0o600)
        args.extend(["--auth-key-file", str(key)])

        def command(argv, **kwargs):
            calls.append(argv)
            if argv[0] == "gh":
                if argv[2] in ("user", "--paginate"):
                    return "team"
                project = argv[2].removeprefix("repos/")
                if len(argv) == 3:
                    return json.dumps(
                        {
                            "full_name": project,
                            "private": True,
                            "forks_count": 0,
                            "owner": {"login": "team", "type": "User"},
                        }
                    )
                return project
            if argv[:2] == ["tailscale", "status"]:
                return json.dumps({"Peer": peers})
            if argv[0] == "loginctl":
                return "yes"
            if argv[-1].endswith("runner-health.py"):
                return next(health) if browser else '{"general":"idle","db":"busy"}'
            if argv[:3] == ["tailscale", "ssh", "ubuntu@100.100.20.30"]:
                if "prepare-ci-worker" in argv[-1]:
                    return "100.100.20.30"
                if "install-ci-worker" in argv[-1]:
                    return next(results)
                return ""
            if argv[0] == "ssh":
                self.assertIn("ubuntu@203.0.113.8", argv)
                self.assertIn("sudo -n", argv[-1])
                if "prepare-ci-worker" in argv[-1]:
                    self.assertNotIn("tskey-auth-sample", str(argv))
                    if not peers:
                        self.assertEqual(kwargs["input"], "tskey-auth-sample\n")
                    else:
                        self.assertNotIn("tskey-auth-sample", kwargs["input"])
                    peers["one"] = peer
                    return "100.100.20.30"
                self.assertIn("install-ci-worker", argv[-1])
                return next(results)
            if argv[:2] == ["tailscale", "ssh"]:
                self.assertEqual(argv[2], "ciworker@100.100.20.30")
            return ""

        with (
            patch("time.sleep"),
            patch.object(setup, "command", command),
            patch("pathlib.Path.home", return_value=self.out),
        ):
            setup.main(args)
            bundle = self.out / ".local/share/runr/runner-02"
            code = (bundle / "controller/runner-supervisor.py").read_text()
            self.assertIn("ciworker@100.100.20.30", code)
            self.assertIn("sudo -n /usr/local/sbin/ci-control", code)
            for item in bundle.rglob("*"):
                if item.is_file():
                    self.assertNotIn("tskey-auth-sample", item.read_text())
            key.unlink()
            calls.clear()
            setup.main(args)
            self.assertFalse(any("enable" in c or "restart" in c for c in calls))
            if browser:
                self.assertIn(
                    [
                        "systemctl",
                        "--user",
                        "is-active",
                        "--quiet",
                        "ci-runner-02-worker@browser.service",
                    ],
                    calls,
                )
            peer["ID"] = "new"
            with self.assertRaises(SystemExit):
                setup.main(args)

    def test_upgrade_and_retire_lifecycle(self):
        peer = {
            "ID": "n1",
            "DNSName": "runner-02.example.ts.net.",
            "TailscaleIPs": ["100.100.20.30"],
            "Online": True,
        }
        calls = []
        deleted = []

        def command(argv, **kwargs):
            calls.append(argv)
            if argv[0] == "gh":
                if "-X" in argv and "DELETE" in argv:
                    deleted.append(argv[-1])
                    return ""
                if argv[2] == "repos/team/widget" and len(argv) == 3:
                    return json.dumps(
                        {
                            "full_name": "team/widget",
                            "private": True,
                            "allow_forking": False,
                            "forks_count": 0,
                            "owner": {"login": "team", "type": "User"},
                        }
                    )
                if "actions/runners?per_page=100" in argv[-1]:
                    return json.dumps(
                        [
                            {
                                "runners": [
                                    {
                                        "id": 77,
                                        "name": "ci-runner-02-general-job-1",
                                        "status": "offline",
                                        "busy": False,
                                        "labels": [],
                                    },
                                    {
                                        "id": 78,
                                        "name": "ci-runner-02-db-job-1",
                                        "status": "online",
                                        "busy": True,
                                        "labels": [],
                                    },
                                ]
                            }
                        ]
                    )
                if argv[2] in ("user", "--paginate"):
                    return "team\nalice" if "collaborators" in str(argv) else "team"
                return "team/widget"
            if argv[:2] == ["tailscale", "status"]:
                return json.dumps({"Peer": {"one": peer}})
            if argv[0] == "loginctl":
                return "yes"
            if argv[-1].endswith("runner-health.py"):
                return '{"general":"idle","db":"idle"}'
            if argv[:2] == ["tailscale", "ssh"]:
                if "upgrade-ci-worker" in argv[-1]:
                    self.assertEqual(argv[2], "ubuntu@100.100.20.30")
                    return "upgraded"
                return "installed"
            return ""

        with (
            patch.object(setup, "command", command),
            patch("pathlib.Path.home", return_value=self.out),
        ):
            setup.main(
                [
                    "--apply",
                    "--host",
                    "runner-02",
                    "--repo",
                    "team/widget",
                    "--user",
                    "ciworker",
                    "--ip",
                    "100.100.20.30",
                    "--trusted-writer",
                    "team",
                    "--trusted-writer",
                    "alice",
                ]
            )
            # Upgrade without --admin must fail on ciworker
            with self.assertRaises(SystemExit):
                setup.main(
                    [
                        "--upgrade",
                        "--apply",
                        "--host",
                        "runner-02",
                        "--repo",
                        "team/widget",
                        "--trusted-writer",
                        "team",
                        "--trusted-writer",
                        "alice",
                    ]
                )
            # Upgrade with --admin succeeds and restarts services
            calls.clear()
            setup.main(
                [
                    "--upgrade",
                    "--apply",
                    "--admin",
                    "ubuntu",
                    "--host",
                    "runner-02",
                    "--repo",
                    "team/widget",
                    "--trusted-writer",
                    "team",
                    "--trusted-writer",
                    "alice",
                ]
            )
            self.assertTrue(any("restart" in c for c in calls))

            # Retire preview does not remove files
            setup.main(["--retire", "--host", "runner-02", "--repo", "team/widget"])
            self.assertTrue((self.out / ".local/share/runr/runner-02").exists())

            # Retire --apply disables services, removes symlinks & dir, deletes offline runners only
            setup.main(
                ["--retire", "--apply", "--host", "runner-02", "--repo", "team/widget"]
            )
            self.assertFalse((self.out / ".local/share/runr/runner-02").exists())
            self.assertEqual(deleted, ["repos/team/widget/actions/runners/77"])

    def test_restricted_worker(self):
        result = self.setup_cli("--bootstrap", "root@203.0.113.8")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("--groups docker", (self.out / "bootstrap.sh").read_text())
        supervisor = (self.out / "controller/runner-supervisor.py").read_text()
        self.assertIn("ci-control", supervisor)
        self.assertIn("tailscale", supervisor)
        self.assertNotIn("docker compose", supervisor)

    def test_writer_policy(self):
        metadata = {
            "full_name": "team/widget",
            "private": True,
            "allow_forking": False,
            "forks_count": 0,
        }

        def read(argv):
            return "maintainer" if "--paginate" in argv else json.dumps(metadata)

        trust.verify("team/widget", ["maintainer"], read)
        with self.assertRaises(ValueError):
            trust.verify("team/widget", ["someone"], read)
        metadata["allow_forking"] = True
        with self.assertRaises(ValueError):
            trust.verify("team/widget", ["maintainer"], read)

    def test_restore_owner(self):
        project = "team/site"
        meta = {
            "full_name": project,
            "private": True,
            "allow_forking": True,
            "forks_count": 0,
            "owner": {"type": "User", "login": "team"},
        }
        members = ["team"]

        def read(args):
            if args[-1] == ".login":
                return "team"
            if "--paginate" in args:
                return "\n".join(members)
            return json.dumps(meta)

        trust.owner_only(project, read)
        members.append("reader")
        with self.assertRaises(ValueError):
            trust.owner_only(project, read)
        members.pop()
        meta["forks_count"] = 1
        with self.assertRaises(ValueError):
            trust.owner_only(project, read)

    def test_hardening_and_python_supervisor_without_node(self):
        result = self.setup_cli(
            "--ip", "100.100.20.30", "--user", "ci", "--browser-repo", "alex/site"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "After=local-fs.target nftables.service",
            (self.out / "worker/ci-guard.service").read_text(),
        )
        self.assertTrue((self.out / "controller/runner-supervisor.py").is_file())
        self.assertTrue((self.out / "controller/runner-health.py").is_file())
        general = (self.out / "worker/general.yaml").read_text()
        db = (self.out / "worker/db.yaml").read_text()
        self.assertIn("pids_limit:", general)
        self.assertIn("memswap_limit:", general)
        self.assertIn("init: true", general)
        self.assertNotIn("group_add:", general)
        self.assertIn("group_add:", db)

    def test_matching_peers_handles_null_peer_map(self):
        with patch.object(setup, "command", return_value='{"Peer": null}'):
            self.assertEqual(setup.matching_peers("runner-02"), [])

    def test_prepare_reuses_verified_controller_dir_guard(self):
        peer = {
            "ID": "n1",
            "DNSName": "runner-02.example.ts.net.",
            "TailscaleIPs": ["100.100.20.30"],
            "Online": True,
        }
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            a = setup.arguments(
                [
                    "--bootstrap",
                    "ubuntu@203.0.113.8",
                    "--host",
                    "runner-02",
                    "--repo",
                    "team/widget",
                ]
            )
            # 1. Symlinked parent (~/.local/share) is refused.
            real_share = home / "real-share"
            real_share.mkdir()
            (home / ".local").mkdir()
            (home / ".local/share").symlink_to(real_share)
            with (
                patch("pathlib.Path.home", return_value=home),
                self.assertRaises(SystemExit),
            ):
                setup.prepare(a, home / ".local/share/runr/runner-02")

            # Replace symlink with real directory for remaining checks.
            (home / ".local/share").unlink()
            base = home / ".local/share/runr/runner-02"
            base.mkdir(parents=True)

            # 2. Symlinked target file inside controller dir is refused.
            real_target = home / "target"
            real_target.write_text("ciworker@runner-02 100.100.20.30 team/widget\n")
            (base / "target").symlink_to(real_target)
            with (
                patch("pathlib.Path.home", return_value=home),
                self.assertRaises(SystemExit),
            ):
                setup.prepare(a, base)

            # 3. Mismatched user is refused.
            (base / "target").unlink()
            (base / "target").write_text("user@runner-02 100.100.20.30 team/widget\n")
            with (
                patch("pathlib.Path.home", return_value=home),
                self.assertRaises(SystemExit),
            ):
                setup.prepare(a, base)

            # 4. Case-insensitive repo match succeeds and sets a.resume_ip.
            (base / "target").write_text(
                "ciworker@runner-02 100.100.20.30 Team/Widget\n"
            )
            with (
                patch("pathlib.Path.home", return_value=home),
                patch.object(
                    setup,
                    "command",
                    side_effect=[
                        json.dumps({"Peer": {"one": peer}}),
                        "100.100.20.30",
                        json.dumps({"Peer": {"one": peer}}),
                    ],
                ),
                patch.object(setup, "stage"),
            ):
                setup.prepare(a, base)
            self.assertEqual(a.resume_ip, "100.100.20.30")
