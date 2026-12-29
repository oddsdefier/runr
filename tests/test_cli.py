import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Commands(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        (self.home / "python3").symlink_to(sys.executable)
        self.config = self.home / "pools.json"

    def cli(self, *args, executable="runr"):
        return subprocess.run(
            [ROOT / executable, *args],
            cwd=self.home,
            check=False,
            env={
                "PATH": str(self.home),
                "HOME": str(self.home),
                "RUNR_CONFIG": str(self.config),
            },
            capture_output=True,
            text=True,
        )

    def test_setup_accepts_a_repository_without_config(self):
        result = self.cli("setup", "build-host", "--pool", "Alex/My-App")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("runr-general:", result.stdout)
        self.assertIn("Alex/My-App", result.stdout)
        self.assertIn(
            'runs-on: [self-hosted, linux, x64, single-job, "my-app"]', result.stdout
        )
        self.assertFalse(self.config.exists())

    def test_workflow_prints_valid_labels_for_yaml_scalars(self):
        result = self.cli("workflow", "alex/123")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.startswith("name: "))
        self.assertIn("on: workflow_dispatch", result.stdout)
        self.assertIn("permissions: {}", result.stdout)
        self.assertIn(
            '    runs-on: [self-hosted, linux, x64, single-job, "123"]', result.stdout
        )
        self.assertIn("run: uname -sm", result.stdout)
        self.assertFalse(self.config.exists())

    def test_colab_workflow_uses_only_its_dedicated_label(self):
        result = self.cli("Alex/My-App", "--workflow", executable="colab/colab-runner")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("    runs-on: colab-my-app\n", result.stdout)
        self.assertNotIn("self-hosted", result.stdout)
        self.assertFalse(self.config.exists())

    def test_empty_queue_shows_exact_repository_and_selector(self):
        gh = self.home / "gh"
        gh.write_text("""#!/bin/sh
printf '%s\\n' '[{"workflow_runs":[]}]'
""")
        gh.chmod(0o700)
        for executable, command, label in (
            (
                "runr",
                ["remote", "Alex/My-App", "build-host", "--setup"],
                'runs-on: [self-hosted, linux, x64, single-job, "my-app"]',
            ),
            ("colab/colab-runner", ["Alex/My-App"], "runs-on: colab-my-app"),
        ):
            result = self.cli(*command, executable=executable)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("No matching queued job", result.stdout)
            self.assertIn("Alex/My-App", result.stdout)
            self.assertIn(label, result.stdout)

    def test_named_pool_only_needs_overrides_and_rejects_typos(self):
        self.config.write_text('{"web":{"repo":"alex/shop.ui","image":"browser"}}')
        result = self.cli("setup", "build-host", "--pool", "web")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("runr-browser:", result.stdout)
        self.assertIn('single-job, "web"]', result.stdout)
        self.config.write_text('{"web":{"repo":"alex/shop.ui","imge":"browser"}}')
        result = self.cli("workflow", "web")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("imge", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_direct_repository_preserves_dots_and_explains_reserved_labels(self):
        result = self.cli("workflow", "alex/Shop.UI")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('single-job, "shop.ui"]', result.stdout)
        for repo in ("alex/colab-web", "alex/LINUX", "alex/" + "x" * 33):
            rejected = self.cli("workflow", repo)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("pools.json", rejected.stderr)
            self.assertEqual(rejected.stdout, "")

    def test_permanent_preview_prints_role_selectors_without_node(self):
        result = self.cli(
            "permanent",
            "--host",
            "build-01",
            "--repo",
            "Alex/My-App",
            "--browser-repo",
            "Alex/Site",
            "--bootstrap",
            "root@203.0.113.8",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        for label in ("my-app", "my-app-db", "site"):
            self.assertIn(
                f'runs-on: [self-hosted, linux, x64, single-job, "{label}"]',
                result.stdout,
            )
        self.assertIn("blocks public SSH", result.stdout)
        self.assertIn("Offline preview", result.stdout)

    def test_missing_github_cli_names_the_dependency(self):
        for executable, args in (
            ("runr", ["remote", "alex/widget", "build-host"]),
            ("colab/colab-runner", ["alex/widget"]),
        ):
            result = self.cli(*args, executable=executable)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("gh", result.stderr)
            self.assertNotIn("Traceback", result.stderr)

    def test_version_and_doctor_commands(self):
        version = self.cli("--version")
        self.assertEqual(version.returncode, 0, version.stderr)
        self.assertRegex(version.stdout.strip(), r"^runr \d+\.\d+\.\d+$")

        doctor = self.cli("doctor")
        self.assertEqual(doctor.returncode, 0, doctor.stderr)
        self.assertIn("python3", doctor.stdout)
        self.assertIn("gh", doctor.stdout)

    def test_status_and_cleanup_cli(self):
        gh = self.home / "gh"
        gh.write_text(
            """#!/bin/sh
case "$*" in
  *actions/runners?per_page=100*)
    printf '%s\n' '[{"runners":[{"id":11,"name":"runr-app-abc","status":"offline","busy":false,"labels":[{"name":"self-hosted"}]}]}]'
    ;;
  *)
    printf '%s\n' '[{"workflow_runs":[]}]'
    ;;
esac
"""
        )
        gh.chmod(0o700)
        status = self.cli("status", "alex/app")
        self.assertEqual(status.returncode, 0, status.stderr)
        self.assertIn("runr-app-abc", status.stdout)
        self.assertIn("Queued job: none", status.stdout)

        cleanup = self.cli("cleanup", "alex/app")
        self.assertEqual(cleanup.returncode, 0, cleanup.stderr)
        self.assertIn("runr-app-abc", cleanup.stdout)
        self.assertIn("Preview only", cleanup.stdout)

    def test_fleet_cli_preview_init_and_setup_without_creating_state_db(self):
        help_res = self.cli("fleet", "--help")
        self.assertEqual(help_res.returncode, 0, help_res.stderr)
        self.assertIn("runr fleet setup", help_res.stdout)

        init_res = self.cli("fleet", "init", "--repo", "alex/widget")
        self.assertEqual(init_res.returncode, 0, init_res.stderr)
        self.assertIn("Preview only", init_res.stderr)
        fleet_cfg = self.home / ".config/runr/fleet.json"
        self.assertFalse(fleet_cfg.exists())

        fleet_cfg.parent.mkdir(parents=True, exist_ok=True)
        fleet_cfg.write_text(
            '{"version":1,"members":[{"name":"vm","provider":"ssh","target":"build","pools":["alex/widget"]}]}'
        )
        setup_res = self.cli("fleet", "setup")
        self.assertEqual(setup_res.returncode, 0, setup_res.stderr)
        self.assertIn("Offline preview", setup_res.stdout)
        self.assertFalse((self.home / ".local/state/runr/fleet/fleet.db").exists())
