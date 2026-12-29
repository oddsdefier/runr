import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

from runr import colab as colab_job
from runr import config, github, worker

ROOT = Path(__file__).resolve().parents[1]


class ColabJob(unittest.TestCase):
    def setUp(self):
        env_patch = patch.dict(
            "os.environ", RUNR_CONFIG=str(ROOT / "pools.example.json")
        )
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.pool = config.load_pool(config.config_path(), "site", colab=True)
        self.authorize = Mock()
        self.issue = Mock(return_value="private-registration")
        self.calls = []
        self.balance = "Current balance: 1.20 compute units\nUsage rate: 0.00/hr\nActive assignments: 0"

    def command(self, args, **kwargs):
        self.calls.append(args)
        self.assertNotIn("private-registration", str((args, kwargs)))
        if args[1] == "upload" and args[-1].endswith("job.json"):
            self.ticket = Path(args[-2])
            self.assertEqual(self.ticket.stat().st_mode & 0o777, 0o600)
            self.assertIn("private-registration", self.ticket.read_text())
        return subprocess.CompletedProcess(args, 0, self.balance)

    def test_automatic_handoff(self):
        colab_job.run(
            self.pool,
            lambda pool: 42,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        self.issue.assert_called_once()
        self.assertFalse(self.ticket.exists())
        self.assertEqual(
            [a[1] for a in self.calls],
            ["usage", "new", "upload", "exec", "upload", "exec", "stop"],
        )
        self.assertEqual(len({a[3] for a in self.calls[1:]}), 1)
        self.assertNotIn("--gpu", self.calls[1])

    def test_empty_queue_skips_colab(self):
        colab_job.run(
            self.pool,
            lambda pool: None,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        self.assertFalse(self.calls)
        self.issue.assert_not_called()

    def test_no_paid_balance_blocks_allocation(self):
        for self.balance in ("Current balance: 0.00 compute units", "unknown"):
            with self.assertRaises(ValueError):
                colab_job.run(
                    self.pool,
                    lambda pool: 42,
                    self.issue,
                    self.command,
                    authorize=self.authorize,
                )
        self.assertEqual([a[1] for a in self.calls], ["usage", "usage"])

    def test_lost_demand_releases_gpu_before_registration(self):
        pool = dict(self.pool, gpu=True)
        with self.assertRaises(TimeoutError):
            colab_job.run(
                pool,
                Mock(side_effect=[42, 42, None]),
                self.issue,
                self.command,
                authorize=self.authorize,
            )
        self.issue.assert_not_called()
        self.assertEqual(self.calls[1][-2:], ["--gpu", "G4"])
        self.assertEqual(self.calls[-1][1], "stop")

    def test_upload_failure_removes_ticket_and_stops_session(self):
        def failing(args, **kwargs):
            result = self.command(args, **kwargs)
            if args[-1] == "content/job.json":
                raise subprocess.CalledProcessError(1, args)
            return result

        with self.assertRaises(subprocess.CalledProcessError):
            colab_job.run(
                self.pool,
                lambda pool: 42,
                self.issue,
                failing,
                authorize=self.authorize,
            )
        self.assertFalse(self.ticket.exists())
        self.assertEqual(self.calls[-1][1], "stop")

    def test_remote_code_consumes_registration_before_launch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
            }
            prepared = []
            launched = []

            def launch(directory, registration):
                self.assertFalse((root / "job.json").exists())
                self.assertEqual(prepared, [directory])
                launched.append(registration)

            def simulate(args, **kwargs):
                result = self.command(args, **kwargs)
                if args[1] == "upload":
                    shutil.copyfile(args[-2], root / Path(args[-1]).name)
                if args[1] == "exec":
                    remote = {
                        "probe": lambda: caps,
                        "validate": worker.validate,
                        "prepare": prepared.append,
                        "launch": launch,
                    }
                    code = (
                        kwargs["input"]
                        .replace("/content/", tmp + "/")
                        .replace("/tmp/runner-", tmp + "/runner-")
                    )
                    with patch("runpy.run_path", return_value=remote):
                        exec(code, {})  # noqa: S102 - Exercise the shipped code with fake services.
                return result

            colab_job.run(
                self.pool,
                lambda pool: 42,
                self.issue,
                simulate,
                authorize=self.authorize,
            )
            self.assertEqual(launched, ["private-registration"])

    def test_colab(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(Path, "home", return_value=Path(tmp)),
        ):
            file = Path(tmp) / "job.json"
            with patch.object(github, "dispatch", return_value="FAKE_JIT") as issue:
                colab_job.main(["site", "--manual", "--output", str(file)])
                with self.assertRaises(FileExistsError):
                    colab_job.main(["site", "--manual", "--output", str(file)])
                issue.assert_called_once()
            self.assertEqual(file.stat().st_mode & 0o777, 0o600)
            data = json.loads(file.read_text())
            self.assertEqual(data["jit"], "FAKE_JIT")
            source = data["worker"].encode()
            self.assertEqual(source, (ROOT / "src/runr/worker.py").read_bytes())
            book = json.loads((ROOT / "colab" / "Colab.ipynb").read_text())
            cell = "".join(book["cells"][1]["source"])
            self.assertIn(hashlib.sha256(source).hexdigest(), cell)
            compile(cell, "Colab", "exec")

            module = ModuleType("google.colab")
            module.files = SimpleNamespace(
                upload=lambda: {"job.json": file.read_bytes()}
            )

            def invoke(command, check):
                self.assertEqual(command[2].read_bytes(), source)
                self.assertNotIn("FAKE_JIT", str(command))
                self.assertEqual(command[-1].read_bytes(), file.read_bytes())
                self.assertEqual(command[-1].stat().st_mode & 0o777, 0o600)
                self.assertIn("--disposable", command)
                self.assertTrue(check)

            with (
                patch.dict(sys.modules, {"google.colab": module}),
                patch("subprocess.run", side_effect=invoke) as run,
            ):
                exec(cell, {})  # noqa: S102 - Exercise the shipped code with fake services.
                run.assert_called_once()
                self.assertFalse(run.call_args.args[0][-1].exists())

    def test_manual_colab_strips_dockerfile_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dockerfile = root / "Dockerfile"
            dockerfile.write_text("FROM scratch\n")
            pools_path = root / "pools.json"
            pools_path.write_text(
                json.dumps(
                    {
                        "custom": {
                            "repo": "alex/site",
                            "dockerfile": str(dockerfile),
                        }
                    }
                )
            )
            file = root / "job.json"
            with (
                patch.dict("os.environ", RUNR_CONFIG=str(pools_path)),
                patch.object(Path, "home", return_value=root),
                patch.object(github, "dispatch", return_value="FAKE_JIT"),
            ):
                colab_job.main(["custom", "--manual", "--output", str(file)])
            raw = file.read_text()
            data = json.loads(raw)
            self.assertNotIn("dockerfile", data["pool"])
            self.assertIn("dockerfile_hash", data["pool"])
            self.assertNotIn(str(dockerfile), raw)

    def test_dedicated_queue_and_registration(self):
        pool = config.load_pool(config.config_path(), "site", colab=True)
        job = {
            "id": 8,
            "status": "queued",
            "labels": ["self-hosted", "linux", "x64", "single-job", "site"],
        }

        def api(path):
            if "/jobs?" in path:
                return [{"jobs": [job]}]
            owner = {"login": "alex"}
            return [
                {
                    "workflow_runs": [
                        {
                            "id": 1,
                            "actor": owner,
                            "triggering_actor": owner,
                            "repository": {"private": True},
                            "head_repository": {"full_name": "alex/site"},
                        }
                    ]
                }
            ]

        self.assertIsNone(github.pending(pool, api))
        job["labels"] = ["colab-site"]
        self.assertIsNone(
            github.pending(config.load_pool(ROOT / "pools.example.json", "site"), api)
        )
        self.assertEqual(github.pending(pool, api), 8)

        def gh(args, **kwargs):
            if "generate-jitconfig" in args[2]:
                request = json.loads(kwargs["input"])
                self.assertEqual(request["labels"], ["colab-site"])
                self.assertIn("colab-site", request["name"])
                return json.dumps(
                    {"runner": {"id": 45}, "encoded_jit_config": "opaque"}
                )
            if args[2] == "user" or "--paginate" in args:
                return "alex"
            return json.dumps(
                {
                    "full_name": pool["repo"],
                    "private": True,
                    "forks_count": 0,
                    "owner": {"login": "alex", "type": "User"},
                }
            )

        self.assertEqual(
            github.dispatch(pool, lambda target: github.pending(target, api), gh),
            "opaque",
        )

    def test_adc_auth_flag_forwarded_to_every_colab_command(self):
        calls = []

        def fake(args, **kwargs):
            calls.append(args)
            return subprocess.CompletedProcess(args, 0, self.balance)

        colab_job.run(
            self.pool,
            lambda pool: 42,
            self.issue,
            fake,
            auth="adc",
            authorize=self.authorize,
        )
        self.assertEqual(
            [a[:3] for a in calls],
            [
                ["colab", "--auth=adc", cmd]
                for cmd in ("usage", "new", "upload", "exec", "upload", "exec", "stop")
            ],
        )

    def test_untrusted_repository_cannot_allocate_a_runtime(self):
        def deny(repo):
            self.assertEqual(repo, "alex/site")
            raise ValueError("Unexpected collaborator")

        with self.assertRaisesRegex(ValueError, "Unexpected collaborator"):
            colab_job.run(
                self.pool, lambda pool: 42, self.issue, self.command, authorize=deny
            )
        self.assertFalse(self.calls)
        self.issue.assert_not_called()

    def test_integer_balance_and_custom_gpu_type(self):
        self.balance = "Current balance: 200 compute units\nUsage rate: 0.00/hr"
        pool = dict(self.pool, gpu=True)
        colab_job.run(
            pool,
            lambda p: 42,
            self.issue,
            self.command,
            authorize=self.authorize,
            gpu="T4",
        )
        self.assertEqual(self.calls[1][-2:], ["--gpu", "T4"])

    def test_new_failure_preserves_original_error_and_skips_stop(self):
        def failing(args, **kwargs):
            self.calls.append(args)
            if args[-1] == "usage":
                return subprocess.CompletedProcess(args, 0, self.balance)
            raise subprocess.CalledProcessError(1, args, stderr="quota exhausted")

        with self.assertRaises(subprocess.CalledProcessError) as ctx:
            colab_job.run(
                self.pool,
                lambda p: 42,
                self.issue,
                failing,
                auth="adc",
                authorize=self.authorize,
            )
        self.assertEqual(ctx.exception.stderr, "quota exhausted")
        self.assertEqual([a[2] for a in self.calls], ["usage", "new"])

    def test_adc_error_reports_subcommand_not_auth_flag(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            (home / "python3").symlink_to(sys.executable)
            gh = home / "gh"
            gh.write_text(
                """#!/bin/sh
case "$*" in
  *status=queued*) printf '%s\n' '[{"workflow_runs":[{"id":1,"actor":{"login":"alex"},"triggering_actor":{"login":"alex"},"repository":{"private":true},"head_repository":{"full_name":"alex/site"}}]}]' ;;
  *status=in_progress*) printf '%s\n' '[{"workflow_runs":[]}]' ;;
  *jobs*) printf '%s\n' '[{"jobs":[{"id":8,"status":"queued","labels":["colab-site"]}]}]' ;;
  *user*) printf '%s\n' 'alex' ;;
  *collaborators*) printf '%s\n' 'alex' ;;
  *) printf '%s\n' '{"full_name":"alex/site","private":true,"forks_count":0,"owner":{"login":"alex","type":"User"}}' ;;
esac
"""
            )
            gh.chmod(0o700)
            colab = home / "colab"
            colab.write_text(
                """#!/bin/sh
if [ "$2" = "usage" ]; then
  echo "Current balance: 10.00 compute units"
  exit 0
fi
echo "backend unavailable" >&2
exit 1
"""
            )
            colab.chmod(0o700)
            result = subprocess.run(
                [ROOT / "colab/colab-runner", "alex/site", "--auth", "adc"],
                cwd=home,
                env={"PATH": str(home), "HOME": str(home)},
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Colab stopped (new)", result.stderr)
        self.assertIn("backend unavailable", result.stderr)
