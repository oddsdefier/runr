import io
import json
import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from runr import config, github, ssh, worker

ROOT = Path(__file__).resolve().parents[1]


class Remote(unittest.TestCase):
    def setUp(self):
        self.pool = config.load_pool(ROOT / "pools.example.json", "site")
        self.authorize = Mock()
        self.issue = Mock(return_value="private-ticket")
        self.caps = {
            "arch": "x86_64",
            "cpu": 4,
            "ram_gib": 8,
            "disk_gib": 30,
            "docker": True,
            "gpu": False,
        }
        self.calls = []

    def command(self, args, **kwargs):
        self.calls.append((args, kwargs["input"]))
        return subprocess.CompletedProcess(args, 0, json.dumps(self.caps))

    def test_ssh_handoff(self):
        ssh.run(
            self.pool,
            "build",
            lambda p: 42,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        self.authorize.assert_called_once_with("alex/site")
        self.issue.assert_called_once()
        self.assertEqual(len(self.calls), 2)
        for args, _ in self.calls:
            self.assertIn("build", args)
            self.assertIn("StrictHostKeyChecking=yes", args)
            self.assertIn("-T", args)
            self.assertNotIn("private-ticket", str(args))
        self.assertNotIn("private-ticket", self.calls[0][1])
        self.assertIn("private-ticket", self.calls[1][1])

    def test_setup_and_run_prepares_once_before_sending_registration(self):
        def fake_ssh(args, **kwargs):
            if not self.calls:
                self.calls.append((args, kwargs["input"]))
                return subprocess.CompletedProcess(args, 0, "prepared\n")
            return self.command(args, **kwargs)

        ssh.run(
            self.pool,
            "build",
            lambda p: 42,
            self.issue,
            fake_ssh,
            prepare=True,
            authorize=self.authorize,
        )
        install, probe, launch = self.calls
        self.assertIn("table inet ci_guard", install[1])
        self.assertNotIn("private-ticket", install[1])
        self.assertNotIn("ticket", json.loads(probe[1]))
        self.assertEqual(json.loads(launch[1])["ticket"]["jit"], "private-ticket")
        self.issue.assert_called_once()

    def test_no_queue_no_host_access(self):
        ssh.run(
            self.pool,
            "build",
            lambda p: None,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        self.assertFalse(self.calls)
        self.authorize.assert_not_called()
        self.issue.assert_not_called()

    def test_reject_incompatible_host_before_registration(self):
        self.caps["docker"] = False
        with self.assertRaises(ValueError):
            ssh.run(
                self.pool,
                "build",
                lambda p: 42,
                self.issue,
                self.command,
                authorize=self.authorize,
            )
        self.issue.assert_not_called()

    def test_reject_wrong_destination(self):
        for target in (
            "-oProxyCommand=bad",
            "user@",
            "host name",
            "",
            "ciworker@runner-02",
            "localhost",
            "root@127.0.0.1",
            "user@127.0.0.2",
            "0.0.0.0",
            "localhost.localdomain",
        ):
            with self.assertRaises(ValueError):
                ssh.run(self.pool, target, lambda p: 42, self.issue, self.command)
            with self.assertRaises(ValueError):
                ssh.setup(target, command=self.command)
        with self.assertRaises(ValueError):
            ssh.run(
                dict(self.pool, exclusive_label="colab-site"),
                "other",
                lambda p: 42,
                self.issue,
                self.command,
            )
        self.assertFalse(self.calls)

    def test_setup_preview_makes_no_ssh_calls(self):
        result = ssh.setup(
            "build", pools=[self.pool], apply=False, command=self.command
        )
        self.assertFalse(self.calls)
        self.assertEqual(result["mode"], "preview")
        self.assertEqual(result["target"], "build")
        self.assertEqual(result["images"], [f"runr-browser:{worker.VERSION}"])

    def test_setup_apply_prepares_host_and_probes(self):
        responses = ["prepared\n", json.dumps(self.caps)]

        def fake(args, **kwargs):
            self.calls.append((args, kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, responses.pop(0))

        result = ssh.setup("build", apply=True, command=fake)
        self.assertEqual(len(self.calls), 2)
        for args, _ in self.calls:
            self.assertIn("build", args)
            self.assertIn("StrictHostKeyChecking=yes", args)
            self.assertIn("-T", args)
        script = self.calls[0][1]
        self.assertIn(
            "1500c1f56fa9e26b9b8f42452a553675796ade0807cdce11975eb98170b3a570", script
        )
        self.assertIn("table inet ci_guard", script)
        self.assertIn("100.64.0.0/10", script)
        self.assertIn("169.254.0.0/16", script)
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        self.assertNotIn("ticket", json.loads(self.calls[1][1]))
        self.assertEqual(result["mode"], "applied")
        self.assertEqual(result["caps"], self.caps)

    def test_setup_apply_rejects_missing_docker_after_prepare(self):
        bad = dict(self.caps, docker=False)
        responses = ["prepared\n", json.dumps(bad)]

        def fake(args, **kwargs):
            self.calls.append((args, kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, responses.pop(0))

        with self.assertRaises(ValueError):
            ssh.setup("build", apply=True, command=fake)

    def test_setup_apply_prebuilds_unique_pool_images_and_cleans_up(self):
        general = config.load_pool(ROOT / "pools.example.json", "widget")
        responses = ["prepared\n", json.dumps(self.caps)]

        def fake(args, **kwargs):
            self.calls.append((args, kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, responses.pop(0))

        result = ssh.setup(
            "build", pools=[self.pool, self.pool, general], apply=True, command=fake
        )
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(
            result["images"],
            [f"runr-browser:{worker.VERSION}", f"runr-general:{worker.VERSION}"],
        )
        args, payload = self.calls[1]
        payload = json.dumps(dict(json.loads(payload), controller="different-host"))
        code = shlex.split(args[-1])[-1]
        builds = []
        contexts = []

        def docker(argv, **kwargs):
            if argv[1:3] == ["image", "inspect"]:
                if argv[3] == f"runr-general:{worker.VERSION}":
                    return subprocess.CompletedProcess(argv, 0)
                raise subprocess.CalledProcessError(1, argv)
            if argv[1] == "build":
                ctx = Path(argv[-1])
                contexts.append(ctx)
                builds.append((argv, {p.name for p in ctx.iterdir()}))
            return subprocess.CompletedProcess(argv, 0)

        with (
            patch("sys.stdin", io.StringIO(payload)),
            patch("subprocess.run", side_effect=docker),
            patch(
                "runpy.run_path",
                return_value={
                    "probe": lambda: self.caps,
                    "validate": worker.validate,
                    "prepare_image": lambda image: worker.prepare_image(image, docker),
                },
            ),
        ):
            exec(code, {})  # noqa: S102 - Exercise the shipped code with fake services.
        self.assertEqual(len(builds), 1)
        self.assertIn(f"runr-browser:{worker.VERSION}", builds[0][0])
        self.assertIn(f"RUNNER_VERSION={worker.VERSION}", builds[0][0])
        self.assertEqual(builds[0][1], {"Dockerfile"})
        self.assertFalse(contexts[0].exists())

    def test_setup_apply_rejects_pool_with_insufficient_resources(self):
        gpu_pool = dict(self.pool, gpu=True)
        responses = ["prepared\n", json.dumps(self.caps)]

        def fake(args, **kwargs):
            self.calls.append((args, kwargs["input"]))
            return subprocess.CompletedProcess(args, 0, responses.pop(0))

        with self.assertRaises(ValueError):
            ssh.setup("build", pools=[gpu_pool], apply=True, command=fake)
        self.assertEqual(len(self.calls), 2)

    def test_runner_cli_setup_preview(self):
        out = subprocess.check_output(
            [ROOT / "runr", "setup", "build", "--pool", "site"],
            text=True,
            env=dict(os.environ, RUNR_CONFIG=str(ROOT / "pools.example.json")),
        )
        self.assertIn("Offline preview only", out)
        self.assertIn("Docker group", out)
        self.assertIn("restart Docker", out)
        self.assertIn("build", out)
        self.assertIn(f"runr-browser:{worker.VERSION}", out)
        help_out = subprocess.check_output([ROOT / "runr", "--help"], text=True)
        self.assertIn("runr setup TARGET", help_out)

    def test_job_claimed_during_probe(self):
        with self.assertRaises(TimeoutError):
            ssh.run(
                self.pool,
                "extra",
                Mock(side_effect=[42, None]),
                self.issue,
                self.command,
                authorize=self.authorize,
            )
        self.issue.assert_not_called()

    def test_transferred_worker_starts_docker_and_removes_files(self):
        ssh.run(
            self.pool,
            "build",
            lambda p: 42,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        args, payload = self.calls[-1]
        payload = json.dumps(dict(json.loads(payload), controller="different-host"))
        code = shlex.split(args[-1])[-1]
        jobs = []
        roots = []

        def docker(argv, **kwargs):
            if argv[1] == "image":
                raise subprocess.CalledProcessError(1, argv)
            if argv[1] == "build":
                self.assertTrue((Path(argv[-1]) / "Dockerfile").is_file())
            if argv[1] == "run":
                jobs.append((argv, kwargs["input"]))
            return subprocess.CompletedProcess(argv, 0)

        with (
            patch("sys.stdin", io.StringIO(payload)),
            patch("subprocess.run", side_effect=docker),
            patch("subprocess.check_output"),
        ):
            import runpy

            load = runpy.run_path

            def load_worker(path):
                roots.append(Path(path).parent)
                loaded = load(path)
                loaded["probe"] = lambda: self.caps
                return loaded

            with patch("runpy.run_path", side_effect=load_worker):
                exec(code, {})  # noqa: S102 - Exercise the shipped code with fake services.
        self.assertEqual(len(jobs), 1)
        self.assertIn(f"runr-browser:{worker.VERSION}", jobs[0][0])
        self.assertEqual(jobs[0][1], "private-ticket\n")
        self.assertFalse(roots[0].exists())

    def test_image_failure_leaves_no_registration(self):
        def fail(args, **kwargs):
            self.assertIn(
                "images/browser.Dockerfile", json.loads(kwargs["input"])["files"]
            )
            raise subprocess.CalledProcessError(1, args)

        with self.assertRaises(subprocess.CalledProcessError):
            ssh.run(
                self.pool,
                "build",
                lambda p: 42,
                self.issue,
                fail,
                authorize=self.authorize,
            )
        self.issue.assert_not_called()

    def test_preflight_rejects_controller_even_through_an_alias(self):
        ssh.run(
            self.pool,
            "alias",
            lambda p: 42,
            self.issue,
            self.command,
            authorize=self.authorize,
        )
        args, payload = self.calls[0]
        with (
            patch("sys.stdin", io.StringIO(payload)),
            patch("subprocess.run") as docker,
        ):
            with self.assertRaisesRegex(RuntimeError, "controller"):
                exec(shlex.split(args[-1])[-1], {})  # noqa: S102 - Exercise the shipped code with fake services.
            docker.assert_not_called()

    def test_prepare_script_orders_ci_guard_after_nftables_and_sets_dns(self):
        script = ssh.prepare_script()
        self.assertIn("After=local-fs.target nftables.service", script)
        self.assertIn('"dns":["1.1.1.1","8.8.8.8"]', script)
        self.assertIn("docker info >/dev/null 2>&1", script)

    def test_ssh_failure_after_registration_deletes_orphaned_runner(self):
        deleted = []

        def issue(pool, **kwargs):
            cb = kwargs.get("on_registered")
            if cb:
                cb(987)
            return "private-ticket"

        def fake_ssh(args, **kwargs):
            self.calls.append((args, kwargs["input"]))
            if len(self.calls) == 2:
                raise subprocess.CalledProcessError(255, args)
            return subprocess.CompletedProcess(args, 0, json.dumps(self.caps))

        with patch.object(
            github, "delete_runner", side_effect=lambda r, i: deleted.append((r, i))
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                ssh.run(
                    self.pool,
                    "build",
                    lambda p: 42,
                    issue,
                    fake_ssh,
                    authorize=self.authorize,
                )
        self.assertEqual(deleted, [("alex/site", 987)])

    def test_ipv6_ssh_target_accepted_and_loopback_rejected(self):
        ssh.validate_target("root@2001:db8::1")
        for bad in ("root@::1", "::1", "root@::", "2001:db8::1;id"):
            with self.assertRaises(ValueError, msg=bad):
                ssh.validate_target(bad)

    def test_custom_dockerfile_transferred_without_leaking_controller_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            df = base / "custom.Dockerfile"
            df.write_text(
                "ARG RUNNER_VERSION\nFROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}\nRUN echo hi\n"
            )
            pools = base / "pools.json"
            pools.write_text(
                json.dumps(
                    {"go": {"repo": "alex/go-app", "dockerfile": "custom.Dockerfile"}}
                )
            )
            pool = config.load_pool(pools, "go")
            ssh.run(
                pool,
                "build",
                lambda p: 42,
                self.issue,
                self.command,
                authorize=self.authorize,
            )
            payload = json.loads(self.calls[-1][1])
            expected_key = f"custom-{pool['dockerfile_hash']}"
            self.assertIn(f"images/{expected_key}.Dockerfile", payload["files"])
            self.assertIn(
                "RUN echo hi", payload["files"][f"images/{expected_key}.Dockerfile"]
            )
            self.assertNotIn("dockerfile", payload["pools"][0])
            self.assertNotIn("dockerfile", payload["ticket"]["pool"])
