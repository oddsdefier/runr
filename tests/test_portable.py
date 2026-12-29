import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from runr import config, github, invite, trust, worker

ROOT = Path(__file__).resolve().parents[1]


class Portable(unittest.TestCase):
    def setUp(self):
        self.pool = config.load_pool(ROOT / "pools.example.json", "site")
        self.job = {
            "id": 8,
            "status": "queued",
            "labels": ["self-hosted", "Linux", "X64", "single-job", "site"],
        }
        self.run = {
            "id": 1,
            "actor": {"login": "alex"},
            "triggering_actor": {"login": "alex"},
            "repository": {"private": True},
            "head_repository": {"full_name": "alex/site"},
        }

    def api(self, path):
        if "/jobs?" in path:
            return [{"jobs": [self.job]}]
        return [{"workflow_runs": [self.run] if "status=in_progress" in path else []}]

    def test_queue(self):
        self.assertEqual(github.pending(self.pool, self.api), 8)
        for change in (
            {"status": "in_progress"},
            {"labels": ["self-hosted", "site"]},
            {"labels": self.job["labels"] + ["gpu"]},
        ):
            original = self.job
            self.job = dict(original, **change)
            self.assertIsNone(github.pending(self.pool, self.api))
            self.job = original
        self.run["triggering_actor"] = {"login": "someone"}
        self.assertIsNone(github.pending(self.pool, self.api))

    def test_invitation(self):
        ready = {
            "cpu": 3,
            "ram_gib": 8,
            "disk_gib": 10,
            "gpu": False,
            "arch": "x86_64",
            "docker": False,
        }
        invitation = invite.Invite(self.pool, 100)
        with self.assertRaises(ValueError):
            invitation.claim("wrong", ready, 1)
        with self.assertRaises(ValueError):
            invitation.claim(invitation.secret, dict(ready, cpu=1), 2)
        with self.assertRaises(ValueError):
            invitation.claim(invitation.secret, ready, 100)
        invitation.claim(invitation.secret, ready, 3)
        with self.assertRaises(ValueError):
            invitation.claim(invitation.secret, ready, 4)
        gpu = invite.Invite(dict(self.pool, gpu=True), 100)
        with self.assertRaises(ValueError):
            gpu.claim(gpu.secret, ready, 1)
        gpu.claim(gpu.secret, dict(ready, gpu=True), 1)

    def test_handoff(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        with tempfile.TemporaryDirectory() as d, ThreadPoolExecutor() as executor:
            file = Path(d) / "invite"
            published = threading.Event()
            calls = []

            def ready(ticket):
                file.write_text(ticket)
                published.set()

            def assign(pool, alive, on_registered=None):
                self.assertTrue(alive())
                calls.append(pool)
                return "FAKE_JIT"

            task = executor.submit(
                invite.offer, "127.0.0.1", self.pool, ready, assign, 10
            )
            self.assertTrue(published.wait(4))
            token = file.read_text()
            caps = {
                "cpu": 2,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": False,
            }
            received = worker.receive(token, caps)
            task.result(timeout=5)
            self.assertEqual(received, "FAKE_JIT")
            self.assertEqual(calls, [self.pool])
            with self.assertRaises(OSError):
                worker.receive(token, caps)

    def test_dispatch(self):
        events = []

        def gh(args, **kwargs):
            if "generate-jitconfig" in args[2]:
                events.append("register")
                self.assertEqual(json.loads(kwargs["input"])["labels"][-1], "site")
                return json.dumps(
                    {"runner": {"id": 45}, "encoded_jit_config": "opaque"}
                )
            if "--paginate" in args:
                events.append("writers")
                return "alex"
            if args[2] == "user":
                return "alex"
            events.append("repository")
            return json.dumps(
                {
                    "full_name": self.pool["repo"],
                    "private": True,
                    "forks_count": 0,
                    "owner": {"login": "alex", "type": "User"},
                }
            )

        def queue(pool):
            events.append("queue")
            return 8

        with self.assertRaises(TimeoutError):
            github.dispatch(self.pool, queue, gh, wait=0)
        self.assertEqual(events, [])
        self.assertEqual(github.dispatch(self.pool, queue, gh), "opaque")
        self.assertEqual(
            events, ["queue", "repository", "writers", "queue", "register"]
        )

        events.clear()
        github.dispatch(self.pool, queue, gh, expected_job=8)
        self.assertEqual(events, ["repository", "writers", "queue", "register"])

        events.clear()
        with self.assertRaisesRegex(TimeoutError, "left the queue"):
            github.dispatch(self.pool, queue, gh, expected_job=7)
        self.assertEqual(events, ["repository", "writers", "queue"])

    def test_job_launch(self):
        calls = []

        def run(args, **opts):
            calls.append((args, opts))

        with tempfile.TemporaryDirectory() as d:
            worker.launch(Path(d), "FAKE_JIT", run)
            args, opts = calls[0]
            self.assertNotIn("FAKE_JIT", str(args))
            self.assertEqual(opts["env"]["ACTIONS_RUNNER_INPUT_JITCONFIG"], "FAKE_JIT")
            self.assertNotIn("GH_TOKEN", opts["env"])
            self.assertTrue(opts["check"])

    def test_manual_docker_handoff(self):
        calls = []

        def run(args, **opts):
            calls.append((args, opts))

        handoff = json.dumps({"pool": self.pool, "jit": "FAKE_JIT"})
        caps = {
            "cpu": 3,
            "ram_gib": 8,
            "disk_gib": 10,
            "gpu": False,
            "arch": "x86_64",
            "docker": True,
        }
        worker.join(handoff, caps, "docker", run)
        cmd, opts = calls[-1]
        self.assertIn(f"runr-browser:{worker.VERSION}", cmd)
        self.assertNotIn("/var/run/docker.sock", str(cmd))
        self.assertNotIn("FAKE_JIT", str(cmd))
        self.assertEqual(opts["input"], "FAKE_JIT\n")
        with self.assertRaises(ValueError):
            worker.join(handoff, dict(caps, docker=False), "docker", run)

    def test_disconnect_during_queue(self):
        connected = True

        def queue(pool):
            nonlocal connected
            connected = False
            return 8

        def forbidden(*args, **opts):
            self.fail("Contacted registration API after disconnect")

        with self.assertRaises(TimeoutError):
            github.dispatch(self.pool, queue, forbidden, alive=lambda: connected)

    def test_docker_build(self):
        import subprocess

        calls = []

        def run(args, **opts):
            calls.append(args)
            if args[1:3] == ["image", "inspect"]:
                raise subprocess.CalledProcessError(1, args)
            if args[1] == "build":
                self.assertEqual(
                    {p.name for p in Path(args[-1]).iterdir()}, {"Dockerfile"}
                )

        worker.join(
            json.dumps({"pool": self.pool, "jit": "FAKE_JIT"}),
            {
                "cpu": 2,
                "ram_gib": 6,
                "disk_gib": 12,
                "arch": "x86_64",
                "docker": True,
                "gpu": False,
            },
            "docker",
            run,
        )
        self.assertEqual([args[1] for args in calls], ["image", "build", "run"])

    def test_vps_launcher_only_offers_linux_workers(self):
        import subprocess

        for args in (["--help"], ["offer", "--help"]):
            help_text = subprocess.check_output([ROOT / "runr", *args], text=True)
            self.assertNotIn("colab", help_text.lower())
            self.assertNotIn("--manual", help_text)

    def test_queue_picks_oldest_job_so_newer_run_does_not_shadow_it(self):
        newer = {
            "id": 2,
            "actor": {"login": "alex"},
            "triggering_actor": {"login": "alex"},
            "repository": {"private": True},
            "head_repository": {"full_name": "alex/site"},
        }
        newer_job = dict(self.job, id=9)

        def api(path):
            if "/runs/2/jobs?" in path:
                return [{"jobs": [newer_job]}]
            if "/runs/1/jobs?" in path:
                return [{"jobs": [self.job]}]
            if "status=queued" in path:
                return [{"workflow_runs": [newer, self.run]}]
            return [{"workflow_runs": []}]

        self.assertEqual(github.pending(self.pool, api), 8)

    def test_case_insensitive_owner_and_repo_matching(self):
        mixed = dict(self.pool, repo="Alex/Site")
        self.assertEqual(github.pending(mixed, self.api), 8)

        def read(args):
            if args[-1] == ".login":
                return "Alex"
            if "--paginate" in args:
                return "Alex"
            return json.dumps(
                {
                    "full_name": "Alex/Site",
                    "private": True,
                    "forks_count": 0,
                    "owner": {"login": "Alex", "type": "User"},
                }
            )

        trust.owner_only("alex/site", read)

    def test_trusted_writers_pool_allows_org_repo(self):
        pool = dict(self.pool, repo="my-org/site", trusted_writers=["alice", "bob"])
        org_run = {
            "id": 1,
            "actor": {"login": "Bob"},
            "triggering_actor": {"login": "Bob"},
            "repository": {"private": True},
            "head_repository": {"full_name": "My-Org/Site"},
        }

        def api(path):
            if "/jobs?" in path:
                return [{"jobs": [self.job]}]
            return [{"workflow_runs": [org_run] if "status=queued" in path else []}]

        self.assertEqual(github.pending(pool, api), 8)

    def test_docker_join_sets_memory_swap_and_init(self):
        calls = []
        handoff = json.dumps({"pool": self.pool, "jit": "FAKE_JIT"})
        caps = {
            "cpu": 3,
            "ram_gib": 8,
            "disk_gib": 10,
            "gpu": False,
            "arch": "x86_64",
            "docker": True,
        }
        worker.join(handoff, caps, "docker", lambda args, **opts: calls.append(args))
        cmd = calls[-1]
        self.assertIn("--init", cmd)
        self.assertIn("--cap-drop=ALL", cmd)
        self.assertIn("--security-opt=no-new-privileges", cmd)
        self.assertIn("--pids-limit=768", cmd)
        self.assertIn(f"--cpus={self.pool['cpu']}", cmd)
        self.assertIn(f"--memory={self.pool['ram_gib']}g", cmd)
        self.assertIn(f"--memory-swap={self.pool['ram_gib']}g", cmd)

    def test_validate_work_dir_accepts_safe_paths_and_rejects_unsafe(self):
        self.assertEqual(worker.validate_work_dir("/mnt/ci-work/"), "/mnt/ci-work")
        self.assertEqual(
            worker.validate_work_dir("/var/tmp/runr-work"), "/var/tmp/runr-work"
        )
        for bad in (
            "",
            "relative/path",
            "/",
            "/tmp",
            "/mnt",
            "/mnt/../etc/work",
            "/mnt/./work",
            "/mnt/ci:work",
            "/mnt/ci work",
            "/etc/runr-work",
            "/proc/runr-work",
            "/root/runr-work",
            "/var/run/work",
            "/mnt/work\x00bad",
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                worker.validate_work_dir(bad)

    def test_docker_join_mounts_per_job_work_dir_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "scratch"
            base.mkdir()
            sibling = base / "keep-sibling"
            sibling.mkdir()
            (sibling / "marker.txt").write_text("keep")

            observed = []

            def fake_run(args, **opts):
                if args[:2] == ["docker", "inspect"]:
                    return subprocess.CompletedProcess(
                        args, 0, stdout="false", stderr=""
                    )
                if args[:3] == ["docker", "run", "--rm"]:
                    observed.append(list(args))
                    vols = [args[i + 1] for i, tok in enumerate(args) if tok == "-v"]
                    self.assertEqual(len(vols), 3)
                    targets = {
                        v.split(":", 1)[1]: Path(v.split(":", 1)[0]) for v in vols
                    }
                    self.assertEqual(
                        set(targets),
                        {"/home/runner/_work", "/home/runner/.cache", "/tmp"},
                    )
                    job_dir = targets["/home/runner/_work"].parent
                    self.assertEqual(job_dir.parent, base)
                    for sub in targets.values():
                        self.assertTrue(sub.is_dir())
                        self.assertEqual(sub.stat().st_mode & 0o007, 0)
                        (sub / "artifact.bin").write_text("job-data")
                    self.assertEqual(job_dir.stat().st_mode & 0o077, 0)
                    if opts.get("input", "").startswith("FAIL"):
                        raise subprocess.CalledProcessError(1, args)
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": True,
            }
            handoff = json.dumps(
                {
                    "pool": self.pool,
                    "jit": "FAKE_JIT",
                    "container_name": "runr-abcdef012345",
                    "work_dir": str(base),
                }
            )
            worker.join(handoff, caps, "docker", fake_run)
            self.assertEqual(len(observed), 1)
            cmd = observed[0]
            self.assertIn("XDG_CACHE_HOME=/home/runner/.cache", cmd)
            self.assertIn("TMPDIR=/tmp", cmd)
            self.assertIn("npm_config_cache=/home/runner/.cache/npm", cmd)
            self.assertEqual(list(base.iterdir()), [sibling])
            self.assertEqual((sibling / "marker.txt").read_text(), "keep")

            # Cleanup also runs when the container exits non-zero.
            fail_handoff = json.dumps(
                {
                    "pool": self.pool,
                    "jit": "FAIL_JIT",
                    "container_name": "runr-abcdef012345",
                    "work_dir": str(base),
                }
            )
            with self.assertRaises(subprocess.CalledProcessError):
                worker.join(fail_handoff, caps, "docker", fake_run)
            self.assertEqual(list(base.iterdir()), [sibling])

    def test_docker_join_work_dir_cleanup_falls_back_to_container_on_permission_error(
        self,
    ):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "scratch"
            base.mkdir()
            calls = []
            real_rmtree = worker.shutil.rmtree
            attempts = {"n": 0}

            def flaky_rmtree(path, *args, **kwargs):
                if Path(path).parent == base and attempts["n"] == 0:
                    attempts["n"] += 1
                    raise PermissionError("owned by container runner uid")
                return real_rmtree(path, *args, **kwargs)

            def fake_run(args, **opts):
                calls.append(list(args))
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": True,
            }
            handoff = json.dumps(
                {
                    "pool": self.pool,
                    "jit": "FAKE_JIT",
                    "container_name": "runr-abcdef012345",
                    "work_dir": str(base),
                }
            )
            with patch.object(worker.shutil, "rmtree", side_effect=flaky_rmtree):
                worker.join(handoff, caps, "docker", fake_run)
            cleanup_cmds = [c for c in calls if "--network=none" in c]
            self.assertEqual(len(cleanup_cmds), 1)
            self.assertIn("--cap-drop=ALL", cleanup_cmds[0])
            self.assertIn("--security-opt=no-new-privileges", cleanup_cmds[0])
            self.assertIn("--user=runner", cleanup_cmds[0])
            self.assertEqual(list(base.iterdir()), [])

    def test_docker_join_rejects_symlink_work_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            real_dir = Path(tmp) / "real"
            real_dir.mkdir()
            link = Path(tmp) / "link"
            link.symlink_to(real_dir)
            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": True,
            }
            handoff = json.dumps(
                {"pool": self.pool, "jit": "FAKE_JIT", "work_dir": str(link)}
            )
            with self.assertRaises(ValueError):
                worker.join(handoff, caps, "docker", Mock())

    def test_probe_uses_work_dir_for_disk_capacity(self):
        seen_paths = []

        def fake_free(path):
            seen_paths.append(str(path))
            return 12

        with patch.object(worker, "_free_gib", side_effect=fake_free):
            caps = worker.probe(work_dir="/mnt/ci-work")
        self.assertEqual(caps["disk_gib"], 12)
        self.assertEqual(seen_paths, ["/mnt/ci-work"])

    def test_docker_join_labels_container_with_pool_repo_and_member(self):
        calls = []
        handoff = json.dumps(
            {
                "pool": self.pool,
                "jit": "FAKE_JIT",
                "container_name": "runr-abcdef012345",
                "member_name": "worker-a",
            }
        )
        caps = {
            "cpu": 3,
            "ram_gib": 8,
            "disk_gib": 10,
            "gpu": False,
            "arch": "x86_64",
            "docker": True,
        }
        worker.join(handoff, caps, "docker", lambda args, **opts: calls.append(args))
        cmd = calls[-1]
        self.assertIn("runr.managed=1", cmd)
        self.assertIn(f"runr.pool={self.pool['label']}", cmd)
        self.assertIn(f"runr.repo={self.pool['repo']}", cmd)
        self.assertIn("runr.member=worker-a", cmd)

    def test_docker_join_timeout_kills_container_and_cleans_work_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "scratch"
            base.mkdir()
            calls = []

            def fake_run(args, **opts):
                calls.append(list(args))
                if args[:2] == ["docker", "inspect"]:
                    return subprocess.CompletedProcess(
                        args, 0, stdout="false", stderr=""
                    )
                if args[:3] == ["docker", "run", "--rm"]:
                    raise subprocess.TimeoutExpired(args, opts["timeout"])
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": True,
            }
            handoff = json.dumps(
                {
                    "pool": self.pool,
                    "jit": "FAKE_JIT",
                    "container_name": "runr-abcdef012345",
                    "timeout_seconds": 30,
                    "work_dir": str(base),
                }
            )
            with self.assertRaises(subprocess.TimeoutExpired):
                worker.join(handoff, caps, "docker", fake_run)
            self.assertTrue(
                any(
                    c[:3] == ["docker", "rm", "-f"] and "runr-abcdef012345" in c
                    for c in calls
                )
            )
            self.assertEqual(list(base.iterdir()), [])

    def test_docker_join_preserves_work_when_inspection_fails(self):
        with tempfile.TemporaryDirectory() as tmp:

            def fake_run(args, **opts):
                if args[:2] == ["docker", "run"]:
                    raise subprocess.CalledProcessError(141, args)
                if args[:2] == ["docker", "inspect"]:
                    raise subprocess.TimeoutExpired(args, 15)
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            caps = dict(
                cpu=3, ram_gib=8, disk_gib=10, gpu=False, arch="x86_64", docker=True
            )
            handoff = json.dumps(
                dict(
                    pool=self.pool,
                    jit="FAKE_JIT",
                    container_name="runr-abcdef012345",
                    work_dir=tmp,
                )
            )
            with self.assertRaises(subprocess.CalledProcessError):
                worker.join(handoff, caps, "docker", fake_run)
            self.assertTrue(any(Path(tmp).iterdir()))

    def test_docker_join_waits_for_live_container_before_cleaning_work_dir_on_cli_drop(
        self,
    ):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "scratch"
            base.mkdir()
            state = {"running": True, "waited": False, "dir_alive_during_wait": False}

            def fake_run(args, **opts):
                if args[:3] == ["docker", "run", "--rm"]:
                    # Simulate SSH drop killing the docker CLI while container keeps running.
                    raise subprocess.CalledProcessError(141, args)
                if args[:2] == ["docker", "inspect"]:
                    out = "true\n" if state["running"] else "false\n"
                    return subprocess.CompletedProcess(args, 0, stdout=out, stderr="")
                if args[:2] == ["docker", "wait"]:
                    state["waited"] = True
                    state["dir_alive_during_wait"] = any(base.iterdir())
                    state["running"] = False
                    return subprocess.CompletedProcess(args, 0, stdout="0\n", stderr="")
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            caps = {
                "cpu": 3,
                "ram_gib": 8,
                "disk_gib": 10,
                "gpu": False,
                "arch": "x86_64",
                "docker": True,
            }
            handoff = json.dumps(
                {
                    "pool": self.pool,
                    "jit": "FAKE_JIT",
                    "container_name": "runr-abcdef012345",
                    "timeout_seconds": 120,
                    "work_dir": str(base),
                }
            )
            with self.assertRaises(subprocess.CalledProcessError):
                worker.join(handoff, caps, "docker", fake_run)
            self.assertTrue(state["waited"])
            self.assertTrue(state["dir_alive_during_wait"])
            self.assertEqual(list(base.iterdir()), [])

    def test_arm64_pool_uses_arm64_label_and_accepts_aarch64(self):
        pool = dict(self.pool, arch="arm64")
        self.assertEqual(
            config.labels(pool),
            ["self-hosted", "linux", "arm64", "single-job", "site"],
        )
        caps = {
            "cpu": 4,
            "ram_gib": 8,
            "disk_gib": 10,
            "gpu": False,
            "arch": "aarch64",
            "docker": True,
        }
        self.assertEqual(worker.validate(pool, caps), "browser")
        with self.assertRaises(ValueError):
            worker.validate(pool, dict(caps, arch="x86_64"))

    def test_custom_dockerfile_hashes_content_and_rejects_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            df = base / "rust.Dockerfile"
            df.write_text(
                "ARG RUNNER_VERSION\nFROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}\n"
            )
            pools = base / "pools.json"
            pools.write_text(
                json.dumps(
                    {"rust": {"repo": "alex/app", "dockerfile": "rust.Dockerfile"}}
                )
            )
            pool = config.load_pool(pools, "rust")
            self.assertEqual(pool["image"], "custom")
            self.assertRegex(pool["dockerfile_hash"], r"^[0-9a-f]{12}$")
            key = worker.validate_pool(pool)
            self.assertEqual(
                worker.image_tag(key),
                f"runr-custom-{pool['dockerfile_hash']}:{worker.VERSION}",
            )

            pools.write_text(
                json.dumps(
                    {
                        "bad": {
                            "repo": "alex/app",
                            "image": "browser",
                            "dockerfile": "rust.Dockerfile",
                        }
                    }
                )
            )
            with self.assertRaises(ValueError):
                config.load_pool(pools, "bad")

    def test_cleanup_stale_only_deletes_offline_non_busy_managed_runners(self):
        deleted = []
        runners_payload = json.dumps(
            [
                {
                    "runners": [
                        {
                            "id": 1,
                            "name": "runr-app-111",
                            "status": "offline",
                            "busy": False,
                            "labels": [],
                        },
                        {
                            "id": 2,
                            "name": "ci-box-general-job-1",
                            "status": "offline",
                            "busy": False,
                            "labels": [],
                        },
                        {
                            "id": 3,
                            "name": "runr-app-222",
                            "status": "online",
                            "busy": False,
                            "labels": [],
                        },
                        {
                            "id": 4,
                            "name": "runr-app-333",
                            "status": "offline",
                            "busy": True,
                            "labels": [],
                        },
                        {
                            "id": 5,
                            "name": "other-runner",
                            "status": "offline",
                            "busy": False,
                            "labels": [],
                        },
                    ]
                }
            ]
        )

        def gh(args, **kwargs):
            if "-X" in args and "DELETE" in args:
                deleted.append(args[-1])
                return ""
            return runners_payload

        preview = github.cleanup_stale("alex/app", apply=False, gh=gh)
        self.assertEqual([r["id"] for r in preview["matches"]], [1, 2])
        self.assertEqual(deleted, [])

        applied = github.cleanup_stale("alex/app", apply=True, gh=gh)
        self.assertEqual([r["id"] for r in applied["deleted"]], [1, 2])
        self.assertEqual(
            deleted,
            [
                "repos/alex/app/actions/runners/1",
                "repos/alex/app/actions/runners/2",
            ],
        )
