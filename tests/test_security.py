import hashlib
import io
import json
import re
import socket
import ssl
import struct
import subprocess
import tarfile
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

from runr import cli, colab, config, github, invite, lock, ssh, worker
from runr.permanent import install as permanent_install

ROOT = Path(__file__).resolve().parents[1]


class SecurityHardening(unittest.TestCase):
    def setUp(self):
        self.pool = config.load_pool(ROOT / "pools.example.json", "site")
        self.caps = {
            "arch": "x86_64",
            "cpu": 4,
            "ram_gib": 8,
            "disk_gib": 30,
            "docker": True,
            "gpu": False,
        }

    def test_ssh_rejects_untrusted_repo_before_preparing_or_probing_host(self):
        calls = []
        issue = Mock(return_value="private-ticket")

        def deny(repo, **kwargs):
            raise ValueError("Untrusted repository")

        with self.assertRaisesRegex(ValueError, "Untrusted repository"):
            ssh.run(
                self.pool,
                "build",
                queue=lambda p: 42,
                issue=issue,
                command=lambda args, **kw: calls.append(args),
                prepare=True,
                authorize=deny,
            )
        self.assertEqual(calls, [])
        issue.assert_not_called()

    def test_ssh_rejects_ipv4_mapped_ipv6_protected_targets(self):
        for bad in (
            "root@::ffff:127.0.0.1",
            "[::ffff:127.0.0.1]",
            "root@::ffff:0.0.0.0",
            "root@::ffff:224.0.0.1",
        ):
            with self.assertRaises(ValueError, msg=bad):
                ssh.validate_target(bad)

    def test_remote_worker_rejects_path_traversal_in_files_payload(self):
        payload = json.dumps(
            {
                "controller": "different-host",
                "files": {"../escaped.txt": "pwned", "worker.py": ""},
                "pools": [],
            }
        )
        with patch("sys.stdin", io.StringIO(payload)):
            with self.assertRaises(ValueError):
                exec(ssh.REMOTE_WORKER, {})  # noqa: S102 - Exercise shipped payload check.

    def test_custom_dockerfile_rejects_leaf_and_intermediate_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            secret = base / "secret.txt"
            secret.write_text("SECRET_CONTENT\n")
            leaf_link = base / "leaf.Dockerfile"
            leaf_link.symlink_to(secret)
            pools = base / "pools.json"
            pools.write_text(
                json.dumps(
                    {"leaf": {"repo": "alex/app", "dockerfile": "leaf.Dockerfile"}}
                )
            )
            with self.assertRaises((OSError, ValueError)):
                config.load_pool(pools, "leaf")

            outside = base / "outside"
            outside.mkdir()
            (outside / "real.Dockerfile").write_text("FROM scratch\n")
            dir_link = base / "sub"
            dir_link.symlink_to(outside)
            pools.write_text(
                json.dumps(
                    {
                        "inter": {
                            "repo": "alex/app",
                            "dockerfile": "sub/real.Dockerfile",
                        }
                    }
                )
            )
            with self.assertRaises((OSError, ValueError)):
                config.load_pool(pools, "inter")

    def test_custom_dockerfile_rejects_toctou_modification_before_send(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            df = base / "custom.Dockerfile"
            df.write_text(
                "ARG RUNNER_VERSION\nFROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}\n"
            )
            pools = base / "pools.json"
            pools.write_text(
                json.dumps(
                    {"go": {"repo": "alex/app", "dockerfile": "custom.Dockerfile"}}
                )
            )
            pool = config.load_pool(pools, "go")
            df.write_text("FROM evil:latest\n")
            with self.assertRaises(ValueError):
                ssh.send_worker(["ssh", "build"], [pool], Mock())

    def test_config_rejects_oversized_pools_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            pools = Path(tmp) / "pools.json"
            pools.write_text(" " * (300 * 1024) + '{"a":{"repo":"alex/app"}}')
            with self.assertRaises(ValueError):
                config.load_pool(pools, "a")

    def test_lock_rejects_symlink_lock_file_and_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            sentinel = home / "sentinel"
            sentinel.write_text("keep")
            state = home / ".local/state/runr"
            state.mkdir(parents=True)
            (state / "site").symlink_to(sentinel)
            with patch.object(Path, "home", return_value=home):
                with self.assertRaises((OSError, ValueError)):
                    with lock.pool_lock(self.pool):
                        pass
            self.assertEqual(sentinel.read_text(), "keep")

    def test_invite_offer_deletes_orphaned_runner_on_tls_send_failure(self):
        published = threading.Event()
        registered_ready = threading.Event()
        client_reset = threading.Event()
        ticket_box = []
        deleted = []

        def publish(ticket):
            ticket_box.append(ticket)
            published.set()

        def assign(pool, alive, on_registered=None):
            if on_registered is not None:
                on_registered(555)
            registered_ready.set()
            client_reset.wait(4)
            time.sleep(0.05)
            return "FAKE_JIT"

        def fail_delete(repo, runner_id):
            deleted.append((repo, runner_id))
            return True

        with ThreadPoolExecutor() as executor:
            task = executor.submit(
                invite.offer,
                "127.0.0.1",
                self.pool,
                publish,
                assign,
                10,
                delete_runner=fail_delete,
            )
            self.assertTrue(published.wait(4))
            data = worker.decode(ticket_box[0])
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_verify_locations(cadata=data["cert"])
            with (
                socket.create_connection((data["host"], data["port"]), timeout=5) as c,
                ctx.wrap_socket(c, server_hostname=data["host"]) as tls,
            ):
                tls.sendall(
                    json.dumps({"secret": data["secret"], "caps": self.caps}).encode()
                    + b"\n"
                )
                self.assertTrue(registered_ready.wait(4))
                # Abort with TCP RST after registration so the server's JIT send fails deterministically.
                tls.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
            client_reset.set()
            with self.assertRaises(
                (BrokenPipeError, ConnectionResetError, ssl.SSLError)
            ):
                task.result(timeout=5)
        self.assertEqual(deleted, [("alex/site", 555)])

    def test_invite_offer_caps_failed_authentication_attempts(self):
        published = threading.Event()
        ticket_box = []

        def publish(ticket):
            ticket_box.append(ticket)
            published.set()

        with ThreadPoolExecutor() as executor:
            task = executor.submit(
                invite.offer,
                "127.0.0.1",
                self.pool,
                publish,
                lambda pool, alive, on_registered=None: "FAKE_JIT",
                30,
            )
            self.assertTrue(published.wait(4))
            data = worker.decode(ticket_box[0])
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_verify_locations(cadata=data["cert"])
            for i in range(25):
                try:
                    with (
                        socket.create_connection(
                            (data["host"], data["port"]), timeout=2
                        ) as c,
                        ctx.wrap_socket(c, server_hostname=data["host"]) as tls,
                    ):
                        bad = (
                            b"null\n"
                            if i == 0
                            else json.dumps(
                                {"secret": f"wrong-{i}", "caps": self.caps}
                            ).encode()
                            + b"\n"
                        )
                        tls.sendall(bad)
                        tls.recv(16)
                except OSError:
                    break
            with self.assertRaisesRegex(ValueError, "Too many failed"):
                task.result(timeout=5)

    def test_worker_https_opener_rejects_downgrade_and_oversized_download(self):
        handler = worker._HTTPSOnlyRedirectHandler()
        req = Mock(full_url="https://github.com/actions/runner/releases/download/v1/x")
        with self.assertRaises(ValueError):
            handler.redirect_request(
                req, None, 302, "Found", {}, "http://example.com/evil.tar.gz"
            )
        with self.assertRaises(ValueError):
            handler.redirect_request(req, None, 302, "Found", {}, "file:///etc/passwd")

        class GiantStream:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self, n=-1):
                return b"x" * (1024 * 1024)

        with tempfile.TemporaryDirectory() as tmp:
            with (
                patch.object(worker, "_open_https", return_value=GiantStream()),
                patch.object(worker, "MAX_RUNNER_ARCHIVE_BYTES", 2 * 1024 * 1024),
            ):
                with self.assertRaisesRegex(ValueError, "size limit"):
                    worker.prepare(Path(tmp))

    def test_uninstall_refuses_unowned_or_symlinked_install_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            lib = home / ".local/lib/runr"
            lib.mkdir(parents=True)
            precious = lib / "user-notes.txt"
            precious.write_text("do not delete")
            with patch.object(Path, "home", return_value=home):
                with self.assertRaises(ValueError):
                    cli.uninstall_main([])
            self.assertTrue(precious.exists())

            # Also refuse when ~/.local/lib itself is a symlink escaping home
            outside = Path(tmp) / "outside"
            (outside / "runr").mkdir(parents=True)
            home2 = Path(tmp) / "home2"
            (home2 / ".local").mkdir(parents=True)
            (home2 / ".local/lib").symlink_to(outside)
            with patch.object(Path, "home", return_value=home2):
                with self.assertRaises(ValueError):
                    cli.uninstall_main([])
            self.assertTrue((outside / "runr").exists())

    def test_permanent_retire_refuses_unowned_or_mismatched_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            base = home / ".local/share/runr/runner-02"
            base.mkdir(parents=True)
            (base / "target").write_text(
                "ciworker@runner-02 100.100.20.30 team/other\n"
            )
            calls = []
            with (
                patch.object(permanent_install, "command", side_effect=calls.append),
                patch.object(Path, "home", return_value=home),
            ):
                with self.assertRaises(SystemExit):
                    permanent_install.main(
                        [
                            "--retire",
                            "--apply",
                            "--host",
                            "runner-02",
                            "--repo",
                            "team/widget",
                        ]
                    )
            self.assertEqual(calls, [])
            self.assertTrue(base.exists())

            # Also refuse missing target marker
            (base / "target").unlink()
            with (
                patch.object(permanent_install, "command", side_effect=calls.append),
                patch.object(Path, "home", return_value=home),
            ):
                with self.assertRaises(SystemExit):
                    permanent_install.main(
                        [
                            "--retire",
                            "--apply",
                            "--host",
                            "runner-02",
                            "--repo",
                            "team/widget",
                        ]
                    )
            self.assertEqual(calls, [])
            self.assertTrue(base.exists())

    def test_install_sh_blocks_repo_injection_tar_traversal_and_unowned_prune(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            curl_log = home / "curl.called"
            curl = home / "curl"
            curl.write_text(
                f"""#!/bin/sh
echo "$*" >> "{curl_log}"
case "$*" in
  *releases/latest*) printf '%s' 'https://github.com/oddsdefier/runr/releases/tag/v0.1.0' ;;
  *checksums.txt*) cat "$HOME/checksums.txt" ;;
  *) cat "$HOME/runr-v0.1.0.tar.gz" ;;
esac
"""
            )
            curl.chmod(0o700)
            env = {"HOME": str(home), "PATH": f"{home}:/usr/bin:/bin"}

            # 1. RUNR_REPO injection blocked before curl
            for bad_repo in ("evil/repo#frag", "../evil", "evil/repo?x=1", "justone"):
                res = subprocess.run(
                    ["bash", "-s"],
                    input=(ROOT / "install.sh").read_text(),
                    env={**env, "RUNR_REPO": bad_repo},
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertNotEqual(res.returncode, 0, bad_repo)
                self.assertFalse(curl_log.exists(), f"curl ran for {bad_repo}")

            # 2. Regular file collision prints explicit refusal message
            (home / ".local/bin").mkdir(parents=True)
            (home / ".local/bin/runr").write_text("unrelated")
            res = subprocess.run(
                ["bash", "-s"],
                input=(ROOT / "install.sh").read_text(),
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("Refusing to replace", res.stderr)
            (home / ".local/bin/runr").unlink()

            # 3. Tarball path traversal rejected before extraction
            archive = home / "runr-v0.1.0.tar.gz"
            with tarfile.open(archive, "w:gz") as bundle:
                info = tarfile.TarInfo("runr-v0.1.0/../../escaped.txt")
                data = b"pwned"
                info.size = len(data)
                bundle.addfile(info, io.BytesIO(data))
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            (home / "checksums.txt").write_text(f"{digest}  runr-v0.1.0.tar.gz\n")
            res = subprocess.run(
                ["bash", "-s"],
                input=(ROOT / "install.sh").read_text(),
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertFalse((home / ".local/lib/runr/escaped.txt").exists())

            # 4. Unowned 64-hex directory under ~/.local/lib/runr is NOT pruned
            unowned = home / ".local/lib/runr" / ("a" * 64)
            unowned.mkdir(parents=True)
            (unowned / "keep.txt").write_text("not runr")
            with tarfile.open(archive, "w:gz") as bundle:
                for name in ("runr", "colab", "src"):
                    bundle.add(ROOT / name, arcname=f"runr-v0.1.0/{name}")
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            (home / "checksums.txt").write_text(f"{digest}  runr-v0.1.0.tar.gz\n")
            res = subprocess.run(
                ["bash", "-s"],
                input=(ROOT / "install.sh").read_text(),
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertTrue((unowned / "keep.txt").exists())

    def test_colab_error_redacts_tokens_and_manual_failure_cleans_orphan(self):
        err = subprocess.CalledProcessError(
            1,
            ["colab", "new"],
            stderr="Authorization failed: Bearer ya29.super_secret_oauth_token_12345",
        )
        with patch.object(colab, "main", side_effect=err):
            with self.assertRaises(SystemExit) as ctx:
                colab.main_entry(["alex/site"])
        msg = str(ctx.exception)
        self.assertNotIn("ya29.super_secret_oauth_token_12345", msg)
        self.assertIn("[redacted]", msg)

        deleted = []
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            out = home / "handoff.json"

            def fake_dispatch(pool, **kwargs):
                cb = kwargs.get("on_registered")
                if cb:
                    cb(321)
                return "FAKE_JIT"

            with (
                patch.object(Path, "home", return_value=home),
                patch.object(github, "dispatch", side_effect=fake_dispatch),
                patch.object(
                    github,
                    "delete_runner",
                    side_effect=lambda r, i: deleted.append((r, i)),
                ),
                patch("json.dump", side_effect=OSError("disk full")),
            ):
                with self.assertRaises(OSError):
                    colab.main(["alex/site", "--manual", "--output", str(out)])
            self.assertEqual(deleted, [("alex/site", 321)])
            self.assertFalse(out.exists())

    def test_workflows_pin_actions_to_full_commit_shas_and_disable_credentials(self):
        sha_re = re.compile(r"uses:\s+[^@\s]+@([0-9a-f]{40})\b")
        for wf in sorted((ROOT / ".github/workflows").glob("*.yml")):
            text = wf.read_text()
            for line in text.splitlines():
                stripped = line.strip()
                if stripped.startswith("- uses:") or stripped.startswith("uses:"):
                    self.assertRegex(
                        stripped,
                        sha_re,
                        f"{wf.name}: action must be pinned to 40-char SHA: {stripped}",
                    )
            checkout_count = len(re.findall(r"uses:\s+actions/checkout@", text))
            persist_count = len(re.findall(r"persist-credentials:\s*false", text))
            self.assertEqual(
                checkout_count,
                persist_count,
                f"{wf.name}: every actions/checkout must set persist-credentials: false",
            )

    def test_firewall_and_worker_script_boundaries(self):
        nft = (ROOT / "src/runr/assets/guard.nft").read_text()
        for cidr in (
            "192.0.0.0/24",
            "240.0.0.0/4",
            "::/128",
            "100::/64",
            "64:ff9b::/96",
            "64:ff9b:1::/48",
            "fec0::/10",
        ):
            self.assertIn(cidr, nft)

        ci_control = (ROOT / "src/runr/permanent/assets/ci-control").read_text()
        self.assertIn("$#", ci_control)

        bootstrap = (ROOT / "src/runr/permanent/assets/bootstrap.sh").read_text()
        self.assertIn("new|resume", bootstrap)
        self.assertIn("^[a-z][a-z0-9-]{0,30}[a-z0-9]$", bootstrap)

        general = (ROOT / "src/runr/permanent/assets/general.yaml").read_text()
        self.assertIn("rm -f /tmp/registration", general)
