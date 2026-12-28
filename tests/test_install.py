import hashlib
import shlex
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE_ENTRIES = ("runr", "colab", "src")


class Install(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name) / "test home"
        self.home.mkdir()
        self.bin = self.home / ".local/bin"
        self.archive = self.home / "runr-v0.1.0.tar.gz"
        self.checksums = self.home / "checksums.txt"
        self._build_archive(ARCHIVE_ENTRIES)
        curl = self.home / "curl"
        curl.write_text(
            """#!/bin/sh
case "$*" in
  *releases/latest*)
    printf '%s' 'https://github.com/oddsdefier/runr/releases/tag/v0.1.0'
    ;;
  *checksums.txt*)
    cat "$HOME/checksums.txt"
    ;;
  *)
    cat "$HOME/runr-v0.1.0.tar.gz"
    ;;
esac
"""
        )
        curl.chmod(0o700)

    def _build_archive(self, entries, *, bad_checksum=False):
        with tarfile.open(self.archive, "w:gz") as bundle:
            for name in entries:
                bundle.add(ROOT / name, arcname=f"runr-v0.1.0/{name}")
        digest = (
            "0" * 64
            if bad_checksum
            else hashlib.sha256(self.archive.read_bytes()).hexdigest()
        )
        self.checksums.write_text(f"{digest}  runr-v0.1.0.tar.gz\n")

    def install(self, *args, extra_env=None):
        env = {"HOME": str(self.home), "PATH": f"{self.home}:/usr/bin:/bin"}
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", "-s", "--", *args],
            input=(ROOT / "install.sh").read_text(),
            cwd=self.home,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_pipe_installs_both_commands_and_runs_the_requested_preview(self):
        result = self.install("setup", "build-host", "--pool", "alex/widget")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Offline preview only", result.stdout)
        self.assertIn("runr-general:", result.stdout)
        for command, args, expected in (
            ("runr", ["workflow", "alex/widget"], "single-job"),
            ("runr-colab", ["alex/widget", "--workflow"], "colab-widget"),
        ):
            output = subprocess.check_output(
                [self.bin / command, *args], cwd=self.home, text=True
            )
            self.assertIn(expected, output)

    def test_unrelated_command_blocks_install_without_replacing_it(self):
        self.bin.mkdir(parents=True)
        existing = self.bin / "runr-colab"
        existing.write_text("local tool")
        result = self.install()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("runr-colab", result.stderr)
        self.assertEqual(existing.read_text(), "local tool")
        self.assertFalse((self.bin / "runr").exists())

    def test_installed_commands_keep_user_pools_across_reinstalls(self):
        config = self.home / ".config/runr/pools.json"
        config.parent.mkdir(parents=True)
        config.write_text('{"web":{"repo":"alex/shop","image":"browser"}}')
        for _ in range(2):
            result = self.install("setup", "build-host", "--pool", "web")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("runr-browser:", result.stdout)
            self.assertIn("alex/shop", result.stdout)

    def test_incomplete_update_keeps_the_previous_install(self):
        first = self.install()
        self.assertEqual(first.returncode, 0, first.stderr)
        self._build_archive(("runr", "colab/colab-runner"))
        failed = self.install()
        self.assertNotEqual(failed.returncode, 0)
        output = subprocess.check_output(
            [self.bin / "runr", "workflow", "alex/widget"], text=True, cwd=self.home
        )
        self.assertIn("single-job", output)

    def test_checksum_mismatch_refuses_install(self):
        self._build_archive(ARCHIVE_ENTRIES, bad_checksum=True)
        result = self.install()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("checksum", result.stderr.lower())
        self.assertFalse((self.bin / "runr").exists())

    def test_upgrade_prunes_previous_version_directory_and_uninstall_cleans_up(self):
        first = self.install()
        self.assertEqual(first.returncode, 0, first.stderr)
        lib = self.home / ".local/lib/runr"
        first_target = (lib / "current").readlink()
        extra = self.home / "marker.txt"
        extra.write_text("v2")
        with tarfile.open(self.archive, "w:gz") as bundle:
            for name in ARCHIVE_ENTRIES:
                bundle.add(ROOT / name, arcname=f"runr-v0.1.0/{name}")
            bundle.add(extra, arcname="runr-v0.1.0/marker.txt")
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.checksums.write_text(f"{digest}  runr-v0.1.0.tar.gz\n")

        second = self.install()
        self.assertEqual(second.returncode, 0, second.stderr)
        second_target = (lib / "current").readlink()
        self.assertNotEqual(first_target, second_target)
        self.assertFalse((lib / first_target).exists())

        removed = subprocess.run(
            [self.bin / "runr", "uninstall"],
            cwd=self.home,
            env={"HOME": str(self.home), "PATH": f"{self.home}:/usr/bin:/bin"},
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(removed.returncode, 0, removed.stderr)
        self.assertFalse((self.bin / "runr").exists())
        self.assertFalse(lib.exists())

    def test_setup_prints_a_command_that_works_outside_a_checkout(self):
        ssh_stub = self.home / "ssh"
        ssh_stub.write_text("""#!/bin/sh
if grep -q 'table inet ci_guard'; then
    echo prepared
else
    echo '{"arch":"x86_64","docker":true,"cpu":4,"ram_gib":8,"disk_gib":12}'
fi
""")
        ssh_stub.chmod(0o700)
        result = self.install("setup", "build-host", "--pool", "alex/widget", "--apply")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            shlex.split(result.stdout.splitlines()[-1]),
            [str(self.bin / "runr"), "remote", "alex/widget", "build-host"],
        )
