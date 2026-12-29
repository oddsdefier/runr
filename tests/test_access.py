import subprocess
import unittest

from runr.permanent import install as permanent_install


class Access(unittest.TestCase):
    def test_phases(self):
        calls = []
        permanent_install.secure("ubuntu@203.0.113.8", "100.80.1.2", calls.append)
        self.assertEqual(
            [c[-1].split()[-2] for c in calls], ["prepare", "confirm", "verify"]
        )
        for argv in calls:
            self.assertEqual(argv[:3], ["tailscale", "ssh", "ubuntu@100.80.1.2"])
            self.assertTrue(argv[-1].startswith("sudo -n bash"))
            self.assertNotIn("# VERIFY_SCRIPT", argv[-1])
            subprocess.run(["bash", "-n"], input=argv[-1], text=True, check=True)

    def test_connection_failure(self):
        calls = []

        def run(argv):
            calls.append(argv)
            if len(calls) == 2:
                raise ConnectionError

        with self.assertRaises(ConnectionError):
            permanent_install.secure("root@203.0.113.8", "100.80.1.2", run)
        self.assertEqual(len(calls), 2)
        self.assertIn("--on-active=180s", calls[0][-1])
