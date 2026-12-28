import ast
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class PinsAndBoundaries(unittest.TestCase):
    def test_all_pinned_versions_and_hashes_match_manifest(self):
        result = subprocess.run(
            [sys.executable, "-B", str(ROOT / "scripts/sync-pins.py"), "--check"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)

    def test_worker_module_has_zero_internal_imports(self):
        tree = ast.parse((ROOT / "src/runr/worker.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(
                        alias.name.startswith("runr"),
                        f"worker.py must stay standalone, found import {alias.name}",
                    )
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(
                    node.level, 0, "worker.py must not use relative imports"
                )
                self.assertFalse(
                    (node.module or "").startswith("runr"),
                    f"worker.py must stay standalone, found from {node.module}",
                )
