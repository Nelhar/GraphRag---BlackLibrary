"""Offline conformance checks; run from any directory in a full Git checkout."""
import subprocess
import sys
import unittest
from pathlib import Path

TOOL = Path(__file__).with_name("verify_snapshot.py")
BASE = "997fdc80d2ca0b845db183df24c5c4a0989837a9"


class SnapshotTest(unittest.TestCase):
    def test_bl01_control(self):
        expected = [
            ([], "88 e3b144a7392ae7204ed21e2b0397e83cd60c9805483e53e6c4440dc6eff090f5"),
            (["--exclude", "BLACK_LIBRARY_VISION.md"],
             "87 482fb20b7575f1eccebe6e6361a3070547a9a2ecde5e5ab30033596c9c48f3da"),
        ]
        for args, digest in expected:
            with self.subTest(args=args):
                result = subprocess.run([sys.executable, "-B", str(TOOL), BASE, *args],
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.strip(), digest)

    def test_i22_manifest(self):
        import hashlib

        result = subprocess.run([sys.executable, "-B", str(TOOL),
                                 "e5b4eb90fc87591557e9e9fe40c3fd5d2800648c", "--i22-manifest"],
                                capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        paths = []
        total = hashlib.sha256()
        for line in result.stdout.split(b"\n")[:-1]:
            digest, path = line.split(b"  ", 1)
            paths.append(path)
            total.update(path + b"\0" + bytes.fromhex(digest.decode("ascii")))
        self.assertTrue(result.stdout.endswith(b"\n"))
        self.assertEqual(len(paths), 189)
        self.assertEqual(paths, sorted(set(paths)))
        self.assertEqual(total.hexdigest(), "1d3b8a55d6cf7d7a2a84d2554bcbc882d5c86eeda619a3f714a53f2f77bad7a9")

    def test_missing_path_fails_closed(self):
        result = subprocess.run([sys.executable, "-B", str(TOOL), BASE,
                                 "--exclude", "not-in-this-commit"], capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"unknown exclusion", result.stderr)


if __name__ == "__main__":
    unittest.main()
