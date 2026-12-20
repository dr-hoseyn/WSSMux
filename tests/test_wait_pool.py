"""Fast checks for publication freshness, restarts and interrupted readiness."""
import json
from pathlib import Path
import runpy
import subprocess
import unittest
from unittest.mock import patch

wait = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/wait_pool.py"))["wait"]


def report(stamp, carriers=4, pid=10, reconnects=0):
    data = dict(wssmux=True, state="running", pid=pid, unix=stamp,
                reconnects=reconnects, carriers=carriers)
    return subprocess.CompletedProcess([], 0, json.dumps(data).encode())


class GateTests(unittest.TestCase):
    def check_sequence(self, results):
        with patch("subprocess.run", side_effect=results) as run, patch("time.sleep"):
            self.assertEqual(wait("bin", "config", 4, 10), 5)
            self.assertEqual(run.call_count, len(results))

    def test_require_distinct_publications(self):
        self.check_sequence([report(1), report(1), report(2, 5)])

    def test_require_continuity(self):
        for event in [report(2, 3), report(2, pid=11), report(2, reconnects=1),
                      report(2, "4"), subprocess.TimeoutExpired("bin", 1),
                      subprocess.CompletedProcess([], 1, b""),
                      subprocess.CompletedProcess([], 0, b"{}"),
                      subprocess.CompletedProcess([], 0, b"invalid")]:
            with self.subTest(event=event):
                self.check_sequence([report(1), event, report(3), report(4, 5)])

    def test_never_accept_stale_snapshots(self):
        with patch("subprocess.run", return_value=report(1)), patch("time.sleep"), \
                patch("time.monotonic", side_effect=range(30)):
            self.assertIsNone(wait("bin", "config", 4, 10))


if __name__ == "__main__":
    unittest.main()
