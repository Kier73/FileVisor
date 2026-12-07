"""Genuine process-death recovery at the committed-before-publication cut."""
from __future__ import annotations
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest


class FileVisorProcessRecoveryTests(unittest.TestCase):
    def test_hard_killed_process_replays_commit_without_backend_reentry(self):
        root = Path(__file__).resolve().parents[1]
        worker = root / "tests" / "helpers" / "filevisor_crash_worker.py"
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            child = subprocess.Popen(
                [sys.executable, str(worker), "prepare", str(state)],
                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker = state / "durable.marker"
            deadline = time.monotonic() + 20
            try:
                while time.monotonic() < deadline and not marker.exists():
                    if child.poll() is not None:
                        stdout, stderr = child.communicate(timeout=2)
                        self.fail(f"prepare worker exited early: {stdout}\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(marker.exists(), "child did not publish its durable recovery marker")
                marker_digest = marker.read_text(encoding="utf-8")
                self.assertEqual(len(marker_digest), 64)
                import json
                envelope_payload = json.loads((state / "recovery.json").read_text(encoding="utf-8"))
                self.assertEqual(marker_digest, envelope_payload["envelope_digest"])
                self.assertTrue((state / "recovery.json").exists())
                self.assertEqual((state / "backend.calls").read_text(), "1")
                child.kill()
                child.wait(timeout=5)
                child.communicate(timeout=5)  # close the supervisor's pipe handles
                self.assertNotEqual(child.returncode, 0)
                restored = subprocess.run(
                    [sys.executable, str(worker), "restore", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(restored.returncode, 0, restored.stdout + "\n" + restored.stderr)
                self.assertEqual((state / "restored.result").read_text(), "answer=42")
                self.assertEqual((state / "backend.calls").read_text(), "1")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
