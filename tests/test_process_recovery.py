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


    def test_hard_killed_prepared_operation_retries_once_and_stays_published(self):
        root = Path(__file__).resolve().parents[1]
        worker = root / "tests" / "helpers" / "filevisor_crash_worker.py"
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            child = subprocess.Popen(
                [sys.executable, str(worker), "prepare-only", str(state)],
                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker = state / "prepared.marker"
            deadline = time.monotonic() + 20
            try:
                while time.monotonic() < deadline and not marker.exists():
                    if child.poll() is not None:
                        stdout, stderr = child.communicate(timeout=2)
                        self.fail(f"prepared worker exited early: {stdout}\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(marker.exists(), "child did not persist PREPARED operation state")
                import json
                prepared = json.loads((state / "prepared.json").read_text(encoding="utf-8"))
                self.assertEqual(marker.read_text(encoding="utf-8"), prepared["operation_id"])
                self.assertFalse((state / "backend.calls").exists())
                child.kill()
                child.wait(timeout=5)
                child.communicate(timeout=5)
                self.assertNotEqual(child.returncode, 0)
                self.assertFalse((state / "backend.calls").exists())

                retried = subprocess.run(
                    [sys.executable, str(worker), "retry-prepared", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(retried.returncode, 0, retried.stdout + "\n" + retried.stderr)
                self.assertEqual((state / "restored.result").read_text(encoding="utf-8"), "answer=84")
                self.assertEqual((state / "backend.calls").read_text(encoding="utf-8"), "1")

                inspected = subprocess.run(
                    [sys.executable, str(worker), "inspect-published", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(inspected.returncode, 0, inspected.stdout + "\n" + inspected.stderr)
                self.assertEqual(
                    (state / "published.inspected").read_text(encoding="utf-8"),
                    prepared["operation_id"],
                )
                self.assertEqual((state / "backend.calls").read_text(encoding="utf-8"), "1")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)



    def test_hard_kill_after_retained_observation_reuses_evidence_before_commit(self):
        root = Path(__file__).resolve().parents[1]
        worker = root / "tests" / "helpers" / "filevisor_crash_worker.py"
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            child = subprocess.Popen(
                [sys.executable, str(worker), "prepare-observed", str(state)],
                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker = state / "observed-prepared.marker"
            deadline = time.monotonic() + 20
            try:
                while time.monotonic() < deadline and not marker.exists():
                    if child.poll() is not None:
                        stdout, stderr = child.communicate(timeout=2)
                        self.fail(f"observation worker exited early: {stdout}\\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(marker.exists(), "child did not persist the retained observation")
                import json
                metadata = json.loads(
                    (state / "observed-prepared.json").read_text(encoding="utf-8")
                )
                self.assertEqual(marker.read_text(encoding="utf-8"), metadata["record_digest"])
                self.assertFalse((state / "backend.calls").exists())
                child.kill()
                child.wait(timeout=5)
                child.communicate(timeout=5)
                self.assertNotEqual(child.returncode, 0)
                self.assertFalse((state / "backend.calls").exists())

                resumed = subprocess.run(
                    [sys.executable, str(worker), "resume-observed", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(resumed.returncode, 0, resumed.stdout + "\\n" + resumed.stderr)
                self.assertEqual((state / "restored.result").read_text(encoding="utf-8"), "answer=84")
                self.assertEqual((state / "backend.calls").read_text(encoding="utf-8"), "1")

                inspected = subprocess.run(
                    [sys.executable, str(worker), "inspect-published", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(inspected.returncode, 0, inspected.stdout + "\\n" + inspected.stderr)
                self.assertEqual(
                    (state / "published.inspected").read_text(encoding="utf-8"),
                    metadata["operation_id"],
                )
                self.assertEqual((state / "backend.calls").read_text(encoding="utf-8"), "1")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)



if __name__ == "__main__":
    unittest.main()
