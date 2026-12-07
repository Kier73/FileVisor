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



    def test_hard_kill_after_sink_delivery_retries_idempotently_before_ack(self):
        root = Path(__file__).resolve().parents[1]
        worker = root / "tests" / "helpers" / "filevisor_crash_worker.py"
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            first = subprocess.Popen(
                [sys.executable, str(worker), "prepare-delivery", str(state)],
                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            first_marker = state / "delivery.prepared.marker"
            deadline = time.monotonic() + 20
            second = None
            try:
                while time.monotonic() < deadline and not first_marker.exists():
                    if first.poll() is not None:
                        stdout, stderr = first.communicate(timeout=2)
                        self.fail(f"delivery prepare worker exited early: {stdout}\\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(first_marker.exists(), "committed delivery cut was not persisted")
                operation_id = first_marker.read_text(encoding="utf-8")
                self.assertEqual((state / "delivery.backend.calls").read_text(encoding="utf-8"), "1")
                first.kill()
                first.wait(timeout=5)
                first.communicate(timeout=5)
                self.assertNotEqual(first.returncode, 0)

                second = subprocess.Popen(
                    [sys.executable, str(worker), "deliver-then-wait", str(state)],
                    cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                sink_marker = state / "delivery.sink.marker"
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline and not sink_marker.exists():
                    if second.poll() is not None:
                        stdout, stderr = second.communicate(timeout=2)
                        self.fail(f"first delivery worker exited early: {stdout}\\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(sink_marker.exists(), "external sink did not durably accept the result")
                sink_path = state / "deliveries" / f"{operation_id}.result"
                self.assertEqual(sink_path.read_bytes(), b"answer=42")
                self.assertEqual((state / "delivery.attempts").read_text(encoding="utf-8"), "1")
                second.kill()
                second.wait(timeout=5)
                second.communicate(timeout=5)
                self.assertNotEqual(second.returncode, 0)

                acknowledged = subprocess.run(
                    [sys.executable, str(worker), "acknowledge-delivery", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(
                    acknowledged.returncode, 0, acknowledged.stdout + "\\n" + acknowledged.stderr
                )
                self.assertEqual((state / "delivery.ack.marker").read_text(encoding="utf-8"), operation_id)
                self.assertEqual((state / "delivery.attempts").read_text(encoding="utf-8"), "2")
                self.assertEqual(sink_path.read_bytes(), b"answer=42")

                inspected = subprocess.run(
                    [sys.executable, str(worker), "inspect-delivery", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(inspected.returncode, 0, inspected.stdout + "\\n" + inspected.stderr)
                self.assertEqual((state / "delivery.inspected").read_text(encoding="utf-8"), operation_id)
                self.assertEqual((state / "delivery.backend.calls").read_text(encoding="utf-8"), "1")
                self.assertEqual(len(list((state / "deliveries").glob("*.result"))), 1)
            finally:
                if first.poll() is None:
                    first.kill()
                    first.wait(timeout=5)
                if second is not None and second.poll() is None:
                    second.kill()
                    second.wait(timeout=5)



    def test_hard_kill_after_artifact_publication_collects_only_unreferenced_object(self):
        root = Path(__file__).resolve().parents[1]
        worker = root / "tests" / "helpers" / "filevisor_crash_worker.py"
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            child = subprocess.Popen(
                [sys.executable, str(worker), "prepare-orphan", str(state)],
                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker = state / "orphan.marker"
            deadline = time.monotonic() + 20
            try:
                while time.monotonic() < deadline and not marker.exists():
                    if child.poll() is not None:
                        stdout, stderr = child.communicate(timeout=2)
                        self.fail(f"orphan worker exited early: {stdout}\\n{stderr}")
                    time.sleep(0.05)
                self.assertTrue(marker.exists(), "orphan object was not durably published")
                orphan_digest = marker.read_text(encoding="utf-8")
                self.assertEqual(len(orphan_digest), 64)
                child.kill()
                child.wait(timeout=5)
                child.communicate(timeout=5)
                self.assertNotEqual(child.returncode, 0)

                recovered = subprocess.run(
                    [sys.executable, str(worker), "recover-orphan", str(state)],
                    cwd=root, env=env, capture_output=True, text=True, timeout=20,
                )
                self.assertEqual(
                    recovered.returncode, 0, recovered.stdout + "\\n" + recovered.stderr
                )
                import json
                report = json.loads((state / "orphan.collection.json").read_text(encoding="utf-8"))
                self.assertEqual(report["orphan"]["sha256"], orphan_digest)
                self.assertEqual(report["dry_run_candidates"], [report["orphan"]])
                self.assertEqual(report["deleted"], [report["orphan"]])
                self.assertTrue((state / "orphan.recovered.marker").exists())
                referenced_digests = {item["sha256"] for item in report["referenced"]}
                self.assertNotIn(orphan_digest, referenced_digests)
                self.assertEqual(len(referenced_digests), 2)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)



if __name__ == "__main__":
    unittest.main()
