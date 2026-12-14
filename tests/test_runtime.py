"""Tests for FileVisorRuntime and ExternalSpaceMount-compatible virtual handles."""
from __future__ import annotations

import hashlib
from pathlib import Path
import tempfile
import unittest

from filevisor import (
    ExternalSpaceMount,
    FileVisorRuntime,
    PolicyError,
    RecoveryLineageError,
    ResourceBudget,
    SourceChangedError,
)


class FileVisorRuntimeTests(unittest.TestCase):
    def test_handle_conforms_to_external_space_mount_and_enforces_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "sample.bin"
            payload = bytes(range(256)) * 16  # 4096 bytes
            data_file.write_bytes(payload)

            with FileVisorRuntime(root / "rt") as rt:
                handle = rt.mount(
                    "space:sample",
                    data_file,
                    budget=ResourceBudget(
                        max_bytes=512,
                        max_total_bytes=1024,
                        max_requests=4,
                        max_memory_bytes=512,
                    ),
                )
                self.assertIsInstance(handle, ExternalSpaceMount)
                self.assertEqual(handle.space_id, "space:sample")
                self.assertTrue(handle.locator.startswith("file://"))
                self.assertEqual(handle.total_bytes, len(payload))
                self.assertEqual(handle.pin().strength, "strong")

                window = handle.read_raw_window(128, 256)
                self.assertEqual(window, payload[128:384])
                self.assertEqual(handle.read_raw_window(0, 0), b"")

                with self.assertRaises(PolicyError):
                    handle.read_raw_window(0, 513)

    def test_fail_closed_on_source_pin_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "drift.bin"
            data_file.write_bytes(b"A" * 1024)

            with FileVisorRuntime(root / "rt") as rt:
                handle = rt.mount("space:drift", data_file, freshness="current")
                self.assertEqual(handle.read_raw_window(0, 16), b"A" * 16)

                # Mutate file content -> strong boundary pin must drift and fail closed.
                data_file.write_bytes(b"B" * 1024)
                with self.assertRaises(SourceChangedError) as ctx:
                    handle.read_raw_window(0, 16)
                obstruction = rt.diagnose_obstruction(ctx.exception)
                self.assertEqual(obstruction.code, "SOURCE_REVISION_CHANGED")
                self.assertEqual(obstruction.confidence, "observed")

    def test_retained_observation_reuse_across_restart_and_lineage_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_file = root / "state.bin"
            payload = b"0123456789abcdef" * 128  # 2048 bytes
            data_file.write_bytes(payload)
            rt_dir = root / "rt"
            fp = hashlib.sha256(b"vl.interpreter.v1").hexdigest()

            with FileVisorRuntime(rt_dir) as rt1:
                h1 = rt1.mount("space:state", data_file)
                obs1 = h1.read(64, 128, retain=True)
                self.assertEqual(obs1.data, payload[64:192])
                self.assertEqual(h1.source.request_count, 1)

                # Prepare & commit an operation so pending_publications is non-empty.
                op = rt1.operations.prepare(
                    namespace="vl.test",
                    idempotency_key="op-1",
                    descriptor={"op": "hash-window", "offset": 64, "length": 128},
                    logical_time=rt1._next_logical_time(),
                )
                rt1.operations.commit(
                    op.operation_id,
                    b'{"ok":true}',
                    logical_time=rt1._next_logical_time(),
                )

                env1, env1_path, head1 = rt1.checkpoint(
                    session_id="sess-1",
                    interpreter="vl-core",
                    backend_fingerprint=fp,
                    snapshot=b'{"cursor":192}',
                    cursors={"space:state": 192},
                )
                self.assertIsNotNone(head1)
                self.assertEqual(head1.generation, 1)

                # Advance a second checkpoint so env1 becomes stale.
                rt1.operations.publish(
                    op.operation_id,
                    logical_time=rt1._next_logical_time(),
                )
                env2, env2_path, head2 = rt1.checkpoint(
                    session_id="sess-1",
                    interpreter="vl-core",
                    backend_fingerprint=fp,
                    snapshot=b'{"cursor":256}',
                    cursors={"space:state": 256},
                )
                self.assertEqual(head2.generation, 2)

            # Reopen fresh runtime: stale env1 must be refused by lineage authority;
            # current env2 must restore cleanly and reuse retained window with 0 backing reads.
            with FileVisorRuntime(rt_dir) as rt2:
                h2 = rt2.mount("space:state", data_file)
                with self.assertRaises(RecoveryLineageError):
                    rt2.resume(env1_path, expected_backend_fingerprint=fp)

                receipt = rt2.resume(env2_path, expected_backend_fingerprint=fp)
                self.assertEqual(receipt.envelope_digest, env2.envelope_digest)
                self.assertEqual(receipt.snapshot, b'{"cursor":256}')
                self.assertEqual(receipt.pending_publications, ())
                self.assertEqual(receipt.lineage_head.generation, 2)
                self.assertEqual(receipt.to_dict()["snapshot_bytes"], 14)

                # Reading the previously retained [64, 192) window hits ObservationLedger
                # without incrementing backing source request_count.
                obs2 = h2.read(64, 128, retain=False, use_retained=True)
                self.assertEqual(obs2.data, payload[64:192])
                self.assertEqual(h2.source.request_count, 0)

    def test_explicit_budgeted_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "export_src.bin"
            payload = b"virtual-layer-bytes" * 64
            src.write_bytes(payload)
            dest = root / "out" / "materialized.bin"

            with FileVisorRuntime(root / "rt") as rt:
                handle = rt.mount("space:export", src)
                with self.assertRaises(PolicyError):
                    handle.export(dest, max_bytes=len(payload) - 1)
                self.assertFalse(dest.exists())

                report = rt.export("space:export", dest, max_bytes=len(payload))
                self.assertEqual(report["bytes_written"], len(payload))
                self.assertEqual(
                    report["sha256"], hashlib.sha256(payload).hexdigest()
                )
                self.assertEqual(dest.read_bytes(), payload)


if __name__ == "__main__":
    unittest.main()
