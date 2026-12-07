import tempfile
import unittest
from pathlib import Path

from filevisor.artifacts import ArtifactStore, ObservationLedger
from filevisor.contracts import ObservationReceipt, RevisionPin, SourceChangedError, digest
from filevisor.journal import JournalReader, JournalWriter
from filevisor.operations import OperationLedger
from filevisor.recovery import RecoveryEnvelope, RecoveryEnvelopeError, classify_recovery_obstruction
from filevisor.sessions import SessionCheckpointStore, SessionCheckpointError
import hashlib


class RecoveryEnvelopeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data, self.index = self.root / "events.fvjr", self.root / "events.fvji"
        self.writer = JournalWriter(self.data, self.index)
        self.addCleanup(self.writer.close)
        self.artifacts = ArtifactStore(self.root / "artifacts")
        self.ledger = OperationLedger(self.writer, self.artifacts)
        self.sessions = SessionCheckpointStore(self.artifacts)
        self.backend = "c" * 64
        self.pin = RevisionPin("a" * 64, "b" * 64, "strong", etag='"v1"', size=4096)

    def capture(self):
        return RecoveryEnvelope.capture(session_store=self.sessions, ledger=self.ledger,
            session_id="session-1", interpreter="duckdb.parquet", backend_fingerprint=self.backend,
            snapshot=b"opaque-snapshot", source_pins=(self.pin,), cursors={"row": 10}, logical_time=7)

    def test_envelope_captures_one_journal_and_operation_cut(self):
        op = self.ledger.prepare("query", "key-1", {"sql": "SELECT 1"}, logical_time=1)
        self.ledger.commit(op.operation_id, b"result", logical_time=2)
        envelope = self.capture()
        restored = RecoveryEnvelope.from_dict(envelope.to_dict())
        self.assertEqual(restored, envelope)
        self.assertEqual(restored.session.journal.sequence, 2)
        self.assertEqual(restored.operations[0]["status"], "committed")
        self.writer.close()
        with JournalReader(self.data, self.index) as reader:
            resumed_writer = JournalWriter.resume(self.data, self.index, restored.session.journal)
            try:
                recovered = OperationLedger.recover(reader, resumed_writer, self.artifacts)
                self.assertTrue(restored.verify_against(reader, recovered))
            finally:
                resumed_writer.close()

    def test_envelope_refuses_journal_frontier_drift(self):
        envelope = self.capture()
        self.writer.append(8, {"kind": "later.event"})
        with self.assertRaises(RecoveryEnvelopeError):
            with JournalReader(self.data, self.index) as reader:
                envelope.verify_against(reader, self.ledger)

    def test_envelope_digest_detects_projection_tampering(self):
        payload = self.capture().to_dict()
        payload["operations"].append({"operation_id": "f" * 64, "descriptor_digest": "e" * 64,
            "descriptor": {}, "status": "committed", "result": None})
        with self.assertRaises(RecoveryEnvelopeError):
            RecoveryEnvelope.from_dict(payload)


    def _capture_with_reused_observation(self, *, retain=True, add_use=True):
        operation = self.ledger.prepare(
            "query", "observation-use",
            {"sql": "SELECT value FROM filevisor_source"},
            logical_time=1,
        )
        data = b"retained-window"
        source_id, revision_id = "1" * 64, "2" * 64
        path, start, total_length = "dataset.parquet", 5, 64
        receipt = ObservationReceipt.create(
            source_id=source_id,
            revision_id=revision_id,
            locator={
                "path": path,
                "start": start,
                "end": start + len(data) - 1,
                "total_length": total_length,
            },
            result_digest=hashlib.sha256(data).hexdigest(),
            epistemic_status="exact",
            evidence_scope="verified-range",
            resources={"bytes_read": len(data), "requests": 1},
            revision_strength="strong",
        )
        record = ObservationLedger(self.writer, self.artifacts).record(
            receipt, logical_time=2, data=data, retain=retain,
            operation_id=operation.operation_id,
        )
        if add_use:
            self.writer.append(3, {
                "kind": "duckdb.observation.reused",
                "operation_id": operation.operation_id,
                "use": {
                    "path": path,
                    "start": start,
                    "end": start + len(data) - 1,
                    "source_id": source_id,
                    "revision_id": revision_id,
                    "revision_strength": "strong",
                    "weak_revision_opt_in": False,
                    "record_digests": [record.record_digest],
                },
            })
        pin = RevisionPin(source_id, revision_id, "strong", size=total_length)
        envelope = RecoveryEnvelope.capture(
            session_store=self.sessions,
            ledger=self.ledger,
            session_id="session-observation",
            interpreter="duckdb.parquet",
            backend_fingerprint=self.backend,
            snapshot=b"opaque-observation-snapshot",
            source_pins=(pin,),
            cursors={"row": 1},
            logical_time=4 if add_use else 3,
        )
        return envelope, record

    def test_envelope_binds_observation_projections_and_resolves_used_artifact(self):
        envelope, record = self._capture_with_reused_observation()
        self.assertEqual(len(envelope.observations), 1)
        self.assertEqual(len(envelope.observation_uses), 1)
        self.writer.close()
        with JournalReader(self.data, self.index) as reader:
            self.assertTrue(envelope.verify_against(reader, self.ledger))
        self.assertEqual(envelope.observations[0]["record"]["record_digest"], record.record_digest)

    def test_envelope_refuses_missing_artifact_for_reused_observation(self):
        envelope, record = self._capture_with_reused_observation()
        self.artifacts._path_for(record.artifact.sha256).unlink()
        self.writer.close()
        with JournalReader(self.data, self.index) as reader:
            with self.assertRaises(RecoveryEnvelopeError):
                envelope.verify_against(reader, self.ledger)

    def test_envelope_does_not_require_unused_retained_artifact(self):
        envelope, record = self._capture_with_reused_observation(retain=True, add_use=False)
        self.assertIsNotNone(record.artifact)
        self.artifacts._path_for(record.artifact.sha256).unlink()
        self.writer.close()
        with JournalReader(self.data, self.index) as reader:
            self.assertTrue(envelope.verify_against(reader, self.ledger))



    def test_envelope_exports_snapshot_operation_and_observation_artifact_roots(self):
        envelope, record = self._capture_with_reused_observation()
        operation_id = envelope.operations[0]["operation_id"]
        self.ledger.commit(operation_id, b"committed-query-result", logical_time=5)
        enriched = RecoveryEnvelope.capture(
            session_store=self.sessions,
            ledger=self.ledger,
            session_id="session-observation",
            interpreter="duckdb.parquet",
            backend_fingerprint=self.backend,
            snapshot=b"opaque-observation-snapshot",
            source_pins=envelope.session.source_pins,
            cursors={"row": 2},
            logical_time=6,
        )
        roots = {ref.sha256: ref for ref in enriched.referenced_artifacts()}
        self.assertIn(enriched.session.snapshot.sha256, roots)
        self.assertIn(record.artifact.sha256, roots)
        result = enriched.operations[0]["result"]
        self.assertIsNotNone(result)
        self.assertIn(result["sha256"], roots)
        self.assertEqual(len(roots), 3)

    def test_legacy_v1_envelope_remains_readable(self):
        current = self.capture()
        body = {
            "schema": "filevisor.recovery-envelope.v1",
            "session": current.session.to_dict(),
            "operations": [dict(item) for item in current.operations],
        }
        legacy = RecoveryEnvelope.from_dict({
            **body,
            "envelope_digest": digest("filevisor.recovery-envelope.v1", body),
        })
        self.assertTrue(legacy.verify())
        self.assertEqual(legacy.to_dict()["schema"], "filevisor.recovery-envelope.v1")

    def test_typed_obstructions_are_open_vocabulary_and_diagnostic(self):
        changed = classify_recovery_obstruction(SourceChangedError("origin changed"))
        self.assertEqual(changed.code, "SOURCE_REVISION_CHANGED")
        self.assertEqual(changed.confidence, "observed")
        unknown = classify_recovery_obstruction(RuntimeError("new failure mode"))
        self.assertEqual(unknown.code, "UNCLASSIFIED.RUNTIMEERROR")
        self.assertEqual(unknown.confidence, "hypothesized")
        weak = classify_recovery_obstruction(SessionCheckpointError("weak revision needs explicit permission"))
        self.assertEqual(weak.code, "WEAK_REVISION_UNAUTHORIZED")
        self.assertTrue(changed.to_dict()["digest"])


if __name__ == "__main__":
    unittest.main()
