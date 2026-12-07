import tempfile
import unittest
from pathlib import Path

from filevisor.artifacts import ArtifactStore
from filevisor.contracts import RevisionPin, SourceChangedError
from filevisor.journal import JournalReader, JournalWriter
from filevisor.operations import OperationLedger
from filevisor.recovery import RecoveryEnvelope, RecoveryEnvelopeError, classify_recovery_obstruction
from filevisor.sessions import SessionCheckpointStore, SessionCheckpointError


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
