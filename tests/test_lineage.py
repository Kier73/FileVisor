"""Recovery-lineage authority and rollback-detection tests."""
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from filevisor.artifacts import ArtifactStore
from filevisor.journal import JournalWriter
from filevisor.operations import OperationLedger
from filevisor.recovery import RecoveryEnvelope
from filevisor.sessions import SessionCheckpointStore
from filevisor.lineage import (
    RecoveryLineage,
    RecoveryLineageConflict,
    RecoveryLineageError,
    RecoveryLineageHead,
    SQLiteRecoveryLineageAuthority,
)

GENESIS = "d" * 64
MEMBERSHIP = "e" * 64
BACKEND = "f" * 64


class RecoveryLineageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.writer = JournalWriter(self.root / "events.fvjr", self.root / "events.fvji")
        self.addCleanup(self.writer.close)
        self.artifacts = ArtifactStore(self.root / "artifacts")
        self.ledger = OperationLedger(self.writer, self.artifacts)
        self.sessions = SessionCheckpointStore(self.artifacts)
        self.authority = SQLiteRecoveryLineageAuthority(
            self.root / "authority.sqlite",
            machine_id="filevisor-runtime-a",
            incarnation=1,
            owner_term=1,
            membership_digest=MEMBERSHIP,
            genesis_digest=GENESIS,
        )
        self.lineage = RecoveryLineage(
            self.authority,
            machine_id="filevisor-runtime-a",
            incarnation=1,
            owner_term=1,
            membership_digest=MEMBERSHIP,
            genesis_digest=GENESIS,
        )

    def envelope(self, session_id, snapshot, logical_time):
        return RecoveryEnvelope.capture(
            session_store=self.sessions,
            ledger=self.ledger,
            session_id=session_id,
            interpreter="duckdb.parquet",
            backend_fingerprint=BACKEND,
            snapshot=snapshot,
            source_pins=(),
            cursors={"step": logical_time},
            logical_time=logical_time,
        )

    def test_seal_is_idempotent_and_stale_valid_checkpoint_is_rejected(self):
        first = self.envelope("session-1", b"snapshot-1", 0)
        head_one = self.lineage.seal(first)
        self.assertEqual(head_one.generation, 1)
        self.assertEqual(self.lineage.seal(first), head_one)
        self.assertEqual(self.lineage.verify(first), head_one)

        self.ledger.prepare("query", "operation-1", {"query": "SELECT 1"}, logical_time=1)
        second = self.envelope("session-1", b"snapshot-2", 1)
        head_two = self.lineage.seal(second)
        self.assertEqual(head_two.generation, 2)
        self.assertEqual(head_two.previous_head_digest, head_one.head_digest)
        self.assertGreater(head_two.journal_sequence, head_one.journal_sequence)
        self.assertEqual(self.lineage.verify(second), head_two)
        with self.assertRaises(RecoveryLineageConflict):
            self.lineage.verify(first)
        with self.assertRaises(RecoveryLineageConflict):
            self.lineage.seal(first)

    def test_authority_refuses_stale_compare_and_swap(self):
        first = self.envelope("session-1", b"snapshot-1", 0)
        head_one = self.lineage.seal(first)
        self.ledger.prepare("query", "operation-1", {"query": "SELECT 1"}, logical_time=1)
        second = self.envelope("session-1", b"snapshot-2", 1)
        head_two = self.lineage.seal(second)

        with self.assertRaises(RecoveryLineageConflict):
            self.authority.compare_and_swap(GENESIS, head_one)
        self.assertEqual(self.authority.read_head(), head_two)

    def test_two_concurrent_candidates_cannot_both_advance_same_head(self):
        first = self.envelope("session-1", b"snapshot-1", 0)
        self.lineage.seal(first)
        self.ledger.prepare("query", "operation-1", {"query": "SELECT 1"}, logical_time=1)
        second_a = self.envelope("session-a", b"snapshot-a", 1)
        second_b = self.envelope("session-b", b"snapshot-b", 1)
        head = self.authority.read_head()
        candidates = [
            RecoveryLineageHead.create(
                machine_id="filevisor-runtime-a",
                incarnation=1,
                owner_term=1,
                membership_digest=MEMBERSHIP,
                generation=2,
                journal_sequence=item.session.journal.sequence,
                previous_head_digest=head.head_digest,
                envelope_digest=item.envelope_digest,
            )
            for item in (second_a, second_b)
        ]

        def advance(candidate):
            try:
                return self.authority.compare_and_swap(head.head_digest, candidate)
            except RecoveryLineageConflict:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(advance, candidates))
        self.assertEqual(sum(item is not None for item in results), 1)
        self.assertEqual(self.authority.read_head(), next(item for item in results if item is not None))

    def test_authority_identity_and_term_are_fixed(self):
        with self.assertRaises(RecoveryLineageError):
            SQLiteRecoveryLineageAuthority(
                self.root / "authority.sqlite",
                machine_id="different-machine",
                incarnation=1,
                owner_term=1,
                membership_digest=MEMBERSHIP,
                genesis_digest=GENESIS,
            )
        self.lineage.seal(self.envelope("session-1", b"snapshot-1", 0))
        wrong_term = RecoveryLineage(
            self.authority,
            machine_id="filevisor-runtime-a",
            incarnation=1,
            owner_term=2,
            membership_digest=MEMBERSHIP,
            genesis_digest=GENESIS,
        )
        with self.assertRaises(RecoveryLineageError):
            wrong_term.read_head()

    def test_stored_history_tampering_is_detected(self):
        envelope = self.envelope("session-1", b"snapshot-1", 0)
        self.lineage.seal(envelope)
        connection = sqlite3.connect(self.root / "authority.sqlite")
        try:
            connection.execute(
                "UPDATE lineage_history SET envelope_digest=? WHERE generation=1",
                ("a" * 64,),
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(RecoveryLineageError):
            self.authority.read_head()

    def test_head_snapshot_round_trip_and_digest_validation(self):
        envelope = self.envelope("session-1", b"snapshot-1", 0)
        head = self.lineage.seal(envelope)
        self.assertEqual(RecoveryLineageHead.from_dict(head.to_dict()), head)
        altered = head.to_dict()
        altered["generation"] = 9
        with self.assertRaises(RecoveryLineageError):
            RecoveryLineageHead.from_dict(altered)


if __name__ == "__main__":
    unittest.main()
