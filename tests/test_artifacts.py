import hashlib
import tempfile
import unittest
from pathlib import Path

from filevisor.artifacts import (
    ArtifactIntegrityError,
    ArtifactMissingError,
    ArtifactStoreError,
    ArtifactNotRetained,
    ArtifactQuotaExceeded,
    ArtifactStore,
    ObservationLedger,
    ObservationRecord,
    ObservationReuseError,
    iter_observation_records,
)
from filevisor.contracts import ObservationReceipt, RevisionPin
from filevisor.journal import JournalReader, JournalWriter


DATA = b"selected remote byte window"


def make_receipt(data=DATA, *, strength="strong"):
    start = 128
    return ObservationReceipt.create(
        source_id="a" * 64,
        revision_id="b" * 64,
        locator={"start": start, "end": start + len(data) - 1},
        result_digest=hashlib.sha256(data).hexdigest(),
        epistemic_status="exact",
        evidence_scope="verified-range",
        resources={"bytes_read": len(data), "requests": 1},
        revision_strength=strength,
    )


class ArtifactStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = ArtifactStore(self.root / "artifacts")

    def test_content_addressing_deduplicates_identical_bytes(self):
        first = self.store.put(DATA)
        second = self.store.put(DATA)
        self.assertEqual(first, second)
        self.assertEqual(first.sha256, hashlib.sha256(DATA).hexdigest())
        self.assertEqual(self.store.get(first), DATA)
        self.assertEqual(self.store.used_bytes, len(DATA))

    def test_missing_object_is_distinguished(self):
        ref = self.store.put(DATA)
        path = self.store._path_for(ref.sha256)
        path.unlink()
        with self.assertRaises(ArtifactMissingError):
            self.store.get(ref)

    def test_tampered_object_is_refused(self):
        ref = self.store.put(DATA)
        self.store._path_for(ref.sha256).write_bytes(b"tampered")
        with self.assertRaises(ArtifactIntegrityError):
            self.store.get(ref)

    def test_object_and_total_quotas_are_enforced(self):
        store = ArtifactStore(
            self.root / "limited",
            max_object_bytes=4,
            max_total_bytes=8,
        )
        with self.assertRaises(ArtifactQuotaExceeded):
            store.put(b"12345")
        first = store.put(b"1234")
        store.put(b"5678")
        self.assertEqual(store.used_bytes, 8)
        self.assertEqual(store.put(b"1234"), first)
        with self.assertRaises(ArtifactQuotaExceeded):
            store.put(b"x")


    def test_gc_dry_run_reports_candidates_without_deleting(self):
        live = self.store.put(b"live-root")
        orphan = self.store.put(b"orphan-object")
        report = self.store.collect_unreferenced([live])
        self.assertTrue(report.dry_run)
        self.assertEqual(report.candidate_refs, (orphan,))
        self.assertEqual(report.deleted_refs, ())
        self.assertEqual(report.candidate_bytes, len(b"orphan-object"))
        self.assertEqual(self.store.get(live), b"live-root")
        self.assertEqual(self.store.get(orphan), b"orphan-object")

    def test_gc_requires_complete_catalogue_and_quiescence_before_sweep(self):
        live = self.store.put(b"live-root")
        orphan = self.store.put(b"orphan-object")
        with self.assertRaises(ArtifactStoreError):
            self.store.collect_unreferenced(
                [live], dry_run=False, catalog_complete=False,
                caller_asserts_quiescent=True,
            )
        with self.assertRaises(ArtifactStoreError):
            self.store.collect_unreferenced(
                [live], dry_run=False, catalog_complete=True,
                caller_asserts_quiescent=False,
            )
        self.assertEqual(self.store.get(orphan), b"orphan-object")

    def test_gc_sweeps_only_with_complete_catalogue_and_quiescence(self):
        live = self.store.put(b"live-root")
        orphan = self.store.put(b"orphan-object")
        report = self.store.collect_unreferenced(
            [live], dry_run=False, catalog_complete=True,
            caller_asserts_quiescent=True,
        )
        self.assertFalse(report.dry_run)
        self.assertEqual(report.deleted_refs, (orphan,))
        self.assertEqual(report.deleted_bytes, len(b"orphan-object"))
        self.assertEqual(self.store.get(live), b"live-root")
        with self.assertRaises(ArtifactMissingError):
            self.store.get(orphan)

    def test_gc_fails_closed_when_a_declared_live_root_is_missing_or_corrupt(self):
        live = self.store.put(b"live-root")
        orphan = self.store.put(b"orphan-object")
        self.store._path_for(live.sha256).write_bytes(b"tampered")
        with self.assertRaises(ArtifactIntegrityError):
            self.store.collect_unreferenced(
                [live], dry_run=False, catalog_complete=True,
                caller_asserts_quiescent=True,
            )
        self.assertTrue(self.store._path_for(orphan.sha256).exists())

    def test_gc_refuses_unexpected_catalogue_entries(self):
        (self.store.objects_dir / "zz").mkdir()
        (self.store.objects_dir / "zz" / "not-a-content-address").write_bytes(b"unknown")
        with self.assertRaises(ArtifactIntegrityError):
            self.store.collect_unreferenced([], dry_run=True)

    def test_non_bytes_are_rejected(self):
        with self.assertRaises(TypeError):
            self.store.put(bytearray(DATA))


class ObservationLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data_path = self.root / "events.fvjr"
        self.index_path = self.root / "events.fvji"
        self.writer = JournalWriter(self.data_path, self.index_path)
        self.addCleanup(self.writer.close)
        self.store = ArtifactStore(self.root / "artifacts")
        self.ledger = ObservationLedger(self.writer, self.store)
        self.receipt = make_receipt()

    def test_default_no_retention_records_receipt_but_not_payload(self):
        record = self.ledger.record(
            self.receipt, logical_time=1, data=DATA,
        )
        self.assertIsNone(record.artifact)
        self.assertEqual(self.store.used_bytes, 0)
        self.assertEqual(list((self.root / "artifacts" / "objects").rglob("*")), [])
        journal_bytes = self.data_path.read_bytes()
        self.assertNotIn(DATA, journal_bytes)
        with JournalReader(self.data_path, self.index_path) as reader:
            recovered = list(iter_observation_records(reader))
        self.assertEqual(recovered, [record])
        self.assertTrue(recovered[0].verify())

    def test_explicit_retention_stores_and_resolves_selected_window(self):
        record = self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        self.assertIsNotNone(record.artifact)
        self.assertEqual(self.store.get(record.artifact), DATA)
        pin = RevisionPin("a" * 64, "b" * 64, "strong")
        self.assertEqual(
            self.ledger.read_retained(record, current_revision=pin),
            DATA,
        )

    def test_mismatched_byte_interval_is_rejected_before_retention(self):
        malformed = ObservationReceipt.create(
            source_id=self.receipt.source_id,
            revision_id=self.receipt.revision_id,
            locator={
                "start": self.receipt.locator["start"],
                "end": self.receipt.locator["end"] - 1,
            },
            result_digest=self.receipt.result_digest,
            epistemic_status="exact",
            evidence_scope="verified-range",
            resources={"bytes_read": len(DATA), "requests": 1},
            revision_strength="strong",
        )
        with self.assertRaises(ObservationReuseError):
            self.ledger.record(
                malformed, logical_time=1, data=DATA, retain=True,
            )
        self.assertEqual(self.store.used_bytes, 0)

    def test_retention_is_rejected_when_data_or_store_is_missing(self):
        with self.assertRaises(ObservationReuseError):
            self.ledger.record(
                self.receipt, logical_time=1, retain=True,
            )
        ledger_without_store = ObservationLedger(self.writer)
        with self.assertRaises(ArtifactNotRetained):
            ledger_without_store.record(
                self.receipt, logical_time=2, data=DATA, retain=True,
            )

    def test_bytes_must_match_the_receipt_even_without_retention(self):
        with self.assertRaises(ObservationReuseError):
            self.ledger.record(
                self.receipt, logical_time=1, data=b"different",
            )
        self.assertEqual(self.store.used_bytes, 0)

    def test_stale_or_wrong_source_pins_cannot_reuse_artifacts(self):
        record = self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        stale = RevisionPin("a" * 64, "c" * 64, "strong")
        wrong_source = RevisionPin("d" * 64, "b" * 64, "strong")
        with self.assertRaises(ObservationReuseError):
            self.ledger.read_retained(record, current_revision=stale)
        with self.assertRaises(ObservationReuseError):
            self.ledger.read_retained(record, current_revision=wrong_source)

    def test_weak_revision_requires_explicit_permission(self):
        receipt = make_receipt(strength="weak")
        record = self.ledger.record(
            receipt, logical_time=1, data=DATA, retain=True,
        )
        pin = RevisionPin("a" * 64, "b" * 64, "weak")
        with self.assertRaises(ObservationReuseError):
            self.ledger.read_retained(record, current_revision=pin)
        self.assertEqual(
            self.ledger.read_retained(
                record, current_revision=pin, allow_weak_revision=True,
            ),
            DATA,
        )

    def test_unknown_revision_strength_is_never_reusable(self):
        receipt = make_receipt(strength="unknown")
        record = self.ledger.record(
            receipt, logical_time=1, data=DATA, retain=True,
        )
        pin = RevisionPin("a" * 64, "b" * 64, "unknown")
        with self.assertRaises(ObservationReuseError):
            self.ledger.read_retained(
                record, current_revision=pin, allow_weak_revision=True,
            )

    def test_missing_retained_artifact_is_not_mistaken_for_recoverable_state(self):
        record = self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        self.store._path_for(record.artifact.sha256).unlink()
        pin = RevisionPin("a" * 64, "b" * 64, "strong")
        with self.assertRaises(ArtifactMissingError):
            self.ledger.read_retained(record, current_revision=pin)

    def located_record(self, data, *, start, total_length, strength="strong", path="source.bin",
                       revision="b" * 64, logical_time=1):
        receipt = ObservationReceipt.create(
            source_id="a" * 64,
            revision_id=revision,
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
            revision_strength=strength,
        )
        return self.ledger.record(
            receipt, logical_time=logical_time, data=data, retain=True,
        )

    def test_read_covered_range_stitches_multiple_retained_windows(self):
        left = self.located_record(b"abcd", start=0, total_length=8)
        right = self.located_record(b"efgh", start=4, total_length=8, logical_time=2)
        pin = RevisionPin("a" * 64, "b" * 64, "strong", size=8)
        result = ObservationLedger.read_covered_range(
            [left, right], self.store, path="source.bin", start=2, length=4,
            current_revision=pin,
        )
        self.assertEqual(result[0], b"cdef")
        self.assertEqual(set(result[1]), {left.record_digest, right.record_digest})

    def test_read_covered_range_refuses_changed_revision_path_and_length(self):
        record = self.located_record(b"abcd", start=0, total_length=8)
        for path, revision, size in (
            ("other.bin", "b" * 64, 8),
            ("source.bin", "c" * 64, 8),
            ("source.bin", "b" * 64, 9),
        ):
            with self.subTest(path=path, revision=revision, size=size):
                pin = RevisionPin("a" * 64, revision, "strong", size=size)
                result = ObservationLedger.read_covered_range(
                    [record], self.store, path=path, start=0, length=4,
                    current_revision=pin,
                )
                self.assertIsNone(result)

    def test_read_covered_range_requires_weak_revision_opt_in_and_never_uses_unknown(self):
        weak = self.located_record(
            b"weak", start=0, total_length=8, strength="weak", logical_time=1
        )
        weak_pin = RevisionPin("a" * 64, "b" * 64, "weak", size=8)
        self.assertIsNone(ObservationLedger.read_covered_range(
            [weak], self.store, path="source.bin", start=0, length=4,
            current_revision=weak_pin,
        ))
        allowed = ObservationLedger.read_covered_range(
            [weak], self.store, path="source.bin", start=0, length=4,
            current_revision=weak_pin, allow_weak_revision=True,
        )
        self.assertEqual(allowed[0], b"weak")

        unknown = self.located_record(
            b"unkn", start=0, total_length=8, strength="unknown", logical_time=2
        )
        unknown_pin = RevisionPin("a" * 64, "b" * 64, "unknown", size=8)
        self.assertIsNone(ObservationLedger.read_covered_range(
            [unknown], self.store, path="source.bin", start=0, length=4,
            current_revision=unknown_pin, allow_weak_revision=True,
        ))

    def test_missing_retained_range_is_a_cache_miss_but_corruption_fails_closed(self):
        missing = self.located_record(b"abcd", start=0, total_length=8)
        self.store._path_for(missing.artifact.sha256).unlink()
        pin = RevisionPin("a" * 64, "b" * 64, "strong", size=8)
        self.assertIsNone(ObservationLedger.read_covered_range(
            [missing], self.store, path="source.bin", start=0, length=4,
            current_revision=pin,
        ))

        corrupt = self.located_record(b"efgh", start=4, total_length=8, logical_time=2)
        self.store._path_for(corrupt.artifact.sha256).write_bytes(b"altered")
        with self.assertRaises(ArtifactIntegrityError):
            ObservationLedger.read_covered_range(
                [corrupt], self.store, path="source.bin", start=4, length=4,
                current_revision=pin,
            )

    def test_conflicting_overlapping_retained_windows_are_refused(self):
        first = self.located_record(b"abcd", start=0, total_length=8)
        second = self.located_record(b"ZZef", start=2, total_length=8, logical_time=2)
        pin = RevisionPin("a" * 64, "b" * 64, "strong", size=8)
        with self.assertRaises(ObservationReuseError):
            ObservationLedger.read_covered_range(
                [first, second], self.store, path="source.bin", start=0, length=6,
                current_revision=pin,
            )


    def test_record_digest_detects_modified_metadata(self):
        record = self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        changed = record.to_dict()
        changed["record_digest"] = "0" * 64
        with self.assertRaises(ObservationReuseError):
            ObservationRecord.from_dict(changed)
        changed["record_digest"] = None
        with self.assertRaises(ObservationReuseError):
            ObservationRecord.from_dict(changed)

    def test_journal_record_contains_reference_not_source_payload(self):
        self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        self.writer.close()
        raw = self.data_path.read_bytes()
        self.assertNotIn(DATA, raw)
        with JournalReader(self.data_path, self.index_path) as reader:
            recovered = list(iter_observation_records(reader))
        self.assertEqual(recovered[0].artifact.sha256, hashlib.sha256(DATA).hexdigest())

    def test_observation_records_survive_checkpointed_journal_resume(self):
        retained = self.ledger.record(
            self.receipt, logical_time=1, data=DATA, retain=True,
        )
        checkpoint = self.writer.checkpoint()
        self.writer.append(2, {"kind": "uncommitted.tail"})
        self.writer.close()

        resumed = JournalWriter.resume(
            self.data_path, self.index_path, checkpoint,
        )
        self.addCleanup(resumed.close)
        resumed_ledger = ObservationLedger(
            resumed,
            ArtifactStore(self.root / "artifacts"),
        )
        pin = RevisionPin("a" * 64, "b" * 64, "strong")
        with JournalReader(self.data_path, self.index_path) as reader:
            recovered = list(iter_observation_records(reader))
        self.assertEqual(recovered, [retained])
        self.assertEqual(
            resumed_ledger.read_retained(recovered[0], current_revision=pin),
            DATA,
        )
        resumed_ledger.record(
            make_receipt(b"second window"),
            logical_time=3,
            data=b"second window",
        )
        with JournalReader(self.data_path, self.index_path) as reader:
            final_records = list(iter_observation_records(reader))
        self.assertEqual(len(final_records), 2)


if __name__ == "__main__":
    unittest.main()
