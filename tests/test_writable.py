import tempfile
import unittest
from pathlib import Path

from filevisor.contracts import PolicyError, ResourceBudget
from filevisor.writable import (
    LocalFileCASAddressSpace,
    WriteConflictError,
    WriteReplayError,
)


class CrashAfterReplace(LocalFileCASAddressSpace):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_once = True

    def _after_target_replace(self, target, record):
        if self.fail_once:
            self.fail_once = False
            raise RuntimeError("simulated process loss after atomic target replacement")


class CrashBeforeReplace(LocalFileCASAddressSpace):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_once = True

    def _atomic_replace(self, target, payload, operation_id):
        if self.fail_once:
            self.fail_once = False
            raise RuntimeError("simulated process loss before target replacement")
        return super()._atomic_replace(target, payload, operation_id)


class LocalFileCASAddressSpaceTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name)
        (self.root / "state.json").write_bytes(b'{"counter":0}')
        self.budget = ResourceBudget(
            max_bytes=1024,
            max_total_bytes=8192,
            max_requests=64,
            max_memory_bytes=1024,
            timeout_seconds=10,
        )
        self.store = LocalFileCASAddressSpace(self.root, budget=self.budget)

    def tearDown(self):
        self.tempdir.cleanup()

    def test_describe_and_cas_write_return_strong_content_revision(self):
        before = self.store.describe("state.json")
        self.assertEqual(before.revision_strength, "strong")
        self.assertFalse(before.range_advertised)
        payload = b'{"counter":1}'
        operation_id = "a" * 64
        new_revision = self.store.write(
            before.locator, payload,
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        after = self.store.describe("state.json")
        self.assertEqual(after.revision_id, new_revision)
        self.assertNotEqual(after.revision_id, before.revision_id)
        self.assertEqual(self.store.read(after.locator), payload)

    def test_replay_with_same_operation_id_is_idempotent(self):
        before = self.store.describe("state.json")
        payload = b'{"counter":1}'
        operation_id = "b" * 64
        first = self.store.write(
            before.locator, payload,
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        bytes_after_first = self.store.bytes_transferred
        second = self.store.write(
            before.locator, payload,
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        self.assertEqual(first, second)
        self.assertEqual(self.store.bytes_transferred, bytes_after_first)

    def test_reusing_operation_id_with_different_payload_is_rejected(self):
        before = self.store.describe("state.json")
        operation_id = "c" * 64
        self.store.write(
            before.locator, b'{"counter":1}',
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        with self.assertRaises(WriteReplayError):
            self.store.write(
                before.locator, b'{"counter":2}',
                expected_revision=before.revision_id,
                idempotency_key=operation_id,
            )

    def test_stale_revision_is_rejected(self):
        before = self.store.describe("state.json")
        self.store.write(
            before.locator, b'{"counter":1}',
            expected_revision=before.revision_id,
            idempotency_key="d" * 64,
        )
        with self.assertRaises(WriteConflictError):
            self.store.write(
                before.locator, b'{"counter":2}',
                expected_revision=before.revision_id,
                idempotency_key="e" * 64,
            )

    def test_prepared_write_recovers_after_crash_before_target_replace(self):
        store = CrashBeforeReplace(self.root, budget=self.budget)
        before = store.describe("state.json")
        payload = b'{"counter":3}'
        operation_id = "f" * 64
        with self.assertRaises(RuntimeError):
            store.write(
                before.locator, payload,
                expected_revision=before.revision_id,
                idempotency_key=operation_id,
            )
        self.assertEqual((self.root / "state.json").read_bytes(), b'{"counter":0}')
        revision = store.write(
            before.locator, payload,
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        self.assertEqual(store.describe("state.json").revision_id, revision)
        self.assertEqual((self.root / "state.json").read_bytes(), payload)

    def test_prepared_write_recovers_after_crash_after_target_replace(self):
        store = CrashAfterReplace(self.root, budget=self.budget)
        before = store.describe("state.json")
        payload = b'{"counter":4}'
        operation_id = "0" * 64
        with self.assertRaises(RuntimeError):
            store.write(
                before.locator, payload,
                expected_revision=before.revision_id,
                idempotency_key=operation_id,
            )
        self.assertEqual((self.root / "state.json").read_bytes(), payload)
        revision = store.write(
            before.locator, payload,
            expected_revision=before.revision_id,
            idempotency_key=operation_id,
        )
        self.assertEqual(store.describe("state.json").revision_id, revision)

    def test_path_escape_symlink_and_journal_directory_are_rejected(self):
        outside = self.root.parent / (self.root.name + "-outside")
        outside.write_text("outside", encoding="utf-8")
        try:
            with self.assertRaises(PolicyError):
                self.store.describe("../outside")
            with self.assertRaises(PolicyError):
                self.store.describe(".filevisor-write-ops/secret.json")
            try:
                (self.root / "escape").symlink_to(outside)
            except OSError as exc:
                if getattr(exc, "winerror", None) != 1314:
                    raise
            else:
                with self.assertRaises(PolicyError):
                    self.store.describe("escape")
        finally:
            outside.unlink(missing_ok=True)

    def test_locator_parent_traversal_cannot_bypass_reserved_journal(self):
        before = self.store.describe("state.json")
        op_id = "2" * 64
        self.store.write(
            before.locator, b'{"counter":9}',
            expected_revision=before.revision_id,
            idempotency_key=op_id,
        )
        journal_bypass = before.locator.replace(
            "/state.json", f"/sub/../.filevisor-write-ops/{op_id}.json",
        )
        with self.assertRaises(PolicyError):
            self.store.read(journal_bypass)
        direct_journal = before.locator.replace(
            "/state.json", f"/.filevisor-write-ops/{op_id}.json",
        )
        with self.assertRaises(PolicyError):
            self.store.read(direct_journal)
        dotdot_regular = before.locator.replace("/state.json", "/sub/../state.json")
        with self.assertRaises(PolicyError):
            self.store.read(dotdot_regular)

    def test_payload_budget_is_enforced(self):
        small = LocalFileCASAddressSpace(
            self.root,
            budget=ResourceBudget(
                max_bytes=2, max_total_bytes=10, max_requests=10,
                max_memory_bytes=2, timeout_seconds=10,
            ),
        )
        before = small.describe("state.json")
        with self.assertRaises(PolicyError):
            small.write(
                before.locator, b"too large",
                expected_revision=before.revision_id,
                idempotency_key="1" * 64,
            )


if __name__ == "__main__":
    unittest.main()
