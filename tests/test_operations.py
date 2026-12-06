import tempfile
import unittest
from pathlib import Path
from filevisor.artifacts import ArtifactStore
from filevisor.journal import JournalReader,JournalWriter
from filevisor.operations import OperationLedger,OperationLedgerError,operation_identity

class OperationLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name); self.data=root/"journal.fvjr"; self.index=root/"journal.fvji"
        self.writer=JournalWriter(self.data,self.index); self.addCleanup(self.writer.close)
        self.artifacts=ArtifactStore(root/"objects")
        self.ledger=OperationLedger(self.writer,self.artifacts)
    def reopen(self):
        self.writer.close()
        return JournalReader(Path(self.temp.name)/"journal.fvjr",Path(self.temp.name)/"journal.fvji")
    def test_commit_recovery_republishes_result_without_execution(self):
        op=self.ledger.prepare("duckdb.query","request-42",{"sql":"SELECT 42"},logical_time=1)
        self.ledger.commit(op.operation_id,b"42",logical_time=2)
        checkpoint=self.writer.checkpoint()
        self.writer.append(3,{"kind":"uncommitted.tail"})
        self.writer.close()
        root=Path(self.temp.name)
        resumed=JournalWriter.resume(root/"journal.fvjr",root/"journal.fvji",checkpoint)
        self.addCleanup(resumed.close)
        with JournalReader(root/"journal.fvjr",root/"journal.fvji") as reader:
            recovered=OperationLedger.recover(reader,resumed,self.artifacts)
        self.assertEqual(recovered.pending_publications()[0].operation_id,op.operation_id)
        self.assertEqual(recovered.read_committed_result(op.operation_id),b"42")
        published=recovered.publish(op.operation_id,logical_time=4)
        self.assertEqual(published.status,"published")
        with JournalReader(root/"journal.fvjr",root/"journal.fvji") as reader:
            final=OperationLedger.recover(reader,resumed,self.artifacts)
        self.assertEqual(final._states[op.operation_id].status,"published")

    def test_idempotent_prepare_and_commit(self):
        first=self.ledger.prepare("query","key",{"query":"SELECT 1"},logical_time=1)
        second=self.ledger.prepare("query","key",{"query":"SELECT 1"},logical_time=2)
        self.assertEqual(first,second)
        a=self.ledger.commit(first.operation_id,b"1",logical_time=3)
        b=self.ledger.commit(first.operation_id,b"1",logical_time=4)
        self.assertEqual(a,b)
        with self.assertRaises(OperationLedgerError):
            self.ledger.commit(first.operation_id,b"2",logical_time=5)
    def test_key_cannot_be_reused_for_different_descriptor(self):
        self.ledger.prepare("query","same-key",{"query":"SELECT 1"},logical_time=1)
        with self.assertRaises(OperationLedgerError):
            self.ledger.prepare("query","same-key",{"query":"SELECT 2"},logical_time=2)
    def test_publish_requires_commit(self):
        op=self.ledger.prepare("query","key",{"query":"SELECT 1"},logical_time=1)
        with self.assertRaises(OperationLedgerError): self.ledger.publish(op.operation_id,logical_time=2)
    def test_result_is_not_embedded_in_journal(self):
        op=self.ledger.prepare("query","key",{"query":"SELECT 1"},logical_time=1)
        self.ledger.commit(op.operation_id,b"secret-result-bytes",logical_time=2)
        self.writer.close()
        raw=(Path(self.temp.name)/"journal.fvjr").read_bytes()
        self.assertNotIn(b"secret-result-bytes",raw)
    def test_operation_identity_is_stable(self):
        self.assertEqual(operation_identity("query","key"),operation_identity("query","key"))

if __name__=="__main__": unittest.main()
