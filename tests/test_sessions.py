import tempfile
import unittest
from pathlib import Path
from filevisor.artifacts import ArtifactStore
from filevisor.contracts import RevisionPin
from filevisor.journal import JournalCheckpoint
from filevisor.sessions import SessionCheckpoint,SessionCheckpointError,SessionCheckpointStore

class SessionCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.artifacts=ArtifactStore(Path(self.temp.name)/"objects")
        self.store=SessionCheckpointStore(self.artifacts)
        self.journal=JournalCheckpoint.create(20,20,0,0,b"\0"*32)
        self.backend="c"*64
        self.pin=RevisionPin("a"*64,"b"*64,"strong",etag='"fixture-v1"',size=4096)
    def capture(self,**changes):
        values={"session_id":"query-session-1","interpreter":"duckdb.parquet",
          "backend_fingerprint":self.backend,"journal":self.journal,
          "snapshot":b"opaque interpreter snapshot","source_pins":(self.pin,),
          "cursors":{"result_row":128,"transport":{"next_byte":65536}},"logical_time":12}
        values.update(changes); return self.store.capture(**values)
    def test_capture_round_trip_and_restore(self):
        cp=self.capture(); recovered=SessionCheckpoint.from_dict(cp.to_dict())
        self.assertEqual(cp,recovered)
        self.assertEqual(self.store.restore_snapshot(recovered,backend_fingerprint=self.backend,
          current_source_pins=(self.pin,)),b"opaque interpreter snapshot")
    def test_source_revision_change_refuses_restore(self):
        cp=self.capture(); stale=RevisionPin(self.pin.source_id,"d"*64,"strong",etag='"fixture-v2"',size=4096)
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint=self.backend,current_source_pins=(stale,))
    def test_backend_change_refuses_restore(self):
        cp=self.capture()
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint="e"*64,current_source_pins=(self.pin,))
    def test_missing_dependency_refuses_restore(self):
        cp=self.capture()
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint=self.backend,current_source_pins=())
    def test_weak_revision_requires_opt_in(self):
        weak=RevisionPin(self.pin.source_id,self.pin.revision_id,"weak",etag='W/"fixture-v1"',size=4096)
        cp=self.capture(source_pins=(weak,))
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint=self.backend,current_source_pins=(weak,))
        self.assertEqual(self.store.restore_snapshot(cp,backend_fingerprint=self.backend,
          current_source_pins=(weak,),allow_weak_revisions=True),b"opaque interpreter snapshot")
    def test_unknown_revision_never_authorizes_restore(self):
        unknown=RevisionPin(self.pin.source_id,self.pin.revision_id,"unknown",size=4096)
        cp=self.capture(source_pins=(unknown,))
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint=self.backend,
              current_source_pins=(unknown,),allow_weak_revisions=True)
    def test_metadata_tampering_detected(self):
        cp=self.capture(); payload=cp.to_dict(); payload["cursors"]["result_row"]=999
        with self.assertRaises(SessionCheckpointError): SessionCheckpoint.from_dict(payload)
    def test_duplicate_dependencies_rejected_before_artifact_write(self):
        with self.assertRaises(SessionCheckpointError): self.capture(source_pins=(self.pin,self.pin))
        self.assertEqual(self.artifacts.used_bytes,0)
    def test_missing_snapshot_refuses_restore(self):
        cp=self.capture(); self.artifacts._path_for(cp.snapshot.sha256).unlink()
        with self.assertRaises(SessionCheckpointError):
            self.store.restore_snapshot(cp,backend_fingerprint=self.backend,current_source_pins=(self.pin,))

if __name__=="__main__": unittest.main()
