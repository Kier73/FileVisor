"""DuckDB query-session crash/recovery tests."""
import tempfile
import unittest
from pathlib import Path

from filevisor.artifacts import ArtifactStore
from filevisor.contracts import RangeObservation, ResourceBudget, SourceDescriptor
from filevisor.journal import JournalReader, JournalWriter
from filevisor.operations import OperationLedger, OperationLedgerError
from filevisor.recovery import RecoveryEnvelope
from filevisor.sessions import SessionCheckpointStore
from filevisor.integrations.duckdb import create_filevisor_filesystem
from filevisor.integrations.duckdb_session import DuckDBQuerySession, DuckDBSessionError


class FakeRangeSource:
    def __init__(self, data, revision="b" * 64):
        self.data = data
        self.budget = ResourceBudget(max_bytes=65536, max_total_bytes=4 * 1024 * 1024,
                                     max_requests=128, max_memory_bytes=1024 * 1024)
        self.request_count = 0
        self.bytes_transferred = 0
        self._descriptor = SourceDescriptor(
            source_id="a" * 64, locator="https://example.org/data.parquet",
            size=len(data), media_type="application/octet-stream",
            etag=f'"fixture-{revision[:6]}"', last_modified=None, range_advertised=True,
            revision_id=revision, revision_strength="strong",
        )

    @property
    def cached_descriptor(self):
        return self._descriptor if self.request_count else None

    def describe(self):
        return self._descriptor

    def read_range(self, start, length):
        self.request_count += 1
        body = self.data[start:start + length]
        if len(body) != length:
            raise IOError("range outside fixture")
        self.bytes_transferred += len(body)
        end = start + len(body) - 1
        scope = "complete-object" if start == 0 and end == len(self.data) - 1 else "verified-range"
        return RangeObservation(
            source_id=self._descriptor.source_id, revision_id=self._descriptor.revision_id,
            start=start, end=end, total_length=len(self.data), data=body,
            bytes_transferred=len(body), scope=scope,
        )


class DuckDBQuerySessionTests(unittest.TestCase):
    def dependencies(self):
        try:
            import duckdb
            import fsspec
        except ModuleNotFoundError as exc:
            self.skipTest(f"optional DuckDB/fsspec dependency absent: {exc}")
        return duckdb

    def parquet_fixture(self, root):
        duckdb = self.dependencies()
        path = root / "fixture.parquet"
        writer = duckdb.connect()
        writer.execute(
            "COPY (SELECT i::BIGINT AS id, (i * 2)::BIGINT AS value "
            f"FROM range(1000) t(i)) TO '{path}' (FORMAT PARQUET)"
        )
        writer.close()
        return path.read_bytes()

    def journal(self, root):
        data, index = root / "events.fvjr", root / "events.fvji"
        writer = JournalWriter(data, index)
        artifacts = ArtifactStore(root / "artifacts")
        return data, index, writer, artifacts, OperationLedger(writer, artifacts)

    def test_committed_query_result_replays_after_fresh_process_boundary(self):
        duckdb = self.dependencies()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.parquet_fixture(root)
            source = FakeRangeSource(payload)
            filesystem = create_filevisor_filesystem({"data.parquet": source}, block_size=65536)
            connection = duckdb.connect()
            connection.register_filesystem(filesystem)
            data, index, writer, artifacts, ledger = self.journal(root)
            query = "SELECT sum(value) AS total FROM read_parquet('filevisor://data.parquet') WHERE id < 100"
            session = DuckDBQuerySession(connection, filesystem, ledger)
            result = session.execute(
                query, idempotency_key="crash-before-ack", source_paths=["data.parquet"],
                logical_time=1, deterministic=True,
            )
            self.assertEqual(result.status, "committed")
            self.assertFalse(result.replayed)
            self.assertEqual(result.to_dict()["rows"], [[9900]])
            self.assertGreater(source.request_count, 0)
            reads_at_commit = source.request_count
            connection.close()

            checkpoint = writer.checkpoint()
            writer.close()
            with JournalWriter.resume(data, index, checkpoint) as resumed_writer:
                with JournalReader(data, index) as reader:
                    recovered = OperationLedger.recover(reader, resumed_writer, artifacts)
                resumed = DuckDBQuerySession(None, None, recovered)
                replay = resumed.execute(
                    query, idempotency_key="crash-before-ack", source_paths=["data.parquet"],
                    logical_time=2, deterministic=True,
                )
                self.assertTrue(replay.replayed)
                self.assertEqual(replay.result_bytes, result.result_bytes)
                self.assertEqual(source.request_count, reads_at_commit)
                published = resumed.acknowledge(replay, logical_time=3)
                self.assertEqual(published.status, "published")
            with JournalReader(data, index) as reader:
                frames = list(reader.frames())
            evidence = [frame.payload for frame in frames if frame.payload.get("kind") == "observation.recorded"]
            self.assertEqual(len(evidence), len(filesystem.observations))
            self.assertTrue(all(item["operation_id"] == result.operation_id for item in evidence))
            self.assertTrue(all("data" not in item for item in evidence))

    def test_retained_ranges_are_reused_after_fresh_revision_discovery(self):
        duckdb = self.dependencies()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.parquet_fixture(root)
            original_source = FakeRangeSource(payload)
            original_fs = create_filevisor_filesystem(
                {"data.parquet": original_source}, block_size=65536
            )
            connection = duckdb.connect()
            connection.register_filesystem(original_fs)
            data, index, writer, artifacts, ledger = self.journal(root)
            query = (
                "SELECT sum(value) AS total FROM "
                "read_parquet('filevisor://data.parquet') WHERE id < 100"
            )
            first = DuckDBQuerySession(
                connection, original_fs, ledger, retain_observations=True
            ).execute(
                query, idempotency_key="retain-query", source_paths=["data.parquet"],
                logical_time=1, deterministic=True,
            )
            self.assertEqual(first.to_dict()["rows"], [[9900]])
            self.assertGreater(artifacts.used_bytes, 0)
            self.assertGreater(len(original_fs.observations), 0)
            connection.close()

            checkpoint = writer.checkpoint()
            writer.close()
            with JournalWriter.resume(data, index, checkpoint) as resumed_writer:
                with JournalReader(data, index) as reader:
                    recovered = OperationLedger.recover(reader, resumed_writer, artifacts)
                    resumed_source = FakeRangeSource(payload)
                    resumed_fs = create_filevisor_filesystem(
                        {"data.parquet": resumed_source},
                        block_size=65536,
                        observation_reader=reader,
                        artifact_store=artifacts,
                    )
                    resumed_connection = duckdb.connect()
                    resumed_connection.register_filesystem(resumed_fs)
                    second = DuckDBQuerySession(
                        resumed_connection, resumed_fs, recovered
                    ).execute(
                        query, idempotency_key="reuse-query", source_paths=["data.parquet"],
                        logical_time=2, deterministic=True,
                    )
                    self.assertEqual(second.to_dict()["rows"], [[9900]])
                    self.assertGreater(len(resumed_fs.observation_uses), 0)
                    self.assertEqual(
                        resumed_source.request_count, 0,
                        "a freshly pinned matching revision should be served from retained ranges",
                    )
                    envelope = RecoveryEnvelope.capture(
                        session_store=SessionCheckpointStore(artifacts),
                        ledger=recovered,
                        session_id="duckdb-reuse-session",
                        interpreter="duckdb.parquet",
                        backend_fingerprint=DuckDBQuerySession.backend_fingerprint(),
                        snapshot=b"opaque-duckdb-session-state",
                        source_pins=resumed_fs.revision_pins(["data.parquet"]),
                        cursors={"query": 2},
                        logical_time=2,
                    )
                    with JournalReader(data, index) as envelope_reader:
                        self.assertTrue(envelope.verify_against(envelope_reader, recovered))
                    self.assertTrue(envelope.observation_uses)
                    self.assertTrue(envelope.observations)
                    resumed_connection.close()
                with JournalReader(data, index) as final_reader:
                    events = [
                        frame.payload for frame in final_reader.frames()
                        if frame.payload.get("kind") == "duckdb.observation.reused"
                    ]
                self.assertTrue(events)
                self.assertTrue(
                    all(item["operation_id"] == second.operation_id for item in events)
                )



    def test_retained_ranges_are_not_reused_after_source_revision_changes(self):
        duckdb = self.dependencies()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.parquet_fixture(root)
            original_source = FakeRangeSource(payload, revision="b" * 64)
            original_fs = create_filevisor_filesystem({"data.parquet": original_source})
            connection = duckdb.connect()
            connection.register_filesystem(original_fs)
            data, index, writer, artifacts, ledger = self.journal(root)
            query = (
                "SELECT sum(value) AS total FROM "
                "read_parquet('filevisor://data.parquet') WHERE id < 100"
            )
            first = DuckDBQuerySession(
                connection, original_fs, ledger, retain_observations=True
            ).execute(
                query, idempotency_key="original-revision", source_paths=["data.parquet"],
                logical_time=1, deterministic=True,
            )
            self.assertEqual(first.to_dict()["rows"], [[9900]])
            connection.close()
            checkpoint = writer.checkpoint()
            writer.close()

            with JournalWriter.resume(data, index, checkpoint) as resumed_writer:
                with JournalReader(data, index) as reader:
                    recovered = OperationLedger.recover(reader, resumed_writer, artifacts)
                    changed_source = FakeRangeSource(payload, revision="c" * 64)
                    changed_fs = create_filevisor_filesystem(
                        {"data.parquet": changed_source},
                        observation_reader=reader,
                        artifact_store=artifacts,
                    )
                    resumed_connection = duckdb.connect()
                    resumed_connection.register_filesystem(changed_fs)
                    second = DuckDBQuerySession(
                        resumed_connection, changed_fs, recovered
                    ).execute(
                        query, idempotency_key="changed-revision", source_paths=["data.parquet"],
                        logical_time=2, deterministic=True,
                    )
                    self.assertEqual(second.to_dict()["rows"], [[9900]])
                    self.assertGreater(
                        changed_source.request_count, 0,
                        "the changed revision must be read again, not served from old retained ranges",
                    )
                    self.assertEqual(changed_fs.observation_uses, [])
                    self.assertGreater(len(changed_fs.observations), 0)
                    resumed_connection.close()

    def test_query_must_be_declared_deterministic_and_intent_is_bound(self):
        duckdb = self.dependencies()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.parquet_fixture(root)
            source = FakeRangeSource(payload)
            filesystem = create_filevisor_filesystem({"data.parquet": source})
            connection = duckdb.connect()
            connection.register_filesystem(filesystem)
            _, _, writer, artifacts, ledger = self.journal(root)
            self.addCleanup(writer.close)
            session = DuckDBQuerySession(connection, filesystem, ledger)
            query = "SELECT count(*) FROM read_parquet('filevisor://data.parquet')"
            with self.assertRaises(DuckDBSessionError):
                session.execute(query, idempotency_key="same", source_paths=["data.parquet"],
                                logical_time=1, deterministic=False)
            session.execute(query, idempotency_key="same", source_paths=["data.parquet"],
                            logical_time=2, deterministic=True)
            with self.assertRaises(OperationLedgerError):
                session.execute("SELECT 1", idempotency_key="same", source_paths=["data.parquet"],
                                logical_time=3, deterministic=True)
            connection.close()


    def test_prepared_query_refuses_changed_source_revision_but_retries_same_revision(self):
        duckdb = self.dependencies()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.parquet_fixture(root)
            original_source = FakeRangeSource(payload, revision="b" * 64)
            original_fs = create_filevisor_filesystem({"data.parquet": original_source})
            data, index, writer, artifacts, ledger = self.journal(root)
            query = "SELECT count(*) FROM read_parquet('filevisor://data.parquet')"

            class FailingConnection:
                def execute(self, *args, **kwargs):
                    raise RuntimeError("simulated interpreter loss before commit")

            first = DuckDBQuerySession(FailingConnection(), original_fs, ledger)
            with self.assertRaises(RuntimeError):
                first.execute(query, idempotency_key="prepared-retry",
                              source_paths=["data.parquet"], logical_time=1, deterministic=True)
            checkpoint = writer.checkpoint()
            writer.close()

            with JournalWriter.resume(data, index, checkpoint) as resumed_writer:
                with JournalReader(data, index) as reader:
                    recovered = OperationLedger.recover(reader, resumed_writer, artifacts)

                changed_source = FakeRangeSource(payload, revision="c" * 64)
                changed_fs = create_filevisor_filesystem({"data.parquet": changed_source})

                class NeverExecute:
                    calls = 0
                    def execute(self, *args, **kwargs):
                        self.calls += 1
                        raise AssertionError("changed source must be refused before interpreter entry")

                never = NeverExecute()
                changed = DuckDBQuerySession(never, changed_fs, recovered)
                with self.assertRaises(OperationLedgerError):
                    changed.execute(query, idempotency_key="prepared-retry",
                                    source_paths=["data.parquet"], logical_time=2, deterministic=True)
                self.assertEqual(never.calls, 0)

                same_source = FakeRangeSource(payload, revision="b" * 64)
                same_fs = create_filevisor_filesystem({"data.parquet": same_source})
                connection = duckdb.connect()
                connection.register_filesystem(same_fs)
                retry = DuckDBQuerySession(connection, same_fs, recovered)
                result = retry.execute(query, idempotency_key="prepared-retry",
                                       source_paths=["data.parquet"], logical_time=3, deterministic=True)
                self.assertEqual(result.status, "committed")
                self.assertFalse(result.replayed)
                self.assertEqual(result.to_dict()["rows"], [[1000]])
                connection.close()


if __name__ == "__main__":
    unittest.main()
