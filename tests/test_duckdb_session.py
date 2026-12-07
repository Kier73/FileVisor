"""DuckDB query-session crash/recovery tests."""
import tempfile
import unittest
from pathlib import Path

from filevisor.artifacts import ArtifactStore
from filevisor.contracts import RangeObservation, ResourceBudget, SourceDescriptor
from filevisor.journal import JournalReader, JournalWriter
from filevisor.operations import OperationLedger, OperationLedgerError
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
            etag='"fixture-v1"', last_modified=None, range_advertised=True,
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
            evidence = [frame.payload for frame in frames if frame.payload.get("kind") == "duckdb.observation"]
            self.assertEqual(len(evidence), len(filesystem.observations))
            self.assertTrue(all(item["operation_id"] == result.operation_id for item in evidence))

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


if __name__ == "__main__":
    unittest.main()
