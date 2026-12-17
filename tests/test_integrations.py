"""Cross-repository contract bridge tests.

The core test job runs without these optional checkouts. The integration job
adds pinned VL-64 and Structural-Vision source trees to PYTHONPATH.
"""
import hashlib
import unittest

from filevisor.contracts import RangeObservation, SourceDescriptor


def fixture():
    descriptor = SourceDescriptor(
        source_id="a" * 64,
        locator="https://example.org/archive.bin",
        size=8,
        media_type="application/octet-stream",
        etag='"fixture-v1"',
        last_modified=None,
        range_advertised=True,
        revision_id="b" * 64,
        revision_strength="strong",
    )
    observation = RangeObservation(
        source_id=descriptor.source_id,
        revision_id=descriptor.revision_id,
        start=2,
        end=4,
        total_length=8,
        data=b"abc",
        bytes_transferred=3,
    )
    return descriptor, observation


class VL64BridgeTests(unittest.TestCase):
    def test_existing_byte_fabric_receives_partial_capture(self):
        try:
            from filevisor.integrations.vl64 import build_ground
            from experiments.byte_fabric.ground import ground_for_capture
        except ImportError as exc:
            self.skipTest(f"VL-64 source checkout not available: {exc}")
        descriptor, observation = fixture()
        ground = build_ground(observation, descriptor, ground_fn=ground_for_capture)
        self.assertEqual(ground["observation"]["capture_status"], "PREFIX")
        self.assertEqual(ground["observation"]["digest_scope"], "captured-prefix-only")
        self.assertEqual(ground["observation"]["captured_bytes"], 3)
        self.assertEqual(ground["observation"]["declared_total_bytes"], 8)
        self.assertEqual(ground["view"]["sha256"], hashlib.sha256(b"abc").hexdigest())


class StructuralVisionBridgeTests(unittest.TestCase):
    def test_canonical_source_intention_and_receipt_round_trip(self):
        try:
            import structural_vision.contracts
            from filevisor.integrations.structural_vision import build_bundle
        except ImportError as exc:
            self.skipTest(f"Structural-Vision source checkout not available: {exc}")
        descriptor, observation = fixture()
        bundle = build_bundle(observation, descriptor)
        self.assertEqual(bundle.source.scope.value, "verified-range")
        self.assertEqual(bundle.source.locator["byte_start"], 2)
        self.assertEqual(bundle.source.locator["byte_end"], 4)
        self.assertEqual(bundle.intention.subject.digest, bundle.source.digest)
        self.assertEqual(bundle.receipt.source.digest, bundle.source.digest)
        self.assertTrue(bundle.receipt.verify())
        self.assertEqual(bundle.receipt.evidence_scope, "verified-range")



class ECPUDataGroundBridgeTests(unittest.TestCase):
    def fixture(self):
        data = b'{"count":3,"ratio":1.25}'
        descriptor = SourceDescriptor(
            source_id="c" * 64,
            locator="https://example.org/large.json?token=fixture-secret",
            size=4096,
            media_type="application/json",
            etag='"json-v1"',
            last_modified=None,
            range_advertised=True,
            revision_id="d" * 64,
            revision_strength="strong",
        )
        observation = RangeObservation(
            source_id=descriptor.source_id,
            revision_id=descriptor.revision_id,
            start=128,
            end=127 + len(data),
            total_length=4096,
            data=data,
            bytes_transferred=len(data),
            scope="verified-range",
        )
        return descriptor, observation

    def imports(self):
        try:
            from mailcpu.computational_objects import ComputationalObjectStore
            from mailcpu.data_ground import DataGround, DataLens
            from filevisor.integrations.ecpu import build_data_ground
        except ModuleNotFoundError as exc:
            if exc.name == "mailcpu" or (exc.name or "").startswith("mailcpu."):
                self.skipTest("E-CPU source checkout not available")
            raise
        return ComputationalObjectStore, DataGround, DataLens, build_data_ground

    def test_candidate_views_are_evidence_linked_and_do_not_select_meaning(self):
        _, _, _, build_data_ground = self.imports()
        descriptor, observation = self.fixture()
        adapter = build_data_ground(observation, descriptor)
        survey = adapter.candidate_views()
        admitted = [item["lens"] for item in survey["candidate_survey"]["results"]
                    if item["status"] == "structurally-admitted"]
        self.assertIn("json", admitted)
        self.assertIsNone(survey["interpretation_selected"])
        self.assertEqual(survey["source"]["window_source_start"], 128)
        self.assertEqual(survey["source"]["source_observation_scope"], "verified-range")
        self.assertEqual(survey["source"]["source_locator"], "https://example.org/large.json")
        self.assertNotIn("fixture-secret", str(survey))
        claim = adapter.interpret("json")
        self.assertTrue(adapter.verify_interpretation(claim))
        self.assertEqual(claim.structure["domain"], "finite-string-map")
        from filevisor.interactables import render_interactable
        ui = render_interactable(adapter, claim)
        self.assertEqual(ui["component"], "json-tree")
        self.assertTrue(ui["read_only"])
        self.assertEqual(ui["operations"], [])
        self.assertFalse(ui["authority"]["granted"])
        self.assertEqual(ui["source"]["range"]["start"], observation.start)
        self.assertEqual(ui["source"]["locator"], "https://example.org/large.json")
        self.assertEqual(ui["source"]["locator_sha256"], adapter.provenance["source_locator_sha256"])
        self.assertNotIn("fixture-secret", str(ui))
        from dataclasses import replace
        tampered = replace(claim, structure={"domain": "forged"})
        with self.assertRaises(ValueError):
            render_interactable(adapter, tampered)

    def test_optional_page_store_retains_only_the_selected_observation_window(self):
        ComputationalObjectStore, DataGround, _, build_data_ground = self.imports()

        class MemoryBacking:
            page_size = 4096
            def __init__(self):
                self.pages = {}
            def put_page(self, data):
                digest = hashlib.sha256(data).hexdigest()
                self.pages[digest] = data
                return digest
            def get_page(self, digest):
                return self.pages[digest]

        descriptor, observation = self.fixture()
        backing = MemoryBacking()
        store = ComputationalObjectStore(backing, chunk_size=4096, max_object_bytes=65536)
        adapter = build_data_ground(observation, descriptor, store=store)
        self.assertEqual(adapter.manifest.size_bytes, len(observation.data))
        self.assertEqual(adapter.manifest.content_digest, observation.content_digest)
        self.assertEqual(adapter.provenance["source_observation_scope"], "verified-range")
        self.assertEqual(adapter.ground.source_scope, "full-object-content-verified")
        self.assertEqual(store.read_bytes(adapter.manifest), observation.data)
        self.assertTrue(adapter.verify_interpretation(adapter.interpret("json")))
        self.assertEqual(len(backing.pages), 1)



    def test_inspect_cli_exposes_candidates_and_explicit_lens_receipt(self):
        self.imports()
        import io
        import json
        from contextlib import redirect_stdout
        from unittest.mock import patch
        from filevisor.cli import main

        descriptor, observation = self.fixture()

        class FakeSource:
            bytes_transferred = len(observation.data)
            request_count = 1
            def read_range(self, start, length):
                if start != observation.start or length != len(observation.data):
                    raise AssertionError("CLI requested unexpected source coordinates")
                return observation
            def describe(self):
                return descriptor

        output = io.StringIO()
        with patch("filevisor.cli.RemoteHTTPSource", return_value=FakeSource()):
            with redirect_stdout(output):
                result = main([
                    "inspect", "https://example.org/large.json",
                    "--allow-host", "example.org",
                    "--offset", str(observation.start),
                    "--length", str(len(observation.data)),
                    "--lens", "json",
                ])
        payload = json.loads(output.getvalue())
        self.assertEqual(result, 0)
        self.assertEqual(payload["kind"], "candidate-interpretations")
        self.assertEqual(payload["source"]["source_id"], descriptor.source_id)
        self.assertTrue(payload["interpretation_verified"])
        self.assertEqual(payload["interpretation_selected"]["lens"]["kind"], "json")
        self.assertEqual(payload["interactable"]["component"], "json-tree")
        self.assertEqual(payload["interactable"]["operations"], [])
        self.assertTrue(payload["interactable"]["read_only"])
        self.assertEqual(payload["receipt"]["revision_strength"], "strong")


class VLIFileVisorRangeBridgeTests(unittest.TestCase):
    def test_vli_qualified_tensor_ranges_use_filevisor_and_reuse_e_cpu_memory(self):
        try:
            import vli.pretrained_range_memory
            import experiments.model_fabric.scaled_model_fabric
            import mailcpu.computational_objects
        except ModuleNotFoundError as exc:
            if exc.name in {"vli", "experiments", "mailcpu"}:
                self.skipTest("VL-I, VL-64, and E-CPU source checkouts are optional")
            raise
        import json
        import re
        import socket
        import struct
        from filevisor.contracts import ResourceBudget
        from filevisor.http_range import HTTPResponse, RemoteHTTPSource
        from filevisor.integrations.vli import FileVisorVLIHost
        from experiments.model_fabric.scaled_model_fabric import QualifiedShardNavigator
        from vli.pretrained_range_memory import QualifiedPretrainedRangeMemory

        model = "Qwen/Qwen3.8-27B"
        revision = "37561816e66b5b9153b1b64c10968c18c1e6f4a0"
        shard = "model-00001-of-00020.safetensors"
        tensor_name = "model.language_model.layers.0.input_layernorm.weight"
        index_raw = json.dumps({
            "metadata": {"total_size": 4096},
            "weight_map": {tensor_name: shard},
        }, sort_keys=True, separators=(",", ":")).encode()
        values = [struct.pack("<H", 0x3F80 + i % 3) for i in range(64)]
        payload = b"".join(values)
        header = json.dumps({
            tensor_name: {"dtype": "BF16", "shape": [64],
                          "data_offsets": [0, len(payload)]}
        }, sort_keys=True, separators=(",", ":")).encode()
        fake_shard = struct.pack("<Q", len(header)) + header + payload

        class FakeTransport:
            def __init__(self, data):
                self.data = data
                self.calls = 0
            def request(self, method, url, headers, timeout, max_body_bytes):
                self.calls += 1
                if method != "GET":
                    raise AssertionError("range-first VLI bridge must not require HEAD")
                match = re.fullmatch(r"bytes=(\d+)-(\d+)", headers.get("Range", ""))
                if not match:
                    raise AssertionError("VLI bridge issued a non-range request")
                if headers.get("If-Match") not in (None, '"fixture-v1"'):
                    raise AssertionError("source revision precondition changed")
                start, end = map(int, match.groups())
                body = self.data[start:end + 1]
                return HTTPResponse(206, {
                    "content-range": f"bytes {start}-{start + len(body) - 1}/{len(self.data)}",
                    "content-length": str(len(body)),
                    "etag": '"fixture-v1"',
                    "accept-ranges": "bytes",
                    "content-type": "application/octet-stream",
                }, body)

        transport = FakeTransport(fake_shard)
        resolver = lambda host, port, **kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ]
        source = RemoteHTTPSource(
            f"https://example.org/{revision}/{shard}",
            allowed_hosts={"example.org"},
            budget=ResourceBudget(max_bytes=65536, max_total_bytes=1024 * 1024,
                                  max_requests=16, max_memory_bytes=65536),
            transport=transport,
            resolver=resolver,
        )
        host = FileVisorVLIHost(
            model=model, revision=revision, index_raw=index_raw,
            shard_sources={shard: source}, approved_hosts={"example.org"},
        )
        memory = QualifiedPretrainedRangeMemory(
            model=model, revision=revision, index_raw=index_raw,
            upstream_host=host,
            approved_upstream_hosts=host.approved_host_labels,
            max_resident_bytes=400000,
        )

        def navigator():
            return QualifiedShardNavigator(
                model=model, revision=revision, index_raw=index_raw,
                range_host=memory, approved_hosts=memory.approved_hosts,
            )

        first = navigator().small_numeric_probe()
        self.assertEqual(first["status"], "WEIGHT_BACKED_NORMALIZATION_SLICE_VERIFIED")
        self.assertEqual(first["dimension"], 64)
        source_calls = source.request_count
        source_bytes = source.bytes_transferred
        self.assertGreater(source_calls, 0)
        self.assertEqual(host.requests, source_calls)
        self.assertEqual(len(host.receipts), source_calls)

        second = navigator().small_numeric_probe()
        self.assertEqual(second["status"], first["status"])
        self.assertEqual(second["max_abs_error"], first["max_abs_error"])
        self.assertEqual(source.request_count, source_calls)
        self.assertEqual(source.bytes_transferred, source_bytes)

        stats = memory.metrics()
        self.assertEqual(stats["fresh_upstream_requests"], source_calls)
        self.assertEqual(stats["reused_local_range_reads"], source_calls)
        self.assertEqual(stats["fresh_upstream_payload_bytes"], source_bytes)
        self.assertEqual(stats["avoided_upstream_payload_bytes"], source_bytes)
        host_record = host.to_dict()
        self.assertEqual(host_record["receipts"][0]["filevisor_revision_strength"], "strong")
        self.assertTrue(host_record["receipts"][0]["filevisor_source_id"])
        self.assertTrue(host_record["receipts"][0]["filevisor_revision_id"])
        self.assertEqual(host_record["receipts"][0]["receipt"]["epistemic_status"], "exact")
        print("VLI_FILEVISOR_BRIDGE=" + json.dumps({
            "source_requests_first_probe": source_calls,
            "source_bytes_first_probe": source_bytes,
            "retained_range_count": stats["retained_range_count"],
            "avoided_upstream_payload_bytes": stats["avoided_upstream_payload_bytes"],
            "second_probe_remote_requests": source.request_count - source_calls,
            "filevisor_receipts": len(host.receipts),
            "first_result": first["status"],
            "second_result": second["status"],
        }, sort_keys=True))



    def test_vli_host_budget_refuses_before_remote_acquisition(self):
        try:
            import experiments.model_fabric.scaled_model_fabric
        except ModuleNotFoundError as exc:
            if exc.name == "experiments":
                self.skipTest("VL-64 source checkout is optional")
            raise
        import json
        import socket
        from filevisor.contracts import PolicyError
        from filevisor.http_range import RemoteHTTPSource
        from filevisor.integrations.vli import FileVisorVLIHost

        model = "Qwen/Qwen3.8-27B"
        revision = "37561816e66b5b9153b1b64c10968c18c1e6f4a0"
        shard = "model-00001-of-00020.safetensors"
        tensor_name = "model.language_model.layers.0.input_layernorm.weight"
        index_raw = json.dumps({
            "metadata": {"total_size": 4096},
            "weight_map": {tensor_name: shard},
        }, sort_keys=True, separators=(",", ":")).encode()

        class NeverTransport:
            def request(self, *args, **kwargs):
                raise AssertionError("budget refusal must happen before network access")

        resolver = lambda host, port, **kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ]
        source = RemoteHTTPSource(
            f"https://example.org/{revision}/{shard}",
            allowed_hosts={"example.org"},
            transport=NeverTransport(),
            resolver=resolver,
        )
        host = FileVisorVLIHost(
            model=model, revision=revision, index_raw=index_raw,
            shard_sources={shard: source}, approved_hosts={"example.org"},
            max_total_bytes=7, max_requests=1,
        )
        request = {
            "model": model,
            "revision": revision,
            "index_ground_digest": host.index_ground_digest,
            "shard": shard,
            "byte_begin": 0,
            "byte_end_exclusive": 8,
            "purpose": "header",
        }
        with self.assertRaises(PolicyError):
            host(request)
        self.assertEqual(source.request_count, 0)
        self.assertEqual(host.requests, 0)


class DuckDBFileVisorTests(unittest.TestCase):
    def test_duckdb_projection_and_predicate_use_bounded_filevisor_ranges(self):
        try:
            import duckdb
            import fsspec
        except ModuleNotFoundError as exc:
            if exc.name in {"duckdb", "fsspec"}:
                self.skipTest("DuckDB/fsspec optional integration dependencies are absent")
            raise
        import json
        import os
        import re
        import socket
        import tempfile
        from pathlib import Path
        from filevisor.contracts import ResourceBudget
        from filevisor.http_range import HTTPResponse, RemoteHTTPSource
        from filevisor.integrations.duckdb import create_filevisor_filesystem

        with tempfile.TemporaryDirectory() as directory:
            parquet_path = os.path.join(directory, "fixture.parquet")
            writer = duckdb.connect()
            writer.execute(
                "COPY (SELECT i::BIGINT AS id, (i * 2)::BIGINT AS value, "
                "repeat(md5(i::VARCHAR), 8) AS payload "
                "FROM range(100000) t(i)) "
                f"TO '{parquet_path}' (FORMAT PARQUET, ROW_GROUP_SIZE 10000, COMPRESSION 'uncompressed')"
            )
            writer.close()
            parquet_bytes = Path(parquet_path).read_bytes()

        class FakeTransport:
            def __init__(self, data):
                self.data = data
                self.calls = 0
            def request(self, method, url, headers, timeout, max_body_bytes):
                self.calls += 1
                if method != "GET":
                    raise AssertionError("FileVisor Parquet adapter should bootstrap by range")
                match = re.fullmatch(r"bytes=(\d+)-(\d+)", headers.get("Range", ""))
                if not match:
                    raise AssertionError("DuckDB requested a non-range remote read")
                if headers.get("If-Match") not in (None, '"parquet-v1"'):
                    raise AssertionError("source revision precondition changed")
                start, end = map(int, match.groups())
                body = self.data[start:end + 1]
                if len(body) > max_body_bytes:
                    raise AssertionError("transport body exceeded caller budget")
                return HTTPResponse(206, {
                    "content-range": f"bytes {start}-{start + len(body) - 1}/{len(self.data)}",
                    "content-length": str(len(body)),
                    "etag": '"parquet-v1"',
                    "accept-ranges": "bytes",
                    "content-type": "application/octet-stream",
                }, body)

        transport = FakeTransport(parquet_bytes)
        resolver = lambda host, port, **kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ]
        source = RemoteHTTPSource(
            "https://example.org/immutable/fixture.parquet",
            allowed_hosts={"example.org"},
            budget=ResourceBudget(
                max_bytes=65_536,
                max_total_bytes=4 * 1024 * 1024,
                max_requests=128,
                max_memory_bytes=1024 * 1024,
            ),
            transport=transport,
            resolver=resolver,
        )
        filesystem = create_filevisor_filesystem(
            {"fixture.parquet": source}, block_size=65_536
        )
        connection = duckdb.connect()
        connection.register_filesystem(filesystem)
        result = connection.execute(
            "SELECT sum(value) FROM read_parquet('filevisor://fixture.parquet') WHERE id < 1000"
        ).fetchone()[0]
        connection.close()

        self.assertEqual(result, 999000)
        self.assertGreater(source.request_count, 1)
        self.assertLess(source.bytes_transferred, len(parquet_bytes))
        self.assertLess(source.bytes_transferred, 4 * 1024 * 1024)
        self.assertEqual(source.cached_descriptor.revision_strength, "strong")
        self.assertEqual(source.request_count, transport.calls)
        self.assertGreater(len(filesystem.observations), 0)
        self.assertEqual(filesystem.modified("fixture.parquet").timestamp(), 0)
        provenance = filesystem.to_dict()
        self.assertEqual(provenance["sources"][0]["revision_strength"], "strong")
        self.assertEqual(len(provenance["observations"]), source.request_count)
        self.assertTrue(all(item["epistemic_status"] == "exact" for item in provenance["observations"]))
        print("DUCKDB_FILEVISOR_PARQUET=" + json.dumps({
            "duckdb_version": duckdb.__version__,
            "file_size_bytes": len(parquet_bytes),
            "remote_response_body_bytes": source.bytes_transferred,
            "range_receipts": len(provenance["observations"]),
            "bytes_avoided": len(parquet_bytes) - source.bytes_transferred,
            "range_requests": source.request_count,
            "query_result": result,
        }, sort_keys=True))



class AdaptiveByteObservationBridgeTests(unittest.TestCase):
    def test_real_filevisor_runtime_drives_revision_pinned_adaptive_ranges(self):
        try:
            from experiments.adaptive_observation.filevisor_bridge import FileVisorAdaptiveSession
            from experiments.pixel_multifield.adaptive_observation.tokenizer import AdaptiveTokenizer
        except ModuleNotFoundError as exc:
            if exc.name == "experiments" or (exc.name or "").startswith("experiments."):
                self.skipTest("In-Formation-Space source checkout is optional")
            raise

        import tempfile
        from pathlib import Path
        from filevisor import FileVisorRuntime, ResourceBudget

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_path = root / "remote-space.bin"
            payload = bytes(range(256)) * 4
            source_path.write_bytes(payload)
            budget = ResourceBudget(
                max_bytes=128,
                max_total_bytes=512,
                max_requests=16,
                max_memory_bytes=128,
            )

            with FileVisorRuntime(root / "runtime") as runtime:
                handle = runtime.mount(
                    "space:adaptive-byte-bridge",
                    source_path,
                    budget=budget,
                    freshness="current",
                )
                session = FileVisorAdaptiveSession(
                    handle,
                    ground_version="filevisor-byte-ground-v1",
                    intention_id="inspect-byte-structure",
                    intention_revision=1,
                    source_revision=0,
                    window_size=64,
                )
                first = session.acquire_round(budget_bytes=128)
                second = session.acquire_round(budget_bytes=128)

                self.assertEqual(first.plan.strategy, "stratified-initial")
                self.assertEqual(second.plan.strategy, "residual-and-gap-refinement")
                self.assertEqual(first.plan.planned_bytes, 128)
                self.assertEqual(second.plan.planned_bytes, 128)
                self.assertEqual(sum(x.source_bytes_delta or 0 for x in first.range_receipts), 128)
                self.assertEqual(sum(x.source_bytes_delta or 0 for x in second.range_receipts), 128)
                self.assertEqual(handle.source.bytes_transferred, 256)
                self.assertEqual(first.session_receipt["observed_bytes"], 128)
                self.assertEqual(second.session_receipt["observed_bytes"], 256)
                self.assertEqual(len(second.pixel_units), 4)
                self.assertTrue(all(unit.source_revision_id == handle.pin().revision_id
                                    for unit in second.pixel_units))

                tokenizer = AdaptiveTokenizer()
                tokens = tokenizer.push_many(second.pixel_units) + tokenizer.flush()
                self.assertEqual(sum(token.resolution_units for token in tokens), 4)
                self.assertTrue(all(token.verify() for token in tokens))


if __name__ == "__main__":
    unittest.main()
