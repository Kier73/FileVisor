"""Tests and concurrent stress suite for FileVisor's Range-206 & CAS capability bus."""
from __future__ import annotations

import base64
import copy
import hashlib
import http.client
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from filevisor.contracts import (
    PolicyError,
    RangeNotSatisfiable,
    ResourceBudget,
    SourceChangedError,
)
from filevisor.journal import JournalReader, JournalWriter
from filevisor.range_bus import (
    ByteRangeSpec,
    LoopbackRangeBusClient,
    LoopbackRangeBusServer,
    coalesce_byte_ranges,
    execute_cas_writeback_capability,
    execute_range_session_capability,
    verify_merkle_inclusion,
    verify_observation_session_receipt,
)
from filevisor.writable import (
    ConcurrentWriterConflictError,
    LocalFileCASAddressSpace,
    StaleRevisionConflictError,
    WriteReplayError,
)


def _deterministic_payload(size: int) -> bytes:
    """Generate a reproducible binary payload including CRLF and boundary-like bytes."""
    chunks = []
    block = bytearray()
    for i in range(0, size, 32):
        h = hashlib.sha256(f"fv-block-{i}".encode("ascii")).digest()
        block.extend(h)
        if len(block) >= 65536:
            chunks.append(bytes(block))
            block.clear()
    if block:
        chunks.append(bytes(block))
    raw = b"".join(chunks)[:size]
    # Inject explicit CRLF markers inside slice interiors to test binary-safe multipart parsing.
    buf = bytearray(raw)
    for pos in (100, 4100, 131_100, 262_200):
        if pos + 6 < len(buf):
            buf[pos : pos + 6] = b"\r\n--\r\n"
    return bytes(buf)


class RangeBusSessionAndCASTests(unittest.TestCase):
    def test_interval_coalescing_merges_within_gap_and_respects_budget(self) -> None:
        specs = [
            ByteRangeSpec(100, 20, "b"),
            ByteRangeSpec(0, 32, "a"),
            ByteRangeSpec(40, 24, "a2"),  # gap of 8 from [0..31] -> merges when max_gap >= 8
            ByteRangeSpec(5000, 16, "c"),
        ]
        spans = coalesce_byte_ranges(specs, max_gap=16, max_range_bytes=256, total_bytes=10_000)
        self.assertEqual(len(spans), 3)
        self.assertEqual((spans[0].start, spans[0].end), (0, 63))
        self.assertEqual(spans[0].member_indices, (1, 2))
        self.assertEqual((spans[1].start, spans[1].end), (100, 119))
        self.assertEqual((spans[2].start, spans[2].end), (5000, 5015))

        # Tight max_range_bytes prevents merging beyond budget.
        tight = coalesce_byte_ranges(specs, max_gap=16, max_range_bytes=48, total_bytes=10_000)
        self.assertEqual(len(tight), 4)

    def test_multi_range_coalesced_and_multipart_sessions_with_merkle_receipts(self) -> None:
        payload = _deterministic_payload(524_288)  # 512 KiB
        specs = [
            ByteRangeSpec(64, 128, "header"),
            ByteRangeSpec(200, 96, "header_ext"),  # gap=8 -> coalesces with header
            ByteRangeSpec(131_072, 256, "shard_mid"),
            ByteRangeSpec(520_000, 512, "footer"),
        ]
        with LoopbackRangeBusServer() as bus:
            meta = bus.register_resource("tensor.bin", payload)
            client = LoopbackRangeBusClient(bus.base_url)

            # Single-range coalesced session
            res1 = client.observe_session("tensor.bin", specs, coalesce_gap=16, use_multipart=False)
            self.assertEqual(len(res1.coalesced_spans), 3)
            self.assertEqual(res1.http_requests, 4)  # 1 HEAD + 3 coalesced GET-206
            self.assertLess(res1.observation_ratio, 0.01)
            self.assertEqual(
                res1.observation_ratio_ppm,
                round(res1.bytes_observed * 1_000_000 / max(1, res1.total_bytes)),
            )
            self.assertTrue(res1.receipt.verify())
            self.assertEqual(res1.metadata.etag, meta.etag)

            for sl, spec in zip(res1.slices, specs):
                self.assertEqual(sl.data, payload[spec.start : spec.start + spec.length])
                self.assertTrue(
                    verify_merkle_inclusion(sl.leaf_hash, sl.merkle_proof, res1.receipt.session_merkle_root)
                )

            # Multipart byteranges session collapses all 3 spans into 1 HTTP-206 round trip
            res2 = client.observe_session("tensor.bin", specs, coalesce_gap=16, use_multipart=True)
            self.assertTrue(res2.used_multipart)
            self.assertEqual(res2.http_requests, 2)  # 1 HEAD + 1 multipart GET-206
            self.assertEqual(res2.receipt.session_merkle_root, res1.receipt.session_merkle_root)
            self.assertTrue(res2.receipt.verify())
            for sl1, sl2 in zip(res1.slices, res2.slices):
                self.assertEqual(sl1.data, sl2.data)

            # Tampering with any slice digest or Merkle root fails verification fail-closed.
            tampered = copy.deepcopy(res2.receipt.to_dict())
            tampered["slices"][0]["content_sha256"] = "0" * 64
            self.assertFalse(verify_observation_session_receipt(tampered))

            tampered2 = copy.deepcopy(res2.receipt.to_dict())
            tampered2["session_merkle_root"] = "f" * 64
            self.assertFalse(verify_observation_session_receipt(tampered2))

    def test_mid_session_mutation_triggers_http_412_fail_closed(self) -> None:
        payload_v1 = _deterministic_payload(65_536)
        payload_v2 = b"M" * 65_536
        mutated_flag = {"done": False}

        with LoopbackRangeBusServer() as bus:
            bus.register_resource("mutable.bin", payload_v1)

            def mutate_after_first_get(entry, srv):
                if entry["method"] == "GET" and entry["status"] == 206 and not mutated_flag["done"]:
                    mutated_flag["done"] = True
                    srv.mutate_resource("mutable.bin", payload_v2, writer_id="mutator")

            bus.set_after_request_hook(mutate_after_first_get)
            client = LoopbackRangeBusClient(bus.base_url)

            # Two far-apart spans force two separate GET-206 requests; the second MUST fail with 412.
            with self.assertRaises(StaleRevisionConflictError) as ctx:
                client.observe_session(
                    "mutable.bin",
                    [ByteRangeSpec(0, 64, "s0"), ByteRangeSpec(32_768, 64, "s1")],
                    coalesce_gap=0,
                    use_multipart=False,
                )
            self.assertIsInstance(ctx.exception, SourceChangedError)
            self.assertEqual(ctx.exception.http_status, 412)
            self.assertEqual(ctx.exception.conflict_kind, "stale_revision")
            self.assertGreaterEqual(bus.metrics_snapshot()["get_412_stale_refusals"], 1)

    def test_missing_range_is_refused_with_416_never_200(self) -> None:
        with LoopbackRangeBusServer() as bus:
            bus.register_resource("no200.bin", b"0123456789abcdef")
            conn = http.client.HTTPConnection("127.0.0.1", bus.server_address[1], timeout=5)
            try:
                conn.request("GET", "/resources/no200.bin")
                resp = conn.getresponse()
                resp.read()
                self.assertEqual(resp.status, 416)
            finally:
                conn.close()

            client = LoopbackRangeBusClient(bus.base_url)
            with self.assertRaises(RangeNotSatisfiable):
                client.observe_session("no200.bin", [ByteRangeSpec(100, 8)])

    def test_cas_writeback_distinguishes_concurrent_writer_409_vs_stale_revision_412(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            j_data = Path(tmp) / "bus.fvg"
            j_idx = Path(tmp) / "bus.fvi"
            with JournalWriter(j_data, j_idx) as journal, LoopbackRangeBusServer(journal=journal) as bus:
                v1 = bus.register_resource("state.bin", b'{"v":1}', writer_id="genesis")
                client = LoopbackRangeBusClient(bus.base_url)

                # Writer A and Writer B both pin v1 and race concurrently.
                intent_b = client.acquire_write_intent(
                    "state.bin", expected_revision=v1.revision_id, writer_id="writer-B"
                )
                self.assertEqual(intent_b["base_version"], 1)

                idem_a = hashlib.sha256(b"op-writer-a-v2").hexdigest()
                v2_receipt = client.cas_write(
                    "state.bin",
                    b'{"v":2,"by":"A"}',
                    expected_revision=v1.revision_id,
                    expected_etag=v1.etag,
                    writer_id="writer-A",
                    idempotency_key=idem_a,
                )
                self.assertTrue(v2_receipt.verify())
                self.assertEqual(v2_receipt.version, 2)
                self.assertFalse(v2_receipt.replayed)

                # Exact idempotent replay of writer A succeeds idempotently.
                replay = client.cas_write(
                    "state.bin",
                    b'{"v":2,"by":"A"}',
                    expected_revision=v1.revision_id,
                    expected_etag=v1.etag,
                    writer_id="writer-A",
                    idempotency_key=idem_a,
                )
                self.assertTrue(replay.replayed)
                self.assertEqual(replay.new_revision, v2_receipt.new_revision)

                # Reusing same idempotency key with DIFFERENT payload -> WriteReplayError.
                with self.assertRaises(WriteReplayError):
                    client.cas_write(
                        "state.bin",
                        b'{"v":2,"by":"A-tampered"}',
                        expected_revision=v1.revision_id,
                        expected_etag=v1.etag,
                        writer_id="writer-A",
                        idempotency_key=idem_a,
                    )

                # Writer B arrives with base v1 -> ConcurrentWriterConflictError (HTTP 409)!
                with self.assertRaises(ConcurrentWriterConflictError) as ctx409:
                    client.cas_write(
                        "state.bin",
                        b'{"v":2,"by":"B"}',
                        expected_revision=v1.revision_id,
                        expected_etag=v1.etag,
                        writer_id="writer-B",
                    )
                self.assertEqual(ctx409.exception.http_status, 409)
                self.assertEqual(ctx409.exception.conflict_kind, "concurrent_writer_conflict")
                self.assertEqual(ctx409.exception.winning_writer_id, "writer-A")
                self.assertEqual(ctx409.exception.conflicting_writer_id, "writer-B")

                # Writer A advances to v3; now a lagging Writer C with ancient v1 (no active lease)
                # gets StaleRevisionConflictError (HTTP 412)!
                v3_receipt = client.cas_write(
                    "state.bin",
                    b'{"v":3,"by":"A"}',
                    expected_revision=v2_receipt.new_revision,
                    expected_etag=v2_receipt.new_etag,
                    writer_id="writer-A",
                )
                self.assertEqual(v3_receipt.version, 3)

                with self.assertRaises(StaleRevisionConflictError) as ctx412:
                    client.cas_write(
                        "state.bin",
                        b'{"v":2,"by":"C-lagging"}',
                        expected_revision=v1.revision_id,
                        expected_etag=v1.etag,
                        writer_id="writer-C",
                    )
                self.assertEqual(ctx412.exception.http_status, 412)
                self.assertEqual(ctx412.exception.conflict_kind, "stale_revision")

                metrics = bus.metrics_snapshot()
                self.assertEqual(metrics["put_200_commits"], 2)
                self.assertEqual(metrics["put_200_replays"], 1)
                self.assertEqual(metrics["put_409_concurrent_conflicts"], 1)
                self.assertEqual(metrics["put_409_replay_conflicts"], 1)
                self.assertEqual(metrics["put_412_stale_refusals"], 1)

            # Verify FVJR journal chain recorded every bus operation cleanly.
            with JournalReader(j_data, j_idx) as reader:
                frame_count = reader.verify()
                self.assertGreaterEqual(frame_count, 6)

    def test_windows_loopback_concurrent_readers_and_racing_cas_writers_stress(self) -> None:
        payload = _deterministic_payload(262_144)  # 256 KiB
        with LoopbackRangeBusServer() as bus:
            v1 = bus.register_resource("shared.bin", payload, writer_id="genesis")
            v1_cas = bus.register_resource("cas-race.bin", b"initial-state", writer_id="genesis")

            # 24 concurrent reader threads doing multi-range coalesced + multipart pinned observations.
            def reader_worker(worker_idx: int) -> str:
                client = LoopbackRangeBusClient(bus.base_url)
                offset = (worker_idx * 4096) % (len(payload) - 1024)
                specs = [
                    ByteRangeSpec(offset, 128, "a"),
                    ByteRangeSpec(offset + 140, 128, "b"),
                    ByteRangeSpec(len(payload) - 256, 256, "tail"),
                ]
                res = client.observe_session(
                    "shared.bin",
                    specs,
                    coalesce_gap=32,
                    use_multipart=(worker_idx % 2 == 0),
                    expected_etag=v1.etag,
                    expected_revision=v1.revision_id,
                )
                self.assertTrue(res.receipt.verify())
                self.assertEqual(res.slices[0].data, payload[offset : offset + 128])
                self.assertEqual(res.slices[2].data, payload[-256:])
                return res.receipt.session_merkle_root

            with ThreadPoolExecutor(max_workers=16) as pool:
                roots = list(pool.map(reader_worker, range(24)))
            self.assertEqual(len(roots), 24)

            # 12 concurrent CAS writers racing from the EXACT SAME base revision v1_cas.
            barrier = threading.Barrier(12)

            def cas_racer(idx: int) -> str:
                client = LoopbackRangeBusClient(bus.base_url)
                wid = f"racer-{idx:02d}"
                barrier.wait(timeout=5.0)
                try:
                    receipt = client.cas_write(
                        "cas-race.bin",
                        f"payload-from-{wid}".encode(),
                        expected_revision=v1_cas.revision_id,
                        expected_etag=v1_cas.etag,
                        writer_id=wid,
                    )
                    self.assertTrue(receipt.verify())
                    return "committed"
                except ConcurrentWriterConflictError:
                    return "concurrent_409"

            with ThreadPoolExecutor(max_workers=12) as pool:
                outcomes = list(pool.map(cas_racer, range(12)))

            self.assertEqual(outcomes.count("committed"), 1)
            self.assertEqual(outcomes.count("concurrent_409"), 11)

    def test_local_file_cas_concurrent_writer_vs_stale_classification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ledger.json").write_bytes(b'{"v":0}')
            store = LocalFileCASAddressSpace(
                root,
                budget=ResourceBudget(
                    max_bytes=4096, max_total_bytes=262_144, max_requests=256, max_memory_bytes=4096
                ),
            )
            d0 = store.describe("ledger.json")
            barrier = threading.Barrier(8)

            def local_racer(idx: int) -> str:
                wid = f"local-writer-{idx}"
                idem = hashlib.sha256(f"local-op-{idx}".encode("ascii")).hexdigest()
                barrier.wait(timeout=5.0)
                try:
                    res = store.write_cas(
                        d0.locator,
                        f'{{"v":1,"winner":"{wid}"}}'.encode(),
                        expected_revision=d0.revision_id,
                        idempotency_key=idem,
                        writer_id=wid,
                    )
                    return f"ok:{res.version}"
                except ConcurrentWriterConflictError:
                    return "concurrent_409"

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(local_racer, range(8)))
            self.assertEqual(results.count("ok:1"), 1)
            self.assertEqual(results.count("concurrent_409"), 7)

            # Advance to v2, then try writing from ancient v0 -> StaleRevisionConflictError (412)!
            d1 = store.describe("ledger.json")
            store.write_cas(
                d1.locator,
                b'{"v":2}',
                expected_revision=d1.revision_id,
                idempotency_key=hashlib.sha256(b"op-v2").hexdigest(),
                writer_id="advancer",
            )
            with self.assertRaises(StaleRevisionConflictError) as ctx:
                store.write_cas(
                    d0.locator,
                    b'{"v":999}',
                    expected_revision=d0.revision_id,
                    idempotency_key=hashlib.sha256(b"op-stale").hexdigest(),
                    writer_id="ancient-writer",
                )
            self.assertEqual(ctx.exception.http_status, 412)
            self.assertEqual(ctx.exception.conflict_kind, "stale_revision")

    def test_capability_entrypoints_round_trip(self) -> None:
        raw = _deterministic_payload(32_768)
        obs_out = execute_range_session_capability(
            {
                "resource_id": "cap-demo.bin",
                "resource_bytes_base64": base64.b64encode(raw).decode("ascii"),
                "ranges": [
                    {"start": 0, "length": 128, "label": "head"},
                    {"start": 16_384, "length": 256, "label": "mid"},
                ],
                "coalesce_gap": 16,
                "use_multipart": True,
            }
        )
        self.assertEqual(obs_out["status"], "verified")
        self.assertTrue(obs_out["receipt_verified"])
        self.assertLess(obs_out["bytes_observed"], obs_out["total_bytes"])
        self.assertTrue(verify_observation_session_receipt(obs_out["session_receipt"]))

        cas_out = execute_cas_writeback_capability(
            {
                "resource_id": "cap-cas.bin",
                "writer_id": "cap-tester",
                "initial_bytes_base64": base64.b64encode(b"v1-state").decode("ascii"),
                "payload_base64": base64.b64encode(b"v2-state").decode("ascii"),
            }
        )
        self.assertEqual(cas_out["status"], "committed")
        self.assertTrue(cas_out["receipt_verified"])
        self.assertEqual(cas_out["version"], 2)

    def test_non_loopback_server_or_client_refused(self) -> None:
        with self.assertRaises(PolicyError):
            LoopbackRangeBusServer(host="0.0.0.0")
        with self.assertRaises(PolicyError):
            LoopbackRangeBusClient("http://93.184.216.34:8080")


if __name__ == "__main__":
    unittest.main()
