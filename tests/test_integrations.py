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
            locator="https://example.org/large.json",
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
            if exc.name == "mailcpu":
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

if __name__ == "__main__":
    unittest.main()
