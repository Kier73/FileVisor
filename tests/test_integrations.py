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


if __name__ == "__main__":
    unittest.main()
