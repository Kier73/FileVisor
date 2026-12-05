"""Optional adapter into Structural-Vision's canonical contracts."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib


@dataclass(frozen=True)
class StructuralVisionBundle:
    source: object
    representation: object
    ground: object
    intention: object
    realizer: object
    receipt: object

    def to_dict(self):
        return {
            "source": self.source.to_dict(),
            "representation": self.representation.to_dict(),
            "ground": self.ground.to_dict(),
            "intention": self.intention.to_dict(),
            "realizer": self.realizer.to_dict(),
            "receipt": self.receipt.to_dict(),
        }


def build_bundle(observation, descriptor, *, task="observe remote byte range"):
    """Create canonical Structural-Vision contracts for one FileVisor result.

    Requires Structural-Vision to be importable in the active Python
    environment. No Structural-Vision contract code is copied or vendored.
    """
    try:
        from structural_vision.contracts import (
            EpistemicStatus, GroundSpec, LensSpec, ObserverIntention,
            ObservationReceipt, RealizerSpec, RepresentationRef,
            ResourceVector, SourceRef, SourceScope,
        )
    except ImportError as exc:
        raise RuntimeError(
            "Install the Structural-Vision source package to use this bridge"
        ) from exc

    source_scope = (
        SourceScope.COMPLETE_OBJECT
        if observation.scope == "complete-object"
        else SourceScope.VERIFIED_RANGE
    )
    source = SourceRef.from_bytes(
        observation.data,
        source_id=descriptor.source_id,
        revision=descriptor.revision_id,
        scope=source_scope,
        locator={
            "byte_start": observation.start,
            "byte_end": observation.end,
            "total_length": observation.total_length,
        },
        provenance={
            "transport": "https",
            "http_status": observation.response_status,
            "revision_strength": descriptor.revision_strength,
            "etag": descriptor.etag,
            "content_digest": observation.content_digest,
        },
    )
    representation_payload = {
        "kind": "raw-byte-window",
        "content_digest": observation.content_digest,
        "byte_count": len(observation.data),
        "scope": observation.scope,
    }
    representation = RepresentationRef.from_payload(
        "filevisor.raw-byte-window", "1", representation_payload,
    )
    ground = GroundSpec(
        ground_id="filevisor.remote-byte-window",
        revision="1",
        language="finite-byte-window",
        state_space={
            "domain": "Z/256Z^n",
            "byte_count": len(observation.data),
            "source_scope": observation.scope,
        },
        transitions=(),
        invariants=(
            "observed-bytes-are-exact",
            "interpretation-is-not-implied-by-byte-identity",
        ),
        observers=("raw-bytes", "sha256"),
        cost_model={
            "bytes_read": observation.bytes_transferred,
            "memory_bytes": len(observation.data),
        },
        evidence={
            "source_ref_digest": source.digest,
            "observation_digest": observation.content_digest,
        },
    )
    measured = ResourceVector(
        memory_bytes=len(observation.data),
        bytes_read=observation.bytes_transferred,
        communication_bytes=observation.bytes_transferred,
        verification_ops=1,
    )
    intention = ObserverIntention(
        ground=ground.ref,
        subject=source,
        task=task,
        observation={
            "operation": "bytes.range",
            "start": observation.start,
            "end": observation.end,
            "content_digest": observation.content_digest,
        },
        coordinate_domain="source-byte-offsets",
        budget=measured,
    )
    realizer = RealizerSpec(
        realizer_id="filevisor.https-range-reader",
        revision="0.1.0",
        capabilities=("bytes.range", "source.revision-check"),
        numerical_semantics="exact",
        evidence_tier="transport-verified",
    )
    receipt = ObservationReceipt(
        source=source,
        representation=representation,
        ground=ground.ref,
        intention=intention,
        realizer=realizer,
        status=EpistemicStatus.EXACT,
        output_digest=hashlib.sha256(observation.data).hexdigest(),
        evidence_scope=observation.scope,
        resources=measured,
        metadata={
            "filevisor_source_id": descriptor.source_id,
            "filevisor_revision_id": descriptor.revision_id,
            "filevisor_range_status": observation.response_status,
        },
    )
    if not receipt.verify():
        raise ValueError("Structural-Vision receipt failed self-verification")
    return StructuralVisionBundle(
        source, representation, ground, intention, realizer, receipt,
    )
