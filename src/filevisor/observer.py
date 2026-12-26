"""Progressive observer: plan, evidence, result, then a verifiable receipt."""
from __future__ import annotations

import hashlib
from typing import Iterator

from .contracts import ObservationEvent, ObservationReceipt


def observe_range(source, start: int, length: int) -> Iterator[ObservationEvent]:
    """Yield an exact range result without materializing the remote object."""
    yield ObservationEvent("plan", {
        "operation": "bytes.range",
        "requested_start": start,
        "requested_length": length,
        "strategy": "https-range",
        "retention": "stateless",
    })
    observation = source.read_range(start, length)
    descriptor = source.describe()
    evidence = observation.to_dict()
    evidence["source"] = descriptor.to_dict()
    yield ObservationEvent("evidence", evidence)
    yield ObservationEvent("result", {
        "kind": "bytes",
        "byte_count": len(observation.data),
        "sha256": observation.content_digest,
        "scope": observation.scope,
        "complete_object": observation.scope == "complete-object",
    }, data=observation.data)
    receipt = ObservationReceipt.create(
        source_id=observation.source_id,
        revision_id=observation.revision_id,
        locator={"start": observation.start, "end": observation.end},
        result_digest=hashlib.sha256(observation.data).hexdigest(),
        epistemic_status="exact",
        evidence_scope=observation.scope,
        revision_strength=descriptor.revision_strength,
        resources={
            "bytes_read": observation.bytes_transferred,
            "bytes_transferred": source.bytes_transferred,
            "requests": source.request_count,
            "retries": source.retry_count,
            "memory_peak_estimate": len(observation.data),
        },
    )
    yield ObservationEvent("receipt", receipt.to_dict())
