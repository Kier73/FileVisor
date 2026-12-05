"""Optional bridge from FileVisor evidence into VL-64's byte fabric.

The bridge imports research-layer code only when requested. FileVisor's core
remains independent of the VL-64 checkout and its optional experiment modules.
"""
from __future__ import annotations

import importlib


def adapt_capture(observation, descriptor, *, capture_bytes_fn=None):
    """Translate one FileVisor observation into VL-64's capture envelope."""
    if capture_bytes_fn is None:
        module = importlib.import_module("experiments.byte_fabric.sources")
        capture_bytes_fn = module.capture_bytes
    complete = observation.scope == "complete-object"
    return capture_bytes_fn(
        observation.data,
        source=descriptor.locator,
        complete=complete,
        total_bytes=observation.total_length,
        transport={
            "kind": "filevisor-https-range",
            "http_status": observation.response_status,
            "range_start": observation.start,
            "range_end": observation.end,
            "revision_id": observation.revision_id,
            "content_digest": observation.content_digest,
        },
    )


def build_ground(observation, descriptor, *, hint="", capture_bytes_fn=None, ground_fn=None):
    """Build the existing VL-64 Generic Byte Ground from admitted evidence."""
    capture = adapt_capture(
        observation, descriptor, capture_bytes_fn=capture_bytes_fn,
    )
    if ground_fn is None:
        module = importlib.import_module("experiments.byte_fabric.ground")
        ground_fn = module.ground_for_capture
    return ground_fn(capture, hint=hint)
