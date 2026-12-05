"""Compare one bounded remote observation with a full-body baseline.

This benchmark uses an immutable public fixture and reports response-body
bytes, request count, and wall-clock timings. It does not include TLS/header
overhead in the body-byte comparison.
"""
from __future__ import annotations

import hashlib
import json
import time

from filevisor import RemoteHTTPSource, ResourceBudget
from filevisor.http_range import UrllibTransport


FIXTURE_URL = (
    "https://raw.githubusercontent.com/python/cpython/"
    "c76d734c1dbcce724cb570a541688406c28ad347/README.rst"
)
HOST = "raw.githubusercontent.com"
WINDOW = 64


def run() -> dict:
    transport = UrllibTransport()
    source = RemoteHTTPSource(
        FIXTURE_URL,
        allowed_hosts={HOST},
        budget=ResourceBudget(max_bytes=1_048_576, max_requests=4),
        transport=transport,
    )

    range_started = time.perf_counter_ns()
    descriptor = source.describe()
    if descriptor.size is None or descriptor.size <= WINDOW:
        raise RuntimeError("Fixture metadata does not support the benchmark")
    observed = source.read_range(0, WINDOW)
    range_elapsed = time.perf_counter_ns() - range_started

    full_started = time.perf_counter_ns()
    full_response = transport.request(
        "GET",
        FIXTURE_URL,
        {
            "User-Agent": "FileVisor-benchmark/0.1",
            "Accept": "*/*",
            "Accept-Encoding": "identity",
        },
        timeout=15.0,
        max_body_bytes=1_048_576,
    )
    full_elapsed = time.perf_counter_ns() - full_started

    if full_response.status != 200:
        raise RuntimeError(f"Full baseline returned HTTP {full_response.status}")
    if len(full_response.body) != descriptor.size:
        raise RuntimeError("Full baseline length differs from pinned metadata")
    if full_response.body[:WINDOW] != observed.data:
        raise RuntimeError("Range result differs from full-download baseline")
    if descriptor.etag and not descriptor.etag.startswith("W/"):
        if full_response.headers.get("etag") != descriptor.etag:
            raise RuntimeError("Full baseline ETag differs from range revision pin")

    range_bytes = observed.bytes_transferred
    full_bytes = len(full_response.body)
    result = {
        "fixture": descriptor.locator,
        "revision_id": descriptor.revision_id,
        "revision_strength": descriptor.revision_strength,
        "source_size_bytes": descriptor.size,
        "requested_range": [observed.start, observed.end],
        "range_body_bytes": range_bytes,
        "full_body_bytes": full_bytes,
        "body_bytes_saved": full_bytes - range_bytes,
        "body_bytes_reduction_ratio": round(1 - range_bytes / full_bytes, 6),
        "range_request_count": source.request_count,
        "full_request_count": 1,
        "range_elapsed_ms": round(range_elapsed / 1_000_000, 3),
        "full_elapsed_ms": round(full_elapsed / 1_000_000, 3),
        "range_sha256": observed.content_digest,
        "full_prefix_sha256": hashlib.sha256(full_response.body[:WINDOW]).hexdigest(),
        "result_matches_full_baseline": True,
        "scope": observed.scope,
        "measurement_scope": "response-body-bytes-not-wire-overhead",
    }
    return result


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True, indent=2))
