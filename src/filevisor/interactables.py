"""Generate safe, declarative UI descriptions from verified interpretations.

These are presentation schemas, not executable actions. A selected lens must
verify against the held observation before an interactable can be emitted.
"""
from __future__ import annotations

from typing import Any
from hashlib import sha256
from urllib.parse import urlsplit, urlunsplit


def _safe_locator(value: str) -> tuple[str, str | None]:
    """Remove query/fragment credentials while preserving a stable digest."""
    if "://" not in value:
        return value, None
    parts = urlsplit(value)
    safe = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    return safe, sha256(value.encode("utf-8")).hexdigest()


_COMPONENTS = {
    "json": ("json-tree", ("expand-collapse", "copy-json-pointer")),
    "utf8": ("text-view", ("select-text", "copy-text")),
    "uint-be": ("numeric-value", ("copy-value",)),
    "uint-le": ("numeric-value", ("copy-value",)),
    "ipv4-datagram": ("packet-view", ("expand-header-fields", "copy-field")),
    "opaque": ("hex-view", ("select-byte-range", "copy-bytes")),
}


def render_interactable(adapter, claim) -> dict[str, Any]:
    """Create a read-only presentation schema from a verified E-CPU claim."""
    if not adapter.verify_interpretation(claim):
        raise ValueError("Interpretation does not verify against the observed window")

    lens = claim.lens.kind
    component, controls = _COMPONENTS.get(
        lens, ("opaque-view", ("select-byte-range", "copy-bytes"))
    )
    provenance = dict(adapter.provenance)
    safe_locator, locator_digest = _safe_locator(provenance["source_locator"])
    return {
        "schema": "filevisor.interactable.v1",
        "component": component,
        "read_only": True,
        "source": {
            "source_id": provenance["source_id"],
            "revision_id": provenance["revision_id"],
            "revision_strength": provenance["revision_strength"],
            "locator": safe_locator,
            "locator_sha256": locator_digest,
            "range": {
                "start": provenance["window_source_start"],
                "end": provenance["window_source_end"],
                "total_length": provenance["source_total_length"],
            },
            "scope": provenance["source_observation_scope"],
        },
        "evidence": {
            "parent_observation_sha256": provenance["parent_observation_sha256"],
            "window_sha256": provenance["window_sha256"],
        },
        "representation": claim.to_dict(),
        "controls": [
            {"id": name, "kind": "presentation-only"} for name in controls
        ],
        "operations": [],
        "authority": {
            "granted": False,
            "reason": "A presentation interpretation does not grant execution or write authority.",
        },
    }


__all__ = ["render_interactable"]
