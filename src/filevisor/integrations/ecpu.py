"""Optional bridge into E-CPU's exact finite DataGround and page-backed object store.

This adapter deliberately exposes candidate interpretations without choosing
one. A caller may supply a ComputationalObjectStore to retain only the
observed window; FileVisor never asks E-CPU to fetch the original remote file.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from ..contracts import safe_locator


@dataclass(frozen=True)
class FileVisorDataGround:
    ground: object
    provenance: Mapping[str, Any]
    manifest: object | None = None

    def candidate_views(self) -> dict[str, Any]:
        """Return bounded candidate lenses without selecting source semantics."""
        return {
            "source": dict(self.provenance),
            "candidate_survey": self.ground.candidate_views(),
            "interpretation_selected": None,
        }

    def interpret(self, kind: str, *, offset: int = 0, length: int | None = None):
        """Apply one caller-selected, versioned E-CPU lens to the observed window."""
        from mailcpu.data_ground import DataLens
        return self.ground.interpret(DataLens(kind, offset=offset, length=length))

    def verify_interpretation(self, claim: object) -> bool:
        """Re-evaluate a claim against the currently held or page-backed window."""
        return bool(self.ground.verify_interpretation(claim))

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": dict(self.provenance),
            "ground_scope": self.ground.source_scope,
            "ground_byte_sha256": self.ground.byte_sha256,
            "retention": "caller-page-store" if self.manifest is not None else "ephemeral-inline",
            "manifest": self.manifest.to_dict() if self.manifest is not None else None,
        }


def build_data_ground(
    observation,
    descriptor,
    *,
    window_offset: int = 0,
    length: int | None = None,
    store=None,
) -> FileVisorDataGround:
    """Build an E-CPU DataGround over at most 65,536 observed bytes.

    If a store is supplied, it must be an existing E-CPU
    ComputationalObjectStore. Only the selected observation window is stored;
    the unobserved remote object is never fetched or represented as resident.
    """
    from mailcpu.data_ground import DataGround, MAX_WINDOW

    if type(window_offset) is not int or window_offset < 0:
        raise ValueError("window_offset must be a non-negative integer")
    if window_offset > len(observation.data):
        raise ValueError("window_offset lies outside the observed range")
    selected_length = len(observation.data) - window_offset if length is None else length
    if type(selected_length) is not int or selected_length < 0:
        raise ValueError("length must be a non-negative integer")
    if selected_length > MAX_WINDOW:
        raise ValueError("E-CPU DataGround windows are limited to 65,536 bytes")
    if selected_length > len(observation.data) - window_offset:
        raise ValueError("selected window extends outside observed bytes")

    window = observation.data[window_offset:window_offset + selected_length]
    manifest = None
    if store is None:
        ground = DataGround(window)
        retention = "ephemeral-inline"
    else:
        if not callable(getattr(store, "put_bytes", None)) or not callable(
            getattr(store, "read_range", None)
        ):
            raise TypeError("store must implement the E-CPU ComputationalObjectStore interface")
        manifest = store.put_bytes(window, media_type="application/octet-stream")
        ground = DataGround.from_object_range(store, manifest, 0, len(window))
        retention = "caller-page-store"

    source_start = observation.start + window_offset
    source_end = source_start + selected_length - 1
    safe_source_locator, source_locator_digest = safe_locator(descriptor.locator)
    provenance = {
        "source_id": descriptor.source_id,
        "revision_id": descriptor.revision_id,
        "revision_strength": descriptor.revision_strength,
        "source_locator": safe_source_locator,
        "source_locator_sha256": source_locator_digest,
        "source_total_length": observation.total_length,
        "source_observation_scope": observation.scope,
        "source_observation_start": observation.start,
        "source_observation_end": observation.end,
        "parent_observation_sha256": observation.content_digest,
        "window_source_start": source_start,
        "window_source_end": source_end if selected_length else None,
        "window_length": selected_length,
        "window_sha256": ground.byte_sha256,
        "retention": retention,
    }
    return FileVisorDataGround(ground, provenance, manifest)


__all__ = ["FileVisorDataGround", "build_data_ground"]
