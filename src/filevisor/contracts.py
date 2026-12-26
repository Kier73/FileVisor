"""Immutable, transport-neutral contracts for remote observations."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import re
from typing import Any, Mapping
from urllib.parse import urlsplit, urlunsplit


class FileVisorError(Exception):
    """Base class for typed, user-presentable FileVisor failures."""


class TransportError(FileVisorError):
    """Retryable failure while establishing or using an admitted transport."""


class PolicyError(FileVisorError):
    pass


class ProtocolError(FileVisorError):
    pass


class RangeNotSupported(ProtocolError):
    pass


class RangeNotSatisfiable(ProtocolError):
    pass


class SourceChangedError(ProtocolError):
    pass


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False,
    ).encode("utf-8")


def digest(domain: str, value: Any) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,95}", domain):
        raise ValueError("Invalid digest domain")
    return hashlib.sha256(domain.encode("ascii") + b"\x00" + canonical_json(value)).hexdigest()


def source_identity(url: str) -> str:
    parsed = urlsplit(url)
    canonical = urlunsplit((
        parsed.scheme.lower(), parsed.netloc.lower(),
        parsed.path or "/", parsed.query, "",
    ))
    return digest("filevisor.source.v1", {"url": canonical})


def safe_source_locator(url: str) -> str:
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = f":{parsed.port}" if parsed.port and parsed.port not in (80, 443) else ""
    return urlunsplit((parsed.scheme.lower(), host.lower() + port, parsed.path or "/", "", ""))


def safe_locator(url: str) -> tuple[str, str | None]:
    if "://" not in url:
        return url, None
    return safe_source_locator(url), hashlib.sha256(url.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ResourceBudget:
    max_bytes: int = 1_048_576
    max_total_bytes: int = 16_777_216
    max_requests: int = 8
    max_memory_bytes: int = 2_097_152
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        for name in ("max_bytes", "max_total_bytes", "max_requests", "max_memory_bytes"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if isinstance(self.timeout_seconds, bool) or not isinstance(self.timeout_seconds, (int, float)) or not 0 < self.timeout_seconds <= 120:
            raise ValueError("timeout_seconds must be in (0, 120]")


@dataclass(frozen=True)
class SourceDescriptor:
    source_id: str
    locator: str = field(repr=False)
    size: int | None
    media_type: str | None
    etag: str | None
    last_modified: str | None
    range_advertised: bool
    revision_id: str
    revision_strength: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[0-9a-f]{64}", self.source_id):
            raise ValueError("Invalid source identity")
        if self.size is not None and (type(self.size) is not int or self.size < 0):
            raise ValueError("Invalid source size")
        if self.revision_strength not in ("strong", "weak", "unknown"):
            raise ValueError("Invalid revision strength")
        if not re.fullmatch(r"[0-9a-f]{64}", self.revision_id):
            raise ValueError("Invalid revision identity")

    def to_dict(self) -> dict[str, Any]:
        locator, locator_digest = safe_locator(self.locator)
        return {
            "source_id": self.source_id, "locator": locator,
            "locator_sha256": locator_digest,
            "size": self.size, "media_type": self.media_type,
            "etag": self.etag, "last_modified": self.last_modified,
            "range_advertised": self.range_advertised,
            "revision_id": self.revision_id,
            "revision_strength": self.revision_strength,
        }


@dataclass(frozen=True)
class RevisionPin:
    source_id: str
    revision_id: str
    strength: str
    etag: str | None = None
    last_modified: str | None = None
    size: int | None = None

    @classmethod
    def from_descriptor(cls, descriptor: SourceDescriptor) -> "RevisionPin":
        return cls(
            descriptor.source_id, descriptor.revision_id,
            descriptor.revision_strength, descriptor.etag,
            descriptor.last_modified, descriptor.size,
        )


@dataclass(frozen=True)
class RangeObservation:
    source_id: str
    revision_id: str
    start: int
    end: int
    total_length: int
    data: bytes = field(repr=False)
    content_digest: str = ""
    bytes_transferred: int = 0
    response_status: int = 206
    scope: str = "verified-range"

    def __post_init__(self) -> None:
        if not isinstance(self.data, bytes):
            raise TypeError("Observation data must be bytes")
        if self.start < 0 or self.end < self.start or self.total_length <= self.end:
            raise ValueError("Invalid observed range coordinates")
        actual = hashlib.sha256(self.data).hexdigest()
        if len(self.data) != self.end - self.start + 1:
            raise ValueError("Observed byte count does not match range")
        if self.content_digest and self.content_digest != actual:
            raise ValueError("Observation digest mismatch")
        if self.bytes_transferred != len(self.data):
            raise ValueError("Transferred byte count must match accepted range bytes")
        if self.scope not in ("verified-range", "complete-object"):
            raise ValueError("Invalid observation scope")
        covers_object = self.start == 0 and self.end == self.total_length - 1
        if (self.scope == "complete-object") != covers_object:
            raise ValueError("Observation scope contradicts its byte coverage")
        object.__setattr__(self, "content_digest", actual)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id, "revision_id": self.revision_id,
            "start": self.start, "end": self.end,
            "total_length": self.total_length,
            "byte_count": len(self.data), "content_digest": self.content_digest,
            "bytes_transferred": self.bytes_transferred,
            "response_status": self.response_status, "scope": self.scope,
        }


@dataclass(frozen=True)
class ObservationReceipt:
    source_id: str
    revision_id: str
    locator: Mapping[str, Any]
    result_digest: str
    epistemic_status: str
    evidence_scope: str
    resources: Mapping[str, int]
    revision_strength: str = "unknown"
    receipt_digest: str = ""

    @classmethod
    def create(
        cls, *, source_id: str, revision_id: str,
        locator: Mapping[str, Any], result_digest: str,
        epistemic_status: str, evidence_scope: str,
        resources: Mapping[str, int],
        revision_strength: str = "unknown",
    ) -> "ObservationReceipt":
        payload = {
            "source_id": source_id, "revision_id": revision_id,
            "locator": dict(locator), "result_digest": result_digest,
            "epistemic_status": epistemic_status,
            "evidence_scope": evidence_scope, "resources": dict(resources),
            "revision_strength": revision_strength,
        }
        return cls(**payload, receipt_digest=digest("filevisor.receipt.v1", payload))

    def __post_init__(self) -> None:
        if self.revision_strength not in ("strong", "weak", "unknown"):
            raise ValueError("Invalid receipt revision strength")

    def verify(self) -> bool:
        payload = {
            "source_id": self.source_id, "revision_id": self.revision_id,
            "locator": dict(self.locator), "result_digest": self.result_digest,
            "epistemic_status": self.epistemic_status,
            "evidence_scope": self.evidence_scope, "resources": dict(self.resources),
            "revision_strength": self.revision_strength,
        }
        return self.receipt_digest == digest("filevisor.receipt.v1", payload)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id, "revision_id": self.revision_id,
            "locator": dict(self.locator), "result_digest": self.result_digest,
            "epistemic_status": self.epistemic_status,
            "evidence_scope": self.evidence_scope,
            "resources": dict(self.resources),
            "revision_strength": self.revision_strength,
            "receipt_digest": self.receipt_digest,
        }


@dataclass(frozen=True)
class ObservationEvent:
    kind: str
    payload: Mapping[str, Any]
    data: bytes | None = field(default=None, repr=False)

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "payload": dict(self.payload)}
