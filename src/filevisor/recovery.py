"""Consistent recovery envelopes and diagnostic-only obstruction taxonomy."""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Mapping

from .contracts import SourceChangedError, digest
from .journal import JournalCheckpoint, JournalError, JournalReader
from .operations import OperationLedger, OperationResultUnavailable
from .sessions import SessionCheckpoint, SessionCheckpointError, SessionCheckpointStore

_SCHEMA = "filevisor.recovery-envelope.v1"
_CODE = re.compile(r"[A-Z][A-Z0-9_.-]{0,127}\Z")
_CONFIDENCE = frozenset({"observed", "inferred", "hypothesized"})


class RecoveryEnvelopeError(ValueError):
    """A composed recovery cut is inconsistent or cannot be verified."""


@dataclass(frozen=True)
class RecoveryObstruction:
    """Open-vocabulary diagnostic; never a permission or recovery decision."""
    code: str
    family: str
    confidence: str
    message: str
    evidence: Mapping[str, Any]
    lineage: tuple[str, ...] = ()

    def __post_init__(self):
        if not isinstance(self.code, str) or not _CODE.fullmatch(self.code):
            raise ValueError("obstruction code must be a stable uppercase identifier")
        if not isinstance(self.family, str) or not self.family:
            raise ValueError("obstruction family must be non-empty")
        if self.confidence not in _CONFIDENCE:
            raise ValueError("confidence must be observed, inferred, or hypothesized")
        if not isinstance(self.message, str) or not isinstance(self.evidence, Mapping):
            raise TypeError("message/evidence have invalid types")
        if not isinstance(self.lineage, tuple) or any(not isinstance(x, str) or not x for x in self.lineage):
            raise TypeError("lineage must be a tuple of non-empty identifiers")
        digest("filevisor.recovery-obstruction.v1", self.to_dict(include_digest=False))

    def to_dict(self, *, include_digest=True):
        body = {"code": self.code, "family": self.family, "confidence": self.confidence,
                "message": self.message, "evidence": dict(self.evidence), "lineage": list(self.lineage)}
        if include_digest:
            body["digest"] = digest("filevisor.recovery-obstruction.v1", body)
        return body

    @classmethod
    def from_exception(cls, error: BaseException) -> "RecoveryObstruction":
        if isinstance(error, SourceChangedError):
            code, family, confidence = "SOURCE_REVISION_CHANGED", "source", "observed"
        elif isinstance(error, SessionCheckpointError):
            message = str(error).lower()
            if "backend fingerprint" in message:
                code, family = "BACKEND_FINGERPRINT_CHANGED", "interpreter"
            elif "source revision changed" in message:
                code, family = "SOURCE_REVISION_CHANGED", "source"
            elif "dependency set changed" in message:
                code, family = "SOURCE_DEPENDENCY_SET_CHANGED", "source"
            elif "weak revision" in message:
                code, family = "WEAK_REVISION_UNAUTHORIZED", "source"
            elif "unknown revision" in message:
                code, family = "UNKNOWN_REVISION_UNAUTHORIZED", "source"
            elif "snapshot missing" in message:
                code, family = "SNAPSHOT_ARTIFACT_UNAVAILABLE", "artifact"
            elif "verification" in message or "digest mismatch" in message:
                code, family = "CHECKPOINT_INTEGRITY_INVALID", "checkpoint"
            else:
                code, family = "SESSION_RESTORE_REFUSED", "checkpoint"
            confidence = "observed"
        elif isinstance(error, JournalError):
            code, family, confidence = "JOURNAL_PREFIX_INVALID", "journal", "observed"
        elif isinstance(error, OperationResultUnavailable):
            code, family, confidence = "COMMITTED_RESULT_UNAVAILABLE", "artifact", "observed"
        else:
            code, family, confidence = f"UNCLASSIFIED.{error.__class__.__name__.upper()}", "unknown", "hypothesized"
        return cls(code, family, confidence, str(error),
                   {"exception_type": error.__class__.__name__}, ())


@dataclass(frozen=True)
class RecoveryEnvelope:
    """One digest-bound cut across interpreter snapshot, journal, and operation ledger."""
    session: SessionCheckpoint
    operations: tuple[Mapping[str, Any], ...]
    envelope_digest: str = ""

    def __post_init__(self):
        if not isinstance(self.session, SessionCheckpoint) or not self.session.verify():
            raise RecoveryEnvelopeError("session checkpoint is invalid")
        if not isinstance(self.operations, tuple) or any(not isinstance(x, Mapping) for x in self.operations):
            raise RecoveryEnvelopeError("operation projection must be a tuple of mappings")
        ids = [item.get("operation_id") for item in self.operations]
        if len(ids) != len(set(ids)):
            raise RecoveryEnvelopeError("duplicate operation identities")
        try:
            expected = digest("filevisor.recovery-envelope.v1", self._body())
        except (TypeError, ValueError) as exc:
            raise RecoveryEnvelopeError("recovery envelope is not canonical JSON") from exc
        if not self.envelope_digest:
            object.__setattr__(self, "envelope_digest", expected)
        elif self.envelope_digest != expected:
            raise RecoveryEnvelopeError("recovery envelope digest mismatch")

    def _body(self):
        return {"schema": _SCHEMA, "session": self.session.to_dict(),
                "operations": [dict(item) for item in self.operations]}

    def verify(self):
        try:
            return self.session.verify() and self.envelope_digest == digest("filevisor.recovery-envelope.v1", self._body())
        except (TypeError, ValueError):
            return False

    def to_dict(self):
        if not self.verify():
            raise RecoveryEnvelopeError("recovery envelope failed verification")
        return {**self._body(), "envelope_digest": self.envelope_digest}

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, Mapping) or set(value) != {"schema", "session", "operations", "envelope_digest"}:
            raise RecoveryEnvelopeError("recovery envelope schema mismatch")
        if value["schema"] != _SCHEMA or not isinstance(value["operations"], list):
            raise RecoveryEnvelopeError("unsupported recovery envelope schema")
        try:
            return cls(SessionCheckpoint.from_dict(value["session"]),
                       tuple(dict(item) for item in value["operations"]), value["envelope_digest"])
        except (KeyError, TypeError, ValueError) as exc:
            if isinstance(exc, RecoveryEnvelopeError):
                raise
            raise RecoveryEnvelopeError("invalid recovery envelope") from exc

    @classmethod
    def capture(cls, *, session_store: SessionCheckpointStore, ledger: OperationLedger,
                session_id: str, interpreter: str, backend_fingerprint: str,
                snapshot: bytes, source_pins, cursors: Mapping[str, Any],
                logical_time: int) -> "RecoveryEnvelope":
        """Capture both planes while the shared journal excludes concurrent transitions."""
        if not isinstance(session_store, SessionCheckpointStore) or not isinstance(ledger, OperationLedger):
            raise TypeError("session_store and ledger have invalid types")
        def capture_at(checkpoint: JournalCheckpoint):
            session = session_store.capture(session_id=session_id, interpreter=interpreter,
                backend_fingerprint=backend_fingerprint, journal=checkpoint, snapshot=snapshot,
                source_pins=source_pins, cursors=cursors, logical_time=logical_time)
            return cls(session, ledger.projection())
        return ledger.journal.consistent_cut(capture_at)

    def verify_against(self, reader: JournalReader, ledger: OperationLedger):
        if not self.verify():
            raise RecoveryEnvelopeError("recovery envelope failed verification")
        if not isinstance(reader, JournalReader) or not isinstance(ledger, OperationLedger):
            raise TypeError("reader and ledger have invalid types")
        count = reader.verify()
        if count != self.session.journal.sequence:
            raise RecoveryEnvelopeError("journal frontier differs from recovery envelope")
        frames = list(reader.frames())
        if frames:
            if frames[-1].receipt != self.session.journal.previous_receipt:
                raise RecoveryEnvelopeError("journal terminal receipt differs from recovery envelope")
            if frames[-1].logical_time != self.session.journal.last_time:
                raise RecoveryEnvelopeError("journal logical time differs from recovery envelope")
        elif self.session.journal.sequence != 0:
            raise RecoveryEnvelopeError("empty journal cannot satisfy non-empty recovery frontier")
        if ledger.projection() != self.operations:
            raise RecoveryEnvelopeError("operation ledger projection differs from recovery envelope")
        return True


def classify_recovery_obstruction(error: BaseException) -> RecoveryObstruction:
    """Classify for diagnosis only; authoritative validators still decide what may resume."""
    if not isinstance(error, BaseException):
        raise TypeError("error must be an exception")
    return RecoveryObstruction.from_exception(error)


__all__ = ["RecoveryEnvelopeError", "RecoveryObstruction", "RecoveryEnvelope",
           "classify_recovery_obstruction"]
