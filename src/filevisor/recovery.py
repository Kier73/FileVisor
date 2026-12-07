"""Consistent recovery envelopes and diagnostic-only obstruction taxonomy."""
from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Mapping

from .artifacts import ArtifactRef, ArtifactStoreError, ObservationLedger
from .contracts import SourceChangedError, canonical_json, digest
from .journal import JournalCheckpoint, JournalError, JournalReader
from .operations import OperationLedger, OperationResultUnavailable
from .sessions import SessionCheckpoint, SessionCheckpointError, SessionCheckpointStore

_LEGACY_SCHEMA = "filevisor.recovery-envelope.v1"
_SCHEMA = "filevisor.recovery-envelope.v2"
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
    """One digest-bound cut across interpreter state, operations, and observation evidence."""

    session: SessionCheckpoint
    operations: tuple[Mapping[str, Any], ...]
    envelope_digest: str = ""
    observations: tuple[Mapping[str, Any], ...] = ()
    observation_uses: tuple[Mapping[str, Any], ...] = ()
    schema: str = _SCHEMA

    def __post_init__(self):
        if not isinstance(self.session, SessionCheckpoint) or not self.session.verify():
            raise RecoveryEnvelopeError("session checkpoint is invalid")
        if not isinstance(self.operations, tuple) or any(not isinstance(x, Mapping) for x in self.operations):
            raise RecoveryEnvelopeError("operation projection must be a tuple of mappings")
        if not isinstance(self.observations, tuple) or any(
            not isinstance(x, Mapping) for x in self.observations
        ):
            raise RecoveryEnvelopeError("observation projection must be a tuple of mappings")
        if not isinstance(self.observation_uses, tuple) or any(
            not isinstance(x, Mapping) for x in self.observation_uses
        ):
            raise RecoveryEnvelopeError("observation-use projection must be a tuple of mappings")
        if self.schema not in (_LEGACY_SCHEMA, _SCHEMA):
            raise RecoveryEnvelopeError("unsupported recovery envelope schema")
        if self.schema == _LEGACY_SCHEMA and (self.observations or self.observation_uses):
            raise RecoveryEnvelopeError("legacy recovery envelopes cannot carry observation projections")
        ids = [item.get("operation_id") for item in self.operations]
        if len(ids) != len(set(ids)):
            raise RecoveryEnvelopeError("duplicate operation identities")
        domain = self._digest_domain()
        try:
            expected = digest(domain, self._body())
        except (TypeError, ValueError) as exc:
            raise RecoveryEnvelopeError("recovery envelope is not canonical JSON") from exc
        if not self.envelope_digest:
            object.__setattr__(self, "envelope_digest", expected)
        elif not isinstance(self.envelope_digest, str) or self.envelope_digest != expected:
            raise RecoveryEnvelopeError("recovery envelope digest mismatch")

    def _digest_domain(self):
        return (
            "filevisor.recovery-envelope.v1"
            if self.schema == _LEGACY_SCHEMA
            else "filevisor.recovery-envelope.v2"
        )

    def _body(self):
        body = {
            "schema": self.schema,
            "session": self.session.to_dict(),
            "operations": [dict(item) for item in self.operations],
        }
        if self.schema == _SCHEMA:
            body["observations"] = [dict(item) for item in self.observations]
            body["observation_uses"] = [dict(item) for item in self.observation_uses]
        return body

    def verify(self):
        try:
            return (
                self.session.verify()
                and self.envelope_digest == digest(self._digest_domain(), self._body())
            )
        except (TypeError, ValueError):
            return False

    def to_dict(self):
        if not self.verify():
            raise RecoveryEnvelopeError("recovery envelope failed verification")
        return {**self._body(), "envelope_digest": self.envelope_digest}

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, Mapping):
            raise RecoveryEnvelopeError("recovery envelope must be an object")
        schema = value.get("schema")
        if schema == _LEGACY_SCHEMA:
            fields = {"schema", "session", "operations", "envelope_digest"}
            if set(value) != fields or not isinstance(value["operations"], list):
                raise RecoveryEnvelopeError("legacy recovery envelope schema mismatch")
            try:
                return cls(
                    SessionCheckpoint.from_dict(value["session"]),
                    tuple(dict(item) for item in value["operations"]),
                    value["envelope_digest"],
                    (),
                    (),
                    _LEGACY_SCHEMA,
                )
            except (KeyError, TypeError, ValueError) as exc:
                if isinstance(exc, RecoveryEnvelopeError):
                    raise
                raise RecoveryEnvelopeError("invalid legacy recovery envelope") from exc
        if schema == _SCHEMA:
            fields = {
                "schema", "session", "operations", "observations",
                "observation_uses", "envelope_digest",
            }
            if set(value) != fields or any(
                not isinstance(value[name], list)
                for name in ("operations", "observations", "observation_uses")
            ):
                raise RecoveryEnvelopeError("recovery envelope schema mismatch")
            try:
                return cls(
                    SessionCheckpoint.from_dict(value["session"]),
                    tuple(dict(item) for item in value["operations"]),
                    value["envelope_digest"],
                    tuple(dict(item) for item in value["observations"]),
                    tuple(dict(item) for item in value["observation_uses"]),
                    _SCHEMA,
                )
            except (KeyError, TypeError, ValueError) as exc:
                if isinstance(exc, RecoveryEnvelopeError):
                    raise
                raise RecoveryEnvelopeError("invalid recovery envelope") from exc
        raise RecoveryEnvelopeError("unsupported recovery envelope schema")

    @staticmethod
    def _json_projection(payload):
        return json.loads(canonical_json(dict(payload)).decode("utf-8"))

    @classmethod
    def capture(
        cls, *, session_store: SessionCheckpointStore, ledger: OperationLedger,
        session_id: str, interpreter: str, backend_fingerprint: str,
        snapshot: bytes, source_pins, cursors: Mapping[str, Any],
        logical_time: int,
    ) -> "RecoveryEnvelope":
        """Capture all recovery planes while the shared journal excludes transitions."""
        if not isinstance(session_store, SessionCheckpointStore) or not isinstance(ledger, OperationLedger):
            raise TypeError("session_store and ledger have invalid types")

        def capture_at(checkpoint: JournalCheckpoint):
            session = session_store.capture(
                session_id=session_id, interpreter=interpreter,
                backend_fingerprint=backend_fingerprint, journal=checkpoint,
                snapshot=snapshot, source_pins=source_pins,
                cursors=cursors, logical_time=logical_time,
            )
            with JournalReader(
                ledger.journal.data_path, ledger.journal.index_path
            ) as reader:
                if reader.verify() != checkpoint.sequence:
                    raise RecoveryEnvelopeError("journal changed while capturing the recovery cut")
                frames = list(reader.frames())
            observations = tuple(
                cls._json_projection(frame.payload)
                for frame in frames
                if frame.payload.get("kind") == "observation.recorded"
            )
            observation_uses = tuple(
                cls._json_projection(frame.payload)
                for frame in frames
                if frame.payload.get("kind") == "duckdb.observation.reused"
            )
            return cls(
                session,
                ledger.projection(),
                observations=observations,
                observation_uses=observation_uses,
            )

        return ledger.journal.consistent_cut(capture_at)

    @staticmethod
    def _verify_observation_uses(
        frames, ledger: OperationLedger, session: SessionCheckpoint
    ):
        use_events = [
            frame.payload for frame in frames
            if frame.payload.get("kind") == "duckdb.observation.reused"
        ]
        if not use_events:
            return True

        records = list(iter_observation_records_from_frames(frames))
        records_by_digest = {record.record_digest: record for record in records}
        operation_ids = {
            item["operation_id"] for item in ledger.projection()
        }
        pins_by_source = {pin.source_id: pin for pin in session.source_pins}

        for event in use_events:
            if set(event) != {"kind", "operation_id", "use"}:
                raise RecoveryEnvelopeError("observation reuse event schema mismatch")
            operation_id = event["operation_id"]
            if operation_id not in operation_ids:
                raise RecoveryEnvelopeError("observation reuse references an unknown operation")
            use = event["use"]
            if not isinstance(use, Mapping):
                raise RecoveryEnvelopeError("observation reuse payload is invalid")
            legacy_fields = {"path", "start", "end", "record_digests"}
            current_fields = legacy_fields | {
                "source_id", "revision_id", "revision_strength", "weak_revision_opt_in"
            }
            if set(use) not in (legacy_fields, current_fields):
                raise RecoveryEnvelopeError("observation reuse locator schema mismatch")
            path, start, end, digests = (
                use.get("path"), use.get("start"), use.get("end"), use.get("record_digests")
            )
            if (
                not isinstance(path, str) or not path or len(path) > 1024
                or type(start) is not int or start < 0
                or type(end) is not int or end < start
                or not isinstance(digests, list) or not digests
                or any(not isinstance(item, str) or not re.fullmatch(r"[0-9a-f]{64}", item) for item in digests)
                or digests != sorted(set(digests))
            ):
                raise RecoveryEnvelopeError("observation reuse range is invalid")

            selected = []
            for record_digest in digests:
                record = records_by_digest.get(record_digest)
                if record is None:
                    raise RecoveryEnvelopeError("reused observation record is missing from the journal")
                selected.append(record)

            source_ids = {record.receipt.source_id for record in selected}
            if len(source_ids) != 1:
                raise RecoveryEnvelopeError("one observation reuse spans multiple source identities")
            source_id = next(iter(source_ids))
            pin = pins_by_source.get(source_id)
            if pin is None:
                raise RecoveryEnvelopeError("reused observation has no checkpoint source pin")
            revision_ids = {record.receipt.revision_id for record in selected}
            if revision_ids != {pin.revision_id}:
                raise RecoveryEnvelopeError("reused observation revision differs from checkpoint source pin")
            if any(record.receipt.revision_strength != pin.strength for record in selected):
                raise RecoveryEnvelopeError("reused observation revision strength differs from source pin")

            weak_opt_in = False
            if set(use) == current_fields:
                if (
                    use["source_id"] != source_id
                    or use["revision_id"] != pin.revision_id
                    or use["revision_strength"] != pin.strength
                    or type(use["weak_revision_opt_in"]) is not bool
                ):
                    raise RecoveryEnvelopeError("observation reuse pin metadata mismatch")
                weak_opt_in = use["weak_revision_opt_in"]
            if pin.strength == "weak" and not weak_opt_in:
                raise RecoveryEnvelopeError("weak observation reuse lacks recorded opt-in")

            try:
                resolved = ObservationLedger.read_covered_range(
                    selected,
                    ledger.artifacts,
                    path=path,
                    start=start,
                    length=end - start + 1,
                    current_revision=pin,
                    allow_weak_revision=weak_opt_in,
                )
            except ArtifactStoreError as exc:
                raise RecoveryEnvelopeError("reused observation artifact failed integrity verification") from exc
            if resolved is None or resolved[1] != tuple(digests):
                raise RecoveryEnvelopeError("reused observation evidence is incomplete or unavailable")

        return True


    def referenced_artifacts(self) -> tuple[ArtifactRef, ...]:
        """Return the artifact roots carried by this envelope.

        This is one input to a complete store-wide catalogue, not proof that
        the envelope is the only durable root in the store.
        """
        if not self.verify():
            raise RecoveryEnvelopeError("recovery envelope failed verification")
        roots: dict[str, ArtifactRef] = {self.session.snapshot.sha256: self.session.snapshot}
        for operation in self.operations:
            raw_result = operation.get("result")
            if raw_result is not None:
                ref = ArtifactRef.from_dict(raw_result)
                previous = roots.get(ref.sha256)
                if previous is not None and previous.byte_count != ref.byte_count:
                    raise RecoveryEnvelopeError("conflicting artifact lengths in operation roots")
                roots[ref.sha256] = ref
        for event in self.observations:
            if event.get("kind") != "observation.recorded":
                continue
            record = event.get("record")
            if not isinstance(record, Mapping):
                raise RecoveryEnvelopeError("observation root has no record")
            raw_artifact = record.get("artifact")
            if raw_artifact is None:
                continue
            ref = ArtifactRef.from_dict(raw_artifact)
            previous = roots.get(ref.sha256)
            if previous is not None and previous.byte_count != ref.byte_count:
                raise RecoveryEnvelopeError("conflicting artifact lengths in observation roots")
            roots[ref.sha256] = ref
        return tuple(roots[key] for key in sorted(roots))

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

        actual_observations = tuple(
            self._json_projection(frame.payload)
            for frame in frames
            if frame.payload.get("kind") == "observation.recorded"
        )
        actual_uses = tuple(
            self._json_projection(frame.payload)
            for frame in frames
            if frame.payload.get("kind") == "duckdb.observation.reused"
        )
        if self.schema == _SCHEMA and (
            actual_observations != self.observations
            or actual_uses != self.observation_uses
        ):
            raise RecoveryEnvelopeError("observation evidence projection differs from recovery envelope")
        self._verify_observation_uses(frames, ledger, self.session)
        return True


def iter_observation_records_from_frames(frames):
    """Reconstruct observation records from an already verified journal frame sequence."""
    from .artifacts import ObservationRecord

    for frame in frames:
        if frame.payload.get("kind") == "observation.recorded":
            raw = frame.payload.get("record")
            if not isinstance(raw, Mapping):
                raise RecoveryEnvelopeError("journal observation event has no record")
            try:
                yield ObservationRecord.from_dict(raw)
            except (TypeError, ValueError) as exc:
                raise RecoveryEnvelopeError("journal observation record is invalid") from exc


def classify_recovery_obstruction(error: BaseException) -> RecoveryObstruction:
    """Classify for diagnosis only; authoritative validators still decide what may resume."""
    if not isinstance(error, BaseException):
        raise TypeError("error must be an exception")
    return RecoveryObstruction.from_exception(error)


__all__ = ["RecoveryEnvelopeError", "RecoveryObstruction", "RecoveryEnvelope",
           "classify_recovery_obstruction"]
