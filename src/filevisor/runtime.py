"""R5 Unified Headless I/O Runtime & Revision-Pinned Virtual Resource Handles.

Composes FileVisor's R0-R4 and R8 primitives (JournalWriter, ArtifactStore,
ObservationLedger, OperationLedger, SessionCheckpointStore, RecoveryEnvelope,
and optional RecoveryLineage) behind a single handle-oriented facade that
directly satisfies The Virtual Layer's ExternalSpaceMount + RevisionPin
contract without mandatory external dependencies.

Governing state-cut and bounded-access invariants:
1. Session cut:
   S_k = (id, intent/plan, source_pins, observations, interpreter_snapshot,
          journal_k, artifacts, envelope_k)
2. Local strong revision pin (O(1) bounded boundary probe, <= 2 * edge_bytes):
   pi_local(p) = (size, mtime_ns, H(b_[0, W)), H(b_[max(0, L-W), L)))
3. Fail-closed drift law (freshness="current"):
   pi_live(h) != pi_pinned(h)  ==>  raise SourceChangedError
4. Bounded read law:
   0 <= length <= budget.max_bytes  and  cumulative_bytes <= budget.max_total_bytes
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import threading
from typing import Any, Mapping, Protocol, runtime_checkable

from .artifacts import (
    ArtifactStore,
    ObservationLedger,
    ObservationRecord,
    iter_observation_records,
)
from .contracts import (
    ObservationReceipt,
    PolicyError,
    RangeNotSatisfiable,
    RangeObservation,
    ResourceBudget,
    RevisionPin,
    SourceChangedError,
    SourceDescriptor,
    canonical_json,
    digest,
    safe_source_locator,
    source_identity,
)
from .http_range import RemoteHTTPSource
from .journal import JournalCheckpoint, JournalReader, JournalWriter, ZERO_RECEIPT
from .lineage import (
    RecoveryLineage,
    RecoveryLineageHead,
    SQLiteRecoveryLineageAuthority,
)
from .operations import OperationLedger
from .recovery import RecoveryEnvelope, RecoveryObstruction
from .sessions import SessionCheckpointStore

_SPACE_ID_RE = re.compile(r"\A[A-Za-z0-9._:@/-]{1,128}\Z")
_DEFAULT_EDGE_BYTES = 4096
_DEFAULT_MEMBERSHIP_DIGEST = digest(
    "filevisor.runtime-membership.v1", {"mode": "single-host-local"}
)
_DEFAULT_GENESIS_DIGEST = digest(
    "filevisor.runtime-genesis.v1", {"schema": "filevisor.runtime.v1"}
)


def _validate_space_id(space_id: str) -> str:
    if (
        type(space_id) is not str
        or not _SPACE_ID_RE.fullmatch(space_id)
        or ".." in space_id
    ):
        raise ValueError(
            "space_id must be 1..128 safe ASCII characters without '..'"
        )
    return space_id


@runtime_checkable
class ExternalSpaceMount(Protocol):
    """Uniform zero-local-ownership external byte-space contract (#43)."""

    @property
    def space_id(self) -> str: ...

    @property
    def locator(self) -> str: ...

    @property
    def total_bytes(self) -> int: ...

    def read_raw_window(self, offset: int, length: int) -> bytes: ...


class LocalFileRangeSource:
    """Bounded local-file range source with O(1) strong boundary revision pins."""

    def __init__(
        self,
        path: str | Path,
        *,
        budget: ResourceBudget | None = None,
        edge_bytes: int = _DEFAULT_EDGE_BYTES,
        media_type: str = "application/octet-stream",
    ) -> None:
        if type(edge_bytes) is not int or edge_bytes < 1 or edge_bytes > 1_048_576:
            raise ValueError("edge_bytes must be in [1, 1048576]")
        resolved = Path(path).resolve()
        if not resolved.is_file():
            raise FileNotFoundError(f"Local source not found: {resolved}")
        self.path = resolved
        self.url = f"file://{resolved.as_posix()}"
        self.source_id = source_identity(self.url)
        self.budget = budget or ResourceBudget()
        self.edge_bytes = edge_bytes
        self.media_type = media_type
        self.request_count = 0
        self.bytes_transferred = 0
        self._cached_descriptor: SourceDescriptor | None = None
        self._lock = threading.Lock()

    def _probe_descriptor(self) -> SourceDescriptor:
        st = self.path.stat()
        size = int(st.st_size)
        mtime_ns = int(st.st_mtime_ns)
        w = min(self.edge_bytes, size)
        with self.path.open("rb") as handle:
            head = handle.read(w) if w > 0 else b""
            tail_start = max(0, size - w)
            if tail_start > 0:
                handle.seek(tail_start)
                tail = handle.read(size - tail_start)
            else:
                tail = head
        head_hash = hashlib.sha256(head).hexdigest()
        tail_hash = hashlib.sha256(tail).hexdigest()
        revision_id = digest(
            "filevisor.revision.v1",
            {
                "source_id": self.source_id,
                "size": size,
                "mtime_ns": mtime_ns,
                "edge_bytes": self.edge_bytes,
                "head_sha256": head_hash,
                "tail_sha256": tail_hash,
            },
        )
        return SourceDescriptor(
            source_id=self.source_id,
            locator=self.url,
            size=size,
            media_type=self.media_type,
            etag=f'"{revision_id[:32]}"',
            last_modified=str(mtime_ns),
            range_advertised=True,
            revision_id=revision_id,
            revision_strength="strong",
        )

    def describe(self) -> SourceDescriptor:
        descriptor = self._probe_descriptor()
        self._cached_descriptor = descriptor
        return descriptor

    def read_range(self, start: int, length: int) -> RangeObservation:
        if type(start) is not int or start < 0:
            raise ValueError("start must be a non-negative integer")
        if type(length) is not int or length < 1:
            raise ValueError("length must be a positive integer")
        if length > self.budget.max_bytes:
            raise PolicyError("requested range exceeds per-read byte budget")
        if length > self.budget.max_memory_bytes:
            raise PolicyError("requested range exceeds memory budget")

        with self._lock:
            if self.request_count >= self.budget.max_requests:
                raise PolicyError("source request budget exhausted")
            if self.bytes_transferred + length > self.budget.max_total_bytes:
                raise PolicyError("source cumulative byte budget exhausted")

            before = self._probe_descriptor()
            if before.size is None or start + length > before.size:
                raise RangeNotSatisfiable(
                    f"range [{start}, {start + length}) exceeds size {before.size}"
                )
            with self.path.open("rb") as handle:
                handle.seek(start)
                data = handle.read(length)
            if len(data) != length:
                raise SourceChangedError("local source truncated during read")
            after = self._probe_descriptor()
            if after.revision_id != before.revision_id:
                raise SourceChangedError("local source changed during read")

            self.request_count += 1
            self.bytes_transferred += len(data)
            self._cached_descriptor = after
            end = start + length - 1
            scope = (
                "complete-object"
                if start == 0 and end == after.size - 1
                else "verified-range"
            )
            return RangeObservation(
                source_id=after.source_id,
                revision_id=after.revision_id,
                start=start,
                end=end,
                total_length=after.size,
                data=data,
                bytes_transferred=len(data),
                response_status=206,
                scope=scope,
            )


class VirtualResourceHandle:
    """Revision-pinned, budgeted virtual handle implementing ExternalSpaceMount."""

    def __init__(
        self,
        runtime: "FileVisorRuntime",
        space_id: str,
        source: RemoteHTTPSource | LocalFileRangeSource,
        *,
        descriptor: SourceDescriptor,
        freshness: str = "current",
        allow_weak_revision: bool = False,
    ) -> None:
        if freshness not in ("current", "snapshot"):
            raise ValueError("freshness must be 'current' or 'snapshot'")
        if type(allow_weak_revision) is not bool:
            raise TypeError("allow_weak_revision must be a Boolean")
        self._runtime = runtime
        self._space_id = _validate_space_id(space_id)
        self._source = source
        self._descriptor = descriptor
        self._pinned = RevisionPin.from_descriptor(descriptor)
        self._freshness = freshness
        self._allow_weak_revision = allow_weak_revision

    @property
    def space_id(self) -> str:
        return self._space_id

    @property
    def locator(self) -> str:
        if self._descriptor.locator.startswith("file://"):
            return self._descriptor.locator
        return safe_source_locator(self._descriptor.locator)

    @property
    def total_bytes(self) -> int:
        if self._descriptor.size is None:
            raise PolicyError("source size is unknown")
        return self._descriptor.size

    @property
    def source(self) -> RemoteHTTPSource | LocalFileRangeSource:
        return self._source

    def describe(self) -> SourceDescriptor:
        return self._descriptor

    def pin(self) -> RevisionPin:
        return self._pinned

    def revalidate(self) -> RevisionPin:
        """Re-probe the backing source and fail closed on revision drift."""
        fresh = self._source.describe()
        live_pin = RevisionPin.from_descriptor(fresh)
        if (
            live_pin.source_id != self._pinned.source_id
            or live_pin.revision_id != self._pinned.revision_id
            or live_pin.strength != self._pinned.strength
        ):
            raise SourceChangedError(
                f"source pin drift on {self._space_id!r}: "
                f"expected {self._pinned.revision_id}, observed {live_pin.revision_id}"
            )
        self._descriptor = fresh
        return live_pin

    def read(
        self,
        offset: int,
        length: int,
        *,
        retain: bool = False,
        operation_id: str | None = None,
        use_retained: bool = True,
    ) -> RangeObservation:
        """Read a bounded byte interval with revision checks and optional retention."""
        if type(offset) is not int or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if type(length) is not int or length < 1:
            raise ValueError("length must be a positive integer")
        if type(retain) is not bool:
            raise TypeError("retain must be a Boolean")

        current_pin = self.revalidate() if self._freshness == "current" else self._pinned

        if use_retained:
            cached = self._runtime._try_reuse_retained(
                path=self._space_id,
                start=offset,
                length=length,
                current_revision=current_pin,
                allow_weak_revision=self._allow_weak_revision,
            )
            if cached is not None:
                data, _digests = cached
                total = self.total_bytes
                end = offset + length - 1
                scope = (
                    "complete-object"
                    if offset == 0 and end == total - 1
                    else "verified-range"
                )
                return RangeObservation(
                    source_id=current_pin.source_id,
                    revision_id=current_pin.revision_id,
                    start=offset,
                    end=end,
                    total_length=total,
                    data=data,
                    bytes_transferred=len(data),
                    response_status=206,
                    scope=scope,
                )

        observation = self._source.read_range(offset, length)
        if observation.revision_id != self._pinned.revision_id:
            raise SourceChangedError(
                f"source revision drifted during read on {self._space_id!r}"
            )
        receipt = ObservationReceipt.create(
            source_id=self._descriptor.source_id,
            revision_id=observation.revision_id,
            locator={
                "path": self._space_id,
                "start": observation.start,
                "end": observation.end,
                "total_length": observation.total_length,
            },
            result_digest=observation.content_digest,
            epistemic_status="exact",
            evidence_scope=observation.scope,
            revision_strength=self._descriptor.revision_strength,
            resources={
                "bytes_read": observation.bytes_transferred,
                "bytes_transferred": self._source.bytes_transferred,
                "requests": self._source.request_count,
                "memory_peak_estimate": len(observation.data),
            },
        )
        self._runtime._record_observation(
            receipt,
            data=observation.data if retain else None,
            retain=retain,
            operation_id=operation_id,
        )
        return observation

    def read_raw_window(self, offset: int, length: int) -> bytes:
        """ExternalSpaceMount.read_raw_window implementation."""
        if type(offset) is not int or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if type(length) is not int or length < 0:
            raise ValueError("length must be a non-negative integer")
        if length == 0:
            if self._freshness == "current":
                self.revalidate()
            if offset > self.total_bytes:
                raise RangeNotSatisfiable("offset exceeds source size")
            return b""
        return self.read(offset, length, retain=False).data

    def export(
        self,
        destination: str | Path,
        *,
        max_bytes: int | None = None,
        chunk_bytes: int = 65_536,
    ) -> dict[str, Any]:
        """Explicit, budgeted full-source materialization (never the default path)."""
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes must be a positive integer")
        total = self.total_bytes
        limit = self._source.budget.max_total_bytes if max_bytes is None else max_bytes
        if type(limit) is not int or limit < 1:
            raise ValueError("max_bytes must be a positive integer")
        if total > limit:
            raise PolicyError(
                f"explicit export size {total} exceeds export budget {limit}"
            )
        dest = Path(destination)
        dest.parent.mkdir(parents=True, exist_ok=True)
        hasher = hashlib.sha256()
        written = 0
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        try:
            with tmp.open("wb") as out:
                offset = 0
                while offset < total:
                    step = min(chunk_bytes, total - offset)
                    obs = self.read(offset, step, retain=False)
                    out.write(obs.data)
                    hasher.update(obs.data)
                    written += len(obs.data)
                    offset += step
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, dest)
        except BaseException:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
            raise
        return {
            "space_id": self._space_id,
            "source_id": self._descriptor.source_id,
            "revision_id": self._descriptor.revision_id,
            "destination": str(dest),
            "bytes_written": written,
            "sha256": hasher.hexdigest(),
        }


@dataclass(frozen=True)
class RuntimeResumeReceipt:
    """Observable recovery receipt describing verified restored runtime state."""

    envelope_digest: str
    session_id: str
    interpreter: str
    backend_fingerprint: str
    snapshot: bytes
    pending_publications: tuple[str, ...]
    revalidated_pins: tuple[RevisionPin, ...]
    lineage_head: RecoveryLineageHead | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": "filevisor.runtime-resume-receipt.v1",
            "envelope_digest": self.envelope_digest,
            "session_id": self.session_id,
            "interpreter": self.interpreter,
            "backend_fingerprint": self.backend_fingerprint,
            "snapshot_bytes": len(self.snapshot),
            "snapshot_sha256": hashlib.sha256(self.snapshot).hexdigest(),
            "pending_publications": list(self.pending_publications),
            "revalidated_sources": [
                {
                    "source_id": p.source_id,
                    "revision_id": p.revision_id,
                    "strength": p.strength,
                }
                for p in self.revalidated_pins
            ],
            "lineage_head_digest": (
                self.lineage_head.head_digest if self.lineage_head is not None else None
            ),
        }


class FileVisorRuntime:
    """Unified headless I/O runtime composing R0-R4 and R8 recovery planes."""

    def __init__(
        self,
        root_dir: str | Path,
        *,
        machine_id: str = "filevisor-local",
        incarnation: int = 1,
        owner_term: int = 1,
        membership_digest: str = _DEFAULT_MEMBERSHIP_DIGEST,
        genesis_digest: str = _DEFAULT_GENESIS_DIGEST,
        max_object_bytes: int = 4 * 1024 * 1024,
        max_total_bytes: int = 64 * 1024 * 1024,
        enable_lineage: bool = True,
    ) -> None:
        self.root_dir = Path(root_dir).resolve()
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.journal_data_path = self.root_dir / "journal.fvg"
        self.journal_index_path = self.root_dir / "journal.fvi"
        self.artifacts_dir = self.root_dir / "artifacts"
        self.envelopes_dir = self.root_dir / "envelopes"
        self.envelopes_dir.mkdir(parents=True, exist_ok=True)
        self.lineage_db_path = self.root_dir / "lineage.sqlite3"

        self.artifact_store = ArtifactStore(
            self.artifacts_dir,
            max_object_bytes=max_object_bytes,
            max_total_bytes=max_total_bytes,
        )
        if self.journal_data_path.exists():
            with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
                seq = reader.verify()
                last_time = 0
                prev_receipt = ZERO_RECEIPT
                for frame in reader.frames():
                    last_time = frame.logical_time
                    prev_receipt = frame.receipt
            cp = JournalCheckpoint.create(
                sequence=seq,
                last_time=last_time,
                data_offset=self.journal_data_path.stat().st_size,
                index_offset=self.journal_index_path.stat().st_size,
                previous_receipt=prev_receipt,
            )
            self.journal = JournalWriter.resume(
                self.journal_data_path,
                self.journal_index_path,
                cp,
            )
        else:
            self.journal = JournalWriter(
                self.journal_data_path,
                self.journal_index_path,
            )

        try:
            self.observations = ObservationLedger(self.journal, self.artifact_store)
            with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
                self.operations = OperationLedger.recover(
                    reader, self.journal, self.artifact_store
                )
            self.sessions = SessionCheckpointStore(self.artifact_store)

            self.lineage: RecoveryLineage | None = None
            if enable_lineage:
                authority = SQLiteRecoveryLineageAuthority(
                    self.lineage_db_path,
                    machine_id=machine_id,
                    incarnation=incarnation,
                    owner_term=owner_term,
                    membership_digest=membership_digest,
                    genesis_digest=genesis_digest,
                )
                self.lineage = RecoveryLineage(
                    authority,
                    machine_id=machine_id,
                    incarnation=incarnation,
                    owner_term=owner_term,
                    membership_digest=membership_digest,
                    genesis_digest=genesis_digest,
                )
        except BaseException:
            self.journal.close()
            raise

        self._handles: dict[str, VirtualResourceHandle] = {}
        self._logical_time = self._initial_logical_time()
        self._closed = False
        self._lock = threading.Lock()

    def _initial_logical_time(self) -> int:
        with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
            reader.verify()
            last_time = 0
            for frame in reader.frames():
                if frame.logical_time > last_time:
                    last_time = frame.logical_time
            return last_time

    def _next_logical_time(self) -> int:
        with self._lock:
            self._logical_time += 1
            return self._logical_time

    def _record_observation(
        self,
        receipt: ObservationReceipt,
        *,
        data: bytes | None,
        retain: bool,
        operation_id: str | None,
    ) -> ObservationRecord:
        return self.observations.record(
            receipt,
            logical_time=self._next_logical_time(),
            data=data,
            retain=retain,
            operation_id=operation_id,
        )

    def _try_reuse_retained(
        self,
        *,
        path: str,
        start: int,
        length: int,
        current_revision: RevisionPin,
        allow_weak_revision: bool,
    ) -> tuple[bytes, tuple[str, ...]] | None:
        with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
            reader.verify()
            records = list(iter_observation_records(reader))
        if not records:
            return None
        return ObservationLedger.read_covered_range(
            records,
            self.artifact_store,
            path=path,
            start=start,
            length=length,
            current_revision=current_revision,
            allow_weak_revision=allow_weak_revision,
        )

    def mount(
        self,
        space_id: str,
        source: RemoteHTTPSource | LocalFileRangeSource | str | Path,
        *,
        budget: ResourceBudget | None = None,
        freshness: str = "current",
        allow_weak_revision: bool = False,
    ) -> VirtualResourceHandle:
        """Mount a remote HTTPS or local file source as a revision-pinned handle."""
        validated_id = _validate_space_id(space_id)
        if isinstance(source, (str, Path)):
            backing: RemoteHTTPSource | LocalFileRangeSource = LocalFileRangeSource(
                source, budget=budget
            )
        elif isinstance(source, (RemoteHTTPSource, LocalFileRangeSource)):
            backing = source
        else:
            raise TypeError(
                "source must be a RemoteHTTPSource, LocalFileRangeSource, or local Path"
            )
        descriptor = backing.describe()
        handle = VirtualResourceHandle(
            self,
            validated_id,
            backing,
            descriptor=descriptor,
            freshness=freshness,
            allow_weak_revision=allow_weak_revision,
        )
        self._handles[validated_id] = handle
        return handle

    def handle(self, space_id: str) -> VirtualResourceHandle:
        validated_id = _validate_space_id(space_id)
        if validated_id not in self._handles:
            raise KeyError(f"unknown mounted space_id: {validated_id!r}")
        return self._handles[validated_id]

    def mounted_pins(self) -> tuple[RevisionPin, ...]:
        return tuple(
            self._handles[key].pin() for key in sorted(self._handles)
        )

    def describe(self, space_id: str) -> SourceDescriptor:
        return self.handle(space_id).describe()

    def read(
        self,
        space_id: str,
        offset: int,
        length: int,
        *,
        retain: bool = False,
        operation_id: str | None = None,
        use_retained: bool = True,
    ) -> RangeObservation:
        return self.handle(space_id).read(
            offset,
            length,
            retain=retain,
            operation_id=operation_id,
            use_retained=use_retained,
        )

    def read_raw_window(self, space_id: str, offset: int, length: int) -> bytes:
        return self.handle(space_id).read_raw_window(offset, length)

    def export(
        self,
        space_id: str,
        destination: str | Path,
        *,
        max_bytes: int | None = None,
    ) -> dict[str, Any]:
        return self.handle(space_id).export(destination, max_bytes=max_bytes)

    def checkpoint(
        self,
        *,
        session_id: str,
        interpreter: str,
        backend_fingerprint: str,
        snapshot: bytes,
        cursors: Mapping[str, Any] | None = None,
        logical_time: int | None = None,
        seal_lineage: bool = True,
    ) -> tuple[RecoveryEnvelope, Path, RecoveryLineageHead | None]:
        """Capture a consistent recovery cut, optionally seal lineage, and persist."""
        t = self._next_logical_time() if logical_time is None else logical_time
        envelope = RecoveryEnvelope.capture(
            session_store=self.sessions,
            ledger=self.operations,
            session_id=session_id,
            interpreter=interpreter,
            backend_fingerprint=backend_fingerprint,
            snapshot=snapshot,
            source_pins=self.mounted_pins(),
            cursors=dict(cursors or {}),
            logical_time=t,
        )
        head: RecoveryLineageHead | None = None
        if seal_lineage and self.lineage is not None:
            with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
                head = self.lineage.seal(envelope, reader=reader, ledger=self.operations)

        envelope_path = self.envelopes_dir / f"{envelope.envelope_digest}.json"
        payload = canonical_json(envelope.to_dict())
        tmp = envelope_path.with_suffix(".json.tmp")
        with tmp.open("wb") as out:
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, envelope_path)
        return envelope, envelope_path, head

    def resume(
        self,
        envelope: RecoveryEnvelope | str | Path,
        *,
        expected_backend_fingerprint: str,
        allow_weak_revision: bool = False,
        revalidate_sources: bool = True,
    ) -> RuntimeResumeReceipt:
        """Verify envelope, lineage freshness, and source pins before restoring snapshot."""
        if isinstance(envelope, (str, Path)):
            raw = json.loads(Path(envelope).read_text(encoding="utf-8"))
            parsed = RecoveryEnvelope.from_dict(raw)
        elif isinstance(envelope, RecoveryEnvelope):
            parsed = envelope
        else:
            raise TypeError("envelope must be a RecoveryEnvelope or JSON path")

        with JournalReader(self.journal_data_path, self.journal_index_path) as reader:
            head: RecoveryLineageHead | None = None
            if self.lineage is not None:
                head = self.lineage.verify(
                    parsed, reader=reader, ledger=self.operations
                )
            else:
                parsed.verify_against(reader, self.operations)

        if revalidate_sources:
            current_pins = tuple(
                self._handles[key].revalidate() for key in sorted(self._handles)
            )
        else:
            current_pins = self.mounted_pins()

        snapshot = self.sessions.restore_snapshot(
            parsed.session,
            backend_fingerprint=expected_backend_fingerprint,
            current_source_pins=current_pins,
            allow_weak_revisions=allow_weak_revision,
        )
        pending = tuple(
            op.operation_id for op in self.operations.pending_publications()
        )
        return RuntimeResumeReceipt(
            envelope_digest=parsed.envelope_digest,
            session_id=parsed.session.session_id,
            interpreter=parsed.session.interpreter,
            backend_fingerprint=parsed.session.backend_fingerprint,
            snapshot=snapshot,
            pending_publications=pending,
            revalidated_pins=current_pins,
            lineage_head=head,
        )

    @staticmethod
    def diagnose_obstruction(error: BaseException) -> RecoveryObstruction:
        """Diagnostic-only classification of a recovery failure."""
        return RecoveryObstruction.from_exception(error)

    def close(self) -> None:
        if not self._closed:
            self.journal.close()
            self._closed = True

    def __enter__(self) -> "FileVisorRuntime":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


__all__ = [
    "ExternalSpaceMount",
    "FileVisorRuntime",
    "LocalFileRangeSource",
    "RuntimeResumeReceipt",
    "VirtualResourceHandle",
]
