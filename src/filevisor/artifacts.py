"""Explicit content-addressed artifacts and revision-bound observation records.

The object store is deliberately separate from the event journal. The journal
records provenance and optional object references; it never embeds source bytes.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat
import tempfile
import threading
from typing import Any, Iterable, Iterator, Mapping

from .contracts import (
    FileVisorError,
    ObservationReceipt,
    RevisionPin,
    digest,
)
from .journal import JournalReader, JournalWriter


_HEX_256 = re.compile(r"[0-9a-f]{64}\Z")
_ARTIFACT_SCHEMA = "filevisor.artifact-ref.v1"
_OBSERVATION_SCHEMA = "filevisor.observation-record.v1"
_OBSERVATION_EVENT = "observation.recorded"


class ArtifactStoreError(FileVisorError):
    """Artifact storage, quota, or integrity failure."""


class ArtifactMissingError(ArtifactStoreError):
    """A referenced retained artifact is not present."""


class ArtifactIntegrityError(ArtifactStoreError):
    """A retained object does not match its content-addressed identity."""


class ArtifactQuotaExceeded(ArtifactStoreError):
    """An explicit retention request would exceed a configured quota."""


class ArtifactNotRetained(ArtifactStoreError):
    """An observation has no retained byte artifact."""


class ObservationReuseError(ArtifactStoreError):
    """An observation cannot be reused under the supplied source revision."""


@dataclass(frozen=True)
class ArtifactRef:
    """Immutable reference to one SHA-256-addressed byte object."""

    sha256: str
    byte_count: int

    def __post_init__(self) -> None:
        if not isinstance(self.sha256, str) or not _HEX_256.fullmatch(self.sha256):
            raise ValueError("artifact sha256 must be 64 lowercase hexadecimal characters")
        if type(self.byte_count) is not int or self.byte_count < 0:
            raise ValueError("artifact byte_count must be a non-negative integer")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": _ARTIFACT_SCHEMA,
            "sha256": self.sha256,
            "byte_count": self.byte_count,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "ArtifactRef":
        if not isinstance(value, Mapping) or set(value) != {"schema", "sha256", "byte_count"}:
            raise ArtifactIntegrityError("artifact reference schema mismatch")
        if value["schema"] != _ARTIFACT_SCHEMA:
            raise ArtifactIntegrityError("unsupported artifact reference schema")
        try:
            return cls(value["sha256"], value["byte_count"])
        except (TypeError, ValueError) as exc:
            raise ArtifactIntegrityError("invalid artifact reference") from exc



@dataclass(frozen=True)
class ArtifactGCReport:
    """Dry-run or completed result of a caller-authorized mark-and-sweep pass."""

    dry_run: bool
    catalog_complete: bool
    caller_asserts_quiescent: bool
    referenced_count: int
    candidate_refs: tuple[ArtifactRef, ...]
    deleted_refs: tuple[ArtifactRef, ...]

    @property
    def candidate_bytes(self) -> int:
        return sum(ref.byte_count for ref in self.candidate_refs)

    @property
    def deleted_bytes(self) -> int:
        return sum(ref.byte_count for ref in self.deleted_refs)


class ArtifactStore:
    """Bounded, thread-safe, content-addressed storage for explicitly retained bytes.

    The quota is enforced within one process. A shared multi-process or
    multi-host store needs an external quota/locking authority before use.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        max_object_bytes: int = 16_777_216,
        max_total_bytes: int = 134_217_728,
    ) -> None:
        for name, value in (
            ("max_object_bytes", max_object_bytes),
            ("max_total_bytes", max_total_bytes),
        ):
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        self.root = Path(root)
        self.objects_dir = self.root / "objects"
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        if self.objects_dir.is_symlink() or not self.objects_dir.is_dir():
            raise ArtifactIntegrityError("artifact objects path must be a real directory")
        self.max_object_bytes = max_object_bytes
        self.max_total_bytes = max_total_bytes
        self._lock = threading.RLock()

    def _path_for(self, sha256: str) -> Path:
        if not isinstance(sha256, str) or not _HEX_256.fullmatch(sha256):
            raise ArtifactIntegrityError("invalid artifact digest")
        return self.objects_dir / sha256[:2] / sha256[2:]

    def _used_bytes(self) -> int:
        total = 0
        for current, directories, files in os.walk(self.objects_dir, followlinks=False):
            base = Path(current)
            for name in directories:
                path = base / name
                if path.is_symlink():
                    raise ArtifactIntegrityError("symlink found in artifact store")
            for name in files:
                path = base / name
                try:
                    info = path.lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    raise ArtifactIntegrityError("non-regular file found in artifact store")
                total += info.st_size
        return total

    @property
    def used_bytes(self) -> int:
        """Return the physical bytes currently occupying the objects directory."""
        with self._lock:
            return self._used_bytes()

    def put(self, data: bytes) -> ArtifactRef:
        """Persist bytes explicitly and return their immutable content address."""
        if not isinstance(data, bytes):
            raise TypeError("artifact data must be bytes")
        if len(data) > self.max_object_bytes:
            raise ArtifactQuotaExceeded("artifact exceeds maximum object size")
        sha256 = hashlib.sha256(data).hexdigest()
        ref = ArtifactRef(sha256, len(data))
        target = self._path_for(sha256)

        with self._lock:
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.parent.is_symlink() or not target.parent.is_dir():
                raise ArtifactIntegrityError("artifact shard path must be a real directory")
            if target.is_symlink():
                raise ArtifactIntegrityError("artifact target must not be a symlink")
            if target.exists():
                self._read_verified(target, ref)
                return ref
            if self._used_bytes() + len(data) > self.max_total_bytes:
                raise ArtifactQuotaExceeded("artifact store total-byte quota exceeded")

            fd, temporary_name = tempfile.mkstemp(prefix=".tmp-", dir=target.parent)
            temporary = Path(temporary_name)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                # A rename publishes only a complete, already-fsynced object.
                os.replace(temporary, target)
                self._fsync_directory(target.parent)
            except Exception:
                temporary.unlink(missing_ok=True)
                raise

            self._read_verified(target, ref)
            return ref

    def _read_verified(self, path: Path, ref: ArtifactRef) -> bytes:
        try:
            info = path.lstat()
        except FileNotFoundError as exc:
            raise ArtifactMissingError("retained artifact is missing") from exc
        if not stat.S_ISREG(info.st_mode):
            raise ArtifactIntegrityError("retained artifact is not a regular file")
        if info.st_size != ref.byte_count or info.st_size > self.max_object_bytes:
            raise ArtifactIntegrityError("retained artifact length mismatch")
        data = path.read_bytes()
        if len(data) != ref.byte_count or hashlib.sha256(data).hexdigest() != ref.sha256:
            raise ArtifactIntegrityError("retained artifact digest mismatch")
        return data

    def get(self, ref: ArtifactRef) -> bytes:
        """Read an artifact only after verifying its length and content digest."""
        if not isinstance(ref, ArtifactRef):
            raise TypeError("ref must be an ArtifactRef")
        if ref.byte_count > self.max_object_bytes:
            raise ArtifactIntegrityError("artifact reference exceeds this store's object limit")
        path = self._path_for(ref.sha256)
        with self._lock:
            if path.is_symlink():
                raise ArtifactIntegrityError("artifact target must not be a symlink")
            return self._read_verified(path, ref)


    def collect_unreferenced(
        self,
        referenced: Iterable[ArtifactRef],
        *,
        dry_run: bool = True,
        catalog_complete: bool = False,
        caller_asserts_quiescent: bool = False,
    ) -> ArtifactGCReport:
        """Inventory unreferenced objects and optionally sweep them under strict preconditions.

        The caller must provide roots from every journal, session checkpoint,
        recovery envelope, operation result, observation record, and external
        artifact reference that may still be restored. Deletion is refused
        unless the caller explicitly certifies that catalogue as complete and
        that all writers sharing this store are quiescent.

        The lock is process-local; the quiescence assertion is a caller
        responsibility, not a distributed lease. Dry-run is the default.
        Unknown paths, malformed object names, missing live references, and
        corrupt live objects fail closed rather than being swept.
        """
        for name, value in (
            ("dry_run", dry_run),
            ("catalog_complete", catalog_complete),
            ("caller_asserts_quiescent", caller_asserts_quiescent),
        ):
            if type(value) is not bool:
                raise TypeError(f"{name} must be a Boolean")
        if not dry_run and not catalog_complete:
            raise ArtifactStoreError("destructive collection requires a complete reference catalogue")
        if not dry_run and not caller_asserts_quiescent:
            raise ArtifactStoreError("destructive collection requires caller-confirmed writer quiescence")

        live: dict[str, ArtifactRef] = {}
        for ref in referenced:
            if not isinstance(ref, ArtifactRef):
                raise TypeError("referenced entries must be ArtifactRef values")
            existing = live.get(ref.sha256)
            if existing is not None and existing.byte_count != ref.byte_count:
                raise ArtifactIntegrityError("reference catalogue contains conflicting artifact lengths")
            live[ref.sha256] = ref

        with self._lock:
            if self.objects_dir.is_symlink() or not self.objects_dir.is_dir():
                raise ArtifactIntegrityError("artifact objects path must be a real directory")

            # Verify every declared live root before considering any deletion.
            for ref in live.values():
                self.get(ref)

            candidates: list[tuple[ArtifactRef, Path]] = []
            try:
                shard_entries = list(os.scandir(self.objects_dir))
                for shard_entry in shard_entries:
                    if (
                        not shard_entry.is_dir(follow_symlinks=False)
                        or not re.fullmatch(r"[0-9a-f]{2}", shard_entry.name)
                    ):
                        raise ArtifactIntegrityError("unexpected entry in artifact object catalogue")
                    shard_path = Path(shard_entry.path)
                    for object_entry in os.scandir(shard_path):
                        if (
                            object_entry.is_symlink()
                            or not object_entry.is_file(follow_symlinks=False)
                            or not re.fullmatch(r"[0-9a-f]{62}", object_entry.name)
                        ):
                            raise ArtifactIntegrityError("unexpected artifact object entry")
                        sha256 = shard_entry.name + object_entry.name
                        info = object_entry.stat(follow_symlinks=False)
                        ref = ArtifactRef(sha256, info.st_size)
                        known = live.get(sha256)
                        if known is not None:
                            if known.byte_count != ref.byte_count:
                                raise ArtifactIntegrityError("live artifact length differs from catalogue")
                            continue
                        candidates.append((ref, Path(object_entry.path)))
            except OSError as exc:
                raise ArtifactIntegrityError("artifact catalogue could not be inventoried safely") from exc

            candidates.sort(key=lambda item: item[0].sha256)
            candidate_refs = tuple(ref for ref, _ in candidates)
            deleted_refs: list[ArtifactRef] = []
            if not dry_run:
                touched_directories = set()
                for ref, path in candidates:
                    try:
                        info = path.lstat()
                    except FileNotFoundError as exc:
                        raise ArtifactIntegrityError(
                            "artifact catalogue changed during a quiescent collection"
                        ) from exc
                    if not stat.S_ISREG(info.st_mode) or info.st_size != ref.byte_count:
                        raise ArtifactIntegrityError("orphan candidate changed during collection")
                    path.unlink()
                    touched_directories.add(path.parent)
                    deleted_refs.append(ref)
                for directory in touched_directories:
                    self._fsync_directory(directory)
                    try:
                        directory.rmdir()
                    except OSError:
                        pass
                if touched_directories:
                    self._fsync_directory(self.objects_dir)

            return ArtifactGCReport(
                dry_run=dry_run,
                catalog_complete=catalog_complete,
                caller_asserts_quiescent=caller_asserts_quiescent,
                referenced_count=len(live),
                candidate_refs=candidate_refs,
                deleted_refs=tuple(deleted_refs),
            )

    @staticmethod
    def _fsync_directory(path: Path) -> None:
        """Best-effort directory sync after atomic publication."""
        try:
            descriptor = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        except OSError:
            pass
        finally:
            os.close(descriptor)


@dataclass(frozen=True)
class ObservationRecord:
    """Receipt plus an optional reference to the exact retained observed window."""

    receipt: ObservationReceipt
    artifact: ArtifactRef | None = None
    record_digest: str = ""

    def __post_init__(self) -> None:
        if not isinstance(self.receipt, ObservationReceipt):
            raise TypeError("receipt must be an ObservationReceipt")
        if not self.receipt.verify():
            raise ObservationReuseError("observation receipt failed verification")
        locator = self.receipt.locator
        allowed_locator_fields = {"start", "end", "path", "total_length"}
        if (
            not isinstance(locator, Mapping)
            or not {"start", "end"}.issubset(locator)
            or not set(locator).issubset(allowed_locator_fields)
        ):
            raise ObservationReuseError("byte observation locator schema is invalid")
        start, end = locator["start"], locator["end"]
        if type(start) is not int or type(end) is not int or start < 0 or end < start:
            raise ObservationReuseError("observation byte coordinates are invalid")
        if "path" in locator and (
            not isinstance(locator["path"], str) or not locator["path"] or len(locator["path"]) > 1024
        ):
            raise ObservationReuseError("observation logical path is invalid")
        if "total_length" in locator and (
            type(locator["total_length"]) is not int or locator["total_length"] <= end
        ):
            raise ObservationReuseError("observation total length contradicts its byte interval")
        expected_bytes = end - start + 1
        if not isinstance(self.receipt.resources, Mapping):
            raise ObservationReuseError("observation resource accounting is invalid")
        declared_bytes = self.receipt.resources.get("bytes_read")
        if declared_bytes is not None and (
            type(declared_bytes) is not int or declared_bytes != expected_bytes
        ):
            raise ObservationReuseError("observation byte count contradicts its byte interval")
        if not isinstance(self.receipt.source_id, str) or not _HEX_256.fullmatch(self.receipt.source_id):
            raise ObservationReuseError("observation source identity is invalid")
        if not isinstance(self.receipt.revision_id, str) or not _HEX_256.fullmatch(self.receipt.revision_id):
            raise ObservationReuseError("observation revision identity is invalid")
        if not isinstance(self.receipt.result_digest, str) or not _HEX_256.fullmatch(self.receipt.result_digest):
            raise ObservationReuseError("observation result digest is invalid")
        if self.artifact is not None:
            if not isinstance(self.artifact, ArtifactRef):
                raise TypeError("artifact must be an ArtifactRef or None")
            expected_bytes = end - start + 1
            if (
                self.artifact.sha256 != self.receipt.result_digest
                or self.artifact.byte_count != expected_bytes
            ):
                raise ObservationReuseError("artifact does not identify the exact observed window")

        expected = digest("filevisor.observation-record.v1", self._body())
        if self.record_digest == "":
            object.__setattr__(self, "record_digest", expected)
        elif (
            not isinstance(self.record_digest, str)
            or not _HEX_256.fullmatch(self.record_digest)
            or self.record_digest != expected
        ):
            raise ObservationReuseError("observation record digest mismatch")

    def _body(self) -> dict[str, Any]:
        return {
            "schema": _OBSERVATION_SCHEMA,
            "receipt": self.receipt.to_dict(),
            "artifact": None if self.artifact is None else self.artifact.to_dict(),
        }

    def verify(self) -> bool:
        try:
            return (
                self.receipt.verify()
                and self.record_digest == digest("filevisor.observation-record.v1", self._body())
            )
        except (TypeError, ValueError):
            return False

    def to_dict(self) -> dict[str, Any]:
        if not self.verify():
            raise ObservationReuseError("observation record failed verification")
        return {**self._body(), "record_digest": self.record_digest}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "ObservationRecord":
        expected_fields = {"schema", "receipt", "artifact", "record_digest"}
        if not isinstance(value, Mapping) or set(value) != expected_fields:
            raise ObservationReuseError("observation record schema mismatch")
        if value["schema"] != _OBSERVATION_SCHEMA:
            raise ObservationReuseError("unsupported observation record schema")
        raw_receipt = value["receipt"]
        receipt_fields = {
            "source_id", "revision_id", "locator", "result_digest",
            "epistemic_status", "evidence_scope", "resources",
            "revision_strength", "receipt_digest",
        }
        if not isinstance(raw_receipt, Mapping) or set(raw_receipt) != receipt_fields:
            raise ObservationReuseError("observation receipt schema mismatch")
        try:
            receipt = ObservationReceipt(**dict(raw_receipt))
            raw_artifact = value["artifact"]
            artifact = None if raw_artifact is None else ArtifactRef.from_dict(raw_artifact)
            return cls(receipt, artifact, value["record_digest"])
        except (TypeError, ValueError) as exc:
            raise ObservationReuseError("invalid observation record") from exc


class ObservationLedger:
    """Append observation metadata to the verified journal; retain bytes only on request."""

    def __init__(
        self,
        journal: JournalWriter,
        artifact_store: ArtifactStore | None = None,
    ) -> None:
        if not isinstance(journal, JournalWriter):
            raise TypeError("journal must be a JournalWriter")
        if artifact_store is not None and not isinstance(artifact_store, ArtifactStore):
            raise TypeError("artifact_store must be an ArtifactStore or None")
        self.journal = journal
        self.artifact_store = artifact_store

    def record(
        self,
        receipt: ObservationReceipt,
        *,
        logical_time: int,
        data: bytes | None = None,
        retain: bool = False,
        operation_id: str | None = None,
    ) -> ObservationRecord:
        """Record a verified byte-window receipt; retain its bytes only when retain=True."""
        if not isinstance(receipt, ObservationReceipt) or not receipt.verify():
            raise ObservationReuseError("cannot record an invalid observation receipt")
        if type(logical_time) is not int or logical_time < 0:
            raise ValueError("logical_time must be a non-negative integer")
        if type(retain) is not bool:
            raise TypeError("retain must be a Boolean")
        if operation_id is not None and (
            not isinstance(operation_id, str) or not _HEX_256.fullmatch(operation_id)
        ):
            raise ValueError("operation_id must be a SHA-256 identity or None")
        if data is not None:
            if not isinstance(data, bytes):
                raise TypeError("observation data must be bytes")
            if hashlib.sha256(data).hexdigest() != receipt.result_digest:
                raise ObservationReuseError("observation bytes do not match receipt digest")

        # Validate the receipt's byte-window shape and byte extent before
        # writing any object, so malformed claims cannot leave orphan payloads.
        ObservationRecord(receipt)
        if data is not None:
            start, end = receipt.locator["start"], receipt.locator["end"]
            if len(data) != end - start + 1:
                raise ObservationReuseError("observation bytes do not match the declared byte interval")
        artifact = None
        if retain:
            if data is None:
                raise ObservationReuseError("explicit retention requires the observed bytes")
            if self.artifact_store is None:
                raise ArtifactNotRetained("no artifact store is configured")
            artifact = self.artifact_store.put(data)

        record = ObservationRecord(receipt, artifact)
        # The event contains provenance and an optional digest reference, never payload bytes.
        event = {"kind": _OBSERVATION_EVENT, "record": record.to_dict()}
        if operation_id is not None:
            event["operation_id"] = operation_id
        self.journal.append(logical_time, event)
        return record

    def read_retained(
        self,
        record: ObservationRecord,
        *,
        current_revision: RevisionPin,
        allow_weak_revision: bool = False,
    ) -> bytes:
        """Resolve retained bytes only against a freshly revalidated matching source pin.

        Strong revision validators are required by default. Weak validators may
        be opted into explicitly; unknown-strength revisions are never reusable.
        """
        if not isinstance(record, ObservationRecord) or not record.verify():
            raise ObservationReuseError("observation record failed verification")
        if record.artifact is None:
            raise ArtifactNotRetained("observation metadata exists but its bytes were not retained")
        if self.artifact_store is None:
            raise ArtifactNotRetained("no artifact store is configured")
        if not isinstance(current_revision, RevisionPin):
            raise TypeError("current_revision must be a RevisionPin")
        if type(allow_weak_revision) is not bool:
            raise TypeError("allow_weak_revision must be a Boolean")

        receipt = record.receipt
        if current_revision.source_id != receipt.source_id:
            raise ObservationReuseError("observation belongs to a different source")
        if current_revision.revision_id != receipt.revision_id:
            raise ObservationReuseError("source revision changed; re-observation is required")

        old_strength = receipt.revision_strength
        new_strength = current_revision.strength
        if old_strength == "unknown" or new_strength == "unknown":
            raise ObservationReuseError("unknown-strength source revisions cannot authorize reuse")
        if old_strength != new_strength:
            raise ObservationReuseError("source revision strength changed; revalidation is required")
        if old_strength != "strong" and not allow_weak_revision:
            raise ObservationReuseError("weak source revisions require explicit reuse permission")

        return self.artifact_store.get(record.artifact)


    @staticmethod
    def read_covered_range(
        records,
        artifact_store: ArtifactStore,
        *,
        path: str,
        start: int,
        length: int,
        current_revision: RevisionPin,
        allow_weak_revision: bool = False,
    ) -> tuple[bytes, tuple[str, ...]] | None:
        """Assemble a requested window from verified retained observations.

        The caller must supply a freshly revalidated source pin. Only exact
        source/revision/path matches contribute. Missing or unretained windows
        produce a cache miss; corrupt objects and conflicting overlapping
        observations fail closed.
        """
        if not isinstance(artifact_store, ArtifactStore):
            raise TypeError("artifact_store must be an ArtifactStore")
        if not isinstance(path, str) or not path or len(path) > 1024:
            raise ValueError("path must be a non-empty logical source path")
        if type(start) is not int or start < 0 or type(length) is not int or length < 1:
            raise ValueError("start and length must describe a positive byte window")
        if not isinstance(current_revision, RevisionPin):
            raise TypeError("current_revision must be a RevisionPin")
        if type(allow_weak_revision) is not bool:
            raise TypeError("allow_weak_revision must be a Boolean")

        end = start + length - 1
        if current_revision.size is not None and end >= current_revision.size:
            raise ObservationReuseError("requested byte window exceeds the freshly pinned source size")
        assembled = bytearray(length)
        covered = bytearray(length)
        used_records = []

        for record in records:
            if not isinstance(record, ObservationRecord) or not record.verify():
                raise ObservationReuseError("retained observation record failed verification")
            receipt = record.receipt
            locator = receipt.locator
            if locator.get("path") != path:
                continue
            if receipt.source_id != current_revision.source_id:
                continue
            if receipt.revision_id != current_revision.revision_id:
                continue
            if (
                receipt.revision_strength != current_revision.strength
                or receipt.revision_strength == "unknown"
                or (receipt.revision_strength == "weak" and not allow_weak_revision)
            ):
                continue
            if (
                "total_length" in locator
                and current_revision.size is not None
                and locator["total_length"] != current_revision.size
            ):
                continue
            overlap_start = max(start, locator["start"])
            overlap_end = min(end, locator["end"])
            if overlap_start > overlap_end or record.artifact is None:
                continue
            try:
                data = artifact_store.get(record.artifact)
            except ArtifactMissingError:
                # A missing retained object is an evidence gap, not permission
                # to synthesize bytes or claim the observation never occurred.
                continue
            source_offset = overlap_start - locator["start"]
            target_offset = overlap_start - start
            for offset in range(overlap_end - overlap_start + 1):
                target = target_offset + offset
                value = data[source_offset + offset]
                if covered[target] and assembled[target] != value:
                    raise ObservationReuseError("overlapping retained observations conflict")
                assembled[target] = value
                covered[target] = 1
            used_records.append(record.record_digest)

        if not all(covered):
            return None
        return bytes(assembled), tuple(sorted(set(used_records)))

def iter_observation_records(reader: JournalReader) -> Iterator[ObservationRecord]:
    """Yield verified observation records from a journal reader without execution."""
    if not isinstance(reader, JournalReader):
        raise TypeError("reader must be a JournalReader")
    reader.verify()
    for frame in reader.frames():
        if frame.payload.get("kind") == _OBSERVATION_EVENT:
            raw = frame.payload.get("record")
            if not isinstance(raw, Mapping):
                raise ObservationReuseError("journal observation event has no record object")
            yield ObservationRecord.from_dict(raw)


__all__ = [
    "ArtifactStoreError",
    "ArtifactMissingError",
    "ArtifactIntegrityError",
    "ArtifactQuotaExceeded",
    "ArtifactNotRetained",
    "ObservationReuseError",
    "ArtifactRef",
    "ArtifactGCReport",
    "ArtifactStore",
    "ObservationRecord",
    "ObservationLedger",
    "iter_observation_records",
]
