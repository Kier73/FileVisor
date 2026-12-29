"""Revision-fenced local file writes with a durable idempotency journal.

This adapter is a reference writable address space. It replaces one complete
file object atomically; it does not expose arbitrary path writes or execute
source-supplied code. Multi-range reading remains the responsibility of the
read adapters.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from urllib.request import url2pathname

from .contracts import (
    PolicyError,
    ResourceBudget,
    SourceChangedError,
    SourceDescriptor,
    canonical_json,
    digest,
    source_identity,
)

_HEX = re.compile(r"[0-9a-f]{64}")
_SCHEMA = "filevisor.local-cas-write.v1"


class WriteConflictError(SourceChangedError):
    """The target revision no longer matches the caller's expected revision."""

    conflict_kind: str = "write_conflict"
    http_status: int = 412

    def __init__(
        self,
        message: str,
        *,
        conflict_kind: str | None = None,
        http_status: int | None = None,
        expected_revision: str | None = None,
        current_revision: str | None = None,
        winning_writer_id: str | None = None,
        conflicting_writer_id: str | None = None,
        base_version: int | None = None,
        current_version: int | None = None,
    ) -> None:
        super().__init__(message)
        if conflict_kind is not None:
            self.conflict_kind = conflict_kind
        if http_status is not None:
            self.http_status = http_status
        self.expected_revision = expected_revision
        self.current_revision = current_revision
        self.winning_writer_id = winning_writer_id
        self.conflicting_writer_id = conflicting_writer_id
        self.base_version = base_version
        self.current_version = current_version

    def to_dict(self) -> dict[str, Any]:
        return {
            "error": str(self),
            "conflict_kind": self.conflict_kind,
            "http_status": self.http_status,
            "expected_revision": self.expected_revision,
            "current_revision": self.current_revision,
            "winning_writer_id": self.winning_writer_id,
            "conflicting_writer_id": self.conflicting_writer_id,
            "base_version": self.base_version,
            "current_version": self.current_version,
        }


class StaleRevisionConflictError(WriteConflictError):
    """Caller presented an outdated revision (HTTP 412 Precondition Failed)."""

    conflict_kind: str = "stale_revision"
    http_status: int = 412


class ConcurrentWriterConflictError(WriteConflictError):
    """A sibling writer committed concurrently from the same base revision (HTTP 409 Conflict)."""

    conflict_kind: str = "concurrent_writer_conflict"
    http_status: int = 409


class WriteReplayError(PolicyError):
    """An idempotency key was replayed with a different write request."""


@dataclass(frozen=True)
class CASWriteResult:
    """Structured result of one revision-fenced CAS writeback."""

    locator: str
    previous_revision: str
    new_revision: str
    etag: str
    version: int
    writer_id: str | None
    idempotency_key: str
    payload_sha256: str
    byte_length: int
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "locator": self.locator,
            "previous_revision": self.previous_revision,
            "new_revision": self.new_revision,
            "etag": self.etag,
            "version": self.version,
            "writer_id": self.writer_id,
            "idempotency_key": self.idempotency_key,
            "payload_sha256": self.payload_sha256,
            "byte_length": self.byte_length,
            "replayed": self.replayed,
        }


class LocalFileCASAddressSpace:
    """Bounded local file replacement with strong content revisions and replay safety.

    Locators are file URLs inside the configured root. Each successful write is
    a whole-object compare-and-swap. A durable per-operation journal allows
    retries to reconcile crashes before or after atomic target replacement.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        budget: ResourceBudget | None = None,
        journal_directory: str = ".filevisor-write-ops",
        media_type: str = "application/octet-stream",
        max_object_bytes: int = 16_777_216,
    ) -> None:
        self.root = Path(root).resolve()
        if not self.root.is_dir():
            raise NotADirectoryError(f"Writable root is not a directory: {self.root}")
        if (
            not isinstance(journal_directory, str) or not journal_directory
            or Path(journal_directory).is_absolute()
            or ".." in Path(journal_directory).parts
        ):
            raise ValueError("journal_directory must be a safe relative directory")
        if type(max_object_bytes) is not int or max_object_bytes < 1:
            raise ValueError("max_object_bytes must be positive")
        if not isinstance(media_type, str) or not media_type.strip():
            raise ValueError("media_type must be non-empty")
        self.budget = budget or ResourceBudget()
        self._journal_parts = Path(journal_directory).parts
        self._journal_parts_norm = tuple(os.path.normcase(p) for p in self._journal_parts)
        self.journal_root = self.root / journal_directory
        current = self.root
        for part in self._journal_parts:
            current = current / part
            if current.is_symlink():
                raise PolicyError("write journal path must not contain symlinks")
        self.journal_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.journal_root.is_symlink():
            raise PolicyError("write journal directory must not be a symlink")
        os.chmod(self.journal_root, 0o700)
        self.media_type = media_type
        self.max_object_bytes = max_object_bytes
        self.request_count = 0
        self.bytes_transferred = 0
        self._lock = threading.RLock()
        self._lock_path = self.journal_root / ".lock"
        if self._lock_path.is_symlink():
            raise PolicyError("write lock file must not be a symlink")
        self._lock_path.touch(mode=0o600, exist_ok=True)
        if self._lock_path.stat().st_size == 0:
            try:
                self._lock_path.write_bytes(b"0")
            except OSError:
                pass
        os.chmod(self._lock_path, 0o600)

    def _is_reserved_parts(self, parts: tuple[str, ...]) -> bool:
        if not parts:
            return True
        norm = tuple(os.path.normcase(p) for p in parts[:len(self._journal_parts_norm)])
        return norm == self._journal_parts_norm

    def _relative_path(self, value: str | Path) -> Path:
        raw = Path(value)
        if raw.is_absolute() or not raw.parts or ".." in raw.parts:
            raise PolicyError("target path must be a safe relative path")
        if self._is_reserved_parts(raw.parts):
            raise PolicyError("write journal directory is reserved")
        target = self.root / raw
        current = self.root
        for part in raw.parts:
            current = current / part
            if current.is_symlink():
                raise PolicyError("symlink targets are not writable")
        resolved = target.resolve(strict=False)
        try:
            resolved_rel = resolved.relative_to(self.root)
        except ValueError as exc:
            raise PolicyError("target path escapes writable root") from exc
        if self._is_reserved_parts(resolved_rel.parts):
            raise PolicyError("write journal directory is reserved")
        return resolved

    def _path_from_locator(self, locator: str) -> Path:
        if not isinstance(locator, str) or not locator:
            raise PolicyError("locator must be non-empty")
        parsed = urlsplit(locator)
        if parsed.scheme != "file" or parsed.netloc not in ("", "localhost") or parsed.query or parsed.fragment:
            raise PolicyError("only plain local file URLs are writable")
        absolute = Path(url2pathname(parsed.path))
        if ".." in absolute.parts:
            raise PolicyError("locator must not contain parent traversal")
        try:
            relative = absolute.relative_to(self.root)
        except ValueError as exc:
            raise PolicyError("locator is outside writable root") from exc
        if self._is_reserved_parts(relative.parts):
            raise PolicyError("locator targets a reserved path")
        current = self.root
        for part in relative.parts:
            current = current / part
            if current.is_symlink():
                raise PolicyError("symlink targets are not writable")
        resolved = absolute.resolve(strict=False)
        try:
            resolved_rel = resolved.relative_to(self.root)
        except ValueError as exc:
            raise PolicyError("locator escapes writable root") from exc
        if self._is_reserved_parts(resolved_rel.parts):
            raise PolicyError("locator targets a reserved path")
        return resolved

    def _locator(self, target: Path) -> str:
        return target.as_uri()

    def _hash_file(self, target: Path) -> tuple[int, str]:
        if target.is_symlink() or not target.is_file():
            raise PolicyError("target must be an existing regular file")
        size = target.stat().st_size
        if size > self.max_object_bytes:
            raise PolicyError("target exceeds max_object_bytes")
        hasher = hashlib.sha256()
        with target.open("rb") as stream:
            while True:
                chunk = stream.read(65_536)
                if not chunk:
                    break
                hasher.update(chunk)
        return size, hasher.hexdigest()

    def _descriptor_for(self, target: Path) -> SourceDescriptor:
        size, content_digest = self._hash_file(target)
        locator = self._locator(target)
        source_id = source_identity(locator)
        revision_id = digest(
            "filevisor.local-cas-revision.v1",
            {
                "source_id": source_id,
                "size": size,
                "sha256": content_digest,
            },
        )
        return SourceDescriptor(
            source_id=source_id,
            locator=locator,
            size=size,
            media_type=self.media_type,
            etag=f'"sha256:{content_digest}"',
            last_modified=str(target.stat().st_mtime_ns),
            range_advertised=False,
            revision_id=revision_id,
            revision_strength="strong",
        )

    def describe(self, relative_path: str | Path) -> SourceDescriptor:
        with self._lock, self._file_lock():
            self._admit_request(0)
            target = self._relative_path(relative_path)
            return self._descriptor_for(target)

    def read(self, locator: str) -> bytes:
        with self._lock, self._file_lock():
            target = self._path_from_locator(locator)
            size, _ = self._hash_file(target)
            self._admit_request(size)
            payload = target.read_bytes()
            self.bytes_transferred += len(payload)
            return payload

    def _lineage_path(self, source_id: str) -> Path:
        return self.journal_root / f".lineage-{source_id[:24]}.json"

    def _load_lineage(self, source_id: str, current_revision: str) -> dict[str, Any]:
        lpath = self._lineage_path(source_id)
        if lpath.is_symlink():
            raise PolicyError("write lineage file must not be a symlink")
        if not lpath.exists():
            return {
                "version": 0,
                "current_revision": current_revision,
                "previous_revision": None,
                "last_writer_id": None,
                "history": [{"version": 0, "revision_id": current_revision, "writer_id": None}],
            }
        try:
            data = json.loads(lpath.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
            return {
                "version": 0,
                "current_revision": current_revision,
                "previous_revision": None,
                "last_writer_id": None,
                "history": [{"version": 0, "revision_id": current_revision, "writer_id": None}],
            }
        if not isinstance(data, dict) or "version" not in data:
            return {
                "version": 0,
                "current_revision": current_revision,
                "previous_revision": None,
                "last_writer_id": None,
                "history": [{"version": 0, "revision_id": current_revision, "writer_id": None}],
            }
        return data

    def _classify_conflict(
        self,
        *,
        source_id: str,
        expected_revision: str,
        current_revision: str,
        writer_id: str | None,
    ) -> WriteConflictError:
        lineage = self._load_lineage(source_id, current_revision)
        current_version = int(lineage.get("version", 0))
        prev_rev = lineage.get("previous_revision")
        last_writer = lineage.get("last_writer_id")
        if (
            prev_rev is not None
            and expected_revision == prev_rev
            and writer_id is not None
            and last_writer is not None
            and writer_id != last_writer
        ):
            return ConcurrentWriterConflictError(
                f"concurrent writer conflict: writer {last_writer!r} committed {current_revision[:12]} "
                f"from the same base revision {expected_revision[:12]} while {writer_id!r} was racing",
                expected_revision=expected_revision,
                current_revision=current_revision,
                winning_writer_id=str(last_writer),
                conflicting_writer_id=writer_id,
                base_version=max(0, current_version - 1),
                current_version=current_version,
            )
        return StaleRevisionConflictError(
            "target revision differs from expected_revision",
            expected_revision=expected_revision,
            current_revision=current_revision,
            winning_writer_id=str(last_writer) if last_writer is not None else None,
            conflicting_writer_id=writer_id,
            current_version=current_version,
        )

    def write(
        self,
        locator: str,
        payload: bytes,
        *,
        expected_revision: str,
        idempotency_key: str,
        writer_id: str | None = None,
    ) -> str:
        return self.write_cas(
            locator,
            payload,
            expected_revision=expected_revision,
            idempotency_key=idempotency_key,
            writer_id=writer_id,
        ).new_revision

    def write_cas(
        self,
        locator: str,
        payload: bytes,
        *,
        expected_revision: str,
        idempotency_key: str,
        writer_id: str | None = None,
    ) -> CASWriteResult:
        if not isinstance(payload, bytes):
            raise PolicyError("write payload must be bytes")
        if len(payload) > self.budget.max_bytes or len(payload) > self.budget.max_memory_bytes:
            raise PolicyError("write payload exceeds per-operation or memory budget")
        if not _HEX.fullmatch(expected_revision or ""):
            raise PolicyError("expected_revision must be SHA-256 identity")
        if not _HEX.fullmatch(idempotency_key or ""):
            raise PolicyError("idempotency_key must be SHA-256 identity")
        if writer_id is not None and (type(writer_id) is not str or not writer_id.strip() or len(writer_id) > 128):
            raise PolicyError("writer_id must be a non-empty string of at most 128 chars")

        payload_digest = hashlib.sha256(payload).hexdigest()
        request_body = {
            "schema": _SCHEMA,
            "locator": locator,
            "expected_revision": expected_revision,
            "payload_sha256": payload_digest,
            "byte_length": len(payload),
        }
        request_digest = digest("filevisor.local-cas-write-request.v1", request_body)
        journal_path = self.journal_root / f"{idempotency_key}.json"

        with self._lock, self._file_lock():
            self._admit_request(0)
            target = self._path_from_locator(locator)
            current = self._descriptor_for(target)
            lineage = self._load_lineage(current.source_id, current.revision_id)

            if journal_path.is_symlink():
                raise PolicyError("write journal entry must not be a symlink")
            if journal_path.exists():
                try:
                    record = json.loads(journal_path.read_text(encoding="utf-8"))
                except Exception as exc:
                    raise WriteReplayError("write journal entry is unreadable") from exc
                if record.get("request_digest") != request_digest:
                    raise WriteReplayError("idempotency key reused for a different write")
                if record.get("status") == "committed":
                    new_revision = record.get("new_revision")
                    if not isinstance(new_revision, str) or not _HEX.fullmatch(new_revision):
                        raise WriteReplayError("committed write journal has an invalid revision")
                    return CASWriteResult(
                        locator=locator,
                        previous_revision=expected_revision,
                        new_revision=new_revision,
                        etag=f'"sha256:{payload_digest}"',
                        version=int(record.get("version", lineage.get("version", 0))),
                        writer_id=record.get("writer_id", writer_id),
                        idempotency_key=idempotency_key,
                        payload_sha256=payload_digest,
                        byte_length=len(payload),
                        replayed=True,
                    )
                if record.get("status") != "prepared":
                    raise WriteReplayError("write journal has an unsupported state")
            else:
                if current.revision_id != expected_revision:
                    raise self._classify_conflict(
                        source_id=current.source_id,
                        expected_revision=expected_revision,
                        current_revision=current.revision_id,
                        writer_id=writer_id,
                    )
                record = {
                    "schema": _SCHEMA,
                    "idempotency_key": idempotency_key,
                    "request_digest": request_digest,
                    "locator": locator,
                    "expected_revision": expected_revision,
                    "payload_sha256": payload_digest,
                    "byte_length": len(payload),
                    "writer_id": writer_id,
                    "status": "prepared",
                    "new_revision": None,
                }
                self._atomic_json(journal_path, record)

            # A prepared record can mean either that the effect has not happened,
            # or that a crash occurred after atomic replacement but before commit.
            if current.revision_id == expected_revision:
                if self.bytes_transferred + len(payload) > self.budget.max_total_bytes:
                    raise PolicyError("local CAS cumulative byte budget exhausted")
                self._atomic_replace(target, payload, idempotency_key)
                self._after_target_replace(target, record)
                current = self._descriptor_for(target)
            else:
                current_size, current_digest = self._hash_file(target)
                if current_size != len(payload) or current_digest != payload_digest:
                    raise self._classify_conflict(
                        source_id=current.source_id,
                        expected_revision=expected_revision,
                        current_revision=current.revision_id,
                        writer_id=writer_id,
                    )

            next_version = int(lineage.get("version", 0)) + 1
            history = list(lineage.get("history", []))
            history.append(
                {"version": next_version, "revision_id": current.revision_id, "writer_id": writer_id}
            )
            new_lineage = {
                "version": next_version,
                "current_revision": current.revision_id,
                "previous_revision": expected_revision,
                "last_writer_id": writer_id,
                "history": history[-64:],
            }
            self._atomic_json(self._lineage_path(current.source_id), new_lineage)

            record["status"] = "committed"
            record["new_revision"] = current.revision_id
            record["version"] = next_version
            self._atomic_json(journal_path, record)
            return CASWriteResult(
                locator=locator,
                previous_revision=expected_revision,
                new_revision=current.revision_id,
                etag=str(current.etag or f'"sha256:{payload_digest}"'),
                version=next_version,
                writer_id=writer_id,
                idempotency_key=idempotency_key,
                payload_sha256=payload_digest,
                byte_length=len(payload),
                replayed=False,
            )

    def _admit_request(self, byte_length: int) -> None:
        if self.request_count >= self.budget.max_requests:
            raise PolicyError("local CAS request budget exhausted")
        if self.bytes_transferred + byte_length > self.budget.max_total_bytes:
            raise PolicyError("local CAS cumulative byte budget exhausted")
        self.request_count += 1

    @staticmethod
    def _replace_with_windows_retry(temp_name: str, target: Path) -> None:
        if os.name != "nt":
            os.replace(temp_name, target)
            return
        deadline = time.monotonic() + 2.0
        delay = 0.002
        while True:
            try:
                os.replace(temp_name, target)
                return
            except PermissionError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(delay)
                delay = min(0.05, delay * 1.5)

    def _atomic_replace(self, target: Path, payload: bytes, operation_id: str) -> None:
        fd, temp_name = tempfile.mkstemp(
            prefix=f".{target.name}.{operation_id[:12]}.",
            suffix=".tmp",
            dir=target.parent,
        )
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            self._replace_with_windows_retry(temp_name, target)
            self._fsync_directory(target.parent)
            self.bytes_transferred += len(payload)
        finally:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass

    def _after_target_replace(self, target: Path, record: dict[str, Any]) -> None:
        """Fault-injection seam used by crash-recovery tests."""

    def _atomic_json(self, path: Path, value: dict[str, Any]) -> None:
        data = canonical_json(value) + b"\n"
        fd, temp_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=path.parent,
        )
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            self._replace_with_windows_retry(temp_name, path)
            self._fsync_directory(path.parent)
        finally:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        if os.name == "nt":
            return
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    @contextmanager
    def _file_lock(self):
        descriptor = os.open(self._lock_path, os.O_RDWR)
        acquired = False
        try:
            if os.name == "nt":
                import msvcrt

                deadline = time.monotonic() + float(self.budget.timeout_seconds)
                delay = 0.001
                while True:
                    try:
                        os.lseek(descriptor, 0, os.SEEK_SET)
                        msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
                        acquired = True
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(delay)
                        delay = min(0.02, delay * 1.5)
            else:
                import fcntl

                fcntl.flock(descriptor, fcntl.LOCK_EX)
                acquired = True
            yield
        finally:
            if acquired:
                if os.name == "nt":
                    import msvcrt

                    os.lseek(descriptor, 0, os.SEEK_SET)
                    msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)


__all__ = [
    "CASWriteResult",
    "ConcurrentWriterConflictError",
    "LocalFileCASAddressSpace",
    "StaleRevisionConflictError",
    "WriteConflictError",
    "WriteReplayError",
]
