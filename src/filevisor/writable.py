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
from contextlib import contextmanager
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


class WriteReplayError(PolicyError):
    """An idempotency key was replayed with a different write request."""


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

    def write(
        self,
        locator: str,
        payload: bytes,
        *,
        expected_revision: str,
        idempotency_key: str,
    ) -> str:
        if not isinstance(payload, bytes):
            raise PolicyError("write payload must be bytes")
        if len(payload) > self.budget.max_bytes or len(payload) > self.budget.max_memory_bytes:
            raise PolicyError("write payload exceeds per-operation or memory budget")
        if not _HEX.fullmatch(expected_revision or ""):
            raise PolicyError("expected_revision must be SHA-256 identity")
        if not _HEX.fullmatch(idempotency_key or ""):
            raise PolicyError("idempotency_key must be SHA-256 identity")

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
                    return new_revision
                if record.get("status") != "prepared":
                    raise WriteReplayError("write journal has an unsupported state")
            else:
                if current.revision_id != expected_revision:
                    raise WriteConflictError("target revision differs from expected_revision")
                record = {
                    "schema": _SCHEMA,
                    "idempotency_key": idempotency_key,
                    "request_digest": request_digest,
                    "locator": locator,
                    "expected_revision": expected_revision,
                    "payload_sha256": payload_digest,
                    "byte_length": len(payload),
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
                    raise WriteConflictError(
                        "prepared write cannot be reconciled with current target revision"
                    )

            record["status"] = "committed"
            record["new_revision"] = current.revision_id
            self._atomic_json(journal_path, record)
            return current.revision_id

    def _admit_request(self, byte_length: int) -> None:
        if self.request_count >= self.budget.max_requests:
            raise PolicyError("local CAS request budget exhausted")
        if self.bytes_transferred + byte_length > self.budget.max_total_bytes:
            raise PolicyError("local CAS cumulative byte budget exhausted")
        self.request_count += 1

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
            os.replace(temp_name, target)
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
            os.replace(temp_name, path)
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
        try:
            if os.name == "nt":
                import msvcrt
                if os.fstat(descriptor).st_size == 0:
                    os.write(descriptor, b"0")
                    os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(descriptor, fcntl.LOCK_EX)
            yield
        finally:
            if os.name == "nt":
                import msvcrt
                os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)


__all__ = [
    "LocalFileCASAddressSpace", "WriteConflictError", "WriteReplayError",
]
