"""Optional fsspec adapter for querying remote FileVisor sources with DuckDB."""
from __future__ import annotations

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from ..artifacts import ArtifactStore, ObservationLedger, iter_observation_records
from ..contracts import ObservationReceipt, ProtocolError, RevisionPin
from ..journal import JournalReader


def create_filevisor_filesystem(
    sources: dict,
    *,
    block_size: int = 65_536,
    observation_reader: JournalReader | None = None,
    artifact_store: ArtifactStore | None = None,
    allow_weak_observation_reuse: bool = False,
):
    """Create a read-only fsspec filesystem backed by RemoteHTTPSource objects.

    The optional fsspec dependency is imported lazily. Each source is
    bootstrapped with a one-byte range so its exact size and strong revision
    validator are known without a HEAD request. fsspec reads are then mapped
    to bounded FileVisor ranges; no full-file cache is created.
    """
    if type(sources) is not dict or not sources:
        raise ValueError("sources must map logical paths to RemoteHTTPSource instances")
    if type(block_size) is not int or block_size < 1 or block_size > 65_536:
        raise ValueError("block_size must be between 1 and 65,536 bytes")

    if type(allow_weak_observation_reuse) is not bool:
        raise TypeError("allow_weak_observation_reuse must be a Boolean")
    if observation_reader is not None:
        if not isinstance(observation_reader, JournalReader):
            raise TypeError("observation_reader must be a JournalReader or None")
        if not isinstance(artifact_store, ArtifactStore):
            raise TypeError("artifact_store is required with observation_reader")
        retained_records = tuple(iter_observation_records(observation_reader))
    else:
        if artifact_store is not None:
            raise ValueError("artifact_store requires an observation_reader")
        retained_records = ()

    try:
        from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
    except ModuleNotFoundError as exc:
        if exc.name == "fsspec":
            raise RuntimeError("DuckDB integration requires the optional fsspec dependency") from exc
        raise

    class FileVisorBufferedFile(AbstractBufferedFile):
        def __init__(self, fs, path, source, size):
            self.source = source
            super().__init__(
                fs,
                path,
                mode="rb",
                block_size=fs.block_size,
                autocommit=True,
                cache_type="none",
                size=size,
            )

        def _fetch_range(self, start: int, end: int) -> bytes:
            if start < 0 or end < start:
                raise ValueError("invalid file range")
            chunk_size = min(self.fs.block_size, self.source.budget.max_bytes)
            chunks = []
            cursor = start
            while cursor < end:
                length = min(chunk_size, end - cursor)
                retained = self.fs._read_retained_range(
                    self.source, self.path, cursor, length
                )
                if retained is not None:
                    data, record_digests, pin = retained
                    self.fs.observation_uses.append({
                        "path": self.path,
                        "start": cursor,
                        "end": cursor + length - 1,
                        "source_id": pin.source_id,
                        "revision_id": pin.revision_id,
                        "revision_strength": pin.strength,
                        "weak_revision_opt_in": self.fs.allow_weak_observation_reuse,
                        "record_digests": list(record_digests),
                    })
                    chunks.append(data)
                    cursor += length
                    continue

                observation = self.source.read_range(cursor, length)
                if observation.start != cursor or len(observation.data) != length:
                    raise IOError("FileVisor returned an incomplete range to fsspec")
                self.fs._record_observation(self.source, self.path, observation)
                chunks.append(observation.data)
                cursor += length
            return b"".join(chunks)

        def _initiate_upload(self):
            raise PermissionError("FileVisor filesystem is read-only")

        def _upload_chunk(self, final=False):
            raise PermissionError("FileVisor filesystem is read-only")

    class FileVisorFileSystem(AbstractFileSystem):
        protocol = "filevisor"
        cachable = False
        async_impl = False

        def __init__(self, source_map, block_size):
            super().__init__()
            self.sources = dict(source_map)
            self.block_size = block_size
            self.observations = []
            self.observation_data = []
            self.observation_uses = []
            self.retained_records = retained_records
            self.artifact_store = artifact_store
            self.allow_weak_observation_reuse = allow_weak_observation_reuse

        @classmethod
        def _strip_protocol(cls, path):
            if isinstance(path, str) and path.startswith("filevisor://"):
                path = path[len("filevisor://"):]
            return path.lstrip("/")

        def _source(self, path):
            key = self._strip_protocol(path)
            try:
                return key, self.sources[key]
            except KeyError as exc:
                raise FileNotFoundError(key) from exc

        def _descriptor(self, path):
            key, source = self._source(path)
            if source.cached_descriptor is None:
                if self.retained_records:
                    # A fresh descriptor establishes the revision before any
                    # retained bytes are eligible for reuse. If HEAD is not
                    # supported, a range bootstrap performs that admission.
                    try:
                        source.describe()
                    except ProtocolError:
                        bootstrap = source.read_range(0, 1)
                        self._record_observation(source, key, bootstrap)
                else:
                    bootstrap = source.read_range(0, 1)
                    self._record_observation(source, key, bootstrap)
            return key, source, source.describe()

        def revision_pins(self, paths):
            """Return exact revision pins for named logical sources, bootstrapping as needed."""
            if not isinstance(paths, (list, tuple)) or not paths:
                raise ValueError("paths must be a non-empty list or tuple")
            pins = []
            for path in paths:
                _, _, descriptor = self._descriptor(path)
                if descriptor.revision_strength == "unknown":
                    raise PermissionError("unknown source revision cannot authorize a DuckDB query")
                pins.append(RevisionPin.from_descriptor(descriptor))
            if len({pin.source_id for pin in pins}) != len(pins):
                raise ValueError("source paths must resolve to distinct source identities")
            return tuple(pins)

        def modified(self, path):
            _, _, descriptor = self._descriptor(path)
            if descriptor.last_modified:
                try:
                    value = parsedate_to_datetime(descriptor.last_modified)
                    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
                except (TypeError, ValueError, OverflowError):
                    pass
            # Unknown modification time is represented by a stable sentinel;
            # source_id/revision_id remain the authoritative version identity.
            return datetime.fromtimestamp(0, timezone.utc)

        def info(self, path, **kwargs):
            key, source, descriptor = self._descriptor(path)
            if descriptor.size is None:
                raise IOError("FileVisor source size is unknown")
            return {
                "name": key,
                "size": descriptor.size,
                "type": "file",
                "mtime": self.modified(key),
                "source_id": descriptor.source_id,
                "revision_id": descriptor.revision_id,
                "revision_strength": descriptor.revision_strength,
            }

        def _read_retained_range(self, source, path, start, length):
            if not self.retained_records:
                return None
            current_revision = RevisionPin.from_descriptor(source.describe())
            resolved = ObservationLedger.read_covered_range(
                self.retained_records,
                self.artifact_store,
                path=path,
                start=start,
                length=length,
                current_revision=current_revision,
                allow_weak_revision=self.allow_weak_observation_reuse,
            )
            if resolved is None:
                return None
            data, record_digests = resolved
            # Carry the exact pin used for authorization into the reuse event;
            # do not perform a second describe that could observe a new revision.
            return data, record_digests, current_revision

        def _record_observation(self, source, path, observation):
            descriptor = source.describe()
            receipt = ObservationReceipt.create(
                source_id=descriptor.source_id,
                revision_id=descriptor.revision_id,
                locator={
                    "path": path,
                    "start": observation.start,
                    "end": observation.end,
                    "total_length": observation.total_length,
                },
                result_digest=observation.content_digest,
                epistemic_status="exact",
                evidence_scope=observation.scope,
                revision_strength=descriptor.revision_strength,
                resources={
                    "bytes_read": observation.bytes_transferred,
                    "bytes_transferred": source.bytes_transferred,
                    "requests": source.request_count,
                    "memory_peak_estimate": len(observation.data),
                },
            )
            self.observations.append(receipt.to_dict())
            self.observation_data.append(observation.data)

        def to_dict(self):
            return {
                "schema": "filevisor.duckdb-filesystem.v1",
                "block_size": self.block_size,
                "sources": [
                    {
                        "path": path,
                        "source_id": source.cached_descriptor.source_id
                        if source.cached_descriptor else None,
                        "revision_id": source.cached_descriptor.revision_id
                        if source.cached_descriptor else None,
                        "revision_strength": source.cached_descriptor.revision_strength
                        if source.cached_descriptor else None,
                        "bytes_transferred": source.bytes_transferred,
                        "requests": source.request_count,
                    }
                    for path, source in sorted(self.sources.items())
                ],
                "observations": list(self.observations),
                "reused_observations": list(self.observation_uses),
            }

        def _open(self, path, mode="rb", block_size=None, **kwargs):
            if mode != "rb":
                raise PermissionError("FileVisor filesystem is read-only")
            key, source = self._source(path)
            metadata = self.info(key)
            if metadata["revision_strength"] != "strong":
                raise PermissionError("DuckDB random-access queries require a strong source revision")
            return FileVisorBufferedFile(self, key, source, metadata["size"])

    return FileVisorFileSystem(sources, block_size)


__all__ = ["create_filevisor_filesystem"]
