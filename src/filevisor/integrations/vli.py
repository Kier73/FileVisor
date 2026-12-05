"""Bridge FileVisor's pinned HTTPS range provider into VL-I's qualified shard protocol.

VL-I retains its own model/index admission and E-CPU observation-memory
semantics. This adapter supplies only the original exact byte-range host.
"""
from __future__ import annotations

from hashlib import sha256
from urllib.parse import urlsplit

from ..contracts import ObservationReceipt, PolicyError


class FileVisorVLIHost:
    """Serve pinned model-shard ranges to VL-I through RemoteHTTPSource objects.

    Each supplied source URL must be a direct HTTPS object URL whose path
    includes the immutable model revision and ends in the admitted shard name.
    Redirects are not followed by FileVisor; callers must register a direct
    allowlisted endpoint.
    """

    def __init__(
        self,
        *,
        model: str,
        revision: str,
        index_raw: bytes,
        shard_sources: dict,
        approved_hosts: set[str],
        max_total_bytes: int = 16 * 1024 * 1024,
        max_requests: int = 4096,
    ):
        from experiments.model_fabric.scaled_model_fabric import admit_index
        from ..http_range import RemoteHTTPSource

        index, weight_map = admit_index(index_raw, model=model, revision=revision)
        if type(shard_sources) is not dict or not shard_sources:
            raise ValueError("At least one direct shard source must be registered")
        if type(approved_hosts) is not set or not approved_hosts:
            raise ValueError("Explicit upstream host admission is required")
        allowed_shards = set(weight_map.values())
        if not set(shard_sources).issubset(allowed_shards):
            raise ValueError("Shard registry contains a shard absent from the pinned index")

        if type(max_total_bytes) is not int or max_total_bytes < 1:
            raise ValueError("max_total_bytes must be a positive integer")
        if type(max_requests) is not int or max_requests < 1:
            raise ValueError("max_requests must be a positive integer")

        self.model = model
        self.revision = revision
        self.index_ground_digest = index["ground_digest"]
        self.index_sha256 = index["index_sha256"]
        self.shard_sources = dict(shard_sources)
        self.approved_hosts = frozenset(host.lower() for host in approved_hosts)
        self._host_labels = {}
        self.receipts = []
        self.requests = 0
        self.bytes_transferred = 0
        self.max_total_bytes = max_total_bytes
        self.max_requests = max_requests

        for shard, source in self.shard_sources.items():
            if not isinstance(source, RemoteHTTPSource):
                raise TypeError("Every shard source must be a RemoteHTTPSource")
            parsed = urlsplit(source.url)
            host = (parsed.hostname or "").lower()
            path_parts = parsed.path.strip("/").split("/")
            if (
                parsed.scheme.lower() != "https"
                or parsed.port not in (None, 443)
                or host not in self.approved_hosts
                or host not in source.allowed_hosts
                or revision not in path_parts
                or not parsed.path.endswith("/" + shard)
            ):
                raise ValueError("Shard URL must be a direct allowlisted HTTPS URL pinned to this revision")
            self._host_labels[shard] = (
                host + "#filevisor-source=" + sha256(source.url.encode("utf-8")).hexdigest()
            )

    @property
    def approved_host_labels(self) -> set[str]:
        return set(self._host_labels.values())

    def __call__(self, request: dict) -> dict:
        required = {
            "model", "revision", "index_ground_digest", "shard",
            "byte_begin", "byte_end_exclusive", "purpose",
        }
        if type(request) is not dict or set(request) != required:
            raise ValueError("VL-I request does not match the qualified shard contract")
        if (
            request["model"] != self.model
            or request["revision"] != self.revision
            or request["index_ground_digest"] != self.index_ground_digest
            or request["shard"] not in self.shard_sources
            or type(request["byte_begin"]) is not int
            or type(request["byte_end_exclusive"]) is not int
            or request["byte_begin"] < 0
            or request["byte_end_exclusive"] <= request["byte_begin"]
            or request["byte_end_exclusive"] - request["byte_begin"] > 65_536
            or request["purpose"] not in ("header", "tensor")
        ):
            raise ValueError("VL-I request crosses the admitted model, revision, shard, or range")

        source = self.shard_sources[request["shard"]]
        start = request["byte_begin"]
        length = request["byte_end_exclusive"] - start
        if self.requests >= self.max_requests:
            raise PolicyError("VL-I source request budget exhausted")
        if self.bytes_transferred + length > self.max_total_bytes:
            raise PolicyError("VL-I cumulative source-byte budget exhausted")
        self.requests += 1
        observation = source.read_range(start, length)
        descriptor = source.describe()
        if descriptor.revision_strength != "strong":
            raise ValueError("VL-I model shard ranges require a strong source revision validator")
        if observation.bytes_transferred != length:
            raise ValueError("FileVisor did not acquire the exact requested shard interval")
        if observation.total_length != descriptor.size:
            raise ValueError("Shard length differs from the pinned FileVisor source descriptor")

        host_label = self._host_labels[request["shard"]]
        receipt = ObservationReceipt.create(
            source_id=descriptor.source_id,
            revision_id=descriptor.revision_id,
            locator={
                "model": self.model,
                "model_revision": self.revision,
                "shard": request["shard"],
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
        self.receipts.append({
            "request": dict(request),
            "observer_host": host_label,
            "filevisor_source_id": descriptor.source_id,
            "filevisor_revision_id": descriptor.revision_id,
            "filevisor_revision_strength": descriptor.revision_strength,
            "observation_scope": observation.scope,
            "observation_digest": observation.content_digest,
            "receipt": receipt.to_dict(),
        })
        self.bytes_transferred += observation.bytes_transferred
        return {
            **request,
            "status": "QUALIFIED_EXACT_SHARD_RANGE",
            "observer_host": host_label,
            "payload": observation.data,
            "sha256": observation.content_digest,
            "cache_disposition": None,
            "filevisor_receipt_digest": receipt.receipt_digest,
        }

    def to_dict(self) -> dict:
        return {
            "schema": "filevisor.vli-qualified-range-host.v1",
            "model": self.model,
            "revision": self.revision,
            "index_ground_digest": self.index_ground_digest,
            "requests": self.requests,
            "bytes_transferred": self.bytes_transferred,
            "max_total_bytes": self.max_total_bytes,
            "max_requests": self.max_requests,
            "sources": [
                {
                    "shard": shard,
                    "url_sha256": sha256(source.url.encode("utf-8")).hexdigest(),
                    "observer_host": self._host_labels[shard],
                    "source_id": source.cached_descriptor.source_id
                    if source.cached_descriptor else None,
                    "revision_id": source.cached_descriptor.revision_id
                    if source.cached_descriptor else None,
                }
                for shard, source in sorted(self.shard_sources.items())
            ],
            "receipts": list(self.receipts),
        }


__all__ = ["FileVisorVLIHost"]
