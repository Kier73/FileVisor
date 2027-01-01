r"""Headless multi-node revision-pinned HTTP-206 Range & concurrent CAS capability bus.

Governing Equations:
1. **Interval Coalescing Operator ($\mathcal{C}_g$):**
   Given requested byte intervals $\mathcal{I} = \{[a_k, b_k]\}_{k=1}^m$ ($0 \le a_k \le b_k < N$)
   sorted by $(a_k, b_k)$, adjacent intervals $[u_1, v_1], [u_2, v_2]$ coalesce iff:
   $$u_2 \le v_1 + 1 + g \;\land\; \bigl(\max(v_1, v_2) - u_1 + 1\bigr) \le B_{\max},$$
   yielding $m' \le m$ coalesced spans with $B_{\text{obs}} = \sum_{j=1}^{m'} |W_j| \ll N$.

2. **Atomic Strong-ETag Revision Pinning (HTTP 412 Fail-Closed):**
   $$\forall j \ge 1:\; \texttt{If-Match}_j = E_0,\qquad
     \bigl(\text{HTTP } 412 \;\lor\; E_j \neq E_0 \;\lor\; N_j \neq N_0\bigr)
     \implies \text{raise } \texttt{StaleRevisionConflictError}.$$

3. **Cryptographic Observation-Session Merkle Receipt:**
   $$h_k = \operatorname{SHA256}\!\bigl(\texttt{"filevisor.session-leaf.v1\textbackslash0"} \mathbin{\|}
     \operatorname{canon}(r, a_k, b_k, N, \operatorname{SHA256}(B[a_k..b_k]), E_0, \rho_0)\bigr),$$
   $$H_{\text{node}}(L, R) = \operatorname{SHA256}\!\bigl(
     \texttt{"filevisor.session-node.v1\textbackslash0"} \mathbin{\|} L \mathbin{\|} R\bigr),$$
   supporting $O(\log m)$ independent Merkle inclusion verification for every observed slice.

4. **Concurrent CAS Writeback Conflict Classification (409 vs 412):**
   For a resource at monotonic version $v$ with $(r_v, E_v, w_v)$ and predecessor $(r_{v-1}, E_{v-1})$:
   - $r_{\text{exp}} = r_v \land E_{\text{exp}} = E_v \implies$ atomic CAS commit (`HTTP 200`, $v \mapsto v+1$).
   - $(r_{\text{exp}} = r_{v-1} \land w \neq w_v) \lor \text{active\_intent}(w, r_{\text{exp}}) \implies$
     `ConcurrentWriterConflictError` (`HTTP 409`, `concurrent_writer_conflict`).
   - Otherwise $\implies$ `StaleRevisionConflictError` (`HTTP 412`, `stale_revision`).
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import ipaddress
import json
import re
import secrets
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Self
from urllib.parse import unquote, urlsplit

from .contracts import (
    ObservationReceipt,
    PolicyError,
    ProtocolError,
    RangeNotSatisfiable,
    RangeNotSupported,
    ResourceBudget,
    SourceDescriptor,
    canonical_json,
    digest,
    safe_source_locator,
    source_identity,
)
from .journal import JournalWriter
from .writable import (
    ConcurrentWriterConflictError,
    StaleRevisionConflictError,
    WriteReplayError,
)

SESSION_RECEIPT_SCHEMA = "filevisor.observation-session-receipt.v1"
CAS_WRITE_RECEIPT_SCHEMA = "filevisor.bus-cas-write-receipt.v1"

_RESOURCE_ID_RE = re.compile(r"\A[A-Za-z0-9._-]{1,128}\Z")
_WRITER_ID_RE = re.compile(r"\A[A-Za-z0-9._:@/-]{1,128}\Z")
_HEX64_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_CONTENT_RANGE_RE = re.compile(r"\Abytes\s+(\d+)-(\d+)/(\d+)\Z")
_SINGLE_RANGE_SPEC_RE = re.compile(r"\A(\d+)-(\d+)\Z")
_BOUNDARY_RE = re.compile(r"boundary=([A-Za-z0-9._-]+)")
_WINDOWS_TRANSIENT_ERRNOS = frozenset({10048, 10053, 10054, 10061})


def _validate_resource_id(resource_id: str) -> str:
    if type(resource_id) is not str or not _RESOURCE_ID_RE.fullmatch(resource_id) or ".." in resource_id:
        raise PolicyError("resource_id must be 1..128 safe ASCII characters without '..'")
    return resource_id


def _validate_writer_id(writer_id: str) -> str:
    if type(writer_id) is not str or not _WRITER_ID_RE.fullmatch(writer_id):
        raise PolicyError("writer_id must be 1..128 safe ASCII characters")
    return writer_id


def _make_revision_and_etag(resource_id: str, version: int, data: bytes) -> tuple[str, str, str]:
    content_sha = hashlib.sha256(data).hexdigest()
    revision_id = digest(
        "filevisor.bus-revision.v1",
        {
            "resource_id": resource_id,
            "version": version,
            "size": len(data),
            "sha256": content_sha,
        },
    )
    etag = f'"{revision_id[:32]}-v{version}"'
    return revision_id, etag, content_sha


# ============================================================================
# Interval Coalescing & Merkle Observation-Session Proofs
# ============================================================================


@dataclass(frozen=True)
class ByteRangeSpec:
    """One requested inclusive byte slice `[start, start + length - 1]`."""

    start: int
    length: int
    label: str = ""

    def __post_init__(self) -> None:
        if type(self.start) is not int or self.start < 0:
            raise ValueError("start must be a non-negative integer")
        if type(self.length) is not int or self.length < 1:
            raise ValueError("length must be a positive integer")
        if type(self.label) is not str or len(self.label) > 128:
            raise ValueError("label must be a string of at most 128 characters")

    @property
    def end(self) -> int:
        return self.start + self.length - 1


@dataclass(frozen=True)
class CoalescedSpan:
    """One coalesced inclusive HTTP Range interval covering one or more requested slices."""

    start: int
    end: int
    member_indices: tuple[int, ...]

    @property
    def length(self) -> int:
        return self.end - self.start + 1


def coalesce_byte_ranges(
    ranges: Sequence[ByteRangeSpec],
    *,
    max_gap: int = 0,
    max_range_bytes: int = 1_048_576,
    total_bytes: int | None = None,
) -> tuple[CoalescedSpan, ...]:
    """Coalesce adjacent/overlapping byte ranges under gap and per-range budget bounds."""
    if not ranges:
        raise ValueError("at least one byte range is required")
    if type(max_gap) is not int or max_gap < 0:
        raise ValueError("max_gap must be a non-negative integer")
    if type(max_range_bytes) is not int or max_range_bytes < 1:
        raise ValueError("max_range_bytes must be a positive integer")

    indexed: list[tuple[int, int, int]] = []
    for idx, spec in enumerate(ranges):
        if not isinstance(spec, ByteRangeSpec):
            raise TypeError("ranges must contain ByteRangeSpec instances")
        end = spec.end
        if total_bytes is not None and (spec.start >= total_bytes or end >= total_bytes):
            raise RangeNotSatisfiable(
                f"requested range [{spec.start}, {end}] exceeds resource size {total_bytes}"
            )
        if spec.length > max_range_bytes:
            raise PolicyError(
                f"requested range length {spec.length} exceeds max_range_bytes {max_range_bytes}"
            )
        indexed.append((spec.start, end, idx))

    indexed.sort(key=lambda item: (item[0], item[1], item[2]))
    spans: list[CoalescedSpan] = []
    cur_start, cur_end, first_idx = indexed[0]
    members = [first_idx]
    for start, end, idx in indexed[1:]:
        merged_end = max(cur_end, end)
        merged_len = merged_end - cur_start + 1
        if start <= cur_end + 1 + max_gap and merged_len <= max_range_bytes:
            cur_end = merged_end
            members.append(idx)
        else:
            spans.append(CoalescedSpan(cur_start, cur_end, tuple(members)))
            cur_start, cur_end = start, end
            members = [idx]
    spans.append(CoalescedSpan(cur_start, cur_end, tuple(members)))
    return tuple(spans)


def slice_leaf_hash(
    *,
    resource_id: str,
    start: int,
    end: int,
    total_length: int,
    content_sha256: str,
    etag: str,
    revision_id: str,
) -> str:
    """Compute canonical domain-separated Merkle leaf hash for one observed slice."""
    return digest(
        "filevisor.session-leaf.v1",
        {
            "resource_id": resource_id,
            "start": start,
            "end": end,
            "total_length": total_length,
            "content_sha256": content_sha256,
            "etag": etag,
            "revision_id": revision_id,
        },
    )


def _merkle_parent(left_hex: str, right_hex: str) -> str:
    material = b"filevisor.session-node.v1\x00" + left_hex.encode("ascii") + right_hex.encode("ascii")
    return hashlib.sha256(material).hexdigest()


def merkle_root_and_proofs(
    leaves: Sequence[str],
) -> tuple[str, tuple[tuple[tuple[str, str], ...], ...]]:
    """Build deterministic binary Merkle root and O(log m) inclusion proofs for every leaf."""
    if not leaves:
        raise ValueError("merkle tree requires at least one leaf")
    for leaf in leaves:
        if type(leaf) is not str or not _HEX64_RE.fullmatch(leaf):
            raise ValueError("merkle leaf must be a 64-char lowercase hex SHA-256")

    levels: list[list[str]] = [list(leaves)]
    while len(levels[-1]) > 1:
        cur = levels[-1]
        nxt: list[str] = []
        for idx in range(0, len(cur), 2):
            left = cur[idx]
            right = cur[idx + 1] if idx + 1 < len(cur) else cur[idx]
            nxt.append(_merkle_parent(left, right))
        levels.append(nxt)

    root = levels[-1][0]
    proofs: list[tuple[tuple[str, str], ...]] = []
    for leaf_idx in range(len(leaves)):
        steps: list[tuple[str, str]] = []
        pos = leaf_idx
        for level in levels[:-1]:
            if pos % 2 == 0:
                sib_idx = pos + 1 if pos + 1 < len(level) else pos
                steps.append(("right", level[sib_idx]))
            else:
                steps.append(("left", level[pos - 1]))
            pos //= 2
        proofs.append(tuple(steps))
    return root, tuple(proofs)


def verify_merkle_inclusion(
    leaf_hash: str,
    proof: Sequence[Sequence[str]],
    expected_root: str,
) -> bool:
    """Independently verify a Merkle inclusion proof in O(log m) SHA-256 operations."""
    if type(leaf_hash) is not str or not _HEX64_RE.fullmatch(leaf_hash):
        return False
    if type(expected_root) is not str or not _HEX64_RE.fullmatch(expected_root):
        return False
    current = leaf_hash
    for step in proof:
        if not isinstance(step, (list, tuple)) or len(step) != 2:
            return False
        side, sibling = step[0], step[1]
        if side not in ("left", "right") or type(sibling) is not str or not _HEX64_RE.fullmatch(sibling):
            return False
        current = _merkle_parent(sibling, current) if side == "left" else _merkle_parent(current, sibling)
    return current == expected_root


# ============================================================================
# Resource Metadata, Session Receipts, and CAS Write Receipts
# ============================================================================


@dataclass(frozen=True)
class BusResourceMetadata:
    """Revision-pinned metadata for one resource hosted on the loopback Range-206 bus."""

    resource_id: str
    url: str
    source_id: str
    version: int
    revision_id: str
    etag: str
    size: int
    content_type: str
    content_sha256: str | None = None

    def to_descriptor(self) -> SourceDescriptor:
        return SourceDescriptor(
            source_id=self.source_id,
            locator=safe_source_locator(self.url),
            size=self.size,
            media_type=self.content_type,
            etag=self.etag,
            last_modified=f"v{self.version}",
            range_advertised=True,
            revision_id=self.revision_id,
            revision_strength="strong",
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "resource_id": self.resource_id,
            "locator": safe_source_locator(self.url),
            "source_id": self.source_id,
            "version": self.version,
            "revision_id": self.revision_id,
            "etag": self.etag,
            "size": self.size,
            "content_type": self.content_type,
            "content_sha256": self.content_sha256,
        }


@dataclass(frozen=True)
class ObservedSlice:
    """One verified byte slice extracted from a coalesced HTTP-206 session."""

    index: int
    label: str
    start: int
    end: int
    total_length: int
    data: bytes
    content_sha256: str
    leaf_hash: str
    merkle_proof: tuple[tuple[str, str], ...]

    @property
    def length(self) -> int:
        return len(self.data)

    def to_receipt_entry(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "label": self.label,
            "start": self.start,
            "end": self.end,
            "length": self.length,
            "total_length": self.total_length,
            "content_sha256": self.content_sha256,
            "leaf_hash": self.leaf_hash,
            "merkle_proof": [[side, h] for side, h in self.merkle_proof],
        }


@dataclass(frozen=True)
class ObservationSessionReceipt:
    """Cryptographically sealed multi-range observation session receipt with Merkle root."""

    data: dict[str, Any]

    @property
    def receipt_digest(self) -> str:
        return str(self.data["receipt_digest"])

    @property
    def session_merkle_root(self) -> str:
        return str(self.data["session_merkle_root"])

    def verify(self) -> bool:
        return verify_observation_session_receipt(self.data)

    def to_dict(self) -> dict[str, Any]:
        return json.loads(canonical_json(self.data).decode("utf-8"))


def verify_observation_session_receipt(receipt: Mapping[str, Any] | ObservationSessionReceipt) -> bool:
    """Independently verify receipt canonical digest, every slice leaf hash, and every Merkle proof."""
    doc = receipt.data if isinstance(receipt, ObservationSessionReceipt) else receipt
    if not isinstance(doc, Mapping) or doc.get("schema") != SESSION_RECEIPT_SCHEMA:
        return False
    declared = doc.get("receipt_digest")
    if type(declared) is not str or not _HEX64_RE.fullmatch(declared):
        return False
    body = {k: v for k, v in doc.items() if k != "receipt_digest"}
    try:
        expected_digest = digest(SESSION_RECEIPT_SCHEMA, body)
    except (TypeError, ValueError):
        return False
    if declared != expected_digest:
        return False

    merkle_root = doc.get("session_merkle_root")
    if type(merkle_root) is not str or not _HEX64_RE.fullmatch(merkle_root):
        return False
    slices = doc.get("slices")
    if not isinstance(slices, list) or not slices:
        return False
    resource_id = doc.get("resource_id")
    etag = doc.get("etag")
    revision_id = doc.get("revision_id")
    total_bytes = doc.get("total_bytes")
    if (
        type(resource_id) is not str
        or type(etag) is not str
        or not etag
        or etag.startswith("W/")
        or type(revision_id) is not str
        or not _HEX64_RE.fullmatch(revision_id)
        or type(total_bytes) is not int
        or total_bytes < 1
    ):
        return False

    leaves: list[str] = []
    for item in slices:
        if not isinstance(item, Mapping):
            return False
        start = item.get("start")
        end = item.get("end")
        length = item.get("length")
        csha = item.get("content_sha256")
        leaf = item.get("leaf_hash")
        proof = item.get("merkle_proof")
        if (
            type(start) is not int
            or type(end) is not int
            or type(length) is not int
            or start < 0
            or end < start
            or end >= total_bytes
            or length != end - start + 1
            or type(csha) is not str
            or not _HEX64_RE.fullmatch(csha)
            or type(leaf) is not str
            or not _HEX64_RE.fullmatch(leaf)
            or not isinstance(proof, list)
        ):
            return False
        recomputed_leaf = slice_leaf_hash(
            resource_id=resource_id,
            start=start,
            end=end,
            total_length=total_bytes,
            content_sha256=csha,
            etag=etag,
            revision_id=revision_id,
        )
        if recomputed_leaf != leaf:
            return False
        if not verify_merkle_inclusion(leaf, proof, merkle_root):
            return False
        leaves.append(leaf)

    recomputed_root, _ = merkle_root_and_proofs(leaves)
    return recomputed_root == merkle_root


@dataclass(frozen=True)
class ObservationSessionResult:
    """Result of one multi-range coalesced pinned observation session."""

    metadata: BusResourceMetadata
    slices: tuple[ObservedSlice, ...]
    coalesced_spans: tuple[CoalescedSpan, ...]
    receipt: ObservationSessionReceipt
    filevisor_receipts: tuple[ObservationReceipt, ...]
    http_requests: int
    bytes_observed: int
    bytes_requested: int
    total_bytes: int
    used_multipart: bool

    @property
    def observation_ratio(self) -> float:
        return self.bytes_observed / max(1, self.total_bytes)

    @property
    def observation_ratio_ppm(self) -> int:
        """Mathematics: return round(10^6 * bytes_observed / total_bytes) as an integer."""
        return round(self.bytes_observed * 1_000_000 / max(1, self.total_bytes))


@dataclass(frozen=True)
class BusCASWriteReceipt:
    """Verified receipt returned by a concurrent CAS writeback on the Range-206 bus."""

    resource_id: str
    writer_id: str
    idempotency_key: str
    previous_revision: str
    previous_etag: str
    new_revision: str
    new_etag: str
    version: int
    size: int
    payload_sha256: str
    replayed: bool
    receipt_digest: str

    def verify(self) -> bool:
        body = {
            "schema": CAS_WRITE_RECEIPT_SCHEMA,
            "resource_id": self.resource_id,
            "writer_id": self.writer_id,
            "idempotency_key": self.idempotency_key,
            "previous_revision": self.previous_revision,
            "previous_etag": self.previous_etag,
            "new_revision": self.new_revision,
            "new_etag": self.new_etag,
            "version": self.version,
            "size": self.size,
            "payload_sha256": self.payload_sha256,
            "replayed": self.replayed,
        }
        return self.receipt_digest == digest(CAS_WRITE_RECEIPT_SCHEMA, body)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": CAS_WRITE_RECEIPT_SCHEMA,
            "resource_id": self.resource_id,
            "writer_id": self.writer_id,
            "idempotency_key": self.idempotency_key,
            "previous_revision": self.previous_revision,
            "previous_etag": self.previous_etag,
            "new_revision": self.new_revision,
            "new_etag": self.new_etag,
            "version": self.version,
            "size": self.size,
            "payload_sha256": self.payload_sha256,
            "replayed": self.replayed,
            "receipt_digest": self.receipt_digest,
        }


# ============================================================================
# Headless Loopback Multi-Resource HTTP-206 + Concurrent CAS Bus Server
# ============================================================================


@dataclass
class _BusResourceState:
    resource_id: str
    data: bytes
    content_type: str
    version: int
    revision_id: str
    etag: str
    content_sha256: str
    last_writer_id: str
    previous_revision: str | None = None
    previous_etag: str | None = None
    write_intents: dict[str, tuple[str, int, str]] = None  # type: ignore[assignment]
    committed_ops: dict[str, dict[str, Any]] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.write_intents is None:
            self.write_intents = {}
        if self.committed_ops is None:
            self.committed_ops = {}


class LoopbackRangeBusServer(ThreadingHTTPServer):
    """Hardened loopback-only HTTP-206 multi-range & concurrent CAS capability bus.

    Designed for multi-node concurrent capability execution on Windows and POSIX:
    - Large listen backlog (`request_queue_size = 128`) and `Connection: close`
      for deterministic Windows loopback concurrency without socket-backlog drops.
    - Strict `Range` (single or RFC 9110 `multipart/byteranges`) + strong `ETag`
      + `If-Match` / HTTP 412 atomic revision pinning (zero HTTP 200 fallback).
    - Concurrent CAS `PUT` writeback distinguishing:
      * HTTP 200: committed (or exact idempotent replay)
      * HTTP 409 (`concurrent_writer_conflict`): sibling writer raced from same base revision
      * HTTP 409 (`idempotency_replay_conflict`): idempotency key reused with different payload
      * HTTP 412 (`stale_revision`): stale ancestor revision or unmatched ETag
    - Optional FVJR `JournalWriter` recording every admitted event frame.
    """

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        journal: JournalWriter | None = None,
        max_object_bytes: int = 64 * 1024 * 1024,
        max_ranges_per_request: int = 64,
    ) -> None:
        try:
            if not ipaddress.ip_address(host).is_loopback:
                raise PolicyError("LoopbackRangeBusServer may bind only to a loopback IP")
        except ValueError as exc:
            raise PolicyError("LoopbackRangeBusServer host must be a loopback IP") from exc
        if type(max_object_bytes) is not int or max_object_bytes < 1:
            raise ValueError("max_object_bytes must be a positive integer")
        if type(max_ranges_per_request) is not int or not 1 <= max_ranges_per_request <= 256:
            raise ValueError("max_ranges_per_request must be in [1, 256]")

        self._lock = threading.RLock()
        self._resources: dict[str, _BusResourceState] = {}
        self._journal = journal
        self._logical_time = 0
        self.max_object_bytes = max_object_bytes
        self.max_ranges_per_request = max_ranges_per_request
        self._after_request_hook: Callable[[dict[str, Any], LoopbackRangeBusServer], None] | None = None
        self.request_log: list[dict[str, Any]] = []
        self._metrics: dict[str, int] = {
            "head_requests": 0,
            "get_206_requests": 0,
            "get_multipart_requests": 0,
            "get_412_stale_refusals": 0,
            "get_416_range_refusals": 0,
            "put_200_commits": 0,
            "put_200_replays": 0,
            "put_409_concurrent_conflicts": 0,
            "put_409_replay_conflicts": 0,
            "put_412_stale_refusals": 0,
            "total_bytes_served": 0,
            "total_bytes_written": 0,
        }
        self._thread: threading.Thread | None = None
        super().__init__((host, port), _RangeBusHandler)

    @property
    def base_url(self) -> str:
        host, port = self.server_address[:2]
        rendered = f"[{host}]" if ":" in host else host
        return f"http://{rendered}:{port}"

    def resource_url(self, resource_id: str) -> str:
        rid = _validate_resource_id(resource_id)
        return f"{self.base_url}/resources/{rid}"

    def _journal_event(self, event: Mapping[str, Any]) -> None:
        if self._journal is None:
            return
        self._logical_time += 1
        self._journal.append(self._logical_time, dict(event))

    def set_after_request_hook(
        self,
        hook: Callable[[dict[str, Any], LoopbackRangeBusServer], None] | None,
    ) -> None:
        with self._lock:
            self._after_request_hook = hook

    def register_resource(
        self,
        resource_id: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        writer_id: str = "genesis",
    ) -> BusResourceMetadata:
        rid = _validate_resource_id(resource_id)
        wid = _validate_writer_id(writer_id)
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("resource data must be bytes")
        raw = bytes(data)
        if len(raw) == 0 or len(raw) > self.max_object_bytes:
            raise PolicyError("resource size must be in [1, max_object_bytes]")
        with self._lock:
            rev_id, etag, content_sha = _make_revision_and_etag(rid, 1, raw)
            state = _BusResourceState(
                resource_id=rid,
                data=raw,
                content_type=content_type,
                version=1,
                revision_id=rev_id,
                etag=etag,
                content_sha256=content_sha,
                last_writer_id=wid,
            )
            self._resources[rid] = state
            self._journal_event(
                {
                    "kind": "bus.resource.registered",
                    "resource_id": rid,
                    "version": 1,
                    "revision_id": rev_id,
                    "etag": etag,
                    "size": len(raw),
                    "writer_id": wid,
                }
            )
            return self._metadata_locked(state)

    def mutate_resource(
        self,
        resource_id: str,
        new_data: bytes,
        *,
        writer_id: str = "server-mutator",
    ) -> BusResourceMetadata:
        """Atomically advance a hosted resource to a new strong revision/ETag."""
        rid = _validate_resource_id(resource_id)
        wid = _validate_writer_id(writer_id)
        raw = bytes(new_data)
        if len(raw) == 0 or len(raw) > self.max_object_bytes:
            raise PolicyError("resource size must be in [1, max_object_bytes]")
        with self._lock:
            prev = self._resources.get(rid)
            if prev is None:
                raise KeyError(f"unknown resource_id: {rid!r}")
            nxt_ver = prev.version + 1
            rev_id, etag, content_sha = _make_revision_and_etag(rid, nxt_ver, raw)
            prev.previous_revision = prev.revision_id
            prev.previous_etag = prev.etag
            prev.data = raw
            prev.version = nxt_ver
            prev.revision_id = rev_id
            prev.etag = etag
            prev.content_sha256 = content_sha
            prev.last_writer_id = wid
            self._journal_event(
                {
                    "kind": "bus.resource.mutated",
                    "resource_id": rid,
                    "version": nxt_ver,
                    "revision_id": rev_id,
                    "etag": etag,
                    "size": len(raw),
                    "writer_id": wid,
                }
            )
            return self._metadata_locked(prev)

    def get_metadata(self, resource_id: str) -> BusResourceMetadata:
        rid = _validate_resource_id(resource_id)
        with self._lock:
            state = self._resources.get(rid)
            if state is None:
                raise KeyError(f"unknown resource_id: {rid!r}")
            return self._metadata_locked(state)

    def metrics_snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._metrics)

    def _metadata_locked(self, state: _BusResourceState) -> BusResourceMetadata:
        url = self.resource_url(state.resource_id)
        return BusResourceMetadata(
            resource_id=state.resource_id,
            url=url,
            source_id=source_identity(url),
            version=state.version,
            revision_id=state.revision_id,
            etag=state.etag,
            size=len(state.data),
            content_type=state.content_type,
            content_sha256=state.content_sha256,
        )

    def start_background(self) -> LoopbackRangeBusServer:
        if self._thread is None:
            self._thread = threading.Thread(
                target=self.serve_forever,
                kwargs={"poll_interval": 0.01},
                daemon=True,
                name=f"filevisor-range-bus-{self.server_address[1]}",
            )
            self._thread.start()
        return self

    def stop(self) -> None:
        self.shutdown()
        self.server_close()
        if self._thread is not None:
            self._thread.join(timeout=3.0)
            self._thread = None

    def __enter__(self) -> Self:
        return self.start_background()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


class _RangeBusHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "FileVisorRangeBus/1.0"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def finish(self) -> None:
        try:
            super().finish()
        except OSError:
            pass

    @property
    def _bus(self) -> LoopbackRangeBusServer:
        return self.server  # type: ignore[return-value]

    def _record_and_hook(self, entry: dict[str, Any]) -> None:
        bus = self._bus
        with bus._lock:
            bus.request_log.append(entry)
            hook = bus._after_request_hook
        if hook is not None:
            hook(entry, bus)

    def _parse_resource_route(self) -> tuple[str | None, str | None]:
        path = urlsplit(self.path).path
        if path == "/v1/metrics":
            return "__metrics__", None
        if not path.startswith("/resources/"):
            return None, None
        rest = path[len("/resources/") :]
        parts = rest.split("/")
        if len(parts) == 1:
            return unquote(parts[0]), "resource"
        if len(parts) == 2 and parts[1] == "write-intent":
            return unquote(parts[0]), "write-intent"
        return None, None

    def _send_common(self) -> None:
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Encoding", "identity")
        self.send_header("Connection", "close")
        self.close_connection = True

    def _send_json(
        self,
        status: int,
        payload: Mapping[str, Any],
        *,
        head: bool = False,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None:
        body = canonical_json(dict(payload))
        self.send_response(status)
        self._send_common()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(0 if head else len(body)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def do_HEAD(self) -> None:
        rid, kind = self._parse_resource_route()
        if kind != "resource" or rid is None:
            self._send_json(404, {"error": "not_found"}, head=True)
            return
        try:
            rid = _validate_resource_id(rid)
        except PolicyError:
            self._send_json(400, {"error": "invalid_resource_id"}, head=True)
            return

        bus = self._bus
        with bus._lock:
            state = bus._resources.get(rid)
            if state is None:
                self._send_json(404, {"error": "resource_not_found"}, head=True)
                return
            bus._metrics["head_requests"] += 1
            headers = {
                "Content-Type": state.content_type,
                "Content-Length": str(len(state.data)),
                "Accept-Ranges": "bytes",
                "ETag": state.etag,
                "X-FileVisor-Revision": state.revision_id,
                "X-FileVisor-Version": str(state.version),
            }
            bus._journal_event(
                {
                    "kind": "bus.head",
                    "resource_id": rid,
                    "version": state.version,
                    "revision_id": state.revision_id,
                }
            )

        self.send_response(200)
        self._send_common()
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self._record_and_hook({"method": "HEAD", "resource_id": rid, "status": 200})

    def do_GET(self) -> None:
        rid, kind = self._parse_resource_route()
        if rid == "__metrics__":
            self._send_json(200, {"metrics": self._bus.metrics_snapshot()})
            return
        if kind != "resource" or rid is None:
            self._send_json(404, {"error": "not_found"})
            return
        try:
            rid = _validate_resource_id(rid)
        except PolicyError:
            self._send_json(400, {"error": "invalid_resource_id"})
            return

        range_header = self.headers.get("Range", "").strip()
        if not range_header.startswith("bytes="):
            with self._bus._lock:
                self._bus._metrics["get_416_range_refusals"] += 1
            self._send_json(
                416,
                {
                    "error": "explicit_byte_range_required",
                    "detail": "Full-object HTTP 200 fallback is disabled; supply Range: bytes=a-b",
                },
            )
            return

        raw_specs = [part.strip() for part in range_header[len("bytes=") :].split(",") if part.strip()]
        if not raw_specs or len(raw_specs) > self._bus.max_ranges_per_request:
            with self._bus._lock:
                self._bus._metrics["get_416_range_refusals"] += 1
            self._send_json(416, {"error": "invalid_range_count"})
            return

        parsed_ranges: list[tuple[int, int]] = []
        for token in raw_specs:
            m = _SINGLE_RANGE_SPEC_RE.fullmatch(token)
            if m is None:
                with self._bus._lock:
                    self._bus._metrics["get_416_range_refusals"] += 1
                self._send_json(416, {"error": "malformed_range_spec"})
                return
            start, end = int(m.group(1)), int(m.group(2))
            if end < start:
                with self._bus._lock:
                    self._bus._metrics["get_416_range_refusals"] += 1
                self._send_json(416, {"error": "inverted_range"})
                return
            parsed_ranges.append((start, end))

        if_match = self.headers.get("If-Match")
        bus = self._bus
        with bus._lock:
            state = bus._resources.get(rid)
            if state is None:
                self._send_json(404, {"error": "resource_not_found"})
                return
            if if_match is not None and if_match.strip() != state.etag:
                bus._metrics["get_412_stale_refusals"] += 1
                bus._journal_event(
                    {
                        "kind": "bus.get.refused_412",
                        "resource_id": rid,
                        "expected_etag": if_match.strip(),
                        "current_etag": state.etag,
                        "version": state.version,
                    }
                )
                payload = {
                    "error": "precondition_failed",
                    "conflict_kind": "stale_revision",
                    "expected_etag": if_match.strip(),
                    "current_etag": state.etag,
                    "current_revision": state.revision_id,
                    "current_version": state.version,
                }
                self._send_json(
                    412,
                    payload,
                    extra_headers={
                        "ETag": state.etag,
                        "X-FileVisor-Revision": state.revision_id,
                        "X-FileVisor-Version": str(state.version),
                    },
                )
                self._record_and_hook({"method": "GET", "resource_id": rid, "status": 412})
                return

            total = len(state.data)
            slices: list[tuple[int, int, bytes]] = []
            for start, end in parsed_ranges:
                if start >= total:
                    bus._metrics["get_416_range_refusals"] += 1
                    self._send_json(
                        416,
                        {"error": "range_not_satisfiable", "total_length": total},
                        extra_headers={"Content-Range": f"bytes */{total}"},
                    )
                    return
                actual_end = min(end, total - 1)
                slices.append((start, actual_end, state.data[start : actual_end + 1]))

            etag = state.etag
            rev_id = state.revision_id
            version = state.version
            ctype = state.content_type
            served_bytes = sum(len(chunk) for _, _, chunk in slices)
            bus._metrics["get_206_requests"] += 1
            bus._metrics["total_bytes_served"] += served_bytes
            if len(slices) > 1:
                bus._metrics["get_multipart_requests"] += 1
            bus._journal_event(
                {
                    "kind": "bus.get.206",
                    "resource_id": rid,
                    "version": version,
                    "revision_id": rev_id,
                    "range_count": len(slices),
                    "bytes_served": served_bytes,
                }
            )

        if len(slices) == 1:
            start, end, chunk = slices[0]
            scope = "complete-object" if (start == 0 and end == total - 1) else "verified-range"
            self.send_response(206)
            self._send_common()
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(chunk)))
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", etag)
            self.send_header("X-FileVisor-Revision", rev_id)
            self.send_header("X-FileVisor-Version", str(version))
            self.send_header("X-FileVisor-Scope", scope)
            self.end_headers()
            self.wfile.write(chunk)
        else:
            boundary = f"fv-range-{secrets.token_hex(12)}"
            parts: list[bytes] = []
            for start, end, chunk in slices:
                header_block = (
                    f"--{boundary}\r\n"
                    f"Content-Type: {ctype}\r\n"
                    f"Content-Range: bytes {start}-{end}/{total}\r\n"
                    f"Content-Length: {len(chunk)}\r\n"
                    f"\r\n"
                ).encode("ascii")
                parts.append(header_block)
                parts.append(chunk)
                parts.append(b"\r\n")
            parts.append(f"--{boundary}--\r\n".encode("ascii"))
            body = b"".join(parts)

            self.send_response(206)
            self._send_common()
            self.send_header("Content-Type", f"multipart/byteranges; boundary={boundary}")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", etag)
            self.send_header("X-FileVisor-Revision", rev_id)
            self.send_header("X-FileVisor-Version", str(version))
            self.send_header("X-FileVisor-Scope", "verified-multi-range")
            self.end_headers()
            self.wfile.write(body)

        self._record_and_hook(
            {
                "method": "GET",
                "resource_id": rid,
                "status": 206,
                "range_count": len(slices),
                "bytes_served": served_bytes,
                "etag": etag,
                "version": version,
            }
        )

    def do_POST(self) -> None:
        rid, kind = self._parse_resource_route()
        if kind != "write-intent" or rid is None:
            self._send_json(404, {"error": "not_found"})
            return
        try:
            rid = _validate_resource_id(rid)
        except PolicyError:
            self._send_json(400, {"error": "invalid_resource_id"})
            return
        try:
            clen = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json(411, {"error": "content_length_required"})
            return
        if clen < 2 or clen > 8192:
            self._send_json(400, {"error": "invalid_body_length"})
            return
        try:
            req = json.loads(self.rfile.read(clen).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            self._send_json(400, {"error": "invalid_json"})
            return
        if not isinstance(req, dict):
            self._send_json(400, {"error": "invalid_json_object"})
            return
        try:
            writer_id = _validate_writer_id(str(req.get("writer_id", "")))
        except PolicyError:
            self._send_json(400, {"error": "invalid_writer_id"})
            return
        expected_rev = req.get("expected_revision")
        if type(expected_rev) is not str or not _HEX64_RE.fullmatch(expected_rev):
            self._send_json(400, {"error": "invalid_expected_revision"})
            return

        bus = self._bus
        with bus._lock:
            state = bus._resources.get(rid)
            if state is None:
                self._send_json(404, {"error": "resource_not_found"})
                return
            if state.revision_id != expected_rev:
                self._send_json(
                    412,
                    {
                        "error": "stale_write_intent_base",
                        "conflict_kind": "stale_revision",
                        "expected_revision": expected_rev,
                        "current_revision": state.revision_id,
                        "current_etag": state.etag,
                        "current_version": state.version,
                    },
                )
                return
            intent_id = secrets.token_hex(16)
            state.write_intents[writer_id] = (state.revision_id, state.version, intent_id)
            bus._journal_event(
                {
                    "kind": "bus.write_intent.registered",
                    "resource_id": rid,
                    "writer_id": writer_id,
                    "base_version": state.version,
                    "base_revision": state.revision_id,
                }
            )
            self._send_json(
                200,
                {
                    "intent_id": intent_id,
                    "resource_id": rid,
                    "writer_id": writer_id,
                    "base_revision": state.revision_id,
                    "base_etag": state.etag,
                    "base_version": state.version,
                },
            )

    def do_PUT(self) -> None:
        rid, kind = self._parse_resource_route()
        if kind != "resource" or rid is None:
            self._send_json(404, {"error": "not_found"})
            return
        try:
            rid = _validate_resource_id(rid)
        except PolicyError:
            self._send_json(400, {"error": "invalid_resource_id"})
            return

        try:
            clen = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._send_json(411, {"error": "content_length_required"})
            return
        if clen < 1 or clen > self._bus.max_object_bytes:
            self._send_json(413, {"error": "payload_out_of_bounds"})
            return

        if_match = (self.headers.get("If-Match") or "").strip()
        expected_rev = (self.headers.get("X-FileVisor-Expected-Revision") or "").strip()
        writer_id = (self.headers.get("X-FileVisor-Writer-Id") or "").strip()
        idem_key = (self.headers.get("X-FileVisor-Idempotency-Key") or "").strip()
        if not if_match or not _HEX64_RE.fullmatch(expected_rev) or not _HEX64_RE.fullmatch(idem_key):
            self._send_json(400, {"error": "missing_or_invalid_cas_headers"})
            return
        try:
            writer_id = _validate_writer_id(writer_id)
        except PolicyError:
            self._send_json(400, {"error": "invalid_writer_id"})
            return

        payload = self.rfile.read(clen)
        if len(payload) != clen:
            self._send_json(400, {"error": "truncated_put_body"})
            return
        payload_sha = hashlib.sha256(payload).hexdigest()

        bus = self._bus
        with bus._lock:
            state = bus._resources.get(rid)
            if state is None:
                self._send_json(404, {"error": "resource_not_found"})
                return

            existing_op = state.committed_ops.get(idem_key)
            if existing_op is not None:
                if (
                    existing_op["expected_revision"] == expected_rev
                    and existing_op["payload_sha256"] == payload_sha
                    and existing_op["writer_id"] == writer_id
                ):
                    bus._metrics["put_200_replays"] += 1
                    replay_body = dict(existing_op["receipt_base"])
                    replay_body["replayed"] = True
                    replay_body["receipt_digest"] = digest(CAS_WRITE_RECEIPT_SCHEMA, replay_body)
                    self._send_json(
                        200,
                        replay_body,
                        extra_headers={
                            "ETag": replay_body["new_etag"],
                            "X-FileVisor-Revision": replay_body["new_revision"],
                            "X-FileVisor-Version": str(replay_body["version"]),
                        },
                    )
                    return
                bus._metrics["put_409_replay_conflicts"] += 1
                bus._journal_event(
                    {
                        "kind": "bus.put.replay_conflict_409",
                        "resource_id": rid,
                        "writer_id": writer_id,
                        "idempotency_key": idem_key,
                    }
                )
                self._send_json(
                    409,
                    {
                        "error": "idempotency_key_reused_with_different_payload",
                        "conflict_kind": "idempotency_replay_conflict",
                        "idempotency_key": idem_key,
                        "current_revision": state.revision_id,
                        "current_etag": state.etag,
                        "current_version": state.version,
                    },
                )
                return

            if expected_rev == state.revision_id and if_match == state.etag:
                prev_rev = state.revision_id
                prev_etag = state.etag
                nxt_ver = state.version + 1
                new_rev, new_etag, _ = _make_revision_and_etag(rid, nxt_ver, payload)
                state.previous_revision = prev_rev
                state.previous_etag = prev_etag
                state.data = payload
                state.version = nxt_ver
                state.revision_id = new_rev
                state.etag = new_etag
                state.content_sha256 = payload_sha
                state.last_writer_id = writer_id
                state.write_intents.pop(writer_id, None)

                receipt_base = {
                    "schema": CAS_WRITE_RECEIPT_SCHEMA,
                    "resource_id": rid,
                    "writer_id": writer_id,
                    "idempotency_key": idem_key,
                    "previous_revision": prev_rev,
                    "previous_etag": prev_etag,
                    "new_revision": new_rev,
                    "new_etag": new_etag,
                    "version": nxt_ver,
                    "size": len(payload),
                    "payload_sha256": payload_sha,
                    "replayed": False,
                }
                receipt_out = dict(receipt_base)
                receipt_out["receipt_digest"] = digest(CAS_WRITE_RECEIPT_SCHEMA, receipt_base)
                state.committed_ops[idem_key] = {
                    "expected_revision": expected_rev,
                    "payload_sha256": payload_sha,
                    "writer_id": writer_id,
                    "receipt_base": receipt_base,
                }
                bus._metrics["put_200_commits"] += 1
                bus._metrics["total_bytes_written"] += len(payload)
                bus._journal_event(
                    {
                        "kind": "bus.put.committed",
                        "resource_id": rid,
                        "writer_id": writer_id,
                        "version": nxt_ver,
                        "previous_revision": prev_rev,
                        "new_revision": new_rev,
                        "payload_sha256": payload_sha,
                    }
                )
                self._send_json(
                    200,
                    receipt_out,
                    extra_headers={
                        "ETag": new_etag,
                        "X-FileVisor-Revision": new_rev,
                        "X-FileVisor-Version": str(nxt_ver),
                    },
                )
                self._record_and_hook(
                    {
                        "method": "PUT",
                        "resource_id": rid,
                        "status": 200,
                        "writer_id": writer_id,
                        "version": nxt_ver,
                    }
                )
                return

            # Distinguish concurrent sibling writers (HTTP 409) vs stale ancestor revision (HTTP 412).
            intent = state.write_intents.pop(writer_id, None)
            had_matching_intent = intent is not None and intent[0] == expected_rev
            immediate_sibling_race = (
                state.previous_revision is not None
                and (expected_rev == state.previous_revision or if_match == state.previous_etag)
                and writer_id != state.last_writer_id
            )
            if immediate_sibling_race or (had_matching_intent and writer_id != state.last_writer_id):
                bus._metrics["put_409_concurrent_conflicts"] += 1
                base_ver = intent[1] if intent is not None else max(1, state.version - 1)
                bus._journal_event(
                    {
                        "kind": "bus.put.conflict_409",
                        "resource_id": rid,
                        "conflict_kind": "concurrent_writer_conflict",
                        "winning_writer_id": state.last_writer_id,
                        "conflicting_writer_id": writer_id,
                        "base_version": base_ver,
                        "current_version": state.version,
                    }
                )
                self._send_json(
                    409,
                    {
                        "error": "concurrent_writer_conflict",
                        "conflict_kind": "concurrent_writer_conflict",
                        "expected_revision": expected_rev,
                        "expected_etag": if_match,
                        "current_revision": state.revision_id,
                        "current_etag": state.etag,
                        "winning_writer_id": state.last_writer_id,
                        "conflicting_writer_id": writer_id,
                        "base_version": base_ver,
                        "current_version": state.version,
                    },
                    extra_headers={
                        "ETag": state.etag,
                        "X-FileVisor-Revision": state.revision_id,
                        "X-FileVisor-Version": str(state.version),
                    },
                )
                self._record_and_hook(
                    {"method": "PUT", "resource_id": rid, "status": 409, "writer_id": writer_id}
                )
                return

            bus._metrics["put_412_stale_refusals"] += 1
            bus._journal_event(
                {
                    "kind": "bus.put.refused_412",
                    "resource_id": rid,
                    "conflict_kind": "stale_revision",
                    "writer_id": writer_id,
                    "expected_revision": expected_rev,
                    "current_revision": state.revision_id,
                }
            )
            self._send_json(
                412,
                {
                    "error": "stale_revision_precondition_failed",
                    "conflict_kind": "stale_revision",
                    "expected_revision": expected_rev,
                    "expected_etag": if_match,
                    "current_revision": state.revision_id,
                    "current_etag": state.etag,
                    "winning_writer_id": state.last_writer_id,
                    "conflicting_writer_id": writer_id,
                    "current_version": state.version,
                },
                extra_headers={
                    "ETag": state.etag,
                    "X-FileVisor-Revision": state.revision_id,
                    "X-FileVisor-Version": str(state.version),
                },
            )
            self._record_and_hook(
                {"method": "PUT", "resource_id": rid, "status": 412, "writer_id": writer_id}
            )


# ============================================================================
# Hardened Loopback Range-206 & Concurrent CAS Client
# ============================================================================


def _is_transient_loopback_error(exc: BaseException) -> bool:
    if isinstance(
        exc,
        (
            ConnectionResetError,
            ConnectionAbortedError,
            BrokenPipeError,
            TimeoutError,
            http.client.RemoteDisconnected,
            http.client.BadStatusLine,
        ),
    ):
        return True
    winerr = getattr(exc, "winerror", None)
    return winerr in _WINDOWS_TRANSIENT_ERRNOS


def _parse_multipart_byteranges(
    body: bytes,
    content_type: str,
    expected_spans: Sequence[CoalescedSpan],
    expected_total: int,
) -> list[tuple[int, int, bytes]]:
    m = _BOUNDARY_RE.search(content_type)
    if m is None:
        raise ProtocolError(f"multipart/byteranges missing boundary in {content_type!r}")
    boundary = m.group(1).encode("ascii")
    delimiter = b"--" + boundary
    cursor = 0
    results: list[tuple[int, int, bytes]] = []

    while True:
        idx = body.find(delimiter, cursor)
        if idx == -1:
            raise ProtocolError("truncated multipart/byteranges response")
        cursor = idx + len(delimiter)
        if body[cursor : cursor + 2] == b"--":
            break
        if body[cursor : cursor + 2] != b"\r\n":
            raise ProtocolError("malformed multipart/byteranges delimiter")
        cursor += 2
        hdr_end = body.find(b"\r\n\r\n", cursor)
        if hdr_end == -1:
            raise ProtocolError("unterminated multipart/byteranges part headers")
        header_lines = body[cursor:hdr_end].decode("ascii", errors="strict").split("\r\n")
        part_headers: dict[str, str] = {}
        for line in header_lines:
            if ":" not in line:
                raise ProtocolError("malformed multipart part header")
            k, v = line.split(":", 1)
            part_headers[k.strip().lower()] = v.strip()
        cursor = hdr_end + 4

        cr = part_headers.get("content-range", "")
        crm = _CONTENT_RANGE_RE.fullmatch(cr)
        if crm is None:
            raise ProtocolError(f"invalid part Content-Range: {cr!r}")
        p_start, p_end, p_total = int(crm.group(1)), int(crm.group(2)), int(crm.group(3))
        if p_total != expected_total or p_end < p_start or p_end >= p_total:
            raise ProtocolError("multipart part Content-Range coordinates inconsistent")
        part_len = p_end - p_start + 1
        cl = part_headers.get("content-length")
        if cl is not None and (not cl.isdigit() or int(cl) != part_len):
            raise ProtocolError("multipart part Content-Length mismatch")
        if cursor + part_len > len(body):
            raise ProtocolError("truncated multipart part body")
        chunk = body[cursor : cursor + part_len]
        cursor += part_len
        if body[cursor : cursor + 2] == b"\r\n":
            cursor += 2
        results.append((p_start, p_end, chunk))

    if len(results) != len(expected_spans):
        raise ProtocolError(
            f"multipart/byteranges returned {len(results)} parts, expected {len(expected_spans)}"
        )
    for (p_start, p_end, chunk), span in zip(results, expected_spans):
        if p_start != span.start or p_end != span.end or len(chunk) != span.length:
            raise ProtocolError("multipart part bounds do not match requested coalesced span")
    return results


class LoopbackRangeBusClient:
    """Thread-safe loopback HTTP-206 multi-range observation & concurrent CAS client."""

    def __init__(
        self,
        base_url: str,
        *,
        budget: ResourceBudget | None = None,
        max_retries: int = 4,
    ) -> None:
        parsed = urlsplit(base_url)
        if parsed.scheme != "http" or not parsed.hostname or parsed.port is None:
            raise PolicyError("LoopbackRangeBusClient requires an explicit http://<loopback>:<port> URL")
        host = parsed.hostname
        if host.lower() != "localhost":
            try:
                if not ipaddress.ip_address(host).is_loopback:
                    raise PolicyError("LoopbackRangeBusClient accepts loopback hosts only")
            except ValueError as exc:
                raise PolicyError("LoopbackRangeBusClient accepts loopback hosts only") from exc
        self.base_url = base_url.rstrip("/")
        self._host = host
        self._port = int(parsed.port)
        self.budget = budget or ResourceBudget(
            max_bytes=4 * 1024 * 1024,
            max_total_bytes=32 * 1024 * 1024,
            max_requests=256,
            max_memory_bytes=8 * 1024 * 1024,
            timeout_seconds=15.0,
        )
        if type(max_retries) is not int or not 1 <= max_retries <= 8:
            raise ValueError("max_retries must be in [1, 8]")
        self.max_retries = max_retries
        self.retry_count = 0

    def _exchange(
        self,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
        max_response_bytes: int = 8 * 1024 * 1024,
    ) -> tuple[int, dict[str, str], bytes]:
        req_headers = {
            "User-Agent": "FileVisorRangeBusClient/1.0",
            "Accept": "*/*",
            "Accept-Encoding": "identity",
            "Connection": "close",
            **dict(headers or {}),
        }
        if body is not None:
            req_headers["Content-Length"] = str(len(body))
        delay = 0.005
        for attempt in range(1, self.max_retries + 1):
            conn = http.client.HTTPConnection(
                self._host,
                self._port,
                timeout=float(self.budget.timeout_seconds),
            )
            try:
                conn.request(method, path, body=body, headers=req_headers)
                resp = conn.getresponse()
                raw = b"" if method == "HEAD" else resp.read(max_response_bytes + 1)
                if len(raw) > max_response_bytes:
                    raise PolicyError("bus response exceeded max_response_bytes budget")
                out_headers = {k.lower(): v.strip() for k, v in resp.getheaders()}
                return int(resp.status), out_headers, raw
            except Exception as exc:
                if attempt < self.max_retries and _is_transient_loopback_error(exc):
                    self.retry_count += 1
                    time.sleep(delay)
                    delay = min(0.05, delay * 2.0)
                    continue
                if isinstance(exc, (PolicyError, ProtocolError)):
                    raise
                raise ProtocolError(f"loopback bus request failed: {type(exc).__name__}: {exc}") from exc
            finally:
                conn.close()
        raise ProtocolError("loopback bus retry budget exhausted")

    def head(self, resource_id: str) -> BusResourceMetadata:
        rid = _validate_resource_id(resource_id)
        status, headers, _ = self._exchange("HEAD", f"/resources/{rid}", max_response_bytes=0)
        if status != 200:
            raise ProtocolError(f"HEAD /resources/{rid} returned HTTP {status}")
        if headers.get("content-encoding", "identity").lower() != "identity":
            raise ProtocolError("non-identity Content-Encoding refused")
        etag = headers.get("etag")
        rev_id = headers.get("x-filevisor-revision")
        raw_ver = headers.get("x-filevisor-version")
        raw_len = headers.get("content-length")
        if (
            not etag
            or etag.startswith("W/")
            or not rev_id
            or not _HEX64_RE.fullmatch(rev_id)
            or not raw_ver
            or not raw_ver.isdigit()
            or not raw_len
            or not raw_len.isdigit()
        ):
            raise ProtocolError("HEAD response lacked strong ETag or FileVisor revision metadata")
        url = f"{self.base_url}/resources/{rid}"
        return BusResourceMetadata(
            resource_id=rid,
            url=url,
            source_id=source_identity(url),
            version=int(raw_ver),
            revision_id=rev_id,
            etag=etag,
            size=int(raw_len),
            content_type=headers.get("content-type", "application/octet-stream"),
        )

    def acquire_write_intent(
        self,
        resource_id: str,
        *,
        expected_revision: str,
        writer_id: str,
    ) -> dict[str, Any]:
        rid = _validate_resource_id(resource_id)
        wid = _validate_writer_id(writer_id)
        payload = canonical_json({"writer_id": wid, "expected_revision": expected_revision})
        status, _, raw = self._exchange(
            "POST",
            f"/resources/{rid}/write-intent",
            headers={"Content-Type": "application/json"},
            body=payload,
            max_response_bytes=65_536,
        )
        doc = json.loads(raw.decode("utf-8")) if raw else {}
        if status == 412:
            raise StaleRevisionConflictError(
                "write intent base revision is stale",
                expected_revision=expected_revision,
                current_revision=doc.get("current_revision"),
                current_version=doc.get("current_version"),
            )
        if status != 200:
            raise ProtocolError(f"POST write-intent failed with HTTP {status}: {doc}")
        return doc

    def observe_session(
        self,
        resource_id: str,
        ranges: Sequence[ByteRangeSpec | tuple[int, int]],
        *,
        coalesce_gap: int = 0,
        use_multipart: bool = False,
        expected_etag: str | None = None,
        expected_revision: str | None = None,
        session_id: str | None = None,
    ) -> ObservationSessionResult:
        """Execute a coalesced, strong-ETag pinned multi-range observation session with Merkle receipt."""
        rid = _validate_resource_id(resource_id)
        specs: list[ByteRangeSpec] = []
        for idx, item in enumerate(ranges):
            if isinstance(item, ByteRangeSpec):
                specs.append(item)
            elif isinstance(item, tuple) and len(item) == 2:
                specs.append(ByteRangeSpec(int(item[0]), int(item[1]), label=f"slice-{idx}"))
            else:
                raise TypeError("ranges must contain ByteRangeSpec or (start, length) tuples")

        http_requests = 0
        meta = self.head(rid)
        http_requests += 1

        if expected_etag is not None and meta.etag != expected_etag:
            raise StaleRevisionConflictError(
                f"pinned ETag {expected_etag!r} differs from live ETag {meta.etag!r}",
                expected_revision=expected_revision,
                current_revision=meta.revision_id,
                current_version=meta.version,
            )
        if expected_revision is not None and meta.revision_id != expected_revision:
            raise StaleRevisionConflictError(
                f"pinned revision {expected_revision} differs from live revision {meta.revision_id}",
                expected_revision=expected_revision,
                current_revision=meta.revision_id,
                current_version=meta.version,
            )

        spans = coalesce_byte_ranges(
            specs,
            max_gap=coalesce_gap,
            max_range_bytes=self.budget.max_bytes,
            total_bytes=meta.size,
        )
        planned_bytes = sum(span.length for span in spans)
        if planned_bytes > self.budget.max_total_bytes:
            raise PolicyError(
                f"planned coalesced session bytes {planned_bytes} exceed max_total_bytes {self.budget.max_total_bytes}"
            )

        span_bytes: list[bytes] = []
        fv_receipts: list[ObservationReceipt] = []
        bytes_observed = 0

        if use_multipart and len(spans) > 1:
            if http_requests >= self.budget.max_requests:
                raise PolicyError("request budget exhausted")
            range_hdr = "bytes=" + ",".join(f"{s.start}-{s.end}" for s in spans)
            status, headers, body = self._exchange(
                "GET",
                f"/resources/{rid}",
                headers={"Range": range_hdr, "If-Match": meta.etag},
                max_response_bytes=planned_bytes + len(spans) * 512 + 4096,
            )
            http_requests += 1
            if status == 412:
                err = json.loads(body.decode("utf-8")) if body else {}
                raise StaleRevisionConflictError(
                    "HTTP 412 Precondition Failed: resource mutated during multi-range session",
                    expected_revision=meta.revision_id,
                    current_revision=err.get("current_revision"),
                    current_version=err.get("current_version"),
                )
            if status == 416:
                raise RangeNotSatisfiable("server rejected multi-range request with HTTP 416")
            if status == 200:
                raise RangeNotSupported("server returned HTTP 200; full-object fallback is disabled")
            if status != 206:
                raise ProtocolError(f"expected HTTP 206, got HTTP {status}")
            if headers.get("etag") != meta.etag or headers.get("x-filevisor-revision") != meta.revision_id:
                raise StaleRevisionConflictError(
                    "response ETag/revision drifted from pinned session revision",
                    expected_revision=meta.revision_id,
                    current_revision=headers.get("x-filevisor-revision"),
                )
            parts = _parse_multipart_byteranges(
                body,
                headers.get("content-type", ""),
                spans,
                meta.size,
            )
            for (p_start, p_end, chunk), _span in zip(parts, spans):
                span_bytes.append(chunk)
                bytes_observed += len(chunk)
                fv_receipts.append(
                    ObservationReceipt.create(
                        source_id=meta.source_id,
                        revision_id=meta.revision_id,
                        locator={"resource_id": rid, "start": p_start, "end": p_end, "total_length": meta.size},
                        result_digest=hashlib.sha256(chunk).hexdigest(),
                        epistemic_status="exact",
                        evidence_scope="complete-object" if (p_start == 0 and p_end == meta.size - 1) else "verified-range",
                        revision_strength="strong",
                        resources={
                            "bytes_read": len(chunk),
                            "bytes_transferred": bytes_observed,
                            "requests": http_requests,
                            "memory_peak_estimate": len(chunk),
                        },
                    )
                )
        else:
            for span in spans:
                if http_requests >= self.budget.max_requests:
                    raise PolicyError("request budget exhausted")
                status, headers, body = self._exchange(
                    "GET",
                    f"/resources/{rid}",
                    headers={
                        "Range": f"bytes={span.start}-{span.end}",
                        "If-Match": meta.etag,
                    },
                    max_response_bytes=span.length + 4096,
                )
                http_requests += 1
                if status == 412:
                    err = json.loads(body.decode("utf-8")) if body else {}
                    raise StaleRevisionConflictError(
                        "HTTP 412 Precondition Failed: resource mutated mid-session",
                        expected_revision=meta.revision_id,
                        current_revision=err.get("current_revision"),
                        current_version=err.get("current_version"),
                    )
                if status == 416:
                    raise RangeNotSatisfiable("server rejected range with HTTP 416")
                if status == 200:
                    raise RangeNotSupported("server returned HTTP 200; full-object fallback is disabled")
                if status != 206:
                    raise ProtocolError(f"expected HTTP 206, got HTTP {status}")
                if headers.get("content-encoding", "identity").lower() != "identity":
                    raise ProtocolError("non-identity Content-Encoding refused")
                cr = headers.get("content-range", "")
                crm = _CONTENT_RANGE_RE.fullmatch(cr)
                if crm is None:
                    raise ProtocolError(f"missing or malformed Content-Range: {cr!r}")
                a_start, a_end, a_total = int(crm.group(1)), int(crm.group(2)), int(crm.group(3))
                if a_start != span.start or a_end != span.end or a_total != meta.size or len(body) != span.length:
                    raise ProtocolError("HTTP 206 Content-Range or body length mismatch")
                if headers.get("etag") != meta.etag or headers.get("x-filevisor-revision") != meta.revision_id:
                    raise StaleRevisionConflictError(
                        "HTTP 206 ETag/revision drifted from pinned session revision",
                        expected_revision=meta.revision_id,
                        current_revision=headers.get("x-filevisor-revision"),
                    )
                span_bytes.append(body)
                bytes_observed += len(body)
                fv_receipts.append(
                    ObservationReceipt.create(
                        source_id=meta.source_id,
                        revision_id=meta.revision_id,
                        locator={"resource_id": rid, "start": a_start, "end": a_end, "total_length": a_total},
                        result_digest=hashlib.sha256(body).hexdigest(),
                        epistemic_status="exact",
                        evidence_scope="complete-object" if (a_start == 0 and a_end == a_total - 1) else "verified-range",
                        revision_strength="strong",
                        resources={
                            "bytes_read": len(body),
                            "bytes_transferred": bytes_observed,
                            "requests": http_requests,
                            "memory_peak_estimate": len(body),
                        },
                    )
                )

        # Extract exact requested slices in caller order and construct Merkle tree + inclusion proofs.
        extracted: dict[int, tuple[ByteRangeSpec, bytes, str, str]] = {}
        for span, raw_span in zip(spans, span_bytes):
            for member_idx in span.member_indices:
                spec = specs[member_idx]
                rel = spec.start - span.start
                chunk = raw_span[rel : rel + spec.length]
                csha = hashlib.sha256(chunk).hexdigest()
                leaf = slice_leaf_hash(
                    resource_id=rid,
                    start=spec.start,
                    end=spec.end,
                    total_length=meta.size,
                    content_sha256=csha,
                    etag=meta.etag,
                    revision_id=meta.revision_id,
                )
                extracted[member_idx] = (spec, chunk, csha, leaf)

        ordered_leaves = [extracted[i][3] for i in range(len(specs))]
        merkle_root, proofs = merkle_root_and_proofs(ordered_leaves)

        observed_slices: list[ObservedSlice] = []
        for idx in range(len(specs)):
            spec, chunk, csha, leaf = extracted[idx]
            observed_slices.append(
                ObservedSlice(
                    index=idx,
                    label=spec.label or f"slice-{idx}",
                    start=spec.start,
                    end=spec.end,
                    total_length=meta.size,
                    data=chunk,
                    content_sha256=csha,
                    leaf_hash=leaf,
                    merkle_proof=proofs[idx],
                )
            )

        sid = session_id or f"fv-sess-{secrets.token_hex(8)}"
        bytes_requested = sum(s.length for s in specs)
        receipt_body: dict[str, Any] = {
            "schema": SESSION_RECEIPT_SCHEMA,
            "session_id": sid,
            "resource_id": rid,
            "locator": safe_source_locator(meta.url),
            "source_id": meta.source_id,
            "version": meta.version,
            "revision_id": meta.revision_id,
            "etag": meta.etag,
            "total_bytes": meta.size,
            "requested_range_count": len(specs),
            "coalesced_span_count": len(spans),
            "used_multipart": bool(use_multipart and len(spans) > 1),
            "http_requests": http_requests,
            "bytes_requested": bytes_requested,
            "bytes_observed": bytes_observed,
            "observation_ratio": round(bytes_observed / max(1, meta.size), 8),
            "session_merkle_root": merkle_root,
            "slices": [sl.to_receipt_entry() for sl in observed_slices],
        }
        receipt_body["receipt_digest"] = digest(SESSION_RECEIPT_SCHEMA, receipt_body)
        session_receipt = ObservationSessionReceipt(receipt_body)
        return ObservationSessionResult(
            metadata=meta,
            slices=tuple(observed_slices),
            coalesced_spans=spans,
            receipt=session_receipt,
            filevisor_receipts=tuple(fv_receipts),
            http_requests=http_requests,
            bytes_observed=bytes_observed,
            bytes_requested=bytes_requested,
            total_bytes=meta.size,
            used_multipart=bool(use_multipart and len(spans) > 1),
        )

    def cas_write(
        self,
        resource_id: str,
        payload: bytes,
        *,
        expected_revision: str,
        expected_etag: str,
        writer_id: str,
        idempotency_key: str | None = None,
    ) -> BusCASWriteReceipt:
        """Perform an atomic revision-pinned CAS writeback with 409-vs-412 conflict classification."""
        rid = _validate_resource_id(resource_id)
        wid = _validate_writer_id(writer_id)
        if not isinstance(payload, bytes) or not payload:
            raise PolicyError("CAS write payload must be non-empty bytes")
        if len(payload) > self.budget.max_bytes or len(payload) > self.budget.max_memory_bytes:
            raise PolicyError("CAS write payload exceeds budget")
        idem = idempotency_key or hashlib.sha256(
            canonical_json(
                {
                    "resource_id": rid,
                    "writer_id": wid,
                    "expected_revision": expected_revision,
                    "payload_sha256": hashlib.sha256(payload).hexdigest(),
                    "nonce": secrets.token_hex(8),
                }
            )
        ).hexdigest()

        status, _, raw = self._exchange(
            "PUT",
            f"/resources/{rid}",
            headers={
                "Content-Type": "application/octet-stream",
                "If-Match": expected_etag,
                "X-FileVisor-Expected-Revision": expected_revision,
                "X-FileVisor-Writer-Id": wid,
                "X-FileVisor-Idempotency-Key": idem,
            },
            body=payload,
            max_response_bytes=65_536,
        )
        doc = json.loads(raw.decode("utf-8")) if raw else {}
        if status == 409:
            kind = doc.get("conflict_kind")
            if kind == "idempotency_replay_conflict":
                raise WriteReplayError(
                    f"idempotency key {idem} reused for a different CAS write on {rid!r}"
                )
            raise ConcurrentWriterConflictError(
                f"concurrent writer conflict on {rid!r}: {doc.get('winning_writer_id')!r} "
                f"committed v{doc.get('current_version')} from same base while {wid!r} raced",
                expected_revision=expected_revision,
                current_revision=doc.get("current_revision"),
                winning_writer_id=doc.get("winning_writer_id"),
                conflicting_writer_id=wid,
                base_version=doc.get("base_version"),
                current_version=doc.get("current_version"),
            )
        if status == 412:
            raise StaleRevisionConflictError(
                f"stale revision precondition failed on {rid!r} (expected {expected_revision[:12]}, "
                f"live v{doc.get('current_version')})",
                expected_revision=expected_revision,
                current_revision=doc.get("current_revision"),
                winning_writer_id=doc.get("winning_writer_id"),
                conflicting_writer_id=wid,
                current_version=doc.get("current_version"),
            )
        if status != 200:
            raise ProtocolError(f"CAS PUT /resources/{rid} failed with HTTP {status}: {doc}")

        receipt = BusCASWriteReceipt(
            resource_id=doc["resource_id"],
            writer_id=doc["writer_id"],
            idempotency_key=doc["idempotency_key"],
            previous_revision=doc["previous_revision"],
            previous_etag=doc["previous_etag"],
            new_revision=doc["new_revision"],
            new_etag=doc["new_etag"],
            version=int(doc["version"]),
            size=int(doc["size"]),
            payload_sha256=doc["payload_sha256"],
            replayed=bool(doc["replayed"]),
            receipt_digest=doc["receipt_digest"],
        )
        if not receipt.verify():
            raise ProtocolError("CAS write receipt failed cryptographic verification")
        return receipt


# ============================================================================
# `vl.capability-envelope.v1` Executable Capability Entrypoints
# ============================================================================


def execute_range_session_capability(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Execute `filevisor.range-bus-session` capability over a live loopback Range-206 bus.

    Accepts either:
    - Live bus mode: `{"bus_url": "http://127.0.0.1:<port>", "resource_id": "...", "ranges": [{"start": 0, "length": 64}, ...]}`
    - Self-contained loopback mode: `{"resource_id": "...", "resource_bytes_base64": "...", "ranges": [...]}`
      (spins up a real ephemeral loopback `LoopbackRangeBusServer`, executes real HTTP-206 requests,
      verifies the Merkle observation session receipt, and tears down cleanly).
    """
    resource_id = _validate_resource_id(str(payload["resource_id"]))
    raw_ranges = payload["ranges"]
    if not isinstance(raw_ranges, list) or not raw_ranges:
        raise ValueError("ranges must be a non-empty list")
    specs = [
        ByteRangeSpec(
            start=int(item["start"]),
            length=int(item["length"]),
            label=str(item.get("label", f"slice-{idx}")),
        )
        for idx, item in enumerate(raw_ranges)
    ]
    coalesce_gap = int(payload.get("coalesce_gap", 0))
    use_multipart = bool(payload.get("use_multipart", False))
    expected_etag = payload.get("expected_etag")
    expected_revision = payload.get("expected_revision")

    bus_url = payload.get("bus_url")
    if bus_url is not None:
        client = LoopbackRangeBusClient(str(bus_url))
        session = client.observe_session(
            resource_id,
            specs,
            coalesce_gap=coalesce_gap,
            use_multipart=use_multipart,
            expected_etag=str(expected_etag) if expected_etag is not None else None,
            expected_revision=str(expected_revision) if expected_revision is not None else None,
        )
    else:
        raw_b64 = payload.get("resource_bytes_base64")
        if type(raw_b64) is not str or not raw_b64:
            raise ValueError("either bus_url or resource_bytes_base64 must be provided")
        resource_bytes = base64.b64decode(raw_b64.encode("ascii"), validate=True)
        with LoopbackRangeBusServer() as bus:
            bus.register_resource(resource_id, resource_bytes)
            client = LoopbackRangeBusClient(bus.base_url)
            session = client.observe_session(
                resource_id,
                specs,
                coalesce_gap=coalesce_gap,
                use_multipart=use_multipart,
                expected_etag=str(expected_etag) if expected_etag is not None else None,
                expected_revision=str(expected_revision) if expected_revision is not None else None,
            )

    verified = session.receipt.verify()
    return {
        "schema": SESSION_RECEIPT_SCHEMA,
        "status": "verified" if verified else "invalid",
        "receipt_verified": verified,
        "resource_id": resource_id,
        "etag": session.metadata.etag,
        "revision_id": session.metadata.revision_id,
        "version": session.metadata.version,
        "session_merkle_root": session.receipt.session_merkle_root,
        "receipt_digest": session.receipt.receipt_digest,
        "bytes_observed": session.bytes_observed,
        "bytes_requested": session.bytes_requested,
        "total_bytes": session.total_bytes,
        "observation_ratio_ppm": session.observation_ratio_ppm,
        "coalesced_span_count": len(session.coalesced_spans),
        "requested_range_count": len(specs),
        "http_requests": session.http_requests,
        "slices": [
            {
                **sl.to_receipt_entry(),
                "data_base64": base64.b64encode(sl.data).decode("ascii"),
            }
            for sl in session.slices
        ],
        "session_receipt": session.receipt.to_dict(),
    }


def execute_cas_writeback_capability(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Execute `filevisor.cas-writeback` capability with strong-ETag & conflict classification."""
    resource_id = _validate_resource_id(str(payload["resource_id"]))
    writer_id = _validate_writer_id(str(payload.get("writer_id", "capability-writer")))
    new_bytes = base64.b64decode(str(payload["payload_base64"]).encode("ascii"), validate=True)
    idempotency_key = payload.get("idempotency_key")

    bus_url = payload.get("bus_url")
    if bus_url is not None:
        client = LoopbackRangeBusClient(str(bus_url))
        expected_revision = str(payload["expected_revision"])
        expected_etag = str(payload["expected_etag"])
        receipt = client.cas_write(
            resource_id,
            new_bytes,
            expected_revision=expected_revision,
            expected_etag=expected_etag,
            writer_id=writer_id,
            idempotency_key=str(idempotency_key) if idempotency_key is not None else None,
        )
    else:
        initial_bytes = base64.b64decode(str(payload["initial_bytes_base64"]).encode("ascii"), validate=True)
        with LoopbackRangeBusServer() as bus:
            meta = bus.register_resource(resource_id, initial_bytes, writer_id="genesis")
            client = LoopbackRangeBusClient(bus.base_url)
            expected_revision = str(payload.get("expected_revision") or meta.revision_id)
            expected_etag = str(payload.get("expected_etag") or meta.etag)
            receipt = client.cas_write(
                resource_id,
                new_bytes,
                expected_revision=expected_revision,
                expected_etag=expected_etag,
                writer_id=writer_id,
                idempotency_key=str(idempotency_key) if idempotency_key is not None else None,
            )

    verified = receipt.verify()
    return {
        "schema": CAS_WRITE_RECEIPT_SCHEMA,
        "status": "committed" if verified else "invalid",
        "receipt_verified": verified,
        "resource_id": receipt.resource_id,
        "writer_id": receipt.writer_id,
        "previous_revision": receipt.previous_revision,
        "new_revision": receipt.new_revision,
        "new_etag": receipt.new_etag,
        "version": receipt.version,
        "size": receipt.size,
        "payload_sha256": receipt.payload_sha256,
        "replayed": receipt.replayed,
        "receipt_digest": receipt.receipt_digest,
    }


__all__ = [
    "CAS_WRITE_RECEIPT_SCHEMA",
    "SESSION_RECEIPT_SCHEMA",
    "BusCASWriteReceipt",
    "BusResourceMetadata",
    "ByteRangeSpec",
    "CoalescedSpan",
    "LoopbackRangeBusClient",
    "LoopbackRangeBusServer",
    "ObservationSessionReceipt",
    "ObservationSessionResult",
    "ObservedSlice",
    "coalesce_byte_ranges",
    "execute_cas_writeback_capability",
    "execute_range_session_capability",
    "merkle_root_and_proofs",
    "slice_leaf_hash",
    "verify_merkle_inclusion",
    "verify_observation_session_receipt",
]
