# FileVisor

FileVisor provides bounded, revision-pinned external I/O, allowlisted HTTPS range reading, and compare-and-swap durable writeback for Virtual Layer interpreters. The library maps remote HTTP byte ranges, local files, and loopback bus sessions to content-addressed receipts, revision pins, and crash-recoverable journals without copying full datasets into RAM.

| Field | Value |
|---|---|
| **Ecosystem role** | Layer 1 leaf external I/O, range-addressed virtual memory, and CAS writeback substrate |
| **Status** | Verified (154 passed, 14 skipped optional-dep tests, 3 subtests passed) |
| **Runtime** | Python >=3.11 (0 mandatory dependencies; optional `duckdb`, `playwright`, sibling `In-Formation-Space-main` for structural constraints) |
| **Verification** | `python -m pytest -q` |
| **Upstream / Downstream** | Upstream: Leaf external I/O root (optional `In-Formation-Space-main` structural evidence). Downstream: `The Virtual Layer`, `E-CPU-main`, `VL-I-main`, `Structural-Vision-main`, `VLD Genomic-Algebra`, `temp-main`, `V.I.P`, `Intelligent-Emulation-main` |

## Implemented Behavior

- **Bounded HTTP 206 range transport:** `RemoteHTTPSource` pins strong ETags and content lengths via `describe()`, enforces `ResourceBudget` byte limits, and fails closed (`SourceChangedError`) on source revision drift.
- **Allowlisted HTTPS redirect resolution:** `resolve_public_https_redirects` validates every hop for HTTPS, port 443, exact allowlisted hostname, and public DNS via `HEAD` requests only, stripping signed query strings from persisted redirect evidence.
- **Loopback range bus and CAS writeback:** `filevisor.range_bus` serves revision-pinned byte slices (`filevisor.range-bus-session`) and strong-ETag CAS PUT writeback (`filevisor.cas-writeback`) with `409` concurrent vs. `412` stale conflict classification and idempotency replay.
- **Local atomic CAS address space:** `LocalFileCASAddressSpace` confines writes to a configured root, rejects symlinks and reserved journal paths, requires SHA-256 idempotency keys, and fsyncs whole-file replacements with a durable prepare/commit journal.
- **Resumable sessions and lineage:** `FileVisorRuntime`, `sessions`, `recovery`, and `journal` preserve intent, source revisions, observations, and operation commits across restarts.
- **Optional structural constraint checks:** `filevisor.structural_constraints` attaches exact rational constraint reports to source lineage via `structural_evidence.analyze_constraints`.

## Scope and Non-Claims

- `LocalFileCASAddressSpace` updates existing files only. It replaces whole objects and does not perform remote HTTP writes.
- File locks coordinate cooperating FileVisor writers. Callers must isolate the configured root from unrelated processes that bypass the CAS protocol.
- Checkpoints store lineage and receipts only. Unretained remote bytes must be refetched under their revision pin.
- Local tests do not attest third-party HTTP servers. The library does not replace a multi-tenant authorization service.

## Verification

Run the test suite from the repository root (computed live; no cached test results):

```sh
python -m pytest -q
```

Expected result in a zero-dependency Python 3.11+ environment: `154 passed, 14 skipped, 3 subtests passed`, exit code `0` (the 14 skipped tests cover optional `duckdb`/`playwright` integrations).

Allowlisted redirect resolution usage example:

```python
from filevisor import RemoteHTTPSource, ResourceBudget, resolve_public_https_redirects

allowed_hosts = {"huggingface.co", "cdn-lfs.huggingface.co"}
resolved = resolve_public_https_redirects(
    IMMUTABLE_MODEL_OBJECT_URL,
    allowed_hosts=allowed_hosts,
    max_redirects=4,
)
source = RemoteHTTPSource(
    resolved.final_url,
    allowed_hosts=allowed_hosts,
    budget=ResourceBudget(max_bytes=1 << 20, max_total_bytes=1 << 30),
)
```

## Architecture and Entrypoints

| Path | Responsibility | Primary Interface / Output |
|---|---|---|
| `src/filevisor/__init__.py` | Public API exports (`RemoteHTTPSource`, `ResourceBudget`, CAS and runtime classes) | Python package `filevisor` |
| `src/filevisor/http_range.py` | Bounded HTTP 206 range reader and allowlisted public HTTPS redirect resolver | `RemoteHTTPSource`, `resolve_public_https_redirects` |
| `src/filevisor/range_bus.py` | Loopback HTTP range-bus server, client, and CAS writeback capability entrypoints | `execute_range_session_capability`, `execute_cas_writeback_capability` |
| `src/filevisor/writable.py` | Root-confined atomic local CAS file writer with fsynced prepare/commit journal | `LocalFileCASAddressSpace` |
| `src/filevisor/runtime.py` | Headless runtime coordinating observers, sessions, journals, and recovery | `FileVisorRuntime` |
| `src/filevisor/structural_constraints.py` | Source-bound exact rational structural constraint composition | `compose_structural_constraints` |
| `capabilities/` | SHA-256-sealed `vl.capability-envelope.v1` manifests (`range-bus-session`, `cas-writeback`) | Canonical zero-float JSON envelopes |
| `tests/` | Range transport, redirect security, CAS writeback, journal, and constraint tests | `pytest` |
| `docs/THEORY.md` | Headless I/O runtime model and revision-pinned CAS contract | Architecture reference |
| `docs/STATUS.md` | Implemented capabilities, limitations, and verification record | Status summary |

## Terminology

| Virtual Layer Term | Standard Equivalent | Meaning in This Repo |
|---|---|---|
| **External Space as Memory** | Out-of-core / range-addressed virtual memory | Bounded `HTTP 206` and local range reads under strict `ResourceBudget` ceilings without full downloads. |
| **RevisionPin** | Immutable version-and-content binding (strong ETag + SHA-256) | Version validator enforced on `describe()` and every subsequent range or CAS operation. |
| **Capability Envelope** | Signed, typed cross-repo artifact and RPC manifest | Zero-float `vl.capability-envelope.v1` manifests in `capabilities/` pinning `src/filevisor/range_bus.py`. |
| **Zero-Float Purity** | Exact integer / rational / fixed-point determinism contract | Capability wire contracts and integer byte/size counters exclude IEEE-754 floats. |
| **Receipt** | Content-addressed cryptographic audit record | SHA-256 digest record binding range slices, revisions, CAS commits, and idempotency keys. |

## Related Repositories

- **Upstream:** Leaf external I/O root; optional `In-Formation-Space-main` supplies `structural_evidence` for `src/filevisor/structural_constraints.py`.
- **Downstream:** `The Virtual Layer`, `E-CPU-main`, `VL-I-main`, `Structural-Vision-main`, `VLD Genomic-Algebra`, `temp-main`, `V.I.P`, and `Intelligent-Emulation-main` consume FileVisor range and CAS contracts.
- **Deep documentation:** [docs/THEORY.md](docs/THEORY.md), [docs/STATUS.md](docs/STATUS.md), [docs/HEADLESS_RUNTIME_AND_RECOVERY.md](docs/HEADLESS_RUNTIME_AND_RECOVERY.md), [docs/API.md](docs/API.md), and [docs/SECURITY.md](docs/SECURITY.md).
