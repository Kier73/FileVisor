# FileVisor architecture

## 1. Core abstraction

A FileVisor resource is not a local file. It is a **remote, versioned information source plus a set of ways to observe it**.

Keep these concepts distinct:

- **Source:** authoritative remote object or query endpoint.
- **Revision:** immutable version being observed, if the provider can establish one.
- **Locator:** byte interval, logical path, row group, tensor coordinate, page region, or provider-specific query.
- **Observation:** exact evidence acquired from the source, with scope and provenance.
- **Representation:** one declared interpretation of the observation.
- **Intention:** requested distinction or result.
- **Realization:** qualified operation deriving the requested result.
- **Receipt:** replayable account of source, evidence, interpretation, result, and cost.

This maps naturally onto Structural-Vision's SourceRef, RepresentationRef, GroundSpec, ObserverIntention, ResourceVector, RealizerSpec, and ObservationReceipt. FileVisor should compose these contracts, not introduce competing identities.

## 2. Two execution paths

### A. Source-side query / transformation

When a host exposes SQL, object-store selection, a database query API, Arrow Flight, or a domain-specific operation, send a bounded, typed intention to that provider and stream back only the result.

This minimizes network transfer and can move computation to the data. The provider's execution and trust model must be visible in the receipt.

### B. Client-side interpretation over remote ranges

When the source exposes only a file, use metadata and range reads to acquire the smallest sufficient evidence. Interpret and realize locally, streaming the result to the application.

The local client may hold a bounded working set, but it must not silently become a complete file mirror.

The planner should compare both paths when both are available. Include request count, bytes, latency, remote compute, local compute, memory, verification, and recovery in its cost model.

## 3. Source provider contract

The first provider interface should be intentionally small:

~~~python
class RemoteSource:
    def describe(self) -> SourceDescriptor: ...
    def read_range(self, start: int, length: int,
                   revision: RevisionPin) -> RangeObservation: ...
    def query(self, request: TypedQuery) -> ResultStream:
        raise UnsupportedCapability
~~~

describe returns observed metadata: resource identity, media type hints, size when known, range support, validators, and available provider capabilities.

read_range returns bytes plus exact response metadata. A successful partial read is accepted only when status, Content-Range, returned length, requested interval, and pinned revision are consistent.

query is optional. Providers advertise typed operations; intentions cannot install providers or grant themselves capabilities.

### HTTP range admission

For HTTPS sources:

1. Discover metadata using HEAD when reliable, otherwise a bounded GET.
2. Prefer a strong ETag or immutable version URL. Record Last-Modified as a weaker validator, not an equivalent guarantee.
3. Pin the revision before issuing multiple ranges.
4. Send Range requests with If-Match when a strong ETag is available.
5. Require HTTP 206 and a matching Content-Range for a partial response.
6. Treat HTTP 200 as a full-body fallback, not as a successful partial read. Refuse if the body exceeds the caller's limit.
7. Treat HTTP 416, changed validators, inconsistent total size, truncated bodies, or contradictory metadata as typed failures.
8. Do not assume every origin, CDN, proxy, signed URL, or browser CORS configuration supports ranges.

Range requests are a transport primitive, not a guarantee of efficient interpretation. A format may still require a sequential scan, an index, or a source-side query.

## 4. Progressive observation and streaming

The output is a stream of typed events, not a promise to return the original file.

A minimal event vocabulary:

- **plan:** selected source, strategy, declared limits, expected evidence.
- **evidence:** source revision, locator, observed range, digest, evidence scope.
- **structure:** discovered units and typed relationships.
- **progress:** bounded work completed and remaining uncertainty.
- **result:** typed partial or final value.
- **receipt:** complete provenance, status, witnesses, and measured resources.
- **refusal:** why a requested result cannot be established within current capabilities or budgets.

Every partial result carries its scope. A prefix statistic must never be presented as a whole-file statistic. A heuristic classification must never be presented as an exact parse. If two compatible source interpretations produce different requested answers, the planner must acquire a discriminating observation or return unresolved.

The UI should expose useful results early while preserving the ability to refine them. It should not conceal uncertainty behind a polished visualization.

## 5. Adaptive observation loop

1. Compile the user request into a typed ObserverIntention.
2. Discover available source and realizer capabilities.
3. Inspect cheap metadata first.
4. Form candidate representations without silently selecting ambiguous interpretations.
5. Determine which requested outputs are already fixed by observed evidence.
6. If not fixed, choose the lowest-cost admissible next observation that can distinguish the remaining possibilities.
7. Acquire and verify that evidence.
8. Update the structural model and repeat.
9. Execute a qualified realization once sufficient evidence is available.
10. Stream the result and receipt.

A useful stopping rule is observer sufficiency: stop when all source states compatible with admitted evidence agree on the requested result, or fall within a declared numerical tolerance. This is task-relative. It does not mean the whole source has been understood.

Structural-Vision's prediction residuals and active attention are useful heuristics for proposing the next observation. Exact observer quotients and independently checked witnesses should be used when the admitted Ground supports them.

## 6. Memory modes

Memory is a caller-selected policy, not a hidden side effect.

- **Stateless:** discard acquired source bytes and intermediate state at request completion.
- **Ephemeral:** retain a bounded working set for the active session, with explicit eviction and revision checks.
- **Derived memory:** retain selected structural observations, indexes, receipts, and verified derived values, but not necessarily source payload bytes.
- **Persistent cache:** optional, explicitly enabled, quota-limited, revision-bound, and inspectable.

Every retained item must identify its source revision, scope, interpretation, and verification status. A changed source revision invalidates dependent cached observations unless the provider proves the old revision remains addressable.

## 7. Security and trust boundaries

The source is untrusted input; the intention is untrusted input; a provider's claim is not automatically evidence.

Initial requirements:

- HTTPS by default; explicit policy for other schemes.
- Host allowlists and DNS/IP checks to mitigate SSRF and rebinding.
- No forwarding ambient cookies, local credentials, or authorization headers across origins.
- Explicit credential providers and scoped tokens.
- Redirect validation at every hop.
- Strict timeouts, response-size limits, range-count limits, concurrency limits, and decompression limits.
- Parser isolation for complex formats; never execute source-provided code.
- Content hashes for observed bytes and revision validators for consistency.
- Distinguish content integrity from authenticity and execution authority.
- Read-only by default; side effects require a separate capability and explicit authorization.
- Audit records for remote queries and retained memory.

For a local HTTP/MCP service, bind to loopback by default. Any remote exposure requires authentication, authorization, origin validation, and tenant isolation.

## 8. First vertical slice

Use a small Python reference implementation before optimizing or introducing a new runtime.

### Provider

Implement HTTPS describe and read_range with strict 206 / Content-Range validation, ETag pinning and If-Match, response and request budgets, and no implicit disk cache.

### Format

Start with Parquet because its footer metadata, column chunks, and row groups make partial reads useful and measurable. Use an existing query engine such as DuckDB as a qualified realizer rather than writing a Parquet decoder from scratch.

Then add Safetensors because VL-I/VL-64 already provide model-header and tensor-coordinate knowledge.

### Result

Stream typed JSON or Arrow batches with source and evidence receipts. Do not return a downloaded file as the primary result.

### Evaluation

Compare against a full-download baseline on identical immutable fixtures:

- bytes transferred;
- number of requests and round trips;
- time to first useful result;
- total latency;
- peak resident memory;
- cache bytes retained;
- result equality / numerical error;
- correctness of provenance and refusal behavior.

Include adversarial servers that ignore Range, change ETags between reads, return incorrect Content-Range values, truncate bodies, redirect across hosts, and send oversized metadata.

## 9. Explicit non-goals for the first version

- Universal interpretation of arbitrary binaries.
- Replacing all conventional computation with symbolic navigation.
- Reimplementing database engines, Parquet, or Arrow.
- General-purpose remote execution.
- Automatic permanent caching.
- Treating screenshots, filenames, or MIME types as proof of file semantics.
- Claiming zero transfer: the system transfers only the evidence and results required by its chosen execution path.

The first success is modest but powerful: a user asks a question about a large remote file, receives a verified useful answer, and the full file never needs to become a local artifact.



### Local browser range gateway

src/filevisor/server.py exposes one pre-admitted source as a tokenized, read-only loopback HTTP resource. It translates browser Range requests into the same RemoteHTTPSource.read_range operation; it does not introduce a second transport implementation. PDF.js is the presentation/parser layer. The gateway is bound to 127.0.0.1, checks Host/Origin, requires a revision validator, and enforces request and cumulative-byte budgets.

## Current implementation mapping

The first runtime slice is implemented as follows:

| Contract | Implementation |
|---|---|
| Source identity and revision | src/filevisor/contracts.py |
| Bounded HTTPS acquisition | src/filevisor/http_range.py |
| Progressive observer events | src/filevisor/observer.py |
| Consumer CLI | src/filevisor/cli.py |
| Loopback PDF range gateway | src/filevisor/server.py |
| VL-64 byte-fabric bridge | src/filevisor/integrations/vl64.py |
| Structural-Vision canonical-contract bridge | src/filevisor/integrations/structural_vision.py |
| E-CPU candidate DataGround and optional page-store bridge | src/filevisor/integrations/ecpu.py |
| VL-I qualified pretrained shard-range host | src/filevisor/integrations/vli.py |
| DuckDB/fsspec Parquet range filesystem | src/filevisor/integrations/duckdb.py |
| Core and integration tests | tests/test_core.py, tests/test_integrations.py |

The bridge tests check the actual pinned upstream implementations rather than a copied contract. Current CI pins Structural-Vision commit f46aa6ce1d17ea81d80d689d2b57f06b4b10d05c, VL-64 commit e3242bcf5cb51bd54b3b195f4b2148128169380d, E-CPU commit 32e7e84db8123277b5df2d7d567cbbdccdf4f8c6, and VL-I commit 9ccd0efa3037da6f5709ffd0865a517a2f3c9a65. This pin is deliberate: integration behavior must not silently drift when an upstream main branch changes.

The core HTTP range runtime has no implicit cache. Current additions include an authenticated stateless loopback NDJSON Observation API, a PDF.js browser renderer behind a tokenized loopback gateway, an optional E-CPU DataGround candidate-interpretation adapter with caller-supplied page-backed retention, a VL-I qualified model-shard range host, and a DuckDB/fsspec Parquet filesystem. There is no generic persistent cache, broad format registry, or source-side query planner yet.

