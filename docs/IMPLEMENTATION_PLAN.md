# FileVisor implementation plan

**Status:** active construction plan  
**Plan revision:** 1  
**Runtime target:** Python 3.11+, standard library first  
**Product boundary:** local consumer runtime for remotely hosted information

## North star

A consumer supplies a source and an intention. FileVisor identifies the least expensive qualified way to obtain enough evidence, observes only the necessary portion, interprets it without conflating evidence and meaning, and streams a typed result plus a provenance receipt. The source remains hosted elsewhere. Retention is explicit.

The first implementation is deliberately narrower than the long-term vision: a secure, bounded HTTPS range-observation runtime with a testable provider contract. It must be useful independently and must not require VL-64, Structural-Vision, or VL-I to be installed. Optional bridges will translate between contracts after the local contract is tested.

## Architecture invariants

1. **Source identity:** every observation binds to a stable source identifier and a revision claim.
2. **Evidence identity:** every acquired byte sequence has a digest, exact locator, and observed byte count.
3. **Scope honesty:** a verified range is not a complete object; metadata is not content; a heuristic is not an exact interpretation.
4. **Bounded acquisition:** requests, bytes, memory, concurrency, and time have explicit ceilings.
5. **No implicit retention:** initial runtime is stateless; cache/memory is a later opt-in subsystem.
6. **No implicit authority:** remote content cannot register operators, execute code, or authorize actions.
7. **Progressive output:** plan, evidence, result, and receipt are separate events; a consumer can act on useful results before a session is otherwise complete.
8. **Revision consistency:** a strong ETag is conditionally bound across range requests; weak/unversioned sources are explicitly marked weaker.
9. **Transport correctness:** only a validated HTTP 206 response with matching Content-Range is accepted as a partial observation.
10. **Composable contracts:** adapters preserve Structural-Vision and VL-64 identities rather than silently inventing replacements.

## Step-by-step construction

### Phase 0 — Establish a durable project record

**Deliverables**
- Product README and architecture note.
- This plan, with phase gates and acceptance criteria.
- Chronological process log recording source revisions, decisions, tests, and known limitations.

**Acceptance**
- A new contributor can understand the product boundary, current implementation state, and next experiment without the original conversation.

### Phase 1 — Source and revision contract

**Build**
- Immutable data models for SourceDescriptor, RevisionPin, RangeObservation, ResourceBudget, and typed observation events.
- Canonical JSON hashing with domain separation for source, revision, observation, and receipt identities.
- A transport-independent source protocol so network behavior can be tested without relying on the public Internet.

**Acceptance tests**
- Stable identities for identical canonical inputs.
- Different source URLs/revisions produce different identities.
- Invalid ranges, negative resource limits, malformed digests, and contradictory completeness declarations are refused.
- Receipt binds source, revision, range, result digest, and resource measurements.

### Phase 2 — HTTPS range provider

**Build**
- HTTPS-only source admission.
- Explicit hostname allowlist; reject credentials, fragments, unsupported ports, unsafe host resolution, and unapproved redirects.
- Range-first GET with Range: bytes=start-end; derive object length and revision metadata from a validated 206 Content-Range/ETag response without paying an extra HEAD round trip.
- Explicit HEAD remains available for metadata-only requests and is never required before the first bounded read.
- Accept-Encoding: identity so byte coordinates refer to the selected representation.
- Strong ETag pinning and If-Match on later reads.
- Strict validation of status, Content-Range, total length, response body length, Content-Length, Content-Encoding, and revision validator.
- Typed refusal for ignored Range (200), changed revision (412), unsatisfiable range (416), malformed range response, oversized response, and unsupported transport.

**Acceptance tests**
- Correct 206 range is accepted.
- Server ignoring Range is refused without accepting the full object as a partial result.
- Wrong start/end/total, truncated/oversized body, mismatched Content-Length, compressed response, changed ETag, and redirect are refused.
- Request and response byte budgets are enforced.
- No test requires a live external host.

**Security note**
The implementation now resolves the allowlisted host, rejects non-public addresses, pins the selected IP at the socket connection, and retains the original hostname for TLS SNI and certificate verification. Redirects are refused. This closes the DNS-rebinding gap in the current HTTP transport, but the complete local-server threat model and dependency/runtime hardening still require independent security review.

### Phase 3 — Observer loop and progressive stream

**Build**
- Compile a bounded range request into a plan event.
- Acquire and validate evidence.
- Emit evidence with source/revision identity, locator, digest, and scope.
- Emit a result event carrying the actual bytes separately from JSON metadata.
- Emit an ObservationReceipt with epistemic status and resource measurements.
- Make the stream consumable incrementally; do not buffer a whole remote object.

**Acceptance**
- Event order is deterministic: plan → evidence → result → receipt.
- Result bytes hash to the evidence digest.
- Receipt can be independently revalidated.
- Any failure produces a typed refusal and no false success receipt.

### Phase 4 — First consumer surface

**Build**
- filevisor describe URL --allow-host HOST.
- filevisor read URL --offset N --length N --allow-host HOST.
- filevisor inspect URL --offset N --length N --allow-host HOST, with optional explicit E-CPU lens selection; candidate survey does not select meaning.
- filevisor serve-pdf URL --allow-host HOST, exposing one pre-admitted source through a tokenized, read-only 127.0.0.1 range gateway.
- JSONL events and receipts for scripts/agents; browser PDF.js consumer surface for page navigation.
- Authenticated loopback NDJSON Observation API (filevisor serve) with one bounded POST /v1/observe operation, static upstream allowlist, per-request budgets, and stateless result streaming.
- The PDF.js viewer uses PDFDataRangeTransport so every document request is an explicit range; no full-body fallback is admitted.
- Generic MCP transport, multi-source registry, and cross-request session memory remain deferred.

**Acceptance**
- A user can inspect metadata and read a bounded remote interval from a permitted host.
- A user can survey candidate interpretations of one bounded window and explicitly request a typed lens.
- A user can navigate a remote PDF through a loopback-only browser viewer.
- A local application can submit an authenticated observation intention and receive plan/evidence/result/receipt NDJSON events.
- The API refuses non-loopback binding, unapproved origins, missing bearer authentication, unsupported memory modes, and over-budget ranges.
- CLI, API, and viewer never silently write a complete remote file to disk.
- Credentials are supplied by a later explicit credential provider, never inherited from ambient browser cookies.
- The browser gateway refuses unversioned sources for multi-range sessions and enforces Host/Origin, range, request, memory, and cumulative-byte policies.

### Phase 5 — Format-aware navigation

Implement adapters as independently testable capabilities, ordered by consumer value and bounded-read behavior:

1. **PDF:** first PDF.js loopback viewer is implemented with a custom PDFDataRangeTransport and pinned API/worker. Real Chromium page-1/page-2 navigation now passes. Next bundle the API/worker locally, add a second PDF layout fixture, and expose page/region locators. Do not reimplement PDF parsing.
2. **Parquet:** an optional read-only fsspec filesystem maps DuckDB random-access reads to FileVisor RemoteHTTPSource. It bootstraps size with a one-byte range, uses bounded 64 KiB reads, refuses weak revisions, and records one ObservationReceipt per acquired range. The synthetic multi-row-group query passed: 27,614,019-byte Parquet object, 196,671 response-body bytes, five ranges, 99.288% reduction, exact aggregate result. Next measure pinned public Parquet fixtures and more query shapes. Do not use DuckDB HTTPFS directly where it would bypass FileVisor's source policy; do not build a second query engine.
3. **Safetensors:** parse the 8-byte header-length prefix, bounded JSON header, and tensor offset table; acquire only requested tensor slices. Reuse VL-I/VL-64 model-address work.
4. **JSON:** bounded structural navigation. Do not claim arbitrary JSON paths can be read by byte range without an index or layout map.
5. **HTML/text:** progressive parsing and targeted regions with explicit scope.

Each adapter must declare:
- required source capabilities;
- minimum and maximum bytes/requests;
- address translation from logical coordinates to physical reads;
- completeness requirements;
- output schema and epistemic status;
- exact source evidence needed to reproduce its output.

### Phase 6 — Contract bridges to the active repositories

**VL-64**
- Reuse the intention vocabulary and goal-directed realization concepts from experiments/byte_fabric/.
- Do not import experiment code as a mandatory runtime dependency; it is research-layer code outside the compact vld package.
- Add a bridge that maps FileVisor source/range observations into the byte-fabric capture envelope and maps qualified goal results back into FileVisor events.
- Preserve host-installed capability admission. A remote intention cannot register an operator.

**Structural-Vision**
- Map FileVisor source identity and verified range into the canonical SourceRef scope verified-range.
- Map parser outputs into versioned RepresentationRef values; preserve interpretation_selected=None when ambiguity remains.
- Map the requested task to ObserverIntention, resource ceilings to ResourceVector, and the final result to ObservationReceipt.
- Do not fork canonicalization or digest rules. Add a pinned optional dependency or a thin duck-typed adapter only after verifying the current package API and cross-repository revision.

**VL-I**
- Reuse hosted model revision pinning, tensor-name/coordinate resolution, and source/model/causal address distinctions.
- Implemented FileVisorVLIHost: caller-registered direct HTTPS shard URLs must contain the pinned model revision, match an index-admitted shard, use an allowlisted origin, and present a strong ETag.
- The adapter returns the exact range and a FileVisor ObservationReceipt in VL-I's qualified shard response envelope.
- Compose it with VL-I QualifiedPretrainedRangeMemory and VL-64 QualifiedShardNavigator; E-CPU retains only the requested model windows.
- Keep model-family mathematical interpretation out of the generic byte transport.

**In-Formation-Space / E-CPU**
- Reuse E-CPU DataGround candidate lenses over bounded FileVisor observation windows; preserve remote source/revision/range provenance in the wrapper.
- If a caller supplies E-CPU ComputationalObjectStore, retain only the selected observation window as a content-addressed object. Never imply that the unobserved source remainder is retained.
- Use existing StructuralMemoryPageBacking only through an explicit caller-supplied store; no default persistent memory.
- Defer remote workers, durable execution authority, and distributed memory until the local observer contract is stable.

**Acceptance**
- Round-trip fixtures prove that identities, scopes, and resource dimensions survive each bridge.
- The VL-I integration proves a tensor probe can be served from a FileVisor-pinned remote shard on first use and from E-CPU retained memory on second use without another remote request.
- Optional dependencies can be absent without breaking FileVisor core tests.

### Phase 7 — Explicit memory and re-entry

**Build only after stateless mode is correct**
- Stateless default.
- Session-bounded ephemeral cache.
- Optional derived memory (indexes, representations, receipts) distinct from raw payload retention.
- Persistent payload cache only with explicit opt-in, quota, inspectability, and revision binding.
- Cache invalidation rules for changed or weakly versioned sources.

**Acceptance**
- Stateless mode leaves no persistent source bytes.
- Cache reuse never crosses a source revision boundary without proof.
- Current partial implementation: the optional E-CPU bridge can retain one explicitly selected observation window; a general cache/index/re-entry manager remains unimplemented.
- Every retained artifact has source/revision/scope/digest dependencies.
- A new session can reconstruct only what the retained evidence justifies.

### Phase 8 — Adaptive observation and generated interactables

**Build**
- Intention compiler and capability catalogue.
- Candidate observation planner with cost model: bytes, request count, RTT, local compute, remote compute, memory, verification and recovery.
- Task-relative sufficiency test: stop only when all admitted source states consistent with evidence agree on the requested result (or satisfy an explicit tolerance).
- Structural-Vision attention/residual proposals as heuristics, never as proof.
- Implemented first slice: a read-only interactable schema generator for verified E-CPU lenses (JSON tree, text, numeric, packet, and hex views). It preserves source/revision/range evidence and emits presentation-only controls with operations=[] and authority.granted=false.
- Next: connect these schemas to a consumer renderer and add the intention compiler/capability catalogue. A UI suggestion does not grant action authority; writes require separately admitted capabilities and user authorization.

**Acceptance**
- A discriminating-observation benchmark shows fewer bytes than a full read without changing the result.
- Ambiguous evidence remains unresolved or triggers a targeted observation.
- Partial results display their scope.
- Candidate ambiguity remains unresolved until the caller selects a lens.
- Tampered or unverifiable interpretations cannot produce an interactable schema.
- Generated schemas are read-only and contain no executable operations.

### Phase 9 — Benchmarks, hardening, and release

**Benchmarks**
- Compare full-download baseline with range/query plans on immutable fixtures.
- Measure bytes transferred, requests, time-to-first-useful-result, total latency, peak memory, retained bytes, result equality, and provenance correctness.
- Include cold and warm sessions and a high-latency simulation.

**Adversarial tests**
- Range ignored; wrong Content-Range; stale ETag; missing/weak validator; redirect; private-address DNS; oversized body; truncated body; compressed body; malformed metadata; concurrent source mutation; parser resource exhaustion.

**Release gate**
- Reproducible install and test instructions.
- Security policy and threat model.
- API and wire schema versioning.
- At least one end-to-end consumer demonstration and one byte-transfer benchmark.
- Explicit statement of supported formats and unsupported cases.

## Current execution order

1. Phase 0 — complete: product charter, architecture, research, plan, process log, benchmark notes, local viewer guide, classifier guide, and security model are committed.
2. Phase 1 — implemented: immutable source, revision, range, resource-budget, event, and receipt contracts; deterministic identity and receipt tests.
3. Phase 2 — implemented and live-smoke-tested: HTTPS admission, explicit host allowlisting, public-address filtering, socket-level IP pinning with TLS hostname verification, redirect refusal, strict range validation, strong ETag consistency, weak-validator checks, cumulative byte/request/memory/time ceilings, and refusal of multi-range use when no revision validator exists.
4. Phase 3 — implemented and tested: range-first bootstrap, progressive plan/evidence/result/receipt event stream, receipt self-verification, and exact distinction between verified subrange and complete-object observation.
5. Phase 4 — implemented prototype: JSONL CLI (describe/read/inspect), authenticated stateless loopback NDJSON Observation API, tokenized read-only loopback PDF gateway, and PDF.js custom PDFDataRangeTransport. The viewer requests an explicit initial 64 KiB range and translates subsequent PDF.js ranges through the same FileVisor provider. Real Chromium navigation through page 2 passes without any full-body GET.
6. Phase 6 — ecosystem bridges implemented: VL-64 Generic Byte Fabric capture/Ground; Structural-Vision canonical source/intention/receipt; E-CPU DataGround candidate lenses and optional page-backed observation-window retention; VL-I qualified pretrained shard-range host composed with VL-64 navigation and E-CPU retained range memory. CI pins all four upstream repositories.
7. Benchmark milestone — complete for one immutable public fixture: 64/8,920 response-body bytes, 99.2825% reduction, one request versus one request, identical prefix digest. A prior two-request design measured worse latency; range-first removed the extra round trip. See docs/BENCHMARKS.md.
8. Core verification — 51 tests are discovered: 43 core tests pass and 8 optional cross-repository tests skip when their checkouts or optional dependencies are absent. The separate pinned integration suite passes eight tests across VL-64, Structural-Vision, E-CPU, VL-I, and DuckDB/fsspec. Live HTTPS smoke and range benchmark pass. Real Chromium PDF.js page-1/page-2 navigation passes with nine explicit range GETs, all 206, transferring 609,093 of 674,629 bytes for the pinned fixture. DuckDB Parquet query passes with five explicit ranges, transferring 196,671 of 27,614,019 bytes (99.288% reduction) and preserving one receipt per range. Latest full green CI: [47567639002](https://github.com/Kier73/FileVisor/actions/runs/47567639002). See docs/BENCHMARKS.md and docs/PROCESS_LOG.md.
9. Next: bundle PDF.js and its worker locally, test a second PDF layout, add a pinned public Parquet fixture and broader query shapes, and evaluate Safetensors tensor windows.

## Decision register

| Decision | Current choice | Revisit when |
|---|---|---|
| Core language | Python 3.11+, standard library | A measured runtime constraint justifies another implementation |
| Dependency policy | Zero mandatory runtime dependencies | A format adapter needs a mature parser |
| Initial transport | HTTPS byte ranges | A provider offers a more efficient typed query stream |
| Redirects | Refuse in first provider | Per-hop policy and socket-level destination pinning are implemented |
| Revision consistency | Strong ETag + If-Match where available | Immutable object-version IDs are available from source provider |
| Cache | None by default | Stateless behavior and invalidation tests pass |
| First consumer surface | Library + CLI + local PDF viewer prototype | Browser test and packaged viewer are stable |
| First format adapters | PDF.js, DuckDB, Safetensors | Benchmarks change the ordering |

## External standards and precedent

- [RFC 9110 — HTTP Semantics, Range Requests](https://www.rfc-editor.org/rfc/rfc9110.html): Range is optional; clients must distinguish partial responses and cannot assume Accept-Ranges guarantees future 206 responses.
- [DuckDB HTTP(S) support](https://duckdb.org/docs/lts/core_extensions/httpfs/https): Parquet projection and metadata can avoid downloading unrelated data; CSV commonly requires full transfer.
- [DuckDB Parquet reader](https://duckdb.org/docs/data/parquet): projection/filter pushdown and row/page pruning.
- [PDF.js API](https://mozilla.github.io/pdf.js/api/draft/module-pdfjsLib.html): range loading, streaming, and prefetch are separate controls.
- [VL-64 Generic Byte Fabric](https://github.com/Kier73/VL-64/tree/main/experiments/byte_fabric): intention → source capability → bounded bytes → Ground → qualified operation → receipt.
- [Structural-Vision canonical contracts](https://github.com/Kier73/Structural-Vision/blob/main/docs/contracts.md): SourceRef, RepresentationRef, GroundSpec, ObserverIntention, ResourceVector, RealizerSpec, ObservationReceipt.
- [Structural-Vision DataGround](https://github.com/Kier73/Structural-Vision/blob/main/docs/data-ground.md): exact source-linked bounded byte windows and declared interpretations.
- [VL-I hosted model addressing](https://github.com/Kier73/VL-I/blob/main/docs/ADDRESSABLE_HOSTED_MODELS.md): pinned remote model/tensor coordinates and bounded reads.
- [E-CPU implementation-first documentation](https://github.com/Kier73/E-CPU/blob/main/docs/IMPLEMENTATION_FIRST_DOCUMENTATION.md): reconstructable contracts, source-backed evidence, and falsifiable next steps.

