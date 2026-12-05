# FileVisor process log

This is the chronological engineering record. Entries distinguish repository observations, decisions, hypotheses, implementation, and verification. New entries are appended; earlier records are not silently rewritten.

## 2026-12-05 — Session 001: repository reconnaissance and implementation boundary

### Request

Build FileVisor as the consumer-facing pipe for remotely hosted information. Create a detailed step-by-step plan in docs/, record context and process as work proceeds, reuse useful research from active repositories, and build/test continuously.

### Repository state observed

- Kier73/FileVisor contained the previously established product README, architecture note, and research precedent note; no runtime source tree or test suite was present.
- Kier73/VL-64 contains a substantial experiments/byte_fabric/ implementation, including sources.py, ground.py, navigator.py, extensions.py, active-observation experiments, and the compact vld.ObserverIntention contract.
- The byte-fabric README explicitly distinguishes source capture from execution authority; it already has a host-installed source/decoder registry and goal-directed qualified operations. Its source adapter supports explicit HTTPS host allowlisting and refuses redirects. It warns that DNS public-address filtering is not a DNS-pinning guarantee.
- Kier73/Structural-Vision exposes canonical contract definitions in docs/contracts.md and docs/data-ground.md; its Python package lives under src/structural_vision/. The contracts distinguish SourceRef, RepresentationRef, GroundSpec, ObserverIntention, ResourceVector, EpistemicStatus, RealizerSpec, and ObservationReceipt. Its DataGround admits exact finite byte windows with source-bound identity and keeps candidate interpretations unselected until an intention requires one.
- Kier73/VL-I contains real hosted model addressing and bounded tensor-window work. It demonstrates why generic byte transport must remain separate from model-family interpretation.
- Kier73/In-Formation-Space asks contributors to preserve durable context, distinguish observation/inference/hypothesis/verification, and make experiments reproducible.
- Kier73/E-CPU documents an implementation-first procedure: follow actual code, formalize its contract, record operational order, link tests, and make the next construction falsifiable.

### External precedent checked

- RFC 9110 confirms byte ranges are optional and that Accept-Ranges is advisory, not a guarantee. A valid partial response must be recognized as partial rather than confused with a complete representation.
- DuckDB's HTTPFS directly queries remote Parquet and can use metadata and ranges to avoid unrelated columns/row groups. Its documentation notes CSV commonly requires full download.
- PDF.js separates range loading, streaming, and automatic prefetch; its API is a useful consumer-facing rendering foundation, not proof that every PDF can be read with a small transfer.

### Decisions

1. Build an independent Python 3.11+ core with no mandatory runtime dependencies. Optional adapters can use existing specialized libraries.
2. Do not copy or fork the VL-64/Structural-Vision contract implementations into FileVisor. First build a small transport-neutral source/evidence contract; add optional bridges only after inspecting the exact current APIs and tests.
3. Start with verified HTTPS range reads, not a universal file interpreter. A correct byte provider is the first reusable substrate.
4. Refuse redirects in the first transport rather than silently follow them across hosts. Redirect support needs per-hop policy and destination pinning.
5. Use strong ETag + If-Match where available. Weak or missing validators must be represented as weaker revision consistency, never silently promoted to immutable identity.
6. Keep stateless mode as the default. No implicit disk cache.
7. Treat DNS resolution checks as defense in depth, not a complete SSRF solution unless the actual connection is pinned to the checked address.
8. Keep source bytes, interpreted structures, and derived results separate; preserve explicit completeness and epistemic scope.

### Verification state

- Repository and source documents were inspected through the connected GitHub integration.
- Standards and precedent were checked against current online documentation.
- No runtime code has been committed in this session yet.
- A container git clone attempt could not resolve github.com; therefore local checkout/testing through that route is unavailable in this environment. The next test path will be deterministic unit tests plus repository CI, with any limitation reported rather than hidden.

### Next actions

1. Commit this plan and log.
2. Implement the transport-neutral contracts.
3. Implement the bounded HTTPS range provider with strict response validation.
4. Add hostile-response unit tests and run them in CI.
5. Add progressive observer events and receipts.
6. Add a minimal CLI and quickstart only after the library contract is tested.


## 2026-12-05 — Session 002: executable remote-observation slice and ecosystem bridges

### Implemented

- Added the Python 3.11+ package under src/filevisor/ with no mandatory runtime dependencies.
- Added immutable source, revision, range, budget, event, and receipt contracts with canonical domain-separated SHA-256 identities.
- Added an HTTPS-only remote source provider. It requires explicit host allowlisting, rejects credentials/fragments/non-443 ports, filters non-public DNS answers, refuses redirects, and uses a custom HTTPS connection that connects to the selected IP while preserving the original hostname for TLS SNI and certificate verification.
- Added HEAD metadata discovery, strong ETag pinning with If-Match, identity content encoding, strict 206 / Content-Range / Content-Length / body-size validation, and typed refusal for ignored Range, stale revisions, malformed ranges, compressed responses, and resource-budget exhaustion.
- Added the progressive observer event sequence: plan → evidence → result → receipt. Result bytes travel separately from JSON metadata. Receipts self-verify.
- Added explicit scope distinction: a byte interval covering the complete object is complete-object; any smaller interval remains verified-range.
- Added a JSONL CLI for metadata inspection and bounded byte reads.
- Added optional bridges. The VL-64 bridge reuses experiments/byte_fabric/sources.capture_bytes and ground.ground_for_capture rather than copying their logic. The Structural-Vision bridge constructs the upstream canonical SourceRef, RepresentationRef, GroundSpec, ObserverIntention, ResourceVector, RealizerSpec and ObservationReceipt types.
- Added security documentation, implementation status in README/architecture, and separate core/integration CI jobs.

### Upstream source pins used by integration CI

- Structural-Vision: f46aa6ce1d17ea81d80d689d2b57f06b4b10d05c.
- VL-64: e3242bcf5cb51bd54b3b195f4b2148128169380d.

The bridge tests ran against these exact checkouts. Both passed: Structural-Vision source/intention/receipt identity round-trip and VL-64 partial capture → Generic Byte Ground.

### Test and correction record

- First core CI run exposed a classification issue: a server that ignored Range returned HTTP 200 with a body larger than the requested interval. The generic response-size guard raised PolicyError before the more precise RangeNotSupported condition. The guard order was corrected so HTTP 200 on a range request is refused as ignored Range, while the body remains bounded by the transport.
- The next core run passed 19/19 tests.
- Subsequent tests added full-object scope classification, mixed public/private DNS rejection, IP selection, content-length mismatch, missing Content-Range, and socket-level pinning/TLS-hostname assertions.
- The pinned-connection test initially failed only during test-double cleanup because the fake TLS wrapper returned a string without close(). The fake now returns a closable socket object. This was a test harness defect, not a production transport failure.
- Latest verified core run at commit 47fcc9584acee4c2cceba0b18da3b65e56fd4877: 26 tests passed; two optional integration tests were skipped in the core-only job because the external source checkouts were intentionally absent.
- Latest verified integration run at the same commit: two tests passed against the pinned upstream repositories.
- CI run: https://github.com/Kier73/FileVisor/actions/runs/47563686244.

### Remaining verification boundary

The core HTTP behavior so far is tested against deterministic fake HTTP responses. Socket address pinning and TLS hostname selection are separately unit-tested with a controlled socket double. This does not yet constitute a real external HTTP transfer. A dedicated live HTTPS range smoke job has now been added against a public raw GitHub fixture; its result is pending and will be recorded after CI completes.

### Architectural findings

1. The FileVisor transport/evidence contract is small enough to bridge to both upstream systems without a mandatory dependency or fork.
2. Structural-Vision's verified-range SourceRef is the correct identity for a FileVisor partial observation; its existing receipt then binds that evidence to an intention and realizer.
3. VL-64's Generic Byte Ground already distinguishes prefix capture from complete-source capture. The bridge preserves this exact scope and total length.
4. A strong ETag is useful for source revision consistency, but weak or missing validators must remain weak/unknown; they cannot be silently treated as immutable revisions.
5. A transport success is not a format interpretation. The current runtime deliberately stops at exact byte evidence; PDF, Parquet, Safetensors and adaptive interpretation remain later adapters.
6. DNS filtering alone is insufficient. The default transport now connects to the resolved public IP directly and uses the original hostname for TLS verification, avoiding a second hostname resolution in the HTTP connection path.

### Next actions

1. Confirm the live HTTPS range smoke result; correct any transport interoperability issues.
2. Add a reproducible range-vs-full-download benchmark harness and report actual transferred bytes.
3. Add one format-aware adapter, likely Parquet via DuckDB HTTPFS, with query correctness and byte-transfer measurements.
4. Add a consumer-facing PDF.js viewer integration as a separate presentation layer rather than a PDF parser in the core.
5. Continue revising this log and plan after each verified phase.


## 2026-12-05 — Session 003: live measurement and range-first optimization

### Live transport and benchmark evidence

A real public HTTPS origin was exercised by GitHub Actions using the FileVisor pinned-IP transport. The immutable CPython README fixture at commit c76d734c1dbcce724cb570a541688406c28ad347 returned a validated 206 for bytes 0–63 from an 8,920-byte object. The observed SHA-256 matched the independently computed digest.

The first range-vs-full benchmark used:
- 64 response-body bytes for the range;
- 8,920 response-body bytes for the full baseline;
- equal prefix bytes and SHA-256;
- 2 requests for range (HEAD + GET) versus 1 for full;
- 102.241 ms for the range path versus 17.879 ms for full in that run.

This was an important negative result: minimizing bytes did not minimize latency when FileVisor paid an extra round trip.

### Optimization made from the measurement

Changed the common path to **range-first bootstrap**:
- send the requested Range immediately;
- derive source size from Content-Range;
- derive revision metadata from the same 206 response;
- pin subsequent reads with If-Match when a strong ETag exists;
- retain explicit HEAD for metadata-only describe requests.

The observer and CLI read path now use range-first bootstrap. The benchmark and live smoke were updated to exercise that path.

The next immutable-fixture run measured:
- 64 range bytes versus 8,920 full bytes;
- 8,856 bytes saved (99.2825% body-byte reduction);
- one request for each path;
- 19.864 ms range versus 42.390 ms full in that run;
- identical range and full-prefix SHA-256.

This is one small-file, one-run observation, not a general latency claim. Exact measurements and caveats are in docs/BENCHMARKS.md. The result validates the range-first mechanism and makes request count an explicit planner cost.

### Additional consistency hardening

- Revision pins must equal the complete discovered pin; callers cannot downgrade a strong ETag pin to weak and suppress If-Match.
- Memory ceilings are enforced independently of transfer-byte ceilings.
- Weak ETag and Last-Modified metadata are checked against each range response.
- Sources without any revision validator receive session-local unknown revision IDs and permit only one range read per source session; multi-range assembly cannot silently claim a stable snapshot.
- Observation receipts now record revision strength.
- RangeObservation validates that complete-object scope is used if and only if the interval covers the entire object.

### Verification

At commit 351149aae701527e9dacdbca0795b58d8fa454c:
- core suite: 34 tests passed;
- pinned upstream bridge job: passed;
- live HTTPS range smoke: passed;
- live range-vs-full benchmark: passed.

The benchmark output is in the CI logs for run 47564033512 and summarized in docs/BENCHMARKS.md. An additional scope-consistency test has been added since that run and is awaiting its next CI result.

### Next construction direction

The transport has enough evidence to support a consumer-facing local range gateway. The next vertical slice should expose a registered remote source as a read-only loopback HTTP resource with:
- loopback-only binding;
- unguessable per-session resource token;
- strict Host/Origin checks;
- no arbitrary URL registration through the request path;
- range-only GET behavior;
- same revision and Content-Range validation as the core provider.

That gateway can become the substrate for PDF.js, allowing a browser viewer to navigate a hosted PDF through FileVisor while the full PDF remains remote. The gateway must refuse unversioned sources for multi-range sessions and must not add a cache by default.


## 2026-12-05 — Session 004: first consumer-facing local PDF range gateway

### Implemented

- Added LocalPDFRangeServer in src/filevisor/server.py. It binds only to 127.0.0.1 and exposes one pre-admitted remote source under a cryptographically random per-process path token.
- Added a read-only PDF.js viewer. It uses a pinned matching PDF.js 4.10.38 API/worker pair and requests explicit 64 KiB ranges with streaming and automatic prefetch disabled.
- Added the serve-pdf CLI command. The source URL and allowlisted hostname are fixed at process start; HTTP requests cannot submit or replace remote URLs.
- Browser Range requests are translated into the existing RemoteHTTPSource.read_range method. The gateway does not implement a second remote transport and does not persist a local copy.
- Added Host and Origin checks, no CORS, no-store/nosniff/no-referrer/same-origin headers, restrictive CSP, tokenized paths, single-range admission, and refusal of unknown-revision sources.
- Added separate per-range and cumulative source-byte budgets. The PDF viewer session defaults to 1 MiB maximum per range, 64 MiB cumulative response-body bytes, 256 requests, 2 MiB per-observation memory ceiling, and a 15-second request timeout.
- Added docs/LOCAL_VIEWER.md with the data path, run command, security boundary, dependencies, and current limitations.

### Test-driven corrections

- The first gateway CI run had one test failure because the test normalized all response header names to lowercase but asserted the CSP header with mixed case. The server response was correct; the assertion was corrected to lowercase.
- Added tests for remote range forwarding, strong ETag propagation, one-byte HEAD bootstrap, tokenized viewer route, PDF.js bounded-fetch settings, Host/Origin rejection, missing/multiple range refusal, unversioned-source refusal, and non-loopback binding.
- Added a cumulative byte-budget test and receipt accounting for bytes transferred.
- Latest verified core suite: 43 tests passed, 2 optional integration tests skipped in the core-only job.
- Separate integration job: 2/2 upstream bridge tests passed.
- Live HTTPS range smoke and range-vs-full benchmark passed.
- CI run: https://github.com/Kier73/FileVisor/actions/runs/47564433959.

### Current consumer behavior

The gateway is a useful prototype, not yet a release-ready PDF viewer. It supports a single explicit byte range per request, requires a revision validator for multi-range consistency, and uses a CDN-hosted PDF.js API/worker pair. It has not yet been tested in an automated real browser. The next gate is a browser-level test with a pinned PDF fixture that inspects the actual Range request sequence and proves the server never returns the full object implicitly.

### Architectural note

The local gateway confirms that FileVisor can serve as a virtual file provider to an existing consumer. PDF.js does not need to know about the remote origin, credentials, revision checks, or source-address translation. It sees a same-origin, read-only HTTP resource with standard Range semantics. FileVisor remains the navigator and evidence boundary; PDF.js remains the specialized document interpreter.


## 2026-12-05 — Session 005: E-CPU candidate interpretation and explicit retained observation memory

### Active-repository discovery

A renewed search across E-CPU found a more direct bridge than the generic execution/worker relationship previously recorded:

- mailcpu/data_ground.py: exact finite byte-window Ground, explicit DataLens interpretations, and candidate_views that reports structurally admitted lenses without selecting a meaning.
- mailcpu/computational_objects.py: content-addressed ComputationalObjectManifest and ComputationalObjectStore, with bounded reads that resolve only intersecting pages.
- mailcpu/structural_memory_pages.py: an existing host-bound page backing with a bounded four-page cache and measured regeneration/reuse retention policy.

This work is materially relevant to two original FileVisor goals: generated candidate interpretations and optional memory over observed data.

### Implemented E-CPU bridge

Added src/filevisor/integrations/ecpu.py:

- Builds E-CPU DataGround over a bounded window of at most 65,536 bytes from an already verified FileVisor observation.
- Wraps the Ground with the original remote source ID, revision ID/strength, byte coordinates, total object length, parent observation digest, and source scope.
- Exposes candidate_views without choosing a semantic interpretation.
- Allows the caller to select a typed E-CPU DataLens and independently verify the interpretation.
- If the caller supplies an E-CPU ComputationalObjectStore, persists only the selected observed window as a content-addressed object. It never fetches or claims to retain the unobserved remainder of the remote file.
- Without a store, the DataGround remains ephemeral inline memory.

Added integration tests for exact JSON candidate recognition, no automatic semantic selection, source-coordinate preservation, independent interpretation verification, and page-backed storage of only the selected window.

### Pinned upstream integration CI

Added E-CPU checkout at commit 32e7e84db8123277b5df2d7d567cbbdccdf4f8c6. The four cross-repository integration tests all passed:
- VL-64 capture-to-Ground;
- Structural-Vision source/intention/receipt identity;
- E-CPU candidate views and interpretation verification;
- E-CPU page-backed observation-window retention.

The integration job also emitted an upstream SyntaxWarning in E-CPU computation_dag.py for an invalid escape sequence; it did not affect these tests and was not modified from FileVisor.

### Additional security refinement

The loopback PDF gateway now always serves application/pdf rather than forwarding the remote origin's Content-Type. This prevents an untrusted source from returning text/html and being interpreted as active HTML on the localhost viewer origin. A test covers this boundary.

### Browser-test iteration

The first real Chromium run installed successfully but failed before document loading because Playwright's wait_for_function evaluates a JavaScript predicate, which the viewer's deliberately restrictive CSP blocks without unsafe-eval.

We did not weaken the CSP. Instead, the viewer now exposes render state through ordinary DOM data attributes, and the browser test waits using CSS selectors. The revised browser run is in progress. The test uses a pinned Mozilla PDF.js fixture and verifies that page navigation uses explicit local Range requests and transfers less than the full remote object.

### Latest verification snapshot

At the integration run triggered by commit 755419473f8f8ff602c159e6256fd770bfc64897:
- core suite: 47 tests passed (five optional integration tests skipped when upstream checkouts are absent);
- upstream integration suite: 5 tests passed (VL-64, Structural-Vision, two E-CPU DataGround tests, and inspect CLI);
- live range smoke and range-vs-full benchmark: passed;
- browser test: earlier CSP assertion failed as described; revised run pending.


### Browser protocol discovery: PDF.js default URL transport is not acceptable

The first real-browser attempt reached the local viewer and loaded the pinned PDF.js API and worker, but PDF.js's default URL transport issued a GET without a Range header. The gateway correctly returned 416 and the remote source counters remained at zero. This proved that setting disableStream and disableAutoFetch on getDocument({url}) was not sufficient to guarantee a range-only transport.

Rather than weakening the gateway or allowing an unbounded GET, the viewer was changed to use PDF.js's explicit PDFDataRangeTransport API:

1. Fetch the first 64 KiB with an explicit Range request.
2. Read total object length and the loopback revision ETag from Content-Range and ETag.
3. Pass the initial bytes into PDFDataRangeTransport.
4. Translate every subsequent PDF.js requestDataRange(begin,end) into Range: bytes=begin-(end-1).
5. Verify exact Content-Range coordinates, total length, response body length, and revision ETag before calling onDataRange.
6. Send If-Range only when the loopback ETag is strong; weak source validators remain checked by RemoteHTTPSource.

This is a better product boundary: PDF.js receives an explicit range transport rather than controlling the network policy. The gateway never needs to serve a full-body fallback. The custom transport and browser rerun are in the current CI sequence. The latest core and integration jobs pass; the browser job is still running.


## 2026-12-05 — Session 006: first real-browser end-to-end success

### Browser result

The custom PDFDataRangeTransport completed a real Chromium test against the pinned 23-page Mozilla PDF.js fixture:

- Fixture size: 674,629 bytes.
- Page 1 rendered and page 2 navigation rendered.
- Nine browser document GETs.
- All nine GETs carried explicit Range headers.
- All nine local responses were HTTP 206.
- Remote response-body bytes: 609,093.
- Bytes not transferred: 65,536 (approximately 9.714%).
- Full-body GETs: zero.

The exact ranges and caveats are in docs/BENCHMARKS.md. This is now a real consumer-path demonstration, not merely a mocked transport test.

### Browser integration corrections

The sequence of browser tests exposed and resolved three separate issues:

1. PDF.js's default URL transport issued an unbounded GET. The gateway correctly refused it. The viewer now supplies PDFDataRangeTransport and explicitly maps every request to a byte Range.
2. An early browser test used Playwright wait_for_function, which violates the viewer's restrictive CSP. The test now waits on DOM state attributes; the viewer logic is served as a same-origin viewer.js module, and script-src does not allow unsafe-inline.
3. A JavaScript Content-Range regex was over-escaped during source generation. The browser test caught the syntax error; the regex now uses the correct single escapes and validates exact start, end, total, and body length.

The loopback gateway also forces application/pdf rather than forwarding untrusted remote MIME metadata, preventing a remote text/html response from becoming active HTML on the local origin.

### Full CI verification

Run [47565663852](https://github.com/Kier73/FileVisor/actions/runs/47565663852) passed all four jobs:

- Core suite: 47 tests passed; five optional upstream integration tests are skipped when the checkouts are not present.
- Pinned upstream integration suite: 5 tests passed.
- Live HTTPS range smoke and range-vs-full benchmark: passed.
- Chromium PDF.js browser test: passed.

### What this establishes

FileVisor can now present a hosted PDF as a local, same-origin, read-only range resource to a real browser parser. The source remains remote; the browser receives the initial range and subsequent ranges required for navigation. Source revision checks, transfer budgets, and provenance remain in FileVisor rather than being delegated to PDF.js.

This is the first end-to-end consumer utility and a validated vertical slice of the broader virtual information interface.

### Next frontier

1. Re-run the browser test with explicit page-two status in the emitted benchmark record.
2. Bundle the pinned PDF.js API and worker locally for reproducible offline viewer startup.
3. Add a second document fixture with a different PDF object layout and compare observation costs.
4. Start the Parquet/DuckDB query-pushdown benchmark.
5. Extend the E-CPU candidate-lens bridge into source-grounded generated UI schemas, keeping capability/authorization separate from interpretation.

## 2026-12-05 — Session 007: first source-grounded interactable schema

### Why this follows the classifier

The E-CPU DataGround adapter can now establish that a specific lens is mathematically admissible and independently re-verify its interpretation. The next step toward the original "concepts into actionable interactables" idea is to translate a verified interpretation into a declarative UI description without generating executable code or granting capabilities.

### Implemented

Added src/filevisor/interactables.py and connected it to filevisor inspect:

- Explicitly selected JSON lens → read-only JSON tree with expand/collapse and JSON-pointer copy controls.
- UTF-8 → read-only text view.
- Integer lenses → numeric value view.
- IPv4 datagram → packet-field view.
- Opaque bytes → hex view with byte-range selection.
- Every schema includes original source ID, revision ID/strength, logical locator, source byte coordinates, source scope, parent observation digest, and selected-window digest.
- Every schema contains operations=[], read_only=true, and authority.granted=false.
- The schema is emitted only after E-CPU independently verifies the selected interpretation.
- A tampered interpretation is refused before schema generation.

The inspect CLI now returns candidate survey, optional explicit interpretation, verification result, read-only interactable schema, and FileVisor observation receipt.

### Architectural boundary

This is not yet a rendered user interface and not an action execution system. It is a stable, declarative description that a consumer UI can render. Controls are presentation-only (expand, select, copy); no network write, code execution, or external side effect is available.

Future actionable controls must bind to a separately admitted capability and qualified realizer, with explicit user authorization. Candidate interpretation alone must never grant authority.

### Verification pending

The next CI run will exercise:
- candidate survey without automatic selection;
- selected JSON interpretation and independent verification;
- interactable schema source/evidence preservation;
- empty operation list and denied authority;
- refusal of a tampered interpretation;
- inspect CLI JSON serialization.


## 2026-12-05 — Session 008: VL-I hosted-model range integration

### Repository discovery

VL-I's pretrained_range_memory.py already composes the VL-64 QualifiedShardNavigator with E-CPU's immutable page-backed range store. It exposes a strict upstream callback contract: the callback must return the exact admitted model/revision/index/shard/byte interval, a qualified original observer identity, payload bytes, digest, and no prior-cache disposition.

This was the missing connection point. FileVisor did not need to invent a model-specific tensor navigator or another memory store.

### Implemented adapter

Added src/filevisor/integrations/vli.py with FileVisorVLIHost:

- Accepts only caller-registered RemoteHTTPSource instances.
- Requires direct HTTPS URLs on port 443, explicit hostname allowlisting, the exact pinned model revision in the URL path, and the exact index-admitted shard filename.
- Refuses redirects (the caller must explicitly register a direct source endpoint).
- Acquires only the requested interval, bounded to 65,536 bytes.
- Requires a strong ETag-backed FileVisor source revision for multi-range model reads.
- Returns the exact qualified response expected by VL-I's QualifiedPretrainedRangeMemory.
- Creates a FileVisor ObservationReceipt for every original range, preserving source ID, source revision ID, model revision, shard, coordinates, total size, digest, scope, and resource costs.
- Uses a stable observer identity label containing the origin hostname and a hash of the exact registered source URL; the complete FileVisor source/revision identities remain in the adapter's receipt record.

Added docs/MODEL_RANGE_BRIDGE.md with admission rules, composition example, provenance, and limitations.

### End-to-end composition test

Pinned VL-I at 9ccd0efa3037da6f5709ffd0865a517a2f3c9a65 and added it to the optional integration job. The test uses a deterministic synthetic Safetensors shard (not pretrained weights) and composes the actual upstream implementations:

FileVisor RemoteHTTPSource -> FileVisorVLIHost -> VL-I QualifiedPretrainedRangeMemory -> VL-64 QualifiedShardNavigator -> E-CPU page-backed retained ranges.

The first small_numeric_probe obtains the exact shard header and tensor windows through FileVisor. A second identical probe is served from E-CPU retained memory. Assertions prove that FileVisor's request count and transferred bytes do not increase on the second probe, while the VL-I memory metrics report the corresponding retained-range reuse.

The full upstream integration job passed all six tests:
- VL-64 Byte Fabric capture bridge;
- Structural-Vision canonical identity/receipt bridge;
- E-CPU candidate interpretation and explicit page-store retention;
- E-CPU inspect CLI and verified interactable schema;
- VL-I qualified model range bridge and retained-memory reuse.

### Test-driven corrections

- First integration run found that the test imported HTTPResponse from contracts rather than http_range; corrected.
- Second run found an over-escaped raw regex in the fake test transport; corrected to match the actual Range header.
- The core-only test job correctly skips the optional VL-I bridge when VL-I/VL-64/E-CPU checkouts are absent. This avoids making optional research repositories mandatory runtime dependencies.

### Architectural result

The four-repository model path is now connected without copying their core algorithms:
- FileVisor owns network admission, source revision pinning, range budgets, and source receipts.
- VL-64 owns goal-directed shard navigation and qualified range contracts.
- VL-I owns model/index/tensor interpretation and the pretrained-range memory policy.
- E-CPU owns content-addressed page retention and local reuse.

Structural-Vision remains the generic observation/provenance layer. Its contracts are already bridged independently.


### Follow-up: aggregate budgets and measured VL-I reuse

The VL-I adapter now has its own aggregate defaults of 16 MiB accepted source bytes and 4,096 requests across its registered shards, in addition to each RemoteHTTPSource's per-source byte, request, memory, timeout, and revision limits. A test proves an over-budget tensor range is refused before any transport request.

The pinned integration suite now passes 7/7 tests. The VL-I bridge diagnostic reports:

- first probe: 3 FileVisor remote requests, 245 response-body bytes;
- retained ranges: 3;
- second identical probe: 0 additional remote requests;
- avoided upstream payload bytes on reuse: 245;
- both probes: WEIGHT_BACKED_NORMALIZATION_SLICE_VERIFIED.

The core-only suite exposed one more optional-dependency edge: the standalone VL-I host-budget test also imports the VL-64 index admission module. It is now skipped when that upstream checkout is absent, just like the full VL-I bridge test. The next CI run will verify the corrected core-only behavior.


## 2026-12-05 — Session 009: DuckDB Parquet reads through FileVisor

### Precedent and integration choice

DuckDB's Python client officially accepts registered fsspec filesystems. This gives FileVisor a way to expose its own source policy to a mature Parquet reader without using DuckDB HTTPFS directly (which would make its own network requests outside FileVisor's pinned transport).

The chosen path is a read-only fsspec filesystem whose file objects map seek/read calls to RemoteHTTPSource ranges.

### Implemented

Added src/filevisor/integrations/duckdb.py:

- Optional fsspec dependency, imported lazily.
- filevisor:// logical paths mapped to caller-registered RemoteHTTPSource instances.
- A one-byte range bootstrap discovers size and source revision without an extra HEAD.
- Read-only AbstractBufferedFile with 65,536-byte blocks and cache_type=none.
- Every fsspec read calls RemoteHTTPSource.read_range; no full-file cache or HTTP bypass.
- Random-access queries require a strong source revision validator.
- Writes are refused.
- Added the optional pip extra filevisor[duckdb], keeping DuckDB/fsspec out of the core dependency set.

Added docs/PARQUET_QUERY.md and registered the optional dependency in the ecosystem CI job.

### Integration test

The new DuckDB integration test generates a deterministic 100,000-row, multi-row-group Parquet fixture with a large unprojected payload column. It runs a filtered aggregate over filevisor://fixture.parquet through the custom fsspec filesystem and a fake HTTP range transport.

The test asserts the exact aggregate result, strong source revision, and that total response-body bytes stay below both the complete file size and a 4 MiB cumulative budget. It also verifies that all transport requests are explicit ranges.

CI run 47566909901 is currently exercising the new test. The measured range reduction will be recorded in docs/BENCHMARKS.md once the run completes.

### Design boundary

DuckDB remains the query planner and Parquet decoder. FileVisor owns source identity, revision pinning, range admission, budgets, and evidence. This is a local query engine over remote bytes, not remote SQL execution at the storage host. The adapter is intentionally optional and read-only.


### DuckDB fsspec protocol refinement

The first run with DuckDB/fsspec installed reached the new integration test and showed that DuckDB calls the filesystem's modified() method during Parquet discovery. The custom filesystem had not implemented it. Added modified() using the origin's Last-Modified value when available; otherwise it returns a stable epoch sentinel while source_id/revision_id remain the authoritative identity. The filesystem now also records a FileVisor ObservationReceipt for the one-byte bootstrap and every acquired range, exposed through filesystem.to_dict().

The next run will verify the complete query and receipt path.

### DuckDB integration result

The optional integration job installed DuckDB/fsspec and the synthetic Parquet query passed after adding the fsspec modified() implementation.

- Full Parquet object: 27,614,019 bytes.
- FileVisor response-body bytes: 196,671.
- Bytes avoided: 27,417,348 (99.288%).
- Explicit range requests: 5.
- Full-body GETs: zero.
- Query result: 999,000, matching the expected aggregate.
- One exact FileVisor ObservationReceipt is now retained per range and asserted by the test.

The test's 4 MiB cumulative budget would refuse a full-file read of the 27.6 MB fixture. The successful query therefore demonstrates actual Parquet projection and row-group/predicate selectivity through FileVisor's transport boundary, not merely a mocked query result.


### Full integration verification

Run [47567123023](https://github.com/Kier73/FileVisor/actions/runs/47567123023) passed all four jobs:

- Core: 50 tests discovered, 42 passed and 8 optional integration tests skipped.
- Pinned ecosystem integration: 8 tests passed, including DuckDB Parquet, VL-I model ranges, E-CPU interpretation/memory, VL-64, and Structural-Vision.
- Live HTTPS range smoke and range-vs-full benchmark: passed.
- Chromium PDF.js browser navigation: passed.

The Parquet test now asserts one exact FileVisor ObservationReceipt per remote range, as well as strong source revision and bounded transfer. The current result is the first working format-aware query path over the same remote source boundary used by the PDF and model integrations.


### Re-run with explicit receipt count and pinned DuckDB version

Run [47567200933](https://github.com/Kier73/FileVisor/actions/runs/47567200933) passed all four jobs again after the Parquet test began reporting its exact receipt count and DuckDB version.

- DuckDB 2.0.1.
- Five FileVisor range requests and five exact ObservationReceipts.
- 27,614,019-byte fixture; 196,671 response-body bytes; 27,417,348 bytes avoided.
- Query result 999,000.
- Core suite, all eight ecosystem integrations, live HTTPS range smoke, and Chromium PDF page navigation passed.


## 2026-12-05 — Session 010: provenance serialization and signed-URL hygiene

A review of generated interactables exposed a privacy boundary: a remote URL may contain a signed query token or userinfo. Even though the source object needs the original URL to make requests, user-facing receipts and generated UI should not repeat bearer material.

Implemented a shared safe_locator policy in contracts.py:
- strip URL userinfo, query, and fragment from serialized locators;
- preserve scheme, host, port, and path;
- attach SHA-256 of the original locator so identity can still be correlated without exposing the token.

Applied it to SourceDescriptor.to_dict, E-CPU DataGround provenance, and generated interactable schemas. The interactable uses the original locator digest supplied by provenance rather than hashing the already-redacted string. The CLI's describe/inspect outputs inherit the safe serialization.

Added tests that use a URL containing username, password, query token, and fragment and assert none appear in serialized output while the original locator digest remains correct. The E-CPU integration fixture also verifies that candidate survey and interactable output redact its signed query.


### Redaction verification

The next CI run ([47567639002](https://github.com/Kier73/FileVisor/actions/runs/47567639002)) passed:
- Core: 51 tests discovered, 43 passed and 8 optional integrations skipped.
- Pinned integration suite: 8/8 passed, including the signed-query redaction assertions in the E-CPU candidate and interactable path.
- Live HTTPS range smoke: passed.
- Chromium PDF navigation: still running at the time of this entry.


### Full redaction-and-adapter CI result

The browser job subsequently passed. Run [47567639002](https://github.com/Kier73/FileVisor/actions/runs/47567639002) is fully green across all four jobs: 51 core tests (43 passed, 8 optional skips), 8 pinned ecosystem integration tests, live HTTPS range smoke/benchmark, and real Chromium PDF.js navigation. This run includes URL credential/query redaction and the source-descriptor repr protection.


## 2026-12-05 — Session 011: the local pipe becomes a service

### Implemented

Added src/filevisor/api.py and filevisor serve.

The loopback-only Observation API accepts an authenticated POST /v1/observe with:
- a remote URL;
- a byte offset and bounded length;
- a descriptive intention;
- an explicit stateless memory mode.

It streams four NDJSON event types:
1. plan — source identity, redacted locator, intention, range, budgets;
2. evidence — pinned source revision and exact observation;
3. result — base64-encoded bytes for the observed interval;
4. receipt — verifiable ObservationReceipt.

The service has no persistent source registry or disk cache. The RemoteHTTPSource is constructed per request and released after the response. It binds only to a loopback IP, uses a generated bearer token, checks Host and rejects Origin, emits no CORS headers, limits request bodies and concurrent requests, and inherits the existing host allowlist, IP pinning, revision, and resource-budget rules. Error events do not echo exception strings or signed URLs.

Added docs/API.md with curl usage and the protocol/security boundary.

### Tests

Added tests/test_api.py covering:
- exact NDJSON event order and streamed payload;
- receipt reconstruction and verification;
- signed URL query redaction;
- bearer-token rejection;
- Origin rejection;
- refusal of unsupported persistent memory;
- health endpoint and non-loopback binding refusal.

The first API test run passed with the full core suite. Run 47567884039 reports 54 tests discovered, 46 passed and 8 optional skips; all eight pinned ecosystem integration tests and live HTTPS range smoke passed. Chromium PDF browser verification was still running at the time of this entry.

### Why this matters

FileVisor now has a general application-facing pipe, not only a CLI or PDF-specific gateway. A local program can express an exact observation request and consume a progressive, evidence-bearing stream without importing FileVisor's Python package. A future MCP adapter can call this stable local service rather than duplicating transport policy.

### Full API verification

Run [47567998346](https://github.com/Kier73/FileVisor/actions/runs/47567998346) passed all four CI jobs after the API and CLI integration:
- Core: 54 tests discovered, 46 passed and 8 optional skips.
- Ecosystem integration: 8/8 passed.
- Live HTTPS range smoke and range/full baseline: passed.
- Chromium PDF.js page navigation: passed.

The local NDJSON pipe is now exercised end-to-end over a real loopback HTTP server with a fake upstream range origin. It verifies authenticated stateless observation, streamed plan/evidence/result/receipt, receipt verification, signed-query redaction, and refusal of cross-origin or unsupported memory requests.

### Latest full-green revision

The latest revision, [47568107894](https://github.com/Kier73/FileVisor/actions/runs/47568107894), is fully green across core tests, all eight pinned ecosystem integrations, live HTTPS range smoke/benchmark, and Chromium PDF.js navigation. It includes the final loopback API security headers and README/plan updates.
