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

