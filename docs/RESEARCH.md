# Research precedents and ecosystem fit

## Established precedents

### DuckDB HTTPFS and DuckDB-Wasm

- [HTTPFS overview](https://duckdb.org/docs/stable/core_extensions/httpfs/overview)
- [HTTP(S) partial reads](https://duckdb.org/docs/preview/core_extensions/httpfs/https)
- [DuckDB-Wasm](https://duckdb.org/docs/clients/wasm/overview)

DuckDB can query supported remote files over HTTP. Parquet metadata and HTTP range requests can restrict reads to selected columns and row groups; metadata-only queries can sometimes avoid table-data reads entirely. DuckDB-Wasm combines a virtual filesystem with Arrow-based interchange in the browser.

**FileVisor lesson:** make format-aware query planning a first-class capability. A raw byte-range reader alone is not a query engine. FileVisor now registers a read-only fsspec filesystem with DuckDB so its Parquet random reads still pass through RemoteHTTPSource, strong revision checks, budgets, and per-range receipts. A synthetic multi-row-group test transfers 196,671 of 27,614,019 bytes for a projected, filtered aggregate.

### Kerchunk and fsspec reference filesystems

- [Kerchunk documentation](https://fsspec.github.io/kerchunk/)
- [Kerchunk tutorial](https://fsspec.github.io/kerchunk/tutorial.html)

Kerchunk maps logical chunks in a virtual dataset to byte ranges and compression metadata in existing files. It can expose legacy scientific formats as virtual chunked datasets without rewriting the original data.

**FileVisor lesson:** separate logical addresses from physical source locations. A compact manifest or index can make a large remote object navigable.

### Zarr

- [Zarr documentation](https://zarr.readthedocs.io/)

Zarr organizes multidimensional data into independently addressable chunks and supports HTTP access patterns.

**FileVisor lesson:** the unit of acquisition should be the format's natural addressable unit, not an arbitrary fixed-size download.

### Apache Arrow Flight

- [Flight protocol](https://arrow.apache.org/docs/format/Flight.html)
- [Python Flight API](https://arrow.apache.org/docs/python/flight.html)

Arrow Flight provides RPC methods for discovering streams and metadata, then receiving typed Arrow record batches over a network stream. Its exchange method supports bidirectional application-specific streams.

**FileVisor lesson:** when a source can execute or expose a typed stream, use that interface rather than pulling raw files to the client.

### HTTP Range Requests

- [DuckDB's range-dependent remote reads](https://duckdb.org/docs/current/core_extensions/httpfs/s3api)

Range requests are widely useful but conditional. Servers, CDNs, signed URLs, CORS policies, and intermediaries can prevent or alter partial-read behavior.

**FileVisor lesson:** verify every response. Never infer that a partial read succeeded merely because a Range header was sent.

### Mozilla PDF.js

- [PDF.js FAQ on range loading](https://github.com/mozilla/pdf.js/wiki/Frequently-Asked-Questions)
- [PDF.js loading API](https://mozilla.github.io/pdf.js/api/draft/module-pdfjsLib.html)

PDF.js can render a remote PDF without loading the complete file when the server supports HTTP ranges and the document's internal structure permits efficient access. Its API exposes range chunk sizing and controls for streaming and automatic prefetch. Some PDFs have unfavorable object layouts and trigger much broader reads.

**FileVisor lesson:** this is a direct consumer-facing precedent for a remote file behaving like a local document. It also demonstrates that format layout determines whether selective access is actually possible.

### Model Context Protocol

- [Streamable HTTP transport specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

MCP offers a standard way for clients to discover remote tools and resources and exchange structured requests. It is a useful control plane for capabilities and intentions, not a substitute for an efficient bulk-data plane.

**FileVisor lesson:** keep control messages (intent, capability, plan, receipt) distinct from the data plane (range reads, query results, typed streams).

## Existing work in the active repositories

### VL-64

- [Generic Byte Fabric](https://github.com/Kier73/VL-64/blob/main/experiments/byte_fabric/README.md)
- [Goal-Directed Byte Navigation](https://github.com/Kier73/VL-64/blob/main/docs/GOAL_DIRECTED_BYTE_NAVIGATION.md)
- [Hosted Model Addresses](https://github.com/Kier73/VL-64/blob/main/docs/HOSTED_MODEL_ADDRESSES.md)

The Generic Byte Fabric already has intention-driven source capability selection, bounded acquisition, typed views, qualified operators, goal-directed navigation, and execution receipts. Hosted model addressing demonstrates a reproducible HTTP range read of a 10,240-byte Qwen embedding row from a pinned multi-gigabyte Safetensors shard.

**Reuse:** intention and goal contracts, byte-source semantics, bounded windows, host capability catalogue, and receipt concepts.

**Gap:** turn the research adapter into a robust consumer-facing remote-source service with strict streaming, cache, and user-facing lifecycle semantics.

### VL-I

- [Addressable Hosted Models](https://github.com/Kier73/VL-I/blob/main/docs/ADDRESSABLE_HOSTED_MODELS.md)
- [External Architecture Interpreter](https://github.com/Kier73/VL-I/blob/main/docs/EXTERNAL_ARCHITECTURE_INTERPRETER.md)
- [What a Glance Must Preserve](https://github.com/Kier73/VL-I/blob/main/docs/WHAT_A_GLANCE_MUST_PRESERVE.md)

VL-I separates source addressing, model/tensor interpretation, and causal context. It has executed trained models from external sources using bounded tensor requests, with independent numerical reference checks.

**Reuse:** source/model/causal address distinction, immutable model identity, tensor-coordinate resolution, and the observer-sufficiency stopping criterion.

**Gap:** generalize from model checkpoints to arbitrary consumer data and expose progressive results as a product.

### Structural-Vision

- [Canonical contracts](https://github.com/Kier73/Structural-Vision/blob/main/docs/contracts.md)
- [DataGround](https://github.com/Kier73/Structural-Vision/blob/main/docs/data-ground.md)
- [Tensor window streams](https://github.com/Kier73/Structural-Vision/blob/main/docs/tensor-streams.md)
- [Ecosystem roadmap](https://github.com/Kier73/Structural-Vision/blob/main/docs/ecosystem/roadmap.md)

Structural-Vision has immutable source and representation identities, task-specific intentions, multidimensional resource vectors, evidence-bearing receipts, bounded DataGround windows, and tensor streams that do not concatenate unbounded tensors. Its M2 roadmap explicitly leaves range-based data access unified with provenance as unfinished work.

**Reuse:** source/evidence/representation identities, observer loop, adaptive attention, receipts, and bounded stream semantics.

**Gap:** the remote range acquisition layer and its integration with the canonical provenance contracts.



### VL-I pretrained range memory

- [Pretrained range memory implementation](https://github.com/Kier73/VL-I/blob/main/src/vli/pretrained_range_memory.py)
- [VL-I range-memory tests](https://github.com/Kier73/VL-I/blob/main/tests/test_pretrained_range_memory.py)
- [VL-64 qualified shard navigator](https://github.com/Kier73/VL-64/blob/main/experiments/model_fabric/scaled_model_fabric.py)

VL-I already composes the VL-64 QualifiedShardNavigator with E-CPU's content-addressed page memory. Its QualifiedPretrainedRangeMemory accepts an upstream callback that must return an exact, digest-qualified shard interval under an admitted model, revision, index digest, shard, and purpose. It can then retain the original observation and serve later requests as pinned local derivations, preserving the original witness chain.

FileVisor now supplies that upstream callback through src/filevisor/integrations/vli.py. FileVisorVLIHost:
- accepts only caller-registered direct HTTPS shard URLs;
- requires the URL path to contain the pinned model revision and end in the shard admitted by the model index;
- requires the origin hostname to be explicitly allowlisted;
- acquires the exact requested interval through RemoteHTTPSource;
- requires a strong ETag-backed FileVisor source revision;
- records a FileVisor ObservationReceipt for each original shard range;
- returns the qualified exact-range response expected by VL-I.

The VL-I memory layer then retains only the ranges requested by the tensor navigator. A second identical tensor probe can be served from E-CPU's retained page memory without another remote source request.

This is the first complete bridge across all three research repositories: FileVisor supplies the remote source, VL-64 supplies the goal-directed shard navigator and range contract, VL-I supplies pretrained-model interpretation and qualified memory orchestration, and E-CPU supplies retained page objects. FileVisor does not reimplement any of those model-specific semantics.

### E-CPU DataGround and computational object storage

- [DataGround implementation](https://github.com/Kier73/E-CPU/blob/main/mailcpu/data_ground.py)
- [ComputationalObjectStore](https://github.com/Kier73/E-CPU/blob/main/mailcpu/computational_objects.py)
- [StructuralMemoryPageBacking](https://github.com/Kier73/E-CPU/blob/main/mailcpu/structural_memory_pages.py)
- [Transit byte objects design](https://github.com/Kier73/E-CPU/blob/main/docs/TRANSIT_BYTE_OBJECTS.md)
- [Any-data mathematical interpretation](https://github.com/Kier73/E-CPU/blob/main/docs/DATA_GROUND_001_ANY_DATA_MATHEMATICAL_INTERPRETATION.md)

This is a particularly close precedent for the generative-classifier and optional-memory portions of FileVisor.

E-CPU DataGround admits finite byte windows into an exact mathematical byte-vector domain, then lets a receiver select bounded lenses such as UTF-8, JSON, unsigned integers, opaque bytes, or IPv4 datagrams. Its candidate survey reports which installed lenses are structurally admissible but explicitly leaves interpretation unselected. A successful parse is evidence of decodability under a declared lens, not proof of the producer's intended semantics.

DataGround windows are limited to 65,536 bytes, a useful natural observation size for the first FileVisor classifier adapter.

ComputationalObjectStore provides immutable content-addressed manifests over an existing PageBacking, with bounded reads that resolve only intersecting pages. StructuralMemoryPageBacking supplies a host-bound, bounded page cache over structural-memory references. The store's put_bytes operation stores the bytes supplied to it; it does not automatically know how to fetch a remote URL.

**FileVisor lesson:** use DataGround as an optional candidate-interpretation layer over a verified observation window. If the caller explicitly enables retention and supplies an E-CPU ComputationalObjectStore, persist only that selected window as its own content-addressed object. Never imply that the unobserved remainder of the remote source was retained or verified.

FileVisor now has an optional adapter at src/filevisor/integrations/ecpu.py. It preserves the original remote source/revision/range in a wrapper around DataGround, leaves candidate selection to the caller, and optionally stores only the selected window through the supplied E-CPU store.

### In-Formation-Space and E-CPU

- [In-Formation-Space](https://github.com/Kier73/In-Formation-Space)
- [E-CPU](https://github.com/Kier73/E-CPU)

IFS contains partitioned tensor realization work with independently checked partial outputs. E-CPU supplies the more mature execution authority and distributed worker/fabric direction.

**Reuse later:** partitioned realization and authenticated remote workers, once a single-machine FileVisor path is measured and stable.

## Synthesis

The precedent landscape suggests a layered architecture:

1. **Control plane:** typed intention, capability discovery, plan, policy, receipts.
2. **Address plane:** logical file/record/tensor/page coordinates mapped to immutable source ranges.
3. **Acquisition plane:** HTTP ranges, object-store reads, query APIs, or provider streams.
4. **Interpretation plane:** format adapters and Structural-Vision observations.
5. **Realization plane:** DuckDB, Arrow, VL-64 operators, VL-I model adapters, or other qualified realizers.
6. **Presentation plane:** progressive typed outputs, navigation, and optional memory.

No single existing project covers all six. FileVisor should be the product-oriented composition layer, not a competing implementation of every layer.

## Questions for experiments

1. Which formats can produce a useful answer before complete sequential acquisition?
2. When is source-side query pushdown cheaper than client-side range reads?
3. How should a provider expose immutable revisions when it has only weak validators?
4. How should the planner account for round-trip latency versus transferred bytes?
5. What evidence is sufficient to reuse a cached observation across intentions?
6. How should a partial result communicate its exact scope to a consumer?
7. What is the smallest useful user experience: URL + question, file-like mount, or both?
8. Which operations should be purely read-only, and how should future write capabilities be authorized?
