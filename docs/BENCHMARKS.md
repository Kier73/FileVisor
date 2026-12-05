# FileVisor benchmark notes

## 2026-12-05 — First live range-vs-full comparison

**Fixture:** immutable CPython README.rst at commit c76d734c1dbcce724cb570a541688406c28ad347  
**Origin:** raw.githubusercontent.com  
**Runner:** GitHub Actions, Ubuntu, Python 3.12  
**Run:** [47563805519](https://github.com/Kier73/FileVisor/actions/runs/47563805519)

The benchmark compared the first 64 bytes returned by a validated HTTP range with the same prefix of a full GET response. It checked that both byte sequences and SHA-256 digests matched.

| Measurement | Range-first | Full body |
|---|---:|---:|
| Response-body bytes | 64 | 8,920 |
| Requests | 1 | 1 |
| Wall-clock time | 19.864 ms | 42.390 ms |
| Result equality | Pass | Baseline |
| Source revision | Strong ETag | Same ETag |

**Observed body-byte reduction:** 8,856 bytes, or 99.2825%.

The measurement excludes HTTP headers, TLS handshake bytes, TCP/IP overhead, and DNS traffic. Timings are a single-run observation and are not a performance guarantee. The fixture is a small text document, not a representative large-file workload.

## An important failed optimization

The first implementation called HEAD before every initial range read. On the same 8,920-byte fixture, that path used two requests and measured:

- Range path: 64 response-body bytes, 2 requests, 102.241 ms.
- Full path: 8,920 response-body bytes, 1 request, 17.879 ms.

The range path saved almost all body bytes but lost badly on latency because it paid an additional round trip.

This led to **range-first bootstrap**: issue the requested Range immediately. A valid 206 response already provides Content-Range total length, ETag, Last-Modified, media type, and the requested bytes. The first observation can therefore establish the source descriptor without a preceding HEAD.

After this change, the same fixture used one request for the 64-byte observation and measured 19.864 ms versus 42.390 ms for the full GET in the subsequent run.

## Interpretation

1. Selective transfer and low latency are separate objectives. A planner must price round trips as well as bytes.
2. Range-first is the default for an information request. HEAD remains available for explicit metadata-only inspection.
3. A range request can bootstrap source identity when the response contains revision metadata; weak and absent validators remain visibly weaker.
4. For large or high-latency sources, source-side query pushdown and format-aware index reads should outperform naive byte slicing.
5. This fixture validates the transport path, not a general claim that every format or server supports useful random access.

## Next benchmark

Use a larger immutable Parquet fixture and compare:
- full object GET;
- footer and row-group reads;
- column projection;
- predicate pushdown via DuckDB HTTPFS.

Measure exact response-body bytes and request counts where possible, plus wall-clock latency, time-to-first-row, peak memory, and equality against a full-download baseline.

## 2026-12-05 — Real-browser PDF.js range navigation

**Fixture:** Mozilla PDF.js test PDF, TAMReview.pdf, pinned at commit 256c7565e95eae51bb98d1c439cf8a020de2fa7b  
**Fixture size:** 674,629 bytes  
**Document length:** 23 pages  
**Consumer:** Chromium + PDF.js 4.10.38 through FileVisor's loopback gateway  
**CI run:** [47565663852](https://github.com/Kier73/FileVisor/actions/runs/47565663852)

The browser rendered page 1 and navigated to page 2. PDF.js used the custom PDFDataRangeTransport. All nine document GETs carried explicit Range headers and all nine local responses were HTTP 206.

| Measurement | Result |
|---|---:|
| Remote response-body bytes | 609,093 |
| Full object size | 674,629 |
| Bytes not transferred | 65,536 |
| Body-byte reduction | 9.714% |
| Remote range requests | 9 |
| Browser document GETs | 9 |
| Full-body GETs | 0 |
| Page navigation | Page 1 and page 2 rendered |

Observed ranges:

- bytes 0–65,535
- bytes 65,536–196,607
- bytes 196,608–262,143
- bytes 262,144–327,679
- bytes 327,680–393,215
- bytes 393,216–458,751
- bytes 458,752–524,287
- bytes 589,824–655,359
- bytes 655,360–674,628

This is a stronger end-to-end result than the raw HTTP benchmark: a real browser parser consumed a remote document through FileVisor's range interface, and the entire object was never transferred.

The reduction is modest because this particular PDF required most of its object structure to render its first two pages. That is useful evidence, not a failure to hide: PDF layout and cross-reference structure determine how selectively a document can be observed. The benchmark proves range correctness and avoids the final 65,536 bytes of transfer for this fixture and navigation path; it does not establish that all PDFs will have the same access pattern.

The test uses an immutable fixture and records the actual request headers and response statuses. It does not test every page, annotations, embedded media, or arbitrary PDF variants.


## 2026-12-05 — VL-I / VL-64 / E-CPU model-range bridge

**Fixture:** deterministic synthetic Safetensors shard with one 64-element BF16 tensor; not pretrained weights.  
**Integration:** FileVisor RemoteHTTPSource → FileVisorVLIHost → VL-I QualifiedPretrainedRangeMemory → VL-64 QualifiedShardNavigator → E-CPU page-backed retained ranges.  
**CI run:** [47566529936](https://github.com/Kier73/FileVisor/actions/runs/47566529936)

| Measurement | First tensor probe | Second identical probe |
|---|---:|---:|
| FileVisor remote range requests | 3 | 0 |
| Remote response-body bytes | 245 | 0 |
| Retained ranges available | 3 | 3 |
| Tensor probe result | verified | verified |

The second probe returned the same weight-backed normalization result and numerical error while making no additional FileVisor source request. E-CPU/VL-I served all three exact ranges from retained page-backed memory, preserving the original witness chain.

This verifies the cross-repository memory path and source-reuse behavior on a synthetic fixture. It does not claim a live download or inference benchmark against the full Qwen checkpoint. The actual hosted model source still requires a caller-supplied direct, revision-pinned shard URL with a strong ETag.


## 2026-12-05 — DuckDB Parquet query through FileVisor ranges

**Fixture:** synthetic 100,000-row Parquet file with three columns, 10,000-row groups, uncompressed payload column; generated deterministically in CI.  
**Query:** `SELECT sum(value) FROM read_parquet('filevisor://fixture.parquet') WHERE id < 1000`  
**Expected and observed result:** 999,000  
**Integration:** DuckDB Python + fsspec FileVisor filesystem + RemoteHTTPSource fake range origin.  
**DuckDB:** 2.0.1  
**CI run:** [47567200933](https://github.com/Kier73/FileVisor/actions/runs/47567200933)

| Measurement | Result |
|---|---:|
| Full Parquet object | 27,614,019 bytes |
| FileVisor response-body bytes | 196,671 bytes |
| Bytes avoided | 27,417,348 bytes |
| Transfer reduction | 99.288% |
| Explicit range requests | 5 |
| Exact FileVisor range receipts | 5 |
| Full-body GETs | 0 |
| Query result | 999,000 |

The query projects only the id/value columns and filters to the first 1,000 rows. DuckDB uses Parquet metadata, row-group statistics, and column projection while the fsspec adapter maps every random read through FileVisor. The unprojected 25+ MiB payload column and unrelated row groups are not transferred.

The test also verifies a strong source revision, a bounded 4 MiB cumulative budget, and one exact FileVisor ObservationReceipt per remote range. This is a synthetic fixture and a correctness/selectivity test, not a production throughput benchmark. Real Parquet files may have different row-group layout, statistics, compression, and query selectivity.

