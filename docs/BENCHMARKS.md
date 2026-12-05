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
