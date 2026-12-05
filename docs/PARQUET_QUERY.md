# Parquet queries through FileVisor

## Purpose

DuckDB is the qualified Parquet realizer; FileVisor remains the source and transport boundary.

The optional fsspec adapter in src/filevisor/integrations/duckdb.py exposes registered RemoteHTTPSource objects as read-only virtual files. DuckDB can then run ordinary SQL over a path such as filevisor://dataset.parquet while fsspec seeks and reads through FileVisor's bounded range API.

This avoids implementing a Parquet decoder or query optimizer inside FileVisor.

## Data path

~~~text
SQL intention
    |
    v
DuckDB Parquet planner
    | projection / predicate / row-group pruning
    v
fsspec FileVisorFileSystem
    | file-like seek/read
    v
FileVisorBufferedFile
    | exact [start,end) range
    v
RemoteHTTPSource
    | HTTPS Range + strong ETag If-Match
    v
Remote Parquet object
~~~

The filesystem performs a one-byte range bootstrap to discover the object length and strong source revision without an extra HEAD round trip. Subsequent reads use 64 KiB blocks by default, with no fsspec read-ahead cache or full-file materialization.

Every block passes through RemoteHTTPSource, which enforces the caller's host allowlist, pinned IP transport, revision preconditions, per-range limits, cumulative budgets, and response validation.

## Usage

Install the optional integration:

~~~bash
pip install 'filevisor[duckdb]'
~~~

Create a RemoteHTTPSource with an explicit source policy and register it under a logical path:

~~~python
import duckdb
from filevisor.http_range import RemoteHTTPSource
from filevisor.integrations.duckdb import create_filevisor_filesystem

source = RemoteHTTPSource(
    "https://data.example.org/pinned/dataset.parquet",
    allowed_hosts={"data.example.org"},
)

filesystem = create_filevisor_filesystem({"dataset.parquet": source})
connection = duckdb.connect()
connection.register_filesystem(filesystem)

rows = connection.execute("""
    SELECT category, sum(amount)
    FROM read_parquet('filevisor://dataset.parquet')
    WHERE event_date >= DATE '2026-01-01'
    GROUP BY category
""").fetchall()
~~~

The caller controls RemoteHTTPSource's resource budget. The default adapter block size is 65,536 bytes; larger block sizes are rejected. If fsspec requests a larger read, the adapter subdivides it into bounded FileVisor ranges. The filesystem retains an ObservationReceipt for each acquired range; inspect filesystem.to_dict() after the query to recover source identities, revision strengths, transfer totals, and evidence receipts.

## Guarantees and limits

- Read-only filesystem; writes and mutations are refused.
- Requires a known object size and a strong source revision validator for random-access queries.
- Uses the exact source range API; it does not bypass FileVisor policy through DuckDB HTTPFS.
- No full-file fsspec cache is enabled.
- A query may still read a large fraction or all of a Parquet object. Projection, row-group pruning, and predicate pushdown depend on file layout, row-group statistics, compression, and query shape.
- DuckDB/fsspec are optional dependencies. Core FileVisor has no dependency on either.
- The current integration test uses a synthetic multi-row-group Parquet file. It validates correctness and range reduction, not production throughput.

## Verification target

Compare the query result to a local full-file baseline and record:

- complete Parquet object size;
- FileVisor response-body bytes;
- range request count and coordinates;
- time to first result and total latency;
- peak memory;
- result equality;
- source revision and range receipts.

The important invariant is that DuckDB's random-access reads still pass through FileVisor's source identity, revision, evidence, and resource-budget boundary.

## Current synthetic verification

The CI fixture contains 100,000 rows, three columns, 10,000-row groups, and an uncompressed payload column. The query projects id/value, filters id < 1000, and returns sum(value)=999,000.

- Object size: 27,614,019 bytes.
- FileVisor response-body bytes: 196,671.
- Five explicit range requests; zero full-body GETs.
- 99.288% fewer response-body bytes than a full-object transfer.
- One exact ObservationReceipt per acquired range.
- A 4 MiB cumulative budget is enforced; the query completes below it.

This verifies the query adapter against a deterministic synthetic object. It does not predict transfer costs for every Parquet layout or query.

