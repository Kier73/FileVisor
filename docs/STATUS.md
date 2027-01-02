# FileVisor Component and Verification Status

This document preserves the component capability record, limitations, and verification history migrated from the root README. See [Implementation Plan](IMPLEMENTATION_PLAN.md), [Process Log](PROCESS_LOG.md), and [Benchmarks](BENCHMARKS.md) for historical details.

## Implemented Capabilities

- **Revision-pinned HTTP range transport (`src/filevisor/http_range.py`):** Bounded `HTTP 206 Partial Content` reads, `ResourceBudget` ceilings, strong-ETag validation, and allowlisted public HTTPS redirect resolution (`resolve_public_https_redirects`, `HEAD`-only, max hop bound, loop/private-IP refusal, query-string redaction in persisted evidence).
- **Loopback range bus and CAS writeback (`src/filevisor/range_bus.py`):** Revision-pinned range-bus server/client (`filevisor.range-bus-session`) and strong-ETag compare-and-swap PUT with idempotency journal and `409` concurrent vs. `412` stale classification (`filevisor.cas-writeback`).
- **Local compare-and-swap writable address space (`src/filevisor/writable.py`):** Bounded reference writer for controlled local roots with symlink and reserved-journal-path rejection, atomic whole-file replacement, SHA-256 idempotency keys, durable prepare/commit journal, and fsynced persistence. Serves as the idempotent sink contract for TEMP's durable write coordinator.
- **Headless runtime, sessions, recovery, and lineage (`runtime.py`, `sessions.py`, `recovery.py`, `lineage.py`, `journal.py`, `operations.py`):** Resumable session checkpoints, operation ledgers, and lineage verification.
- **Structural constraint composition (`src/filevisor/structural_constraints.py`):** Optional exact rational constraint analysis resolving sibling `In-Formation-Space-main/experiments/bsd-structural-transfer` when not pre-installed.

## Known Limitations

- `LocalFileCASAddressSpace` writes existing files only, replaces whole objects, and is not a remote HTTP writer.
- File locking in `LocalFileCASAddressSpace` coordinates cooperating FileVisor writers; the configured root must be controlled so unrelated processes cannot bypass the CAS protocol.
- `LocalFileCASAddressSpace` is a reference local adapter, not a substitute for a production authorization service.
- Optional DuckDB and Playwright integration tests skip cleanly when those optional packages are absent (`14 skipped` in the standard zero-dependency environment).

## Round-3 Verification Record (2027-01-02)

- `python -m pytest -q`: `154 passed, 14 skipped, 3 subtests passed` (`EXIT 0`).
- `capabilities/filevisor.range-bus-session.capability.json` and `capabilities/filevisor.cas-writeback.capability.json`: dual-validated under `vl.capability_conformance audit` (`0` rejected, `0` quarantined, strict LF, zero-float wire).
- `pyproject.toml`: defines `[tool.pytest.ini_options]` with `pythonpath = ["src"]` for zero-configuration local test discovery.
