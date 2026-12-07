# Implementation plan

## Phase 1–9 — Existing range-observation foundations

The earlier phases establish bounded HTTPS range access, source admission, observation receipts, PDF navigation, Parquet/DuckDB integration, and ecosystem bridges. Full-source export remains explicit.

## Phase 10 — Headless I/O runtime and durable recovery

Compatible consumers use FileVisor-backed streams and virtual resource handles rather than requiring complete local source copies. Detailed state and recovery design is in HEADLESS_RUNTIME_AND_RECOVERY.md.

### R0 — Append-only operation journal (implemented)

Canonical sequenced event frames, hash receipt chain, sparse logical-time index, verification, checkpoint boundaries, crash-safe resume, and observational replay. Replay never dispatches operations.

### R1 — Observation ledger and artifact retention (first slice implemented)

SHA-256 content-addressed storage with per-object and aggregate quotas. ObservationLedger writes receipts and optional references to the journal, never source payload bytes. Retention defaults off. Strong revision pins authorize reuse by default; weak pins require explicit opt-in; unknown pins never authorize reuse.

Remaining: reference-aware garbage collection, encryption/access control, expiry/deletion, and cross-process quota authority. Current quota lock is process-local.

### R2 — Interpreter session contract (first checkpoint slice implemented)

src/filevisor/sessions.py defines an immutable checkpoint envelope binding an opaque interpreter snapshot artifact to a journal checkpoint, interpreter/backend fingerprint, source revision pins, logical time, and transport/result cursors. Restore validates integrity and dependencies before returning snapshot bytes. It does not deserialize interpreter state or perform network revalidation; caller-supplied pins must come from fresh revalidation.

The DuckDB adapter now has a concrete query-result recovery path, not a connection snapshot. Committed SELECT results are stored as artifacts and can be replayed without reconstructing the in-memory DuckDB connection. Uncommitted work still requires a live compatible backend and fresh source pins.

Remaining: interpreter-owned state schemas and migrations; PDF session adapter; durable checkpoint discovery.

### R3 — Semantic operation/effect ledger (first pure-operation slice implemented)

src/filevisor/operations.py separates prepared, committed, and published states. Stable identities derive from namespace and idempotency key. Commit stores result bytes as an artifact and journals only its reference. Recovery reconstructs state without invoking the operation. A committed-but-unpublished result can be read and published again without backend re-entry.

This ledger is for deterministic operations only. It does not make external side effects idempotent; those require cooperation from the actual effect owner.

### R4 — Consistent session checkpoint and restore

Compose journal boundary, operation frontier, observation ledger, interpreter snapshot, source pins, artifact references, and stream cursors. Restore verifies before exposing runtime state, revalidates source revisions before new reads, and re-authorizes pending work.

### R5 — Headless I/O runtime API

Typed describe, read, stream, query, navigate, retain, checkpoint, resume, and export operations. Begin local/loopback and read-only. No arbitrary code execution or implicit remote writes.

### R6 — Crash/recovery fault matrix

Kill runtime/interpreter at every operation boundary and restart in a fresh process. Distinguish restored, replayed, revalidated, refetched, migrated, and refused state.

### R7 — Consumer adapters and proof

Demonstrate a Parquet query session checkpointed after result commit but before acknowledgement, then resumed in a fresh process. Reuse retained revision-valid ranges without fetching again; refetch explicitly when payload was not retained; refuse stale reuse when source revision changes.

### R8 — Multi-host lineage

Reuse E-CPU session lineage/CAS/quorum recovery substrate where appropriate. Prove local durable recovery and effect semantics before distributed recovery.

**Phase 10 gate:** Parquet crash/restart yields the same semantic result and receipt lineage, avoids duplicate committed execution, respects explicit retention, and accounts for revalidation/refetch.


## Phase 11 — Composed recovery cuts and obstruction diagnostics

- Capture the session snapshot and operation-ledger projection under one journal writer cut; bind both in a digest-checked recovery envelope.
- Verify that the journal prefix and independently reconstructed operation projection match the envelope before exposing restored state.
- Add an open-vocabulary obstruction vocabulary with observed/inferred/hypothesized confidence and lineage. Findings remain diagnostic; existing checkpoint, source-pin, artifact, and operation validators alone authorize recovery.
- Exercise journal-frontier drift, envelope tampering, source/backend obstructions, and process-boundary recovery. The next stronger proof is a genuine subprocess kill after a durable FileVisor commit but before publication.
