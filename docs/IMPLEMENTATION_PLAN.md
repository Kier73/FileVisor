# Implementation plan

## Phase 1–9 — Existing range-observation foundations

The earlier phases establish bounded HTTPS range access, source admission, observation receipts, PDF navigation, Parquet/DuckDB integration, and ecosystem bridges. Full-source export remains explicit.

## Phase 10 — Headless I/O runtime and durable recovery

The long-term runtime boundary is between applications/interpreters and remote information. Compatible consumers use FileVisor-backed streams and virtual resource handles rather than requiring a complete local source copy. The detailed state model, operation lifecycle, checkpoint envelope, recovery ordering, E-CPU precedent mapping, invariants, and test plan are specified in [HEADLESS_RUNTIME_AND_RECOVERY.md](HEADLESS_RUNTIME_AND_RECOVERY.md).

### R0 — Append-only operation journal (implemented)

- Canonical sequenced event frames, hash receipt chain, sparse logical-time index, verification, checkpoint boundaries, crash-safe resume, and observational replay.
- Replay yields verified records but never dispatches operations.
- Tests cover torn tails, altered frames, checkpoint identity, bounded frames, and continuation after recovery.

### R1 — Observation ledger and artifact retention (first slice implemented)

- \`src/filevisor/artifacts.py\` provides a SHA-256 content-addressed object store with bounded per-object and total-store quotas, atomic publication, and digest verification on every read.
- \`ObservationLedger\` appends receipt metadata and an optional artifact reference through the R0 journal. Journal events never embed observed source bytes.
- \`retain=False\` is the default. Selected byte windows are stored only when the caller explicitly passes \`retain=True\`; metadata-only observations remain recoverable as claims about past work, not as recoverable bytes.
- Retained windows can be resolved only against a matching \`RevisionPin\`. Strong revision pins are accepted by default; weak pins require explicit opt-in; unknown-strength pins are never accepted for reuse.
- Tests cover deduplication, no-retention behavior, retained-window recovery, receipt and record tampering, missing artifacts, quota enforcement, and stale/weak/unknown revision refusal.

Remaining R1 work: reference-aware garbage collection for orphaned objects, encrypted storage and access-control policy, retention expiry/deletion, and multi-process quota authority. The current quota lock is process-local; do not share one store between independent writers until a cross-process authority is added.

### R2 — Interpreter session contract

- Define create, observe/consume, snapshot, restore, and close lifecycle for format interpreters.
- Snapshot declares schema, interpreter/backend fingerprint, source dependencies, and retained-artifact references.
- Start with the DuckDB/Parquet adapter and one PDF navigation session; do not create a universal parser.

### R3 — Semantic operation/effect ledger

- Stable operation identities, prepared/committed/published phases, and semantic replay separate from transport duplicate handling.
- Start with pure deterministic operations. External side effects require idempotency/commit support from the actual effect owner.
- Tests kill the process after commit but before publication and prove the result is republished without backend re-entry.

### R4 — Consistent session checkpoint and restore

- Compose journal boundary, operation frontier, observation ledger, interpreter snapshot, source pins, artifact references, and stream cursors.
- Restore verifies before exposing runtime state, revalidates source revisions before new reads, and re-authorizes pending work.
- Refusal tests: modified/rolled-back checkpoint, stale source, changed backend, missing artifact, unauthorized pending operation, mismatched cursor/frontier.

### R5 — Headless I/O runtime API

- Expose typed operations for describe, read, stream, query, navigate, retain, checkpoint, resume, and export.
- Provide remote-backed handles to interpreters; preserve bounded reads, source-side query capabilities, and explicit result streaming.
- Begin local/loopback and read-only. No arbitrary code execution or implicit remote writes.

### R6 — Crash/recovery fault matrix

- Kill runtime/interpreter at every operation boundary and restart in a fresh process.
- Cover requester-only, receiver-only, and joint restart; ensure no duplicate committed effect, no lost result, no stale source reuse, and no unbounded refetch.
- Emit a recovery receipt distinguishing restored, replayed, revalidated, refetched, migrated, and refused state.

### R7 — Consumer adapters and proof

- Demonstrate a Parquet query session that is checkpointed after result commit but before acknowledgement, then resumed in a fresh process.
- Reuse retained revision-valid ranges without fetching again; if no payload was retained, refetch explicitly; if source revision changed, refuse stale reuse and replan.
- Add PDF and Safetensors sessions only after the shared interpreter contract is stable.

### R8 — Multi-host lineage

- Reuse E-CPU's existing session lineage/CAS/quorum recovery substrate where appropriate; do not invent a second quorum or transport protocol.
- Keep local durable recovery and effect semantics proven before distributed recovery.

**Phase 10 gate:** the Parquet crash/restart demonstration produces the same semantic result and receipt lineage, avoids duplicate committed execution, respects explicit retention, and accurately accounts for any revalidation/refetch.
