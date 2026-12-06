

## Phase 10 — Headless I/O runtime and durable recovery (new north-star phase)

The earlier phases establish remote observation and format-specific consumers. This phase turns those pieces into a reusable runtime boundary. Applications and interpreters should interact with remote-backed handles and streams rather than requiring a local download. Full export remains an explicit compatibility operation.

The detailed state model, operation lifecycle, checkpoint envelope, recovery ordering, E-CPU precedent mapping, invariants, and test plan are specified in [HEADLESS_RUNTIME_AND_RECOVERY.md](HEADLESS_RUNTIME_AND_RECOVERY.md).

### R0 — Append-only operation journal
- Adapt the E-CPU trajectory pattern: canonical sequenced frames, receipt chaining, sparse index, verification, replay, checkpoint boundary, and crash-safe append/resume.
- Journal replay is initially observational only; it must not execute arbitrary operations.
- Tests: truncation, reordered/altered frames, bad receipt chain, interrupted append, resume from verified boundary, rollback of an uncommitted suffix.

### R1 — Observation ledger and artifact retention
- Record exact source/revision/range/query identity and receipt references.
- Store selected observations as immutable content-addressed artifacts only under explicit retention policy.
- Tests prove no-retention mode writes no source payload; retained windows are invalidated/refused across revision changes; quotas are enforced.

### R2 — Interpreter session contract
- Define create, consume/observe, snapshot, restore, close, and export lifecycle for format interpreters.
- Snapshot declares schema, interpreter/backend fingerprint, source dependencies, and retained artifact references.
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

