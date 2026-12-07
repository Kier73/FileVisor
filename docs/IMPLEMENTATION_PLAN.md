# Implementation plan

## Phase 1–9 — Existing range-observation foundations

The earlier phases establish bounded HTTPS range access, source admission, observation receipts, PDF navigation, Parquet/DuckDB integration, and ecosystem bridges. Full-source export remains explicit.

## Phase 10 — Headless I/O runtime and durable recovery

Compatible consumers use FileVisor-backed streams and virtual resource handles rather than requiring complete local source copies. Detailed state and recovery design is in HEADLESS_RUNTIME_AND_RECOVERY.md.

### R0 — Append-only operation journal (implemented)

Canonical sequenced event frames, hash receipt chain, sparse logical-time index, verification, checkpoint boundaries, crash-safe resume, and observational replay. Replay never dispatches operations.

### R1 — Observation ledger and artifact retention (range reuse slice implemented)

SHA-256 content-addressed storage with per-object and aggregate quotas. ObservationLedger writes receipts and optional references to the journal, never source payload bytes. Retention defaults off. DuckDB query sessions now record exact byte-window receipts through this ledger, associate them with the consuming operation, and optionally retain the selected windows. A resumed FileVisor filesystem can load verified observation records, freshly discover the source revision, and assemble a requested range from matching retained windows. Strong revision pins authorize reuse by default; weak pins require explicit opt-in; unknown pins never authorize reuse. Missing or unretained windows are cache misses and are fetched again; corrupt objects or contradictory overlap fail closed.

Reference-aware garbage collection now has a dry-run-first local primitive and a subprocess crash test proving that an object published before its journal reference can be collected without removing the committed result or recovery snapshot. Destructive collection remains caller-coordinated and requires a complete catalogue plus global writer quiescence; the store cannot enforce either across processes. Remaining: encryption/access control, expiry/deletion, and cross-process quota/GC authority. Current quota lock is process-local.

### R2 — Interpreter session contract (first checkpoint slice implemented)

src/filevisor/sessions.py defines an immutable checkpoint envelope binding an opaque interpreter snapshot artifact to a journal checkpoint, interpreter/backend fingerprint, source revision pins, logical time, and transport/result cursors. Restore validates integrity and dependencies before returning snapshot bytes. It does not deserialize interpreter state or perform network revalidation; caller-supplied pins must come from fresh revalidation.

The DuckDB adapter now has a concrete query-result recovery path, not a connection snapshot. Committed SELECT results are stored as artifacts and can be replayed without reconstructing the in-memory DuckDB connection. Uncommitted work still requires a live compatible backend and fresh source pins.

Remaining: interpreter-owned state schemas and migrations; PDF session adapter; durable checkpoint discovery.

### R3 — Semantic operation/effect ledger (first pure-operation slice implemented)

src/filevisor/operations.py separates prepared, committed, and published states. Stable identities derive from namespace and idempotency key. Commit stores result bytes as an artifact and journals only its reference. Recovery reconstructs state without invoking the operation. A committed-but-unpublished result can be read and published again without backend re-entry.

This ledger is for deterministic operations only. It does not make external side effects idempotent; those require cooperation from the actual effect owner.

### R4 — Consistent session checkpoint and restore

The composed recovery envelope binds the session snapshot, operation projection, observation-record projection, and observation-use projection at one journal cut. Verification checks that consumed retained windows still resolve from their recorded artifact references against the checkpoint's source pins. Unused retained objects do not block recovery; missing/corrupt evidence that was actually reused does. DuckDB records source/revision and weak-pin opt-in metadata on reuse events.

### R5 — Headless I/O runtime API

Typed describe, read, stream, query, navigate, retain, checkpoint, resume, and export operations. Begin local/loopback and read-only. No arbitrary code execution or implicit remote writes.

### R6 — Crash/recovery fault matrix (first process-boundary cuts implemented)

The subprocess suite covers a hard kill immediately after durable PREPARED; after a retained observation is journaled while the operation is still PREPARED; after COMMITTED but before delivery; and after the idempotent sink accepts a result but before the PUBLISHED acknowledgement is journaled. The sink-retry cut proves that a stable operation ID lets a fresh process retry the same delivery without creating a second result object, then record PUBLISHED. The observation cut recovers receipt and artifact, matches them against a fixture pin representing fresh source revalidation, and completes the same operation without fetching the range again. Third processes verify PUBLISHED without backend re-entry. Journal unit tests separately cover torn suffix truncation.

Remaining cuts: artifact publication before the journal reference; a crash after the PUBLISHED event but before an upstream caller observes its acknowledgement; non-idempotent external sinks; repeated hard kills during restore/republication; a real remote validator change during the observation-recovery scenario.

### R7 — Consumer adapters and proof

The DuckDB adapter records operation-linked range observations and reuses retained windows only after fresh source revision discovery. Integration tests prove reuse for matching strong revisions and refetch for changed revisions. Observation-ledger tests cover partial-range stitching, exact logical path and source/revision matching, total-length agreement, weak-pin opt-in, unknown-pin refusal, missing-object cache misses, corrupt-object refusal, and conflicting-overlap refusal.

Remaining proof: run a full subprocess crash matrix at each observation/operation cut, and exercise the same refusal paths against a real remote server that changes validators or range behavior between sessions.

### R8 — Recovery lineage and current-head authority (local reference slice implemented)

FileVisor now has a digest-bound RecoveryLineageHead, a compare-and-swap authority contract, and a SQLite reference authority using serialized write transactions and synchronous FULL commits. RecoveryLineage seals each verified envelope as the next generation and admits restore only when the supplied envelope is the exact current head. Exact retries are idempotent; stale valid checkpoints and competing same-predecessor writes are refused. The head includes the envelope's journal sequence and terminal receipt. Sealing and verification require the envelope to match the verified journal and recovered operation projection; the next journal must contain the exact prior terminal receipt at the old frontier. This prevents both stale checkpoint promotion and a longer journal that diverges from the previously sealed prefix.

The SQLite authority proves local monotonic advancement and concurrent-writer fencing only while its database remains intact and outside the checkpoint rollback scope. It is not a quorum, remote identity protocol, or defense against rolling back/replacing the authority database itself. Production multi-host anti-rollback requires independently protected authority journals and a fixed-membership quorum; E-CPU's RECOVERY_LINEAGE design is the reference model, not a FileVisor runtime dependency.

**Phase 10 gate:** Parquet crash/restart yields the same semantic result and receipt lineage, avoids duplicate committed execution, respects explicit retention, and accounts for revalidation/refetch.


## Phase 11 — Composed recovery cuts and obstruction diagnostics

- Capture the session snapshot and operation-ledger projection under one journal writer cut; bind both in a digest-checked recovery envelope.
- Verify that the journal prefix and independently reconstructed operation projection match the envelope before exposing restored state.
- Add an open-vocabulary obstruction vocabulary with observed/inferred/hypothesized confidence and lineage. Findings remain diagnostic; existing checkpoint, source-pin, artifact, and operation validators alone authorize recovery.
- Exercise journal-frontier drift, envelope tampering, source/backend obstructions, and process-boundary recovery. The next stronger proof is a genuine subprocess kill after a durable FileVisor commit but before publication.


## Phase 12 — Observation lineage and authority hardening

- Bind observation receipt/use projections into the composed recovery cut so a resumed interpreter can identify which retained evidence it actually consumed.
- Add crash cuts around observation receipt persistence, artifact publication, operation commit, and result publication; test missing/torn/corrupt artifacts separately from source revision changes.
- Implement or integrate a separately deployed fixed-membership authority for quorum-backed current-head reads and compare-and-advance. Local SQLite is a development/reference implementation only.
- Qualify SQLite/authority crash durability and storage rollback assumptions on supported filesystems before making stronger durability claims.


### Artifact-store reference-aware collection

ArtifactStore now supports a dry-run-first mark-and-sweep pass. RecoveryEnvelope.referenced_artifacts() exports the snapshot, committed operation-result, and retained observation objects rooted by that envelope. A destructive sweep additionally requires an explicit complete-catalogue assertion and caller-confirmed quiescence across every process sharing the store. The implementation verifies every declared live object and refuses malformed catalogue entries before deletion.

This remains a caller-coordinated local-store operation: ArtifactStore's lock is process-local, and the store cannot independently prove that all journals, standalone checkpoints, envelopes, or writers were included. No automatic/background collection is performed.
