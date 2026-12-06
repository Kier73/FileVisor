

## 2026-12-06 — Session 012: FileVisor as a headless I/O environment

### Architectural direction

The product boundary was reframed from “range-based alternative to downloads” to a headless I/O operating environment between applications/interpreters and remote information. A compatible interpreter should consume remote-backed handles, bounded streams, logical navigation, or provider-side query results through FileVisor. The source remains remote and authoritative; full materialization is an explicit export, not the default.

### State and recovery synthesis

Inspected E-CPU's existing recovery implementations and contracts, including:
- `mailcpu/trajectory.py`: append-only sequenced frames, receipt chaining, sparse indexing, verified replay, checkpointed append boundary, and writer resume;
- `docs/PROCESS_CRASH_RECOVERY.md`: hard process termination after a committed effect but before publication, followed by fresh-interpreter restoration and semantic replay without backend re-entry;
- `docs/REQUESTER_PROCESS_RECOVERY.md` and `docs/NAVIGABLE_COMPUTATION_RECOVERY.md`: independent requester/receiver state, fresh transports, operation retry identity, route/evidence/DAG restoration, and refusal of modified checkpoints;
- `docs/COMPUTATIONAL_SESSIONS_AND_STATE.md`: immutable state objects, session lineage, predecessor checkpoint identity, compare-and-swap, and quorum-anchored current-state selection;
- `mailcpu/qualified_generated_ground.py`: exact-prefix reconstruction without contacting prior hosts or re-executing stored stages.

The synthesis separates source validity, observation retention, interpreter state, semantic operation commits, transport progress, and checkpoint lineage. A retry after commit but before publication must replay the committed result; an observation may be reused only when its source revision and digest still validate; an uncommitted operation may execute only after current admission. Exactly-once effects are not claimed unless the actual effect owner supplies durable idempotency/commit semantics.

### New durable design artifact

Added [docs/HEADLESS_RUNTIME_AND_RECOVERY.md](HEADLESS_RUNTIME_AND_RECOVERY.md), defining:
- the FileVisor headless runtime boundary and virtual I/O model;
- separate state planes and their recovery rules;
- proposed operation phases (proposed, admitted, observed, prepared, executed, committed, published);
- consistent checkpoint contents and restore ordering;
- explicit retention classes, distinct from full export;
- new invariants and phases R0–R8;
- a first falsifiable Parquet crash/restart demonstration.

Updated README, architecture, and implementation plan to make this the next construction phase.

### Important proof boundary

The E-CPU recovery work is a strong reusable precedent, but its current tests do not automatically prove FileVisor recovery, power-loss durability, malicious-storage authenticity, anti-rollback, or exactly-once arbitrary external side effects. FileVisor must implement its own adapter and fault tests while preserving those limits.

### Next implementation step

Implement R0: a FileVisor-native append-only journal with canonical event frames, sequence and receipt-chain verification, bounded replay, a durable checkpoint boundary, and safe resume. Keep replay observational until the operation/effect ledger is separately admitted. Then connect the observation ledger and interpreter session contract.
