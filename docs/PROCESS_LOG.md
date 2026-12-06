
 
## 2026-12-06 — Session 013: First observation ledger and explicit artifact retention

### Implementation

Added \`src/filevisor/artifacts.py\` and exported its public API. The first R1 slice connects observation receipts to the R0 journal while keeping source bytes in a separate, optional content-addressed store.

- \`ArtifactStore\` addresses objects by SHA-256, deduplicates identical content, enforces per-object and aggregate byte quotas, publishes complete objects by atomic rename, and verifies size and digest on every read.
- \`ObservationRecord\` binds a verified receipt to either no payload artifact or one exact retained byte window. The record itself has a canonical digest.
- \`ObservationLedger\` writes receipt metadata and optional object references as journal events. It does not place source bytes in journal frames.
- Retention is opt-in (\`retain=True\`); the default persists receipt metadata only.
- Reuse requires an exact matching source and revision pin. Strong pins are accepted by default; weak pins need an explicit option; unknown-strength pins are refused.

### Verification boundaries

The new tests cover content-addressed deduplication, corruption and missing-object refusal, quotas, metadata-only observations, selected-window retention, revision mismatch, weak/unknown validator behavior, and record tampering.

The artifact-store quota lock is thread-safe within one process, not a cross-process or distributed quota authority. Object retention is therefore a local single-writer primitive at this stage. Orphaned immutable objects can remain after a crash between object publication and journal append; this is safe because no journal record claims them, but reference-aware garbage collection remains future work.

### AlgoSolve assessment

AlgoSolve is not a runtime dependency for FileVisor. Its open-ended invariant taxonomy is a useful pattern for recording newly encountered refusal and recovery classes with explicit confidence/lifecycle, while MetaLoop's separation between sound logical deductions and heuristic hints reinforces a boundary FileVisor should preserve: a diagnostic suggestion must never become evidence that a source revision or retained observation is valid. Revisit this when FileVisor adds policy-driven recovery planning, not inside the byte store.

### Next frontier

Add tests that resume a journal in a fresh process, reconstruct the observation ledger from verified frames, and prove that retained windows are reused only after the runtime obtains a current source pin. Then define the interpreter snapshot contract and connect Parquet query state without conflating interpreter state with source retention.

 
## 2026-12-06 — Session 014: Observation extent consistency

Tightened the R1 receipt contract after reviewing the retained-window path:

- When a receipt declares `resources.bytes_read`, it must match the inclusive byte interval in its locator.
- When bytes are supplied to the ledger, their length must match that interval as well as the receipt's SHA-256 digest.
- These checks happen before the object store is mutated, preventing malformed receipt metadata from leaving an unreferenced retained object.
- Added a regression test proving the malformed interval is refused and the object store remains empty.
