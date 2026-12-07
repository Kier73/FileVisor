
 
## 2026-12-06 — Session 016: Semantic operation ledger

Added src/filevisor/operations.py as the first R3 slice.

- Stable operation identities are derived from a namespace and idempotency key.
- The state machine is prepared -> committed -> published.
- Commit writes result bytes to the content-addressed artifact store and appends only the artifact reference to the journal.
- A repeated prepare with the same identity and descriptor is idempotent; reusing the key for a different descriptor is refused.
- Recovery verifies journal history and reconstructs operation state without calling an interpreter or executor.
- A committed result remains readable while publication is pending; publication is a separate journal transition.

Scope is deliberately limited to deterministic/pure operations. This ledger does not claim to make arbitrary external effects exactly-once. Effect owners must provide their own idempotency/commit authority.

The next integration test should kill a process after commit and before publication, reopen the journal in a fresh process, and prove that the committed result is returned without executing DuckDB again.


## 2026-12-07 — Session 017: DuckDB query commit boundary

The previous CI run completed successfully across all four jobs: unit tests, integration bridges, live HTTPS range smoke, and Chromium/PDF.js navigation.

The DuckDB bridge already performs bounded random reads and emits exact observation receipts, but those receipts were only held in the adapter's in-memory report. The interpreter checkpoint and operation ledger were not yet connected.

Added the first DuckDB query-session boundary:

- Explicit source-path dependencies are converted to revision pins before uncommitted execution.
- Only one parsed SELECT statement is admitted. The caller must explicitly assert determinism; volatile SQL functions and side-effecting UDFs remain the caller's responsibility and are not automatically proven absent.
- Backend fingerprint binds the DuckDB version and adapter schema.
- Result rows are encoded as canonical, typed JSON for supported scalar and nested values; arbitrary pickle/deserialization is deliberately avoided.
- Exact observation receipts acquired during the query are appended as separate operation-linked journal events before the result commit; source payload bytes remain outside the journal.
- The operation ledger commits the encoded result artifact before publication acknowledgement.
- A committed result is replayed from the artifact store without requiring a live DuckDB connection, re-reading source bytes, or re-entering the interpreter.
- A still-prepared operation requires the same intent, backend fingerprint, and freshly obtained source pins before it can be retried.

Important limit: this is not a DuckDB connection snapshot. It does not restore arbitrary in-memory catalog state, temp tables, transactions, UDF registrations, or running query operators. It restores the committed semantic result; uncommitted pure work may be retried only after dependency validation.

Next proof: use a real remote-backed Parquet fixture, commit a SELECT result, simulate process death before acknowledgement, recover the journal in a fresh ledger, and verify the second process returns the same result with zero additional source reads and zero query executions.
