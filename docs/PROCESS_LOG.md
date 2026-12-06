
 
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
