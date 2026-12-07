
 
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


## 2026-12-07 — Session 018: cross-repository recovery synthesis and composed cuts

Reviewed the active repositories before extending FileVisor:

- E-CPU's NavigableComputationCheckpoint captures receiver/session state, requester cursors, evidence catalogue, retry identity, and a dependency DAG under one digest. Its PROCESS_CRASH_RECOVERY experiment hard-kills the original child after durable checkpoint publication and restores in a fresh interpreter. It distinguishes execution replay from delivery deduplication.
- E-CPU's computational-session work separates immutable state from mutable session lineage and current-state authority. A local digest detects modification, but does not establish freshness or anti-rollback.
- Algosolve's InvariantTaxonomy uses an open vocabulary, confidence/status lifecycle, and lineage-preserving refinement/merge/split. FileVisor adopts the open vocabulary and diagnostic lifecycle concept, not the solver or its adaptive routing.
- R-CPU reinforces that observations and evidence admission are separate from authority to mutate accepted state.
- E-CPU-Virtual-Processor reinforces that a persistent logical processor is distinct from its disposable host, and that a stable request identity returns the original receipt without repeating a transition.

Implemented the first composed recovery cut:

- JournalWriter.consistent_cut excludes concurrent appends/checkpoints while related state is captured.
- Operation ledger transitions share the journal writer lock, so the operation projection cannot lag or lead its journal event at the cut.
- RecoveryEnvelope.capture stores the interpreter session checkpoint and canonical operation-ledger projection against the same exact journal frontier.
- verify_against checks the journal prefix, terminal receipt/logical time, and independently reconstructed operation projection.
- RecoveryObstruction provides open-vocabulary diagnostics with observed, inferred, and hypothesized confidence plus lineage. Unknown exception classes remain hypotheses rather than being forced into a closed enum.
- Classification is diagnostic-only; it never authorizes source reuse, snapshot restore, operation replay, or publication.

Boundary: the envelope binds a session snapshot and operation projection. It does not yet establish an external current-head/anti-rollback authority, nor does it prove abrupt OS-process termination for FileVisor itself. E-CPU's subprocess harness is the model for that next proof.


### Verification correction — repeatable journal validation

The first composed-envelope CI run exposed an existing JournalReader lifecycle defect: verify() closed its persistent sparse-index file handle, so a second verification on the same reader raised an I/O-on-closed-file error. The new recovery verifier legitimately verifies the same prefix after OperationLedger.recover has already verified it. Changed verify() to open a short-lived index handle for each verification and added a regression proving repeated verification and subsequent frame iteration remain usable. The initial failure was isolated to this reader-handle lifecycle; integration bridges and live range smoke passed in that run.


## 2026-12-07 — Session 019: genuine FileVisor subprocess crash boundary

Added a subprocess-level recovery regression modeled on E-CPU's PROCESS_CRASH_RECOVERY experiment:

1. A child interpreter prepares a deterministic operation, records one backend entry, and commits its result artifact.
2. It captures the composed session/operation envelope at the durable journal frontier.
3. It atomically publishes and fsyncs the envelope and supervisor marker, then blocks before publication acknowledgement.
4. The parent hard-kills the child without graceful shutdown.
5. A fresh Python interpreter resumes the journal, reconstructs the operation ledger, verifies the envelope against the journal, validates the interpreter snapshot, and publishes the already-committed result.
6. The test asserts the result is identical and the backend-entry counter remains exactly one.

This is a process-death test over local durable files, not an in-process exception simulation. It does not claim power-loss durability, malicious-store authenticity, anti-rollback authority, or exactly-once behavior for arbitrary external side effects.


## 2026-12-07 — Session 020: revision-bound observation continuity

Closed the first evidence-continuity gap between the DuckDB random-access adapter and the observation/artifact ledger.

- DuckDB range observations now flow through ObservationLedger rather than a parallel receipt-only journal event. Each record remains metadata plus an optional artifact reference; payload bytes never enter the journal.
- Observation locators preserve the logical filesystem path, byte interval, and total source length so retained windows can be resolved without confusing different virtual paths over the same underlying source.
- Query-session retention remains explicit and disabled by default. When enabled, only the exact windows actually observed are retained.
- A resumed filesystem may load verified observation records and use them only after source revision discovery. Matching strong pins may reuse retained ranges; weak pins require explicit permission; unknown pins cannot authorize reuse.
- Reuse is recorded as an operation-linked journal event naming the exact source path, requested interval, and observation-record digests. This preserves provenance of what the query consumed.
- Missing/unretained windows are treated as cache misses and refetched. Corrupt artifacts or contradictory overlapping observations fail closed.

The first end-to-end regression runs the same Parquet query through a fresh filesystem and operation ledger after journal resume. It asserts equal semantic output, non-empty reuse lineage, and zero range requests from the resumed source fixture once its revision has been discovered. The test does not claim distributed cache coherence, power-loss durability, or reuse without fresh revision discovery.


## 2026-12-07 — Session 021: monotonic recovery-head authority

Added a separate authority plane for checkpoint freshness, following the recovery-lineage pattern examined in E-CPU without importing its runtime.

- RecoveryLineageHead binds machine identity, incarnation, owner term, membership digest, monotonic generation, journal sequence, exact predecessor root, and RecoveryEnvelope digest.
- RecoveryLineage seals only verified envelopes and advances by one generation. Exact retry returns the already sealed head; the previous envelope is refused once a later generation is authoritative. The journal sequence must strictly advance, so an older unsealed envelope cannot be promoted merely by presenting it after a newer seal.
- RecoveryLineageAuthority is a minimal read-head/compare-and-swap seam. SQLiteRecoveryLineageAuthority implements it with a transactional writer lock, synchronous FULL commits, fixed identity metadata, append-only head history, and digest validation.
- Concurrent writers from one predecessor cannot both advance the same local authority. A changed identity or owner term cannot silently reuse the database. A tampered stored history is refused.
- The local authority database is deliberately separate from the checkpoint and journal data planes.

Proof boundary: this establishes local CAS monotonicity while the authority database itself remains available and has not been rolled back. It does not establish quorum agreement, authenticated remote member identity, independent physical fault domains, power-loss guarantees on every filesystem, or resistance to restoring the authority database together with the checkpoint. E-CPU's fixed-membership strict-majority RECOVERY_LINEAGE protocol remains the appropriate reference for a future separately deployed authority service.


### Recovery-lineage continuity refinement

A follow-up review found that a larger journal sequence alone does not prove append-only continuation. The head now records both the prior journal sequence and terminal receipt. Seal/verify require a RecoveryEnvelope to match a verified JournalReader and OperationLedger projection, and the next journal must contain the exact previous terminal receipt at its sealed frontier. Added a fork test in which an internally valid but divergent journal has a higher sequence; the authority refuses it.


## 2026-12-07 — Session 022: retained-observation refusal matrix

Expanded the evidence-continuity proof around the positive reuse case.

- A requested window can be assembled from multiple retained observations; the returned lineage names every contributing observation-record digest.
- Reuse requires matching logical path, source identity, revision identity, revision strength, and (when recorded and known) total source length.
- Weak revision observations remain unavailable by default and become eligible only under explicit opt-in. Unknown-strength observations never become reusable.
- Missing retained objects produce a cache miss so the caller can refetch. Corrupt objects and contradictory overlapping bytes fail closed.
- A changed source revision integration test confirms the DuckDB adapter does not reuse old retained windows and instead performs fresh range reads.

The test suite now distinguishes an unavailable evidence object from a corrupted evidence object: the former is recoverable by re-observation, the latter indicates an integrity failure and is not silently bypassed.


## 2026-12-07 — Session 023: hard-kill recovery from PREPARED

Added a second process-death path at the earlier operation cut:

1. A child writes and fsyncs the PREPARED event and a journal checkpoint, publishes a supervisor marker, and blocks before entering the backend.
2. The parent hard-kills it and verifies no backend-entry counter exists.
3. A fresh interpreter resumes the exact checkpoint, reconstructs PREPARED state, repeats the same namespace/idempotency key/descriptor, and verifies that the identity remains stable.
4. The fresh interpreter enters the pure test backend once, commits the result artifact, and publishes the operation.
5. A third fresh interpreter reconstructs PUBLISHED state and reads the committed result while confirming the backend counter remains one.

This complements the committed-before-publication kill test: PREPARED state is retriable after dependency validation; COMMITTED state is not re-executed and only needs publication/delivery. Both tests remain local-process experiments, not proof of distributed external-side-effect exactly-once semantics.


## 2026-12-07 — Session 024: hard-kill recovery with retained observation before commit

Added a process-death test between observation acquisition and operation commit.

- The first process prepares an operation, explicitly retains one bounded byte observation, writes its receipt/artifact reference with the consuming operation ID, captures the journal cut, and blocks before backend entry/commit.
- The supervisor hard-kills that process after the durable marker appears.
- A fresh process reconstructs the still-PREPARED operation and observation record, verifies operation linkage, and resolves the exact retained bytes against a supplied strong current revision pin. The fixture pin represents a successful source revalidation; this particular test does not perform a network validator request.
- The fresh process completes and publishes the same deterministic operation from the retained evidence. A third process verifies PUBLISHED and the committed result; the backend-entry counter remains one.

This proves that observation evidence can be retained independently of an uncommitted operation and can survive process loss without conflating receipt metadata with payload retention. It does not yet prove artifact-store transaction atomicity if the process dies between the object rename/fsync and the journal event that references it; unreferenced content-addressed objects remain a possible orphan and require later cleanup/GC.


## 2026-12-07 — Session 025: observation dependencies in the recovery envelope

Promoted observation history from journal-only side data into an explicit part of the composed recovery cut.

- RecoveryEnvelope v2 records canonical projections of every observation receipt and every DuckDB observation-use event present at the checkpoint frontier. A legacy v1 envelope remains readable; it still receives strict runtime validation of any reuse events found in its journal.
- DuckDB reuse events now carry logical path/range, source identity, revision identity/strength, the exact contributing record digests, and whether weak revision reuse was explicitly opted into.
- RecoveryEnvelope.verify_against compares both projections with the verified journal, requires each use to name an operation in the recovered operation ledger, binds the use to a checkpoint source pin, and reconstructs the exact requested byte window from its cited observation records.
- A reused artifact missing from storage, corrupted, incomplete, tied to a different source revision, or lacking the required weak-pin opt-in blocks recovery. A retained observation that was recorded but never consumed does not block recovery merely because its artifact is unavailable.

The recovery verifier is now an evidence-dependency validator as well as a journal/operation consistency validator. The tests cover valid reuse, missing consumed evidence, and non-dependency of unused retained objects.


## 2026-12-07 — Session 026: delivery-before-acknowledgement crash cut

Clarified the meaning of PUBLISHED and tested the external sink boundary.

- `OperationLedger.publish` is documented as a durable acknowledgement that the caller's sink has accepted the committed result. It is not the sink operation itself.
- The stable `operation_id` is the sink idempotency key. `pending_publications()` returns COMMITTED work until the caller journals that acknowledgement. Retrying may invoke the sink more than once; safe at-most-once effects require sink-side deduplication.
- Corrected the original recovery worker to write the local result sink before appending PUBLISHED.
- Added a three-process crash test: the first process commits; the second process writes to a deterministic file sink and is hard-killed before the acknowledgement; the third process retries the same operation ID, confirms the exact same bytes already exist, then journals PUBLISHED; a fourth process verifies the published ledger and sink agree.
- The test records two sink attempts but exactly one stable result object and one backend execution. This is an idempotent sink demonstration, not a claim that arbitrary HTTP calls or other non-idempotent external effects are exactly once.


## 2026-12-07 — Session 027: reference-aware artifact collection

Added an explicit, dry-run-first collector for content-addressed objects left behind when artifact publication succeeds but the journal reference is never appended.

- ArtifactStore inventories only canonical two-hex shard directories and 62-hex object filenames. Symlinks, malformed names, and unexpected entries abort collection.
- Declared live roots are resolved and content-verified before any deletion is considered.
- RecoveryEnvelope.referenced_artifacts() enumerates this envelope's session snapshot, committed operation-result objects, and retained observation objects.
- A destructive collection requires both `catalog_complete=True` and `caller_asserts_quiescent=True`. Without those exact assertions, the call refuses to delete. Dry-run is the default.
- The collector returns structured candidate/deleted references and byte counts. It never decides that a caller-supplied partial catalogue is complete.

The remaining trust boundary is explicit: this does not create a global catalogue or distributed lock. The caller must enumerate every durable reference, including envelopes and checkpoints stored outside a journal, and prevent writers in every process from racing the sweep. This is a maintenance primitive, not an automatic background service.


### Artifact publication crash cut

Added a genuine subprocess cut after ArtifactStore.put has fsynced and published an object but before any journal event references it. A fresh process reconstructs the committed operation, captures a new recovery envelope, enumerates the envelope's session/result roots, and first dry-runs the collector. It then performs a caller-authorized sweep under the test's single-writer quiescent condition. The orphan is removed while the committed result and recovery snapshot still resolve. This tests the precise failure window between content-addressed object publication and journal reference append; it does not authorize sweeping when the reference catalogue may be incomplete or another process may be writing.
