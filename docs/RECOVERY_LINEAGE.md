# Recovery lineage and current-head authority

## Why a second authority plane exists

A checkpoint digest proves integrity: it says the checkpoint bytes still match the digest that was recorded with them. It does not prove freshness. An older checkpoint can remain perfectly intact after a newer checkpoint has been sealed.

FileVisor therefore separates three questions:

1. **Integrity:** does this envelope and its referenced state verify?
2. **Compatibility:** do the backend and freshly revalidated source revisions still match?
3. **Freshness:** is this envelope the latest checkpoint authorized for this machine lineage?

The recovery envelope handles the first question and binds the journal/session/operation cut. Session restore handles backend and source dependency compatibility. Recovery lineage handles freshness.

## Current implementation

`RecoveryLineageHead` binds a machine identity, incarnation, owner term, membership digest, monotonic generation, journal sequence, exact predecessor head digest, and recovery-envelope digest.

`RecoveryLineage` seals a verified envelope as the next generation. It accepts an exact retry when a previous response was lost, but does not accept a different envelope from the same predecessor. A later generation must have a strictly larger journal sequence, which stops an old envelope from being promoted as a new generation merely because it was not previously sealed. Verification requires exact equality with the authority's current head; an older but otherwise valid envelope is stale.

`RecoveryLineageAuthority` is deliberately small:

- read the current head;
- compare-and-swap from an expected previous head to the next candidate.

`SQLiteRecoveryLineageAuthority` is a local reference implementation. It uses a serialized SQLite write transaction, fixed lineage metadata, `synchronous=FULL`, an append-only head history, and a digest-checked current-head row. It demonstrates monotonic advancement and concurrent-writer fencing within one authority database.

## Important limitation

The SQLite database is itself state. If it is restored to an earlier copy along with the checkpoint, it cannot know that a newer head once existed. The local implementation is only a rollback detector while the authority database remains intact and outside the rollback scope. Hashes detect inconsistent edits; they do not authenticate a malicious storage provider.

This implementation is not a distributed quorum, Byzantine consensus, a hardware monotonic counter, mTLS member authentication, membership reconfiguration, or a power-loss qualification across storage systems.

## Multi-host direction

E-CPU's `docs/RECOVERY_LINEAGE.md` provides the relevant production pattern: fixed membership, one durable vote per member/term/generation, strict-majority prepare and commit decisions, quorum read-high-water, and independent authority journals outside the checkpoint rollback scope. E-CPU's service design further binds member identities to mutually authenticated TLS identities and places authority journals in independently protected failure domains.

FileVisor intentionally does not depend on E-CPU at runtime. The authority protocol seam is the integration point for a later independently deployed quorum authority. The local SQLite backend remains suitable for single-host development, tests, and deployments that accept its stated rollback boundary.

## Restore order

A caller should:

1. Verify the recovery envelope and its journal/operation projection.
2. Verify that the envelope matches the current recovery-lineage head.
3. Revalidate source revisions and backend fingerprint.
4. Resolve and verify required retained artifacts.
5. Only then expose the opaque interpreter snapshot to the interpreter-specific restore adapter.

A failed lineage check is a refusal, not an invitation to select the newest-looking local file. Recovery diagnostics may explain the obstruction, but cannot grant freshness or permission.
