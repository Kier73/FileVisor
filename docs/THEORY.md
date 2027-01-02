# FileVisor Theory and Design Architecture

This document preserves the headless I/O runtime model and architectural framing migrated from the root README. See [Headless Runtime, Durable State, and Recovery](HEADLESS_RUNTIME_AND_RECOVERY.md), [Architecture](ARCHITECTURE.md), and [Security](SECURITY.md) for the complete specifications.

## Headless Runtime and External Space as Memory

FileVisor serves as a headless I/O layer between applications or interpreters and remotely hosted information. Compatible interpreters operate on FileVisor-backed streams and virtual resource handles without requiring a complete local copy of the source. Full downloads remain available as explicit exports, while selected outputs, observations, derived indexes, and session checkpoints can be retained independently.

### Resumable Session Lineage

A resumable session preserves a verified lineage of:

1. Declared intent and resource budgets.
2. Source revisions (strong ETags, SHA-256 content digests, and redirect chains).
3. Bounded range observations and derived artifacts.
4. Interpreter state, operation commits, and stream progress.

On restart, FileVisor revalidates sources and current permissions, restores compatible interpreter state, and replays committed-but-undelivered results without repeating their effects. A checkpoint does not itself preserve remote bytes: selected evidence must be explicitly retained, or FileVisor must fetch it again under the pinned revision contract.

## Revision-Pinned Compare-and-Swap Contract

- **Read side:** Range reads bind to an immutable `RevisionPin`. If the remote source changes between `HEAD` / `describe()` and subsequent `HTTP 206` range fetches, the runtime fails closed (`SourceChangedError` / `HTTP 412`).
- **Write side:** `LocalFileCASAddressSpace` and the loopback range-bus CAS endpoint enforce root confinement, symlink rejection, expected-revision matching (`409` concurrent vs. `412` stale classification), SHA-256 idempotency keys, and fsynced prepare/commit journals.
- **Redirect boundary:** `resolve_public_https_redirects` checks every redirect hop explicitly for HTTPS, port 443, exact allowlisted hostname, and public DNS resolution using `HEAD` requests only, stripping signed query strings from persisted evidence.
- **Structural constraints:** `filevisor.structural_constraints` optionally composes exact rational constraint systems over source lineage using `structural_evidence.analyze_constraints` without modifying the core range-reading contract. See [Structural Constraint Observation](STRUCTURAL_CONSTRAINT_OBSERVATION.md).
