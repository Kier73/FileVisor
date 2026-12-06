

## 10. Headless I/O runtime and recoverable sessions

FileVisor's longer-term boundary is a headless I/O operating environment between applications/interpreters and remote information. It owns source admission, intention planning, virtual/stream I/O, interpreter adapters, operation journaling, recovery, and explicit artifact retention. This is an architectural model, not a claim of POSIX compatibility, arbitrary process sandboxing, or a general-purpose kernel.

A session is a versioned lineage, not a process or socket. Its recoverable state composes intent/plan, source revision pins, exact observation receipts, interpreter state, execution journal, artifact references, and transport cursors. These planes have distinct validity rules: source reads must revalidate revision; retained observations may be reused only when revision and digest match; interpreter state must match its schema/backend profile; committed operations replay from the semantic ledger without re-entering the backend.

A checkpoint is a consistent cut across those planes, not a memory dump. Restore verifies the envelope and lineage, verifies retained artifacts, revalidates sources before new reads, reconstructs the interpreter under an admitted implementation profile, re-authorizes pending work, binds fresh transports, and replays committed-but-undelivered results. It never resurrects dead connections or treats a saved permission as current authority.

Retention distinguishes transient buffers, session cache, derived memory, selected evidence, interpreter checkpoints, and explicit exports. A checkpoint reference does not retain the referenced bytes by itself. The default remains no persistent source retention; complete materialization is an explicit export.

See [Headless Runtime, Durable State, and Recovery](HEADLESS_RUNTIME_AND_RECOVERY.md) for operation phases, checkpoint schema requirements, E-CPU recovery precedents, invariants, and the construction sequence.
