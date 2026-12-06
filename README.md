

## Headless runtime and resumable work

The long-term product is a headless I/O environment between applications/interpreters and remotely hosted information. Compatible interpreters use FileVisor-backed streams and virtual resource handles; they do not need a complete local copy of the source. A full download remains possible as an explicit export, while selected outputs, observations, derived indexes, and session checkpoints can be retained independently.

A resumable session preserves a verified lineage of intent, source revisions, observations, interpreter state, operation commits, and stream progress. On restart, FileVisor revalidates sources and current permissions, restores compatible interpreter state, and replays committed-but-undelivered results without repeating their effects. The checkpoint does not itself preserve remote bytes: selected evidence must be explicitly retained, or FileVisor must fetch it again. See [Headless Runtime, Durable State, and Recovery](docs/HEADLESS_RUNTIME_AND_RECOVERY.md).
