

## Headless runtime and resumable work

The long-term product is a headless I/O environment between applications/interpreters and remotely hosted information. Compatible interpreters use FileVisor-backed streams and virtual resource handles; they do not need a complete local copy of the source. A full download remains possible as an explicit export, while selected outputs, observations, derived indexes, and session checkpoints can be retained independently.

A resumable session preserves a verified lineage of intent, source revisions, observations, interpreter state, operation commits, and stream progress. On restart, FileVisor revalidates sources and current permissions, restores compatible interpreter state, and replays committed-but-undelivered results without repeating their effects. The checkpoint does not itself preserve remote bytes: selected evidence must be explicitly retained, or FileVisor must fetch it again. See [Headless Runtime, Durable State, and Recovery](docs/HEADLESS_RUNTIME_AND_RECOVERY.md).


## Local compare-and-swap writable address space

`LocalFileCASAddressSpace` provides a bounded reference writer for controlled
local roots. It describes existing files with strong content-addressed
revisions, confines locators to the configured root, rejects symlinks and
reserved journal paths, and atomically replaces whole-file objects only when
the expected revision matches.

Each write requires a SHA-256 idempotency key. A durable per-operation journal
records prepared and committed states, allowing a retry to distinguish a
write that never happened from a crash after atomic replacement but before
journal commit. Replays with the same key and payload return the original
revision; reuse with a different payload is rejected. File and journal
replacements are flushed and fsynced.

This is the idempotent sink contract used by TEMP's capability-scoped durable
write coordinator. TEMP enforces the source-scoped WriteCapability; FileVisor
enforces root confinement, CAS, bounded whole-object replacement, and
sink-side idempotency.

**Limitations:** this adapter writes existing files only, replaces whole
objects, and is not a remote HTTP writer. Its lock coordinates cooperating
FileVisor writers; the configured root must be controlled so unrelated
processes cannot bypass the CAS protocol. It is a reference local adapter,
not a substitute for a production authorization service.


## Allowlisted HTTPS redirect resolution

Some model hosts expose an immutable repository URL that redirects to a
content-addressed object host. FileVisor can resolve that chain explicitly
without enabling automatic redirects in its range transport:

```python
from filevisor import RemoteHTTPSource, ResourceBudget, resolve_public_https_redirects

allowed_hosts = {"huggingface.co", "cdn-lfs.huggingface.co"}
resolved = resolve_public_https_redirects(
    IMMUTABLE_MODEL_OBJECT_URL,
    allowed_hosts=allowed_hosts,
    max_redirects=4,
)
source = RemoteHTTPSource(
    resolved.final_url,
    allowed_hosts=allowed_hosts,
    budget=ResourceBudget(max_bytes=1 << 20, max_total_bytes=1 << 30),
)
```

Every hop is independently checked for HTTPS, port 443, an exact allowlisted
hostname, and public DNS addresses. Redirects are bounded; loops, missing
locations, private-address targets, and unapproved hosts are refused. The
resolver performs HEAD requests only and does not download model weights.
Signed query strings are retained only in the in-memory final URL needed by the
subsequent range source; returned locators and redirect-chain evidence omit
query strings. The final object is still revision-pinned by
`RemoteHTTPSource.describe()` and its subsequent conditional range reads.
