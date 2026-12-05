# Hosted-model range bridge

## Purpose

FileVisor can supply exact remote Safetensors shard ranges to VL-I's existing pretrained range-memory pipeline. This is an adapter, not a new model interpreter.

The composed path is:

~~~text
VL-I model/index admission
        |
        v
VL-64 QualifiedShardNavigator
        |
        | exact shard + byte interval + purpose
        v
VL-I QualifiedPretrainedRangeMemory
        |
        | first observation
        v
FileVisorVLIHost
        |
        v
FileVisor RemoteHTTPSource
        |
        | HTTPS Range + strong ETag If-Match
        v
Pinned remote shard

VL-I / E-CPU retains the observed range as a page-backed object.
A later identical request is served from retained memory with its original
source witness, without another FileVisor network request.
~~~

## Admission requirements

The caller supplies:

- The model name and immutable model revision.
- The exact model index bytes (for example, the Safetensors index JSON).
- A mapping from index-admitted shard names to FileVisor RemoteHTTPSource instances.
- An explicit allowlist of origin hostnames.

Each registered shard URL must:

- use HTTPS on port 443;
- have no embedded credentials or fragment;
- use an explicitly allowlisted hostname;
- have a URL path containing the exact pinned model revision as a path segment;
- end in the exact shard filename admitted by the index;
- resolve only to public IP addresses through FileVisor's pinned transport;
- return a strong ETag for multi-range source consistency.

The adapter deliberately refuses redirects. A caller must register a direct endpoint already admitted under its own host policy. It does not silently follow a CDN redirect or reuse ambient credentials.

The adapter also enforces aggregate defaults of 16 MiB of accepted source bytes and 4,096 source requests across its registered shard set. Each RemoteHTTPSource retains its own per-source range, request, memory, timeout, and cumulative-byte ceilings. Both layers can be tightened by the caller.

## Composition

The integration test demonstrates the complete composition against a deterministic synthetic Safetensors shard:

~~~python
host = FileVisorVLIHost(
    model=model,
    revision=revision,
    index_raw=index_raw,
    shard_sources={"model-00001-of-00020.safetensors": source},
    approved_hosts={"example.org"},
)

memory = QualifiedPretrainedRangeMemory(
    model=model,
    revision=revision,
    index_raw=index_raw,
    upstream_host=host,
    approved_upstream_hosts=host.approved_host_labels,
    max_resident_bytes=400_000,
)

navigator = QualifiedShardNavigator(
    model=model,
    revision=revision,
    index_raw=index_raw,
    range_host=memory,
    approved_hosts=memory.approved_hosts,
)

result = navigator.small_numeric_probe()
~~~

The first probe acquires exact header and tensor windows from the remote shard. The second identical probe is served by VL-I's E-CPU-backed retained range memory; FileVisor's remote request count and transferred bytes do not increase.

## Provenance

For each original remote range, FileVisor records:

- source ID and source revision ID;
- strong revision-validator status;
- model name and model revision;
- shard name and exact byte coordinates;
- source total length and observation scope;
- payload digest and FileVisor ObservationReceipt digest.

A stable observer-host label includes the original hostname and a hash of the exact registered source URL. VL-I's retained witness chain records this identity and the payload digest. The FileVisor host object also retains the full FileVisor receipts in its own serializable record.

## Boundaries and limitations

- This bridge requires direct source URLs. Automatic Hugging Face model-page resolution, redirect following, and credential exchange are not implemented here.
- The model index is supplied by the caller; a future helper can fetch and pin this small metadata object through FileVisor.
- Only exact byte ranges of at most 65,536 bytes are admitted by this adapter.
- The strong ETag requirement is stricter than the general FileVisor viewer because model tensor windows may be combined across multiple reads and must refer to one exact shard revision.
- E-CPU/VL-I retention is caller-selected by composing the memory object; FileVisor does not create a generic persistent model cache.
- This bridge is read-only. It does not grant model mutation, execution, or remote write authority.

## Verified integration result

The pinned CI integration uses a deterministic synthetic Safetensors shard with one 64-element BF16 tensor (not pretrained weights). The first tensor probe required three FileVisor range requests and transferred 245 bytes. The second identical probe returned the same verified result with zero additional remote requests; E-CPU/VL-I served all three retained ranges locally.

See [benchmark notes](BENCHMARKS.md) and the [integration CI run](https://github.com/Kier73/FileVisor/actions/runs/47566529936). This validates the protocol and retention path, not full-checkpoint inference or live Hugging Face URL resolution.

