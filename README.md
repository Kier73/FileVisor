# FileVisor

**A navigator for information hosted elsewhere.**

FileVisor turns a remote resource into an addressable, inspectable, actionable information space without requiring the consumer to download or retain the complete original file.

A computer supplies an intention. FileVisor resolves that intention against a remote source, observes only the evidence needed, interprets it through qualified structures and operations, and streams useful results back to the requesting computer.

The source remains authoritative and hosted where it already lives. The consumer receives observations, derived values, navigable structure, and optional retained memory—not an obligatory local copy.

> **The pipe between intention and information.**

## What FileVisor is

FileVisor is a local-first client/runtime and source-navigation layer for remotely hosted information. It should make remote files feel addressable and useful as though they were available to the running computer, while preserving the distinction between a remote source, the bytes actually observed, an interpretation, and a derived result.

A user should be able to ask for a useful result from a URL, hosted document, dataset, model, or other supported resource. FileVisor should discover what can be known from metadata, select the least expensive qualified observation path, and stream the result as soon as it is justified.

## What FileVisor is not

- Not a conventional download manager.
- Not a mandatory mirror, synchronization service, or local replica.
- Not a universal promise that arbitrary formats can be interpreted without reading their bytes.
- Not an arbitrary-code execution environment.
- Not a replacement for the specialized mathematical and observation research in the Virtual Layer ecosystem.

Some bytes must cross the connection. The objective is to avoid transferring and storing bytes that are unnecessary for the requested result, and to avoid turning every remote resource into a complete local copy.

## Core loop

```text
user / application intention
            |
            v
      FileVisor client
            |
            v
  source discovery + admission
            |
            v
  metadata / range / query planning
            |
            v
  bounded remote observation
            |
            v
  structural interpretation
            |
            v
  adaptive refinement / realization
            |
            v
  streamed actionable result
            |
            v
  optional local memory or immediate use
```

## Design commitments

1. **Remote-first:** preserve the original source location; never require full download as the default.
2. **Intention-directed:** ask what result is needed before deciding what to read.
3. **Observe before interpreting:** keep acquired evidence separate from inferred meaning.
4. **Addressable:** represent resources by immutable revision, logical structure, and byte or semantic coordinates.
5. **Bounded:** make bytes, memory, latency, compute, and verification explicit resource dimensions.
6. **Adaptive:** acquire more evidence only when it can change the requested result or its confidence.
7. **Progressive:** stream useful partial results with their evidence scope and epistemic status.
8. **Source-faithful:** every result remains traceable to the exact source revision and observed ranges.
9. **Memory-optional:** support stateless operation, ephemeral working sets, and explicit retention of derived memory.
10. **Fail closed:** unsupported formats, ambiguous interpretations, stale sources, and unverifiable claims remain explicit.

## Initial source capabilities

The first source provider should support:

- HTTPS metadata discovery and bounded byte-range reads.
- Immutable source pinning using strong ETags where available, or an equivalent revision identity.
- Strict validation of partial responses and content ranges.
- Explicit refusal when a server ignores Range and returns a complete representation; no full-body fallback is accepted.
- A bounded in-memory working set; no implicit persistent cache.
- Host allowlists, caller-provided credentials, timeouts, and response-size limits.

A source that exposes a higher-level query or streaming interface should be used directly when it is more efficient than raw byte access. FileVisor should not force every source through HTTP Range.

## Initial formats

Prioritize formats where useful results can be produced from bounded observations:

1. PDF: page-oriented viewing and extraction using a range-aware reader such as PDF.js; document layout can still force broad reads.
2. Parquet: metadata, column projection, row-group pruning, predicate pushdown.
3. Safetensors: headers, tensor coordinates, and bounded tensor windows.
4. JSON: bounded structural inspection and explicitly scoped field extraction.
5. HTML: page structure, links, metadata, and targeted regions.
6. Plain text and line-oriented formats: progressive decoding and bounded search.

CSV and monolithic compressed formats need special treatment: they may require sequential reads or an index before efficient random access is possible.

## Ecosystem relationships

FileVisor is the consumer-facing pipe; it should compose existing research rather than duplicate it.

- [VL-64](https://github.com/Kier73/VL-64): compact intention contracts, byte fabric, bounded source acquisition, typed views, goal-directed navigation.
- [Structural-Vision](https://github.com/Kier73/Structural-Vision): source-linked observations, structural representations, predictive attention, uncertainty, and receipts.
- [VL-I](https://github.com/Kier73/VL-I): hosted model addressing, tensor interpretation, and description-native model operation.
- [In-Formation-Space](https://github.com/Kier73/In-Formation-Space): distributed realization and partitioned computation.
- [E-CPU](https://github.com/Kier73/E-CPU): execution authority, authenticated distributed workers, and durable realization.

The integration rule is composition by contract. Existing identities and evidence semantics remain authoritative.

## Run the first runtime

The core runtime is a standard-library Python package. It performs metadata inspection and bounded HTTPS range reads, includes a prototype loopback PDF.js range viewer, and has no implicit cache. The optional E-CPU adapter can explicitly retain selected observed windows when a caller supplies a page-backed store.

Run directly from a checkout:

~~~bash
PYTHONPATH=src python -m filevisor describe \
  https://files.example.org/archive.bin --allow-host files.example.org

PYTHONPATH=src python -m filevisor read \
  https://files.example.org/archive.bin \
  --offset 1048576 --length 4096 --allow-host files.example.org
~~~

The read command emits JSON Lines: plan, evidence, result, and receipt. The result includes base64 for the exact requested bytes. FileVisor requires an explicit hostname allowlist, HTTPS on port 443, public DNS addresses, and a valid partial response. Redirects and full-body fallbacks are refused. A strong ETag is bound with If-Match when available.

Survey candidate interpretations of a bounded remote window (requires the optional E-CPU source checkout on PYTHONPATH):

~~~bash
PYTHONPATH=src:/path/to/E-CPU python -m filevisor inspect \
  https://files.example.org/metadata.json \
  --allow-host files.example.org --offset 0 --length 4096
~~~

This reports structurally admissible candidate lenses without selecting a meaning. An explicit --lens json (or another installed lens) requests one interpretation. See [Candidate interpretation](docs/CLASSIFIER.md).

Open a remote PDF in a local browser viewer without downloading the whole document:

~~~bash
PYTHONPATH=src python -m filevisor serve-pdf \
  https://files.example.org/report.pdf \
  --allow-host files.example.org
~~~

The command prints a tokenized loopback URL. The viewer uses PDF.js with bounded range requests. See [Local PDF viewer](docs/LOCAL_VIEWER.md) for the security model and current limitations.



Run the tests without installing any optional dependency:

~~~bash
PYTHONPATH=src python -m unittest discover -s tests -v
~~~

The core intentionally has no mandatory runtime dependencies. Optional integration bridges live under src/filevisor/integrations/ and are activated only when the corresponding research repository is available in the Python environment.

## Current implementation status

The first executable slice now exists under src/filevisor/:

- immutable source/revision/range/receipt contracts;
- HTTPS-only, hostname-allowlisted range acquisition with DNS-to-socket IP pinning and TLS hostname verification;
- strong ETag + If-Match consistency where available;
- strict 206 / Content-Range validation and refusal of redirects or ignored Range requests;
- progressive plan, evidence, result and receipt events;
- JSONL CLI with describe, read, and bounded inspect commands;
- tokenized loopback PDF.js range viewer with a custom explicit Range transport;
- optional bridges tested against pinned VL-64, Structural-Vision, and E-CPU source revisions;
- an optional E-CPU candidate-lens adapter, with caller-controlled retention of only selected observed windows through its page-backed object store.

The current CI has separate core, pinned cross-repository, live HTTPS range-smoke, range-vs-full benchmark, and real-browser PDF.js jobs. The live benchmark validates one immutable text fixture; it is not a general performance guarantee. The PDF viewer is a prototype pending a fully passing browser-navigation run. Parquet, Safetensors, adaptive observation, generated interactables, and general memory/re-entry remain later phases; explicit E-CPU observation-window retention is the current memory bridge.

See the [implementation plan](docs/IMPLEMENTATION_PLAN.md), [process log](docs/PROCESS_LOG.md), [benchmark notes](docs/BENCHMARKS.md), [local PDF viewer](docs/LOCAL_VIEWER.md), [candidate interpretation](docs/CLASSIFIER.md), and [security model](docs/SECURITY.md) for the exact state and limitations.

## First milestone

Build a small, testable vertical slice:

1. Accept one HTTPS URL and a typed user intention.
2. Pin the remote representation and discover its size, validators, and range support.
3. Read a bounded metadata region and validate the response.
4. Interpret one supported format without materializing the whole file.
5. Stream a typed result with source identity, observed ranges, completeness, and resource costs.
6. Demonstrate that an unchanged source can answer a second intention without re-reading already retained evidence, when the caller enables memory.
7. Demonstrate that stateless mode retains no source bytes after the request.

The first benchmark should compare bytes transferred, peak memory, time-to-first-useful-result, total latency, and correctness against a full-download baseline.

## Status

Research-backed product architecture; implementation has not started. See [Architecture](docs/ARCHITECTURE.md) and [Research precedents](docs/RESEARCH.md).
