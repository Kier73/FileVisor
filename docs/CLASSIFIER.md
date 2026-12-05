# Candidate interpretation and semantic inspection

## Purpose

FileVisor can expose an observed byte window to E-CPU's DataGround without deciding what the source intended. DataGround's candidate survey asks which installed, exact lenses can interpret the bytes under their own declared rules.

This is a first step toward generated concepts and interactable information. It is deliberately not an automatic universal file classifier.

A candidate marked structurally admitted means:

- the selected lens accepted the observed bytes;
- its mathematical interpretation satisfied its declared translation contract;
- the declared observation relation survived reconstruction or comparison.

It does **not** mean the producer intended that interpretation, that the whole remote object has that format, or that any resulting action is authorized.

## CLI

With the E-CPU source checkout available on PYTHONPATH:

~~~bash
PYTHONPATH=src:/path/to/E-CPU \
python -m filevisor inspect \
  https://files.example.org/metadata.json \
  --allow-host files.example.org \
  --offset 0 \
  --length 4096
~~~

The command acquires one bounded remote range, records source/revision/range provenance, surveys the installed candidate lenses, and emits a verifiable FileVisor observation receipt. It does not retain the bytes after the process ends.

To explicitly select one lens:

~~~bash
PYTHONPATH=src:/path/to/E-CPU \
python -m filevisor inspect \
  https://files.example.org/metadata.json \
  --allow-host files.example.org \
  --offset 0 \
  --length 4096 \
  --lens json
~~~

Supported initial E-CPU lenses are opaque bytes, big-endian unsigned integer, little-endian unsigned integer, UTF-8, exact JSON, and IPv4 datagram. The maximum DataGround window is 65,536 bytes.

## Interpretation protocol

1. FileVisor acquires and verifies an exact remote range.
2. The E-CPU adapter wraps that finite window while preserving the remote source ID, revision identity/strength, original source coordinates, total object length, source scope, and parent observation digest.
3. DataGround surveys candidate lenses. No candidate is selected automatically.
4. The caller may explicitly select a lens.
5. DataGround produces a typed interpretation and translation/observation comparison.
6. The adapter can re-verify the interpretation against the held window.
7. The FileVisor receipt continues to identify the original remote evidence, not merely the local byte buffer.

## Optional retained memory

If the caller supplies an E-CPU ComputationalObjectStore to the Python adapter, FileVisor stores only the selected observed window as a separate content-addressed object. The store may use an in-memory PageBacking or a caller-configured structural-memory backing.

This is explicit retention of evidence already acquired. It is not a mirror of the remote source. The wrapper records both scopes:

- remote source scope: for example, verified-range;
- stored observation window scope: full-object-content-verified, because every byte of that smaller stored window was retained and verified.

Without a supplied store, the adapter uses ephemeral inline DataGround memory. No default persistent cache is created.


## Generated interactable schema

When a lens is explicitly selected and verifies, the CLI also emits a declarative FileVisor interactable schema. Examples:

- JSON → read-only JSON tree with expand/collapse and JSON-pointer copy controls.
- UTF-8 → read-only text view with selection/copy controls.
- Integer → numeric value view.
- Opaque bytes → hex view with byte-range selection.
- IPv4 datagram → packet-field view.

The schema carries source identity, revision strength, original byte coordinates, source scope, and both parent/window digests. Controls are presentation-only. The schema always contains an empty operations list and authority.granted=false.

This is intentionally not generated executable code. It gives a consumer a safe, source-grounded interface representation while leaving actions to a separate qualified realizer and explicit authorization contract. A tampered or unverifiable interpretation is refused before a schema is emitted.

## Why candidate views do not become actions

A JSON object may be valid JSON and also valid UTF-8. A four-byte sequence may be a valid integer under two endian conventions. Structural validity alone cannot resolve the producer's intent.

FileVisor therefore separates:

- candidate interpretation;
- caller-selected interpretation;
- source-grounded facts;
- generated interface representation;
- authorized operation.

A future interactable can be generated from a selected, source-grounded interpretation, but the operation it exposes must still have a qualified realizer and explicit authority. A classification result never grants write or execution capability.
