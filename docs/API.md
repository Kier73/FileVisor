# FileVisor Observation API

## Purpose

The local Observation API is the general-purpose pipe between a computer and FileVisor. A consumer sends a bounded observation intention; FileVisor resolves the source under its host policy, acquires exact remote evidence, and streams the result and receipt back as NDJSON.

The first API is deliberately small and stateless. It does not keep a source registry, persist bytes, or execute arbitrary operations.

## Start the local service

~~~bash
filevisor serve --allow-host example.org --port 8765
~~~

The command prints a one-time bearer token. Treat it as a local secret. The service binds only to a loopback IP address; non-loopback binding is rejected.

Resource limits can be tightened at startup:

~~~bash
filevisor serve \
  --allow-host example.org \
  --port 8765 \
  --max-bytes 65536 \
  --max-total-bytes 4194304 \
  --max-requests 8 \
  --max-memory-bytes 2097152 \
  --max-concurrent 2
~~~

## Health

~~~bash
curl http://127.0.0.1:8765/v1/health
~~~

## Observe one remote interval

~~~bash
curl -N http://127.0.0.1:8765/v1/observe \
  -H 'Authorization: Bearer YOUR_LOCAL_TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{
    "url": "https://example.org/archive/data.bin",
    "offset": 0,
    "length": 4096,
    "intention": "inspect the first structural window",
    "memory_mode": "stateless"
  }'
~~~

The response is newline-delimited JSON:

1. **plan** — source identity, redacted locator, requested range, intention, memory policy, and budgets.
2. **evidence** — source revision, exact observed range, digest, and scope.
3. **result** — base64-encoded bytes for the exact observed interval.
4. **receipt** — a verifiable FileVisor ObservationReceipt with source/revision identity, evidence scope, and resource costs.

A consumer can process each line as it arrives. The service does not wait to materialize a complete remote file.

## Security boundary

- Loopback IP binding only.
- Bearer-token authentication using constant-time comparison.
- Explicit upstream hostname allowlist configured at server startup; clients cannot expand it per request.
- Host header must resolve syntactically to loopback; requests with an Origin header are refused.
- No CORS permission is emitted.
- Signed URL query strings, fragments, and userinfo are redacted from streamed provenance; a locator digest preserves stable identity.
- Request body is limited to 16 KiB.
- Default maximum four concurrent observations.
- Each observation inherits FileVisor's bounded bytes, total bytes, requests, memory, timeout, DNS/IP pinning, redirect refusal, and revision checks.
- Stateless mode is the only supported memory policy in this API version. No bytes are written to disk or retained after the request.
- The API is read-only. It does not execute source-provided code or expose write operations.

The bearer token is sent in the Authorization header, never in the URL. Do not expose this loopback service through a reverse proxy or public tunnel.

## Current limits

- One exact byte interval per request.
- No persistent source registry or cross-request session memory.
- No natural-language intent compiler; the intention field is descriptive metadata for this low-level operation.
- No MCP transport yet. This HTTP API is the stable local control/data boundary that a future MCP adapter can call without reimplementing source admission.
- Generated interactable schemas remain available through the inspect/classifier path; the API does not yet render those schemas into a browser UI.
