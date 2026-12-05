# Security model and current boundaries

## Threat model

FileVisor accepts a user-supplied remote URL and treats the remote server, response headers, body bytes, metadata, and format claims as untrusted. The first runtime is read-only. It does not execute remote code, write to remote services, forward browser cookies, or persist source bytes.

## Current network admission

The first HTTPS provider enforces:

- HTTPS only, port 443 only.
- Exact hostname allowlisting supplied by the caller; an intention cannot expand the allowlist.
- No URL userinfo or fragments.
- DNS resolution must return only globally routable addresses.
- The default transport resolves again immediately before connecting, validates all returned addresses, and connects to the selected IP address directly.
- TLS certificate validation and SNI use the original hostname, not the pinned IP.
- Redirects are refused. A redirect is not followed implicitly to another host or address.
- The default transport does not use ambient HTTP proxy configuration.
- Request timeouts, request-count ceilings, range-byte ceilings, and response-body limits.
- Accept-Encoding: identity; encoded representations are refused so byte offsets remain meaningful.
- Strong ETag + If-Match when available; response ETag and total object length are checked against the pin.
- HTTP 200 after a Range request is refused. The provider never treats a full response as a successful partial read.
- Only HTTP 206 with a matching Content-Range, body length, and optional Content-Length is admitted.

The socket connects to the exact public IP selected by the transport's resolver call. This avoids the classic gap where an application checks DNS, then a separate HTTP stack resolves the hostname again during connect. TLS still authenticates the hostname.

## Revision semantics

A strong ETag provides the first implementation's strong revision pin. Weak ETags, Last-Modified, or size alone do not establish an immutable source revision. The descriptor labels those as weak or unknown. The current range reader only sends If-Match for a strong ETag.

A source without a strong validator can still be observed, but a sequence of observations cannot claim strong cross-request snapshot consistency. Future source adapters may use immutable object-version IDs or provider-specific snapshot tokens.

## Evidence semantics

A verified range records:
- FileVisor source identity (a digest of the full URL; the displayed locator omits query parameters);
- revision identity and validator strength;
- exact inclusive byte coordinates and total length;
- SHA-256 of the returned bytes;
- response status and accepted byte count.

A range is not the complete source unless it covers byte zero through the final byte. A result derived from a partial range must not be represented as a whole-object result.

The receipt digest provides content integrity, not a digital signature, trusted timestamp, server authenticity beyond TLS, or proof that a remote provider computed an answer correctly.


## Local PDF gateway

The optional browser viewer is a separate read-only loopback service:

- It binds only to 127.0.0.1; non-loopback binding is refused.
- It exposes one source already admitted by the CLI, under a random per-process URL token. HTTP requests cannot register or change the remote URL.
- It validates Host and any supplied Origin against the exact loopback host/port.
- It does not enable CORS and returns same-origin resource policy, no-store, nosniff, no-referrer, and a restrictive CSP.
- It always serves the virtual resource as application/pdf; it never forwards an untrusted origin Content-Type such as text/html into the local browser origin.
- It refuses sources with unknown revision strength because a multi-range viewer cannot safely assemble one document snapshot from unversioned reads.
- It requires explicit single byte ranges and does not support full-body GET or multi-range requests.
- It has cumulative response-body byte and request ceilings.
- It is a local capability, not an authenticated multi-user service. Never bind it to a LAN interface or expose the tokenized URL to untrusted users.

The prototype loads PDF.js 4.10.38 and its matching worker from cdnjs. The PDF bytes are requested from the local FileVisor endpoint; they are not sent to the CDN. A packaged release should bundle the library and worker locally to remove this CDN dependency.

## Remaining risks and work

- **Credential support is not implemented.** Do not place long-lived secrets in URLs; query strings are omitted from displayed locators but remain in the in-memory request URL and may appear in external server logs.
- **Host allowlists are policy, not user identity.** A multi-user service must bind allowlists and credentials to authenticated principals.
- **HEAD-only metadata discovery is restrictive.** Some legitimate sources reject HEAD; add a bounded, explicit probe strategy with tests rather than silently weakening admission.
- **No redirect support.** If introduced, each hop must repeat scheme, host, address, port, TLS and credential policy checks.
- **No browser CORS layer.** Browser clients may be unable to read range headers unless the origin exposes them.
- **No parser isolation yet.** Format adapters must enforce independent decompression, nesting, allocation, CPU and wall-time limits.
- **No persistent cache.** This is deliberate; cache identity and invalidation need separate design and tests.
- **No source-side query execution.** DuckDB/Arrow and provider APIs will require explicit capability and trust contracts.
- **No remote write actions.** Any future side-effecting capability needs a separate authorization model and user confirmation.

## Operational recommendation

Use FileVisor only with sources the caller is authorized to access and hostnames the caller intentionally approves. Do not expose the initial CLI as an unauthenticated network service. Keep the local runtime loopback-only if an API is added.
