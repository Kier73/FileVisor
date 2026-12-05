# Local PDF range viewer

## Purpose

The local viewer is the first consumer-facing vertical slice. It presents one remote PDF through a browser interface while the original document remains hosted at its source. The browser receives only the requested byte ranges through FileVisor; FileVisor does not write a complete local PDF copy.

## Run

From a FileVisor checkout:

~~~bash
PYTHONPATH=src python -m filevisor serve-pdf \
  https://files.example.org/report.pdf \
  --allow-host files.example.org \
  --port 8765
~~~

The command prints a tokenized URL bound to 127.0.0.1. Open that URL in the same computer's browser. Stop the server with Ctrl+C.

The server defaults to a 64 MiB cumulative response-body budget and 256 remote requests for the viewer session. These can be adjusted with --max-total-bytes and --max-requests. Each individual range is bounded to 1 MiB, and the browser viewer requests 64 KiB chunks.

## Data path

~~~text
Browser / PDF.js
      |
      | GET Range: bytes=start-end
      v
127.0.0.1 / random session token
      |
      v
LocalPDFRangeServer
      |
      | exact range intention
      v
RemoteHTTPSource
      |
      | HTTPS + pinned destination IP
      | If-Match when strong ETag exists
      v
Original remote PDF host
      |
      | HTTP 206 + Content-Range + bytes
      v
FileVisor verifies and returns only that interval
      |
      v
PDF.js renders requested page
~~~

The local gateway does not accept a URL from an HTTP request. The remote source and allowed hostname are fixed when the CLI starts. The gateway accepts only one explicit byte range per GET and returns 206 with the exact Content-Range. Full-body GETs, redirects, multiple ranges, and unknown-revision sources are refused.

## Browser implementation

The first viewer uses PDF.js 4.10.38 from cdnjs. It pins the API and worker to the same version and supplies a custom PDFDataRangeTransport rather than asking PDF.js to discover the network protocol itself.

The viewer first requests bytes 0–65,535. It derives total length and the local revision ETag from that 206 response, then passes the initial bytes to PDFDataRangeTransport. Every later requestDataRange(begin, end) becomes an explicit HTTP Range request for bytes begin through end-1. The adapter checks Content-Range, total length, body length, and the local ETag before returning bytes to PDF.js. If the ETag is strong, it is sent as If-Range; weak validators are handled by the FileVisor source provider.

The PDF.js loading options set:

- disableStream = true
- disableAutoFetch = true
- rangeChunkSize = 65536

This prevents PDF.js from issuing an initial unbounded GET or automatically prefetching the entire document while the user navigates pages. PDF.js is the specialized rendering/parser component; FileVisor supplies the explicit range transport, source revision checks, and evidence boundary.

The browser loads the PDF.js JavaScript and worker from cdnjs. The PDF document itself is requested from the local FileVisor origin, not uploaded to the CDN. A future packaged desktop/browser distribution should bundle the PDF.js library and worker locally so viewing does not depend on CDN availability.

## Local security boundary

- Binds only to 127.0.0.1; non-loopback binding is refused.
- Uses a cryptographically random path token per server instance.
- Checks the Host header against the loopback host/port.
- Rejects unexpected Origin headers.
- Does not enable CORS.
- Sets no-store, nosniff, no-referrer, same-origin resource policy, and a restrictive Content Security Policy.
- Silences request logging to avoid recording tokenized paths.
- Serves one read-only source; no arbitrary remote URL registration or write endpoint exists.
- Requires a source revision validator. A source without ETag or Last-Modified cannot safely support multiple range reads and is not exposed as a virtual PDF.
- Does not persist remote payload bytes.

The token is a local capability, not multi-user authentication. Do not expose this server beyond loopback or share its URL with untrusted parties.

## Current limitations

- Only a single PDF resource is served per process.
- Only explicit single byte ranges are accepted; suffix and open-ended ranges are not implemented yet.
- Source revisions with no validator are refused for multi-range viewing.
- Weak ETag / Last-Modified sources are supported with weaker consistency semantics; the browser ETag is marked weak.
- The viewer's API and worker are CDN-hosted for this prototype.
- No local persistent cache or derived page cache exists.
- No credential provider is implemented.
- Chromium browser automation now renders page 1 and page 2 of a pinned Mozilla PDF fixture through nine explicit Range GETs; no full-body GET occurs. This validates one PDF layout, not all PDFs. See docs/BENCHMARKS.md.

## Verification

The loopback gateway has unit/integration tests using a local HTTP client and deterministic remote-source responses. These verify range forwarding, ETag propagation, HEAD bootstrap, token routing, Host/Origin checks, rejection of unversioned sources, and refusal of non-loopback binding.

The next test is a browser-level end-to-end run with a small immutable PDF fixture, checking that page navigation issues bounded local Range requests and that the remote full-object response is never requested.
