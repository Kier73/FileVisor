"""Read-only loopback HTTP range gateway for browser-based consumers.

The gateway exposes one already-admitted RemoteHTTPSource through a random
session path. It never accepts a remote URL from an HTTP request and refuses
sources without revision validators because a viewer may issue many ranges.
"""
from __future__ import annotations

import json
import re
import secrets
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from .contracts import (
    FileVisorError,
    PolicyError,
    RangeNotSatisfiable,
    SourceChangedError,
)

_VIEWER_JS = r"""const status = document.getElementById("status");
const pageInput = document.getElementById("page");
const pagesLabel = document.getElementById("pages");
const previous = document.getElementById("prev");
const next = document.getElementById("next");
const canvas = document.getElementById("pdf");
const context = canvas.getContext("2d");
let pdf = null;
let rendering = false;

let FileVisorRangeTransport;

async function renderPage(number) {
  if (!pdf || rendering) return;
  rendering = true;
  const pageNumber = Math.max(1, Math.min(pdf.numPages, number));
  pageInput.value = String(pageNumber);
  status.dataset.state = "loading";
  status.dataset.page = String(pageNumber);
  status.textContent = "Observing page " + pageNumber + "…";
  try {
    const page = await pdf.getPage(pageNumber);
    const viewport = page.getViewport({ scale: 1.35 });
    canvas.width = Math.ceil(viewport.width);
    canvas.height = Math.ceil(viewport.height);
    await page.render({ canvasContext: context, viewport }).promise;
    previous.disabled = pageNumber <= 1;
    next.disabled = pageNumber >= pdf.numPages;
    status.textContent = "Page " + pageNumber + " rendered";
    status.dataset.state = "rendered";
  } catch (error) {
    status.textContent = "Page observation failed: " + error.message;
    status.dataset.state = "error";
  } finally {
    rendering = false;
  }
}

try {
  const pdfjsLib = await import("https://cdnjs.cloudflare.com/ajax/libs/pdf.js/4.10.38/pdf.min.mjs");
  pdfjsLib.GlobalWorkerOptions.workerSrc =
    "https://cdnjs.cloudflare.com/ajax/libs/pdf.js/4.10.38/pdf.worker.min.mjs";

  FileVisorRangeTransport = class extends pdfjsLib.PDFDataRangeTransport {
    constructor(length, initialData, etag) {
      super(length, initialData, false, "remote.pdf");
      this.loadedBytes = initialData.length;
      this.etag = etag;
      this.controllers = new Set();
    }

    async requestDataRange(begin, end) {
      const controller = new AbortController();
      this.controllers.add(controller);
      try {
        const headers = { Range: "bytes=" + begin + "-" + (end - 1) };
        if (this.etag && !this.etag.startsWith("W/")) {
          headers["If-Range"] = this.etag;
        }
        const response = await fetch("./document.pdf", {
          method: "GET",
          headers,
          cache: "no-store",
          signal: controller.signal
        });
        if (response.status !== 206) {
          throw new Error("Range request returned HTTP " + response.status);
        }
        const match = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(
          response.headers.get("Content-Range") || ""
        );
        if (!match || Number(match[1]) !== begin || Number(match[3]) !== this.length) {
          throw new Error("Range response did not match the pinned document");
        }
        const chunk = new Uint8Array(await response.arrayBuffer());
        if (chunk.length !== Number(match[2]) - begin + 1) {
          throw new Error("Range body length did not match Content-Range");
        }
        this.loadedBytes += chunk.length;
        this.onDataRange(begin, chunk);
        this.onDataProgress(this.loadedBytes, this.length);
      } catch (error) {
        status.textContent = "Remote range failed: " + error.message;
        status.dataset.state = "error";
        throw error;
      } finally {
        this.controllers.delete(controller);
      }
    }

    abort() {
      for (const controller of this.controllers) controller.abort();
      this.controllers.clear();
    }
  };

  status.textContent = "Requesting the first verified range…";
  const firstResponse = await fetch("./document.pdf", {
    method: "GET",
    headers: { Range: "bytes=0-65535" },
    cache: "no-store"
  });
  if (firstResponse.status !== 206) {
    throw new Error("Initial range returned HTTP " + firstResponse.status);
  }
  const firstMatch = /^bytes 0-(\d+)\/(\d+)$/.exec(
    firstResponse.headers.get("Content-Range") || ""
  );
  if (!firstMatch) throw new Error("Initial response omitted a valid Content-Range");
  const totalLength = Number(firstMatch[2]);
  const initialData = new Uint8Array(await firstResponse.arrayBuffer());
  if (initialData.length !== Number(firstMatch[1]) + 1) {
    throw new Error("Initial range body did not match Content-Range");
  }

  const rangeTransport = new FileVisorRangeTransport(
    totalLength, initialData, firstResponse.headers.get("ETag")
  );
  const task = pdfjsLib.getDocument({
    range: rangeTransport,
    length: totalLength,
    disableStream: true,
    disableAutoFetch: true,
    rangeChunkSize: 65536
  });
  task.onProgress = progress => {
    if (progress.total) {
      status.textContent = "Observed " + progress.loaded + " of " + progress.total + " bytes";
    }
  };
  pdf = await task.promise;
  pagesLabel.textContent = "/ " + pdf.numPages;
  pageInput.max = String(pdf.numPages);
  previous.disabled = false;
  next.disabled = false;
  await renderPage(1);
} catch (error) {
  status.textContent = "Unable to open remote PDF: " + error.message;
  status.dataset.state = "error";
}

previous.addEventListener("click", () => renderPage(Number(pageInput.value) - 1));
next.addEventListener("click", () => renderPage(Number(pageInput.value) + 1));
pageInput.addEventListener("change", () => renderPage(Number(pageInput.value)));
""";

_VIEWER_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>FileVisor — Remote PDF</title>
<style>
:root { color-scheme: light dark; font: 15px system-ui, sans-serif; }
body { margin: 0; background: Canvas; color: CanvasText; }
header { display:flex; gap:.75rem; align-items:center; flex-wrap:wrap; padding: .8rem 1rem; border-bottom:1px solid #8886; }
header strong { margin-right:auto; }
button,input { font:inherit; padding:.35rem .6rem; }
main { display:grid; place-items:start center; padding:1rem; min-height:80vh; }
canvas { max-width:100%; height:auto; box-shadow:0 2px 18px #0003; background:white; }
#status { color:GrayText; font-size:.85rem; }
footer { padding: .75rem 1rem; color:GrayText; font-size:.8rem; }
</style>
</head>
<body>
<header>
  <strong>FileVisor · Remote PDF</strong>
  <button id="prev" disabled>Previous</button>
  <label>Page <input id="page" type="number" min="1" value="1" style="width:4.5rem"></label>
  <span id="pages">/ …</span>
  <button id="next" disabled>Next</button>
  <span id="status">Connecting to remote source…</span>
</header>
<main><canvas id="pdf"></canvas></main>
<footer>The original document remains hosted remotely. FileVisor requests verified byte ranges as needed; it does not create a local copy.</footer>
<script type="module" src="./viewer.js"></script>
</body>
</html>
"""


class LocalPDFRangeServer(ThreadingHTTPServer):
    """A single-source, loopback-only PDF range gateway."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, source, *, port: int = 0, host: str = "127.0.0.1"):
        if host != "127.0.0.1":
            raise PolicyError("The local viewer gateway must bind to 127.0.0.1")
        self.source = source
        self.source_size = (
            source.cached_descriptor.size
            if source.cached_descriptor and source.cached_descriptor.size is not None
            else source.observed_size
        )
        self.token = secrets.token_urlsafe(24)
        super().__init__((host, port), _RequestHandler)
        self.viewer_url = f"http://127.0.0.1:{self.server_address[1]}/{self.token}/"


class _RequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "FileVisorLocal/0.1"

    def log_message(self, format, *args):
        # Avoid logging tokenized paths or user-provided request data.
        return

    @property
    def _port(self) -> int:
        return int(self.server.server_address[1])

    def _authorized_origin(self) -> bool:
        port = self._port
        allowed_hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if self.headers.get("Host", "") not in allowed_hosts:
            return False
        origin = self.headers.get("Origin")
        allowed_origins = {f"http://127.0.0.1:{port}", f"http://localhost:{port}"}
        return origin is None or origin in allowed_origins

    def _path(self) -> str:
        return urlsplit(self.path).path

    def _base_path(self) -> str:
        return f"/{self.server.token}/"

    def _send_common_headers(self):
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cross-Origin-Resource-Policy", "same-origin")

    def _send_error_json(self, status: int, message: str, *, head: bool = False, extra=None):
        body = json.dumps({"error": message}, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self._send_common_headers()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body) if not head else 0))
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def _descriptor_for_head(self):
        source = self.server.source
        if source.cached_descriptor is None or source.range_read_count == 0:
            initial = source.read_range(0, 1)
            self.server.source_size = initial.total_length
        descriptor = source.describe()
        if descriptor.revision_strength == "unknown":
            raise PolicyError("PDF range viewing requires a source revision validator")
        return descriptor

    @staticmethod
    def _client_etag(descriptor) -> str:
        weak = "W/" if descriptor.revision_strength == "weak" else ""
        return f'{weak}"filevisor-{descriptor.revision_id}"'

    def do_HEAD(self):
        if not self._authorized_origin():
            self._send_error_json(403, "Local origin check failed", head=True)
            return
        if self._path() != self._base_path() + "document.pdf":
            self._send_error_json(404, "Resource not found", head=True)
            return
        try:
            descriptor = self._descriptor_for_head()
            self.send_response(200)
            self._send_common_headers()
            self.send_header("Content-Type", "application/pdf")
            size = descriptor.size if descriptor.size is not None else self.server.source_size
            self.send_header("Content-Length", str(size or 0))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", self._client_etag(descriptor))
            self.send_header("Content-Disposition", 'inline; filename="remote.pdf"')
            self.end_headers()
        except RangeNotSatisfiable:
            self._send_error_json(416, "Empty source cannot be range-viewed", head=True)
        except PolicyError as exc:
            self._send_error_json(409, str(exc), head=True)
        except FileVisorError:
            self._send_error_json(502, "Remote source metadata could not be established", head=True)

    def do_GET(self):
        if not self._authorized_origin():
            self._send_error_json(403, "Local origin check failed")
            return
        path = self._path()
        if path == self._base_path():
            self._serve_viewer()
            return
        if path == self._base_path() + "viewer.js":
            self._serve_viewer_js()
            return
        if path != self._base_path() + "document.pdf":
            self._send_error_json(404, "Resource not found")
            return
        self._serve_range()

    def _serve_viewer(self):
        body = _VIEWER_HTML.encode("utf-8")
        self.send_response(200)
        self._send_common_headers()
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'self' https://cdnjs.cloudflare.com; "
            "worker-src 'self' blob: https://cdnjs.cloudflare.com; connect-src 'self'; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src data:; "
            "object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        )
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve_viewer_js(self):
        body = _VIEWER_JS.encode("utf-8")
        self.send_response(200)
        self._send_common_headers()
        self.send_header("Content-Type", "text/javascript; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve_range(self):
        range_header = self.headers.get("Range", "")
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", range_header)
        if not match:
            self._send_error_json(416, "Exactly one explicit byte range is required")
            return
        start, end = map(int, match.groups())
        if end < start:
            self._send_error_json(416, "Invalid byte range")
            return
        if_range = self.headers.get("If-Range")
        try:
            observation = self.server.source.read_range(start, end - start + 1)
            self.server.source_size = observation.total_length
            descriptor = self.server.source.describe()
            if descriptor.revision_strength == "unknown":
                raise PolicyError("PDF range viewing requires a source revision validator")
            etag = self._client_etag(descriptor)
            if if_range and if_range != etag:
                raise SourceChangedError("Browser revision pin no longer matches the remote source")
            body = observation.data
            self.send_response(206)
            self._send_common_headers()
            self.send_header("Content-Type", "application/pdf")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Range", f"bytes {observation.start}-{observation.end}/{observation.total_length}")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", etag)
            self.send_header("Content-Disposition", 'inline; filename="remote.pdf"')
            self.send_header("X-FileVisor-Scope", observation.scope)
            self.end_headers()
            self.wfile.write(body)
        except RangeNotSatisfiable:
            descriptor = self.server.source.cached_descriptor
            total = (
                descriptor.size if descriptor and descriptor.size is not None
                else self.server.source_size if self.server.source_size is not None
                else "*"
            )
            self._send_error_json(
                416, "Requested byte range is not satisfiable",
                extra={"Content-Range": f"bytes */{total}"},
            )
        except SourceChangedError as exc:
            self._send_error_json(412, str(exc))
        except PolicyError as exc:
            self._send_error_json(409, str(exc))
        except FileVisorError:
            self._send_error_json(502, "Remote range observation failed")


__all__ = ["LocalPDFRangeServer"]
