"""Loopback-only NDJSON observation API for local consumer applications."""
from __future__ import annotations

import base64
import hmac
import ipaddress
import json
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from .contracts import ObservationReceipt, ResourceBudget, safe_locator, source_identity
from .http_range import RemoteHTTPSource


class FileVisorAPIServer(ThreadingHTTPServer):
    """Stateless, authenticated, loopback-only source observation service."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(
        self,
        server_address,
        *,
        allowed_hosts: set[str],
        token: str | None = None,
        budget: ResourceBudget | None = None,
        max_concurrent: int = 4,
        source_factory=None,
    ):
        host = server_address[0]
        try:
            if not ipaddress.ip_address(host).is_loopback:
                raise ValueError("FileVisor API may bind only to a loopback IP address")
        except ValueError as exc:
            if "loopback IP" in str(exc):
                raise
            raise ValueError("FileVisor API host must be a loopback IP address") from exc
        if not allowed_hosts:
            raise ValueError("At least one upstream hostname must be allowlisted")
        if type(max_concurrent) is not int or max_concurrent < 1 or max_concurrent > 32:
            raise ValueError("max_concurrent must be between 1 and 32")
        self.allowed_hosts = frozenset(host.lower() for host in allowed_hosts)
        self.token = token or secrets.token_urlsafe(32)
        if not isinstance(self.token, str) or len(self.token) < 24 or not self.token.isascii():
            raise ValueError("API bearer token must be ASCII and contain at least 24 characters")
        self.budget = budget or ResourceBudget()
        self.semaphore = threading.BoundedSemaphore(max_concurrent)
        self.source_factory = source_factory or (
            lambda url, allowed_hosts, budget: RemoteHTTPSource(
                url, allowed_hosts=allowed_hosts, budget=budget
            )
        )
        super().__init__(server_address, FileVisorAPIHandler)

    @property
    def base_url(self) -> str:
        host, port = self.server_address[:2]
        rendered = f"[{host}]" if ":" in host else host
        return f"http://{rendered}:{port}"


class FileVisorAPIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "FileVisor/0.1"

    def log_message(self, fmt, *args):
        # Never log request bodies, authorization headers, or source URLs.
        super().log_message("%s", "FileVisor API request")

    def _send_json(self, status: int, payload: dict):
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'none'")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def _send_stream_headers(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'none'")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

    def _event(self, payload: dict):
        self.wfile.write(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            + b"\n"
        )
        self.wfile.flush()

    def _loopback_host_header(self) -> bool:
        value = self.headers.get("Host", "")
        try:
            hostname = urlsplit("//" + value).hostname
            if hostname is None:
                return False
            if hostname.lower() == "localhost":
                return True
            return ipaddress.ip_address(hostname).is_loopback
        except ValueError:
            return False

    def do_GET(self):
        if self.path != "/v1/health":
            self._send_json(404, {"error": "not_found"})
            return
        if not self._loopback_host_header() or self.headers.get("Origin"):
            self._send_json(403, {"error": "origin_refused"})
            return
        self._send_json(200, {
            "status": "ready",
            "service": "filevisor-observation-api",
            "retention": "stateless",
        })

    def do_POST(self):
        if self.path != "/v1/observe":
            self._send_json(404, {"error": "not_found"})
            return
        if not self._loopback_host_header() or self.headers.get("Origin"):
            self._send_json(403, {"error": "origin_refused"})
            return
        expected = "Bearer " + self.server.token
        supplied = self.headers.get("Authorization", "")
        if not hmac.compare_digest(supplied, expected):
            self._send_json(401, {"error": "unauthorized"})
            return
        if self.headers.get_content_type() != "application/json":
            self._send_json(415, {"error": "content_type_must_be_application_json"})
            return
        try:
            content_length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._send_json(411, {"error": "content_length_required"})
            return
        if content_length < 1 or content_length > 16_384:
            self._send_json(413, {"error": "request_body_limit_exceeded"})
            return
        if not self.server.semaphore.acquire(blocking=False):
            self._send_json(429, {"error": "concurrency_limit_reached"})
            return
        try:
            try:
                request = json.loads(self.rfile.read(content_length))
                if type(request) is not dict:
                    raise ValueError("request must be an object")
                allowed = {"url", "offset", "length", "intention", "memory_mode"}
                if set(request) - allowed or not {"url", "offset", "length"}.issubset(request):
                    raise ValueError("request fields do not match the observation contract")
                url = request["url"]
                offset = request["offset"]
                length = request["length"]
                intention = request.get("intention", "observe requested byte interval")
                memory_mode = request.get("memory_mode", "stateless")
                if not isinstance(url, str) or not url:
                    raise ValueError("url must be a non-empty string")
                if type(offset) is not int or offset < 0:
                    raise ValueError("offset must be a non-negative integer")
                if type(length) is not int or length < 1 or length > self.server.budget.max_bytes:
                    raise ValueError("length exceeds the configured per-range budget")
                if not isinstance(intention, str) or len(intention) > 1024:
                    raise ValueError("intention must be a string of at most 1024 characters")
                if memory_mode != "stateless":
                    raise ValueError("only stateless memory mode is currently available")
            except (ValueError, TypeError, json.JSONDecodeError):
                self._send_json(400, {"error": "invalid_observation_request"})
                return

            try:
                source = self.server.source_factory(
                    url,
                    allowed_hosts=self.server.allowed_hosts,
                    budget=self.server.budget,
                )
            except Exception:
                self._send_json(403, {"error": "source_admission_refused"})
                return

            safe_url, url_digest = safe_locator(url)
            self._send_stream_headers()
            self._event({
                "kind": "plan",
                "source_id": source_identity(url),
                "locator": safe_url,
                "locator_sha256": url_digest,
                "intention": intention,
                "range": {"start": offset, "length": length},
                "memory_mode": memory_mode,
                "budgets": {
                    "max_bytes": self.server.budget.max_bytes,
                    "max_total_bytes": self.server.budget.max_total_bytes,
                    "max_requests": self.server.budget.max_requests,
                },
            })
            try:
                observation = source.read_range(offset, length)
                descriptor = source.describe()
                receipt = ObservationReceipt.create(
                    source_id=descriptor.source_id,
                    revision_id=descriptor.revision_id,
                    locator={
                        "start": observation.start,
                        "end": observation.end,
                        "total_length": observation.total_length,
                    },
                    result_digest=observation.content_digest,
                    epistemic_status="exact",
                    evidence_scope=observation.scope,
                    revision_strength=descriptor.revision_strength,
                    resources={
                        "bytes_read": observation.bytes_transferred,
                        "bytes_transferred": source.bytes_transferred,
                        "requests": source.request_count,
                        "memory_peak_estimate": len(observation.data),
                    },
                )
                self._event({
                    "kind": "evidence",
                    "source": descriptor.to_dict(),
                    "observation": observation.to_dict(),
                })
                self._event({
                    "kind": "result",
                    "encoding": "base64",
                    "data_base64": base64.b64encode(observation.data).decode("ascii"),
                })
                self._event({"kind": "receipt", "payload": receipt.to_dict()})
            except Exception as exc:
                # Do not echo exception text: transport errors can contain signed URLs.
                self._event({
                    "kind": "refusal",
                    "error": type(exc).__name__,
                    "message": "Observation could not be established within source policy or resource limits.",
                })
        finally:
            self.server.semaphore.release()


def create_observation_server(
    host: str = "127.0.0.1",
    port: int = 8765,
    *,
    allowed_hosts: set[str],
    token: str | None = None,
    budget: ResourceBudget | None = None,
    max_concurrent: int = 4,
    source_factory=None,
) -> FileVisorAPIServer:
    return FileVisorAPIServer(
        (host, port),
        allowed_hosts=allowed_hosts,
        token=token,
        budget=budget,
        max_concurrent=max_concurrent,
        source_factory=source_factory,
    )


__all__ = ["FileVisorAPIServer", "create_observation_server"]
