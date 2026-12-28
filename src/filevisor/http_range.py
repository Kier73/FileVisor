"""Bounded HTTPS range source with strict response and revision checks.

The default transport resolves a hostname, rejects non-public addresses, and
connects to the selected IP while retaining TLS hostname verification. It does
not follow redirects. Explicit host admission is still required.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import http.client
import ipaddress
import re
import socket
import ssl
import time
import uuid
from urllib.parse import urljoin, urlsplit

from .contracts import (
    PolicyError, ProtocolError, RangeNotSatisfiable,
    RangeNotSupported, ResourceBudget, RevisionPin, SourceChangedError,
    TransportError,
    SourceDescriptor, RangeObservation, digest, safe_source_locator,
    source_identity,
)


HTTP_MAX_ATTEMPTS = 3
HTTP_RETRYABLE_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
HTTP_RETRY_BASE_SECONDS = 0.1
HTTP_RETRY_MAX_SECONDS = 2.0


def _retry_delay(attempt: int, headers: dict[str, str] | None = None) -> float:
    delay = min(HTTP_RETRY_MAX_SECONDS,
                HTTP_RETRY_BASE_SECONDS * (2 ** max(0, attempt - 1)))
    retry_after = headers.get("retry-after") if headers else None
    if isinstance(retry_after, str) and retry_after.isdecimal():
        delay = max(delay, min(HTTP_RETRY_MAX_SECONDS, float(retry_after)))
    return min(HTTP_RETRY_MAX_SECONDS, delay)


@dataclass(frozen=True)
class HTTPResponse:
    status: int
    headers: dict[str, str]
    body: bytes


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection to a chosen IP with the original hostname as SNI."""

    def __init__(self, hostname: str, port: int, ip_address: str, timeout: float):
        super().__init__(hostname, port=port, timeout=timeout, context=ssl.create_default_context())
        self._pinned_ip = ip_address

    def connect(self):
        sock = socket.create_connection((self._pinned_ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


class UrllibTransport:
    """Pinned HTTPS transport. Redirects are surfaced, never followed."""

    def __init__(self, resolver=None):
        self.resolver = resolver or socket.getaddrinfo

    def _resolve_public_ip(self, hostname: str, port: int) -> str:
        try:
            answers = self.resolver(hostname, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise PolicyError("Target host did not resolve") from exc
        if not answers:
            raise PolicyError("Target host has no address")
        public = []
        for answer in answers:
            address = ipaddress.ip_address(answer[4][0])
            if not address.is_global:
                raise PolicyError("Target resolves to a non-public IP address")
            public.append(str(address))
        return public[0]

    def request(self, method, url, headers, timeout, max_body_bytes) -> HTTPResponse:
        parsed = urlsplit(url)
        if parsed.scheme.lower() != "https" or not parsed.hostname:
            raise PolicyError("Pinned transport accepts HTTPS URLs only")
        port = parsed.port or 443
        if port != 443:
            raise PolicyError("Pinned transport accepts port 443 only")
        ip_address = self._resolve_public_ip(parsed.hostname, port)
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        connection = _PinnedHTTPSConnection(parsed.hostname, port, ip_address, timeout)
        try:
            connection.request(method, path, body=None, headers=headers)
            response = connection.getresponse()
            body = response.read(max_body_bytes + 1) if method != "HEAD" else b""
            return HTTPResponse(
                int(response.status),
                {str(k).lower(): str(v).strip() for k, v in response.getheaders()},
                body,
            )
        except (OSError, http.client.HTTPException, ssl.SSLError, TimeoutError) as exc:
            raise TransportError(f"HTTP transport failed: {type(exc).__name__}") from exc
        finally:
            connection.close()


class RemoteHTTPSource:
    """Read exact byte ranges from one explicitly approved HTTPS URL."""

    def __init__(
        self, url: str, *, allowed_hosts: set[str] | frozenset[str],
        budget: ResourceBudget | None = None, transport=None, resolver=None,
    ) -> None:
        self.url = url
        self.budget = budget or ResourceBudget()
        self.resolver = resolver or socket.getaddrinfo
        self.transport = transport or UrllibTransport(resolver=self.resolver)
        self.allowed_hosts = frozenset(h.lower() for h in allowed_hosts)
        self._descriptor: SourceDescriptor | None = None
        self._range_read_count = 0
        self._observed_size: int | None = None
        self.request_count = 0
        self.retry_count = 0
        self.bytes_transferred = 0
        self._validate_target()

    def _validate_target(self) -> None:
        parsed = urlsplit(self.url)
        host = parsed.hostname
        if (
            parsed.scheme.lower() != "https" or not host
            or parsed.username is not None or parsed.password is not None
            or parsed.fragment or parsed.port not in (None, 443)
            or host.lower() not in self.allowed_hosts
        ):
            raise PolicyError("Target must be an allowlisted HTTPS URL on port 443 without credentials or fragment")
        # Admission check is repeated by the transport immediately before connect.
        try:
            answers = self.resolver(host, 443, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise PolicyError("Target host did not resolve") from exc
        if not answers:
            raise PolicyError("Target host has no address")
        for answer in answers:
            address = ipaddress.ip_address(answer[4][0])
            if not address.is_global:
                raise PolicyError("Target resolves to a non-public IP address")

    def _request(self, method: str, headers: dict[str, str], max_body: int) -> HTTPResponse:
        retryable_method = method in {"GET", "HEAD"}
        for attempt in range(1, HTTP_MAX_ATTEMPTS + 1):
            if self.request_count >= self.budget.max_requests:
                raise PolicyError("Request budget exhausted")
            self.request_count += 1
            remaining = self.budget.max_total_bytes - self.bytes_transferred
            if method != "HEAD" and remaining < 1:
                raise PolicyError("Cumulative source-byte budget exhausted")
            effective_limit = 0 if method == "HEAD" else min(max_body, remaining)
            try:
                response = self.transport.request(
                    method, self.url, headers, self.budget.timeout_seconds, effective_limit,
                )
            except TransportError:
                if not retryable_method or attempt >= HTTP_MAX_ATTEMPTS:
                    raise
                if self.request_count >= self.budget.max_requests:
                    raise
                self.retry_count += 1
                time.sleep(_retry_delay(attempt))
                continue

            self.bytes_transferred += len(response.body)
            if 300 <= response.status < 400:
                raise PolicyError("Redirect refused; authorize and resolve each hop explicitly")
            if method == "GET" and "Range" in headers and response.status == 200:
                raise RangeNotSupported("Server ignored Range and returned HTTP 200; full-object fallback is disabled")
            if len(response.body) > effective_limit:
                raise PolicyError("Response exceeded byte budget")
            if (retryable_method and response.status in HTTP_RETRYABLE_STATUSES
                    and attempt < HTTP_MAX_ATTEMPTS
                    and self.request_count < self.budget.max_requests):
                self.retry_count += 1
                time.sleep(_retry_delay(attempt, response.headers))
                continue
            return response
        raise ProtocolError("HTTP retry budget exhausted")
    @property
    def cached_descriptor(self) -> SourceDescriptor | None:
        return self._descriptor

    @property
    def range_read_count(self) -> int:
        return self._range_read_count

    @property
    def observed_size(self) -> int | None:
        return self._observed_size

    def _descriptor_from_metadata(
        self, *, size: int | None, headers: dict[str, str],
        range_advertised: bool,
    ) -> SourceDescriptor:
        etag = headers.get("etag")
        last_modified = headers.get("last-modified")
        strong = bool(etag and not etag.startswith("W/"))
        strength = "strong" if strong else ("weak" if etag or last_modified else "unknown")
        revision_payload = {
            "etag": etag, "last_modified": last_modified, "size": size,
        }
        if strength == "unknown":
            # No validator exists: make this discovery identity session-local
            # rather than implying equal-sized objects are one revision.
            revision_payload["observation_nonce"] = uuid.uuid4().hex
        revision_id = digest("filevisor.revision.v1", revision_payload)
        return SourceDescriptor(
            source_id=source_identity(self.url),
            locator=safe_source_locator(self.url),
            size=size,
            media_type=headers.get("content-type"),
            etag=etag,
            last_modified=last_modified,
            range_advertised=range_advertised,
            revision_id=revision_id,
            revision_strength=strength,
        )

    def describe(self) -> SourceDescriptor:
        if self._descriptor is not None:
            return self._descriptor
        response = self._request("HEAD", {
            "User-Agent": "FileVisor/0.1",
            "Accept": "*/*",
            "Accept-Encoding": "identity",
        }, 0)
        if response.status != 200:
            raise ProtocolError(f"HEAD metadata request returned HTTP {response.status}")
        if response.headers.get("content-encoding", "identity").lower() != "identity":
            raise ProtocolError("Encoded representations are not admitted")
        raw_size = response.headers.get("content-length")
        if raw_size is not None and not re.fullmatch(r"\d+", raw_size):
            raise ProtocolError("Invalid Content-Length metadata")
        size = int(raw_size) if raw_size is not None else None
        self._descriptor = self._descriptor_from_metadata(
            size=size, headers=response.headers,
            range_advertised="bytes" in response.headers.get("accept-ranges", "").lower(),
        )
        return self._descriptor

    def read_range(self, start: int, length: int, pin: RevisionPin | None = None) -> RangeObservation:
        if type(start) is not int or start < 0:
            raise ValueError("Range start must be a non-negative integer")
        if type(length) is not int or length < 1:
            raise ValueError("Range length must be a positive integer")
        if length > self.budget.max_bytes or length > self.budget.max_memory_bytes:
            raise PolicyError("Requested range exceeds per-range byte or memory budget")
        if self.bytes_transferred + length > self.budget.max_total_bytes:
            raise PolicyError("Requested range exceeds cumulative source-byte budget")

        # The common read path is range-first: the 206 response itself supplies
        # total length and revision metadata. This avoids an extra HEAD round trip.
        # An explicit prior describe() remains supported and enables preconditioned
        # reads against the discovered revision.
        descriptor = self._descriptor
        if descriptor is None:
            if pin is not None:
                raise SourceChangedError("Cannot supply a revision pin before source discovery")
        else:
            expected_pin = RevisionPin.from_descriptor(descriptor)
            pin = pin or expected_pin
            if pin != expected_pin:
                raise SourceChangedError("Revision pin does not exactly match the discovered source revision")
            if pin.strength == "unknown" and self._range_read_count:
                raise SourceChangedError("A source without revision validators permits only one range read per source session")
            if pin.size is not None and start >= pin.size:
                raise RangeNotSatisfiable("Requested offset is beyond end of source")

        end = start + length - 1
        headers = {
            "User-Agent": "FileVisor/0.1",
            "Accept": "*/*",
            "Accept-Encoding": "identity",
            "Range": f"bytes={start}-{end}",
        }
        if pin is not None and pin.strength == "strong" and pin.etag:
            headers["If-Match"] = pin.etag
        response = self._request("GET", headers, length)
        if response.status == 412:
            raise SourceChangedError("Source revision changed after it was pinned")
        if response.status == 416:
            raise RangeNotSatisfiable("Remote source rejected the requested range")
        if response.status != 206:
            raise ProtocolError(f"Range request returned HTTP {response.status}")
        if response.headers.get("content-encoding", "identity").lower() != "identity":
            raise ProtocolError("Range response used a non-identity content encoding")
        content_range = response.headers.get("content-range", "")
        match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", content_range)
        if not match:
            raise ProtocolError("Missing or malformed Content-Range")
        actual_start, actual_end, total = map(int, match.groups())
        if actual_start != start or actual_end < actual_start or total <= actual_end:
            raise ProtocolError("Content-Range coordinates are inconsistent")
        expected_end = min(end, total - 1)
        if actual_end != expected_end:
            raise ProtocolError("Content-Range does not cover the requested interval")
        if descriptor is not None and pin.size is not None and total != pin.size:
            raise SourceChangedError("Remote total length changed after revision pin")
        expected_length = actual_end - actual_start + 1
        if len(response.body) != expected_length:
            raise ProtocolError("Range body length does not match Content-Range")
        declared_length = response.headers.get("content-length")
        if declared_length is not None and (
            not re.fullmatch(r"\d+", declared_length) or int(declared_length) != expected_length
        ):
            raise ProtocolError("Content-Length does not match range body")

        if descriptor is None:
            descriptor = self._descriptor_from_metadata(
                size=total, headers=response.headers, range_advertised=True,
            )
            self._descriptor = descriptor
            pin = RevisionPin.from_descriptor(descriptor)

        response_etag = response.headers.get("etag")
        response_last_modified = response.headers.get("last-modified")
        if pin.strength == "strong" and response_etag != pin.etag:
            raise SourceChangedError("Range response ETag does not match pinned strong ETag")
        if pin.strength == "weak":
            if pin.etag is not None and response_etag != pin.etag:
                raise SourceChangedError("Range response ETag differs from weak ETag observed during discovery")
            if pin.last_modified is not None and response_last_modified != pin.last_modified:
                raise SourceChangedError("Range response Last-Modified differs from discovery metadata")
        if descriptor is not None and pin.strength == "unknown" and (
            response_etag is not None or response_last_modified is not None
        ):
            raise SourceChangedError("Revision metadata appeared after an unversioned discovery")

        observation = RangeObservation(
            source_id=descriptor.source_id,
            revision_id=descriptor.revision_id,
            start=actual_start, end=actual_end, total_length=total,
            data=response.body, bytes_transferred=len(response.body),
            scope=("complete-object" if actual_start == 0 and actual_end == total - 1 else "verified-range"),
        )
        self._range_read_count += 1
        self._observed_size = total
        return observation


@dataclass(frozen=True)
class ResolvedRemoteURL:
    """A safely resolved object URL; the final signed URL is hidden from repr."""

    requested_locator: str
    final_locator: str
    final_url: str = field(repr=False)
    redirect_chain: tuple[tuple[int, str, str], ...]
    status: int
    content_length: int | None
    etag: str | None


def resolve_public_https_redirects(
    url: str,
    *,
    allowed_hosts: set[str] | frozenset[str],
    max_redirects: int = 4,
    timeout_seconds: float = 10.0,
    transport=None,
    resolver=None,
) -> ResolvedRemoteURL:
    """Resolve a bounded HTTPS redirect chain without surrendering host policy.

    Every hop must remain HTTPS on port 443, use an explicitly allowlisted host,
    contain no credentials or fragment, and resolve only to public IP addresses.
    The transport performs one HEAD request per hop and never follows redirects.
    Signed query strings are retained only in final_url for the subsequent source
    request; locators and redirect-chain evidence omit them.
    """
    if not isinstance(url, str) or not url:
        raise PolicyError("A non-empty HTTPS object URL is required")
    if type(max_redirects) is not int or not 0 <= max_redirects <= 8:
        raise ValueError("max_redirects must be an integer in [0, 8]")
    if (isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0 < timeout_seconds <= 120):
        raise ValueError("timeout_seconds must be in (0, 120]")
    admitted_hosts = frozenset(str(host).lower() for host in allowed_hosts)
    if not admitted_hosts:
        raise PolicyError("At least one redirect host must be explicitly allowlisted")

    resolver = resolver or socket.getaddrinfo
    transport = transport or UrllibTransport(resolver=resolver)

    def validate_target(candidate: str) -> str:
        try:
            parsed = urlsplit(candidate)
            port = parsed.port
        except ValueError as exc:
            raise PolicyError("Redirect target has invalid URL authority") from exc
        host = parsed.hostname
        if (
            parsed.scheme.lower() != "https" or not host
            or parsed.username is not None or parsed.password is not None
            or parsed.fragment or port not in (None, 443)
            or host.lower() not in admitted_hosts
        ):
            raise PolicyError("Redirect target is not an allowlisted HTTPS host on port 443")
        try:
            answers = resolver(host, 443, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise PolicyError("Redirect target host did not resolve") from exc
        if not answers:
            raise PolicyError("Redirect target host has no address")
        for answer in answers:
            address = ipaddress.ip_address(answer[4][0])
            if not address.is_global:
                raise PolicyError("Redirect target resolves to a non-public IP address")
        return host.lower()

    current = url
    seen: set[str] = set()
    chain: list[tuple[int, str, str]] = []
    redirect_statuses = {301, 302, 303, 307, 308}
    for hop in range(max_redirects + 1):
        validate_target(current)
        if current in seen:
            raise ProtocolError("Redirect loop detected")
        seen.add(current)
        response = transport.request(
            "HEAD",
            current,
            {
                "User-Agent": "FileVisor/0.1",
                "Accept": "*/*",
                "Accept-Encoding": "identity",
            },
            timeout_seconds,
            0,
        )
        if response.status in redirect_statuses:
            location = response.headers.get("location")
            if not location:
                raise ProtocolError("Redirect response omitted Location")
            target = urljoin(current, location)
            # Validate the next hop before recording or issuing a request to it.
            validate_target(target)
            if hop >= max_redirects:
                raise ProtocolError("Redirect limit exceeded")
            chain.append((
                int(response.status),
                safe_source_locator(current),
                safe_source_locator(target),
            ))
            current = target
            continue
        if response.status != 200:
            raise ProtocolError(f"Object URL resolution returned HTTP {response.status}")
        if response.headers.get("content-encoding", "identity").lower() != "identity":
            raise ProtocolError("Resolved object uses a non-identity content encoding")
        raw_size = response.headers.get("content-length")
        if raw_size is not None and not re.fullmatch(r"\d+", raw_size):
            raise ProtocolError("Resolved object has invalid Content-Length metadata")
        return ResolvedRemoteURL(
            requested_locator=safe_source_locator(url),
            final_locator=safe_source_locator(current),
            final_url=current,
            redirect_chain=tuple(chain),
            status=int(response.status),
            content_length=int(raw_size) if raw_size is not None else None,
            etag=response.headers.get("etag"),
        )
    raise ProtocolError("Redirect resolution exhausted its bounded hop budget")
