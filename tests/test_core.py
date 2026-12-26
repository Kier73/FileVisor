import hashlib
import unittest

from filevisor.contracts import (
    ObservationReceipt, PolicyError, ProtocolError, RangeNotSatisfiable,
    RangeNotSupported, ResourceBudget, SourceChangedError, TransportError,
)
from filevisor.http_range import HTTP_MAX_ATTEMPTS, HTTP_RETRY_BASE_SECONDS, HTTPResponse, RemoteHTTPSource
from filevisor.observer import observe_range


PUBLIC_DNS = lambda host, port, type: [(None, None, None, None, ("93.184.216.34", port))]


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, headers, timeout, max_body_bytes):
        self.calls.append((method, url, dict(headers), timeout, max_body_bytes))
        if not self.responses:
            raise AssertionError("Unexpected HTTP request")
        return self.responses.pop(0)


def head(etag='"v1"', size="10", extra=None):
    headers = {
        "content-length": size,
        "content-type": "application/octet-stream",
        "accept-ranges": "bytes",
        "etag": etag,
    }
    if extra:
        headers.update(extra)
    return HTTPResponse(200, headers, b"")


def partial(data=b"cdef", start=2, total=10, etag='"v1"', extra=None):
    end = start + len(data) - 1
    headers = {
        "content-range": f"bytes {start}-{end}/{total}",
        "content-length": str(len(data)),
        "content-type": "application/octet-stream",
        "etag": etag,
    }
    if extra:
        headers.update(extra)
    return HTTPResponse(206, headers, data)


def source(*responses, budget=None, url="https://example.org/data.bin", resolver=PUBLIC_DNS, pre_describe=True):
    client = RemoteHTTPSource(
        url, allowed_hosts={"example.org"}, budget=budget,
        transport=FakeTransport(*responses), resolver=resolver,
    )
    if pre_describe:
        client.describe()
    return client


class ContractTests(unittest.TestCase):
    def test_resource_budget_rejects_unbounded_values(self):
        with self.assertRaises(ValueError):
            ResourceBudget(max_bytes=0)
        with self.assertRaises(ValueError):
            ResourceBudget(timeout_seconds=0)

    def test_receipt_is_deterministic_and_detects_tampering(self):
        first = ObservationReceipt.create(
            source_id="a" * 64, revision_id="b" * 64,
            locator={"start": 0, "end": 2},
            result_digest=hashlib.sha256(b"abc").hexdigest(),
            epistemic_status="exact", evidence_scope="verified-range",
            resources={"bytes_read": 3, "requests": 2},
        )
        second = ObservationReceipt.create(
            source_id="a" * 64, revision_id="b" * 64,
            locator={"start": 0, "end": 2},
            result_digest=hashlib.sha256(b"abc").hexdigest(),
            epistemic_status="exact", evidence_scope="verified-range",
            resources={"requests": 2, "bytes_read": 3},
        )
        self.assertEqual(first.receipt_digest, second.receipt_digest)
        self.assertTrue(first.verify())
        tampered = ObservationReceipt(
            **{**first.__dict__, "result_digest": "c" * 64}
        )
        self.assertFalse(tampered.verify())


class HTTPRangeTests(unittest.TestCase):


    def test_transient_http_status_retries_and_is_recorded_in_receipt(self):
        from unittest.mock import patch
        client = source(
            HTTPResponse(503, {"retry-after": "0"}, b"busy"),
            partial(),
            pre_describe=False,
        )
        with patch("filevisor.http_range.time.sleep") as sleep:
            events = list(observe_range(client, 2, 4))
        self.assertEqual(events[2].data, b"cdef")
        self.assertEqual(client.request_count, 2)
        self.assertEqual(client.retry_count, 1)
        self.assertEqual(client.bytes_transferred, 8)
        self.assertEqual(events[3].payload["resources"]["requests"], 2)
        self.assertEqual(events[3].payload["resources"]["retries"], 1)
        sleep.assert_called_once_with(HTTP_RETRY_BASE_SECONDS)

    def test_permanent_http_error_is_not_retried(self):
        client = source(HTTPResponse(404, {}, b"missing"), pre_describe=False)
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)
        self.assertEqual(client.request_count, 1)
        self.assertEqual(client.retry_count, 0)

    def test_transient_http_error_stops_at_attempt_and_request_budgets(self):
        from unittest.mock import patch
        client = source(
            HTTPResponse(503, {}, b"busy"),
            HTTPResponse(503, {}, b"busy"),
            HTTPResponse(503, {}, b"busy"),
            pre_describe=False,
        )
        with patch("filevisor.http_range.time.sleep") as sleep:
            with self.assertRaises(ProtocolError):
                client.read_range(2, 4)
        self.assertEqual(client.request_count, HTTP_MAX_ATTEMPTS)
        self.assertEqual(client.retry_count, HTTP_MAX_ATTEMPTS - 1)
        self.assertEqual(client.bytes_transferred, 12)
        self.assertEqual(sleep.call_count, HTTP_MAX_ATTEMPTS - 1)

    def test_transport_error_is_retried_without_weakening_policy_errors(self):
        from unittest.mock import patch

        class FlakyTransport:
            def __init__(self):
                self.calls = 0
            def request(self, method, url, headers, timeout, max_body_bytes):
                self.calls += 1
                if self.calls == 1:
                    raise TransportError("temporary socket reset")
                return partial()

        transport = FlakyTransport()
        client = RemoteHTTPSource(
            "https://example.org/data.bin",
            allowed_hosts={"example.org"},
            transport=transport,
            resolver=PUBLIC_DNS,
        )
        with patch("filevisor.http_range.time.sleep"):
            result = client.read_range(2, 4)
        self.assertEqual(result.data, b"cdef")
        self.assertEqual(client.request_count, 2)
        self.assertEqual(client.retry_count, 1)

    def test_request_budget_counts_physical_retry_attempts(self):
        from unittest.mock import patch
        client = source(
            HTTPResponse(503, {}, b"busy"),
            partial(),
            budget=ResourceBudget(max_requests=1),
            pre_describe=False,
        )
        with patch("filevisor.http_range.time.sleep") as sleep:
            with self.assertRaises(ProtocolError):
                client.read_range(2, 4)
        self.assertEqual(client.request_count, 1)
        self.assertEqual(client.retry_count, 0)
        sleep.assert_not_called()

    def test_valid_range_is_bound_to_strong_etag(self):
        client = source(head(), partial())
        descriptor = client.describe()
        result = client.read_range(2, 4)
        self.assertEqual(result.data, b"cdef")
        self.assertEqual(result.start, 2)
        self.assertEqual(result.end, 5)
        self.assertEqual(result.total_length, 10)
        self.assertEqual(result.content_digest, hashlib.sha256(b"cdef").hexdigest())
        self.assertEqual(client.request_count, 2)
        get_headers = client.transport.calls[1][2]
        self.assertEqual(get_headers["Range"], "bytes=2-5")
        self.assertEqual(get_headers["If-Match"], '"v1"')
        self.assertEqual(descriptor.revision_strength, "strong")

    def test_observer_emits_ordered_events_and_verifiable_receipt(self):
        client = source(partial(), pre_describe=False)
        events = list(observe_range(client, 2, 4))
        self.assertEqual([event.kind for event in events],
                         ["plan", "evidence", "result", "receipt"])
        self.assertEqual(events[2].data, b"cdef")
        self.assertEqual(events[2].payload["complete_object"], False)
        receipt = ObservationReceipt(**events[3].payload)
        self.assertTrue(receipt.verify())
        self.assertEqual(events[3].payload["revision_strength"], "strong")
        self.assertEqual(client.request_count, 1)
        self.assertEqual(events[3].payload["resources"]["bytes_transferred"], 4)

    def test_server_ignoring_range_is_refused(self):
        client = source(head(), HTTPResponse(200, {"content-length": "10"}, b"0123456789"))
        with self.assertRaises(RangeNotSupported):
            client.read_range(2, 4)

    def test_wrong_content_range_is_refused(self):
        client = source(head(), partial(start=1))
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)

    def test_truncated_body_is_refused(self):
        client = source(head(), HTTPResponse(
            206, {"content-range": "bytes 2-5/10", "content-length": "4", "etag": '"v1"'}, b"abc"
        ))
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)

    def test_changed_revision_is_refused(self):
        client = source(head(), HTTPResponse(412, {}, b""))
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4)

    def test_changed_etag_in_partial_response_is_refused(self):
        client = source(head(), partial(etag='"v2"'))
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4)

    def test_changed_total_length_is_refused(self):
        client = source(head(), partial(total=11))
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4)

    def test_redirect_is_refused(self):
        client = source(head(), HTTPResponse(302, {"location": "https://other.example/data"}, b""))
        with self.assertRaises(PolicyError):
            client.read_range(2, 4)

    def test_compressed_range_is_refused(self):
        client = source(head(), partial(extra={"content-encoding": "gzip"}))
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)

    def test_unsatisfiable_range_is_refused(self):
        client = source(head(), HTTPResponse(416, {}, b""))
        with self.assertRaises(RangeNotSatisfiable):
            client.read_range(2, 4)

    def test_weak_etag_is_not_used_as_if_match(self):
        client = source(head(etag='W/"weak"'), partial(etag='W/"weak"'))
        descriptor = client.describe()
        client.read_range(2, 4)
        self.assertEqual(descriptor.revision_strength, "weak")
        self.assertNotIn("If-Match", client.transport.calls[1][2])

    def test_request_budget_is_enforced(self):
        client = source(head(), partial(), budget=ResourceBudget(max_requests=1))
        client.describe()
        with self.assertRaises(PolicyError):
            client.read_range(2, 4)

    def test_range_byte_budget_is_enforced(self):
        client = source(head(), partial())
        with self.assertRaises(PolicyError):
            client.read_range(0, 1_048_577)

    def test_host_allowlist_is_mandatory(self):
        with self.assertRaises(PolicyError):
            RemoteHTTPSource(
                "https://example.org/data.bin", allowed_hosts=set(),
                resolver=PUBLIC_DNS,
            )

    def test_nonpublic_dns_answer_is_refused(self):
        resolver = lambda host, port, type: [
            (None, None, None, None, ("127.0.0.1", port))
        ]
        with self.assertRaises(PolicyError):
            RemoteHTTPSource(
                "https://example.org/data.bin", allowed_hosts={"example.org"},
                resolver=resolver,
            )

    def test_http_scheme_is_refused(self):
        with self.assertRaises(PolicyError):
            RemoteHTTPSource(
                "http://example.org/data.bin", allowed_hosts={"example.org"},
                resolver=PUBLIC_DNS,
            )



    def test_full_source_range_is_marked_complete_object(self):
        client = source(
            head(size="4"),
            HTTPResponse(206, {
                "content-range": "bytes 0-3/4",
                "content-length": "4",
                "etag": '"v1"',
            }, b"data"),
        )
        observation = client.read_range(0, 4)
        self.assertEqual(observation.scope, "complete-object")

    def test_transport_resolves_a_public_address_for_socket_pinning(self):
        from filevisor.http_range import UrllibTransport
        transport = UrllibTransport(resolver=PUBLIC_DNS)
        self.assertEqual(transport._resolve_public_ip("example.org", 443), "93.184.216.34")

    def test_transport_refuses_mixed_public_and_private_dns_answers(self):
        from filevisor.http_range import UrllibTransport
        resolver = lambda host, port, type: [
            (None, None, None, None, ("93.184.216.34", port)),
            (None, None, None, None, ("10.0.0.4", port)),
        ]
        with self.assertRaises(PolicyError):
            UrllibTransport(resolver=resolver)._resolve_public_ip("example.org", 443)

    def test_vl64_bridge_preserves_partial_scope_and_provenance(self):
        from filevisor.integrations.vl64 import adapt_capture
        client = source(head(), partial())
        descriptor = client.describe()
        observation = client.read_range(2, 4)
        captured = {}
        def capture_bytes_fn(data, **kwargs):
            captured.update(kwargs)
            return {"data": data, **kwargs}
        result = adapt_capture(
            observation, descriptor, capture_bytes_fn=capture_bytes_fn,
        )
        self.assertEqual(result["data"], b"cdef")
        self.assertFalse(captured["complete"])
        self.assertEqual(captured["total_bytes"], 10)
        self.assertEqual(captured["transport"]["range_start"], 2)


    def test_pinned_https_connection_uses_ip_and_original_tls_hostname(self):
        from unittest.mock import patch
        from filevisor.http_range import _PinnedHTTPSConnection
        class FakeSocket:
            def close(self):
                pass
        fake_socket = FakeSocket()
        calls = {}
        class FakeContext:
            def wrap_socket(self, sock, server_hostname):
                calls["wrap"] = (sock, server_hostname)
                return sock
        connection = _PinnedHTTPSConnection("example.org", 443, "93.184.216.34", 5)
        connection._context = FakeContext()
        with patch("filevisor.http_range.socket.create_connection", return_value=fake_socket) as connect:
            connection.connect()
        connect.assert_called_once_with(("93.184.216.34", 443), 5)
        self.assertEqual(calls["wrap"], (fake_socket, "example.org"))
        self.assertIs(connection.sock, fake_socket)
        connection.close()

    def test_content_length_mismatch_is_refused(self):
        client = source(head(), partial(extra={"content-length": "99"}))
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)

    def test_missing_content_range_is_refused(self):
        client = source(head(), HTTPResponse(206, {"content-length": "4", "etag": '"v1"'}, b"cdef"))
        with self.assertRaises(ProtocolError):
            client.read_range(2, 4)


    def test_revision_pin_cannot_downgrade_a_strong_etag(self):
        from filevisor.contracts import RevisionPin
        client = source(head(), partial())
        descriptor = client.describe()
        forged = RevisionPin(
            source_id=descriptor.source_id,
            revision_id=descriptor.revision_id,
            strength="weak",
            etag=None,
            size=descriptor.size,
        )
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4, forged)

    def test_memory_budget_is_enforced_independently_of_byte_budget(self):
        client = source(
            head(), partial(),
            budget=ResourceBudget(max_bytes=1024, max_memory_bytes=2),
        )
        with self.assertRaises(PolicyError):
            client.read_range(2, 4)

    def test_unversioned_source_allows_only_one_range_per_session(self):
        client = source(
            head(etag=None),
            partial(etag=None),
            partial(etag=None),
        )
        descriptor = client.describe()
        self.assertEqual(descriptor.revision_strength, "unknown")
        client.read_range(2, 4)
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4)

    def test_unversioned_discovery_identity_is_session_local(self):
        first = source(head(etag=None)).describe()
        second = source(head(etag=None)).describe()
        self.assertEqual(first.revision_strength, "unknown")
        self.assertNotEqual(first.revision_id, second.revision_id)

    def test_weak_last_modified_change_is_refused(self):
        client = source(
            head(etag=None, extra={"last-modified": "Mon, 01 Dec 2025 00:00:00 GMT"}),
            partial(etag=None, extra={"last-modified": "Tue, 02 Dec 2025 00:00:00 GMT"}),
        )
        with self.assertRaises(SourceChangedError):
            client.read_range(2, 4)


    def test_range_first_bootstrap_discovers_metadata_in_one_request(self):
        client = source(partial(), pre_describe=False)
        observation = client.read_range(2, 4)
        descriptor = client.describe()
        self.assertEqual(client.request_count, 1)
        self.assertEqual(descriptor.size, 10)
        self.assertEqual(descriptor.revision_strength, "strong")
        self.assertEqual(observation.data, b"cdef")
        self.assertNotIn("If-Match", client.transport.calls[0][2])


    def test_observation_scope_must_match_byte_coverage(self):
        from filevisor.contracts import RangeObservation
        with self.assertRaises(ValueError):
            RangeObservation(
                source_id="a" * 64, revision_id="b" * 64,
                start=2, end=4, total_length=10,
                data=b"abc", bytes_transferred=3,
                scope="complete-object",
            )
        with self.assertRaises(ValueError):
            RangeObservation(
                source_id="a" * 64, revision_id="b" * 64,
                start=0, end=3, total_length=4,
                data=b"data", bytes_transferred=4,
                scope="verified-range",
            )


    def test_cumulative_source_byte_budget_is_enforced(self):
        client = source(
            head(),
            partial(data=b"abcd", start=0),
            partial(data=b"efgh", start=4),
            budget=ResourceBudget(max_total_bytes=5),
        )
        client.read_range(0, 4)
        self.assertEqual(client.bytes_transferred, 4)
        with self.assertRaises(PolicyError):
            client.read_range(4, 4)


class SafeLocatorTests(unittest.TestCase):
    def test_descriptor_serialization_redacts_url_credentials_query_and_fragment(self):
        from hashlib import sha256
        from filevisor.contracts import SourceDescriptor

        original = "https://user:password@example.org/data/file.parquet?token=secret#section"
        descriptor = SourceDescriptor(
            source_id="a" * 64,
            locator=original,
            size=1024,
            media_type="application/octet-stream",
            etag='"v1"',
            last_modified=None,
            range_advertised=True,
            revision_id="b" * 64,
            revision_strength="strong",
        )
        serialized = descriptor.to_dict()
        self.assertEqual(serialized["locator"], "https://example.org/data/file.parquet")
        self.assertEqual(serialized["locator_sha256"], sha256(original.encode()).hexdigest())
        self.assertNotIn("password", str(serialized))
        self.assertNotIn("secret", str(serialized))
        self.assertNotIn("section", str(serialized))
        self.assertNotIn("secret", repr(descriptor))
        self.assertNotIn("password", repr(descriptor))


if __name__ == "__main__":
    unittest.main()
