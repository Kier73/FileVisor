import unittest

from filevisor.contracts import PolicyError, ProtocolError
from filevisor.http_range import HTTPResponse, RemoteHTTPSource, resolve_public_https_redirects
from filevisor.contracts import ResourceBudget


PUBLIC_DNS = lambda host, port, type: [
    (None, None, None, None, ("93.184.216.34", port))
]


class FakeRedirectTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, headers, timeout, max_body_bytes):
        self.calls.append((method, url, dict(headers), timeout, max_body_bytes))
        if not self.responses:
            raise AssertionError("Unexpected HTTP request")
        return self.responses.pop(0)


class RedirectResolutionTests(unittest.TestCase):
    def test_allowlisted_redirect_resolves_final_object_without_exposing_query(self):
        transport = FakeRedirectTransport(
            HTTPResponse(302, {
                "location": "https://cdn.models.example/object/model.safetensors?token=secret",
            }, b""),
            HTTPResponse(200, {
                "content-length": "4096",
                "etag": '"model-revision-1"',
                "content-encoding": "identity",
            }, b""),
        )
        resolved = resolve_public_https_redirects(
            "https://models.example/org/model/resolve/abc/model.safetensors",
            allowed_hosts={"models.example", "cdn.models.example"},
            transport=transport,
            resolver=PUBLIC_DNS,
        )
        self.assertEqual(resolved.status, 200)
        self.assertEqual(resolved.content_length, 4096)
        self.assertEqual(resolved.etag, '"model-revision-1"')
        self.assertEqual(resolved.final_url.split("?")[0],
                         "https://cdn.models.example/object/model.safetensors")
        self.assertEqual(resolved.final_locator,
                         "https://cdn.models.example/object/model.safetensors")
        self.assertEqual(len(resolved.redirect_chain), 1)
        self.assertNotIn("secret", repr(resolved))
        self.assertEqual(len(transport.calls), 2)
        self.assertTrue(all(call[0] == "HEAD" for call in transport.calls))

    def test_redirect_to_unallowlisted_host_is_refused_before_following(self):
        transport = FakeRedirectTransport(
            HTTPResponse(302, {"location": "https://evil.example/steal"}, b""),
        )
        with self.assertRaises(PolicyError):
            resolve_public_https_redirects(
                "https://models.example/model.safetensors",
                allowed_hosts={"models.example", "cdn.models.example"},
                transport=transport,
                resolver=PUBLIC_DNS,
            )
        self.assertEqual(len(transport.calls), 1)

    def test_redirect_to_non_public_ip_is_refused_before_following(self):
        transport = FakeRedirectTransport(
            HTTPResponse(302, {"location": "https://cdn.models.example/object"}, b""),
        )

        def private_dns(host, port, type):
            address = "127.0.0.1" if host == "cdn.models.example" else "93.184.216.34"
            return [(None, None, None, None, (address, port))]

        with self.assertRaises(PolicyError):
            resolve_public_https_redirects(
                "https://models.example/model.safetensors",
                allowed_hosts={"models.example", "cdn.models.example"},
                transport=transport,
                resolver=private_dns,
            )
        self.assertEqual(len(transport.calls), 1)

    def test_redirect_loop_is_detected_and_hop_limit_is_enforced(self):
        loop_transport = FakeRedirectTransport(
            HTTPResponse(302, {"location": "https://models.example/model.safetensors"}, b""),
        )
        with self.assertRaises(ProtocolError):
            resolve_public_https_redirects(
                "https://models.example/model.safetensors",
                allowed_hosts={"models.example"},
                transport=loop_transport,
                resolver=PUBLIC_DNS,
            )
        self.assertEqual(len(loop_transport.calls), 1)

        limit_transport = FakeRedirectTransport(
            HTTPResponse(302, {"location": "/one"}, b""),
            HTTPResponse(302, {"location": "/two"}, b""),
        )
        with self.assertRaises(ProtocolError):
            resolve_public_https_redirects(
                "https://models.example/model.safetensors",
                allowed_hosts={"models.example"},
                max_redirects=1,
                transport=limit_transport,
                resolver=PUBLIC_DNS,
            )
        self.assertEqual(len(limit_transport.calls), 2)

    def test_resolved_object_can_be_opened_as_a_pinned_filevisor_range_source(self):
        resolver_transport = FakeRedirectTransport(
            HTTPResponse(302, {"location": "https://cdn.models.example/object?sig=opaque"}, b""),
            HTTPResponse(200, {
                "content-length": "4",
                "etag": '"range-v1"',
                "content-encoding": "identity",
            }, b""),
        )
        resolved = resolve_public_https_redirects(
            "https://models.example/model.safetensors",
            allowed_hosts={"models.example", "cdn.models.example"},
            transport=resolver_transport,
            resolver=PUBLIC_DNS,
        )
        range_transport = FakeRedirectTransport(
            HTTPResponse(200, {
                "content-length": "4", "etag": '"range-v1"',
                "accept-ranges": "bytes", "content-encoding": "identity",
            }, b""),
            HTTPResponse(206, {
                "content-range": "bytes 0-3/4", "content-length": "4",
                "etag": '"range-v1"', "content-encoding": "identity",
            }, b"GTN!"),
        )
        source = RemoteHTTPSource(
            resolved.final_url,
            allowed_hosts={"models.example", "cdn.models.example"},
            budget=ResourceBudget(max_bytes=4, max_total_bytes=16, max_requests=4),
            transport=range_transport,
            resolver=PUBLIC_DNS,
        )
        descriptor = source.describe()
        observation = source.read_range(0, 4)
        self.assertEqual(descriptor.revision_strength, "strong")
        self.assertEqual(observation.data, b"GTN!")
        self.assertEqual(observation.response_status, 206)
        self.assertEqual(source.bytes_transferred, 4)


if __name__ == "__main__":
    unittest.main()
