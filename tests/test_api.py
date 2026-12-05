import base64
import json
import re
import socket
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from filevisor.api import create_observation_server
from filevisor.contracts import ObservationReceipt, ResourceBudget
from filevisor.http_range import HTTPResponse, RemoteHTTPSource


class ObservationAPITests(unittest.TestCase):
    def setUp(self):
        self.payload = b"filevisor-stream"
        self.transport_calls = []

        class FakeTransport:
            def __init__(inner, data, calls):
                inner.data = data
                inner.calls = calls

            def request(inner, method, url, headers, timeout, max_body_bytes):
                inner.calls.append(dict(headers))
                if method != "GET":
                    raise AssertionError("observation API must use a bounded range GET")
                match = re.fullmatch(r"bytes=(\d+)-(\d+)", headers.get("Range", ""))
                if not match:
                    raise AssertionError("missing Range header")
                start, end = map(int, match.groups())
                body = inner.data[start:end + 1]
                return HTTPResponse(206, {
                    "content-range": f"bytes {start}-{start + len(body) - 1}/{len(inner.data)}",
                    "content-length": str(len(body)),
                    "etag": '"api-fixture-v1"',
                    "accept-ranges": "bytes",
                    "content-type": "application/octet-stream",
                }, body)

        self.transport = FakeTransport(self.payload, self.transport_calls)

        def resolver(host, port, **kwargs):
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

        def source_factory(url, allowed_hosts, budget):
            return RemoteHTTPSource(
                url,
                allowed_hosts=allowed_hosts,
                budget=budget,
                transport=self.transport,
                resolver=resolver,
            )

        self.token = "test-filevisor-api-token-long-enough"
        self.server = create_observation_server(
            port=0,
            allowed_hosts={"example.org"},
            token=self.token,
            budget=ResourceBudget(
                max_bytes=1024,
                max_total_bytes=4096,
                max_requests=8,
                max_memory_bytes=2048,
            ),
            source_factory=source_factory,
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = self.server.base_url + "/v1/observe"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def post(self, payload, *, token=None, origin=None):
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        if origin is not None:
            headers["Origin"] = origin
        request = Request(
            self.url,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        return urlopen(request, timeout=5)

    def test_observation_stream_is_stateless_verified_and_redacts_signed_url(self):
        source_url = "https://example.org/data.bin?token=source-secret"
        with self.post({
            "url": source_url,
            "offset": 0,
            "length": len(self.payload),
            "intention": "read the selected bytes",
            "memory_mode": "stateless",
        }, token=self.token) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers.get_content_type(), "application/x-ndjson")
            events = [json.loads(line) for line in response.read().splitlines()]

        self.assertEqual([item["kind"] for item in events],
                         ["plan", "evidence", "result", "receipt"])
        self.assertEqual(events[0]["locator"], "https://example.org/data.bin")
        self.assertNotIn("source-secret", str(events))
        self.assertEqual(
            base64.b64decode(events[2]["data_base64"]),
            self.payload,
        )
        receipt = ObservationReceipt(**events[3]["payload"])
        self.assertTrue(receipt.verify())
        self.assertEqual(receipt.evidence_scope, "complete-object")
        self.assertEqual(len(self.transport_calls), 1)
        self.assertIn("Range", self.transport_calls[0])
        self.assertEqual(self.transport_calls[0]["Range"], "bytes=0-15")

    def test_auth_origin_and_memory_policy_are_enforced(self):
        payload = {
            "url": "https://example.org/data.bin",
            "offset": 0,
            "length": 4,
        }
        with self.assertRaises(HTTPError) as unauthenticated:
            self.post(payload, token="wrong-token")
        self.assertEqual(unauthenticated.exception.code, 401)

        with self.assertRaises(HTTPError) as cross_origin:
            self.post(payload, token=self.token, origin="https://attacker.example")
        self.assertEqual(cross_origin.exception.code, 403)

        with self.assertRaises(HTTPError) as persistent:
            self.post({**payload, "memory_mode": "persistent"}, token=self.token)
        self.assertEqual(persistent.exception.code, 400)

    def test_health_and_loopback_binding(self):
        with urlopen(self.server.base_url + "/v1/health", timeout=5) as response:
            body = json.loads(response.read())
        self.assertEqual(body["status"], "ready")
        with self.assertRaises(ValueError):
            create_observation_server(
                host="0.0.0.0", port=0, allowed_hosts={"example.org"}, token=self.token
            )


if __name__ == "__main__":
    unittest.main()
