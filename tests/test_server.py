import http.client
import threading
import unittest

from filevisor.contracts import PolicyError
from filevisor.http_range import HTTPResponse, RemoteHTTPSource
from filevisor.server import LocalPDFRangeServer


PUBLIC_DNS = lambda host, port, type: [(None, None, None, None, ("93.184.216.34", port))]


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, headers, timeout, max_body_bytes):
        self.calls.append((method, dict(headers), max_body_bytes))
        if not self.responses:
            raise AssertionError("Unexpected remote request")
        return self.responses.pop(0)


def response(start, end, total, data, etag='"pdf-v1"'):
    headers = {
        "content-range": f"bytes {start}-{end}/{total}",
        "content-length": str(len(data)),
        "content-type": "application/pdf",
    }
    if etag is not None:
        headers["etag"] = etag
    return HTTPResponse(206, headers, data)


class LocalPDFRangeServerTests(unittest.TestCase):
    def start_server(self, source):
        server = LocalPDFRangeServer(source, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        return server

    def request(self, server, method, path, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=3)
        connection.request(method, path, headers=headers or {})
        response = connection.getresponse()
        body = response.read()
        headers_out = {key.lower(): value for key, value in response.getheaders()}
        connection.close()
        return response.status, headers_out, body

    def make_source(self, *responses):
        return RemoteHTTPSource(
            "https://example.org/document.pdf",
            allowed_hosts={"example.org"},
            transport=FakeTransport(*responses),
            resolver=PUBLIC_DNS,
        )

    def test_loopback_range_gateway_preserves_verified_remote_range(self):
        transport = FakeTransport(
            response(2, 5, 10, b"cdef"),
            response(6, 9, 10, b"ghij"),
        )
        source = RemoteHTTPSource(
            "https://example.org/document.pdf",
            allowed_hosts={"example.org"},
            transport=transport,
            resolver=PUBLIC_DNS,
        )
        server = self.start_server(source)
        path = f"/{server.token}/document.pdf"

        status, headers, body = self.request(
            server, "GET", path, {"Range": "bytes=2-5"},
        )
        self.assertEqual(status, 206)
        self.assertEqual(body, b"cdef")
        self.assertEqual(headers["content-range"], "bytes 2-5/10")
        self.assertEqual(headers["accept-ranges"], "bytes")
        self.assertIn("filevisor-", headers["etag"])
        self.assertEqual(headers["x-filevisor-scope"], "verified-range")

        status, headers, body = self.request(
            server, "GET", path, {
                "Range": "bytes=6-9",
                "If-Range": headers["etag"],
            },
        )
        self.assertEqual(status, 206)
        self.assertEqual(body, b"ghij")
        self.assertEqual(transport.calls[1][1]["If-Match"], '"pdf-v1"')

    def test_head_bootstraps_source_metadata_from_one_byte_range(self):
        source = self.make_source(response(0, 0, 10, b"%"))
        server = self.start_server(source)
        status, headers, body = self.request(
            server, "HEAD", f"/{server.token}/document.pdf",
        )
        self.assertEqual(status, 200)
        self.assertEqual(headers["content-length"], "10")
        self.assertEqual(headers["accept-ranges"], "bytes")
        self.assertEqual(body, b"")
        self.assertEqual(source.request_count, 1)

    def test_viewer_is_token_scoped_and_disables_unbounded_prefetch(self):
        source = self.make_source(response(0, 0, 10, b"%"))
        server = self.start_server(source)
        status, headers, body = self.request(server, "GET", f"/{server.token}/")
        page = body.decode("utf-8")
        self.assertEqual(status, 200)
        self.assertIn("content-security-policy", headers)
        self.assertIn('src="./viewer.js"', page)
        self.assertNotIn("'unsafe-inline'", headers["content-security-policy"].split("script-src", 1)[1].split(";", 1)[0])
        js_status, js_headers, js_body = self.request(
            server, "GET", f"/{server.token}/viewer.js",
        )
        viewer_js = js_body.decode("utf-8")
        self.assertEqual(js_status, 200)
        self.assertEqual(js_headers["content-type"], "text/javascript; charset=utf-8")
        self.assertIn("PDFDataRangeTransport", viewer_js)
        self.assertIn('Range: "bytes=0-65535"', viewer_js)
        self.assertIn("If-Range", viewer_js)
        self.assertIn("disableStream: true", viewer_js)
        self.assertIn("disableAutoFetch: true", viewer_js)
        self.assertIn("rangeChunkSize: 65536", viewer_js)
        self.assertIn("./document.pdf", viewer_js)

    def test_host_and_origin_checks_reject_cross_site_requests(self):
        source = self.make_source(response(0, 0, 10, b"%"))
        server = self.start_server(source)
        port = server.server_address[1]
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        connection.request(
            "GET", f"/{server.token}/",
            headers={"Host": f"attacker.example:{port}"},
        )
        response_obj = connection.getresponse()
        self.assertEqual(response_obj.status, 403)
        response_obj.read()
        connection.close()

        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        connection.request(
            "GET", f"/{server.token}/",
            headers={"Origin": "https://attacker.example"},
        )
        response_obj = connection.getresponse()
        self.assertEqual(response_obj.status, 403)
        response_obj.read()
        connection.close()

    def test_missing_or_multiple_ranges_are_refused(self):
        source = self.make_source()
        server = self.start_server(source)
        path = f"/{server.token}/document.pdf"
        status, _, _ = self.request(server, "GET", path)
        self.assertEqual(status, 416)
        status, _, _ = self.request(
            server, "GET", path, {"Range": "bytes=0-1,4-5"},
        )
        self.assertEqual(status, 416)
        self.assertEqual(source.request_count, 0)

    def test_unversioned_remote_source_is_not_exposed_as_multi_range_resource(self):
        source = self.make_source(response(0, 1, 10, b"%P", etag=None))
        server = self.start_server(source)
        status, _, body = self.request(
            server, "GET", f"/{server.token}/document.pdf",
            {"Range": "bytes=0-1"},
        )
        self.assertEqual(status, 409)
        self.assertIn(b"revision validator", body)

    def test_gateway_refuses_non_loopback_binding(self):
        source = self.make_source()
        with self.assertRaises(PolicyError):
            LocalPDFRangeServer(source, host="0.0.0.0")



    def test_gateway_never_forwards_untrusted_remote_mime_type(self):
        upstream = response(0, 1, 10, b"%P")
        upstream.headers["content-type"] = "text/html"
        source = self.make_source(upstream)
        server = self.start_server(source)
        status, headers, body = self.request(
            server, "GET", f"/{server.token}/document.pdf",
            {"Range": "bytes=0-1"},
        )
        self.assertEqual(status, 206)
        self.assertEqual(headers["content-type"], "application/pdf")
        self.assertEqual(body, b"%P")

if __name__ == "__main__":
    unittest.main()
