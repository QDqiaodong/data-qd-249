import gzip
import threading
import unittest
from http.client import HTTPConnection

from http_encoding import EncodingOrigin


class OriginTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.payload = b"release-note\n" * 40
        cls.server = EncodingOrigin(("127.0.0.1", 0), {
            "/artifact": ("text/plain", cls.payload), "/tiny": ("text/plain", b"x")})
        cls.addClassCleanup(cls.server.server_close)
        worker = threading.Thread(target=cls.server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        cls.addClassCleanup(worker.join)
        cls.addClassCleanup(cls.server.shutdown)

    def request(self, encoding=None, *, method="GET", path="/artifact"):
        conn = HTTPConnection(*self.server.server_address, timeout=3)
        try:
            conn.putrequest(method, path, skip_accept_encoding=True)
            for header in ([encoding] if isinstance(encoding, str) else encoding or []):
                conn.putheader("Accept-Encoding", header)
            conn.endheaders()
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def test_gzip_and_identity_vary_and_have_wire_length(self):
        for accept in (None, ""):
            status, headers, body = self.request(accept)
            self.assertEqual((status, body), (200, self.payload))
            self.assertIsNone(headers.get("Content-Encoding"))
            self.assertEqual(headers["Vary"], "Accept-Encoding")
            self.assertEqual(int(headers["Content-Length"]), len(body))
        status, headers, body = self.request("gzip")
        self.assertEqual((status, headers["Content-Encoding"], gzip.decompress(body)), (200, "gzip", self.payload))
        self.assertEqual(headers["Vary"], "Accept-Encoding")
        self.assertEqual(int(headers["Content-Length"]), len(body))

    def test_weights_and_wildcard_override(self):
        self.assertIsNone(self.request("gzip;q=0.4")[1].get("Content-Encoding"))
        self.assertEqual(self.request(["identity;q=0.4", "gzip;q=0.9"])[1]["Content-Encoding"], "gzip")
        self.assertEqual(self.request("*;q=0, gzip;q=0.1")[1]["Content-Encoding"], "gzip")
        self.assertIsNone(self.request("*;q=1, gzip;q=0")[1].get("Content-Encoding"))

    def test_tiny_body_tie_and_required_gzip(self):
        self.assertIsNone(self.request("gzip", path="/tiny")[1].get("Content-Encoding"))
        status, headers, body = self.request("gzip, identity;q=0", path="/tiny")
        self.assertEqual((status, headers["Content-Encoding"], gzip.decompress(body)), (200, "gzip", b"x"))

    def test_head_matches_get_representation_without_body(self):
        _, expected, _ = self.request("gzip")
        status, headers, body = self.request("gzip", method="HEAD")
        self.assertEqual((status, body), (200, b""))
        for key in ("Content-Length", "Content-Encoding", "Content-Type", "Vary"):
            self.assertEqual(headers[key], expected[key])

    def test_refused_and_invalid(self):
        for encoding in ("br, identity;q=0", "*;q=0"):
            status, headers, body = self.request(encoding)
            self.assertEqual((status, headers["Vary"], body), (406, "Accept-Encoding", b""))
        for encoding in ("gzip;q=1.1", "gzip;q=NaN", ["gzip", "GZIP;q=0"]):
            self.assertEqual(self.request(encoding)[0], 400)
        self.assertEqual(self.request("gzip", path="/missing")[0], 404)
