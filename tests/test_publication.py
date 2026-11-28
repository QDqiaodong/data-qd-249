import gzip
import hashlib
import os
import tempfile
import threading
import unittest
from http.client import HTTPConnection

from http_encoding import EncodingOrigin, MAX_PUBLICATION_SIZE


class ShortReadStream:
    """Binary reader that hands out short chunks, like a real slow source."""

    def __init__(self, data, chunk=37):
        self._data = data
        self._pos = 0
        self._chunk = chunk
        self.closed_by_server = False

    def read(self, size=-1):
        if size is None or size < 0:
            size = len(self._data)
        start = self._pos
        end = min(len(self._data), start + min(size, self._chunk))
        self._pos = end
        return self._data[start:end]

    def close(self):
        self.closed_by_server = True


class EOFErrorStream:
    """Delivers all declared bytes, then raises OSError on the EOF check."""

    def __init__(self, data, chunk=100):
        self._data = data
        self._pos = 0
        self._chunk = chunk

    def read(self, size=-1):
        if self._pos >= len(self._data):
            raise OSError("source vanished while confirming EOF")
        start = self._pos
        end = min(len(self._data), start + min(size, self._chunk))
        self._pos = end
        return self._data[start:end]


class FailAtStream:
    """Raises OSError partway through delivery."""

    def __init__(self, data, fail_after):
        self._data = data
        self._pos = 0
        self._fail_after = fail_after

    def read(self, size=-1):
        if self._pos >= self._fail_after:
            raise OSError("read failure mid-stream")
        end = min(len(self._data), self._pos + size)
        chunk = self._data[self._pos:end]
        self._pos = end
        return chunk


class PublicationTestBase(unittest.TestCase):
    def setUp(self):
        self.workdir = tempfile.mkdtemp(prefix="pub-work-")
        self.addCleanup(self._cleanup_workdir)
        self.server = EncodingOrigin(
            ("127.0.0.1", 0),
            {"/static": ("text/plain", b"keep-me\n")},
            publication_path="/release/artifact",
            publication_dir=self.workdir)
        self.worker = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        self.worker.start()

    def _cleanup_workdir(self):
        try:
            self.server.shutdown()
            self.worker.join(timeout=5)
            self.server.server_close()
        finally:
            for name in os.listdir(self.workdir):
                os.unlink(os.path.join(self.workdir, name))
            os.rmdir(self.workdir)

    def request(self, encoding=None, *, method="GET", path="/release/artifact"):
        conn = HTTPConnection(*self.server.server_address, timeout=5)
        try:
            conn.putrequest(method, path, skip_accept_encoding=True)
            if isinstance(encoding, str):
                conn.putheader("Accept-Encoding", encoding)
            elif encoding:
                for header in encoding:
                    conn.putheader("Accept-Encoding", header)
            conn.endheaders()
            response = conn.getresponse()
            return response.status, response.headers, response.read(), conn
        except BaseException:
            conn.close()
            raise


class ConfigurationTest(PublicationTestBase):
    def test_404_before_first_publish(self):
        status, headers, body, conn = self.request()
        conn.close()
        self.assertEqual((status, body), (404, b"not found\n"))
        self.assertNotIn("Vary", headers)

    def test_unpaired_arguments_rejected(self):
        with self.assertRaises(ValueError):
            EncodingOrigin(("127.0.0.1", 0), {}, publication_path="/x")
        with self.assertRaises(ValueError):
            EncodingOrigin(("127.0.0.1", 0), {}, publication_dir=self.workdir)

    def test_bad_path_or_conflict_rejected(self):
        def make(**kwargs):
            return EncodingOrigin(("127.0.0.1", 0),
                                  {"/taken": ("text/plain", b"")}, **kwargs)

        for bad in ("relative", "/a?x=1", "/a#frag", "/a b"):
            with self.assertRaises(ValueError):
                make(publication_path=bad, publication_dir=self.workdir)
        with self.assertRaises(ValueError):
            make(publication_path="/taken", publication_dir=self.workdir)
        with tempfile.TemporaryDirectory() as _:
            missing = os.path.join(self.workdir, "does-not-exist")
            with self.assertRaises(ValueError):
                make(publication_path="/ok", publication_dir=missing)

    def test_publish_without_enablement_raises_runtime_error(self):
        plain = EncodingOrigin(("127.0.0.1", 0), {})
        try:
            with self.assertRaises(RuntimeError):
                plain.publish(ShortReadStream(b"x"), expected_size=1)
        finally:
            plain.server_close()


class PublishValidationTest(PublicationTestBase):
    def test_expected_size_validation(self):
        for bad in (-1, MAX_PUBLICATION_SIZE + 1, 1.0, "5", True, False, None):
            with self.assertRaises(ValueError):
                self.server.publish(ShortReadStream(b""), expected_size=bad)

    def test_short_and_long_declared_sizes_are_value_errors(self):
        data = bytes(range(256)) * 16
        with self.assertRaises(ValueError):
            self.server.publish(ShortReadStream(data), expected_size=len(data) + 1)
        with self.assertRaises(ValueError):
            self.server.publish(ShortReadStream(data), expected_size=len(data) - 1)

    def test_source_io_error_is_oserror_and_candidate_removed(self):
        data = b"z" * 4096
        with self.assertRaises(OSError):
            self.server.publish(FailAtStream(data, 1000), expected_size=len(data))
        with self.assertRaises(OSError):
            self.server.publish(EOFErrorStream(data), expected_size=len(data))
        self.assertEqual(os.listdir(self.workdir), [])

    def test_server_does_not_close_caller_object(self):
        source = ShortReadStream(b"abc")
        self.server.publish(source, expected_size=3)
        self.assertFalse(source.closed_by_server)

    def test_zero_byte_artifact(self):
        self.server.publish(ShortReadStream(b""), expected_size=0)
        status, headers, body, conn = self.request("gzip, identity;q=0")
        conn.close()
        self.assertEqual(status, 200)
        self.assertEqual(gzip.decompress(body), b"")
        self.assertEqual(int(headers["Content-Length"]), len(body))


class PublishedDownloadTest(PublicationTestBase):
    def setUp(self):
        super().setUp()
        self.data = os.urandom(20000)  # incompressible random bytes
        self.server.publish(ShortReadStream(self.data), expected_size=len(self.data))

    def test_identity_and_gzip_representations(self):
        status, headers, body, conn = self.request(None)
        conn.close()
        self.assertEqual(status, 200)
        self.assertEqual(body, self.data)
        self.assertEqual(headers["Content-Type"], "application/octet-stream")
        self.assertEqual(headers["Vary"], "Accept-Encoding")
        self.assertIsNone(headers.get("Content-Encoding"))
        self.assertEqual(int(headers["Content-Length"]), len(self.data))

        status, headers, body, conn = self.request("gzip")
        conn.close()
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Encoding"], "gzip")
        self.assertEqual(int(headers["Content-Length"]), len(body))
        self.assertEqual(gzip.decompress(body), self.data)

    def test_head_matches_get_without_body(self):
        _, get_headers, _, conn = self.request("gzip")
        conn.close()
        status, head_headers, body, conn = self.request("gzip", method="HEAD")
        conn.close()
        self.assertEqual((status, body), (200, b""))
        for key in ("Content-Length", "Content-Encoding", "Content-Type", "Vary"):
            self.assertEqual(head_headers[key], get_headers[key])

    def test_negotiation_rules_carry_over(self):
        status, _, body, conn = self.request("br, identity;q=0")
        conn.close()
        self.assertEqual((status, body), (406, b""))
        status, _, _, conn = self.request("gzip;q=NaN")
        conn.close()
        self.assertEqual(status, 400)
        status, _, _, conn = self.request(path="/release/artifact?token=abc")
        conn.close()
        self.assertEqual(status, 200)
        status, _, _, conn = self.request(path="/release/artifact/other")
        conn.close()
        self.assertEqual(status, 404)

    def test_threshold_uses_original_size(self):
        small = os.urandom(10)
        self.server.publish(ShortReadStream(small), expected_size=len(small))
        # Equal weights: gzip only when original size >= threshold (default 128).
        status, headers, _, conn = self.request("gzip, identity")
        conn.close()
        self.assertIsNone(headers.get("Content-Encoding"))
        status, headers, _, conn = self.request("gzip, identity;q=0")
        conn.close()
        self.assertEqual(headers.get("Content-Encoding"), "gzip")

    def test_static_paths_keep_original_behavior_when_enabled(self):
        status, headers, body, conn = self.request(path="/static")
        conn.close()
        self.assertEqual((status, body), (200, b"keep-me\n"))
        self.assertEqual(headers["Content-Type"], "text/plain")

    def test_failed_publish_keeps_current_artifact(self):
        before = self.server._publication
        with self.assertRaises(OSError):
            self.server.publish(EOFErrorStream(b"x" * 128), expected_size=128)
        self.assertIs(self.server._publication, before)
        status, _, body, conn = self.request()
        conn.close()
        self.assertEqual((status, body), (200, self.data))
        # Only the two body files of the current artifact remain.
        self.assertEqual(len(os.listdir(self.workdir)), 2)


class HandoffTest(PublicationTestBase):
    """The release-to-release handoff with a paused in-flight GET."""

    def test_paused_old_get_finishes_while_new_version_is_live(self):
        artifact_a = os.urandom(64 * 1024)
        digest_a = hashlib.sha256(artifact_a).digest()
        self.server.publish(ShortReadStream(artifact_a),
                            expected_size=len(artifact_a))

        # HEAD that explicitly refuses identity -> gzip representation.
        head_status, head_headers, head_body, head_conn = self.request(
            "gzip, identity;q=0", method="HEAD")
        head_conn.close()
        self.assertEqual(head_status, 200)
        self.assertEqual(head_headers["Content-Encoding"], "gzip")
        expected_wire = int(head_headers["Content-Length"])

        # Start the same GET but stop reading after the response headers.
        get_conn = HTTPConnection(*self.server.server_address, timeout=10)
        try:
            get_conn.putrequest("GET", "/release/artifact",
                                skip_accept_encoding=True)
            get_conn.putheader("Accept-Encoding", "gzip, identity;q=0")
            get_conn.endheaders()
            response = get_conn.getresponse()
            self.assertEqual(response.status, 200)
            for key in ("Content-Length", "Content-Encoding", "Vary"):
                self.assertEqual(response.headers[key], head_headers[key])

            # A publish whose EOF-confirming read raises must not swap versions.
            artifact_b = os.urandom(48 * 1024)
            with self.assertRaises(OSError):
                self.server.publish(EOFErrorStream(artifact_b),
                                    expected_size=len(artifact_b))
            status, headers, _, probe = self.request(
                "gzip, identity;q=0", method="HEAD")
            probe.close()
            self.assertEqual(status, 200)
            self.assertEqual(int(headers["Content-Length"]), expected_wire)

            # Now publish B cleanly on a second connection's timeline.
            self.server.publish(ShortReadStream(artifact_b),
                                expected_size=len(artifact_b))
            status, headers, body_b, probe = self.request()
            probe.close()
            self.assertEqual(status, 200)
            self.assertIsNone(headers.get("Content-Encoding"))
            self.assertEqual((len(body_b), hashlib.sha256(body_b).digest()),
                             (len(artifact_b), hashlib.sha256(artifact_b).digest()))

            # The paused connection still streams the whole old gzip body.
            wire = response.read()
            self.assertEqual(len(wire), expected_wire)
            self.assertEqual(hashlib.sha256(gzip.decompress(wire)).digest(),
                             digest_a)
        finally:
            get_conn.close()

        # Old artifact reclaimed once every in-flight request ended.
        self.assertEqual(len(os.listdir(self.workdir)), 2)


class ReclamationTest(PublicationTestBase):
    def test_repeated_publishes_do_not_accumulate_bodies(self):
        for index in range(5):
            payload = bytes([index]) * (1024 + index)
            self.server.publish(ShortReadStream(payload),
                                expected_size=len(payload))
            # One identity file + one gzip file of the current version only.
            self.assertEqual(len(os.listdir(self.workdir)), 2)
        status, _, body, conn = self.request()
        conn.close()
        self.assertEqual((status, body), (200, bytes([4]) * 1028))

    def test_server_close_releases_work_data(self):
        payload = b"close me\n" * 100
        self.server.publish(ShortReadStream(payload), expected_size=len(payload))
        self.server.shutdown()
        self.worker.join(timeout=5)
        self.server.server_close()
        self.assertEqual(os.listdir(self.workdir), [])
        # The server instance is closed; its publication slot is empty.
        self.assertIsNone(self.server._publication)


if __name__ == "__main__":
    unittest.main()
