import gzip
import hashlib
import http.client
import os
import shutil
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import http_encoding
from http_encoding import EncodingOrigin, ReplicaSpec

BLOCK = 4 * 1024
WATCHDOG = 10.0


def wait_event(event, label):
    if not event.wait(WATCHDOG):
        raise AssertionError("watchdog timed out waiting for %s" % label)


def block_digests(data, block_size):
    return tuple(
        hashlib.sha256(data[start:start + block_size]).hexdigest()
        for start in range(0, len(data), block_size))


class ScriptedUpstreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def log_exception(self, exc_type, exc_value, exc_tb):
        # The origin deliberately closes rejected responses before the scripted
        # upstream finishes writing; a broken pipe on that side is expected.
        if issubclass(exc_type, (BrokenPipeError, ConnectionResetError)):
            return
        super().log_exception(exc_type, exc_value, exc_tb)

    def do_GET(self):
        state = self.server.scripted
        with state["lock"]:
            state["log"].append(dict(self.headers))
            scenario = state["queue"].pop(0)
            data = state["data"]
        range_header = self.headers["Range"]
        spec = range_header.partition("=")[2]
        start_text, end_text = spec.split("-")
        start, end = int(start_text), int(end_text) + 1

        def send_headers(status, headers, body_end=end):
            self.send_response(status)
            for name, value in headers:
                self.send_header(name, value)
            if not any(name.lower() == "content-length"
                       for name, _ in headers):
                self.send_header("Content-Length", str(body_end - start))
            self.end_headers()

        kind = scenario["kind"]
        if kind == "good-pause-1":
            # One response spanning missing blocks 1..5.  Headers go out at
            # once; the body stops after block 1 until the test resumes the
            # event, while keeping the socket open.  Block 2 carries corrupt
            # bytes and block 5 is truncated when the connection later closes,
            # so a single response exercises every body-level failure reason.
            block_size = BLOCK
            first_block = start // block_size

            def relative_block(ordinal):
                number = first_block + ordinal
                b_start = number * block_size
                b_end = min(len(data), b_start + block_size)
                if number == 2:
                    corrupted = bytearray(data[b_start:b_end])
                    corrupted[0] ^= 0xFF
                    return bytes(corrupted)
                return data[b_start:b_end]

            self.send_response(206)
            self.send_header(
                "Content-Range",
                "bytes %d-%d/%d" % (start, end - 1, len(data)))
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(end - start))
            self.end_headers()
            self.wfile.write(relative_block(0))  # block 1, then pause
            self.wfile.flush()
            state["paused"].set()
            wait_event(state["resume"], "upstream resume")
            self.wfile.write(relative_block(1))  # block 2: corrupt
            self.wfile.write(relative_block(2))  # block 3: good
            self.wfile.write(relative_block(3))  # block 4: good
            # Block 5: only a small prefix, then the connection ends.
            self.wfile.write(relative_block(4)[:32])
        elif kind == "good":
            send_headers(206, [
                ("Content-Range", "bytes %d-%d/%d"
                 % (start, end - 1, len(data)))])
            self.wfile.write(data[start:end])
        elif kind == "bad-range":
            # Correct body, wrong Content-Range: the whole segment is rejected.
            send_headers(206, [
                ("Content-Range", "bytes %d-%d/%d"
                 % (start, end, len(data) + 1))])
            self.wfile.write(data[start:end])
        elif kind == "wrong-status":
            send_headers(200, [("Content-Type", "application/octet-stream")])
            self.wfile.write(data[start:end])
        elif kind == "chunked":
            self.send_response(206)
            self.send_header(
                "Content-Range",
                "bytes %d-%d/%d" % (start, end - 1, len(data)))
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            payload = data[start:end]
            self.wfile.write(("%x\r\n" % len(payload)).encode("ascii"))
            self.wfile.write(payload + b"\r\n0\r\n\r\n")
        elif kind == "corrupt":
            send_headers(206, [
                ("Content-Range", "bytes %d-%d/%d"
                 % (start, end - 1, len(data)))])
            body = bytearray(data[start:end])
            body[0] ^= 0xFF  # flip the first byte: digest must not match
            self.wfile.write(bytes(body))
        elif kind == "short":
            # Advertise the full length, then end the connection prematurely.
            send_headers(206, [
                ("Content-Range", "bytes %d-%d/%d"
                 % (start, end - 1, len(data)))])
            self.wfile.write(data[start:end - 7])
        elif kind == "hold":
            state["hold_entered"].set()
            wait_event(state["hold_release"], "upstream hold release")
            send_headers(206, [
                ("Content-Range", "bytes %d-%d/%d"
                 % (start, end - 1, len(data)))])
            self.wfile.write(data[start:end])
        else:
            raise AssertionError("unknown scenario kind: %s" % kind)


class ReplicaTestBase(unittest.TestCase):
    path = "/repair/artifact"

    def start_upstream(self, data, queue):
        state = {
            "data": data, "queue": queue, "log": [],
            "lock": threading.Lock(),
            "paused": threading.Event(), "resume": threading.Event(),
            "hold_entered": threading.Event(),
            "hold_release": threading.Event()}
        server = ThreadingHTTPServer(("127.0.0.1", 0),
                                     ScriptedUpstreamHandler)
        server.scripted = state
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        return server, thread, state

    def stop_upstream(self, server, thread):
        server.shutdown()
        thread.join(WATCHDOG)
        server.server_close()

    def make_origin(self, data, block_size, seed, target, upstream_url,
                    resources=None):
        spec = ReplicaSpec(
            path=self.path, upstream_url=upstream_url,
            seed_path=seed, target_path=target, size=len(data),
            block_size=block_size, sha256=block_digests(data, block_size))
        return EncodingOrigin(
            ("127.0.0.1", 0),
            resources if resources is not None
            else {"/static": ("text/plain", b"static asset\n")},
            replica=spec)

    def request(self, server, *, method="GET", range_header=None,
                accept=None):
        conn = HTTPConnection(*server.server_address, timeout=WATCHDOG)
        try:
            conn.putrequest(method, self.path, skip_accept_encoding=True)
            if accept is not None:
                conn.putheader("Accept-Encoding", accept)
            if range_header is not None:
                conn.putheader("Range", range_header)
            conn.endheaders()
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def assert_unavailable(self, server, range_header):
        status, headers, body = self.request(
            server, range_header=range_header)
        self.assertEqual((status, body), (503, b""))
        self.assertEqual(headers["Vary"], "Accept-Encoding")


class AcceptanceTest(ReplicaTestBase):
    """The end-to-end loopback scenario described in the task statement."""

    def setUp(self):
        # Seven blocks; block 6 is short by 17 bytes.
        self.data = os.urandom(7 * BLOCK - 17)
        self.assertEqual(len(self.data), 7 * BLOCK - 17)
        self.block_size = BLOCK
        # Only blocks 0 and 6 are correct in the local seed.
        seed = bytearray(os.urandom(len(self.data)))
        seed[0:BLOCK] = self.data[0:BLOCK]
        seed[6 * BLOCK:] = self.data[6 * BLOCK:]
        self.seed_bytes = bytes(seed)

        self.tmp = tempfile.mkdtemp(prefix="replica-acc-")
        self.seed_path = os.path.join(self.tmp, "seed.bin")
        self.target_path = os.path.join(self.tmp, "artifact.bin")
        with open(self.seed_path, "wb") as handle:
            handle.write(self.seed_bytes)

        queue = [
            {"kind": "good-pause-1"},
            {"kind": "bad-range"}, {"kind": "good"},
            {"kind": "good"}]
        self.upstream, self.up_thread, self.script = self.start_upstream(
            self.data, queue)
        self.up_url = "http://127.0.0.1:%d/pool/a?token=abc" % \
            self.upstream.server_address[1]
        self.server = self.make_origin(
            self.data, BLOCK, self.seed_path, self.target_path, self.up_url)
        self.worker = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.worker.start()

    def tearDown(self):
        self.server.shutdown()
        self.worker.join(WATCHDOG)
        self.server.server_close()
        self.stop_upstream(self.upstream, self.up_thread)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def block_interval(self, number):
        start = number * BLOCK
        end = min(len(self.data), start + BLOCK)
        return start, end

    def test_full_repair_scenario_over_real_loopback(self):
        # Seed-verified blocks are readable before any repair call.
        status, headers, body = self.request(
            self.server, range_header="bytes=0-%d" % (BLOCK - 1))
        self.assertEqual(status, 206)
        self.assertEqual(body, self.data[0:BLOCK])
        start6, end6 = self.block_interval(6)
        status, _, body = self.request(
            self.server, range_header="bytes=%d-%d" % (start6, end6 - 1))
        self.assertEqual((status, body),
                         (206, self.data[start6:end6]))

        # The same boundary GET is 503 before the first repair.
        boundary = "bytes=0-%d" % (2 * BLOCK - 1)
        self.assert_unavailable(self.server, boundary)

        block_one = threading.Event()

        def on_verified(number):
            if number == 1:
                block_one.set()

        repair_thread = threading.Thread(
            target=lambda: self.script.setdefault(
                "result", self.server.repair_replica(on_verified)))
        repair_thread.start()
        wait_event(block_one, "block 1 verification callback")
        wait_event(self.script["paused"], "upstream pause after block 1")

        # While the same upstream response is still open, the boundary GET
        # returns the exact verified bytes without waiting for the repair.
        status, headers, body = self.request(
            self.server, range_header=boundary)
        self.assertEqual(status, 206)
        self.assertEqual(body, self.data[0:2 * BLOCK])
        self.assertEqual(
            headers["Content-Range"],
            "bytes 0-%d/%d" % (2 * BLOCK - 1, len(self.data)))
        self.assertEqual(int(headers["Content-Length"]), len(body))
        self.assertEqual(headers["Accept-Ranges"], "bytes")
        self.assertEqual(headers["Content-Type"], "application/octet-stream")

        # Full-file reads stay unavailable and the target does not exist yet.
        status, headers, head_body = self.request(self.server, method="HEAD")
        self.assertEqual((status, head_body), (503, b""))
        self.assertFalse(os.path.exists(self.target_path))

        # Let the upstream finish blocks 2..5 of the same response.
        self.script["resume"].set()
        repair_thread.join(WATCHDOG)
        self.assertFalse(repair_thread.is_alive())
        first = self.script["result"]

        # Exactly one upstream request, covering missing blocks 1..5 only.
        self.assertEqual(len(self.script["log"]), 1)
        self.assertEqual(self.script["log"][0]["Range"],
                         "bytes=%d-%d" % (BLOCK, 6 * BLOCK - 1))
        self.assertEqual(first["verified"], [1, 3, 4])
        self.assertEqual(first["failures"], {
            2: "digest-mismatch", 5: "short-body"})
        self.assertFalse(first["complete"])

        # Independently readable repaired blocks.
        for number in (1, 3, 4):
            start, end = self.block_interval(number)
            status, _, body = self.request(
                self.server,
                range_header="bytes=%d-%d" % (start, end - 1))
            self.assertEqual(status, 206)
            self.assertEqual(body, self.data[start:end])

        # A GET spanning verified block 4 and missing block 5 sends nothing.
        self.assert_unavailable(
            self.server,
            "bytes=%d-%d" % (4 * BLOCK, 6 * BLOCK - 1))

        # -- Second call: only blocks 2 and 5 are requested. ---------------
        second = self.server.repair_replica()
        requested = [entry["Range"] for entry in self.script["log"][1:]]
        self.assertEqual(requested, [
            "bytes=%d-%d" % (2 * BLOCK, 3 * BLOCK - 1),
            "bytes=%d-%d" % (5 * BLOCK, 6 * BLOCK - 1)])
        self.assertEqual(second["verified"], [5])
        self.assertEqual(second["failures"], {2: "upstream-response"})
        self.assertFalse(second["complete"])

        # Block 2 stayed unreadable; block 5 is now readable.
        self.assert_unavailable(
            self.server,
            "bytes=%d-%d" % (2 * BLOCK, 3 * BLOCK - 1))
        status, _, body = self.request(
            self.server,
            range_header="bytes=%d-%d" % (5 * BLOCK, 6 * BLOCK - 1))
        self.assertEqual(status, 206)
        self.assertEqual(body, self.data[5 * BLOCK:6 * BLOCK])

        # -- Third call: only block 2; final delivery fails on a directory. -
        def occupy_target(number):
            os.mkdir(self.target_path)

        with self.assertRaises(OSError):
            self.server.repair_replica(occupy_target)
        # The repaired block is readable even though delivery failed.
        status, _, body = self.request(
            self.server,
            range_header="bytes=%d-%d" % (2 * BLOCK, 3 * BLOCK - 1))
        self.assertEqual(status, 206)
        self.assertEqual(body, self.data[2 * BLOCK:3 * BLOCK])
        status, _, head_body = self.request(self.server, method="HEAD")
        self.assertEqual((status, head_body), (503, b""))

        # -- Retry after the fault clears: no upstream traffic at all. ------
        requests_before = len(self.script["log"])
        os.rmdir(self.target_path)
        third = self.server.repair_replica()
        self.assertEqual(third,
                         {"verified": [], "failures": {}, "complete": True})
        self.assertEqual(len(self.script["log"]), requests_before)

        # Independent reads: local file and full GET.
        with open(self.target_path, "rb") as handle:
            self.assertEqual(handle.read(), self.data)
        status, headers, body = self.request(self.server)
        self.assertEqual(status, 200)
        self.assertEqual(body, self.data)
        self.assertEqual(int(headers["Content-Length"]), len(self.data))
        self.assertEqual(headers["Accept-Ranges"], "bytes")
        status, headers, head_body = self.request(self.server, method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(head_body, b"")
        self.assertEqual(int(headers["Content-Length"]), len(self.data))

        # Another call after delivery: complete, no work, no upstream traffic.
        again = self.server.repair_replica()
        self.assertEqual(again,
                         {"verified": [], "failures": {}, "complete": True})
        self.assertEqual(len(self.script["log"]), requests_before)

        # Negotiation / range edge cases on the replica path.
        status, headers, body = self.request(
            self.server, accept="gzip, identity;q=0")
        self.assertEqual((status, body), (406, b""))
        self.assertEqual(headers["Vary"], "Accept-Encoding")
        status, headers, body = self.request(
            self.server, accept="gzip;q=NaN")
        self.assertEqual(status, 400)
        status, headers, _ = self.request(
            self.server, range_header="bytes=%d-%d"
            % (len(self.data), len(self.data) + 10))
        self.assertEqual(status, 416)
        self.assertEqual(headers["Content-Range"],
                         "bytes */%d" % len(self.data))

        # The old static resource still negotiates gzip unchanged.
        conn = HTTPConnection(*self.server.server_address, timeout=WATCHDOG)
        try:
            conn.request("GET", "/static",
                         headers={"Accept-Encoding": "gzip, identity;q=0"})
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader("Content-Encoding"), "gzip")
            self.assertEqual(gzip.decompress(response.read()),
                             b"static asset\n")
        finally:
            conn.close()


class ConfigurationTest(ReplicaTestBase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="replica-cfg-")
        self.block_size = BLOCK
        self.data = os.urandom(3 * BLOCK)
        self.seed_path = os.path.join(self.tmp, "seed.bin")
        with open(self.seed_path, "wb") as handle:
            handle.write(self.data)
        self.upstream, self.up_thread, _ = self.start_upstream(
            self.data, [{"kind": "good"}])
        self.base_url = "http://127.0.0.1:%d/pool" % \
            self.upstream.server_address[1]

    def tearDown(self):
        self.stop_upstream(self.upstream, self.up_thread)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_spec(self, **overrides):
        values = dict(
            path="/r", upstream_url=self.base_url,
            seed_path=self.seed_path,
            target_path=os.path.join(self.tmp, "out.bin"),
            size=len(self.data), block_size=BLOCK,
            sha256=block_digests(self.data, BLOCK))
        values.update(overrides)
        return ReplicaSpec(**values)

    def make(self, **overrides):
        return EncodingOrigin(("127.0.0.1", 0), {},
                              replica=self.make_spec(**overrides))

    def test_size_and_block_size_validation(self):
        max_replica = 32 * 1024 * 1024
        for bad_size in (0, max_replica + 1, 1.5, "8", True, False, None):
            with self.assertRaises(ValueError):
                self.make(size=bad_size)
        for bad_block in (3 * 1024, 512, 512 * 1024, 8000, 1.0, True, False):
            with self.assertRaises(ValueError):
                self.make(block_size=bad_block)

    def test_digest_validation(self):
        good = block_digests(self.data, BLOCK)
        with self.assertRaises(ValueError):
            self.make(sha256=good[:-1])
        with self.assertRaises(ValueError):
            self.make(sha256=good + (good[0],))
        with self.assertRaises(ValueError):
            self.make(sha256=tuple(d.upper() for d in good))
        with self.assertRaises(ValueError):
            self.make(sha256=tuple(d[:-1] + "g" for d in good))
        with self.assertRaises(ValueError):
            self.make(sha256=list(good[0]))

    def test_upstream_url_validation(self):
        for bad_url in (
                "https://127.0.0.1/pool",
                "http:///pool",
                "http://user:pass@127.0.0.1/pool",
                "http://127.0.0.1/pool#frag",
                "http://127.0.0.1:bad/pool",
                "ftp://127.0.0.1/pool", 5, ""):
            with self.assertRaises(ValueError):
                self.make(upstream_url=bad_url)
        # Port and query are accepted.
        origin = self.make(
            upstream_url="http://127.0.0.1:%d/pool?x=1&y=2"
            % self.upstream.server_address[1])
        origin.server_close()

    def test_path_conflicts_and_shape(self):
        with self.assertRaises(ValueError):
            EncodingOrigin(
                ("127.0.0.1", 0), {"/r": ("text/plain", b"x")},
                replica=self.make_spec())
        with self.assertRaises(ValueError):
            self.make(path="relative")
        with self.assertRaises(ValueError):
            self.make(path="/r?x=1")
        with self.assertRaises(ValueError):
            self.make(path="/r#f")

    def test_delivery_quotas_conflict(self):
        with self.assertRaises(ValueError):
            EncodingOrigin(("127.0.0.1", 0), {},
                           replica=self.make_spec(),
                           delivery_quotas=[1024])

    def test_seed_and_target_validation(self):
        wrong_size = os.path.join(self.tmp, "wrong.bin")
        with open(wrong_size, "wb") as handle:
            handle.write(self.data[:-1])
        with self.assertRaises(ValueError):
            self.make(seed_path=wrong_size)
        missing = os.path.join(self.tmp, "no-such-seed.bin")
        with self.assertRaises(ValueError):
            self.make(seed_path=missing)
        existing = os.path.join(self.tmp, "exists.bin")
        with open(existing, "wb") as handle:
            handle.write(b"x")
        with self.assertRaises(ValueError):
            self.make(target_path=existing)
        with self.assertRaises(ValueError):
            self.make(target_path=os.path.join(
                self.tmp, "no-such-dir", "out.bin"))

    def test_replica_coexists_with_publication_and_static(self):
        workdir = tempfile.mkdtemp(prefix="replica-pub-")
        try:
            origin = EncodingOrigin(
                ("127.0.0.1", 0),
                {"/s": ("text/plain", b"static")},
                publication_path="/release", publication_dir=workdir,
                replica=self.make_spec(path="/r"))
            self.assertEqual(origin.replica_path, "/r")
            origin.server_close()
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    def test_publication_path_conflict_rejected(self):
        workdir = tempfile.mkdtemp(prefix="replica-pub2-")
        try:
            with self.assertRaises(ValueError):
                EncodingOrigin(
                    ("127.0.0.1", 0), {},
                    publication_path="/r", publication_dir=workdir,
                    replica=self.make_spec(path="/r"))
        finally:
            shutil.rmtree(workdir, ignore_errors=True)


class RangeProtocolTest(ReplicaTestBase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="replica-range-")
        self.data = os.urandom(4 * BLOCK + 10)
        self.seed_path = os.path.join(self.tmp, "seed.bin")
        # Only block 0 matches.
        seed = bytearray(b"\xAB" * len(self.data))
        seed[:BLOCK] = self.data[:BLOCK]
        with open(self.seed_path, "wb") as handle:
            handle.write(bytes(seed))
        self.target_path = os.path.join(self.tmp, "out.bin")
        self.upstream, self.up_thread, self.script = self.start_upstream(
            self.data, [{"kind": "good"}] * 4)
        self.url = "http://127.0.0.1:%d/p" % self.upstream.server_address[1]
        self.server = self.make_origin(
            self.data, BLOCK, self.seed_path, self.target_path, self.url)
        self.worker = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.worker.start()

    def tearDown(self):
        self.server.shutdown()
        self.worker.join(WATCHDOG)
        self.server.server_close()
        self.stop_upstream(self.upstream, self.up_thread)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_malformed_ranges_are_400(self):
        for bad in ("bytes=0-", "bytes=-100", "bytes=0-99,100-199",
                    "bytes=100-99", "chars=0-99", "bytes=0-0x10",
                    "bytes =0-99"):
            status, _, body = self.request(
                self.server, range_header=bad)
            self.assertEqual((status, body), (400, b""), bad)
        # Repeated Range fields are rejected.
        conn = HTTPConnection(*self.server.server_address, timeout=WATCHDOG)
        try:
            conn.putrequest("GET", self.path, skip_accept_encoding=True)
            conn.putheader("Range", "bytes=0-99")
            conn.putheader("Range", "bytes=100-199")
            conn.endheaders()
            response = conn.getresponse()
            self.assertEqual((response.status, response.read()), (400, b""))
        finally:
            conn.close()

    def test_end_beyond_size_is_clamped(self):
        # First repair everything so the whole span is verified.
        self.server.repair_replica()
        status, headers, body = self.request(
            self.server,
            range_header="bytes=0-%d" % (len(self.data) + 999))
        self.assertEqual(status, 206)
        self.assertEqual(body, self.data)
        self.assertEqual(
            headers["Content-Range"],
            "bytes 0-%d/%d" % (len(self.data) - 1, len(self.data)))

    def test_416_and_negotiation_precedence(self):
        status, headers, _ = self.request(
            self.server, range_header="bytes=%d-%d"
            % (len(self.data), len(self.data) + 5))
        self.assertEqual(status, 416)
        self.assertEqual(headers["Content-Range"],
                         "bytes */%d" % len(self.data))
        # Negotiation is evaluated first even though blocks are missing.
        status, _, body = self.request(
            self.server, range_header="bytes=0-10",
            accept="gzip, identity;q=0")
        self.assertEqual((status, body), (406, b""))

    def test_unverified_span_sends_nothing(self):
        # bytes=0-4095 covers only block 0 (verified); extending one byte into
        # block 1 makes the whole span unavailable until block 1 is repaired.
        status, headers, body = self.request(
            self.server, range_header="bytes=0-%d" % (BLOCK - 1))
        self.assertEqual(status, 206)
        self.assert_unavailable(self.server, "bytes=0-%d" % BLOCK)
        # A fully verified sub-block range works before any repair.
        status, headers, body = self.request(
            self.server, range_header="bytes=10-19")
        self.assertEqual((status, body), (206, self.data[10:20]))
        self.assertEqual(
            headers["Content-Range"],
            "bytes 10-19/%d" % len(self.data))


class FailureReasonTest(ReplicaTestBase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="replica-fail-")
        self.block_size = BLOCK
        self.data = os.urandom(6 * BLOCK)
        self.seed_path = os.path.join(self.tmp, "seed.bin")
        self.target_path = os.path.join(self.tmp, "out.bin")

    def write_seed(self, matching):
        """Build a seed whose block numbers in ``matching`` are correct."""
        seed = bytearray(b"\xAB" * len(self.data))
        for number in matching:
            start = number * BLOCK
            seed[start:start + BLOCK] = self.data[start:start + BLOCK]
        with open(self.seed_path, "wb") as handle:
            handle.write(bytes(seed))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_repair(self, queue, matching=()):
        self.write_seed(matching)
        upstream, thread, state = self.start_upstream(self.data, queue)
        url = "http://127.0.0.1:%d/p" % upstream.server_address[1]
        server = self.make_origin(
            self.data, BLOCK, self.seed_path, self.target_path, url)
        return server, upstream, thread, state

    def finish(self, server, upstream, thread):
        server.server_close()
        self.stop_upstream(upstream, thread)

    def test_header_and_body_failure_reasons(self):
        # Seed-verified even blocks split the missing odd blocks into separate
        # one-block segments, so each failure reason is observed independently.
        server, upstream, thread, log = self.run_repair([
            {"kind": "wrong-status"},
            {"kind": "chunked"},
            {"kind": "corrupt"}], matching=(0, 2, 4))
        try:
            report = server.repair_replica()
            self.assertEqual(report["failures"], {
                1: "upstream-response",
                3: "upstream-response",
                5: "digest-mismatch"})
            self.assertEqual(report["verified"], [])
            self.assertFalse(report["complete"])
            # Each segment was attempted exactly once despite the failures.
            self.assertEqual(len(log["log"]), 3)
        finally:
            self.finish(server, upstream, thread)

    def test_short_body_and_then_recovery(self):
        server, upstream, thread, _ = self.run_repair(
            [{"kind": "short"}, {"kind": "good"}],
            matching=tuple(n for n in range(6) if n != 1))
        try:
            report = server.repair_replica()
            self.assertEqual(report["failures"], {1: "short-body"})
            # The next call only asks for the still-missing block.
            report = server.repair_replica()
            self.assertEqual(report["verified"], [1])
            self.assertTrue(report["complete"])
            with open(self.target_path, "rb") as handle:
                self.assertEqual(handle.read(), self.data)
        finally:
            self.finish(server, upstream, thread)

    def test_upstream_io_timeout(self):
        previous = http_encoding.REPLICA_UPSTREAM_TIMEOUT
        http_encoding.REPLICA_UPSTREAM_TIMEOUT = 0.15
        try:
            server, upstream, thread, _ = self.run_repair(
                [{"kind": "hold"}],
                matching=tuple(n for n in range(6) if n != 1))
            try:
                report = server.repair_replica()
            finally:
                self.finish(server, upstream, thread)
        finally:
            http_encoding.REPLICA_UPSTREAM_TIMEOUT = previous
        self.assertEqual(report["failures"], {1: "upstream-io"})
        self.assertEqual(report["verified"], [])


class SegmentPlanningTest(ReplicaTestBase):
    def test_segments_are_split_at_block_boundaries_under_one_mib(self):
        block_size = BLOCK
        count = 300
        data = os.urandom(count * block_size)
        tmp = tempfile.mkdtemp(prefix="replica-split-")
        try:
            seed = bytearray(os.urandom(len(data)))
            seed[:block_size] = data[:block_size]  # only block 0 matches
            seed_path = os.path.join(tmp, "seed.bin")
            with open(seed_path, "wb") as handle:
                handle.write(bytes(seed))
            target_path = os.path.join(tmp, "out.bin")
            upstream, thread, state = self.start_upstream(
                data, [{"kind": "good"}] * 2)
            try:
                url = "http://127.0.0.1:%d/p" % upstream.server_address[1]
                server = self.make_origin(
                    data, block_size, seed_path, target_path, url)
                try:
                    report = server.repair_replica()
                    self.assertTrue(report["complete"])
                    self.assertEqual(len(state["log"]), 2)
                    # 256 blocks == 1 MiB; the split never crosses a block.
                    self.assertEqual(state["log"][0]["Range"],
                                     "bytes=%d-%d"
                                     % (block_size, 257 * block_size - 1))
                    self.assertEqual(state["log"][1]["Range"],
                                     "bytes=%d-%d"
                                     % (257 * block_size,
                                        count * block_size - 1))
                    with open(target_path, "rb") as handle:
                        self.assertEqual(handle.read(), data)
                finally:
                    server.server_close()
            finally:
                self.stop_upstream(upstream, thread)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class SeedOnlyDeliveryTest(ReplicaTestBase):
    def test_fully_matching_seed_delivers_without_upstream(self):
        block_size = BLOCK
        data = os.urandom(3 * block_size + 5)
        tmp = tempfile.mkdtemp(prefix="replica-seed-")
        try:
            seed_path = os.path.join(tmp, "seed.bin")
            with open(seed_path, "wb") as handle:
                handle.write(data)
            target_path = os.path.join(tmp, "out.bin")
            upstream, thread, state = self.start_upstream(
                data, [{"kind": "good"}])
            try:
                url = "http://127.0.0.1:%d/p" % upstream.server_address[1]
                server = self.make_origin(
                    data, block_size, seed_path, target_path, url)
                worker = threading.Thread(
                    target=server.serve_forever,
                    kwargs={"poll_interval": 0.01}, daemon=True)
                worker.start()
                try:
                    # Blocks are readable straight after construction.
                    status, _, body = self.request_with(
                        server, "bytes=0-%d" % (block_size - 1))
                    self.assertEqual((status, body), (206, data[:block_size]))
                    report = server.repair_replica()
                    self.assertEqual(report,
                                     {"verified": [], "failures": {},
                                      "complete": True})
                    self.assertEqual(state["log"], [])
                    with open(target_path, "rb") as handle:
                        self.assertEqual(handle.read(), data)
                    again = server.repair_replica()
                    self.assertTrue(again["complete"])
                    self.assertEqual(state["log"], [])
                finally:
                    server.shutdown()
                    worker.join(WATCHDOG)
                    server.server_close()
            finally:
                self.stop_upstream(upstream, thread)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def request_with(self, server, range_header):
        conn = HTTPConnection(*server.server_address, timeout=WATCHDOG)
        try:
            conn.request("GET", self.path, headers={"Range": range_header})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()


class CloseCleanupTest(ReplicaTestBase):
    def test_close_removes_temporary_blocks_but_keeps_inputs(self):
        block_size = BLOCK
        data = os.urandom(2 * block_size)
        tmp = tempfile.mkdtemp(prefix="replica-close-")
        try:
            seed_path = os.path.join(tmp, "seed.bin")
            with open(seed_path, "wb") as handle:
                handle.write(data)
            target_path = os.path.join(tmp, "out.bin")
            upstream, thread, _ = self.start_upstream(
                data, [{"kind": "good"}])
            try:
                url = "http://127.0.0.1:%d/p" % upstream.server_address[1]
                server = self.make_origin(
                    data, block_size, seed_path, target_path, url)
                work_dir = server._replica._work_dir
                self.assertTrue(os.path.isdir(work_dir))
                server.repair_replica()
                server.server_close()
                self.assertFalse(os.path.exists(work_dir))
                self.assertTrue(os.path.isfile(seed_path))
                self.assertTrue(os.path.isfile(target_path))
            finally:
                self.stop_upstream(upstream, thread)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
