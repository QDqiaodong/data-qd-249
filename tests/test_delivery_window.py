"""Tests for the optional outbound delivery window (ticketed quota mode)."""

import gzip
import http.client
import os
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection

from http_encoding import (
    DeliveryWindow, EncodingOrigin, PLAIN_KEY, QuotaInfeasibleError,
    ReservationRequest, TICKET_HEADER, WindowLimitError,
    REASON_CANCELLED, REASON_COMPLETED, REASON_EXPIRED,
    REASON_TRANSPORT_FAILED, REASON_WINDOW_EXHAUSTED)


class _BytesStream:
    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, size=-1):
        end = len(self._data) if size is None or size < 0 else self._pos + size
        block = self._data[self._pos:end]
        self._pos += len(block)
        return block


class WindowTestBase(unittest.TestCase):
    resources = {"/N": ("text/plain", b"XYZ"), "/M": ("text/plain", b"mn"),
                 "/P": ("text/plain", b"0123456789A")}

    def make_origin(self, quotas, *, resources=None, publication=False):
        self.workdir = tempfile.mkdtemp(prefix="window-work-")
        self._auto_workdir = True
        self.addCleanup(self._cleanup)
        kwargs = {}
        if publication:
            kwargs = dict(publication_path="/release/artifact",
                          publication_dir=self.workdir)
        origin = EncodingOrigin(
            ("127.0.0.1", 0),
            resources if resources is not None else dict(self.resources),
            delivery_quotas=list(quotas), **kwargs)
        self.worker = threading.Thread(
            target=origin.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.worker.start()
        self.addCleanup(self._stop, origin)
        return origin

    def _stop(self, origin):
        origin.shutdown()
        self.worker.join(timeout=5)
        origin.server_close()

    def _cleanup(self):
        # Tests that own their publication directory manage it themselves.
        if not getattr(self, "_auto_workdir", False):
            return
        if not os.path.isdir(self.workdir):
            return
        for name in os.listdir(self.workdir):
            os.unlink(os.path.join(self.workdir, name))
        os.rmdir(self.workdir)

    # -- HTTP helpers -----------------------------------------------------

    def open_ticket_get(self, origin, path, ticket, accept=None):
        conn = HTTPConnection(*origin.server_address, timeout=10)
        headers = {TICKET_HEADER: ticket}
        if accept is not None:
            headers["Accept-Encoding"] = accept
        conn.putrequest("GET", path, skip_accept_encoding=True)
        for key, value in headers.items():
            conn.putheader(key, value)
        conn.endheaders()
        response = conn.getresponse()
        return conn, response

    def open_plain_get(self, origin, path, accept=None):
        conn = HTTPConnection(*origin.server_address, timeout=10)
        if accept is None:
            conn.request("GET", path)
        else:
            conn.putrequest("GET", path, skip_accept_encoding=True)
            conn.putheader("Accept-Encoding", accept)
            conn.endheaders()
        response = conn.getresponse()
        return conn, response

    def request(self, origin, method, path, *, ticket=None, accept=None):
        conn = HTTPConnection(*origin.server_address, timeout=10)
        try:
            headers = {}
            if ticket is not None:
                headers[TICKET_HEADER] = ticket
            if accept is not None:
                headers["Accept-Encoding"] = accept
            conn.request(method, path, headers=headers)
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def rows_by_key(self, report):
        return {row.key: row for row in report.transfers}


def read_until_close(response, count=None):
    """Read a response whose server-side truncation ends the connection."""
    try:
        return response.read(count) if count is not None else response.read()
    except http.client.IncompleteRead as exc:
        return exc.partial


class ConfigurationTest(WindowTestBase):
    def test_quota_validation(self):
        for bad in ([], [0] * 65, [1.0], [True], [-1], [1024 * 1024 + 1]):
            with self.assertRaises(ValueError):
                EncodingOrigin(("127.0.0.1", 0), {}, delivery_quotas=bad)
        # A valid window exposes the control plane; no window -> no delivery.
        origin = EncodingOrigin(
            ("127.0.0.1", 0), {}, delivery_quotas=[0, 1024 * 1024])
        try:
            self.assertIsInstance(origin.delivery, DeliveryWindow)
            self.assertEqual(origin.delivery.rounds, 2)
        finally:
            origin.server_close()
        plain = EncodingOrigin(("127.0.0.1", 0), {})
        try:
            self.assertIsNone(plain.delivery)
        finally:
            plain.server_close()

    def test_advance_is_one_round_at_a_time_and_exhausts(self):
        origin = self.make_origin([2, 0])
        report = origin.delivery.advance_round()
        self.assertEqual((report.round, report.quota, report.used), (1, 2, 0))
        report = origin.delivery.advance_round()
        self.assertEqual((report.round, report.quota), (2, 0))
        with self.assertRaises(RuntimeError):
            origin.delivery.advance_round()

    def test_reservation_input_validation(self):
        origin = self.make_origin([4, 4, 4, 4])
        window = origin.delivery
        with self.assertRaises(ValueError):
            window.reserve_batch([])
        with self.assertRaises(ValueError):
            window.reserve_batch([("not", "a", "request", 1)])
        bad_windows = [
            ReservationRequest("/N", "br", 2, 4),
            ReservationRequest("/N", "identity", 0, 4),
            ReservationRequest("/N", "identity", 2, 5),
            ReservationRequest("/N", "identity", 3, 2),
            ReservationRequest("/missing", "identity", 2, 4),
        ]
        for item in bad_windows:
            with self.assertRaises(ValueError):
                window.reserve_batch([item])

    def test_batch_and_active_and_total_ticket_caps(self):
        origin = self.make_origin([1024 * 1024])
        window = origin.delivery
        with self.assertRaises(WindowLimitError):
            window.reserve_batch(
                [ReservationRequest("/N", "identity", 1, 1)] * 9)
        # Eight active commitments fill the active cap.
        paths = ["/p%d" % i for i in range(8)]
        origin.resources.update(
            {path: ("text/plain", b"x") for path in paths})
        tickets = window.reserve_batch(
            [ReservationRequest(path, "identity", 1, 1) for path in paths])
        self.assertEqual(len(tickets), 8)
        with self.assertRaises(WindowLimitError):
            window.reserve_batch(
                [ReservationRequest("/N", "identity", 1, 1)])

        # 32 tickets in total, even after earlier ones terminate by expiry.
        origin2 = self.make_origin(
            [8] * 5,
            resources={"/q%d" % i: ("text/plain", b"x") for i in range(32)})
        window2 = origin2.delivery
        issued = []
        for r in range(1, 5):
            batch = [
                ReservationRequest("/q%d" % i, "identity", r, r)
                for i in range((r - 1) * 8, r * 8)]
            issued.extend(window2.reserve_batch(batch))
            # None connect -> every ticket expires on its open round.
            origin2.delivery.advance_round()
        self.assertEqual(len(issued), 32)
        with self.assertRaises(WindowLimitError):
            window2.reserve_batch(
                [ReservationRequest("/q0", "identity", 5, 5)])

    def test_feasibility_rejects_and_accepts(self):
        origin = self.make_origin([6, 6])
        window = origin.delivery
        # 11-byte static body cannot fit in the single remaining round 2.
        with self.assertRaises(QuotaInfeasibleError):
            window.reserve_batch(
                [ReservationRequest("/P", "identity", 2, 2)])
        ticket, = window.reserve_batch(
            [ReservationRequest("/P", "identity", 1, 2)])
        # A second 11-byte reservation cannot share the same tight window.
        with self.assertRaises(QuotaInfeasibleError):
            window.reserve_batch(
                [ReservationRequest("/P", "identity", 2, 2)])
        # Failed batch changed nothing: the first ticket stays active.
        status = window.ticket_status(ticket)
        self.assertEqual((status.state, status.sent), ("waiting", 0))

    def test_past_rounds_cannot_be_reserved(self):
        origin = self.make_origin([4, 4])
        origin.delivery.advance_round()
        with self.assertRaises(ValueError):
            origin.delivery.reserve_batch(
                [ReservationRequest("/N", "identity", 1, 2)])
        # Round 2 has not settled yet, so it is still open for reservation.
        ok, = origin.delivery.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])
        self.assertEqual(origin.delivery.ticket_status(ok).state, "waiting")
        origin.delivery.advance_round()
        with self.assertRaises(RuntimeError):
            origin.delivery.advance_round()


class ZeroQuotaAndLargeBodyTest(WindowTestBase):
    def test_zero_quota_rounds_send_nothing_and_keep_promises(self):
        # Rounds 1-2 have no budget; the whole 3-byte body must land on 3.
        origin = self.make_origin([0, 0, 3])
        window = origin.delivery
        ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 1, 3)])
        conn, response = self.open_ticket_get(origin, "/N", ticket)
        try:
            window.synchronize()
            for rnd in (1, 2):
                report = window.advance_round()
                self.assertEqual(report.used, 0)
                self.assertEqual(read_until_close(response, 0), b"")
            report = window.advance_round()
            row = self.rows_by_key(report)[ticket]
            self.assertEqual((row.bytes_written, row.reason),
                             (3, REASON_COMPLETED))
            self.assertEqual(read_until_close(response), b"XYZ")
        finally:
            conn.close()

    def test_windowed_publication_block_stays_bounded(self):
        workdir = tempfile.mkdtemp(prefix="window-block-")
        self._auto_workdir = False
        self.addCleanup(lambda: (
            [os.unlink(os.path.join(workdir, n)) for n in os.listdir(workdir)],
            os.rmdir(workdir)))
        payload = bytes((i * 7 + 3) % 256 for i in range(300 * 1024))
        origin = EncodingOrigin(
            ("127.0.0.1", 0), {},
            publication_path="/release/artifact", publication_dir=workdir,
            delivery_quotas=[256 * 1024, 256 * 1024])
        worker = threading.Thread(
            target=origin.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        worker.start()
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        origin.publish(_BytesStream(payload), expected_size=len(payload))
        ticket, = origin.delivery.reserve_batch(
            [ReservationRequest("/release/artifact", "identity", 1, 2)])
        conn, response = self.open_ticket_get(
            origin, "/release/artifact", ticket)
        try:
            window = origin.delivery
            window.synchronize()
            seen = b""
            for _ in range(2):
                report = window.advance_round()
                row = self.rows_by_key(report)[ticket]
                seen += read_until_close(response, row.bytes_written)
            self.assertEqual(seen, payload)
            self.assertEqual(
                window.ticket_status(ticket).reason, REASON_COMPLETED)
        finally:
            conn.close()


class RescheduleTest(WindowTestBase):
    def test_unsent_part_may_be_rearranged_after_cancellation(self):
        # One 8-byte representation over two 6-byte rounds: the operator may
        # first book a tight window, cancel it before anything is sent, and
        # re-book the same bytes into a different window.
        origin = self.make_origin(
            [6, 8], resources={"/S": ("text/plain", b"01234567")})
        window = origin.delivery
        first, = window.reserve_batch(
            [ReservationRequest("/S", "identity", 1, 2)])
        self.assertEqual(window.ticket_status(first).sent, 0)
        result = window.cancel_ticket(first)
        self.assertTrue(result.changed)
        self.assertEqual(result.sent, 0)
        # The cancelled ticket is dead; a fresh reservation is feasible and
        # gets a distinct one-time ticket.
        second, = window.reserve_batch(
            [ReservationRequest("/S", "identity", 2, 2)])
        self.assertNotEqual(first, second)
        # Round 1: no commitment is open yet, quota goes unused.
        report = window.advance_round()
        self.assertEqual(report.used, 0)
        conn, response = self.open_ticket_get(origin, "/S", second)
        try:
            window.synchronize()
            report = window.advance_round()
            rows = self.rows_by_key(report)
            self.assertEqual(
                (rows[second].bytes_written, rows[second].reason),
                (8, REASON_COMPLETED))
            self.assertEqual(read_until_close(response), b"01234567")
        finally:
            conn.close()


class HealthyScenarioTest(WindowTestBase):
    """Acceptance scenario 1: reservations first, plain connection second."""

    def publish_f(self, origin):
        origin.publish(_BytesStream(b"abcdef"), expected_size=6)

    def connect_all(self, origin, f_ticket, n_ticket):
        f_conn, f_resp = self.open_ticket_get(
            origin, "/release/artifact", f_ticket)
        n_conn, n_resp = self.open_ticket_get(origin, "/N", n_ticket)
        plain_conn, plain_resp = self.open_plain_get(origin, "/P")
        for response in (f_resp, n_resp, plain_resp):
            self.assertEqual(response.status, 200)
        self.assertEqual(int(plain_resp.headers["Content-Length"]), 11)
        origin.delivery.synchronize()
        return ((f_conn, f_resp), (n_conn, n_resp),
                (plain_conn, plain_resp),
                int(plain_resp.headers["Content-Length"]))

    def test_healthy_four_round_trace(self):
        origin = self.make_origin([4, 4, 4, 4], publication=True)
        self.publish_f(origin)
        window = origin.delivery
        f_ticket, = window.reserve_batch(
            [ReservationRequest("/release/artifact", "identity", 2, 4)])
        with self.assertRaises(QuotaInfeasibleError):
            window.reserve_batch([
                ReservationRequest("/N", "identity", 2, 2),
                ReservationRequest("/M", "identity", 2, 2)])
        n_ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])

        (f_conn, f_resp), (n_conn, n_resp), (plain_conn, plain_resp), \
            plain_content_length = self.connect_all(origin, f_ticket, n_ticket)
        try:
            # Round 1: only the plain download, exactly 4 bytes.
            r1 = origin.delivery.advance_round()
            rows = self.rows_by_key(r1)
            self.assertEqual((r1.used, rows[PLAIN_KEY].bytes_written), (4, 4))
            self.assertEqual(plain_resp.read(4), b"0123")
            self.assertNotIn(f_ticket, rows)
            self.assertNotIn(n_ticket, rows)

            # Round 2: N completes with 3, plain gets the single spare byte.
            r2 = origin.delivery.advance_round()
            rows = self.rows_by_key(r2)
            self.assertEqual(
                (rows[n_ticket].bytes_written, rows[n_ticket].reason),
                (3, REASON_COMPLETED))
            self.assertEqual(n_resp.read(), b"XYZ")
            self.assertEqual(rows[PLAIN_KEY].bytes_written, 1)
            self.assertEqual(plain_resp.read(1), b"4")

            # Round 3: F and the plain download take 2 each.
            r3 = origin.delivery.advance_round()
            rows = self.rows_by_key(r3)
            self.assertEqual(rows[f_ticket].bytes_written, 2)
            self.assertEqual(rows[PLAIN_KEY].bytes_written, 2)
            self.assertEqual(f_resp.read(2), b"ab")
            self.assertEqual(plain_resp.read(2), b"56")

            # Round 4: F finishes with 4; the plain download never exceeds
            # quota and ends as a truncated (window-exhausted) 7-byte prefix.
            r4 = origin.delivery.advance_round()
            rows = self.rows_by_key(r4)
            self.assertEqual(
                (rows[f_ticket].bytes_written, rows[f_ticket].reason),
                (4, REASON_COMPLETED))
            self.assertEqual(f_resp.read(), b"cdef")
            self.assertEqual(
                (rows[PLAIN_KEY].bytes_written, rows[PLAIN_KEY].reason),
                (0, REASON_WINDOW_EXHAUSTED))
            # Everything the server ever shipped for the plain download is
            # the correct 7-byte prefix of the 11-byte representation.
            self.assertEqual(read_until_close(plain_resp), b"")
            self.assertEqual(plain_content_length, 11)
        finally:
            for conn in (f_conn, n_conn, plain_conn):
                conn.close()

    def test_cancel_n_frees_round_two_for_plain(self):
        origin = self.make_origin([4, 4, 4, 4], publication=True)
        self.publish_f(origin)
        window = origin.delivery
        f_ticket, = window.reserve_batch(
            [ReservationRequest("/release/artifact", "identity", 2, 4)])
        n_ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])

        (f_conn, f_resp), (n_conn, n_resp), (plain_conn, plain_resp), \
            plain_content_length = self.connect_all(origin, f_ticket, n_ticket)
        try:
            r1 = window.advance_round()
            self.assertEqual(self.rows_by_key(r1)[PLAIN_KEY].bytes_written, 4)
            self.assertEqual(plain_resp.read(4), b"0123")

            cancel = window.cancel_ticket(n_ticket)
            self.assertTrue(cancel.changed)
            self.assertEqual(cancel.reason, REASON_CANCELLED)
            # Repeated cancellation is a no-op.
            again = window.cancel_ticket(n_ticket)
            self.assertFalse(again.changed)
            self.assertEqual(again.reason, REASON_CANCELLED)

            r2 = window.advance_round()
            rows = self.rows_by_key(r2)
            self.assertNotIn(n_ticket, rows)
            self.assertEqual(
                (rows[PLAIN_KEY].bytes_written, rows[PLAIN_KEY].total_sent,
                 rows[PLAIN_KEY].reason),
                (4, 8, None))
            self.assertEqual(plain_resp.read(4), b"4567")

            r3 = window.advance_round()
            rows = self.rows_by_key(r3)
            self.assertEqual(rows[f_ticket].bytes_written, 2)
            # F still needs four of its six bytes in round 4, so the plain
            # download receives only the two spare bytes here (10 of 11).
            self.assertEqual(
                (rows[PLAIN_KEY].bytes_written, rows[PLAIN_KEY].total_sent),
                (2, 10))
            self.assertEqual(plain_resp.read(2), b"89")
            self.assertEqual(f_resp.read(2), b"ab")

            r4 = window.advance_round()
            rows = self.rows_by_key(r4)
            self.assertEqual(
                (rows[f_ticket].bytes_written, rows[f_ticket].reason),
                (4, REASON_COMPLETED))
            self.assertEqual(f_resp.read(), b"cdef")
            self.assertEqual(window.ticket_status(f_ticket).state,
                             REASON_COMPLETED)
            # The last plain byte ("A") is never sent: the connection ends
            # early after the exact ten-byte prefix, promised length 11.
            self.assertEqual(
                (rows[PLAIN_KEY].bytes_written, rows[PLAIN_KEY].reason),
                (0, REASON_WINDOW_EXHAUSTED))
            self.assertEqual(read_until_close(plain_resp), b"")
            self.assertEqual(plain_content_length, 11)
        finally:
            for conn in (f_conn, n_conn, plain_conn):
                conn.close()


class FaultScenarioTest(WindowTestBase):
    """Acceptance scenario 2: a delivered byte stays; freed quota returns."""

    def test_f_writes_one_byte_then_fails_within_round_three(self):
        workdir = tempfile.mkdtemp(prefix="window-fault-")
        self._auto_workdir = False
        self.addCleanup(lambda: (
            [os.unlink(os.path.join(workdir, n)) for n in os.listdir(workdir)],
            os.rmdir(workdir)))
        origin = EncodingOrigin(
            ("127.0.0.1", 0),
            {"/N": ("text/plain", b"XYZ"), "/P": ("text/plain", b"0123456789A")},
            publication_path="/release/artifact", publication_dir=workdir,
            delivery_quotas=[4, 4, 4, 4])
        worker = threading.Thread(
            target=origin.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        worker.start()
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        origin.publish(_BytesStream(b"abcdef"), expected_size=6)
        window = origin.delivery
        f_ticket, = window.reserve_batch(
            [ReservationRequest("/release/artifact", "identity", 2, 4)])
        n_ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])

        f_conn, f_resp = self.open_ticket_get(
            origin, "/release/artifact", f_ticket)
        n_conn, n_resp = self.open_ticket_get(origin, "/N", n_ticket)
        plain_conn, plain_resp = self.open_plain_get(origin, "/P")
        window.synchronize()
        try:
            window.advance_round()  # round 1: plain 4
            self.assertEqual(plain_resp.read(4), b"0123")
            window.advance_round()  # round 2: N=3, plain=1
            self.assertEqual(n_resp.read(), b"XYZ")
            self.assertEqual(plain_resp.read(1), b"4")

            # In round 3 F first makes exactly one byte of positive progress,
            # then every further send attempt fails outright.
            window.inject_send_fault(f_ticket, after_bytes=0, short_write=1)
            r3 = window.advance_round()
            rows = self.rows_by_key(r3)
            self.assertEqual(
                (rows[f_ticket].bytes_written, rows[f_ticket].reason),
                (1, REASON_TRANSPORT_FAILED))
            # Real client: exactly the one delivered byte, then a short body.
            self.assertEqual(read_until_close(f_resp), b"a")
            self.assertEqual(rows[PLAIN_KEY].bytes_written, 3)
            self.assertEqual(plain_resp.read(3), b"567")

            r4 = window.advance_round()
            rows = self.rows_by_key(r4)
            self.assertEqual(
                (rows[PLAIN_KEY].bytes_written, rows[PLAIN_KEY].reason),
                (3, REASON_COMPLETED))
            self.assertEqual(plain_resp.read(), b"89A")
            self.assertEqual(window.ticket_status(f_ticket).state,
                             REASON_TRANSPORT_FAILED)
        finally:
            f_conn.close()
            n_conn.close()
            plain_conn.close()


class HttpSemanticsTest(WindowTestBase):
    def test_ticket_conflicts_return_409_and_keep_ticket_unused(self):
        origin = self.make_origin([8, 8])
        window = origin.delivery
        ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])

        # Wrong path with an otherwise valid ticket -> 409.
        status, _, body = self.request(origin, "GET", "/M", ticket=ticket)
        self.assertEqual((status, body), (409, b"conflict\n"))
        # Coding negotiation succeeds but yields gzip != ticket's identity.
        status, headers, body = self.request(
            origin, "GET", "/N", ticket=ticket, accept="gzip, identity;q=0")
        self.assertEqual((status, headers.get("Content-Encoding")), (409, None))
        self.assertEqual(body, b"conflict\n")
        # Unknown / reused-later ticket -> 409 as well.
        status, _, _ = self.request(origin, "GET", "/N", ticket="nope")
        self.assertEqual(status, 409)
        # The ticket was never consumed.
        self.assertEqual(window.ticket_status(ticket).state, "waiting")

        # Second in-flight plain GET is 409 while one is connected.
        plain_conn, plain_resp = self.open_plain_get(origin, "/P")
        window.synchronize()
        try:
            status, _, body = self.request(origin, "GET", "/P")
            self.assertEqual((status, body), (409, b"conflict\n"))
            # Wrong-coding GET must not steal the valid ticket even now.
            status, _, _ = self.request(
                origin, "GET", "/N", ticket=ticket, accept="gzip, identity;q=0")
            self.assertEqual(status, 409)
        finally:
            plain_conn.close()

    def test_head_rules(self):
        origin = self.make_origin([8, 8])
        window = origin.delivery
        ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])
        # Plain HEAD behaves exactly like the original origin.
        status, headers, body = self.request(origin, "HEAD", "/N")
        self.assertEqual((status, body, headers["Vary"]),
                         (200, b"", "Accept-Encoding"))
        # Ticket HEAD -> 409 and no attachment (HEAD never carries a body).
        status, _, body = self.request(origin, "HEAD", "/N", ticket=ticket)
        self.assertEqual((status, body), (409, b""))
        # Precedence: unknown path beats the ticket conflict.
        status, _, _ = self.request(
            origin, "HEAD", "/missing", ticket=ticket)
        self.assertEqual(status, 404)
        # Negotiation failures (400/406) keep their original precedence over
        # the ticket conflict; identity is explicitly refused -> 406.
        status, _, _ = self.request(
            origin, "HEAD", "/N", ticket=ticket,
            accept="gzip;q=0, identity;q=0")
        self.assertEqual(status, 406)
        # A ticket on HEAD always answers 409 once negotiation succeeds and
        # never attaches, even when the negotiated coding would match.
        status, headers, body = self.request(
            origin, "HEAD", "/N", ticket=ticket)
        self.assertEqual((status, body), (409, b""))
        self.assertEqual(window.ticket_status(ticket).state, "waiting")

    def test_unconnected_ticket_expires_and_quota_is_reused(self):
        origin = self.make_origin([4, 4])
        window = origin.delivery
        ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 1, 2)])
        plain_conn, plain_resp = self.open_plain_get(origin, "/P")
        window.synchronize()
        try:
            report = window.advance_round()  # ticket never connected
            rows = self.rows_by_key(report)
            self.assertEqual(
                (rows[ticket].reason, rows[ticket].bytes_written),
                (REASON_EXPIRED, 0))
            self.assertEqual(rows[PLAIN_KEY].bytes_written, 4)
            self.assertEqual(plain_resp.read(4), b"0123")
            self.assertEqual(window.ticket_status(ticket).state,
                             REASON_EXPIRED)
            # Expired ticket can no longer attach.
            status, _, _ = self.request(origin, "GET", "/N", ticket=ticket)
            self.assertEqual(status, 409)
        finally:
            plain_conn.close()

    def test_plain_get_after_window_ends_is_409(self):
        origin = self.make_origin([1])
        origin.delivery.advance_round()
        status, _, body = self.request(origin, "GET", "/N")
        self.assertEqual((status, body), (409, b"conflict\n"))

    def test_zero_byte_plain_body_completes_immediately(self):
        origin = self.make_origin(
            [0], resources={"/empty": ("text/plain", b""),
                            "/N": ("text/plain", b"XYZ")})
        status, headers, body = self.request(origin, "GET", "/empty")
        self.assertEqual((status, body, int(headers["Content-Length"])),
                         (200, b"", 0))
        # It never occupied the single plain slot.
        plain_conn, plain_resp = self.open_plain_get(origin, "/N")
        try:
            self.assertEqual(plain_resp.status, 200)
        finally:
            plain_conn.close()


class GzipAndPublicationTest(WindowTestBase):
    def test_gzip_wire_length_feasibility_and_independent_offsets(self):
        workdir = tempfile.mkdtemp(prefix="window-gzip-")
        self._auto_workdir = False
        self.addCleanup(lambda: (
            [os.unlink(os.path.join(workdir, n)) for n in os.listdir(workdir)],
            os.rmdir(workdir)))
        plain_text = b"the quick brown fox\n" * 16
        origin = EncodingOrigin(
            ("127.0.0.1", 0), {},
            publication_path="/release/artifact", publication_dir=workdir,
            delivery_quotas=[2, 2, 2])
        worker = threading.Thread(
            target=origin.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        worker.start()
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        origin.publish(_BytesStream(plain_text), expected_size=len(plain_text))

        # Wire length comes from a real HEAD of the current representation.
        status, head_headers, head_body = self.request(
            origin, "HEAD", "/release/artifact", accept="gzip")
        self.assertEqual((status, head_body), (200, b""))
        wire_length = int(head_headers["Content-Length"])
        self.assertEqual(head_headers["Content-Encoding"], "gzip")
        self.assertNotEqual(wire_length, len(plain_text))

        window = origin.delivery
        too_small = [wire_length - 1]
        tight = [wire_length]
        with tempfile.TemporaryDirectory(prefix="window-gzip-small-") as dir_small:
            origin_too = EncodingOrigin(
                ("127.0.0.1", 0), {},
                publication_path="/release/artifact",
                publication_dir=dir_small, delivery_quotas=too_small)
            origin_too.publish(_BytesStream(plain_text),
                               expected_size=len(plain_text))
            try:
                with self.assertRaises(QuotaInfeasibleError):
                    origin_too.delivery.reserve_batch(
                        [ReservationRequest(
                            "/release/artifact", "gzip", 1, 1)])
            finally:
                origin_too.server_close()
        with tempfile.TemporaryDirectory(prefix="window-gzip-tight-") as dir_tight:
            origin_exact = EncodingOrigin(
                ("127.0.0.1", 0), {},
                publication_path="/release/artifact",
                publication_dir=dir_tight, delivery_quotas=tight)
            origin_exact.publish(_BytesStream(plain_text),
                                 expected_size=len(plain_text))
            try:
                ticket, = origin_exact.delivery.reserve_batch(
                    [ReservationRequest(
                        "/release/artifact", "gzip", 1, 1)])
                self.assertEqual(
                    origin_exact.delivery.ticket_status(ticket).length,
                    wire_length)
            finally:
                origin_exact.server_close()

        # Two overlapping gzip tickets; no single round holds the 45-byte body.
        quotas = [25, 25, 25, 25]
        origin2 = EncodingOrigin(
            ("127.0.0.1", 0), {},
            publication_path="/release/artifact", publication_dir=workdir,
            delivery_quotas=quotas)
        origin2.publish(_BytesStream(plain_text),
                        expected_size=len(plain_text))
        worker2 = threading.Thread(
            target=origin2.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        worker2.start()
        self.addCleanup(origin2.server_close)
        self.addCleanup(origin2.shutdown)
        tickets = origin2.delivery.reserve_batch([
            ReservationRequest("/release/artifact", "gzip", 1, 3),
            ReservationRequest("/release/artifact", "gzip", 2, 4)])
        self.assertLess(max(quotas), wire_length)
        conn_a, resp_a = self.open_ticket_get(
            origin2, "/release/artifact", tickets[0],
            accept="gzip, identity;q=0")
        conn_b, resp_b = self.open_ticket_get(
            origin2, "/release/artifact", tickets[1],
            accept="gzip, identity;q=0")
        origin2.delivery.synchronize()
        try:
            chunks_a, chunks_b = [], []
            for r in range(1, 5):
                report = origin2.delivery.advance_round()
                rows = self.rows_by_key(report)
                if r <= 3:
                    row = rows.get(tickets[0])
                    count = row.bytes_written if row else 0
                    data = resp_a.read(count)
                    chunks_a.append(data)
                    self.assertEqual(len(data), count)
                if r >= 2:
                    row = rows.get(tickets[1])
                    count = row.bytes_written if row else 0
                    data = resp_b.read(count)
                    chunks_b.append(data)
                    self.assertEqual(len(data), count)
            wire_a = b"".join(chunks_a)
            wire_b = b"".join(chunks_b)
            self.assertEqual(len(wire_a), wire_length)
            self.assertEqual(len(wire_b), wire_length)
            self.assertEqual(gzip.decompress(wire_a), plain_text)
            self.assertEqual(gzip.decompress(wire_b), plain_text)
            self.assertEqual(
                origin2.delivery.ticket_status(tickets[0]).reason,
                REASON_COMPLETED)
            self.assertEqual(
                origin2.delivery.ticket_status(tickets[1]).reason,
                REASON_COMPLETED)
        finally:
            conn_a.close()
            conn_b.close()

    def test_reservation_pins_publication_version(self):
        workdir = tempfile.mkdtemp(prefix="window-pin-")
        self._auto_workdir = False
        self.addCleanup(lambda: (
            [os.unlink(os.path.join(workdir, n)) for n in os.listdir(workdir)],
            os.rmdir(workdir)))
        origin = EncodingOrigin(
            ("127.0.0.1", 0), {},
            publication_path="/release/artifact", publication_dir=workdir,
            delivery_quotas=[64, 64])
        worker = threading.Thread(
            target=origin.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        worker.start()
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        origin.publish(_BytesStream(b"version-one"), expected_size=11)
        ticket, = origin.delivery.reserve_batch(
            [ReservationRequest("/release/artifact", "identity", 2, 2)])
        pinned_length = origin.delivery.ticket_status(ticket).length
        # A newer publish must not change what the ticket serves.
        origin.publish(_BytesStream(b"v2-much-longer-body"), expected_size=19)
        conn, response = self.open_ticket_get(
            origin, "/release/artifact", ticket)
        try:
            self.assertEqual(
                int(response.headers["Content-Length"]), pinned_length)
            origin.delivery.synchronize()
            # Round 1 precedes the ticket's earliest round: nothing is sent.
            report1 = origin.delivery.advance_round()
            self.assertNotIn(ticket, self.rows_by_key(report1))
            self.assertEqual(
                origin.delivery.ticket_status(ticket).state, "connected")
            # Round 2 delivers the pinned, pre-republish representation.
            report2 = origin.delivery.advance_round()
            self.assertEqual(
                self.rows_by_key(report2)[ticket].reason, REASON_COMPLETED)
            self.assertEqual(read_until_close(response), b"version-one")
        finally:
            conn.close()
        # Old pinned files stay until the ticket terminates; then reclaim.
        deadline = 0
        while len(os.listdir(workdir)) != 2 and deadline < 100:
            deadline += 1
            time.sleep(0.01)
        self.assertEqual(len(os.listdir(workdir)), 2)


if __name__ == "__main__":
    unittest.main()
