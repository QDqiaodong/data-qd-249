"""Loopback demos for EncodingOrigin.

``python3 demo.py``              -- the original static-resource negotiation demo.
``python3 demo.py --publication`` -- the release-to-release handoff scenario:
a paused old gzip download keeps serving version A while version B is
published, failed publishes leave no candidate behind, and the process peak
RSS stays bounded.
``python3 demo.py --delivery-window`` -- the outbound quota window: operator
reservations and plain GETs share one explicit per-round byte budget over a
real loopback HTTP connection, with batch rejection, cancellation and a
genuine mid-transfer write failure.
``python3 demo.py --repair-replica`` -- the repairing replica: a corrupt local
seed is fixed block by block from a loopback upstream, verified ranges become
readable over HTTP while the same upstream response is still paused, bad and
short blocks are classified, a failed final delivery is retried without more
upstream traffic, and the complete artifact is checked from both the local
target path and a full HTTP GET.
"""

import gzip
import hashlib
import http.client
import os
import random
import resource
import shutil
import sys
import tempfile
import threading
import time
import zlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from http_encoding import (
    EncodingOrigin, PLAIN_KEY, QuotaInfeasibleError, ReplicaSpec,
    ReservationRequest, REASON_CANCELLED, REASON_COMPLETED, REASON_EXPIRED,
    REASON_TRANSPORT_FAILED, TICKET_HEADER)

WATCHDOG_SECONDS = 10.0
CHUNK = 64 * 1024
SIZE_A = 32 * 1024 * 1024
SIZE_B = 24 * 1024 * 1024
SEED_A = 20261128
SEED_B = 20261129
PUBLICATION_PATH = "/release/artifact"


def wait_event(event, label):
    """Block on real synchronization; the timeout is only a watchdog."""
    if not event.wait(WATCHDOG_SECONDS):
        raise AssertionError("watchdog timed out waiting for %s" % label)


class RandomArtifactStream:
    """Streaming, non-rewindable source of hard-to-compress bytes.

    Bytes are generated in fixed-size chunks from a seeded RNG, so the whole
    artifact never exists in memory and an independent reader with the same
    seed reproduces the exact content for verification.
    """

    def __init__(self, seed, size, *, chunk=CHUNK, fail_at_eof=False):
        self._rng = random.Random(seed)
        self._remaining = size
        self._chunk = chunk
        self._fail_at_eof = fail_at_eof
        self._eof_seen = False

    def read(self, size=-1):
        if self._remaining == 0:
            if self._fail_at_eof and not self._eof_seen:
                self._eof_seen = True
                # Exactly the read that would confirm EOF fails.
                raise OSError("simulated source failure while confirming EOF")
            return b""
        want = size if isinstance(size, int) and 0 < size < self._chunk else self._chunk
        want = min(want, self._remaining)
        block = self._rng.randbytes(want)
        self._remaining -= len(block)
        return block


def expected_digest(seed, size):
    """Independently regenerate the source data and hash it by streaming."""
    digest = hashlib.sha256()
    source = RandomArtifactStream(seed, size)
    while True:
        block = source.read(CHUNK)
        if not block:
            break
        digest.update(block)
    return digest.digest()


def open_get(server, accept_encoding):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    conn.putrequest("GET", PUBLICATION_PATH, skip_accept_encoding=True)
    conn.putheader("Accept-Encoding", accept_encoding)
    conn.endheaders()
    return conn, conn.getresponse()


def open_head(server, accept_encoding):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    conn.request("HEAD", PUBLICATION_PATH,
                 headers={"Accept-Encoding": accept_encoding})
    response = conn.getresponse()
    headers = response.headers
    body = response.read()
    conn.close()
    return response.status, headers, body


def publication_demo():
    workdir = tempfile.mkdtemp(prefix="origin-work-")
    print(f"工作目录: {workdir}")
    server = EncodingOrigin(
        ("127.0.0.1", 0), {"/asset": ("text/plain", b"example asset\n" * 40)},
        publication_path=PUBLICATION_PATH, publication_dir=workdir)
    worker = Thread(target=server.serve_forever,
                    kwargs={"poll_interval": 0.01}, daemon=True)
    worker.start()
    try:
        # --- 404 before the first successful publish ---------------------
        status, _, _ = open_head(server, "gzip")
        print(f"[未发布] HEAD {PUBLICATION_PATH} -> {status}")
        assert status == 404

        baseline_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        print(f"[内存] 场景开始前峰值 RSS: {baseline_peak / 1024:.1f} MiB")

        # --- Publish A ----------------------------------------------------
        assert server.publish(RandomArtifactStream(SEED_A, SIZE_A),
                              expected_size=SIZE_A) is None
        print(f"[发布] A: {SIZE_A} 字节，工作目录文件: {sorted(os.listdir(workdir))}")

        # HEAD that explicitly refuses identity -> gzip representation.
        head_status, head_headers, head_body = open_head(
            server, "gzip, identity;q=0")
        assert head_status == 200 and head_body == b""
        a_wire_length = int(head_headers["Content-Length"])
        print(f"[A/HEAD] {head_status} {head_headers['Content-Encoding']}, "
              f"Content-Length={a_wire_length}, Vary={head_headers['Vary']}")

        # GET under the same negotiation, paused right after the headers.
        headers_seen = threading.Event()
        resume_read = threading.Event()
        client_result = {}

        def paused_gzip_get():
            conn, response = open_get(server, "gzip, identity;q=0")
            try:
                client_result["status"] = response.status
                client_result["headers"] = response.headers
                headers_seen.set()
                wait_event(resume_read, "permission to consume the GET body")
                # The server side is already blocked on socket backpressure.
                inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
                digest = hashlib.sha256()
                plain_total = wire_total = 0
                while True:
                    block = response.read(CHUNK)
                    if not block:
                        break
                    wire_total += len(block)
                    plain = inflater.decompress(block)
                    digest.update(plain)
                    plain_total += len(plain)
                client_result.update(wire=wire_total, plain=plain_total,
                                     digest=digest.digest())
            finally:
                conn.close()

        client_thread = Thread(target=paused_gzip_get, daemon=True)
        client_thread.start()
        wait_event(headers_seen, "the paused GET response headers")
        get_headers = client_result["headers"]
        assert client_result["status"] == 200
        for key in ("Content-Length", "Content-Encoding", "Vary"):
            assert get_headers[key] == head_headers[key], key
        print("[A/GET ] 已收到响应头并暂停消费正文；服务端写满套接字缓冲后阻塞，"
              "背压真实存在")

        # --- Failing B publish: EOF-confirming read raises OSError --------
        files_before = sorted(os.listdir(workdir))
        try:
            server.publish(
                RandomArtifactStream(SEED_B, SIZE_B, fail_at_eof=True),
                expected_size=SIZE_B)
        except OSError as exc:
            print(f"[失败发布] 来源在确认 EOF 的读取抛出: {type(exc).__name__}: {exc}")
        else:
            raise AssertionError("failing publish should have raised OSError")

        # Another connection still sees A; the candidate body is gone.
        probe_status, probe_headers, _ = open_head(
            server, "gzip, identity;q=0")
        files_after = sorted(os.listdir(workdir))
        print(f"[失败后] 另一连接 HEAD -> {probe_status}, "
              f"Content-Length={probe_headers['Content-Length']} (A 的线长 "
              f"{a_wire_length})；工作目录: {files_after}")
        assert probe_status == 200
        assert int(probe_headers["Content-Length"]) == a_wire_length
        assert files_after == files_before, "失败候选正文未回收"

        # --- Clean B publish while the old GET stays paused ---------------
        assert server.publish(RandomArtifactStream(SEED_B, SIZE_B),
                              expected_size=SIZE_B) is None
        during = sorted(os.listdir(workdir))
        print(f"[发布] B 成功；旧下载仍在途，工作目录保留两份制品: "
              f"{len(during)} 个文件")
        assert len(during) == 4, "在途旧制品必须保留到请求结束"

        # A new connection gets B as identity, exactly 24 MiB.
        conn_b = HTTPConnection(*server.server_address,
                                timeout=WATCHDOG_SECONDS)
        conn_b.request("GET", PUBLICATION_PATH)
        response_b = conn_b.getresponse()
        digest_b = hashlib.sha256()
        b_total = 0
        while True:
            block = response_b.read(CHUNK)
            if not block:
                break
            digest_b.update(block)
            b_total += len(block)
        conn_b.close()
        print(f"[B/GET ] identity {response_b.status}, 实际正文 {b_total} 字节, "
              f"sha256={digest_b.hexdigest()[:16]}…")
        assert response_b.status == 200 and b_total == SIZE_B
        assert response_b.getheader("Content-Encoding") is None
        assert int(response_b.getheader("Content-Length")) == SIZE_B
        assert digest_b.digest() == expected_digest(SEED_B, SIZE_B)

        # Resume the old connection: it must finish the complete old gzip A.
        resume_read.set()
        client_thread.join(WATCHDOG_SECONDS)
        assert not client_thread.is_alive(), "watchdog: old GET never finished"
        print(f"[A/GET ] 恢复后读完旧版 gzip: 线长 {client_result['wire']} "
              f"(响应头 {a_wire_length})，解码 {client_result['plain']} 字节, "
              f"sha256={client_result['digest'].hex()[:16]}…")
        assert client_result["wire"] == a_wire_length
        assert client_result["plain"] == SIZE_A
        assert client_result["digest"] == expected_digest(SEED_A, SIZE_A)

        # Old artifact reclaimed once nothing reads it anymore.
        deadline = time.monotonic() + WATCHDOG_SECONDS
        while len(os.listdir(workdir)) != 2 and time.monotonic() < deadline:
            time.sleep(0.02)  # watchdog wait for the handler's release()
        remaining = sorted(os.listdir(workdir))
        print(f"[回收 ] 旧请求结束后工作目录: {remaining}")
        assert len(remaining) == 2, "旧制品未随在途请求结束而回收"

        end_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        delta_mib = (end_peak - baseline_peak) / 1024
        print(f"[内存] 场景结束峰值 RSS: {end_peak / 1024:.1f} MiB；"
              f"增量 {delta_mib:.2f} MiB（上限 12 MiB）")
        assert delta_mib <= 12.0, "峰值 RSS 增量超过 12 MiB"

        # --- Small-input checks: bad declarations never replace an artifact
        small = b"small-input\n" * 32
        server.publish(_BytesStream(small), expected_size=len(small))
        for bad_size in (len(small) - 1, len(small) + 1):
            try:
                server.publish(_BytesStream(small), expected_size=bad_size)
            except ValueError as exc:
                print(f"[小输入] expected_size={bad_size} -> ValueError: {exc}")
            else:
                raise AssertionError("size mismatch should raise ValueError")
        status, headers, body = _simple_get(server, PUBLICATION_PATH)
        assert (status, body) == (200, small)
        print(f"[小输入] 短报/长报后旧制品仍可用: {status}, {len(body)} 字节")

        print("\n全部断言通过：失败不换版、成功即交接、在途读完旧版、"
              "正文不堆积、RSS 增量达标。")
    finally:
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()
        for name in os.listdir(workdir):
            os.unlink(os.path.join(workdir, name))
        os.rmdir(workdir)


class _BytesStream:
    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, size=-1):
        end = len(self._data) if size is None or size < 0 else self._pos + size
        block = self._data[self._pos:end]
        self._pos += len(block)
        return block


def _simple_get(server, path):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


# --------------------------------------------------------------------------
# Delivery window demo
# --------------------------------------------------------------------------

class _ByteStream:
    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, size=-1):
        end = len(self._data) if size is None or size < 0 \
            else self._pos + size
        block = self._data[self._pos:end]
        self._pos += len(block)
        return block


def _open_ticket_get(server, path, ticket, accept=None):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    conn.putrequest("GET", path, skip_accept_encoding=True)
    conn.putheader(TICKET_HEADER, ticket)
    if accept is not None:
        conn.putheader("Accept-Encoding", accept)
    conn.endheaders()
    return conn, conn.getresponse()


def _open_plain_get(server, path):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    conn.request("GET", path)
    return conn, conn.getresponse()


def _read_prefix(response, count):
    """Read exactly ``count`` body bytes; truncation surfaces as short data."""
    try:
        return response.read(count)
    except http.client.IncompleteRead as exc:
        return exc.partial


def _read_to_end(response):
    """Read until the server closes a truncated response."""
    try:
        return response.read()
    except http.client.IncompleteRead as exc:
        return exc.partial


def _print_round(report):
    detail = "，".join(
        "%s 写 %d 字节%s" % (
            row.key[:8] if row.key != PLAIN_KEY else "普通",
            row.bytes_written,
            ("（%s）" % row.reason) if row.reason else "")
        for row in report.transfers) or "本轮无连接可写"
    print(f"  第 {report.round} 轮：额度 {report.quota}，实结 {report.used}；{detail}")


def _make_window_origin(workdir, quotas):
    server = EncodingOrigin(
        ("127.0.0.1", 0),
        {"/N": ("text/plain", b"XYZ"), "/M": ("text/plain", b"mn"),
         "/P": ("text/plain", b"0123456789A")},
        publication_path=PUBLICATION_PATH, publication_dir=workdir,
        delivery_quotas=quotas)
    worker = Thread(target=server.serve_forever,
                    kwargs={"poll_interval": 0.01}, daemon=True)
    worker.start()
    return server, worker


def _scenario_one_promises_before_plain(workdir):
    print("\n场景 1：先看接收承诺，再看普通连接（四轮各 4 字节）")
    server, worker = _make_window_origin(workdir, [4, 4, 4, 4])
    try:
        server.publish(_ByteStream(b"abcdef"), expected_size=6)
        window = server.delivery
        f_ticket, = window.reserve_batch(
            [ReservationRequest(PUBLICATION_PATH, "identity", 2, 4)])
        print(f"  预留发布制品 F(identity 'abcdef'，窗口 2~4) -> 票据 {f_ticket[:8]}…")

        try:
            window.reserve_batch([
                ReservationRequest("/N", "identity", 2, 2),
                ReservationRequest("/M", "identity", 2, 2)])
        except QuotaInfeasibleError as exc:
            print(f"  同批再预留 N(3B)+M(2B) 且都只能在第 2 轮：整批拒绝"
                  f"（QuotaInfeasibleError: {exc}）")
        n_ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])
        print(f"  只预留 N('XYZ'，第 2 轮) -> 票据 {n_ticket[:8]}… 接受")

        f_conn, f_resp = _open_ticket_get(
            server, PUBLICATION_PATH, f_ticket)
        n_conn, n_resp = _open_ticket_get(server, "/N", n_ticket)
        plain_conn, plain_resp = _open_plain_get(server, "/P")
        promised_length = int(plain_resp.headers["Content-Length"])
        window.synchronize()
        plain_seen = b""
        try:
            assert f_resp.status == n_resp.status == plain_resp.status == 200
            r1 = window.advance_round()
            _print_round(r1)
            plain_seen += _read_prefix(plain_resp, 4)
            assert plain_seen == b"0123"

            r2 = window.advance_round()
            _print_round(r2)
            assert _read_to_end(n_resp) == b"XYZ"
            plain_seen += _read_prefix(plain_resp, 1)
            assert plain_seen == b"01234"

            r3 = window.advance_round()
            _print_round(r3)
            f_seen = _read_prefix(f_resp, 2)
            assert f_seen == b"ab"
            plain_seen += _read_prefix(plain_resp, 2)
            assert plain_seen == b"0123456"

            r4 = window.advance_round()
            _print_round(r4)
            f_seen += _read_to_end(f_resp)
            assert f_seen == b"abcdef"
            tail = _read_to_end(plain_resp)
            print(f"  普通连接实际累计 {len(plain_seen) + len(tail)}/"
                  f"{promised_length} 字节，尾部连接结束，收到的前缀 = "
                  f"{(plain_seen + tail)!r}")
            assert plain_seen + tail == b"0123456"
            assert window.ticket_status(f_ticket).reason == REASON_COMPLETED
            print("  健康路径断言通过：N 完整、F 完整、普通连接恰好 7 字节前缀。")
        finally:
            f_conn.close()
            n_conn.close()
            plain_conn.close()

        # Repeat with N cancelled before round 2, on a fresh window.
        print("\n  重复场景：第 2 轮前取消 N，其他连接不变")
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()
        for name in os.listdir(workdir):
            os.unlink(os.path.join(workdir, name))
        server, worker = _make_window_origin(workdir, [4, 4, 4, 4])
        server.publish(_ByteStream(b"abcdef"), expected_size=6)
        window = server.delivery
        f_ticket2, = window.reserve_batch(
            [ReservationRequest(PUBLICATION_PATH, "identity", 2, 4)])
        n2, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])
        f_conn, f_resp = _open_ticket_get(
            server, PUBLICATION_PATH, f_ticket2)
        n_conn, n_resp = _open_ticket_get(server, "/N", n2)
        plain_conn, plain_resp = _open_plain_get(server, "/P")
        window.synchronize()
        plain_seen = b""
        try:
            r1 = window.advance_round()
            plain_seen += _read_prefix(plain_resp, 4)
            cancel = window.cancel_ticket(n2)
            print(f"  取消 N：changed={cancel.changed}，原因={cancel.reason}，"
                  f"已写字节不返还（sent={cancel.sent}）")
            assert cancel.changed and cancel.reason == REASON_CANCELLED
            again = window.cancel_ticket(n2)
            print(f"  重复取消：changed={again.changed}（不改变额度与状态）")
            assert not again.changed

            r2 = window.advance_round()
            _print_round(r2)
            plain_seen += _read_prefix(plain_resp, 4)
            assert plain_seen == b"01234567", plain_seen
            r3 = window.advance_round()
            _print_round(r3)
            f_seen = _read_prefix(f_resp, 2)
            plain_seen += _read_prefix(plain_resp, 2)
            r4 = window.advance_round()
            _print_round(r4)
            f_seen += _read_to_end(f_resp)
            plain_tail = _read_to_end(plain_resp)
            assert f_seen == b"abcdef"
            print(f"  取消后普通连接增长到 {len(plain_seen) + len(plain_tail)} "
                  f"字节（{plain_seen + plain_tail!r}），F 仍完整交完。")
            assert plain_seen + plain_tail == b"0123456789"
        finally:
            f_conn.close()
            n_conn.close()
            plain_conn.close()
    finally:
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()


def _scenario_two_short_write_failure(workdir):
    print("\n场景 2：已送 1 字节不能退回，剩余额度当轮归还")
    server, worker = _make_window_origin(workdir, [4, 4, 4, 4])
    try:
        server.publish(_ByteStream(b"abcdef"), expected_size=6)
        window = server.delivery
        f_ticket, = window.reserve_batch(
            [ReservationRequest(PUBLICATION_PATH, "identity", 2, 4)])
        n_ticket, = window.reserve_batch(
            [ReservationRequest("/N", "identity", 2, 2)])

        f_conn, f_resp = _open_ticket_get(
            server, PUBLICATION_PATH, f_ticket)
        n_conn, n_resp = _open_ticket_get(server, "/N", n_ticket)
        plain_conn, plain_resp = _open_plain_get(server, "/P")
        window.synchronize()
        plain_seen = b""
        f_seen = b""
        try:
            _print_round(window.advance_round())  # round 1: plain 4
            plain_seen += _read_prefix(plain_resp, 4)
            _print_round(window.advance_round())  # round 2: N=3, plain=1
            assert _read_to_end(n_resp) == b"XYZ"
            plain_seen += _read_prefix(plain_resp, 1)

            # Real fault boundary: F first ships exactly one byte, then every
            # later send attempt raises OSError through the real socket.
            window.inject_send_fault(f_ticket, after_bytes=0, short_write=1)
            r3 = window.advance_round()
            _print_round(r3)
            rows = {row.key: row for row in r3.transfers}
            assert (rows[f_ticket].bytes_written,
                    rows[f_ticket].reason) == (1, REASON_TRANSPORT_FAILED)
            f_seen += _read_to_end(f_resp)  # genuine truncated HTTP body
            assert f_seen == b"a", f_seen
            plain_seen += _read_prefix(plain_resp, 3)
            assert plain_seen == b"01234567", plain_seen
            print(f"  第 3 轮：F 真实写出 {f_seen!r} 后连接失败（transport-failed），"
                  f"释放的额度当轮被普通连接用上，普通连接本轮 +3。")

            r4 = window.advance_round()
            _print_round(r4)
            rows = {row.key: row for row in r4.transfers}
            assert (rows[PLAIN_KEY].bytes_written,
                    rows[PLAIN_KEY].reason) == (3, REASON_COMPLETED)
            plain_seen += _read_to_end(plain_resp)
            assert plain_seen == b"0123456789A"
            print(f"  第 4 轮：普通连接拿最后 3 字节并正常完成；F 的票据状态 = "
                  f"{window.ticket_status(f_ticket).reason}，客户端只拿到短正文。")
            assert window.ticket_status(f_ticket).reason == \
                REASON_TRANSPORT_FAILED
        finally:
            f_conn.close()
            n_conn.close()
            plain_conn.close()
    finally:
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()


def _scenario_three_gzip_wire_length(workdir):
    print("\n场景 3：线上长度、独立读取位置与票据失效")
    compressible = b"delivery-window-shared-quota!\n" * 12
    server, worker = _make_window_origin(workdir, [1] * 8)
    try:
        server.publish(_ByteStream(compressible),
                       expected_size=len(compressible))
        # Real HEAD establishes the on-the-wire gzip length.
        conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
        conn.request("HEAD", PUBLICATION_PATH,
                     headers={"Accept-Encoding": "gzip"})
        head = conn.getresponse()
        head.read()
        conn.close()
        wire_length = int(head.headers["Content-Length"])
        print(f"  HEAD 取得 gzip 表示：原文 {len(compressible)} 字节，"
              f"线上长度 {wire_length} 字节（两者不同）。")
        assert head.headers["Content-Encoding"] == "gzip"
        assert wire_length != len(compressible)

        with tempfile.TemporaryDirectory(prefix="dw-small-") as small_dir:
            too_small = EncodingOrigin(
                ("127.0.0.1", 0), {}, publication_path=PUBLICATION_PATH,
                publication_dir=small_dir,
                delivery_quotas=[wire_length - 1])
            too_small.publish(_ByteStream(compressible),
                              expected_size=len(compressible))
            try:
                try:
                    too_small.delivery.reserve_batch(
                        [ReservationRequest(PUBLICATION_PATH, "gzip", 1, 1)])
                except QuotaInfeasibleError:
                    print(f"  总额度 {wire_length - 1}（比线上长度少 1）-> 拒绝。")
                else:
                    raise AssertionError("short window must be rejected")
            finally:
                too_small.server_close()
        with tempfile.TemporaryDirectory(prefix="dw-tight-") as tight_dir:
            exact = EncodingOrigin(
                ("127.0.0.1", 0), {}, publication_path=PUBLICATION_PATH,
                publication_dir=tight_dir, delivery_quotas=[wire_length])
            exact.publish(_ByteStream(compressible),
                          expected_size=len(compressible))
            try:
                exact.delivery.reserve_batch(
                    [ReservationRequest(PUBLICATION_PATH, "gzip", 1, 1)])
                print(f"  总额度恰好 {wire_length} -> 接纳。")
            finally:
                exact.server_close()

        # Two overlapping gzip tickets; no single round holds the 55-byte
        # body, while the shared quotas together cover both copies.
        quotas = [30, 30, 30, 30]
        server2 = EncodingOrigin(
            ("127.0.0.1", 0), {}, publication_path=PUBLICATION_PATH,
            publication_dir=workdir, delivery_quotas=quotas)
        worker2 = Thread(target=server2.serve_forever,
                         kwargs={"poll_interval": 0.01}, daemon=True)
        worker2.start()
        server2.publish(_ByteStream(compressible),
                        expected_size=len(compressible))
        try:
            tickets = server2.delivery.reserve_batch([
                ReservationRequest(PUBLICATION_PATH, "gzip", 1, 3),
                ReservationRequest(PUBLICATION_PATH, "gzip", 2, 4)])
            assert max(quotas) < wire_length
            conn_a, resp_a = _open_ticket_get(
                server2, PUBLICATION_PATH, tickets[0],
                accept="gzip, identity;q=0")
            conn_b, resp_b = _open_ticket_get(
                server2, PUBLICATION_PATH, tickets[1],
                accept="gzip, identity;q=0")
            server2.delivery.synchronize()
            wire_a, wire_b = b"", b""
            try:
                for rnd in range(1, 5):
                    report = server2.delivery.advance_round()
                    rows = {row.key: row for row in report.transfers}
                    if rnd <= 3:
                        row = rows.get(tickets[0])
                        count = row.bytes_written if row else 0
                        wire_a += _read_prefix(resp_a, count)
                    if rnd >= 2:
                        row = rows.get(tickets[1])
                        count = row.bytes_written if row else 0
                        wire_b += _read_prefix(resp_b, count)
                assert len(wire_a) == len(wire_b) == wire_length
                assert gzip.decompress(wire_a) == compressible
                assert gzip.decompress(wire_b) == compressible
                print(f"  两张重叠 gzip 票据各自独立位置读完 {wire_length} 线上字节，"
                      f"解码均为原文，截止轮分别为 3、4。")

                # A wrong-coding GET must not consume the valid ticket.
                probe = HTTPConnection(
                    *server2.server_address, timeout=WATCHDOG_SECONDS)
                probe.putrequest("GET", PUBLICATION_PATH,
                                 skip_accept_encoding=True)
                probe.putheader(TICKET_HEADER, tickets[0])
                probe.putheader("Accept-Encoding", "identity")
                probe.endheaders()
                bad = probe.getresponse()
                assert bad.status == 409 and bad.read() == b"conflict\n"
                probe.close()
                print("  编码与票据不符的 GET -> 409，合法票据未被抢走。")
            finally:
                conn_a.close()
                conn_b.close()

            # Ticket-less HEAD leaves the remaining commitments untouched.
            head_conn = HTTPConnection(
                *server2.server_address, timeout=WATCHDOG_SECONDS)
            head_conn.request("HEAD", PUBLICATION_PATH,
                              headers={"Accept-Encoding": "gzip"})
            head_resp = head_conn.getresponse()
            assert head_resp.status == 200 and head_resp.read() == b""
            head_conn.close()
            active = [c for c in server2.delivery._tickets.values()
                      if not c.terminated]
            print(f"  无票据 HEAD -> 200 且不接入；在途承诺数仍为 {len(active)}。")
            assert not active
        finally:
            server2.shutdown()
            worker2.join(WATCHDOG_SECONDS)
            server2.server_close()

        # An unconnected ticket expires on its open round; a plain GET in the
        # same round genuinely consumes the freed quota.
        expire_origin, expire_worker = _make_window_origin(workdir, [4, 4])
        try:
            ticket, = expire_origin.delivery.reserve_batch(
                [ReservationRequest("/N", "identity", 1, 2)])
            plain_conn, plain_resp = _open_plain_get(expire_origin, "/P")
            expire_origin.delivery.synchronize()
            try:
                report = expire_origin.delivery.advance_round()
                rows = {row.key: row for row in report.transfers}
                assert rows[ticket].reason == REASON_EXPIRED
                assert rows[PLAIN_KEY].bytes_written == 4
                seen = _read_prefix(plain_resp, 4)
                assert seen == b"0123"
                print(f"  未接入票据到开放轮即失效（{REASON_EXPIRED}），"
                      f"同轮普通连接真实用掉释放的 4 字节：{seen!r}。")
            finally:
                plain_conn.close()
        finally:
            expire_origin.shutdown()
            expire_worker.join(WATCHDOG_SECONDS)
            expire_origin.server_close()
        print("\n交付窗口三个场景的全部断言通过。")
    finally:
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()


def delivery_window_demo():
    workdir = tempfile.mkdtemp(prefix="origin-dw-")
    print(f"工作目录: {workdir}")
    try:
        _scenario_one_promises_before_plain(workdir)
        _scenario_two_short_write_failure(workdir)
        _scenario_three_gzip_wire_length(workdir)
    finally:
        for name in os.listdir(workdir):
            os.unlink(os.path.join(workdir, name))
        os.rmdir(workdir)


# --------------------------------------------------------------------------
# Repairing replica demo
# --------------------------------------------------------------------------

REPLICA_PATH = "/repair/artifact"
REPLICA_BLOCK = 4 * 1024


class _ReplicaUpstreamHandler(BaseHTTPRequestHandler):
    """Loopback upstream that logs every Range request and scripts faults."""

    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def log_exception(self, exc_type, exc_value, exc_tb):
        if issubclass(exc_type, (BrokenPipeError, ConnectionResetError)):
            return
        super().log_exception(exc_type, exc_value, exc_tb)

    def do_GET(self):
        state = self.server.scripted
        spec = self.headers["Range"].partition("=")[2]
        start_text, end_text = spec.split("-")
        start, end = int(start_text), int(end_text) + 1
        with state["lock"]:
            state["log"].append(self.headers["Range"])
            mode = state["modes"].pop(0)
            data = state["data"]
        if mode == "pause-1":
            self.send_response(206)
            self.send_header(
                "Content-Range",
                "bytes %d-%d/%d" % (start, end - 1, len(data)))
            self.send_header("Content-Length", str(end - start))
            self.end_headers()
            self.wfile.write(data[start:start + REPLICA_BLOCK])  # block 1
            self.wfile.flush()
            state["paused"].set()
            wait_event(state["resume"], "demo upstream resume")
            corrupt = bytearray(data[start + REPLICA_BLOCK:
                                     start + 2 * REPLICA_BLOCK])
            corrupt[0] ^= 0xFF  # block 2: bad digest
            self.wfile.write(bytes(corrupt))
            self.wfile.write(data[start + 2 * REPLICA_BLOCK:
                                   start + 4 * REPLICA_BLOCK])  # 3,4 good
            self.wfile.write(
                data[start + 4 * REPLICA_BLOCK:
                     start + 4 * REPLICA_BLOCK + 32])  # block 5 short
        elif mode == "bad-range":
            self.send_response(206)
            self.send_header(
                "Content-Range",
                "bytes %d-%d/%d" % (start, end, len(data) + 1))
            self.send_header("Content-Length", str(end - start))
            self.end_headers()
            self.wfile.write(data[start:end])
        else:
            self.send_response(206)
            self.send_header(
                "Content-Range",
                "bytes %d-%d/%d" % (start, end - 1, len(data)))
            self.send_header("Content-Length", str(end - start))
            self.end_headers()
            self.wfile.write(data[start:end])


def _replica_get(server, range_header=None, accept=None, method="GET"):
    conn = HTTPConnection(*server.server_address, timeout=WATCHDOG_SECONDS)
    try:
        conn.putrequest(method, REPLICA_PATH, skip_accept_encoding=True)
        if accept is not None:
            conn.putheader("Accept-Encoding", accept)
        if range_header is not None:
            conn.putheader("Range", range_header)
        conn.endheaders()
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


def repair_replica_demo():
    workdir = tempfile.mkdtemp(prefix="origin-replica-")
    print(f"工作目录: {workdir}")
    # Seven 4 KiB blocks; the last block is short by 17 bytes.
    data = os.urandom(7 * REPLICA_BLOCK - 17)
    seed_path = os.path.join(workdir, "seed.bin")
    target_path = os.path.join(workdir, "artifact.bin")
    seed = bytearray(os.urandom(len(data)))
    seed[:REPLICA_BLOCK] = data[:REPLICA_BLOCK]          # block 0 is correct
    seed[6 * REPLICA_BLOCK:] = data[6 * REPLICA_BLOCK:]  # block 6 is correct
    with open(seed_path, "wb") as handle:
        handle.write(bytes(seed))

    digests = tuple(
        hashlib.sha256(data[off:off + REPLICA_BLOCK]).hexdigest()
        for off in range(0, len(data), REPLICA_BLOCK))

    state = {"data": data, "log": [], "lock": threading.Lock(),
             "modes": ["pause-1", "bad-range", "good", "good"],
             "paused": threading.Event(), "resume": threading.Event()}
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), _ReplicaUpstreamHandler)
    upstream.scripted = state
    up_thread = Thread(target=upstream.serve_forever,
                       kwargs={"poll_interval": 0.01}, daemon=True)
    up_thread.start()
    upstream_url = "http://127.0.0.1:%d/pool?token=demo" % \
        upstream.server_address[1]

    spec = ReplicaSpec(
        path=REPLICA_PATH, upstream_url=upstream_url, seed_path=seed_path,
        target_path=target_path, size=len(data),
        block_size=REPLICA_BLOCK, sha256=digests)
    server = EncodingOrigin(
        ("127.0.0.1", 0),
        {"/static": ("text/plain", b"static asset\n")}, replica=spec)
    worker = Thread(target=server.serve_forever,
                    kwargs={"poll_interval": 0.01}, daemon=True)
    worker.start()
    try:
        boundary = "bytes=0-%d" % (2 * REPLICA_BLOCK - 1)
        status, _, _ = _replica_get(server, boundary)
        print(f"[修复前] 跨越块 0/1 的 GET -> {status}（块 1 尚未确认，不发字节）")
        assert status == 503

        block_one = threading.Event()
        callbacks = []

        def on_verified(number):
            callbacks.append(number)
            if number == 1:
                block_one.set()

        result = {}

        def first_repair():
            result["report"] = server.repair_replica(on_verified)

        repair_thread = Thread(target=first_repair, daemon=True)
        repair_thread.start()
        wait_event(block_one, "block 1 verification callback")
        wait_event(state["paused"], "upstream pause after block 1")

        # The boundary GET succeeds while the upstream is still paused.
        status, headers, body = _replica_get(server, boundary)
        print(f"[暂停中] 同一边界 GET -> {status}，"
              f"Content-Range={headers['Content-Range']}，"
              f"正文 {len(body)} 字节，内容准确: "
              f"{body == data[:2 * REPLICA_BLOCK]}")
        assert status == 206 and body == data[:2 * REPLICA_BLOCK]
        status, _, head_body = _replica_get(server, method="HEAD")
        print(f"[暂停中] 无 Range 的 HEAD -> {status}（完整文件尚未交付）")
        assert status == 503 and head_body == b""
        assert not os.path.exists(target_path)

        state["resume"].set()
        repair_thread.join(WATCHDOG_SECONDS)
        first = result["report"]
        print(f"[首轮 ] 上游请求: {state['log']}")
        print(f"        新确认块={first['verified']}，失败={first['failures']}，"
              f"complete={first['complete']}")
        assert state["log"] == [
            "bytes=%d-%d" % (REPLICA_BLOCK, 6 * REPLICA_BLOCK - 1)]
        assert first["verified"] == [1, 3, 4]
        assert first["failures"] == {
            2: "digest-mismatch", 5: "short-body"}

        second = server.repair_replica()
        print(f"[次轮 ] 上游请求: {state['log'][1:]}")
        print(f"        新确认块={second['verified']}，失败={second['failures']}")
        assert second["failures"] == {2: "upstream-response"}
        assert second["verified"] == [5]

        # Block 2's delivery failure must leave its verified bytes readable.
        def occupy_target(number):
            os.mkdir(target_path)

        try:
            server.repair_replica(occupy_target)
        except OSError as exc:
            print(f"[交付 ] 目标位置被目录占用 -> {type(exc).__name__}: {exc}")
        else:
            raise AssertionError("expected delivery OSError")
        status, _, body = _replica_get(
            server, "bytes=%d-%d" % (2 * REPLICA_BLOCK, 3 * REPLICA_BLOCK - 1))
        assert status == 206 and body == data[
            2 * REPLICA_BLOCK:3 * REPLICA_BLOCK]
        print(f"[交付 ] 尽管交付失败，块 2 的区段 GET 仍 -> {status} 且字节准确")

        requests_before = len(state["log"])
        os.rmdir(target_path)
        third = server.repair_replica()
        print(f"[重试 ] 故障解除后 complete={third['complete']}，"
              f"新增上游请求数={len(state['log']) - requests_before}")
        assert third["complete"] and len(state["log"]) == requests_before

        with open(target_path, "rb") as handle:
            local = handle.read()
        status, headers, full = _replica_get(server)
        print(f"[核对 ] 目标路径 {len(local)} 字节、无 Range GET {status} "
              f"{len(full)} 字节，二者均与清单制品一致: "
              f"{local == full == data}")
        assert local == full == data
        status, headers, head_body = _replica_get(server, method="HEAD")
        print(f"[核对 ] HEAD -> {status}，Content-Length={headers['Content-Length']}，"
              f"空正文: {head_body == b''}")
        assert status == 200 and head_body == b"" \
            and int(headers["Content-Length"]) == len(data)

        status, _, body = _replica_get(
            server, accept="gzip, identity;q=0")
        print(f"[协商 ] 拒绝 identity -> {status}（{len(body)} 字节正文）")
        assert status == 406 and body == b""
        status, _, _ = _replica_get(
            server, range_header="bytes=%d-%d"
            % (len(data), len(data) + 5))
        print(f"[越界 ] 起点超出长度 -> {status}")
        assert status == 416

        conn = HTTPConnection(*server.server_address,
                              timeout=WATCHDOG_SECONDS)
        try:
            conn.request("GET", "/static",
                         headers={"Accept-Encoding": "gzip, identity;q=0"})
            response = conn.getresponse()
            ok = response.status == 200 \
                and response.getheader("Content-Encoding") == "gzip" \
                and gzip.decompress(response.read()) == b"static asset\n"
        finally:
            conn.close()
        print(f"[旧路径] 静态资源 gzip 协商保持不变: {ok}")
        assert ok
        print("\n全部断言通过：边修复边读、坏块分类、交付失败可续、最终本地交付。")
    finally:
        server.shutdown()
        worker.join(WATCHDOG_SECONDS)
        server.server_close()
        upstream.shutdown()
        up_thread.join(WATCHDOG_SECONDS)
        upstream.server_close()
        shutil.rmtree(workdir, ignore_errors=True)


def main():
    if "--publication" in sys.argv[1:]:
        publication_demo()
        return
    if "--delivery-window" in sys.argv[1:]:
        delivery_window_demo()
        return
    if "--repair-replica" in sys.argv[1:]:
        repair_replica_demo()
        return

    asset = b"example asset\n" * 40
    with EncodingOrigin(("127.0.0.1", 0), {"/asset": ("text/plain", asset)}) as server:
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            conn = HTTPConnection(*server.server_address, timeout=3)
            try:
                conn.request("GET", "/asset", headers={"Accept-Encoding": "gzip"})
                response = conn.getresponse()
                wire = response.read()
                assert gzip.decompress(wire) == asset and response.getheader("Content-Encoding") == "gzip"
                vary = response.getheader("Vary")
                assert response.status == 200 and vary == "Accept-Encoding"
                print(f"GET → {response.status}，{len(asset)}→{len(wire)} 字节，Vary: {vary}")
                conn.request("GET", "/asset", headers={"Accept-Encoding": "br, identity;q=0"})
                response = conn.getresponse()
                assert response.status == 406 and response.read() == b""
                print(f"拒绝 identity 且无支持的编码 → {response.status}")
            finally:
                conn.close()
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
