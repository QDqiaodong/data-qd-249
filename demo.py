"""Loopback demos for EncodingOrigin.

``python3 demo.py``              -- the original static-resource negotiation demo.
``python3 demo.py --publication`` -- the release-to-release handoff scenario:
a paused old gzip download keeps serving version A while version B is
published, failed publishes leave no candidate behind, and the process peak
RSS stays bounded.
"""

import gzip
import hashlib
import os
import random
import resource
import sys
import tempfile
import threading
import time
import zlib
from http.client import HTTPConnection
from threading import Thread

from http_encoding import EncodingOrigin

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


def main():
    if "--publication" in sys.argv[1:]:
        publication_demo()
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
