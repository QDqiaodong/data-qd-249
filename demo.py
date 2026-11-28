import gzip
from http.client import HTTPConnection
from threading import Thread

from http_encoding import EncodingOrigin


def main():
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
