"""A small HTTP origin that negotiates identity and gzip representations."""

import gzip
import re
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Optional


_WEIGHT = re.compile(r"(?:0(?:\.[0-9]{0,3})?|1(?:\.0{0,3})?)", re.ASCII)
_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+", re.ASCII)


def _weights(header):
    result = {}
    for item in header.split(","):
        if not item.strip():
            continue
        parts = [part.strip() for part in item.split(";")]
        coding = parts[0].lower()
        if not _TOKEN.fullmatch(coding) or coding in result or len(parts) > 2:
            raise ValueError("invalid or repeated content coding")
        weight = 1000
        if len(parts) == 2:
            key, sep, value = parts[1].partition("=")
            if key.lower() != "q" or not sep or not _WEIGHT.fullmatch(value):
                raise ValueError("invalid content coding weight")
            whole, _, fraction = value.partition(".")
            weight = int(whole) * 1000 + int(fraction.ljust(3, "0"))
        result[coding] = weight
    return result


def negotiate(header: Optional[str], *, size: int, gzip_threshold: int):
    """Return a coding or None for 406. Missing header defaults to identity."""
    if header is None:
        return "identity"
    weights = _weights(header)
    gz = weights.get("gzip", weights.get("*", 0))
    plain = weights.get("identity", 0 if weights.get("*") == 0 else 1000)
    if not gz and not plain:
        return None
    if gz > plain or (gz and gz == plain and size >= gzip_threshold):
        return "gzip"
    return "identity"


class EncodingOrigin(HTTPServer):
    def __init__(self, address, resources, *, gzip_threshold=128):
        if type(gzip_threshold) is not int or gzip_threshold < 0:
            raise ValueError("threshold must be a nonnegative byte count")
        self.resources = dict(resources)
        self.gzip_threshold = gzip_threshold
        super().__init__(address, EncodingHandler)


class EncodingHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self._respond(send_body=True)

    def do_HEAD(self):
        self._respond(send_body=False)

    def _respond(self, *, send_body):
        resource = self.server.resources.get(self.path.partition("?")[0])
        if resource is None:
            self._write(404, b"not found\n", send_body=send_body)
            return
        content_type, payload = resource
        values = self.headers.get_all("Accept-Encoding")
        try:
            coding = negotiate(",".join(values) if values is not None else None,
                               size=len(payload), gzip_threshold=self.server.gzip_threshold)
        except ValueError:
            self._write(400, b"invalid Accept-Encoding\n", send_body=send_body, vary=True)
            return
        if coding is None:
            self._write(406, b"", send_body=send_body, vary=True)
            return
        encoded = gzip.compress(payload, mtime=0) if coding == "gzip" else payload
        self._write(200, encoded, send_body=send_body, vary=True, content_type=content_type, coding=coding)

    def _write(self, status, data, *, send_body, vary=False, content_type="text/plain", coding=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if vary:
            self.send_header("Vary", "Accept-Encoding")
        if coding == "gzip":
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        if send_body:
            self.wfile.write(data)
