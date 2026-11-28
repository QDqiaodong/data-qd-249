"""A small HTTP origin that negotiates identity and gzip representations.

Besides the in-memory static ``resources`` mapping, an optional publication
path can be enabled with ``publication_path`` / ``publication_dir``.  A
published artifact is streamed from the caller's binary reader straight into
files inside the work directory (an identity file and a gzip file); neither
the publication nor a download ever buffers a whole artifact in memory.
"""

import gzip
import os
import re
import shutil
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional


_WEIGHT = re.compile(r"(?:0(?:\.[0-9]{0,3})?|1(?:\.0{0,3})?)", re.ASCII)
_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+", re.ASCII)

#: Largest artifact a single publish call may declare.
MAX_PUBLICATION_SIZE = 32 * 1024 * 1024
#: Maximum bytes requested from the publisher's reader in one call.
_PUBLISH_READ_CHUNK = 256 * 1024
#: Block size used when streaming a representation onto a socket.
_SEND_CHUNK = 64 * 1024
_TEMP_PREFIX = "encorigin-"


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


class Publication:
    """An immutable published artifact backed by files in the work directory.

    The origin slot holds one reference; every HTTP request pinning the
    artifact holds another one for its whole lifetime.  The on-disk bodies are
    reclaimed once the last reference is released, so an artifact replaced by
    a newer publish stays readable by in-flight requests and is removed right
    after they finish.
    """

    def __init__(self, size, gzip_size, plain_file, gzip_file,
                 plain_path, gzip_path):
        self.size = size
        self.gzip_size = gzip_size
        self.plain_file = plain_file
        self.gzip_file = gzip_file
        self.plain_path = plain_path
        self.gzip_path = gzip_path
        self._refs = 1  # the reference owned by the origin's current slot
        self._cond = threading.Condition()
        self._closed = False
        # Separate locks so an identity and a gzip download can stream at once.
        self._plain_lock = threading.Lock()
        self._gzip_lock = threading.Lock()

    def acquire(self):
        with self._cond:
            if self._closed:
                return False
            self._refs += 1
            return True

    def release(self):
        with self._cond:
            self._refs -= 1
            if self._refs == 0:
                self._reclaim_locked()

    def _reclaim_locked(self):
        if self._closed:
            return
        self._closed = True
        for handle in (self.plain_file, self.gzip_file):
            try:
                handle.close()
            except OSError:
                pass
        for path in (self.plain_path, self.gzip_path):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    def stream(self, coding, sink):
        """Stream one representation to ``sink`` without loading it all."""
        if coding == "gzip":
            handle, lock = self.gzip_file, self._gzip_lock
        else:
            handle, lock = self.plain_file, self._plain_lock
        with lock:
            handle.seek(0)
            shutil.copyfileobj(handle, sink, _SEND_CHUNK)


class EncodingOrigin(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, resources, *, gzip_threshold=128,
                 publication_path=None, publication_dir=None):
        if type(gzip_threshold) is not int or gzip_threshold < 0:
            raise ValueError("threshold must be a nonnegative byte count")
        if (publication_path is None) != (publication_dir is None):
            raise ValueError(
                "publication_path and publication_dir must be supplied together")
        self.resources = dict(resources)
        self.gzip_threshold = gzip_threshold
        self.publication_path = None
        self.publication_dir = None
        self._publication = None
        self._pub_lock = threading.Lock()
        if publication_path is not None:
            self._configure_publication(publication_path, publication_dir)
        super().__init__(address, EncodingHandler)

    def _configure_publication(self, path, directory):
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError(
                "publication_path must be an absolute URL path starting with '/'")
        if "?" in path or "#" in path:
            raise ValueError(
                "publication_path must not contain a query or fragment")
        if any(ord(ch) < 0x21 or ord(ch) == 0x7f for ch in path):
            raise ValueError("publication_path contains invalid characters")
        if path in self.resources:
            raise ValueError(
                "publication_path conflicts with a static resource path")
        if not isinstance(directory, str) or not os.path.isdir(directory):
            raise ValueError(
                "publication_dir must be an existing directory provided by the caller")
        self.publication_path = path
        self.publication_dir = os.path.abspath(directory)

    # -- publication side -------------------------------------------------

    def publish(self, source, *, expected_size):
        """Publish a new artifact from a non-rewindable binary reader.

        On success the new artifact is immediately servable and ``None`` is
        returned.  Any failure (bad argument, short/long stream, source or
        disk I/O error) leaves the previously published artifact untouched and
        removes the candidate's body files.
        """
        if self.publication_dir is None:
            raise RuntimeError("publication support is not enabled")
        if isinstance(expected_size, bool) or type(expected_size) is not int:
            raise ValueError("expected_size must be a non-boolean integer")
        if not 0 <= expected_size <= MAX_PUBLICATION_SIZE:
            raise ValueError(
                "expected_size must be between 0 and %d bytes"
                % MAX_PUBLICATION_SIZE)

        plain_path = gz_path = None
        opened = []
        try:
            plain_fd, plain_path = tempfile.mkstemp(
                prefix=_TEMP_PREFIX, suffix=".body",
                dir=self.publication_dir)
            plain_file = os.fdopen(plain_fd, "wb")
            opened.append(plain_file)

            gz_fd, gz_path = tempfile.mkstemp(
                prefix=_TEMP_PREFIX, suffix=".gz",
                dir=self.publication_dir)
            gz_raw = os.fdopen(gz_fd, "wb")
            opened.append(gz_raw)
            gz_file = gzip.GzipFile(filename="", mode="wb",
                                    fileobj=gz_raw, mtime=0)
            opened.append(gz_file)

            remaining = expected_size
            while remaining:
                want = min(remaining, _PUBLISH_READ_CHUNK)
                chunk = source.read(want)
                if not chunk:
                    raise ValueError(
                        "source ended after fewer than expected_size bytes")
                if len(chunk) > remaining:
                    raise ValueError(
                        "source delivered more than expected_size bytes")
                plain_file.write(chunk)
                gz_file.write(chunk)
                remaining -= len(chunk)

            # Confirm EOF: one more read must report it.  An OSError here,
            # including a failure raised exactly at this read, fails the
            # publish without touching the current artifact.
            if source.read(1):
                raise ValueError(
                    "source is longer than expected_size bytes")

            for handle in reversed(opened):
                handle.close()
            opened = []
            gzip_size = os.path.getsize(gz_path)

            plain_read = open(plain_path, "rb")
            gz_read = open(gz_path, "rb")
            publication = Publication(
                expected_size, gzip_size, plain_read, gz_read,
                plain_path, gz_path)
        except BaseException:
            for handle in reversed(opened):
                try:
                    handle.close()
                except OSError:
                    pass
            for path in (plain_path, gz_path):
                if path is not None:
                    try:
                        os.unlink(path)
                    except FileNotFoundError:
                        pass
            raise

        with self._pub_lock:
            previous = self._publication
            self._publication = publication
        if previous is not None:
            # In-flight requests keep their own references; the previous
            # artifact removes itself once the last of them finishes.
            previous.release()
        return None

    def _acquire_publication(self):
        with self._pub_lock:
            publication = self._publication
            if publication is not None and publication.acquire():
                return publication
            return None

    def server_close(self):
        try:
            super().server_close()
        finally:
            with self._pub_lock:
                publication = self._publication
                self._publication = None
            if publication is not None:
                publication.release()


class EncodingHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self._respond(send_body=True)

    def do_HEAD(self):
        self._respond(send_body=False)

    def _respond(self, *, send_body):
        server = self.server
        path = self.path.partition("?")[0]
        if (server.publication_path is not None
                and path == server.publication_path):
            self._respond_publication(send_body)
            return
        resource = server.resources.get(path)
        if resource is None:
            self._write(404, b"not found\n", send_body=send_body)
            return
        content_type, payload = resource
        values = self.headers.get_all("Accept-Encoding")
        try:
            coding = negotiate(",".join(values) if values is not None else None,
                               size=len(payload), gzip_threshold=server.gzip_threshold)
        except ValueError:
            self._write(400, b"invalid Accept-Encoding\n", send_body=send_body, vary=True)
            return
        if coding is None:
            self._write(406, b"", send_body=send_body, vary=True)
            return
        encoded = gzip.compress(payload, mtime=0) if coding == "gzip" else payload
        self._write(200, encoded, send_body=send_body, vary=True,
                    content_type=content_type, coding=coding)

    def _respond_publication(self, send_body):
        # Pin the artifact for the whole request: headers and body always
        # come from the same successfully published version.
        publication = self.server._acquire_publication()
        if publication is None:
            self._write(404, b"not found\n", send_body=send_body)
            return
        try:
            values = self.headers.get_all("Accept-Encoding")
            try:
                coding = negotiate(
                    ",".join(values) if values is not None else None,
                    size=publication.size,
                    gzip_threshold=self.server.gzip_threshold)
            except ValueError:
                self._write(400, b"invalid Accept-Encoding\n",
                            send_body=send_body, vary=True)
                return
            if coding is None:
                self._write(406, b"", send_body=send_body, vary=True)
                return
            length = (publication.gzip_size if coding == "gzip"
                      else publication.size)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(length))
            self.send_header("Vary", "Accept-Encoding")
            if coding == "gzip":
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            if send_body:
                publication.stream(coding, self.wfile)
        finally:
            publication.release()

    def _write(self, status, data, *, send_body, vary=False,
               content_type="text/plain", coding=None):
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
