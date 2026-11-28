"""A small HTTP origin that negotiates identity and gzip representations.

Besides the in-memory static ``resources`` mapping, an optional publication
path can be enabled with ``publication_path`` / ``publication_dir``.  A
published artifact is streamed from the caller's binary reader straight into
files inside the work directory (an identity file and a gzip file); neither
the publication nor a download ever buffers a whole artifact in memory.

An optional outbound delivery window can be enabled with
``delivery_quotas``.  When enabled, operator reservations (one-time download
tickets) and plain ticket-less GETs share one explicit per-round body-byte
budget that is advanced round by round by the operator; see
:class:`DeliveryWindow` for the control-plane API.
"""

from __future__ import annotations

import gzip
import os
import re
import secrets
import shutil
import tempfile
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Tuple

_WEIGHT = re.compile(r"(?:0(?:\.[0-9]{0,3})?|1(?:\.0{0,3})?)", re.ASCII)
_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+", re.ASCII)

#: Largest artifact a single publish call may declare.
MAX_PUBLICATION_SIZE = 32 * 1024 * 1024
#: Maximum bytes requested from the publisher's reader in one call.
_PUBLISH_READ_CHUNK = 256 * 1024
#: Block size used when streaming a representation onto a socket.
_SEND_CHUNK = 64 * 1024
#: Maximum bytes staged in one block for a windowed publication body read.
_WINDOW_READ_CHUNK = 256 * 1024
_TEMP_PREFIX = "encorigin-"

#: Header carrying a one-time reservation ticket on a GET/HEAD request.
TICKET_HEADER = "X-Delivery-Ticket"
#: Key under which the single plain (ticket-less) download appears in reports.
PLAIN_KEY = "*plain*"

#: Window geometry limits.
MAX_WINDOW_ROUNDS = 64
MAX_ROUND_QUOTA = 1024 * 1024
MAX_BATCH_ITEMS = 8
MAX_ACTIVE_COMMITMENTS = 8
MAX_TICKETS_TOTAL = 32

#: Commitment / transfer states.
STATE_WAITING = "waiting"
STATE_CONNECTED = "connected"
REASON_COMPLETED = "completed"
REASON_TRANSPORT_FAILED = "transport-failed"
REASON_CANCELLED = "cancelled"
REASON_EXPIRED = "expired"
REASON_WINDOW_EXHAUSTED = "window-exhausted"
REASON_CLOSED = "closed"
_TERMINAL_REASONS = frozenset((
    REASON_COMPLETED, REASON_TRANSPORT_FAILED, REASON_CANCELLED,
    REASON_EXPIRED, REASON_WINDOW_EXHAUSTED, REASON_CLOSED))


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

    def read_at(self, coding, offset, amount):
        """Read at most ``amount`` bytes of one representation from ``offset``.

        Each windowed transfer keeps its own offset, so several transfers of
        the same representation never share a file position.  The caller caps
        ``amount`` so a single staged block stays below 256 KiB.
        """
        if coding == "gzip":
            handle, lock = self.gzip_file, self._gzip_lock
        else:
            handle, lock = self.plain_file, self._plain_lock
        with lock:
            handle.seek(offset)
            return handle.read(amount)


# --------------------------------------------------------------------------
# Delivery window control plane
# --------------------------------------------------------------------------


class WindowLimitError(Exception):
    """A reservation exceeded a hard scale limit (batch/active/ticket caps)."""


class QuotaInfeasibleError(Exception):
    """A syntactically valid reservation batch cannot fit the shared quota."""


class _Conflict(Exception):
    """Internal signal that a ticketed/plain GET must answer 409."""


@dataclass(frozen=True)
class ReservationRequest:
    """One item of an atomic reservation batch.

    ``earliest_round`` / ``latest_round`` are 1-based inclusive round numbers
    and must only reference rounds that have not been advanced yet.
    """

    path: str
    coding: str
    earliest_round: int
    latest_round: int


@dataclass
class TicketStatus:
    ticket: str
    path: str
    coding: str
    length: int
    earliest_round: int
    latest_round: int
    #: ``waiting`` / ``connected`` or a terminal reason (``completed`` ...).
    state: str
    sent: int
    reason: Optional[str]


@dataclass
class CancelResult:
    ticket: str
    #: True only when this call itself moved an active commitment to cancelled.
    changed: bool
    state: str
    reason: Optional[str]
    sent: int


@dataclass
class RoundTransfer:
    #: Ticket id, or :data:`PLAIN_KEY` for the plain ticket-less download.
    key: str
    path: str
    #: Bytes successfully written to the transport during this round.
    bytes_written: int
    #: Cumulative acknowledged bytes over the whole download.
    total_sent: int
    length: int
    #: Terminal reason when the download ended during this round, else None.
    reason: Optional[str]


@dataclass
class RoundReport:
    round: int
    quota: int
    used: int
    transfers: List[RoundTransfer] = field(default_factory=list)


class _MemorySource:
    """Body source for a pinned static representation."""

    def __init__(self, data):
        self._view = memoryview(data)
        self._pos = 0
        self._closed = False

    def read(self, amount):
        if self._closed:
            return b""
        block = self._view[self._pos:self._pos + amount]
        self._pos += len(block)
        return block

    def close(self):
        if not self._closed:
            self._closed = True
            self._view.release()


class _PublicationSource:
    """Body source for one pinned publication representation."""

    def __init__(self, publication, coding):
        self._publication = publication
        self._coding = coding
        self._pos = 0
        self._closed = False

    def read(self, amount):
        if self._closed:
            return b""
        amount = min(amount, _WINDOW_READ_CHUNK)
        block = self._publication.read_at(self._coding, self._pos, amount)
        self._pos += len(block)
        return block

    def close(self):
        self._closed = True


class _SocketSink:
    """Raw-socket sink whose send count drives byte accounting."""

    def __init__(self, socket):
        self._socket = socket

    def send(self, block):
        return self._socket.send(block)


class _Commitment:
    """One reserved representation bound to a one-time ticket."""

    def __init__(self, ticket, path, coding, length, earliest, latest,
                 *, encoded=None, publication=None):
        self.ticket = ticket
        self.path = path
        self.coding = coding
        self.length = length
        self.earliest = earliest
        self.latest = latest
        # Exactly one is set: static bytes, or a pinned publication reference.
        self.encoded = encoded
        self.publication = publication
        self.state = STATE_WAITING
        self.sent = 0
        self.reason: Optional[str] = None
        self.transfer: Optional["_Transfer"] = None

    @property
    def terminated(self):
        return self.state in _TERMINAL_REASONS

    @property
    def remaining(self):
        return self.length - self.sent


class _Transfer:
    """One live HTTP body transfer, driven by round advances."""

    def __init__(self, key, path, length, source, sink, *, commitment=None):
        self.key = key
        self.path = path
        self.length = length
        self.source = source
        self.sink = sink
        self.commitment = commitment
        # True until response headers have been flushed and the handler
        # published the transfer to the round machinery.
        self.starting = True
        self.offset = 0
        self.terminated = False
        self.reason: Optional[str] = None

    @property
    def remaining(self):
        return self.length - self.offset


def _edf_feasible(jobs, quotas, start_round):
    """Earliest-deadline-first feasibility of splittable byte jobs.

    ``jobs`` is a sequence of ``(demand, earliest, latest)`` integer triples;
    rounds are 1-based and each round ``r`` offers ``quotas[r-1]`` bytes.
    Splittable jobs with release times and deadlines are feasible exactly
    when this greedy (earliest latest-round first) never leaves work past a
    deadline.
    """
    remaining = [demand for demand, _, _ in jobs]
    rounds = len(quotas)
    latest_seen = max(
        (latest for _, _, latest in jobs), default=start_round - 1)
    for r in range(start_round, max(rounds, latest_seen) + 1):
        capacity = quotas[r - 1] if r <= rounds else 0
        candidates = [
            idx for idx, (_, earliest, latest) in enumerate(jobs)
            if remaining[idx] > 0 and earliest <= r <= latest]
        candidates.sort(key=lambda idx: (jobs[idx][2], jobs[idx][1], idx))
        for idx in candidates:
            if capacity == 0:
                break
            take = min(capacity, remaining[idx])
            remaining[idx] -= take
            capacity -= take
        for idx, (_, _, latest) in enumerate(jobs):
            if latest == r and remaining[idx] > 0:
                return False
    return not any(remaining)


class DeliveryWindow:
    """Operator control plane for the optional outbound quota mode.

    A window is a fixed sequence of 1..64 rounds, each with an integer body
    quota of 0..1 MiB.  Rounds never advance on a clock: the operator calls
    :meth:`advance_round` between control operations, and each call settles
    exactly one round.  Reservation batches produce one-time tickets;
    ticketed GETs and the single ticket-less plain GET share the same quota.
    """

    def __init__(self, origin, quotas):
        self._origin = origin
        self.quotas: Tuple[int, ...] = tuple(quotas)
        self.rounds = len(self.quotas)
        self._advanced = 0
        self._tickets: Dict[str, _Commitment] = {}
        self._issued = 0
        self._plain: Optional[_Transfer] = None
        self._cond = threading.Condition(self._origin._control_lock)
        self._closed = False
        #: Test hooks: key -> cumulative byte threshold after which sends fail.
        self._faults: Dict[str, int] = {}

    # -- introspection ----------------------------------------------------

    @property
    def advanced(self):
        return self._advanced

    def ticket_status(self, ticket):
        with self._cond:
            commitment = self._tickets.get(ticket)
            if commitment is None:
                raise KeyError(ticket)
            return TicketStatus(
                commitment.ticket, commitment.path, commitment.coding,
                commitment.length, commitment.earliest, commitment.latest,
                commitment.state, commitment.sent, commitment.reason)

    def synchronize(self, timeout=10.0):
        """Wait until every registered handler has published its transfer.

        Clients read response headers before this barrier returns, so a
        subsequent advance is guaranteed to see those connections without
        sleeping or timing out on the network.
        """
        with self._cond:
            if self._cond.wait_for(
                    lambda: not any(
                        t.starting for t in self._all_transfers()),
                    timeout=timeout):
                return
            raise AssertionError("timed out waiting for handlers to connect")

    # -- reservations -----------------------------------------------------

    def reserve_batch(self, items):
        """Atomically reserve one non-empty batch (at most 8 items).

        Returns the list of one-time ticket ids in input order.  Raises
        :class:`ValueError` for invalid input or resources,
        :class:`WindowLimitError` for scale-limit violations and
        :class:`QuotaInfeasibleError` when the batch is legal but cannot be
        delivered together with the outstanding commitments.  On failure no
        ticket is issued, no commitment changes and no reference is retained.
        """
        if not isinstance(items, (list, tuple)) or not items:
            raise ValueError("reservation batch must be a non-empty list")
        if len(items) > MAX_BATCH_ITEMS:
            raise WindowLimitError(
                "a reservation batch holds at most %d items"
                % MAX_BATCH_ITEMS)

        with self._cond:
            if self._closed:
                raise RuntimeError("delivery window is closed")
            parsed = []
            acquired_publications = []
            try:
                for item in items:
                    if not isinstance(item, ReservationRequest):
                        raise ValueError(
                            "batch items must be ReservationRequest instances")
                    path, coding = item.path, item.coding
                    if coding not in ("identity", "gzip"):
                        raise ValueError(
                            "coding must be 'identity' or 'gzip'")
                    earliest, latest = item.earliest_round, item.latest_round
                    if (type(earliest) is not int or type(latest) is not int
                            or type(earliest) is bool or type(latest) is bool):
                        raise ValueError("round numbers must be integers")
                    if not (1 <= earliest <= latest <= self.rounds):
                        raise ValueError(
                            "round window must satisfy 1 <= earliest <= "
                            "latest <= %d" % self.rounds)
                    if earliest <= self._advanced:
                        raise ValueError(
                            "only rounds not yet advanced may be reserved "
                            "(round %d has settled)" % earliest)

                    if (self._origin.publication_path is not None
                            and path == self._origin.publication_path):
                        publication = self._origin._acquire_publication()
                        if publication is None:
                            raise ValueError(
                                "no successfully published artifact at %s yet"
                                % path)
                        length = (publication.gzip_size if coding == "gzip"
                                  else publication.size)
                        if length == 0:
                            publication.release()
                            raise ValueError(
                                "empty representations cannot be reserved")
                        acquired_publications.append(publication)
                        parsed.append([item, length, publication, None])
                    else:
                        resource = self._origin.resources.get(path)
                        if resource is None:
                            raise ValueError("unknown resource path: %s" % path)
                        _, payload = resource
                        encoded = (gzip.compress(payload, mtime=0)
                                   if coding == "gzip" else payload)
                        if len(encoded) == 0:
                            raise ValueError(
                                "empty representations cannot be reserved")
                        parsed.append([item, len(encoded), None, encoded])

                active = [c for c in self._tickets.values()
                          if not c.terminated]
                if len(active) + len(parsed) > MAX_ACTIVE_COMMITMENTS:
                    raise WindowLimitError(
                        "at most %d non-terminated commitments per window"
                        % MAX_ACTIVE_COMMITMENTS)
                if self._issued + len(parsed) > MAX_TICKETS_TOTAL:
                    raise WindowLimitError(
                        "at most %d tickets may be issued per window"
                        % MAX_TICKETS_TOTAL)

                jobs = [
                    (c.remaining, c.earliest, c.latest) for c in active]
                jobs.extend(
                    (entry[1], entry[0].earliest_round,
                     entry[0].latest_round)
                    for entry in parsed)
                if not _edf_feasible(jobs, self.quotas, self._advanced + 1):
                    raise QuotaInfeasibleError(
                        "batch cannot be delivered within the windows and "
                        "shared round quota")

                tickets = []
                for entry in parsed:
                    request, length, publication, encoded = entry
                    ticket = secrets.token_hex(16)
                    while ticket in self._tickets:
                        ticket = secrets.token_hex(16)
                    commitment = _Commitment(
                        ticket, request.path, request.coding, length,
                        request.earliest_round, request.latest_round,
                        encoded=encoded, publication=publication)
                    self._tickets[ticket] = commitment
                    self._issued += 1
                    tickets.append(ticket)
                # Publications are now owned by the commitments.
                acquired_publications.clear()
                return tickets
            finally:
                # A rejected batch keeps no artifact references.
                for publication in acquired_publications:
                    publication.release()

    def cancel_ticket(self, ticket):
        """Cancel a ticket between rounds; already-written bytes stay charged.

        Cancelling an unknown ticket raises ``KeyError``; cancelling an
        already-terminated ticket is a no-op that reports its current state.
        """
        with self._cond:
            commitment = self._tickets.get(ticket)
            if commitment is None:
                raise KeyError(ticket)
            if commitment.terminated:
                return CancelResult(
                    ticket, False, commitment.state, commitment.reason,
                    commitment.sent)
            self._terminate_commitment(commitment, REASON_CANCELLED)
            self._cond.notify_all()
            return CancelResult(
                ticket, True, commitment.state, commitment.reason,
                commitment.sent)

    # -- test hooks -------------------------------------------------------

    def inject_send_fault(self, key, *, after_bytes, short_write=None):
        """Inject a real transport failure into one body transfer.

        ``key`` is a ticket id or :data:`PLAIN_KEY`.  Once the transfer has
        cumulatively written ``after_bytes`` bytes the next send is forced:
        with ``short_write`` set it first makes exactly that much positive
        progress (a real short write) and every later send raises
        ``OSError``; without it the boundary send itself raises.  The HTTP
        client therefore observes a genuine truncated connection through the
        normal response path.
        """
        if type(after_bytes) is not int or type(after_bytes) is bool \
                or after_bytes < 0:
            raise ValueError("after_bytes must be a nonnegative integer")
        if short_write is not None and (
                type(short_write) is not int or type(short_write) is bool
                or short_write <= 0):
            raise ValueError("short_write must be a positive integer or None")
        with self._cond:
            if key != PLAIN_KEY and key not in self._tickets:
                raise KeyError(key)
            self._faults[key] = (after_bytes, short_write)

    # -- round settlement -------------------------------------------------

    def advance_round(self):
        """Settle exactly one round and return a :class:`RoundReport`."""
        with self._cond:
            if self._closed:
                raise RuntimeError("delivery window is closed")
            if self._advanced >= self.rounds:
                raise RuntimeError("the delivery window is exhausted")
            r = self._advanced + 1
            quota = self.quotas[r - 1]
            budget = quota
            report = RoundReport(r, quota, 0)
            rows: Dict[str, RoundTransfer] = {}

            # Tickets still unconnected at their open round expire at once;
            # their quota becomes available to everyone else this round.
            for commitment in list(self._tickets.values()):
                if (not commitment.terminated
                        and commitment.transfer is None
                        and commitment.earliest == r):
                    self._terminate_commitment(commitment, REASON_EXPIRED)
                    rows[commitment.ticket] = RoundTransfer(
                        commitment.ticket, commitment.path, 0,
                        commitment.sent, commitment.length,
                        REASON_EXPIRED)

            active = [c for c in self._tickets.values()
                      if not c.terminated]
            plain = self._plain
            plain_writable = (plain is not None and not plain.starting
                              and plain.remaining > 0)

            # Interleave plain and reserved work.  Each pass recomputes the
            # minimum reservation usage of the current round, so a transfer
            # that fails mid-round hands its unspent quota back within this
            # very round: the plain download may take it, and vice versa.
            while budget > 0:
                reserved_min = self._minimum_round_usage(r, active)
                if plain_writable and budget > reserved_min:
                    cap = min(plain.remaining, budget - reserved_min)
                    written = self._drive(plain, cap)
                    budget -= written
                    self._record_row(rows, plain, written)
                    if plain.terminated:
                        plain_writable = False
                    if written > 0:
                        continue
                candidates = [
                    c for c in active
                    if c.transfer is not None and not c.transfer.starting
                    and c.transfer.remaining > 0
                    and c.earliest <= r <= c.latest]
                if not candidates:
                    break
                candidates.sort(
                    key=lambda c: (c.latest, c.earliest, c.ticket))
                commitment = candidates[0]
                transfer = commitment.transfer
                written = self._drive(transfer, budget)
                budget -= written
                self._record_row(rows, transfer, written)
                active = [c for c in active if not c.terminated]
                if written == 0 and transfer.terminated:
                    continue
                if written == 0:
                    break

            if r == self.rounds:
                if plain is not None and not plain.terminated:
                    self._record_row(
                        rows, plain, 0, reason=REASON_WINDOW_EXHAUSTED)
                    self._terminate_transfer(
                        plain, REASON_WINDOW_EXHAUSTED)
                # Defensive: no active reservation may survive a feasible
                # window, but never strand a handler if one somehow did.
                for commitment in active:
                    if not commitment.terminated:
                        if commitment.transfer is not None:
                            self._record_row(
                                rows, commitment.transfer, 0,
                                reason=REASON_WINDOW_EXHAUSTED)
                        self._terminate_commitment(
                            commitment, REASON_WINDOW_EXHAUSTED)

            report.used = quota - budget
            report.transfers = self._ordered_rows(rows)
            self._advanced += 1
            self._cond.notify_all()
            return report

    def close(self):
        """Terminate every download and release every pinned publication."""
        with self._cond:
            self._closed = True
            for commitment in list(self._tickets.values()):
                if not commitment.terminated:
                    self._terminate_commitment(commitment, REASON_CLOSED)
            if self._plain is not None and not self._plain.terminated:
                self._terminate_transfer(self._plain, REASON_CLOSED)
            self._cond.notify_all()

    # -- handler-side registration ---------------------------------------

    def connect_plain(self, transfer):
        if self._advanced == self.rounds:
            raise _Conflict("the delivery window has ended")
        if self._plain is not None:
            raise _Conflict("a plain download is already in flight")
        self._plain = transfer

    def connect_ticket(self, ticket, transfer):
        commitment = self._tickets.get(ticket)
        if (commitment is None or commitment.terminated
                or commitment.transfer is not None
                or self._advanced >= commitment.earliest):
            raise _Conflict("ticket is unknown, expired, used or terminated")
        commitment.transfer = transfer
        commitment.state = STATE_CONNECTED

    def mark_ready(self, transfer):
        with self._cond:
            transfer.starting = False
            self._cond.notify_all()

    def mark_connect_failed(self, transfer):
        with self._cond:
            if not transfer.terminated:
                self._terminate_transfer(
                    transfer, REASON_TRANSPORT_FAILED)
            self._cond.notify_all()

    # -- internals --------------------------------------------------------

    def _all_transfers(self):
        transfers = [c.transfer for c in self._tickets.values()
                     if c.transfer is not None]
        if self._plain is not None:
            transfers.append(self._plain)
        return transfers

    def _minimum_round_usage(self, round_index, commitments):
        """Smallest round-``round_index`` reservation usage staying feasible.

        A backward earliest-release-first greedy pushes reservation bytes as
        late as the windows allow; whatever must land on this round is the
        only quota the plain download may not touch.
        """
        remaining = {c: c.remaining for c in commitments if c.remaining > 0}
        placed = 0
        for rr in range(self.rounds, round_index - 1, -1):
            capacity = self.quotas[rr - 1]
            candidates = [
                c for c in remaining
                if remaining[c] > 0 and c.earliest <= rr <= c.latest]
            candidates.sort(
                key=lambda c: (-c.earliest, -c.latest, c.ticket))
            for commitment in candidates:
                if capacity == 0:
                    break
                take = min(capacity, remaining[commitment])
                remaining[commitment] -= take
                capacity -= take
                if rr == round_index:
                    placed += take
        return placed

    def _drive(self, transfer, cap):
        """Write up to ``cap`` bytes of one transfer; return bytes written.

        Positive short writes are retried from the correct offset (the
        unsent tail of a block is retained, never re-read); a send error, a
        non-progressing send or an injected fault terminates the transfer
        immediately while already-written bytes stay charged.
        """
        written = 0
        pending = b""
        while written < cap and transfer.remaining > 0:
            fault = self._faults.get(transfer.key)
            if fault is not None and transfer.offset >= fault[0]:
                if fault[1] is not None and pending == b"":
                    try:
                        block = transfer.source.read(
                            min(cap - written, transfer.remaining,
                                _WINDOW_READ_CHUNK))
                        if not block:
                            self._terminate_transfer(
                                transfer, REASON_TRANSPORT_FAILED)
                            break
                        sent = transfer.sink.send(block[:fault[1]])
                    except OSError:
                        self._terminate_transfer(
                            transfer, REASON_TRANSPORT_FAILED)
                        break
                    if sent <= 0:
                        self._terminate_transfer(
                            transfer, REASON_TRANSPORT_FAILED)
                        break
                    transfer.offset += sent
                    written += sent
                    # Keep the unsent tail; the next attempt must fail.
                    pending = block[sent:]
                    continue
                self._terminate_transfer(
                    transfer, REASON_TRANSPORT_FAILED)
                break
            if pending:
                block = pending
            else:
                block = transfer.source.read(
                    min(cap - written, transfer.remaining,
                        _WINDOW_READ_CHUNK))
                if not block:
                    self._terminate_transfer(
                        transfer, REASON_TRANSPORT_FAILED)
                    break
            try:
                sent = transfer.sink.send(block)
            except OSError:
                self._terminate_transfer(transfer, REASON_TRANSPORT_FAILED)
                break
            if sent <= 0:
                self._terminate_transfer(transfer, REASON_TRANSPORT_FAILED)
                break
            transfer.offset += sent
            written += sent
            pending = block[sent:]
            if transfer.remaining == 0:
                self._terminate_transfer(transfer, REASON_COMPLETED)
                break
        return written

    def _terminate_transfer(self, transfer, reason):
        transfer.terminated = True
        transfer.reason = reason
        try:
            transfer.source.close()
        except OSError:
            pass
        commitment = transfer.commitment
        if commitment is None:
            if self._plain is transfer:
                self._plain = None
        else:
            self._terminate_commitment(commitment, reason)

    def _terminate_commitment(self, commitment, reason):
        commitment.state = reason
        commitment.reason = reason
        transfer = commitment.transfer
        if transfer is not None:
            commitment.sent = transfer.offset
            if not transfer.terminated:
                # Cancellation between (or during) rounds also stops an
                # already-connected download; bytes already sent stay charged.
                transfer.terminated = True
                transfer.reason = reason
                try:
                    transfer.source.close()
                except OSError:
                    pass
                if transfer is self._plain:
                    self._plain = None
        publication = commitment.publication
        if publication is not None:
            commitment.publication = None
            publication.release()

    def _record_row(self, rows, transfer, written, *, reason=None):
        previous = rows.get(transfer.key)
        bytes_written = written + (previous.bytes_written if previous else 0)
        if reason is None:
            reason = transfer.reason if transfer.terminated else None
        rows[transfer.key] = RoundTransfer(
            transfer.key, transfer.path, bytes_written, transfer.offset,
            transfer.length, reason)

    def _ordered_rows(self, rows):
        plain_row = rows.pop(PLAIN_KEY, None)
        ordered = [rows[key] for key in sorted(rows)]
        if plain_row is not None:
            ordered.append(plain_row)
        return ordered


class EncodingOrigin(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, resources, *, gzip_threshold=128,
                 publication_path=None, publication_dir=None,
                 delivery_quotas=None):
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
        # Serializes operator control operations (reserve/cancel/advance).
        self._control_lock = threading.RLock()
        self.delivery = None
        if publication_path is not None:
            self._configure_publication(publication_path, publication_dir)
        if delivery_quotas is not None:
            self._configure_delivery(delivery_quotas)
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

    def _configure_delivery(self, quotas):
        if not isinstance(quotas, (list, tuple)):
            raise ValueError("delivery_quotas must be a list or tuple")
        if not 1 <= len(quotas) <= MAX_WINDOW_ROUNDS:
            raise ValueError(
                "delivery window must have 1..%d rounds" % MAX_WINDOW_ROUNDS)
        normalized = []
        for quota in quotas:
            if type(quota) is not int or type(quota) is bool:
                raise ValueError("round quota must be a non-boolean integer")
            if not 0 <= quota <= MAX_ROUND_QUOTA:
                raise ValueError(
                    "round quota must be between 0 and %d bytes"
                    % MAX_ROUND_QUOTA)
            normalized.append(quota)
        self.delivery = DeliveryWindow(self, normalized)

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
            if self.delivery is not None:
                self.delivery.close()
            with self._pub_lock:
                publication = self._publication
                self._publication = None
            if publication is not None:
                publication.release()


class EncodingHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.server.delivery is not None:
            self._respond_windowed(send_body=True)
        else:
            self._respond(send_body=True)

    def do_HEAD(self):
        if self.server.delivery is not None:
            self._respond_windowed(send_body=False)
        else:
            self._respond(send_body=False)

    # -- delivery-window mode --------------------------------------------

    def _respond_windowed(self, *, send_body):
        server = self.server
        window = server.delivery
        path = self.path.partition("?")[0]
        ticket = self.headers.get(TICKET_HEADER)

        # Ticket-less HEAD is entirely unchanged from the plain origin.
        if not send_body and ticket is None:
            self._respond(send_body=False)
            return

        is_publication = (server.publication_path is not None
                          and path == server.publication_path)
        resource = None if is_publication else server.resources.get(path)
        if not is_publication and resource is None:
            self._write(404, b"not found\n", send_body=send_body)
            return

        publication = None
        if is_publication:
            publication = server._acquire_publication()

        commitment = window._tickets.get(ticket) if ticket else None
        if commitment is not None and commitment.path == path \
                and not commitment.terminated:
            negotiation_size = (
                commitment.publication.size
                if commitment.publication is not None
                else len(resource[1]))
        elif is_publication:
            if publication is None:
                # Path known, but no live artifact and no usable ticket.
                self._write(404, b"not found\n", send_body=send_body)
                return
            negotiation_size = publication.size
        else:
            negotiation_size = len(resource[1])

        values = self.headers.get_all("Accept-Encoding")
        try:
            coding = negotiate(
                ",".join(values) if values is not None else None,
                size=negotiation_size,
                gzip_threshold=server.gzip_threshold)
        except ValueError:
            if publication is not None:
                publication.release()
            self._write(400, b"invalid Accept-Encoding\n",
                        send_body=send_body, vary=True)
            return
        if coding is None:
            if publication is not None:
                publication.release()
            self._write(406, b"", send_body=send_body, vary=True)
            return

        if not send_body:
            # A ticket on HEAD never attaches.  Negotiation failures keep
            # their original precedence; a ticket that merely fails to match
            # is answered 409.
            if publication is not None:
                publication.release()
            if ticket is not None and coding is not None:
                self._write(409, b"", send_body=False)
            return

        if ticket is None:
            if publication is None and is_publication:
                self._write(404, b"not found\n", send_body=True)
                return
            self._windowed_plain_get(
                path, resource, publication, coding)
            return

        with window._cond:
            valid = (
                commitment is not None and not commitment.terminated
                and commitment.transfer is None
                and commitment.path == path
                and commitment.coding == coding
                and window.advanced < commitment.earliest)
            if not valid:
                if publication is not None:
                    publication.release()
                self._write(409, b"conflict\n", send_body=True)
                return
            self._windowed_ticket_get(commitment)

    def _windowed_plain_get(self, path, resource, publication, coding):
        window = self.server.delivery
        if is_publication := (publication is not None):
            length = (publication.gzip_size if coding == "gzip"
                      else publication.size)
            source = _PublicationSource(publication, coding)
            content_type = "application/octet-stream"
        else:
            _, payload = resource
            encoded = (gzip.compress(payload, mtime=0)
                       if coding == "gzip" else payload)
            length = len(encoded)
            source = _MemorySource(encoded)
            content_type = resource[0]
        try:
            # Zero-byte bodies finish immediately, without occupying the
            # single plain slot or touching quota.
            if length == 0:
                self._send_windowed_headers(
                    content_type, 0, coding)
                self.wfile.flush()
                return
            transfer = _Transfer(
                PLAIN_KEY, path, length, source,
                _SocketSink(self.connection))
            with window._cond:
                try:
                    window.connect_plain(transfer)
                except _Conflict:
                    self._write(409, b"conflict\n", send_body=True)
                    return
            try:
                self._send_windowed_headers(content_type, length, coding)
                self.wfile.flush()
            except OSError:
                window.mark_connect_failed(transfer)
                self.close_connection = True
                return
            window.mark_ready(transfer)
            with window._cond:
                while not transfer.terminated:
                    window._cond.wait()
                reason = transfer.reason
            if reason != REASON_COMPLETED:
                # Headers promised Content-Length; signal a truncated body by
                # closing the connection instead of faking success.
                self.close_connection = True
        finally:
            source.close()
            if publication is not None:
                publication.release()

    def _windowed_ticket_get(self, commitment):
        window = self.server.delivery
        publication = commitment.publication
        if publication is not None:
            source = _PublicationSource(
                publication, commitment.coding)
            content_type = "application/octet-stream"
        else:
            source = _MemorySource(commitment.encoded)
            content_type = self.server.resources[commitment.path][0]
        transfer = _Transfer(
            commitment.ticket, commitment.path, commitment.length,
            source, _SocketSink(self.connection), commitment=commitment)
        with window._cond:
            try:
                window.connect_ticket(commitment.ticket, transfer)
            except _Conflict:
                source.close()
                self._write(409, b"conflict\n", send_body=True)
                return
        try:
            try:
                self._send_windowed_headers(
                    content_type, commitment.length, commitment.coding)
                self.wfile.flush()
            except OSError:
                window.mark_connect_failed(transfer)
                self.close_connection = True
                return
            window.mark_ready(transfer)
            with window._cond:
                while not transfer.terminated:
                    window._cond.wait()
                reason = transfer.reason
            if reason != REASON_COMPLETED:
                self.close_connection = True
        finally:
            source.close()
            # The request held its own pin from connection time; releasing it
            # here keeps the artifact alive through every body write while
            # preserving the origin's reclamation guarantee afterwards.
            if publication is not None:
                publication.release()

    def _send_windowed_headers(self, content_type, length, coding):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(length))
        self.send_header("Vary", "Accept-Encoding")
        if coding == "gzip":
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()

    # -- original behavior ------------------------------------------------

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
