"""The chaos harness's binary order entry client (exchange_server --binary-port on
every replica, EBO1 with status frames; DESIGN.md section 17.2).

BinarySubmitter keeps up to `window` requests in flight on one connection to the
replica it believes leads, at `rate` new calls per second, and follows the leader
through kills. It has the same record as chaos.Submitter (acked ids, call starts,
ends and outcomes for failover timing, per-id attempts for the anomaly report), so
chaos.run and chaos.verify treat both clients alike, plus the outcomes that are
never acknowledgements:

- an ack is a response with events to a New: Accepted, or Rejected DuplicateOrder
  (the id is already in the log: a resend of an order that had committed);
- Timeout (not committed before the server's --binary-commit-timeout-ms; it may
  still commit), NotLeader, and a request in flight when its connection dropped are
  counted apart, and the same order id is resent (the engine deduplicates within its
  retry window), to the hinted leader for NotLeader;
- an id still unanswered RESEND_LIMIT_S after its first send is abandoned: outcome
  unknown, counted, never an ack. RESEND_LIMIT_S is inside the engine's retry window,
  so no resend can be accepted as a new order.
"""

from __future__ import annotations

import select
import socket
import threading
import time
from collections import deque

from exchange_sdk import binentry as be
from exchange_sdk.wire import ACCEPTED, R_DUPLICATE, REJECTED

RESEND_LIMIT_S = 5.0  # < chaos.RETRY_WINDOW_S (checked by chaos.check_retry_contract)
ANSWER_WAIT_S = 3.0  # no answer this long on a live connection: treat it as dropped
EVENT_NAMES = {0: "ACCEPTED", 1: "REJECTED", 2: "TRADE", 3: "CANCELLED", 4: "REPLACED", 5: "STATUS"}


class _Op:
    __slots__ = ("kind", "oid", "sym", "side", "price", "first", "sent", "tag")

    def __init__(self, kind: str, oid: int, sym: int, side: int, price: int, first: float):
        self.kind, self.oid, self.sym, self.side, self.price = kind, oid, sym, side, price
        self.first = first  # first send of this id
        self.sent = 0.0  # this attempt's send
        self.tag = 0


class BinarySubmitter(threading.Thread):
    def __init__(
        self,
        bports: list[int],
        symbols: int,
        order_for,
        cancel_lag: int,
        rate: float = 2000.0,
        window: int = 64,
        account: int = 1,
        attempt_cap: int = 100_000,
    ):
        super().__init__(daemon=True)
        self.bports, self.symbols, self.order_for = bports, symbols, order_for
        self.cancel_lag, self.rate, self.window = cancel_lag, rate, window
        self.account, self.attempt_cap = account, attempt_cap
        self.stop = threading.Event()
        # Same record as chaos.Submitter.
        self.acked: list[int] = []
        self.failed = 0
        self.cancels = 0
        self.ok_times: list[float] = []
        self.starts: list[float] = []
        self.ends: list[float] = []
        self.oks: list[bool] = []
        self.attempts: dict[int, list[tuple[str, float, float, int, str]]] = {}
        self.attempts_dropped = 0
        # Outcomes that are never acks.
        self.counts = {
            "acked_new": 0,
            "acked_as_duplicate": 0,  # resent id answered Rejected/DuplicateOrder
            "rejected_new_other": 0,  # a New answered with any other first event
            "timeout": 0,
            "not_leader": 0,
            "dropped_in_flight": 0,
            "abandoned": 0,  # unanswered after RESEND_LIMIT_S: outcome unknown
            "connects": 0,
            "connect_failures": 0,
            "resends": 0,
        }
        self.abandoned_ids: list[int] = []
        self._next = 0
        self._k = 0
        self._tag = 0
        self._resting: deque[tuple[int, int]] = deque()
        self._retry: deque[_Op] = deque()
        self._inflight: deque[_Op] = deque()
        self._sock: socket.socket | None = None
        self._buf = bytearray()
        self.target = 0
        self._conn_target = -1  # the replica the open connection goes to (event labels)
        # A NotLeader(-1) answer (no leader known there yet) in the current batch of
        # answers: after the batch, move one replica on from the one that answered,
        # once. Per answer would sleep and rotate 256 times for one window.
        self._leader_unknown = False
        self._leader_named = False
        # (monotonic time, what, detail): connects, failed connects, NotLeader
        # answers and dropped connections, newest kept. chaos slices each failure's
        # stretch out of it (client_timeline) to show where recovery time went.
        self.events: deque[tuple[float, str, str]] = deque(maxlen=20_000)

    # -- bookkeeping --------------------------------------------------------
    def _record(self, op: _Op, ok: bool, outcome: str | None) -> None:
        now = time.monotonic()
        self.starts.append(op.sent)
        self.oks.append(ok)
        self.ends.append(now)
        if ok:
            self.ok_times.append(now)
        else:
            self.failed += 1
        if outcome is not None:
            if op.oid in self.attempts or len(self.attempts) < self.attempt_cap:
                self.attempts.setdefault(op.oid, []).append((op.kind, op.sent, now, 0, outcome))
            else:
                self.attempts_dropped += 1

    def _requeue(self, op: _Op) -> None:
        if time.monotonic() - op.first >= RESEND_LIMIT_S:
            if op.kind == "new":
                self.counts["abandoned"] += 1
                self.abandoned_ids.append(op.oid)
            return
        self.counts["resends"] += 1
        self._retry.append(op)

    def _drop_connection(self, why: str) -> None:
        self.events.append((time.monotonic(), "drop", f"{why} r{self._conn_target}"))
        if self._sock is not None:
            self._sock.close()
            self._sock = None
        self._buf.clear()
        while self._inflight:
            op = self._inflight.popleft()
            self.counts["dropped_in_flight"] += 1
            self._record(op, False, why)
            self._requeue(op)

    # -- the loop -----------------------------------------------------------
    def _connect(self) -> bool:
        try:
            s = socket.create_connection(("127.0.0.1", self.bports[self.target]), timeout=0.2)
        except OSError as e:
            self.counts["connect_failures"] += 1
            self.events.append((time.monotonic(), "connect_failed", f"r{self.target} {e}"))
            self.target = (self.target + 1) % len(self.bports)
            time.sleep(0.005)
            return False
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.setblocking(False)
        self._sock = s
        self._conn_target = self.target
        self.counts["connects"] += 1
        self.events.append((time.monotonic(), "connect", f"r{self.target}"))
        return True

    def _next_op(self, now: float) -> _Op | None:
        if self._retry:
            return self._retry.popleft()
        if len(self._resting) > self.cancel_lag:
            sym, oid = self._resting.popleft()
            return _Op("cancel", oid, sym, 0, 0, now)
        self._k += 1
        sym, side, price = self.order_for(self._k, self.symbols)
        self._next += 1
        return _Op("new", (self.account << 48) | self._next, sym, side, price, now)

    def _send(self, op: _Op) -> bool:
        self._tag += 1
        op.tag, op.sent = self._tag, time.monotonic()
        kind = be.NEW if op.kind == "new" else be.CANCEL
        frame = be.request(
            kind,
            op.sym,
            op.oid,
            side=op.side,
            price=op.price,
            qty=1 if kind == be.NEW else 0,
            account=self.account,
            tag=op.tag,
        )
        try:
            self._sendall(frame)
        except OSError:
            self._inflight.append(op)
            self._drop_connection("send failed")
            return False
        self._inflight.append(op)
        return True

    def _sendall(self, frame: bytes) -> None:
        view = memoryview(frame)
        while view:
            try:
                n = self._sock.send(view)
            except BlockingIOError:
                select.select([], [self._sock], [], 0.05)
                continue
            view = view[n:]

    def _answer(self, op: _Op, ans) -> None:
        if isinstance(ans, be.Status):
            if ans.code == be.TIMEOUT:
                self.counts["timeout"] += 1
                self.events.append((time.monotonic(), "timeout", f"r{self._conn_target}"))
                self._record(op, False, "Timeout")
            else:
                self.counts["not_leader"] += 1
                self._record(op, False, f"NotLeader/{ans.leader}")
                ev = f"from r{self._conn_target} -> {ans.leader}"
                if not self.events or self.events[-1][1:] != ("not_leader", ev):
                    self.events.append((time.monotonic(), "not_leader", ev))
                if ans.leader >= 0:
                    self._leader_named = True
                    self._leader_unknown = False
                    if ans.leader != self.target:
                        self.target = ans.leader
                elif not self._leader_named:
                    self._leader_unknown = True
            self._requeue(op)
            return
        evs = ans
        outcome = ",".join(f"{EVENT_NAMES.get(e.type, e.type)}/{e.aux}" for e in evs)
        self._record(op, bool(evs), outcome if op.oid in self.attempts else None)
        if op.kind == "cancel":
            self.cancels += 1
            return
        first = evs[0] if evs else None
        if first is not None and first.type == ACCEPTED and first.id1 == op.oid:
            self.counts["acked_new"] += 1
        elif first is not None and first.type == REJECTED and first.aux == R_DUPLICATE:
            self.counts["acked_as_duplicate"] += 1
        else:
            self.counts["rejected_new_other"] += 1
            return
        self.acked.append(op.oid)
        self._resting.append((op.sym, op.oid))

    def next_target(self) -> int:
        """Where to go after the current batch of answers: one replica on from the one
        that answered if it knew no leader, else the target as answers left it."""
        if self._leader_unknown:
            return (self._conn_target + 1) % len(self.bports)
        return self.target

    def run(self) -> None:
        next_t = time.monotonic()
        while not self.stop.is_set():
            if self._sock is None and not self._connect():
                continue
            now = time.monotonic()
            # Send what is due, up to the window. Resends go first and are not paced.
            while len(self._inflight) < self.window and (self._retry or now >= next_t):
                if not self._retry:
                    next_t = max(next_t + 1.0 / self.rate, now - 0.05)  # no catch-up burst
                op = self._next_op(now)
                if not self._send(op):
                    break
            if self._sock is None:
                continue
            target_before = self.target
            r, _, _ = select.select([self._sock], [], [], 0.002)
            if r:
                try:
                    data = self._sock.recv(1 << 16)
                except OSError:
                    data = b""
                if not data:
                    self._drop_connection("connection closed")
                    continue
                self._buf += data
                try:
                    answers = be.parse_responses(self._buf)
                except ValueError:
                    self._drop_connection("bad frame")
                    continue
                self._leader_unknown = self._leader_named = False
                for tag, ans, _raw in answers:
                    op = self._inflight.popleft()
                    assert op.tag == tag, (op.tag, tag)  # one answer per request, in order
                    self._answer(op, ans)
                no_leader = self._leader_unknown
                self.target = self.next_target()
                self._leader_unknown = self._leader_named = False
            else:
                no_leader = False
            if self._inflight and time.monotonic() - self._inflight[0].sent > ANSWER_WAIT_S:
                self._drop_connection("no answer")
            elif self.target != target_before:
                self._drop_connection("redirected")  # the rest will be NotLeader too
                if no_leader:
                    time.sleep(0.002)  # once per redirect while no replica knows a leader
        # Stop: whatever is still in flight gets ANSWER_WAIT_S to be answered.
        end = time.monotonic() + ANSWER_WAIT_S
        while self._inflight and self._sock is not None and time.monotonic() < end:
            r, _, _ = select.select([self._sock], [], [], 0.05)
            if not r:
                continue
            try:
                data = self._sock.recv(1 << 16)
            except OSError:
                data = b""
            if not data:
                break
            self._buf += data
            for tag, ans, _raw in be.parse_responses(self._buf):
                op = self._inflight.popleft()
                assert op.tag == tag
                self._answer(op, ans)
        # Unanswered at the end: never acks.
        while self._inflight:
            op = self._inflight.popleft()
            if op.kind == "new":
                self.counts["abandoned"] += 1
                self.abandoned_ids.append(op.oid)
        for op in self._retry:
            if op.kind == "new":
                self.counts["abandoned"] += 1
                self.abandoned_ids.append(op.oid)
        self._retry.clear()
        if self._sock is not None:
            self._sock.close()
