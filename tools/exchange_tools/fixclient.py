"""Minimal FIX 4.4 initiator on top of simplefix, used as the reference client for
gateway certification and as the base of the Python SDK.

    from exchange_tools.fixclient import FixClient
    c = FixClient("127.0.0.1", 9878, sender="BOT1")
    c.logon()
    c.new_order("o1", "SYM0", "1", qty=10, price=100)
    er = c.expect("8")           # ExecutionReport
    c.logout()

The client keeps its own sequence numbers so tests can deliberately break them.
"""

from __future__ import annotations

import socket
import time
from datetime import UTC, datetime

import simplefix

SOH = b"\x01"


def _ts() -> str:
    return datetime.now(UTC).strftime("%Y%m%d-%H:%M:%S.%f")[:-3]


class FixTimeout(Exception):
    pass


class FixClient:
    def __init__(
        self,
        host: str,
        port: int,
        sender: str = "BOT1",
        target: str = "EXCHANGE",
        heartbeat: int = 30,
        timeout: float = 3.0,
    ):
        self.sender, self.target, self.heartbeat, self.timeout = sender, target, heartbeat, timeout
        self.seq = 1  # next outbound MsgSeqNum
        self.in_seq = 1  # next expected inbound MsgSeqNum
        self.parser = simplefix.FixParser()
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.inbox: list[simplefix.FixMessage] = []
        self.sent: dict[int, simplefix.FixMessage] = {}  # for resend tests
        self.auto_admin = True  # answer TestRequests and keep heartbeats flowing

    # -- framing ---------------------------------------------------------
    def _frame(
        self,
        msg_type: str,
        fields: list[tuple[int, object]],
        seq: int | None = None,
        poss_dup: bool = False,
        orig_time: str | None = None,
    ) -> simplefix.FixMessage:
        m = simplefix.FixMessage()
        m.append_pair(8, "FIX.4.4")
        m.append_pair(35, msg_type)
        m.append_pair(49, self.sender)
        m.append_pair(56, self.target)
        n = self.seq if seq is None else seq
        m.append_pair(34, n)
        m.append_pair(52, _ts())
        if poss_dup:
            m.append_pair(43, "Y")
            m.append_pair(122, orig_time or _ts())
        for tag, v in fields:
            m.append_pair(tag, v)
        return m

    def send(
        self,
        msg_type: str,
        fields: list[tuple[int, object]],
        *,
        seq: int | None = None,
        poss_dup: bool = False,
        consume_seq: bool = True,
    ) -> simplefix.FixMessage:
        m = self._frame(msg_type, fields, seq=seq, poss_dup=poss_dup)
        self.sock.sendall(m.encode())
        if consume_seq and seq is None:
            self.sent[self.seq] = m
            self.seq += 1
        return m

    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    # -- receiving -------------------------------------------------------
    def recv(self, timeout: float | None = None) -> simplefix.FixMessage:
        """Next inbound message of any type (admin auto-handled if auto_admin)."""
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            m = self.parser.get_message()
            if m is not None:
                seq = int(m.get(34))
                if m.get(43) != b"Y" and seq == self.in_seq:
                    self.in_seq += 1
                elif m.get(43) == b"Y" and seq >= self.in_seq:
                    # PossDup resend of something we had not seen
                    self.in_seq = seq + 1
                if m.get(35) == b"4" and m.get(123) == b"Y":
                    self.in_seq = int(m.get(36))
                if self.auto_admin and m.get(35) == b"1":  # TestRequest
                    self.send("0", [(112, m.get(112).decode())])
                    continue
                return m
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise FixTimeout("no FIX message within timeout")
            self.sock.settimeout(remaining)
            try:
                data = self.sock.recv(65536)
            except TimeoutError as e:
                raise FixTimeout("no FIX message within timeout") from e
            if not data:
                raise ConnectionError("gateway closed the connection")
            self.parser.append_buffer(data)

    def expect(
        self, msg_type: str, timeout: float | None = None, **tags: str
    ) -> simplefix.FixMessage:
        """Next message of msg_type whose given tags match; others go to inbox."""
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            m = self.recv(max(0.01, deadline - time.monotonic()))
            if m.get(35) == msg_type.encode() and all(
                m.get(int(t)) == v.encode() for t, v in tags.items()
            ):
                return m
            self.inbox.append(m)

    def drain(self, quiet: float = 0.2) -> list[simplefix.FixMessage]:
        out = []
        try:
            while True:
                out.append(self.recv(quiet))
        except FixTimeout:
            pass
        return out

    # -- session ---------------------------------------------------------
    def logon(self, reset: bool = False, heartbeat: int | None = None) -> simplefix.FixMessage:
        hb = self.heartbeat if heartbeat is None else heartbeat
        fields: list[tuple[int, object]] = [(98, 0), (108, hb)]
        if reset:
            fields.append((141, "Y"))
            self.seq = 1
            self.in_seq = 1
        self.send("A", fields)
        return self.expect("A")

    def logout(self) -> simplefix.FixMessage | None:
        self.send("5", [])
        try:
            return self.expect("5")
        except (FixTimeout, ConnectionError):
            return None

    def close(self) -> None:
        self.sock.close()

    # -- orders ----------------------------------------------------------
    def new_order(
        self,
        cl_ord_id: str,
        symbol: str,
        side: str,
        qty: int,
        price: int | None = None,
        tif: str = "1",
    ) -> None:
        fields: list[tuple[int, object]] = [
            (11, cl_ord_id),
            (55, symbol),
            (54, side),
            (38, qty),
            (40, "2" if price is not None else "1"),
            (59, tif),
            (60, _ts()),
        ]
        if price is not None:
            fields.append((44, price))
        self.send("D", fields)

    def cancel(self, cl_ord_id: str, orig_cl_ord_id: str, symbol: str, side: str) -> None:
        self.send(
            "F", [(11, cl_ord_id), (41, orig_cl_ord_id), (55, symbol), (54, side), (60, _ts())]
        )

    def replace(
        self, cl_ord_id: str, orig_cl_ord_id: str, symbol: str, side: str, qty: int, price: int
    ) -> None:
        self.send(
            "G",
            [
                (11, cl_ord_id),
                (41, orig_cl_ord_id),
                (55, symbol),
                (54, side),
                (38, qty),
                (40, "2"),
                (44, price),
                (60, _ts()),
            ],
        )


def fields(m: simplefix.FixMessage) -> dict[int, str]:
    return {int(t): v.decode() for t, v in m.pairs}
