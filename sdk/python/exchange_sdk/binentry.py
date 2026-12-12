"""Binary order entry (EBO1) client: the wire format of exchange_server --binary-port.

Layout (little-endian; src/server/binary_entry.h, DESIGN.md section 17):
header u32 length (bytes after it), u16 type (1 request, 2 response, 3 status),
u16 flags, u64 client_tag; a request body is the engine's 48-byte Message, a
response body n 48-byte Events, a status body u32 code and i32 leader (replicated
shards: NotLeader with the leader's replica index or -1, or Timeout, outcome
unknown). One response or status per request, in order, on each connection.
(Moved from tools/exchange_tools/binentry.py, which re-exports it, so the chaos
harness can use it.)
"""

from __future__ import annotations

import socket
import struct
from dataclasses import dataclass

HEADER = struct.Struct("<IHHQ")  # 16 bytes
BODY = struct.Struct(
    "<BBBBIQQIIqq"
)  # Message: kind side tif flags symbol id orig account rsv price qty
EVENT = struct.Struct("<BBHIQQQqq")  # Event: type aux rsv symbol seq id1 id2 price qty
REQUEST, RESPONSE, STATUS_FRAME = 1, 2, 3
NOT_LEADER, TIMEOUT = 1, 2  # status codes
NEW, CANCEL, REPLACE, STATUS = 0, 1, 2, 3
BUY, SELL = 0, 1
GTC, IOC = 0, 1
assert HEADER.size == 16 and BODY.size == 48 and EVENT.size == 48


@dataclass(frozen=True)
class Event:
    type: int
    aux: int
    symbol: int
    seq: int
    id1: int
    id2: int
    price: int
    qty: int


@dataclass(frozen=True)
class Status:
    """A status frame in place of a response: code NOT_LEADER (leader is the
    leader's replica index, or -1) or TIMEOUT (outcome unknown)."""

    code: int
    leader: int


def request(
    kind: int,
    symbol: int,
    order_id: int,
    *,
    side: int = BUY,
    tif: int = GTC,
    orig_order_id: int = 0,
    account: int = 0,
    price: int = 0,
    qty: int = 0,
    tag: int = 0,
) -> bytes:
    body = BODY.pack(kind, side, tif, 0, symbol, order_id, orig_order_id, account, 0, price, qty)
    return HEADER.pack(12 + len(body), REQUEST, 0, tag) + body


def parse_responses(buf: bytearray) -> list[tuple[int, list[Event] | Status, bytes]]:
    """Every complete response at the front of buf (consumed): (tag, events, raw event
    bytes), or (tag, Status, b"") for a status frame."""
    out: list[tuple[int, list[Event] | Status, bytes]] = []
    while len(buf) >= 4:
        (n,) = struct.unpack_from("<I", buf)
        if len(buf) < 4 + n:
            break
        _, typ, _, tag = HEADER.unpack_from(buf)
        if typ == STATUS_FRAME and n == 20:
            code, leader = struct.unpack_from("<Ii", buf, 16)
            if code not in (NOT_LEADER, TIMEOUT):
                raise ValueError(f"bad status code {code}")
            out.append((tag, Status(code, leader), b""))
            del buf[: 4 + n]
            continue
        if typ != RESPONSE or (n - 12) % EVENT.size:
            raise ValueError(f"bad response frame: type {typ}, length {n}")
        raw = bytes(buf[16 : 4 + n])
        evs = [
            Event(*(f for i, f in enumerate(EVENT.unpack_from(raw, k)) if i != 2))
            for k in range(0, len(raw), EVENT.size)
        ]
        out.append((tag, evs, raw))
        del buf[: 4 + n]
    return out


class Client:
    def __init__(self, host: str, port: int, timeout: float = 10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def send(self, frames: bytes) -> None:
        self.sock.sendall(frames)

    def read(self, n: int) -> list[tuple[int, list[Event] | Status, bytes]]:
        """The next n responses; raises ConnectionError if the server closes first."""
        got: list[tuple[int, list[Event] | Status, bytes]] = []
        while len(got) < n:
            got += parse_responses(self.buf)
            if len(got) >= n:
                break
            b = self.sock.recv(1 << 16)
            if not b:
                raise ConnectionError(f"closed after {len(got)} of {n} responses")
            self.buf += b
        assert len(got) == n, (len(got), n)
        return got

    def close(self) -> None:
        self.sock.close()
