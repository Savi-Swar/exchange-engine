"""Binary layouts matching src/exchange/types.h. Little-endian, 48 bytes each."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import ClassVar

# kind, side, tif, flags, symbol, order_id, orig_order_id, account, reserved, price, qty
MSG = struct.Struct("<BBBBIQQIIqq")
# type, aux, reserved(u16), symbol, seq, id1, id2, price, qty
EVT = struct.Struct("<BBHIQQQqq")
assert MSG.size == 48 and EVT.size == 48

NEW, CANCEL, REPLACE, STATUS = 0, 1, 2, 3
BUY, SELL = 0, 1
GTC, IOC = 0, 1

ACCEPTED, REJECTED, TRADE, CANCELLED, REPLACED, STATUS_EVENT = 0, 1, 2, 3, 4, 5
# OrderState, the aux of a Status event (DESIGN.md 14.3)
S_RESTING, S_DONE, S_FENCED = 0, 1, 2
# Ids each book remembers by default (BookConfig::id_history)
ID_HISTORY = 1 << 18

# RejectReason
R_UNKNOWN_ORDER, R_DUPLICATE, R_BAD_QTY, R_BAD_PRICE, R_OUT_OF_BAND, R_BAD_REPLACE_QTY = (
    1,
    2,
    3,
    4,
    5,
    6,
)
R_UNKNOWN_SYMBOL = 7
# CancelReason
C_USER, C_IOC, C_MARKET, C_SELF_TRADE = 0, 1, 2, 3

MIN_PRICE, MAX_PRICE = 1, 1 << 16


@dataclass(slots=True)
class Message:
    kind: int
    side: int = 0
    tif: int = 0
    symbol: int = 0
    order_id: int = 0
    orig_order_id: int = 0
    account: int = 0
    price: int = 0
    qty: int = 0

    SIZE: ClassVar[int] = MSG.size

    def pack(self) -> bytes:
        return MSG.pack(
            self.kind,
            self.side,
            self.tif,
            0,
            self.symbol,
            self.order_id,
            self.orig_order_id,
            self.account,
            0,
            self.price,
            self.qty,
        )

    @classmethod
    def unpack(cls, b: bytes) -> Message:
        k, s, t, _f, sym, oid, orig, acct, _r, px, q = MSG.unpack(b)
        return cls(k, s, t, sym, oid, orig, acct, px, q)


def iter_messages(data: bytes):
    for off in range(0, len(data), MSG.size):
        yield Message.unpack(data[off : off + MSG.size])


def pack_event(
    etype: int, aux: int, symbol: int, seq: int, id1: int, id2: int, price: int, qty: int
) -> bytes:
    return EVT.pack(etype, aux, 0, symbol, seq, id1, id2, price, qty)


def iter_events(data: bytes):
    for off in range(0, len(data), EVT.size):
        yield EVT.unpack(data[off : off + EVT.size])
