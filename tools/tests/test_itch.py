"""ITCH 5.0 converter: every message here is built by hand at the spec's offsets.

No market data is read or stored: the byte strings come from `struct.pack_into`
with the offsets of "Nasdaq BX TotalView-ITCH 5.0" section 4 typed in below, so
a wrong offset in itch.py reads the tracking number, timestamp or match number
(all filled with 0xA5.. junk here) and the assertions on ids, sides, sizes and
prices fail.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import struct
import subprocess
import sys

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from exchange_tools import itch
from exchange_tools import wire as w
from exchange_tools.refbook import RefEngine

# Total length per type (type byte included), from the spec's field tables:
# last field's offset + its length. BX 4.1-4.7; K and O from the Nasdaq spec 1.2.6, 1.8.
SPEC_LENGTHS = {
    "S": 11 + 1,
    "R": 38 + 1,
    "H": 21 + 4,
    "Y": 19 + 1,
    "L": 25 + 1,
    "V": 27 + 8,
    "W": 11 + 1,
    "K": 24 + 4,
    "J": 31 + 4,
    "h": 20 + 1,
    "A": 32 + 4,
    "F": 36 + 4,
    "E": 23 + 8,
    "C": 32 + 4,
    "X": 19 + 4,
    "D": 11 + 8,
    "U": 31 + 4,
    "P": 36 + 8,
    "Q": 39 + 1,
    "B": 11 + 8,
    "I": 49 + 1,
    "N": 19 + 1,
    "O": 44 + 4,
}
JUNK = 0xA5
TS0 = 34_200_000_000_123  # 09:30:00.000000123 in nanoseconds since midnight
REF = 0x0102030405060708  # a reference that needs all 8 bytes


class Feed:
    """Builds messages; each gets the next timestamp so first/last can be checked."""

    def __init__(self) -> None:
        self.ts = TS0

    def _msg(self, t: str, locate: int) -> bytearray:
        b = bytearray([JUNK]) * SPEC_LENGTHS[t]
        b[0:1] = t.encode()  # message type: offset 0, length 1
        struct.pack_into(">H", b, 1, locate)  # stock locate: offset 1, length 2
        struct.pack_into(">H", b, 3, 0xA5A5)  # tracking number: offset 3, length 2
        b[5:11] = self.ts.to_bytes(6, "big")  # timestamp: offset 5, length 6
        self.ts += 1_000
        return b

    def directory(self, locate: int, stock: str) -> bytes:
        b = self._msg("R", locate)
        b[11:19] = stock.ljust(8).encode()  # stock: offset 11, length 8, space padded
        return bytes(b)

    def add(
        self, locate: int, ref: int, side: str, shares: int, stock: str, price: int, mpid=None
    ) -> bytes:
        b = self._msg("F" if mpid else "A", locate)
        struct.pack_into(">Q", b, 11, ref)  # order reference number: offset 11, length 8
        b[19:20] = side.encode()  # buy/sell indicator: offset 19, length 1
        struct.pack_into(">I", b, 20, shares)  # shares: offset 20, length 4
        b[24:32] = stock.ljust(8).encode()  # stock: offset 24, length 8
        struct.pack_into(">I", b, 32, price)  # price(4): offset 32, length 4
        if mpid:
            b[36:40] = mpid.ljust(4).encode()  # attribution: offset 36, length 4
        return bytes(b)

    def executed(self, locate: int, ref: int, shares: int) -> bytes:
        b = self._msg("E", locate)
        struct.pack_into(">Q", b, 11, ref)  # order reference number: offset 11
        struct.pack_into(">I", b, 19, shares)  # executed shares: offset 19, length 4
        return bytes(b)  # match number (offset 23, length 8) stays junk

    def executed_px(self, locate: int, ref: int, shares: int, price: int, printable="Y") -> bytes:
        b = self._msg("C", locate)
        struct.pack_into(">Q", b, 11, ref)
        struct.pack_into(">I", b, 19, shares)
        b[31:32] = printable.encode()  # printable: offset 31, length 1
        struct.pack_into(">I", b, 32, price)  # execution price: offset 32, length 4
        return bytes(b)

    def cancel(self, locate: int, ref: int, shares: int) -> bytes:
        b = self._msg("X", locate)
        struct.pack_into(">Q", b, 11, ref)
        struct.pack_into(">I", b, 19, shares)  # cancelled shares: offset 19, length 4
        return bytes(b)

    def delete(self, locate: int, ref: int) -> bytes:
        b = self._msg("D", locate)
        struct.pack_into(">Q", b, 11, ref)
        return bytes(b)

    def replace(self, locate: int, orig: int, new: int, shares: int, price: int) -> bytes:
        b = self._msg("U", locate)
        struct.pack_into(">Q", b, 11, orig)  # original order reference number: offset 11
        struct.pack_into(">Q", b, 19, new)  # new order reference number: offset 19
        struct.pack_into(">I", b, 27, shares)  # shares: offset 27, length 4
        struct.pack_into(">I", b, 31, price)  # price(4): offset 31, length 4
        return bytes(b)

    def other(self, t: str, locate: int = 0) -> bytes:
        return bytes(self._msg(t, locate))


def frame(msgs: list[bytes]) -> bytes:
    """Each message preceded by its length as 2 bytes, big-endian."""
    return b"".join(struct.pack(">H", len(m)) + m for m in msgs)


def write_input(tmp_path, msgs: list[bytes], gz: bool = False, name: str = "in.itch"):
    p = tmp_path / (name + (".gz" if gz else ""))
    data = frame(msgs)
    p.write_bytes(gzip.compress(data, mtime=0) if gz else data)
    return p


def run(tmp_path, msgs: list[bytes], symbols="AAA", gz=False, **kw):
    """Convert; returns (records, stats)."""
    src = write_input(tmp_path, msgs, gz)
    out = tmp_path / "out.bin"
    if "top" not in kw:
        kw["symbols"] = symbols.split(",")
    stats = itch.convert(src, out, **kw)
    return list(w.iter_messages(out.read_bytes())), stats


def replay(records: list[w.Message], symbols: int) -> tuple[RefEngine, list[tuple]]:
    eng = RefEngine(symbols)
    for m in records:
        eng.apply(m)
    return eng, list(w.iter_events(b"".join(eng.out)))


def book(eng: RefEngine, symbol: int) -> dict:
    """{(side, price): [remaining, ...] in queue order}."""
    b = eng.books[symbol]
    return {
        (side, px): [b.orders[i].remaining for i in ids]
        for side in (w.BUY, w.SELL)
        for px, ids in b.levels[side].items()
    }


# ---------------------------------------------------------------- layouts and framing


def test_message_lengths_are_the_specs():
    assert itch.LENGTHS == SPEC_LENGTHS


def test_add_order_reads_every_field_at_its_offset(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path, [f.directory(7, "AAA"), f.add(7, REF, "B", 70_000, "AAA", 1_234_500)]
    )
    # $123.45 at the default tick of 100 (one cent) is 12,345 ticks; 70,000 shares needs
    # 3 bytes; the account comes from the whole 8-byte reference.
    assert recs == [w.Message(w.NEW, w.BUY, w.GTC, 0, 1, 0, 1 + REF % 1000, 12_345, 70_000)]
    assert stats["mapped"] == {"new": 1, "cancel": 0, "replace": 0, "ioc_taker": 0}
    assert stats["symbols"] == [
        {
            "symbol_id": 0,
            "ticker": "AAA",
            "locate": 7,
            "itch_messages": 1,
            "add_orders": 1,
            "records": 1,
        }
    ]


def test_add_order_with_mpid_and_sell_side(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [f.directory(7, "AAA"), f.add(7, REF + 1, "S", 300, "AAA", 99_900, mpid="NITE")],
    )
    assert recs == [w.Message(w.NEW, w.SELL, w.GTC, 0, 1, 0, 1 + (REF + 1) % 1000, 999, 300)]
    assert stats["itch_types"] == {"R": 1, "F": 1}
    assert stats["converted_messages"] == {"F": 1}


def test_bad_side_byte_raises_with_offset(tmp_path):
    f = Feed()
    d = f.directory(1, "AAA")
    with pytest.raises(itch.ItchError, match=rf"indicator b'Z' at offset {2 + len(d)} "):
        run(tmp_path, [d, f.add(1, 5, "Z", 10, "AAA", 10_000)])


def test_executed_is_an_ioc_from_the_opposite_side_at_the_resting_price(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, REF, "B", 70_000, "AAA", 250_000),
            f.executed(1, REF, 66_000),  # needs 3 of the 4 bytes of executed shares
            f.add(1, REF + 1, "S", 400, "AAA", 251_000),
            f.executed(1, REF + 1, 150),
        ],
    )
    # A resting BUY is hit by a SELL taker and the other way round; account 0; new ids.
    assert recs[1] == w.Message(w.NEW, w.SELL, w.IOC, 0, 2, 0, 0, 2_500, 66_000)
    assert recs[3] == w.Message(w.NEW, w.BUY, w.IOC, 0, 4, 0, 0, 2_510, 150)
    assert stats["mapped"] == {"new": 2, "cancel": 0, "replace": 0, "ioc_taker": 2}
    assert stats["live_orders_at_end"] == 2


def test_execution_larger_than_the_order_is_clamped_and_noted(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [f.directory(1, "AAA"), f.add(1, REF, "B", 500, "AAA", 250_000), f.executed(1, REF, 565)],
    )
    assert recs[1].qty == 500
    assert stats["notes"] == {"exec_exceeds_remaining": 1}
    assert stats["live_orders_at_end"] == 0


def test_executed_with_price_uses_the_resting_price_and_counts_the_flags(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, REF, "B", 500, "AAA", 250_000),
            f.executed_px(1, REF, 100, 249_900, printable="N"),  # other price, not printable
            f.executed_px(1, REF, 200, 250_000, printable="Y"),  # resting price, printable
        ],
    )
    assert recs[1:] == [
        w.Message(w.NEW, w.SELL, w.IOC, 0, 2, 0, 0, 2_500, 100),
        w.Message(w.NEW, w.SELL, w.IOC, 0, 3, 0, 0, 2_500, 200),
    ]
    assert stats["notes"] == {"exec_nonprintable": 1, "exec_price_differs": 1}
    eng, events = replay(recs, 1)
    trades = [(e[7], e[8]) for e in events if e[0] == w.TRADE]
    assert trades == [(2_500, 100), (2_500, 200)]
    assert book(eng, 0) == {(w.BUY, 2_500): [200]}


def test_partial_cancel_is_a_replace_down_with_a_new_id(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, REF, "S", 100, "AAA", 101_000),
            f.executed(1, REF, 30),
            f.cancel(1, REF, 20),
        ],
    )
    # 100 - 30 executed - 20 cancelled = 50 left; the engine's qty is a total: 50 + 30.
    assert recs[2] == w.Message(w.REPLACE, 0, 0, 0, 3, 1, 0, 1_010, 80)
    assert stats["mapped"] == {"new": 1, "cancel": 0, "replace": 1, "ioc_taker": 1}
    eng, events = replay(recs, 1)
    assert not [e for e in events if e[0] == w.REJECTED]
    assert book(eng, 0) == {(w.SELL, 1_010): [50]}
    assert list(eng.books[0].orders) == [3]


def test_id_map_follows_a_chain_of_partial_cancels_and_a_replace(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 100, "AAA", 100_000),  # id 1
            f.cancel(1, 10, 10),  # id 1 -> 2, 90 left
            f.cancel(1, 10, 10),  # id 2 -> 3, 80 left
            f.executed(1, 10, 5),  # taker id 4; 75 left, 5 executed
            f.replace(1, 10, 11, 60, 100_100),  # id 3 -> 5 under reference 11
            f.cancel(1, 11, 20),  # id 5 -> 6, 40 left
            f.delete(1, 10),  # the old reference is gone
            f.delete(1, 11),  # cancels id 6
        ],
    )
    assert [(m.kind, m.order_id, m.orig_order_id, m.price, m.qty) for m in recs] == [
        (w.NEW, 1, 0, 1_000, 100),
        (w.REPLACE, 2, 1, 1_000, 90),
        (w.REPLACE, 3, 2, 1_000, 80),
        (w.NEW, 4, 0, 1_000, 5),
        (w.REPLACE, 5, 3, 1_001, 65),  # 60 new shares + 5 already executed
        (w.REPLACE, 6, 5, 1_001, 45),  # 40 left + 5 executed
        (w.CANCEL, 6, 0, 0, 0),
    ]
    assert stats["skipped"] == {"unknown_ref": {"D": 1}}
    assert stats["live_orders_at_end"] == 0
    eng, events = replay(recs, 1)
    assert not [e for e in events if e[0] == w.REJECTED]
    assert [e[8] for e in events if e[0] == w.CANCELLED and e[1] == w.C_USER] == [40]
    assert book(eng, 0) == {}


def test_partial_cancel_of_everything_left_is_a_cancel_and_drops_the_order(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 100, "AAA", 100_000),
            f.cancel(1, 10, 100),
            f.delete(1, 10),
        ],
    )
    assert [(m.kind, m.order_id) for m in recs] == [(w.NEW, 1), (w.CANCEL, 1)]
    assert stats["notes"] == {"cancel_to_zero": 1}
    assert stats["skipped"] == {"unknown_ref": {"D": 1}}
    assert stats["live_orders_at_end"] == 0


def test_delete_is_a_cancel_and_drops_the_order(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, REF, "S", 100, "AAA", 100_000),
            f.delete(1, REF),
            f.delete(1, REF),
        ],
    )
    assert recs[1] == w.Message(w.CANCEL, symbol=0, order_id=1)
    assert len(recs) == 2
    assert stats["skipped"] == {"unknown_ref": {"D": 1}}
    assert stats["peak_live_orders"] == 1 and stats["live_orders_at_end"] == 0


def test_replace_carries_the_new_id_price_and_size(tmp_path):
    f = Feed()
    new_ref = REF + 0x1000_0000_0000
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, REF, "S", 100, "AAA", 101_000),
            f.replace(1, REF, new_ref, 70_001, 1_234_500),
            f.executed(1, new_ref, 1),  # the new reference is the live one
            f.executed(1, REF, 1),  # the old one is not
        ],
    )
    assert recs[1] == w.Message(w.REPLACE, 0, 0, 0, 2, 1, 0, 12_345, 70_001)
    assert recs[2] == w.Message(w.NEW, w.BUY, w.IOC, 0, 3, 0, 0, 12_345, 1)
    assert len(recs) == 3
    assert stats["skipped"] == {"unknown_ref": {"E": 1}}


def test_replace_to_a_smaller_size_at_the_same_price_goes_to_the_back(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 100, "AAA", 100_000),  # id 1
            f.add(1, 11, "B", 50, "AAA", 100_000),  # id 2, behind it
            f.replace(1, 10, 12, 40, 100_000),  # same price, fewer shares
            f.executed(1, 11, 50),  # Nasdaq: 11 is now first in the queue
        ],
    )
    assert [(m.kind, m.order_id, m.price, m.qty) for m in recs[2:4]] == [
        (w.CANCEL, 1, 0, 0),
        (w.NEW, 3, 1_000, 40),
    ]
    assert recs[3].side == w.BUY and recs[3].account == 1 + 12 % 1000
    assert stats["notes"] == {"replace_as_cancel_new": 1}
    eng, events = replay(recs, 1)
    assert [(e[5], e[8]) for e in events if e[0] == w.TRADE] == [(2, 50)]  # maker is id 2
    assert book(eng, 0) == {(w.BUY, 1_000): [40]}


def test_replace_to_a_larger_size_at_the_same_price_is_one_replace(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 100, "AAA", 100_000),
            f.add(1, 11, "B", 50, "AAA", 100_000),
            f.replace(1, 10, 12, 100, 100_000),  # same size: the engine re-queues it
            f.replace(1, 11, 13, 60, 100_000),  # larger
        ],
    )
    assert [(m.kind, m.order_id, m.orig_order_id, m.qty) for m in recs[2:]] == [
        (w.REPLACE, 3, 1, 100),
        (w.REPLACE, 4, 2, 60),
    ]
    assert stats["notes"] == {}
    eng, _ = replay(recs, 1)
    assert [eng.books[0].orders[i].id for i in eng.books[0].levels[w.BUY][1_000]] == [3, 4]


def test_full_execution_drops_the_order_state(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 100, "AAA", 100_000),
            f.executed(1, 10, 40),
            f.executed_px(1, 10, 60, 100_000),
            f.delete(1, 10),
            f.executed(1, 10, 1),
            f.cancel(1, 10, 1),
        ],
    )
    assert [m.qty for m in recs] == [100, 40, 60]
    assert stats["live_orders_at_end"] == 0
    assert stats["skipped"] == {"unknown_ref": {"E": 1, "X": 1, "D": 1}}


def test_unknown_references_are_counted_per_type_and_write_nothing(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.executed(1, 90, 10),
            f.executed_px(1, 91, 10, 100_000),
            f.cancel(1, 92, 10),
            f.delete(1, 93),
            f.replace(1, 94, 95, 10, 100_000),
            f.delete(1, 95),  # the replace was skipped, so its new reference is unknown too
        ],
    )
    assert recs == []
    assert stats["skipped"] == {"unknown_ref": {"E": 1, "C": 1, "X": 1, "D": 2, "U": 1}}
    assert stats["converted_messages"] == {}
    assert stats["symbols"][0]["itch_messages"] == 6


def test_zero_share_and_duplicate_messages_are_counted(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "B", 0, "AAA", 100_000),
            f.add(1, 11, "B", 5, "AAA", 100_000),
            f.add(1, 11, "S", 7, "AAA", 100_100),
            f.executed(1, 11, 0),
            f.cancel(1, 11, 0),
            f.add(1, 12, "B", 5, "AAA", 100_000),
            f.replace(1, 11, 12, 5, 100_000),
        ],
    )
    assert [(m.order_id, m.qty) for m in recs] == [(1, 5), (2, 5)]
    assert stats["skipped"] == {
        "duplicate_ref": {"A": 1, "U": 1},
        "zero_shares": {"A": 1, "E": 1, "X": 1},
    }


# ---------------------------------------------------------------- prices


def test_prices_outside_the_engine_range_or_off_tick_are_skipped_not_clamped(tmp_path):
    f = Feed()
    top = w.MAX_PRICE * 100
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "S", 5, "AAA", top),  # the highest price the engine takes
            f.add(1, 11, "S", 5, "AAA", top + 100),  # one tick above
            f.add(1, 12, "B", 5, "AAA", 0),  # tick 0 would be a market order
            f.add(1, 13, "B", 5, "AAA", 100_050),  # half a cent
            f.executed(1, 11, 2),
            f.cancel(1, 11, 1),
            f.delete(1, 11),
            f.executed(1, 13, 5),  # fully executed: dropped
            f.delete(1, 13),
        ],
    )
    assert [(m.kind, m.price) for m in recs] == [(w.NEW, w.MAX_PRICE)]
    assert stats["skipped"] == {
        "order_not_represented": {"E": 2, "X": 1, "D": 1},
        "price_off_tick": {"A": 1},
        "price_out_of_range": {"A": 2},
        "unknown_ref": {"D": 1},
    }
    assert stats["live_orders_at_end"] == 2  # references 10 and 12


def test_tick_option_scales_the_price(tmp_path):
    f = Feed()
    msgs = [f.directory(1, "AAA"), f.add(1, 10, "B", 5, "AAA", 12_345)]
    recs, stats = run(tmp_path, msgs, tick=1)
    assert recs[0].price == 12_345 and stats["tick"] == 1
    recs, stats = run(tmp_path, msgs, tick=5)
    assert recs[0].price == 2_469
    recs, stats = run(tmp_path, msgs)
    assert recs == [] and stats["skipped"] == {"price_off_tick": {"A": 1}}


def test_replace_into_and_out_of_the_price_range(tmp_path):
    f = Feed()
    far = (w.MAX_PRICE + 5) * 100
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.add(1, 10, "S", 9, "AAA", far),  # not represented
            f.replace(1, 10, 11, 8, far + 100),  # still not
            f.replace(1, 11, 12, 7, 500_000),  # comes into range: a New
            f.replace(1, 12, 13, 6, far),  # leaves again: a Cancel
            f.delete(1, 13),
        ],
    )
    assert recs == [
        w.Message(w.NEW, w.SELL, w.GTC, 0, 1, 0, 1 + 12 % 1000, 5_000, 7),
        w.Message(w.CANCEL, symbol=0, order_id=1),
    ]
    assert stats["notes"] == {"replace_as_cancel": 1, "replace_as_new": 1}
    assert stats["skipped"] == {
        "order_not_represented": {"D": 1},
        "price_out_of_range": {"A": 1, "U": 1},
    }


# ---------------------------------------------------------------- symbols


def three_stocks(f: Feed) -> list[bytes]:
    return [
        f.directory(1, "AAA"),
        f.directory(2, "BBB"),
        f.directory(3, "CCC"),
        f.add(1, 10, "B", 1, "AAA", 100_000),
        f.add(2, 20, "B", 2, "BBB", 100_000),
        f.add(2, 21, "B", 2, "BBB", 100_000),
        f.add(2, 22, "S", 2, "BBB", 100_100, mpid="XXXX"),
        f.add(3, 30, "S", 3, "CCC", 100_000),
        f.add(3, 31, "S", 3, "CCC", 100_000),
        f.delete(2, 20),
        f.executed(3, 30, 3),
        f.cancel(2, 21, 1),
        f.replace(2, 22, 23, 2, 100_200),
        f.executed_px(2, 23, 1, 100_200),
    ]


def test_symbols_filter_and_their_order(tmp_path):
    recs, stats = run(tmp_path, three_stocks(Feed()), symbols="CCC,AAA")
    assert [(m.symbol, m.kind, m.qty) for m in recs] == [
        (1, w.NEW, 1),  # AAA is symbol 1
        (0, w.NEW, 3),  # CCC is symbol 0
        (0, w.NEW, 3),
        (0, w.NEW, 3),  # the taker for CCC's execution
    ]
    assert stats["skipped"] == {"other_symbol": {"A": 2, "F": 1, "C": 1, "X": 1, "D": 1, "U": 1}}
    assert [(s["ticker"], s["symbol_id"], s["locate"], s["records"]) for s in stats["symbols"]] == [
        ("CCC", 0, 3, 3),
        ("AAA", 1, 1, 1),
    ]
    assert stats["selection"] == {"symbols": ["CCC", "AAA"]}


def test_a_stock_without_a_directory_message_is_known_by_its_add(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [f.add(4, 10, "B", 1, "ZZZ", 100_000), f.add(5, 11, "B", 2, "AAA", 100_000)],
        symbols="AAA",
    )
    assert [(m.symbol, m.qty) for m in recs] == [(0, 2)]
    assert stats["notes"] == {"add_without_directory": 2}
    assert stats["symbols"][0]["locate"] == 5


def test_a_ticker_that_is_not_in_the_file_is_an_error(tmp_path):
    f = Feed()
    with pytest.raises(itch.ItchError, match="not in the file.*: NOPE"):
        run(tmp_path, [f.directory(1, "AAA")], symbols="AAA,NOPE")
    assert not (tmp_path / "out.bin").exists() and not (tmp_path / "out.bin.tmp").exists()


def test_two_tickers_on_one_locate_is_an_error(tmp_path):
    f = Feed()
    with pytest.raises(itch.ItchError, match="stock locate 1 is 'AAA' and 'BBB'"):
        run(tmp_path, [f.directory(1, "AAA"), f.directory(1, "BBB")])


def test_top_n_takes_the_tickers_with_the_most_adds(tmp_path):
    msgs = three_stocks(Feed())
    recs, stats = run(tmp_path, msgs, top=2)
    # BBB has 3 adds (A, A, F), CCC 2, AAA 1.
    assert [(s["ticker"], s["add_orders"]) for s in stats["symbols"]] == [("BBB", 3), ("CCC", 2)]
    assert stats["input"]["passes"] == 2 and stats["selection"] == {"top": 2}
    assert {m.symbol for m in recs} == {0, 1}
    assert stats["skipped"]["other_symbol"] == {"A": 1}
    same, _ = run(tmp_path, msgs, symbols="BBB,CCC")
    assert recs == same


def test_top_n_breaks_ties_by_ticker_and_refuses_too_many(tmp_path):
    f = Feed()
    msgs = [
        f.add(1, 1, "B", 1, "DDD", 100_000),
        f.add(2, 2, "B", 1, "BBB", 100_000),
        f.add(3, 3, "B", 1, "CCC", 100_000),
    ]
    _, stats = run(tmp_path, msgs, top=2)
    assert [s["ticker"] for s in stats["symbols"]] == ["BBB", "CCC"]
    with pytest.raises(itch.ItchError, match="--top 4: the file has add orders for 3"):
        run(tmp_path, msgs, top=4)


def test_count_file_saves_the_counting_pass_and_is_tied_to_the_input(tmp_path):
    msgs = three_stocks(Feed())
    counts = tmp_path / "counts.json"
    _, first = run(tmp_path, msgs, top=1, counts_path=counts)
    saved = json.loads(counts.read_text())
    assert saved["add_orders"] == {"BBB": 3, "CCC": 2, "AAA": 1}
    assert saved["input"]["md5"] == first["input"]["md5"]
    assert first["input"]["passes"] == 2
    _, second = run(tmp_path, msgs, top=1, counts_path=counts)
    assert second["input"]["passes"] == 1
    assert second["symbols"] == first["symbols"]
    # Same size, other bytes: caught by the md5 at the end of the pass.
    changed = [*msgs[:-1], Feed().executed_px(2, 23, 2, 100_200)]
    with pytest.raises(itch.Md5Mismatch, match="counted on"):
        run(tmp_path, changed, top=1, counts_path=counts)
    assert not (tmp_path / "out.bin.tmp").exists()
    # Another size: refused before reading.
    with pytest.raises(itch.ItchError, match="was not written for"):
        run(tmp_path, msgs[:-1], top=1, counts_path=counts)


# ---------------------------------------------------------------- other types, framing, input


def all_other_types(f: Feed) -> list[bytes]:
    return [f.other(t, 1) for t in "SHYLVWKJhPQBINO"]


def test_other_types_are_recognised_by_length_and_skipped_with_counts(tmp_path):
    f = Feed()
    msgs = [f.directory(1, "AAA"), *all_other_types(f), f.add(1, 10, "B", 1, "AAA", 100_000)]
    msgs += all_other_types(f)[:3]
    recs, stats = run(tmp_path, msgs)
    assert len(recs) == 1  # a P (hidden trade) of a chosen stock writes nothing
    assert stats["messages"] == len(msgs)
    assert stats["skipped_types"] == dict.fromkeys("SHYLVWKJhPQBINO", 1) | dict.fromkeys("SHY", 2)
    assert stats["itch_types"] == stats["skipped_types"] | {"R": 1, "A": 1}


def test_messages_split_across_chunks_convert_the_same(tmp_path, monkeypatch):
    msgs = three_stocks(Feed()) + all_other_types(Feed())
    whole, whole_stats = run(tmp_path, msgs, symbols="BBB,CCC,AAA")
    for gz in (False, True):
        monkeypatch.setattr(itch, "RAW_CHUNK", 7)
        monkeypatch.setattr(itch, "OUT_CHUNK", 5)
        recs, stats = run(tmp_path, msgs, symbols="BBB,CCC,AAA", gz=gz)
        assert recs == whole
        for key in (
            "itch_types",
            "skipped",
            "mapped",
            "symbols",
            "first_timestamp_ns",
            "last_timestamp_ns",
        ):
            assert stats[key] == whole_stats[key]
        assert stats["input"]["uncompressed_bytes"] == len(frame(msgs))


def test_gzip_and_plain_input_give_the_same_records_and_their_own_md5(tmp_path):
    msgs = three_stocks(Feed())
    plain, plain_stats = run(tmp_path, msgs, symbols="BBB")
    gz, gz_stats = run(tmp_path, msgs, symbols="BBB", gz=True)
    assert plain == gz and len(plain) == 7
    for stats, name in ((plain_stats, "in.itch"), (gz_stats, "in.itch.gz")):
        data = (tmp_path / name).read_bytes()
        assert stats["input"] == {
            "name": name,
            "bytes": len(data),
            "md5": hashlib.md5(data).hexdigest(),
            "sha256": hashlib.sha256(data).hexdigest(),
            "gzip": name.endswith(".gz"),
            "uncompressed_bytes": len(frame(msgs)),
            "partial": False,
            "md5_verified": False,
            "sha256_verified": False,
            "passes": 1,
        }


def test_gzip_file_of_several_members(tmp_path):
    msgs = three_stocks(Feed())
    data = frame(msgs)
    p = tmp_path / "multi.gz"
    p.write_bytes(gzip.compress(data[:100], mtime=0) + gzip.compress(data[100:], mtime=0))
    stats = itch.convert(p, tmp_path / "o.bin", symbols=["BBB"])
    assert stats["records"] == 7 and stats["messages"] == len(msgs)


def test_unknown_type_byte_raises_with_its_offset(tmp_path):
    f = Feed()
    good = [f.directory(1, "AAA"), f.add(1, 10, "B", 1, "AAA", 100_000)]
    bad = b"z" + bytes(18)
    offset = len(frame(good))
    with pytest.raises(
        itch.ItchError, match=rf"unknown ITCH message type b'z' .* at offset {offset} "
    ):
        run(tmp_path, [*good, bad, f.delete(1, 10)])
    assert not (tmp_path / "out.bin").exists() and not (tmp_path / "out.bin.tmp").exists()
    with pytest.raises(itch.ItchError, match=rf"at offset {offset} "):
        run(tmp_path, [*good, bad], top=1)  # the counting pass checks too


def test_wrong_length_for_a_known_type_raises_with_its_offset(tmp_path):
    f = Feed()
    good = [f.directory(1, "AAA")]
    long_delete = f.delete(1, 10) + b"\x00"
    with pytest.raises(
        itch.ItchError,
        match=rf"type 'D' with length 20, expected 19, at offset {len(frame(good))} ",
    ):
        run(tmp_path, [*good, long_delete])
    # shorter than the spec, through --symbols (no counting pass to catch it first)
    short_delete = f.delete(1, 10)[:-1]
    with pytest.raises(
        itch.ItchError,
        match=rf"type 'D' with length 18, expected 19, at offset {len(frame(good))} ",
    ):
        run(tmp_path, [*good, short_delete, f.directory(2, "BBB")], symbols="AAA")


def test_file_without_length_framing_fails_at_offset_zero(tmp_path):
    f = Feed()
    p = tmp_path / "raw.itch"
    p.write_bytes(f.other("S") + f.directory(1, "AAA"))  # messages with no length before them
    with pytest.raises(itch.ItchError, match="at offset 0 .*not framed with a 2-byte"):
        itch.convert(p, tmp_path / "o.bin", symbols=["AAA"])


@pytest.mark.parametrize("cut", [1, 3, 20])
def test_truncated_final_message_raises(tmp_path, cut):
    f = Feed()
    msgs = [f.directory(1, "AAA"), f.add(1, 10, "B", 1, "AAA", 100_000), f.delete(1, 10)]
    data = frame(msgs)
    p = tmp_path / "cut.itch"
    p.write_bytes(data[:-cut])
    start = len(frame(msgs[:2]))
    left = len(msgs[2]) + 2 - cut
    with pytest.raises(
        itch.ItchError, match=rf"ends inside a message: {left} byte\(s\) left at offset {start} "
    ):
        itch.convert(p, tmp_path / "o.bin", symbols=["AAA"])
    assert not (tmp_path / "o.bin").exists() and not (tmp_path / "o.bin.tmp").exists()


def test_truncated_gzip_raises(tmp_path):
    msgs = three_stocks(Feed())
    p = tmp_path / "cut.gz"
    p.write_bytes(gzip.compress(frame(msgs), mtime=0)[:-9])
    with pytest.raises(itch.ItchError, match="gzip stream ends early"):
        itch.convert(p, tmp_path / "o.bin", symbols=["AAA"])


# ---------------------------------------------------------------- md5, stats, CLI


def test_md5_match_as_hex_and_as_md5sum_file(tmp_path):
    msgs = three_stocks(Feed())
    src = write_input(tmp_path, msgs, gz=True)
    digest = hashlib.md5(src.read_bytes()).hexdigest()
    _, stats = run(tmp_path, msgs, gz=True, verify_md5=digest.upper())
    assert stats["input"]["md5_verified"] is True and stats["input"]["md5"] == digest
    sumfile = tmp_path / "in.itch.gz.md5sum"
    sumfile.write_text(f"{digest}  in.itch.gz\n")
    _, stats = run(tmp_path, msgs, gz=True, verify_md5=str(sumfile))
    assert stats["input"]["md5_verified"] is True


@pytest.mark.parametrize("mode", ["symbols", "top"])
def test_md5_mismatch_fails_and_leaves_no_output(tmp_path, mode):
    msgs = three_stocks(Feed())
    wrong = "0" * 32
    kw = {"top": 1} if mode == "top" else {}
    with pytest.raises(itch.Md5Mismatch, match=f"md5 mismatch: .* the expected md5 is {wrong}"):
        run(tmp_path, msgs, verify_md5=wrong, stats_path=tmp_path / "s.json", **kw)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["in.itch"]


def test_verify_md5_argument_must_be_an_md5_or_a_file_with_one(tmp_path):
    with pytest.raises(itch.ItchError, match="not 32 hex digits and not a readable file"):
        itch.expected_md5("abc")
    f = tmp_path / "x.md5sum"
    f.write_text("hello " + "a" * 33 + "\n")  # 33 hex digits is not an md5
    with pytest.raises(itch.ItchError, match="holds no word of 32 hex digits"):
        itch.expected_md5(str(f))
    digest = "0123456789abcdef0123456789ABCDEF"
    for text in (f"{digest}  day.gz\n", f"MD5 (day.gz) = {digest}\n", f"{digest}"):
        f.write_text(text)
        assert itch.expected_md5(str(f)) == digest.lower()


def test_sha256_match_and_mismatch(tmp_path):
    msgs = three_stocks(Feed())
    src = write_input(tmp_path, msgs, gz=True)
    digest = hashlib.sha256(src.read_bytes()).hexdigest()
    _, stats = run(tmp_path, msgs, gz=True, verify_sha256=digest)
    assert stats["input"]["sha256"] == digest
    assert stats["input"]["sha256_verified"] is True and stats["input"]["md5_verified"] is False
    sumfile = tmp_path / "day.sha256"
    sumfile.write_text(f"{digest.upper()}  in.itch.gz\n")
    _, stats = run(tmp_path, msgs, gz=True, verify_sha256=str(sumfile))
    assert stats["input"]["sha256_verified"] is True
    (tmp_path / "out.bin").unlink()
    sumfile.unlink()
    wrong = "1" * 64
    for kw in ({}, {"top": 1}):
        with pytest.raises(
            itch.Sha256Mismatch, match=f"sha256 mismatch: .* the expected sha256 is {wrong}"
        ):
            run(tmp_path, msgs, gz=True, verify_sha256=wrong, **kw)
        assert sorted(p.name for p in tmp_path.iterdir()) == ["in.itch.gz"]
    with pytest.raises(itch.ItchError, match="not 64 hex digits"):
        run(tmp_path, msgs, gz=True, verify_sha256="0" * 32)


@pytest.mark.parametrize("gz", [False, True])
def test_max_messages_converts_a_prefix_and_says_so(tmp_path, monkeypatch, gz):
    msgs = three_stocks(Feed())
    n = 9  # 3 directory messages, 6 adds: stops before the delete
    whole_prefix, prefix_stats = run(tmp_path, msgs[:n], symbols="BBB,CCC")
    for chunk in (1 << 20, 7):
        monkeypatch.setattr(itch, "RAW_CHUNK", chunk)
        monkeypatch.setattr(itch, "OUT_CHUNK", chunk)
        # No hash of a prefix is checked, so wrong ones do not stop the run.
        recs, stats = run(
            tmp_path,
            msgs,
            symbols="BBB,CCC",
            gz=gz,
            max_messages=n,
            verify_md5="0" * 32,
            verify_sha256="0" * 64,
        )
        assert recs == whole_prefix and len(recs) == 5
        assert stats["messages"] == n and stats["itch_types"] == {"R": 3, "A": 5, "F": 1}
        size = (tmp_path / ("in.itch.gz" if gz else "in.itch")).stat().st_size
        assert stats["input"] == {
            "name": "in.itch.gz" if gz else "in.itch",
            "bytes": size,
            "md5": None,
            "sha256": None,
            "gzip": gz,
            "uncompressed_bytes": len(frame(msgs[:n])),
            "partial": True,
            "max_messages": n,
            "md5_verified": False,
            "sha256_verified": False,
            "passes": 1,
        }
        assert stats["last_timestamp_ns"] == prefix_stats["last_timestamp_ns"]


def test_max_messages_beyond_the_file_is_a_whole_run(tmp_path):
    msgs = three_stocks(Feed())
    recs, stats = run(tmp_path, msgs, symbols="BBB", max_messages=len(msgs) + 1)
    assert len(recs) == 7 and stats["input"]["partial"] is False
    assert stats["input"]["md5"] is not None and stats["input"]["max_messages"] == len(msgs) + 1
    with pytest.raises(itch.Md5Mismatch):
        run(tmp_path, msgs, symbols="BBB", max_messages=len(msgs) + 1, verify_md5="0" * 32)
    with pytest.raises(itch.ItchError, match="--max-messages must be at least 1"):
        run(tmp_path, msgs, symbols="BBB", max_messages=0)


def test_max_messages_still_checks_the_frames_it_reads(tmp_path):
    f = Feed()
    good = [f.directory(1, "AAA"), f.add(1, 10, "B", 1, "AAA", 100_000)]
    msgs = [*good, b"z" + bytes(18), f.delete(1, 10)]
    recs, stats = run(tmp_path, msgs, max_messages=2)
    assert len(recs) == 1 and stats["input"]["partial"] is True
    with pytest.raises(
        itch.ItchError, match=f"unknown ITCH message type b'z' .* at offset {len(frame(good))} "
    ):
        run(tmp_path, msgs, max_messages=3)


def test_top_with_max_messages_counts_the_same_prefix(tmp_path):
    msgs = three_stocks(Feed())
    # In the first 5 messages only AAA and BBB have an add (one each): the tie goes to AAA.
    recs, stats = run(tmp_path, msgs, top=1, max_messages=5)
    assert [s["ticker"] for s in stats["symbols"]] == ["AAA"]
    assert stats["input"]["passes"] == 2 and stats["input"]["partial"] is True
    assert stats["messages"] == 5 and len(recs) == 1
    with pytest.raises(itch.ItchError, match="--counts with --out is for whole files"):
        run(tmp_path, msgs, top=1, max_messages=5, counts_path=tmp_path / "c.json")


def test_count_only_reports_directory_and_timestamps_and_marks_a_prefix(tmp_path):
    f = Feed()
    msgs = [f.other("S"), *three_stocks(f)]
    src = write_input(tmp_path, msgs, gz=True)
    whole = itch.count_adds(src)
    assert whole["directory_entries"] == 3 and whole["messages"] == len(msgs)
    assert whole["first_timestamp_ns"] == TS0
    assert whole["last_timestamp_ns"] == TS0 + 1_000 * (len(msgs) - 1)
    assert whole["input"]["partial"] is False
    assert whole["input"]["sha256"] == hashlib.sha256(src.read_bytes()).hexdigest()
    part = itch.count_adds(src, max_messages=3)
    assert part["itch_types"] == {"S": 1, "R": 2} and part["directory_entries"] == 2
    assert part["add_orders"] == {} and part["last_timestamp_ns"] == TS0 + 2_000
    assert part["input"]["partial"] is True and part["input"]["sha256"] is None
    # A count of a prefix cannot stand in for the whole file's count.
    counts = tmp_path / "c.json"
    assert itch.main([str(src), "--counts", str(counts), "--max-messages", "6"]) == 0
    assert json.loads(counts.read_text())["input"]["partial"] is True
    with pytest.raises(itch.ItchError, match="was not written for the whole of"):
        itch.convert(src, tmp_path / "o.bin", top=1, counts_path=counts)


def test_out_dev_null_keeps_no_records(tmp_path, capsys):
    msgs = three_stocks(Feed())
    src = write_input(tmp_path, msgs)
    stats = itch.convert(src, "/dev/null", symbols=["BBB"])
    assert stats["records"] == 7 and stats["input"]["partial"] is False
    assert sorted(p.name for p in tmp_path.iterdir()) == ["in.itch"]
    capsys.readouterr()
    rc = itch.main([str(src), "--out", "/dev/null", "--symbols", "BBB", "--max-messages", "9"])
    captured = capsys.readouterr()
    assert rc == 0 and "PARTIAL" in captured.err
    printed = json.loads(captured.out)  # the stats, on stdout
    assert printed["records"] == 3 and printed["input"]["max_messages"] == 9
    assert sorted(p.name for p in tmp_path.iterdir()) == ["in.itch"]
    with pytest.raises(itch.Md5Mismatch):
        itch.convert(src, "/dev/null", symbols=["BBB"], verify_md5="0" * 32)


def test_timestamps_are_the_first_and_last_messages(tmp_path):
    f = Feed()
    msgs = [f.other("S"), *three_stocks(f), f.other("S")]
    _, stats = run(tmp_path, msgs)
    assert stats["first_timestamp_ns"] == TS0
    assert stats["last_timestamp_ns"] == TS0 + 1_000 * (len(msgs) - 1)


STAT_KEYS = {
    "converter",
    "converter_version",
    "tick",
    "messages",
    "itch_types",
    "skipped_types",
    "converted_messages",
    "skipped",
    "notes",
    "records",
    "mapped",
    "symbols",
    "directory_entries",
    "first_timestamp_ns",
    "last_timestamp_ns",
    "peak_live_orders",
    "live_orders_at_end",
    "engine_ids_used",
    "input",
    "selection",
}


def test_stats_hold_aggregates_only_and_every_order_message_is_accounted_for(tmp_path):
    f = Feed()
    msgs = [*three_stocks(f), f.executed(1, 777_000_777, 1), *all_other_types(f)]
    stats_path = tmp_path / "stats.json"
    recs, stats = run(tmp_path, msgs, symbols="BBB,AAA", stats_path=stats_path)
    on_disk = json.loads(stats_path.read_text())
    assert on_disk == stats and set(stats) == STAT_KEYS
    assert stats["converter_version"] == itch.CONVERTER_VERSION
    # Each order message is converted or skipped for exactly one reason.
    order_messages = sum(stats["itch_types"].get(t, 0) for t in itch.ORDER_TYPES)
    skipped = sum(n for by_type in stats["skipped"].values() for n in by_type.values())
    assert order_messages == sum(stats["converted_messages"].values()) + skipped
    assert stats["records"] == len(recs) == sum(stats["mapped"].values())
    assert stats["records"] == sum(s["records"] for s in stats["symbols"])
    # Nothing per order: no reference number, and no number that is not a count we expect.
    text = stats_path.read_text()
    assert "777000777" not in text and str(REF) not in text
    assert stats["peak_live_orders"] == 4 and stats["engine_ids_used"] == 7


def test_engine_ids_are_small_increasing_and_never_zero(tmp_path):
    recs, stats = run(tmp_path, three_stocks(Feed()), symbols="AAA,BBB,CCC")
    new_ids = [m.order_id for m in recs if m.kind != w.CANCEL]
    assert new_ids == list(range(1, len(new_ids) + 1))
    assert stats["engine_ids_used"] == len(new_ids)
    assert all(m.orig_order_id in new_ids for m in recs if m.kind == w.REPLACE)


def test_cli_writes_bin_and_stats_and_fails_clearly_on_a_wrong_md5(tmp_path, capsys):
    msgs = three_stocks(Feed())
    src = write_input(tmp_path, msgs, gz=True)
    out = tmp_path / "day.bin"
    assert itch.main([str(src), "--out", str(out), "--symbols", "BBB, CCC"]) == 0
    assert len(out.read_bytes()) == 10 * w.Message.SIZE
    stats = json.loads((tmp_path / "day.bin.stats.json").read_text())
    assert stats["records"] == 10 and [s["ticker"] for s in stats["symbols"]] == ["BBB", "CCC"]
    assert "wrote 10 records" in capsys.readouterr().err

    out2 = tmp_path / "bad.bin"
    rc = itch.main([str(src), "--out", str(out2), "--top", "2", "--verify-md5", "f" * 32])
    assert rc == 1
    assert "itch: error: md5 mismatch" in capsys.readouterr().err
    assert not out2.exists() and not (tmp_path / "bad.bin.stats.json").exists()

    counts = tmp_path / "c.json"
    assert itch.main([str(src), "--counts", str(counts)]) == 0
    assert json.loads(counts.read_text())["add_orders"] == {"BBB": 3, "CCC": 2, "AAA": 1}
    assert itch.main([str(src), "--out", str(out2), "--top", "2", "--counts", str(counts)]) == 0
    assert out2.read_bytes() == out.read_bytes()


# ---------------------------------------------------------------- the output replays


def test_converted_records_replay_to_the_trades_and_book_the_messages_imply(tmp_path):
    f = Feed()
    recs, stats = run(
        tmp_path,
        [
            f.directory(1, "AAA"),
            f.directory(2, "BBB"),
            f.add(1, 100, "B", 300, "AAA", 100_000),  # id 1: AAA bid 10.00 x 300
            f.add(1, 101, "B", 200, "AAA", 100_000),  # id 2: behind it
            f.add(1, 102, "S", 150, "AAA", 100_200),  # id 3: AAA ask 10.02 x 150
            f.add(2, 200, "S", 80, "BBB", 500_000, mpid="ABCD"),  # id 4: BBB ask 50.00 x 80
            f.executed(1, 100, 120),  # taker 5 sells 120 into id 1
            f.cancel(1, 100, 80),  # id 1 -> 6, 100 left, still first
            f.executed(1, 100, 100),  # taker 7 sells 100: id 6 done, id 2 untouched
            f.replace(1, 102, 103, 150, 100_100),  # id 3 -> 8: ask moves to 10.01
            f.executed_px(1, 103, 50, 100_100),  # taker 9 buys 50 at 10.01
            f.executed(2, 200, 80),  # taker 10 buys all 80 BBB
            f.add(2, 201, "B", 10, "BBB", 499_900),  # id 11
            f.delete(2, 201),
            f.other("P", 1),  # hidden trade: nothing
        ],
        symbols="AAA,BBB",
    )
    assert stats["mapped"] == {"new": 5, "cancel": 1, "replace": 2, "ioc_taker": 4}
    eng, events = replay(recs, 2)
    assert not [e for e in events if e[0] == w.REJECTED]
    # (symbol, maker id, taker id, price, qty, aggressor side)
    trades = [(e[3], e[5], e[6], e[7], e[8], e[1]) for e in events if e[0] == w.TRADE]
    assert trades == [
        (0, 1, 5, 1_000, 120, w.SELL),
        (0, 6, 7, 1_000, 100, w.SELL),
        (0, 8, 9, 1_001, 50, w.BUY),
        (1, 4, 10, 5_000, 80, w.BUY),
    ]
    assert not [e for e in events if e[0] == w.CANCELLED and e[1] != w.C_USER]
    assert book(eng, 0) == {(w.BUY, 1_000): [200], (w.SELL, 1_001): [100]}
    assert book(eng, 1) == {}
    assert stats["live_orders_at_end"] == 2 == len(eng.books[0].orders)


def test_agreement_classifies_each_taker_against_the_maker_its_execution_named(tmp_path):
    f = Feed()
    msgs = [
        f.directory(1, "AAA"),
        f.directory(2, "BBB"),
        # AAA: the engine's queue and Nasdaq's part ways.
        f.add(1, 10, "B", 10, "AAA", 100_000),  # id 1, first at 10.00
        f.add(1, 11, "B", 10, "AAA", 100_000),  # id 2, behind it
        f.executed(1, 11, 10),  # taker 3 should fill id 2; the engine fills id 1: other_only
        f.cancel(1, 10, 10),  # Cancel id 1: already filled in the engine, rejected
        f.add(1, 12, "S", 5, "AAA", 100_000),  # id 4: no bid left at Nasdaq, crosses id 2 here
        f.executed(1, 12, 5),  # taker 5 should fill id 4, already gone: unfilled
        # BBB: one taker exact, one split across two orders.
        f.add(2, 20, "B", 10, "BBB", 500_000),  # id 6
        f.add(2, 21, "B", 10, "BBB", 500_000),  # id 7
        f.executed(2, 20, 4),  # taker 8 fills 4 of id 6: exact
        f.executed(2, 21, 10),  # taker 9: 6 from id 6, 4 from id 7: split_or_partial
    ]
    src = write_input(tmp_path, msgs)
    out, takers = tmp_path / "day.bin", tmp_path / "day.takers"
    itch.convert(src, out, symbols=["AAA", "BBB"], takers_path=takers)
    assert list(itch.TAKER.iter_unpack(takers.read_bytes())) == [
        (3, 2, 10),
        (5, 4, 5),
        (8, 6, 4),
        (9, 7, 10),
    ]
    eng, events = replay(list(w.iter_messages(out.read_bytes())), 2)
    ev = tmp_path / "events.bin"
    ev.write_bytes(b"".join(eng.out))
    assert itch.agreement(takers, ev) == {
        "takers": 4,
        "kinds": {"exact": 1, "other_only": 1, "split_or_partial": 1, "unfilled": 1},
        "disagreed": 3,
        "trades": 5,
        "trades_without_an_ioc_taker": 1,  # id 4 crossing id 2
        "shares_without_an_ioc_taker": 5,
        "cancels": {"ioc_remainder": 1},  # taker 5's 5 shares
        "rejects": 1,
        "rejected_order_was": {"filled_by_a_taker_named_for_another": 1},  # id 1, by taker 3
        "rejects_of_orders_that_crossed_on_entry": 0,
    }
    assert [e for e in events if e[0] == w.REJECTED and e[5] == 1]  # the cancel of id 1
    # the same through the command line, and refusals of a torn file
    assert itch_agreement_cli([str(takers), str(ev)]) == itch.agreement(takers, ev)
    takers.write_bytes(takers.read_bytes()[:-1])
    with pytest.raises(itch.ItchError, match="not a whole number"):
        itch.agreement(takers, ev)


def test_agreement_gives_each_reject_the_cause_its_order_history_shows(tmp_path):
    # takers 10..15 were meant for makers 1, 1, 2, 3, 6 and 9; 8, 20 and 21 are News that crossed
    takers = tmp_path / "t.bin"
    takers.write_bytes(
        b"".join(
            itch.TAKER.pack(t, m, 1)
            for t, m in ((10, 1), (11, 1), (12, 2), (13, 3), (14, 6), (15, 9))
        )
    )
    ev = [
        (w.TRADE, 0, 1, 10, 1),  # id 1 filled by its own taker
        (w.TRADE, 0, 2, 11, 1),  # id 2 filled by a taker named for id 1
        (w.TRADE, 0, 3, 20, 1),  # id 3 filled by order 20, which crossed on entry
        (w.TRADE, 0, 5, 12, 1),  # id 5 filled by a taker named for id 2
        (w.TRADE, 0, 6, 14, 1),  # id 6 partly by its own taker,
        (w.TRADE, 0, 6, 21, 1),  # and the rest by order 21, which crossed
        (w.TRADE, 0, 41, 8, 1),  # id 8 crosses on entry, partly fills, rests,
        (w.TRADE, 0, 8, 15, 1),  # then is filled as a maker by a taker named for id 9
        (w.REJECTED, 3, 1, 0, 0),
        (w.REJECTED, 3, 2, 0, 0),
        (w.REJECTED, 3, 3, 0, 0),
        (w.REJECTED, 3, 20, 0, 0),  # crossed on entry
        (w.REJECTED, 3, 7, 0, 0),  # never traded
        (w.REJECTED, 3, 5, 0, 0),
        (w.REJECTED, 3, 6, 0, 0),
        (w.REJECTED, 3, 8, 0, 0),  # classed by its maker fill, not as crossed on entry
        (w.REJECTED, 3, 20, 0, 0),  # a second reject of the same order counts again
    ]
    events = tmp_path / "e.bin"
    events.write_bytes(
        b"".join(w.pack_event(t, a, 0, i + 1, x, y, 100, q) for i, (t, a, x, y, q) in enumerate(ev))
    )
    got = itch.agreement(takers, events)
    assert got["rejects"] == 9
    assert got["rejected_order_was"] == {
        "crossed_on_entry": 2,
        "filled_by_a_taker_named_for_another": 3,
        "filled_by_an_order_that_crossed": 2,
        "filled_by_its_own_taker": 1,
        "never_traded": 1,
    }
    assert got["rejects_of_orders_that_crossed_on_entry"] == 3  # id 20 twice, id 8
    assert got["trades_without_an_ioc_taker"] == 3
    assert got["kinds"] == {"exact": 2, "other_only": 3, "split_or_partial": 0, "unfilled": 1}


def itch_agreement_cli(args: list[str]) -> dict:
    r = subprocess.run(
        [sys.executable, "-I", "-m", "exchange_tools.itch_agreement", *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(r.stdout)


def test_takers_file_is_not_left_when_the_run_fails(tmp_path):
    f = Feed()
    src = write_input(tmp_path, [f.directory(1, "AAA"), f.add(1, 1, "B", 1, "AAA", 100_000)])
    out, takers = tmp_path / "day.bin", tmp_path / "day.takers"
    with pytest.raises(itch.ItchError):
        itch.convert(src, out, symbols=["AAA"], takers_path=takers, verify_sha256="0" * 64)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["in.itch"]


def test_converted_file_replays_the_same_through_the_cpp_engine(tmp_path, replay_bin):
    f = Feed()
    msgs = [*three_stocks(f), f.add(1, 40, "S", 9, "AAA", 100_100), f.executed(1, 10, 1)]
    src = write_input(tmp_path, msgs, gz=True)
    out = tmp_path / "day.bin"
    itch.convert(src, out, symbols=["AAA", "BBB", "CCC"])
    recs = list(w.iter_messages(out.read_bytes()))
    _, events = replay(recs, 3)
    assert [e[0] for e in events].count(w.TRADE) == 3
    expected = b"".join(w.pack_event(e[0], e[1], *e[3:]) for e in events)
    for book_kind in ("fast", "map"):
        ev = tmp_path / f"events_{book_kind}.bin"
        cmd = [str(replay_bin), str(out), "--book", book_kind, "--symbols", "3", "--out", str(ev)]
        subprocess.run(cmd, check=True, capture_output=True)
        assert ev.read_bytes() == expected


# A random but valid day for two stocks: adds never cross the book, executions hit the
# order first in the queue at the best price (as a price-time venue does), partial
# cancels keep their place and replaces go to the back. The engine's book after the
# replay must then be the model's, queue order included, with no reject.
ACTION = st.tuples(*[st.integers(0, 10_000)] * 5)


class Model:
    def __init__(self) -> None:
        # per stock, per side: {price: [[ref, remaining], ...]}
        self.books = [({}, {}), ({}, {})]
        self.next_ref = 1_000_000_000_000

    def best(self, k: int, side: int):
        lv = self.books[k][side]
        if not lv:
            return None
        return max(lv) if side == w.BUY else min(lv)

    def price_for(self, k: int, side: int, r: int) -> int:
        """A price in ticks that does not cross the other side."""
        other = self.best(k, 1 - side)
        if side == w.BUY:
            hi = 104 if other is None else other - 1
            return max(1, hi - r % 4)
        lo = 96 if other is None else other + 1
        return lo + r % 4

    def orders(self, k: int) -> list[tuple[int, int, list]]:
        return [
            (side, px, o) for side in (0, 1) for px, q in self.books[k][side].items() for o in q
        ]

    def remove(self, k: int, side: int, px: int, o: list) -> None:
        q = self.books[k][side][px]
        q.remove(o)
        if not q:
            del self.books[k][side][px]

    def shape(self, k: int) -> dict:
        return {
            (side, px): [o[1] for o in q]
            for side in (0, 1)
            for px, q in self.books[k][side].items()
        }


@settings(max_examples=150, deadline=None)
@given(st.lists(ACTION, min_size=1, max_size=60))
def test_random_valid_flow_replays_to_the_same_book(tmp_path_factory, actions):
    f = Feed()
    model = Model()
    tickers = ["AAA", "BBB"]
    msgs = [f.directory(1, "AAA"), f.directory(2, "BBB")]
    executions = 0
    traded = 0
    for kind, a, b, c, d in actions:
        k = a % 2
        loc = k + 1
        live = model.orders(k)
        kind %= 8
        if kind <= 2 or not live:  # add
            side = b % 2
            px = model.price_for(k, side, c)
            shares = 1 + d % 50
            ref = model.next_ref
            model.next_ref += 1 + d
            model.books[k][side].setdefault(px, []).append([ref, shares])
            mpid = "MPID" if d % 3 == 0 else None
            msgs.append(f.add(loc, ref, "BS"[side], shares, tickers[k], px * 100, mpid=mpid))
        elif kind in (3, 4):  # execute the first order at the best price of a side
            side = b % 2 if model.books[k][b % 2] else 1 - b % 2
            px = model.best(k, side)
            o = model.books[k][side][px][0]
            shares = 1 + c % o[1]
            if kind == 3:
                msgs.append(f.executed(loc, o[0], shares))
            else:
                msgs.append(f.executed_px(loc, o[0], shares, px * 100 - d % 2, "YN"[d % 2]))
            executions += 1
            traded += shares
            o[1] -= shares
            if o[1] == 0:
                model.remove(k, side, px, o)
        elif kind == 5:  # partial cancel, sometimes of everything
            side, px, o = live[b % len(live)]
            shares = 1 + c % o[1]
            msgs.append(f.cancel(loc, o[0], shares))
            o[1] -= shares
            if o[1] == 0:
                model.remove(k, side, px, o)
        elif kind == 6:  # delete
            side, px, o = live[b % len(live)]
            msgs.append(f.delete(loc, o[0]))
            model.remove(k, side, px, o)
        else:  # replace: new reference, back of the queue, any size, maybe the same price
            side, px, o = live[b % len(live)]
            model.remove(k, side, px, o)
            new_px = px if c % 2 else model.price_for(k, side, c)
            shares = 1 + d % 50
            ref = model.next_ref
            model.next_ref += 1
            msgs.append(f.replace(loc, o[0], ref, shares, new_px * 100))
            model.books[k][side].setdefault(new_px, []).append([ref, shares])

    recs, stats = run(tmp_path_factory.mktemp("flow"), msgs, symbols="AAA,BBB")
    eng, events = replay(recs, 2)
    assert not [e for e in events if e[0] == w.REJECTED]
    assert not [e for e in events if e[0] == w.CANCELLED and e[1] != w.C_USER]
    trades = [e for e in events if e[0] == w.TRADE]
    assert len(trades) == executions == stats["mapped"]["ioc_taker"]
    assert sum(e[8] for e in trades) == traded
    for k in (0, 1):
        assert book(eng, k) == model.shape(k)
    assert stats["skipped"] == {}
    assert stats["live_orders_at_end"] == sum(len(model.orders(k)) for k in (0, 1))
