r"""Convert a NASDAQ TotalView-ITCH 5.0 file (one day, every stock) to Message records.

    uv run itch ../data/itch/20191230.BX_ITCH_50.gz --top 24 \
        --counts ../data/itch/20191230.BX_ITCH_50.counts.json \
        --verify-sha256 <64 hex digits> \
        --out ../data/itch/bx_20191230_top24.bin

Input: the file as Nasdaq serves it. Every message is preceded by a 2-byte
big-endian length; the file is gzip or plain (told apart by the gzip magic
bytes). It is read as a stream: the bytes on disk go through md5 and a
decompressor one chunk at a time, and nothing but the live orders of the chosen
stocks is kept in memory. The layouts are the ones in "Nasdaq BX TotalView-ITCH
5.0" section 4 (the same as "Nasdaq TotalView-ITCH 5.0" section 1, which adds
`K` and `O`): integers are big-endian, a message starts with type (1 byte),
stock locate (2), tracking number (2) and timestamp (6, nanoseconds since
midnight), and a Price(4) field is an integer count of 1/10000 dollar.

Stocks: `--symbols AAPL,MSFT` maps those tickers to engine symbols 0..k-1 in
the order given. `--top N` takes the N tickers with the most add orders (A + F;
ties by ticker) as symbols 0..N-1, most adds first; that needs the counts
before the first record is written, so it costs one counting pass over the file
unless `--counts FILE` names a count file an earlier run wrote for the same
input (then one pass). Messages of every other stock are skipped and counted.
A stock is told by its locate code, learned from Stock Directory `R` (and from
the stock field of an add order whose locate no `R` announced).

Mapping (documented in DESIGN.md 5.6; it mirrors lobster.py where it can):
  A, F -> New GTC limit at price/tick on the order's side, with the next engine
          id, account = 1 + reference % 1000. F's MPID is not used.
  E    -> a synthetic IOC order from the OPPOSITE side at the resting order's
          price for the executed shares (account 0). Price-time priority then
          fills whichever order rests first at that price, which is the ITCH
          order when the book state matches.
  C    -> the same IOC, still at the RESTING order's price, not the execution
          price the message carries: the engine prints every trade at the
          maker's price whatever the taker's limit, and an IOC priced at
          another price could miss the order or reach other levels.
          `exec_price_differs` counts the converted C messages whose price is
          not the resting price. A non-printable C (printable = "N": the
          shares are reported again in a bulk print such as a cross) is
          converted like any other, because the order leaves the book either
          way; `exec_nonprintable` counts them.
  X    -> Replace down to the remaining size at the same price with a new
          engine id (the engine keeps the queue position); the id map follows
          the order. qty is the engine's new TOTAL: remaining + executed so far.
          An X that removes every remaining share is a Cancel.
  D    -> Cancel of the order's current engine id.
  U    -> Replace: new engine id in `order_id`, the resting one in
          `orig_order_id`, new price, qty = new shares + executed so far; the
          new reference takes over the order's state. A replaced order loses
          its time priority at Nasdaq (OUCH 4.2 section 2.2), and so does the
          engine's Replace except in one case: same price and a smaller size
          keeps the queue position. That case is written as Cancel + New (the
          New under account 1 + new reference % 1000) so the order goes to the
          back as it did at Nasdaq.
  P, Q, B and every administrative type -> recognised by type and length,
          skipped, counted per type. P is a match of a non-displayed order, Q a
          cross: neither touches the displayed book. B (broken trade) does not
          put shares back.
An order's state is dropped when it is fully executed, fully cancelled,
deleted or replaced, as the spec asks ("the order is dead"), so the id map
holds live orders only.

Skipped and counted by reason (per ITCH type):
  other_symbol          the stock is not one of the chosen ones
  unknown_ref           E, C, X, D or U names a reference the map does not hold
  price_out_of_range    price/tick is outside MIN_PRICE..MAX_PRICE (not clamped)
  price_off_tick        the price is not a multiple of the tick
  order_not_represented the message is for an order skipped for its price. Such
                        an order is still tracked (with no engine id), so its
                        later messages land here, not in unknown_ref; a U that
                        brings it into range becomes a New, a U that takes a
                        represented order out of range becomes a Cancel.
  zero_shares           an add, execution or partial cancel of 0 shares
  duplicate_ref         an add or replace whose new reference is already live
A type byte the spec does not have, or a length that is not the one the spec
gives for the type, is an error with the offset in the uncompressed stream; so
is a file that ends inside a message.

Engine ids: ITCH references are 64-bit and unique per day across stocks. The
engine wants ids unique per symbol with 0 reserved, and its duplicate check is
free only while ids increase, so every record that needs an id (New, Replace,
IOC taker) takes the next value of one counter starting at 1, as gen-flow does.

Output: the .bin of 48-byte Message records, written to `<out>.tmp` and renamed
only when the whole run (hash checks included) succeeded, and a stats JSON
(`--stats`, default `<out>.stats.json`) of aggregates only: counts per ITCH
type, per record kind, per skip reason, per chosen symbol, the first and last
timestamps, the input's size, md5 and sha256, and this converter's version. No
message contents and nothing per order. `--verify-md5` and `--verify-sha256`
(hex digits, or a file holding them) fail the run when the bytes read hash to
something else.

`--takers FILE` also writes one TAKER record per IOC taker: its engine id, the engine
id of the order its execution named, and the shares (per order, so it stays under
data/ like the .bin). `agreement()` (`python -I -m exchange_tools.itch_agreement`)
joins it with the replay's event log and counts how often each taker filled that
order; it is how the engine's queue is compared with the venue's (DESIGN.md 5.6).

Checking a file without keeping anything of it: `--max-messages N` stops after
the first N messages (the stats then say `partial`, carry no hash, and no hash
is checked), and `--out /dev/null` writes no records (the stats go to stdout
unless `--stats` names a file).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import struct
import sys
import zlib
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path

from exchange_tools.wire import (
    BUY,
    CANCEL,
    GTC,
    IOC,
    MAX_PRICE,
    MIN_PRICE,
    MSG,
    NEW,
    REPLACE,
    SELL,
)

CONVERTER_VERSION = "1.2.0"

# Message length by type, the type byte included (last field's offset + length in the
# spec's table): BX TotalView-ITCH 5.0 section 4, and K and O from Nasdaq TotalView-ITCH
# 5.0 sections 1.2.6 and 1.8.
LENGTHS: dict[str, int] = {
    "S": 12,  # system event
    "R": 39,  # stock directory
    "H": 25,  # stock trading action
    "Y": 20,  # Reg SHO restriction
    "L": 26,  # market participant position
    "V": 35,  # MWCB decline level
    "W": 12,  # MWCB status
    "K": 28,  # IPO quoting period update
    "J": 35,  # LULD auction collar
    "h": 21,  # operational halt
    "A": 36,  # add order
    "F": 40,  # add order with MPID
    "E": 31,  # order executed
    "C": 36,  # order executed with price
    "X": 23,  # order cancel (partial)
    "D": 19,  # order delete
    "U": 35,  # order replace
    "P": 44,  # trade (non-cross)
    "Q": 40,  # cross trade
    "B": 19,  # broken trade
    "I": 50,  # net order imbalance indicator
    "N": 20,  # retail price improvement indicator
    "O": 48,  # direct listing with capital raise price discovery
}
ORDER_TYPES = "AFECXDU"  # the types that become records

RAW_CHUNK = 1 << 20  # bytes read from disk at a time
OUT_CHUNK = 1 << 20  # most bytes taken from the decompressor at a time
MAX_ENGINE_ID = (1 << 48) - 1  # ids stay in prefix 0 (id >> 48), like gen-flow's
TAKER_ACCOUNT = 0
# --takers: one record per IOC taker, little-endian u64s: the taker's engine id, the
# engine id of the ITCH order the execution named (the maker it should fill), shares.
TAKER = struct.Struct("<QQQ")

_LEN = [0] * 256
for _t, _n in LENGTHS.items():
    _LEN[ord(_t)] = _n

# Fields after the 11-byte header (type, locate, tracking number, timestamp).
_ADD = struct.Struct(">QBI8xI")  # reference, side, shares, (stock), price
_EXEC = struct.Struct(">QI")  # reference, shares: E and X
_EXEC_PX = struct.Struct(">QI8xBI")  # reference, shares, (match number), printable, price
_REF = struct.Struct(">Q")  # reference: D
_REPLACE = struct.Struct(">QQII")  # original reference, new reference, shares, price
assert 11 + _ADD.size == LENGTHS["A"] and 11 + _EXEC.size == LENGTHS["X"]
assert 11 + _EXEC_PX.size == LENGTHS["C"] and 11 + _REF.size == LENGTHS["D"]
assert 11 + _REPLACE.size == LENGTHS["U"]

# Per-order state is one int, so a live order costs a dict slot and two ints:
#   bit 0 side | 1..17 price in ticks (0: not represented) | 18..49 remaining shares
#   | 50..97 engine id (0: not represented) | 98.. shares executed so far
_PX_SHIFT, _REM_SHIFT, _ID_SHIFT, _EX_SHIFT = 1, 18, 50, 98
_PX_MASK, _REM_MASK, _ID_MASK = (1 << 17) - 1, (1 << 32) - 1, (1 << 48) - 1
_LOW_MASK = (1 << _REM_SHIFT) - 1  # side and price
assert MAX_PRICE <= _PX_MASK

_A, _C, _D, _E, _F, _R, _U, _X = (ord(c) for c in "ACDEFRUX")
_SIDE_B, _SIDE_S, _NOT_PRINTABLE = ord("B"), ord("S"), ord("N")
_UNSEEN, _NOT_CHOSEN = -2, -1  # values of the locate table besides a symbol index


class ItchError(ValueError):
    """The input is not a well-formed ITCH 5.0 file, or the run cannot be done as asked."""


class HashMismatch(ItchError):
    """A hash of the bytes read is not the expected one."""


class Md5Mismatch(HashMismatch):
    pass


class Sha256Mismatch(HashMismatch):
    pass


class _Source:
    """Decompressed chunks of the file, with the hashes and size of the bytes on disk."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = os.fspath(path)
        self.md5 = hashlib.md5(usedforsecurity=False)
        self.sha256 = hashlib.sha256()
        self.bytes = 0
        self.gzip = False
        self.partial = False  # stopped at --max-messages: the hashes cover a prefix only

    def chunks(self) -> Iterator[bytes]:
        d = None
        first = True
        with open(self.path, "rb") as f:
            while raw := f.read(RAW_CHUNK):
                self.md5.update(raw)
                self.sha256.update(raw)
                self.bytes += len(raw)
                if first:
                    first = False
                    self.gzip = raw[:2] == b"\x1f\x8b"
                if not self.gzip:
                    yield raw
                    continue
                data = raw
                while True:
                    if d is None:
                        if not data:
                            break
                        d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    try:
                        out = d.decompress(data, OUT_CHUNK)
                    except zlib.error as e:
                        raise ItchError(f"{self.path}: gzip stream is damaged: {e}") from e
                    if out:
                        yield out
                    if d.eof:  # a gzip file may be several members end to end
                        data = d.unused_data
                        d = None
                        continue
                    data = d.unconsumed_tail
                    if not data and len(out) < OUT_CHUNK:
                        break
        if self.gzip and d is not None:
            raise ItchError(f"{self.path}: gzip stream ends early (file truncated?)")


def _frame_error(buf: bytes, pos: int, base: int) -> ItchError:
    ln = (buf[pos] << 8) | buf[pos + 1]
    t = buf[pos + 2]
    at = f"at offset {base + pos} of the uncompressed stream"
    hint = (
        " (at offset 0 this usually means the file is not framed with a 2-byte "
        "big-endian length before each message)"
        if base + pos == 0
        else ""
    )
    if _LEN[t] == 0:
        return ItchError(
            f"unknown ITCH message type {bytes([t])!r} (0x{t:02x}), length {ln}, {at}{hint}"
        )
    return ItchError(
        f"ITCH message type {chr(t)!r} with length {ln}, expected {_LEN[t]}, {at}{hint}"
    )


def _whole_messages(buf: bytes, most: int) -> tuple[int, int]:
    """Size in bytes and count of the whole messages at the start of `buf`, `most` at most."""
    n = len(buf)
    pos = 0
    k = 0
    while k < most and pos + 2 <= n:
        end = pos + 2 + ((buf[pos] << 8) | buf[pos + 1])
        if end > n:
            break
        pos = end
        k += 1
    return pos, k


def _drive(
    src: _Source, consume: Callable[[bytes, int], int], max_messages: int | None = None
) -> int:
    """Feed whole messages to `consume(buf, base)`; returns the uncompressed bytes consumed.

    With `max_messages` the pass stops after that many messages and marks `src` partial.
    """
    tail = b""
    base = 0
    left = max_messages
    chunks = src.chunks()
    for chunk in chunks:
        buf = tail + chunk if tail else chunk
        if left is not None:
            cut, k = _whole_messages(buf, left)
            left -= k
            if left == 0:
                base += consume(buf[:cut], base)
                chunks.close()
                src.partial = True
                return base
        used = consume(buf, base)
        tail = buf[used:]
        base += used
    if tail:
        raise ItchError(
            f"file ends inside a message: {len(tail)} byte(s) left at offset {base} "
            "of the uncompressed stream (truncated?)"
        )
    return base


def _ticker(raw: bytes) -> str:
    return raw.rstrip(b" ").decode("ascii", "replace")


class _Directory:
    """Locate code -> ticker, from R messages and the stock field of add orders."""

    def __init__(self) -> None:
        self.ticker_of: list[str | None] = [None] * 65536
        self.locate_of: dict[str, int] = {}

    def learn(self, locate: int, raw: bytes, offset: int) -> str:
        ticker = _ticker(raw)
        have = self.ticker_of[locate]
        if have is None and ticker not in self.locate_of:
            self.ticker_of[locate] = ticker
            self.locate_of[ticker] = locate
        elif have != ticker:
            raise ItchError(
                f"stock locate {locate} is {have!r} and {ticker!r}, or {ticker!r} has two "
                f"locates, at offset {offset} of the uncompressed stream"
            )
        return ticker


class _Counter:
    """Pass over the file that counts add orders per stock (for --top)."""

    def __init__(self) -> None:
        self.directory = _Directory()
        self.type_counts = [0] * 256
        self.adds = [0] * 65536
        self.first_ts: int | None = None
        self.last_ts: int | None = None

    def consume(self, buf: bytes, base: int) -> int:
        n = len(buf)
        pos = 0
        last = -1
        lengths = _LEN
        counts = self.type_counts
        adds = self.adds
        ticker_of = self.directory.ticker_of
        while pos + 3 <= n:
            t = buf[pos + 2]
            ln = (buf[pos] << 8) | buf[pos + 1]
            if ln != lengths[t]:
                raise _frame_error(buf, pos, base)
            end = pos + 2 + ln
            if end > n:
                break
            m = last = pos + 2
            pos = end
            counts[t] += 1
            if t == _A or t == _F:  # noqa: SIM109 (a tuple of globals is built per message)
                loc = (buf[m + 1] << 8) | buf[m + 2]
                if ticker_of[loc] is None:
                    self.directory.learn(loc, buf[m + 24 : m + 32], base + m - 2)
                adds[loc] += 1
            elif t == _R:
                loc = (buf[m + 1] << 8) | buf[m + 2]
                self.directory.learn(loc, buf[m + 11 : m + 19], base + m - 2)
        if last >= 0:
            if self.first_ts is None:
                self.first_ts = int.from_bytes(buf[7:13], "big")
            self.last_ts = int.from_bytes(buf[last + 5 : last + 11], "big")
        return pos


def _count(
    path: str | os.PathLike[str],
    md5: str | None = None,
    sha256: str | None = None,
    max_messages: int | None = None,
) -> dict:
    src = _Source(path)
    c = _Counter()
    uncompressed = _drive(src, c.consume, max_messages)
    _check_hashes(src, md5, sha256)
    # Every locate with an add has a ticker: learn() ran before its first count.
    per_ticker = {c.directory.ticker_of[loc]: n for loc, n in enumerate(c.adds) if n}
    return {
        "converter": "exchange_tools.itch",
        "converter_version": CONVERTER_VERSION,
        "input": _input_block(src, uncompressed, max_messages),
        "messages": sum(c.type_counts),
        "itch_types": _by_type(c.type_counts),
        "directory_entries": len(c.directory.locate_of),
        "first_timestamp_ns": c.first_ts,
        "last_timestamp_ns": c.last_ts,
        "add_orders": dict(sorted(per_ticker.items(), key=lambda kv: (-kv[1], kv[0]))),
    }


def count_adds(
    path: str | os.PathLike[str],
    verify_md5: str | None = None,
    verify_sha256: str | None = None,
    max_messages: int | None = None,
) -> dict:
    """One pass: add orders (A + F) per ticker, with the input's size and hashes."""
    return _count(path, *_expected(verify_md5, verify_sha256), _limit(max_messages))


def top_tickers(add_orders: dict[str, int], n: int) -> list[str]:
    ranked = sorted((t for t, k in add_orders.items() if k > 0), key=lambda t: (-add_orders[t], t))
    if n < 1 or n > len(ranked):
        raise ItchError(f"--top {n}: the file has add orders for {len(ranked)} ticker(s)")
    return ranked[:n]


def _input_block(src: _Source, uncompressed: int, max_messages: int | None) -> dict:
    block = {
        "name": os.path.basename(src.path),
        "bytes": os.path.getsize(src.path),
        "md5": None if src.partial else src.md5.hexdigest(),
        "sha256": None if src.partial else src.sha256.hexdigest(),
        "gzip": src.gzip,
        "uncompressed_bytes": uncompressed,
        "partial": src.partial,  # true: only the first max_messages messages were read
    }
    if max_messages is not None:
        block["max_messages"] = max_messages
    return block


def _by_type(counts: list[int]) -> dict[str, int]:
    return {t: counts[ord(t)] for t in LENGTHS if counts[ord(t)]}


class _Converter:
    """The conversion pass. `consume` is the per-message loop; all else is bookkeeping."""

    def __init__(self, tickers: list[str], tick: int, out, takers=None) -> None:
        if not tickers:
            raise ItchError("no symbols chosen")
        if len(set(tickers)) != len(tickers):
            raise ItchError(f"a ticker is listed twice: {','.join(tickers)}")
        if tick < 1:
            raise ItchError(f"--tick must be at least 1, got {tick}")
        self.tickers = tickers
        self.index = {t: i for i, t in enumerate(tickers)}
        self.tick = tick
        self.out = out
        self.takers = (
            takers  # file for TAKER records (taker id, expected maker id, shares), or None
        )
        self.directory = _Directory()
        self.sel = [_UNSEEN] * 65536  # locate -> symbol index, _NOT_CHOSEN or _UNSEEN
        self.orders: dict[int, int] = {}  # ITCH reference -> packed state (live orders only)
        self.next_id = 1
        self.type_counts = [0] * 256
        self.converted = [0] * 256  # messages that produced at least one record, by type
        self.other = [0] * 256  # order messages of stocks not chosen, by type
        self.skip: Counter[tuple[str, int]] = Counter()  # (reason, type byte)
        self.notes: Counter[str] = Counter()
        self.kinds = [0, 0, 0, 0]  # new, cancel, replace, ioc_taker
        k = len(tickers)
        self.sym_messages = [0] * k
        self.sym_adds = [0] * k
        self.sym_records = [0] * k
        self.records = 0
        self.peak_live = 0
        self.first_ts: int | None = None
        self.last_ts: int | None = None

    def _learn(self, locate: int, raw: bytes, offset: int) -> int:
        s = self.index.get(self.directory.learn(locate, raw, offset), _NOT_CHOSEN)
        self.sel[locate] = s
        return s

    def consume(self, buf: bytes, base: int) -> int:
        n = len(buf)
        pos = 0
        last = -1
        lengths = _LEN
        counts = self.type_counts
        converted = self.converted
        other = self.other
        skip = self.skip
        notes = self.notes
        sel = self.sel
        orders = self.orders
        tick = self.tick
        sym_messages = self.sym_messages
        sym_adds = self.sym_adds
        sym_records = self.sym_records
        next_id = self.next_id
        peak = self.peak_live
        n_new = n_cancel = n_replace = n_taker = 0
        out: list[bytes] = []
        emit = out.append
        expect: list[bytes] = []
        pack = MSG.pack
        pack_taker = TAKER.pack
        add_fields = _ADD.unpack_from
        exec_fields = _EXEC.unpack_from
        exec_px_fields = _EXEC_PX.unpack_from
        ref_field = _REF.unpack_from
        replace_fields = _REPLACE.unpack_from

        while pos + 3 <= n:
            t = buf[pos + 2]
            ln = (buf[pos] << 8) | buf[pos + 1]
            if ln != lengths[t]:
                raise _frame_error(buf, pos, base)
            end = pos + 2 + ln
            if end > n:
                break
            m = last = pos + 2
            pos = end
            counts[t] += 1

            if t == _A or t == _F:  # noqa: SIM109 (a tuple of globals is built per message)
                loc = (buf[m + 1] << 8) | buf[m + 2]
                s = sel[loc]
                if s < 0:
                    if s == _UNSEEN:  # no R announced this locate: use the add's stock field
                        s = self._learn(loc, buf[m + 24 : m + 32], base + m - 2)
                        notes["add_without_directory"] += 1
                    if s < 0:
                        other[t] += 1
                        continue
                sym_messages[s] += 1
                ref, side_byte, shares, price = add_fields(buf, m + 11)
                if side_byte == _SIDE_B:
                    side = BUY
                elif side_byte == _SIDE_S:
                    side = SELL
                else:
                    raise ItchError(
                        f"add order with buy/sell indicator {bytes([side_byte])!r} at offset "
                        f"{base + m - 2} of the uncompressed stream"
                    )
                sym_adds[s] += 1
                if ref in orders:
                    skip["duplicate_ref", t] += 1
                    continue
                if shares == 0:
                    skip["zero_shares", t] += 1
                    continue
                px, off = divmod(price, tick)
                if off:
                    skip["price_off_tick", t] += 1
                    orders[ref] = side | shares << _REM_SHIFT
                elif px < MIN_PRICE or px > MAX_PRICE:
                    skip["price_out_of_range", t] += 1
                    orders[ref] = side | shares << _REM_SHIFT
                else:
                    emit(pack(NEW, side, GTC, 0, s, next_id, 0, 1 + ref % 1000, 0, px, shares))
                    orders[ref] = (
                        side | px << _PX_SHIFT | shares << _REM_SHIFT | next_id << _ID_SHIFT
                    )
                    next_id += 1
                    n_new += 1
                    sym_records[s] += 1
                    converted[t] += 1
                if len(orders) > peak:
                    peak = len(orders)

            elif t == _D:
                s = sel[(buf[m + 1] << 8) | buf[m + 2]]
                if s < 0:
                    other[t] += 1
                    continue
                sym_messages[s] += 1
                st = orders.pop(ref_field(buf, m + 11)[0], None)
                if st is None:
                    skip["unknown_ref", t] += 1
                    continue
                eid = (st >> _ID_SHIFT) & _ID_MASK
                if not eid:
                    skip["order_not_represented", t] += 1
                    continue
                emit(pack(CANCEL, 0, 0, 0, s, eid, 0, 0, 0, 0, 0))
                n_cancel += 1
                sym_records[s] += 1
                converted[t] += 1

            elif t == _U:
                s = sel[(buf[m + 1] << 8) | buf[m + 2]]
                if s < 0:
                    other[t] += 1
                    continue
                sym_messages[s] += 1
                orig, new, shares, price = replace_fields(buf, m + 11)
                st = orders.get(orig)
                if st is None:
                    skip["unknown_ref", t] += 1
                    continue
                if new != orig and new in orders:
                    skip["duplicate_ref", t] += 1
                    continue
                del orders[orig]
                side = st & 1
                eid = (st >> _ID_SHIFT) & _ID_MASK
                if shares == 0:  # replaced by nothing: the order is gone
                    if eid:
                        emit(pack(CANCEL, 0, 0, 0, s, eid, 0, 0, 0, 0, 0))
                        n_cancel += 1
                        sym_records[s] += 1
                        converted[t] += 1
                        notes["replace_as_cancel"] += 1
                    else:
                        skip["zero_shares", t] += 1
                    continue
                px, off = divmod(price, tick)
                if off or px < MIN_PRICE or px > MAX_PRICE:
                    # The new order cannot be represented; keep tracking it without an id.
                    if eid:
                        emit(pack(CANCEL, 0, 0, 0, s, eid, 0, 0, 0, 0, 0))
                        n_cancel += 1
                        sym_records[s] += 1
                        converted[t] += 1
                        notes["replace_as_cancel"] += 1
                    else:
                        skip["price_off_tick" if off else "price_out_of_range", t] += 1
                    orders[new] = side | shares << _REM_SHIFT
                    continue
                ex = st >> _EX_SHIFT
                if not eid:
                    # The original was skipped for its price; the replacement is the
                    # first the engine sees of this order.
                    emit(pack(NEW, side, GTC, 0, s, next_id, 0, 1 + new % 1000, 0, px, shares))
                    n_new += 1
                    sym_records[s] += 1
                    notes["replace_as_new"] += 1
                    ex = 0
                elif px == (st >> _PX_SHIFT) & _PX_MASK and shares < (st >> _REM_SHIFT) & _REM_MASK:
                    # Same price, smaller size: the engine's Replace would keep the queue
                    # position, Nasdaq's replace does not. Cancel + New goes to the back.
                    emit(pack(CANCEL, 0, 0, 0, s, eid, 0, 0, 0, 0, 0))
                    emit(pack(NEW, side, GTC, 0, s, next_id, 0, 1 + new % 1000, 0, px, shares))
                    n_cancel += 1
                    n_new += 1
                    sym_records[s] += 2
                    notes["replace_as_cancel_new"] += 1
                    ex = 0
                else:
                    emit(pack(REPLACE, 0, 0, 0, s, next_id, eid, 0, 0, px, shares + ex))
                    n_replace += 1
                    sym_records[s] += 1
                converted[t] += 1
                orders[new] = (
                    side
                    | px << _PX_SHIFT
                    | shares << _REM_SHIFT
                    | next_id << _ID_SHIFT
                    | ex << _EX_SHIFT
                )
                next_id += 1

            elif t == _E or t == _C:  # noqa: SIM109
                s = sel[(buf[m + 1] << 8) | buf[m + 2]]
                if s < 0:
                    other[t] += 1
                    continue
                sym_messages[s] += 1
                if t == _E:
                    ref, shares = exec_fields(buf, m + 11)
                    st = orders.get(ref)
                else:
                    ref, shares, printable, price = exec_px_fields(buf, m + 11)
                    st = orders.get(ref)
                if st is None:
                    skip["unknown_ref", t] += 1
                    continue
                if shares == 0:
                    skip["zero_shares", t] += 1
                    continue
                rem = (st >> _REM_SHIFT) & _REM_MASK
                if shares > rem:
                    notes["exec_exceeds_remaining"] += 1
                    shares = rem
                if (st >> _ID_SHIFT) & _ID_MASK:
                    # The taker: opposite side, the resting order's price, IOC, account 0.
                    px = (st >> _PX_SHIFT) & _PX_MASK
                    emit(
                        pack(NEW, (st & 1) ^ 1, IOC, 0, s, next_id, 0, TAKER_ACCOUNT, 0, px, shares)
                    )
                    expect.append(pack_taker(next_id, (st >> _ID_SHIFT) & _ID_MASK, shares))
                    next_id += 1
                    n_taker += 1
                    sym_records[s] += 1
                    converted[t] += 1
                    if t == _C:
                        if printable == _NOT_PRINTABLE:
                            notes["exec_nonprintable"] += 1
                        if price != px * tick:
                            notes["exec_price_differs"] += 1
                else:
                    skip["order_not_represented", t] += 1
                if shares == rem:
                    del orders[ref]  # fully executed: the order is dead
                else:
                    orders[ref] = st - (shares << _REM_SHIFT) + (shares << _EX_SHIFT)

            elif t == _X:
                s = sel[(buf[m + 1] << 8) | buf[m + 2]]
                if s < 0:
                    other[t] += 1
                    continue
                sym_messages[s] += 1
                ref, shares = exec_fields(buf, m + 11)
                st = orders.get(ref)
                if st is None:
                    skip["unknown_ref", t] += 1
                    continue
                if shares == 0:
                    skip["zero_shares", t] += 1
                    continue
                rem = (st >> _REM_SHIFT) & _REM_MASK
                eid = (st >> _ID_SHIFT) & _ID_MASK
                if shares >= rem:  # nothing left: a delete in all but name
                    del orders[ref]
                    if eid:
                        emit(pack(CANCEL, 0, 0, 0, s, eid, 0, 0, 0, 0, 0))
                        n_cancel += 1
                        sym_records[s] += 1
                        converted[t] += 1
                        notes["cancel_to_zero"] += 1
                    else:
                        skip["order_not_represented", t] += 1
                    continue
                rem -= shares
                if not eid:
                    skip["order_not_represented", t] += 1
                    orders[ref] = (st & _LOW_MASK) | rem << _REM_SHIFT
                    continue
                ex = st >> _EX_SHIFT
                px = (st >> _PX_SHIFT) & _PX_MASK
                # qty is the engine's new total: what is left plus what has traded.
                emit(pack(REPLACE, 0, 0, 0, s, next_id, eid, 0, 0, px, rem + ex))
                orders[ref] = (
                    (st & _LOW_MASK) | rem << _REM_SHIFT | next_id << _ID_SHIFT | ex << _EX_SHIFT
                )
                next_id += 1
                n_replace += 1
                sym_records[s] += 1
                converted[t] += 1

            elif t == _R:
                self._learn((buf[m + 1] << 8) | buf[m + 2], buf[m + 11 : m + 19], base + m - 2)

        if last >= 0:
            if self.first_ts is None:
                self.first_ts = int.from_bytes(buf[7:13], "big")
            self.last_ts = int.from_bytes(buf[last + 5 : last + 11], "big")
        if next_id - 1 > MAX_ENGINE_ID:
            raise ItchError("ran out of engine ids below 2^48")
        if out:
            self.out.write(b"".join(out))
            self.records += len(out)
        if expect and self.takers is not None:
            self.takers.write(b"".join(expect))
        self.next_id = next_id
        self.peak_live = peak
        for i, k in enumerate((n_new, n_cancel, n_replace, n_taker)):
            self.kinds[i] += k
        return pos

    def stats(self) -> dict:
        skipped: dict[str, dict[str, int]] = {}
        if any(self.other):
            skipped["other_symbol"] = _by_type(self.other)
        for (reason, t), k in sorted(self.skip.items()):
            skipped.setdefault(reason, {})[chr(t)] = k
        symbols = []
        for i, ticker in enumerate(self.tickers):
            symbols.append(
                {
                    "symbol_id": i,
                    "ticker": ticker,
                    "locate": self.directory.locate_of.get(ticker),
                    "itch_messages": self.sym_messages[i],
                    "add_orders": self.sym_adds[i],
                    "records": self.sym_records[i],
                }
            )
        return {
            "converter": "exchange_tools.itch",
            "converter_version": CONVERTER_VERSION,
            "tick": self.tick,
            "messages": sum(self.type_counts),
            "itch_types": _by_type(self.type_counts),
            "skipped_types": {
                t: k for t, k in _by_type(self.type_counts).items() if t not in ORDER_TYPES + "R"
            },
            "converted_messages": _by_type(self.converted),
            "skipped": skipped,
            "notes": dict(sorted(self.notes.items())),
            "records": self.records,
            "mapped": dict(zip(("new", "cancel", "replace", "ioc_taker"), self.kinds, strict=True)),
            "symbols": symbols,
            "directory_entries": len(self.directory.locate_of),
            "first_timestamp_ns": self.first_ts,
            "last_timestamp_ns": self.last_ts,
            "peak_live_orders": self.peak_live,
            "live_orders_at_end": len(self.orders),
            "engine_ids_used": self.next_id - 1,
        }


_HEX = "0-9a-fA-F"
_HASH_WORD = {
    n: re.compile(rf"(?<![{_HEX}])[{_HEX}]{{{n}}}(?![{_HEX}])") for n in (32, 64)
}  # md5, sha256


def _expected_hash(arg: str, option: str, digits: int) -> str:
    """`arg` is the hex digits, or the path of a file whose first such word they are."""
    if _HASH_WORD[digits].fullmatch(arg.strip()):
        return arg.strip().lower()
    try:
        text = Path(arg).read_text(errors="replace")
    except OSError as e:
        raise ItchError(
            f"{option} {arg!r}: not {digits} hex digits and not a readable file: {e}"
        ) from e
    found = _HASH_WORD[digits].search(text)
    if found is None:
        raise ItchError(f"{option} {arg!r}: the file holds no word of {digits} hex digits")
    return found.group(0).lower()


def expected_md5(arg: str) -> str:
    return _expected_hash(arg, "--verify-md5", 32)


def expected_sha256(arg: str) -> str:
    return _expected_hash(arg, "--verify-sha256", 64)


def _expected(md5: str | None, sha256: str | None) -> tuple[str | None, str | None]:
    return (
        expected_md5(md5) if md5 is not None else None,
        expected_sha256(sha256) if sha256 is not None else None,
    )


def _limit(max_messages: int | None) -> int | None:
    if max_messages is not None and max_messages < 1:
        raise ItchError(f"--max-messages must be at least 1, got {max_messages}")
    return max_messages


def _check_hashes(
    src: _Source, md5: str | None, sha256: str | None, md5_what: str = "the expected md5"
) -> None:
    """Raise when a hash of the bytes read is not the expected one. A partial run checks none."""
    if src.partial:
        return
    for name, expected, what, error in (
        ("md5", md5, md5_what, Md5Mismatch),
        ("sha256", sha256, "the expected sha256", Sha256Mismatch),
    ):
        got = getattr(src, name).hexdigest()
        if expected is not None and got != expected:
            raise error(
                f"{name} mismatch: {src.path} is {got} ({src.bytes} bytes), {what} is "
                f"{expected}; nothing was written"
            )


def _load_counts(counts_path: str | os.PathLike[str], path: str | os.PathLike[str]) -> dict:
    with open(counts_path) as f:
        counts = json.load(f)
    size = os.path.getsize(path)
    inp = counts.get("input", {})
    if inp.get("bytes") != size or inp.get("partial") or "add_orders" not in counts:
        raise ItchError(
            f"{os.fspath(counts_path)} was not written for the whole of {os.fspath(path)} "
            f"({size} bytes); delete it to count again"
        )
    return counts


def _write_json(path: str | os.PathLike[str], obj: dict) -> None:
    tmp = f"{os.fspath(path)}.tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1)
        f.write("\n")
    os.replace(tmp, path)


def convert(
    path: str | os.PathLike[str],
    out_path: str | os.PathLike[str],
    *,
    symbols: list[str] | None = None,
    top: int = 0,
    tick: int = 100,
    verify_md5: str | None = None,
    verify_sha256: str | None = None,
    max_messages: int | None = None,
    counts_path: str | os.PathLike[str] | None = None,
    stats_path: str | os.PathLike[str] | None = None,
    takers_path: str | os.PathLike[str] | None = None,
) -> dict:
    """Convert `path` to `out_path`; returns the stats (and writes them to `stats_path`).

    `out_path` may be os.devnull: the run is then a check that keeps no records.
    """
    if bool(symbols) == bool(top):
        raise ItchError("choose the stocks with either --symbols or --top")
    md5, sha256 = _expected(verify_md5, verify_sha256)
    limit = _limit(max_messages)
    if limit is not None and counts_path is not None:
        raise ItchError("--counts with --out is for whole files: drop it or --max-messages")
    passes = 1
    counted_md5 = None
    if top:
        if counts_path is not None and os.path.exists(counts_path):
            counts = _load_counts(counts_path, path)
        else:
            counts = _count(path, md5, sha256, limit)  # a wrong hash stops here, before pass two
            if counts_path is not None:
                _write_json(counts_path, counts)
            passes = 2
        counted_md5 = counts["input"]["md5"]  # None when the count stopped at max_messages
        symbols = top_tickers(counts["add_orders"], top)
    assert symbols is not None
    discard = os.path.abspath(out_path) == os.path.abspath(os.devnull)
    tmp = os.devnull if discard else f"{os.fspath(out_path)}.tmp"
    src = _Source(path)
    tk_tmp = None if takers_path is None else f"{os.fspath(takers_path)}.tmp"
    try:
        with open(tmp, "wb") as out, open(tk_tmp or os.devnull, "wb") as tk:
            conv = _Converter(list(symbols), tick, out, tk if tk_tmp else None)
            uncompressed = _drive(src, conv.consume, limit)
        _check_hashes(src, md5, sha256)
        _check_hashes(src, counted_md5, None, "the md5 the add orders were counted on")
        missing = [t for t in conv.tickers if t not in conv.directory.locate_of]
        if missing:
            raise ItchError(
                f"not in the file's stock directory or add orders: {','.join(missing)}; "
                "nothing was written"
            )
        if not discard:
            os.replace(tmp, out_path)
        if tk_tmp is not None:
            os.replace(tk_tmp, takers_path)
    except BaseException:
        for f in ([] if discard else [tmp]) + ([tk_tmp] if tk_tmp else []):
            if os.path.exists(f):
                os.remove(f)
        raise
    stats = conv.stats()
    stats["input"] = _input_block(src, uncompressed, limit) | {
        "md5_verified": md5 is not None and not src.partial,
        "sha256_verified": sha256 is not None and not src.partial,
        "passes": passes,
    }
    stats["selection"] = {"top": top} if top else {"symbols": list(symbols)}
    if stats_path is not None:
        _write_json(stats_path, stats)
    return stats


_EVENT = struct.Struct("<BBHIQQQqq")  # type, aux, reserved, symbol, seq, id1, id2, price, qty
_EV_REJECTED, _EV_TRADE, _EV_CANCELLED = 1, 2, 3
_CANCEL_REASONS = {0: "user", 1: "ioc_remainder", 2: "market_remainder", 3: "self_trade"}


def agreement(takers_path: str | os.PathLike[str], events_path: str | os.PathLike[str]) -> dict:
    """How often a taker filled the order its ITCH execution named, from the converter's
    --takers file and the replay's event log (aggregates only).

    Each taker is one of: `exact` (all its shares from that maker and nothing else),
    `other_only` (filled, none of it from that maker), `split_or_partial` (some from
    that maker but not exactly all its shares from it alone) or `unfilled`. Trades
    whose taker is not an IOC taker (a converted New or Replace crossed the book where
    the venue did not trade) and cancels by reason are counted too, and each reject
    by what had happened to the order it names: filled as a maker by an IOC taker
    whose execution named another order, or by its own taker, or by an order that
    crossed on entry; filled on entry itself (it crossed); or never traded. The
    classes go in that order: an order that crossed on entry, rested and was then
    filled as a maker is classed by its maker fill, and
    `rejects_of_orders_that_crossed_on_entry` counts every reject whose order
    crossed on entry, whatever its class.
    """
    expected: dict[int, tuple[int, int]] = {}
    with open(takers_path, "rb") as f:
        data = f.read()
    if len(data) % TAKER.size:
        raise ItchError(f"{takers_path}: {len(data)} bytes is not a whole number of records")
    for taker, maker, shares in TAKER.iter_unpack(data):
        expected[taker] = (maker, shares)
    from_maker: Counter[int] = Counter()
    from_other: Counter[int] = Counter()
    crossed = crossed_shares = trades = 0
    cancels: Counter[str] = Counter()
    rejected: list[int] = []
    makers_takers: dict[int, list[int]] = {}
    takers_seen: set[int] = set()
    with open(events_path, "rb") as f:
        while chunk := f.read(_EVENT.size * 65536):
            if len(chunk) % _EVENT.size:
                raise ItchError(f"{events_path}: ends inside an event")
            for typ, aux, _, _, _, id1, id2, _, qty in _EVENT.iter_unpack(chunk):
                if typ == _EV_TRADE:
                    trades += 1
                    makers_takers.setdefault(id1, []).append(id2)
                    takers_seen.add(id2)
                    e = expected.get(id2)
                    if e is None:
                        crossed += 1
                        crossed_shares += qty
                    elif id1 == e[0]:
                        from_maker[id2] += qty
                    else:
                        from_other[id2] += qty
                elif typ == _EV_CANCELLED:
                    cancels[_CANCEL_REASONS.get(aux, str(aux))] += 1
                elif typ == _EV_REJECTED:
                    rejected.append(id1)
    kinds = Counter()
    for taker, (_, shares) in expected.items():
        mine, other = from_maker[taker], from_other[taker]
        if mine == shares and not other:
            kinds["exact"] += 1
        elif other and not mine:
            kinds["other_only"] += 1
        elif not mine and not other:
            kinds["unfilled"] += 1
        else:
            kinds["split_or_partial"] += 1
    why: Counter[str] = Counter()
    crossed_any = sum(1 for oid in rejected if oid in takers_seen)
    for oid in rejected:
        hit_by = makers_takers.get(oid)
        if hit_by is not None:
            if any(t in expected and expected[t][0] != oid for t in hit_by):
                why["filled_by_a_taker_named_for_another"] += 1
            elif all(t in expected for t in hit_by):
                why["filled_by_its_own_taker"] += 1
            else:
                why["filled_by_an_order_that_crossed"] += 1
        elif oid in takers_seen:
            why["crossed_on_entry"] += 1
        else:
            why["never_traded"] += 1
    n = len(expected)
    return {
        "takers": n,
        "kinds": {k: kinds[k] for k in ("exact", "other_only", "split_or_partial", "unfilled")},
        "disagreed": n - kinds["exact"],
        "trades": trades,
        "trades_without_an_ioc_taker": crossed,
        "shares_without_an_ioc_taker": crossed_shares,
        "cancels": dict(sorted(cancels.items())),
        "rejects": len(rejected),
        "rejected_order_was": dict(sorted(why.items())),
        "rejects_of_orders_that_crossed_on_entry": crossed_any,
    }


def agreement_main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=agreement.__doc__)
    ap.add_argument("takers", help="the converter's --takers file")
    ap.add_argument("events", help="the replay's event log (replay --out) of the same .bin")
    a = ap.parse_args(argv)
    try:
        json.dump(agreement(a.takers, a.events), sys.stdout, indent=1)
    except ItchError as e:
        print(f"itch-agreement: error: {e}", file=sys.stderr)
        return 1
    print()
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("input", help="ITCH 5.0 file, gzip or plain, 2-byte length before each message")
    ap.add_argument(
        "--out", help="output .bin of Message records (keep it under data/); /dev/null: none"
    )
    ap.add_argument("--symbols", help="tickers, comma separated; engine symbols 0..k-1 in order")
    ap.add_argument("--top", type=int, default=0, help="the N tickers with the most add orders")
    ap.add_argument(
        "--counts",
        help="add-order count file: read if it exists (saves --top its counting pass), "
        "else written; alone, without --out, only counts",
    )
    ap.add_argument("--stats", help="stats JSON (default: <out>.stats.json; stdout for /dev/null)")
    ap.add_argument("--tick", type=int, default=100, help="1/10000 dollar per tick (100 = $0.01)")
    ap.add_argument(
        "--verify-md5", help="expected md5 of the input: 32 hex digits or an .md5sum file"
    )
    ap.add_argument(
        "--verify-sha256", help="expected sha256 of the input: 64 hex digits or a file with them"
    )
    ap.add_argument(
        "--takers",
        help="also write each IOC taker's expected maker (for itch-agreement; keep it under data/)",
    )
    ap.add_argument(
        "--max-messages",
        type=int,
        help="stop after this many input messages; the stats say partial and no hash is checked",
    )
    a = ap.parse_args(argv)
    try:
        if a.out is None:
            if a.counts is None or a.symbols or a.top:
                ap.error("--out is required (or give --counts alone to only count add orders)")
            counts = count_adds(a.input, a.verify_md5, a.verify_sha256, a.max_messages)
            _write_json(a.counts, counts)
            print(
                f"counted {counts['messages']} messages, add orders for "
                f"{len(counts['add_orders'])} tickers -> {a.counts}",
                file=sys.stderr,
            )
            return 0
        discard = os.path.abspath(a.out) == os.path.abspath(os.devnull)
        stats_path = a.stats or (None if discard else f"{a.out}.stats.json")
        stats = convert(
            a.input,
            a.out,
            symbols=[s.strip() for s in a.symbols.split(",") if s.strip()] if a.symbols else None,
            top=a.top,
            tick=a.tick,
            verify_md5=a.verify_md5,
            verify_sha256=a.verify_sha256,
            max_messages=a.max_messages,
            counts_path=a.counts,
            stats_path=stats_path,
            takers_path=a.takers,
        )
    except ItchError as e:
        print(f"itch: error: {e}", file=sys.stderr)
        return 1
    if stats_path is None:
        json.dump(stats, sys.stdout, indent=1)
        print()
    print(
        f"wrote {stats['records']} records to {a.out} from {stats['messages']} ITCH messages "
        f"({stats['input']['passes']} pass(es), sha256 {stats['input']['sha256']}"
        f"{', PARTIAL: stopped at --max-messages' if stats['input']['partial'] else ''}); "
        f"stats in {stats_path or 'stdout'}",
        file=sys.stderr,
    )
    for k, v in stats["mapped"].items():
        print(f"  {k}: {v}", file=sys.stderr)
    for reason, by_type in stats["skipped"].items():
        print(f"  skipped {reason}: {sum(by_type.values())}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
