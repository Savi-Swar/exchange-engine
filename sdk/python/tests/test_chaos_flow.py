"""The chaos order flow trades and keeps each submitter's resting orders bounded."""

from __future__ import annotations

import re
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace

import grpc
import pytest

from exchange_sdk.chaos import (
    CANCEL_LAG,
    CLIENT_TIMEOUT_S,
    RETRY_WINDOW_S,
    Submitter,
    check_retry_contract,
    order_for,
)
from exchange_sdk.wire import BUY, SELL


def crosses(flow, n: int, symbols: int) -> int:
    """Price-level book with qty 1 orders: how many of n orders trade on arrival."""
    bids: dict[int, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    asks: dict[int, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    trades = 0
    for k in range(1, n + 1):
        sym, side, px = flow(k, symbols)
        book, other = (bids[sym], asks[sym]) if side == BUY else (asks[sym], bids[sym])
        hit = [p for p, q in other.items() if q and (p <= px if side == BUY else p >= px)]
        if hit:
            best = min(hit) if side == BUY else max(hit)
            other[best] -= 1
            trades += 1
        else:
            book[px] += 1
    return trades


def test_both_sides_reach_every_symbol_and_orders_trade():
    for symbols in (1, 2, 4):
        sides = defaultdict(set)
        for k in range(1, 200):
            sym, side, px = order_for(k, symbols)
            sides[sym].add(side)
            assert 96 <= px <= 104
        assert all(sides[s] == {BUY, SELL} for s in range(symbols)), symbols
        assert crosses(order_for, 2000, symbols) > 500


def test_the_old_flow_never_traded_with_two_symbols():
    def old(k, symbols):
        return k % symbols, BUY if k % 2 else SELL, 100 + (k % 9) - 4

    assert crosses(old, 2000, 2) == 0


class FakeClient:
    """Acknowledges every new order with a fresh id; records cancels."""

    def __init__(self, sub_ref: list, stop_after: int):
        self.n, self.cancelled, self.sub_ref, self.stop_after = 0, [], sub_ref, stop_after
        self.max_resting, self.retries = 0, 0

    def next_id(self) -> int:
        self.n += 1
        return self.n

    def new(self, sym, side, qty, px, order_id):
        sub = self.sub_ref[0]
        self.max_resting = max(self.max_resting, len(sub._resting))
        if order_id >= self.stop_after:
            sub.stop.set()
        return [SimpleNamespace(id1=order_id, type=0, aux=0)]

    def cancel(self, sym, oid):
        self.cancelled.append(oid)
        return [SimpleNamespace(id1=oid)]


def test_submitter_cancels_its_oldest_order_and_stays_bounded():
    ref: list = []
    client = FakeClient(ref, stop_after=1000)
    sub = Submitter(client, 2)
    ref.append(sub)
    sub.run()  # in this thread; the fake client stops it
    assert len(sub.acked) == 1000
    assert client.max_resting <= CANCEL_LAG + 1
    assert client.cancelled == list(range(1, len(client.cancelled) + 1))  # oldest first
    assert sub.cancels == len(client.cancelled) >= 1000 - CANCEL_LAG - 1


class FlakyClient(FakeClient):
    """Order 3's new retries twice inside the SDK, then is accepted; order 5's new
    fails outright. Everything else goes through first time."""

    def new(self, sym, side, qty, px, order_id):
        if order_id == 3:
            self.retries += 2
        if order_id == 5:
            raise FakeRpcError()
        return super().new(sym, side, qty, px, order_id)


class FakeRpcError(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


def test_submitter_records_calls_that_retried_or_failed_under_their_id():
    ref: list = []
    client = FlakyClient(ref, stop_after=10)
    sub = Submitter(client, 2)
    ref.append(sub)
    sub.run()
    assert sorted(sub.attempts) == [3, 5]
    (kind, t0, t1, retries, outcome) = sub.attempts[3][0]
    assert (kind, retries, outcome) == ("new", 2, "ACCEPTED/0") and t0 <= t1
    assert [(a[0], a[3], a[4]) for a in sub.attempts[5]] == [("new", 0, "DEADLINE_EXCEEDED")]
    assert 5 not in sub.acked and 3 in sub.acked


def test_the_client_retries_inside_the_engines_retry_window():
    types_h = Path(__file__).resolve().parents[3] / "src" / "exchange" / "types.h"
    ms = re.search(r"kRetryWindowMs = (\d+);", types_h.read_text())
    assert ms and int(ms.group(1)) == RETRY_WINDOW_S * 1000
    assert CLIENT_TIMEOUT_S < RETRY_WINDOW_S
    check_retry_contract()
    with pytest.raises(SystemExit, match="retry window"):
        check_retry_contract(RETRY_WINDOW_S)
