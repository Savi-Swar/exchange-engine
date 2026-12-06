"""The competition's extra strategies against a fake client: no venue, deterministic."""

import threading

from test_bots import FakeClient

from exchange_sdk.book import L2Book
from exchange_sdk.bots import Context
from exchange_sdk.client import BUY, IOC, SELL
from exchange_sdk.strategies import CrossSymbolArb, Flooder, MeanReversion


def ctx_books(client, books: dict[int, tuple[dict, dict]], rate_limit=0):
    bs = {s: L2Book(s, dict(b), dict(a)) for s, (b, a) in books.items()}
    return Context(client, bs, threading.Lock(), len(bs), rate_limit=rate_limit)


def news(c):
    return [k for k in c.calls if k[0] == "new"]


def test_mean_reversion_sells_a_rise_above_its_average_and_flattens_on_return():
    c = FakeClient(9, fill_every=1)  # every order fills at its price
    mr = MeanReversion(9, symbols=(0,), band=3, alpha=0.1, size=2)
    ctx = ctx_books(c, {0: ({99: 5}, {101: 5})})
    for _ in range(20):  # average settles at the mid, 100
        mr.on_tick(ctx)
    assert news(c) == []
    ctx._books[0] = L2Book(0, {105: 5}, {106: 5})  # mid 105.5, more than 3 above
    mr.on_tick(ctx)
    assert news(c)[-1] == ("new", 0, SELL, 2, 105, IOC)
    assert ctx.position(0) == -2
    ctx._books[0] = L2Book(0, {99: 5}, {101: 5})  # back inside the band
    mr.on_tick(ctx)
    assert news(c)[-1] == ("new", 0, BUY, 2, 101, IOC)
    assert ctx.position(0) == 0


def test_mean_reversion_respects_its_position_limit():
    c = FakeClient(9, fill_every=1)
    mr = MeanReversion(9, symbols=(0,), band=1, alpha=0.0, size=4, max_pos=6)
    ctx = ctx_books(c, {0: ({99: 5}, {101: 5})})
    mr.on_tick(ctx)  # alpha 0: the average stays at the first mid
    ctx._books[0] = L2Book(0, {109: 5}, {111: 5})
    for _ in range(5):
        mr.on_tick(ctx)
    assert ctx.position(0) == -6


def test_arb_buys_the_cheap_symbol_and_sells_the_rich_one():
    c = FakeClient(11)
    arb = CrossSymbolArb(11, pair=(0, 1), edge=1, size=3)
    ctx = ctx_books(c, {0: ({99: 5}, {100: 5}), 1: ({103: 5}, {104: 5})})
    arb.on_tick(ctx)
    assert news(c) == [("new", 0, BUY, 3, 100, IOC), ("new", 1, SELL, 3, 103, IOC)]


def test_arb_does_nothing_inside_the_edge():
    c = FakeClient(11)
    arb = CrossSymbolArb(11, pair=(0, 1), edge=2, size=3)
    ctx = ctx_books(c, {0: ({99: 5}, {100: 5}), 1: ({101: 5}, {102: 5})})
    arb.on_tick(ctx)
    assert news(c) == []


def test_arb_flattens_a_leg_that_filled_alone():
    c = FakeClient(11)
    arb = CrossSymbolArb(11, pair=(0, 1), edge=5, size=3)
    ctx = ctx_books(c, {0: ({99: 5}, {100: 5}), 1: ({100: 5}, {101: 5})})
    ctx.state.position[0] = 3  # leg 0 filled earlier, leg 1 did not
    arb.on_tick(ctx)
    assert news(c) == [("new", 0, SELL, 3, 99, IOC)]


def test_flooder_sends_a_burst_far_from_the_market_and_ignores_the_rate_limit():
    c = FakeClient(13)
    f = Flooder(13, symbols=(0,), burst=50, distance=500)
    ctx = ctx_books(c, {0: ({9_999: 5}, {10_001: 5})}, rate_limit=10)
    f.on_tick(ctx)
    sent = news(c)
    assert len(sent) == 50
    assert all(k[4] <= 10_000 - 500 or k[4] >= 10_000 + 500 for k in sent)
    assert {k[2] for k in sent} == {BUY, SELL}
