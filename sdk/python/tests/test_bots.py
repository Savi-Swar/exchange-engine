"""Bots against a fake client: no venue, deterministic."""

import threading

import grpc

from exchange_sdk.book import L2Book
from exchange_sdk.bots import Account, Context, MarketMaker, Momentum, NoiseTrader, OpenOrder
from exchange_sdk.client import ACCEPTED, BUY, CANCELLED, REJECTED, SELL, TRADE, Event
from exchange_sdk.wire import (
    R_BAD_REPLACE_QTY,
    R_DUPLICATE,
    R_OUT_OF_BAND,
    R_UNKNOWN_ORDER,
)


class FakeClient:
    """Accepts everything; fills a configurable fraction of orders immediately at price."""

    def __init__(self, account, fill_every=0):
        self.account = account
        self._n = 0
        self.seq = 0
        self.fill_every = fill_every
        self.calls = []

    def next_id(self):
        self._n += 1
        return (self.account << 48) | self._n

    def _ev(self, t, **kw):
        self.seq += 1
        base = dict(type=t, aux=0, symbol=0, seq=self.seq, id1=0, id2=0, price=0, qty=0)
        base.update(kw)
        return Event(**base)

    def new(self, symbol, side, qty, price=0, tif=0, order_id=None):
        self.calls.append(("new", symbol, side, qty, price, tif))
        evs = [self._ev(ACCEPTED, symbol=symbol, id1=order_id, price=price, qty=qty)]
        if self.fill_every and self._n % self.fill_every == 0:
            evs.append(
                self._ev(
                    TRADE,
                    aux=side,
                    symbol=symbol,
                    id1=999,
                    id2=order_id,
                    price=price or 100,
                    qty=qty,
                )
            )
        elif tif == 1:  # IOC with nothing to hit: the venue cancels the remainder
            evs.append(self._ev(CANCELLED, aux=1, symbol=symbol, id1=order_id, qty=qty))
        return evs

    def cancel(self, symbol, order_id):
        self.calls.append(("cancel", symbol, order_id))
        return [self._ev(CANCELLED, symbol=symbol, id1=order_id, qty=1)]

    def replace(self, symbol, orig, qty, price, order_id=None):
        self.calls.append(("replace", symbol, orig, qty, price))
        return []


def ctx_with_book(client, bids, asks, last=None):
    book = L2Book(0, dict(bids), dict(asks), last)
    return Context(client, {0: book}, threading.Lock(), 1, rate_limit=0)


def test_account_bookkeeping_dedupes_and_marks():
    a = Account(1)
    from exchange_sdk.bots import OpenOrder

    a.open_orders[5] = OpenOrder(5, 0, BUY, 100, 10)
    t = Event(TRADE, 1, 0, 7, 5, 6, 100, 4)
    assert a.apply(t) and not a.apply(t)  # second delivery (drop copy) is ignored
    assert a.position[0] == 4 and a.cash[0] == -400 and a.open_orders[5].remaining == 6
    assert a.pnl({0: 101.0}) == 4.0
    a.apply(Event(TRADE, 1, 0, 8, 5, 9, 100, 6))
    assert 5 not in a.open_orders and a.position[0] == 10


def test_same_seq_on_two_shards_are_two_fills():
    # Each shard has its own sequence counter, so seq 7 on symbol 0 (shard 0) and
    # seq 7 on symbol 1 (shard 1) are different events. Deduping on seq alone
    # dropped about a fifth of all fills in a 2-shard competition.
    from exchange_sdk.bots import OpenOrder

    a = Account(1)
    a.open_orders[5] = OpenOrder(5, 0, BUY, 100, 10)
    a.open_orders[6] = OpenOrder(6, 1, SELL, 200, 10)
    assert a.apply(Event(TRADE, 1, 0, 7, 5, 9, 100, 2))
    assert a.apply(Event(TRADE, 1, 1, 7, 6, 9, 200, 3))
    assert a.fills == 2 and a.position == {0: 2, 1: -3}
    assert not a.apply(Event(TRADE, 1, 1, 7, 6, 9, 200, 3))  # true duplicate still ignored


def test_fill_on_replaced_order_arriving_late_still_counts():
    # The bot applies REPLACED from its own Submit response before the drop copy
    # delivers a fill that hit the old order earlier (seq 10 < 11). The fill must
    # count, and the live order's filled quantity must include it.
    from exchange_sdk.bots import OpenOrder
    from exchange_sdk.client import REPLACED

    a = Account(1)
    a.open_orders[5] = OpenOrder(5, 0, BUY, 100, 10)
    assert a.apply(Event(REPLACED, 0, 0, 11, 5, 6, 101, 10))  # response path first
    assert a.apply(Event(TRADE, 1, 0, 10, 5, 99, 100, 4))  # drop copy, later
    assert a.fills == 1 and a.position == {0: 4} and a.cash == {0: -400}
    assert a.open_orders[6].remaining == 6
    # A fill on a cancelled order that arrives after the cancel also counts.
    a.open_orders[7] = OpenOrder(7, 1, SELL, 200, 3)
    a.apply(Event(CANCELLED, 0, 1, 21, 7, 0, 0, 3))
    a.apply(Event(TRADE, 1, 1, 20, 7, 98, 200, 2))
    assert a.fills == 2 and a.position[1] == -2


def test_market_maker_quotes_both_sides_and_requotes_on_move():
    c = FakeClient(7)
    mm = MarketMaker(7, symbols=(0,), size=5, half_spread=2, levels=2)
    ctx = ctx_with_book(c, {100: 5}, {102: 5})
    mm.on_tick(ctx)
    news = [k for k in c.calls if k[0] == "new"]
    assert len(news) == 4 and {k[2] for k in news} == {BUY, SELL}
    bids = sorted(k[4] for k in news if k[2] == BUY)
    asks = sorted(k[4] for k in news if k[2] == SELL)
    assert bids == [98, 99] and asks == [103, 104] and max(bids) < min(asks)
    c.calls.clear()
    mm.on_tick(ctx)  # unchanged mid: no churn
    assert c.calls == []
    ctx2 = ctx_with_book(c, {104: 5}, {106: 5})
    ctx2.state = ctx.state
    mm.on_tick(ctx2)
    kinds = [k[0] for k in c.calls]
    assert kinds.count("cancel") == 4 and kinds.count("new") == 4


def test_market_maker_skews_when_long():
    c = FakeClient(8)
    mm = MarketMaker(8, symbols=(0,), size=5, half_spread=2, levels=1, max_pos=10)
    ctx = ctx_with_book(c, {100: 5}, {102: 5})
    ctx.state.position[0] = 10  # at max long: no more bids, ask skewed down
    mm.on_tick(ctx)
    news = [k for k in c.calls if k[0] == "new"]
    assert all(k[2] == SELL for k in news) and news[0][4] < 103


def test_noise_trader_is_marketable_and_bounded():
    c = FakeClient(9)
    nt = NoiseTrader(9, symbols=(0,), p=1.0, max_size=3, seed=1)
    ctx = ctx_with_book(c, {100: 5}, {101: 5})
    for _ in range(200):
        nt.on_tick(ctx)
    news = [k for k in c.calls if k[0] == "new"]
    assert news and all(1 <= k[3] <= 3 for k in news)
    ioc = [k for k in news if k[5] == 1]
    assert all(k[4] in (100, 101) for k in ioc) and len(ioc) > len(news) // 2
    assert len(ctx.open_orders) <= 21


def test_momentum_enters_after_streak_and_flattens():
    c = FakeClient(10, fill_every=1)
    mo = Momentum(10, symbols=(0,), k=2, size=3)
    for px in (100, 101, 102):
        mo.on_tick(ctx := ctx_with_book(c, {px - 1: 5}, {px + 1: 5}, last=px))
        ctx_state = ctx.state
    # state is per Context here; use one shared Account across ticks instead
    c = FakeClient(10, fill_every=1)
    mo = Momentum(10, symbols=(0,), k=2, size=3)
    shared = Account(10)
    for px in (100, 101, 102):
        ctx = ctx_with_book(c, {px - 1: 5}, {px + 1: 5}, last=px)
        ctx.state = shared
        mo.on_tick(ctx)
    assert shared.position[0] == 3
    ctx = ctx_with_book(c, {101: 5}, {103: 5}, last=101)  # streak breaks
    ctx.state = shared
    mo.on_tick(ctx)
    assert shared.position[0] == 0
    del ctx_state


def test_rate_limit_blocks_excess_sends():
    c = FakeClient(11)
    ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=5)
    sent = [bool(ctx.buy(0, 1, 10)) for _ in range(8)]
    assert sent == [True] * 5 + [False] * 3


# -- a send whose outcome is unknown (ladder run 47419440161, account 1018: three
# Submits hit DEADLINE_EXCEEDED, the shard applied them, and two fills on them were
# ignored because the bot had dropped the orders: self 0 fills, log 2) ------------


class DeadlineExceeded(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


class TimingOutClient(FakeClient):
    """Every new order times out; the shard may still apply it."""

    def new(self, symbol, side, qty, price=0, tif=0, order_id=None):
        self.calls.append(("new", symbol, side, qty, price, tif))
        raise DeadlineExceeded()


class DuplicateOnRetryClient(FakeClient):
    """The client's own retry after a deadline: the first attempt landed, so the
    retry of the same id is rejected as a duplicate."""

    def new(self, symbol, side, qty, price=0, tif=0, order_id=None):
        self.calls.append(("new", symbol, side, qty, price, tif))
        return [self._ev(REJECTED, aux=R_DUPLICATE, symbol=symbol, id1=order_id)]


def drop_copy(c, t, **kw):
    """An event as the drop copy delivers it: the venue's own sequence number."""
    return c._ev(t, **kw)


def test_a_send_that_times_out_stays_open_and_the_drop_copy_resolves_it():
    c = TimingOutClient(21)
    ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
    assert ctx.buy(0, 3, 100) == []
    (oid,) = ctx.open_orders
    assert ctx.state.pending_ids() == [oid]
    ctx.state.apply(drop_copy(c, ACCEPTED, id1=oid, price=100, qty=3))
    assert ctx.state.pending_ids() == []
    ctx.state.apply(drop_copy(c, TRADE, aux=SELL, id1=oid, id2=999, price=100, qty=2))
    assert ctx.state.fills == 1 and ctx.position(0) == 2
    assert ctx.open_orders[oid].remaining == 1
    assert ctx.state.rejects == 0


def test_a_retry_rejected_as_duplicate_keeps_the_first_attempts_order():
    c = DuplicateOnRetryClient(22)
    ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
    ctx.sell(0, 2, 105)
    (oid,) = ctx.open_orders  # the order the first attempt placed is still ours
    ctx.state.apply(drop_copy(c, TRADE, aux=BUY, id1=oid, id2=998, price=105, qty=2))
    assert ctx.state.fills == 1 and ctx.position(0) == -2
    assert ctx.open_orders == {}  # filled


def test_a_timed_out_send_the_shard_never_saw_expires_and_late_fills_still_count():
    c = TimingOutClient(23)
    ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
    ctx.now = 50.0
    ctx.buy(0, 1, 100)
    (oid,) = ctx.open_orders
    ctx.state.expire_pending(50.0 + ctx.pending_expiry_s - 0.1, ctx.pending_expiry_s)
    assert oid in ctx.open_orders  # not yet
    ctx.state.expire_pending(50.0 + ctx.pending_expiry_s + 0.1, ctx.pending_expiry_s)
    assert ctx.open_orders == {} and ctx.state.unresolved == 1
    # Should it arrive after all, its fill is still this account's.
    ctx.state.apply(drop_copy(c, TRADE, aux=SELL, id1=oid, id2=997, price=100, qty=1))
    assert ctx.state.fills == 1 and ctx.position(0) == 1


def test_a_send_that_fails_before_reaching_the_venue_is_dropped():
    class BadSymbol(FakeClient):
        def new(self, *a, **kw):
            raise ValueError("symbol out of range")

    ctx = Context(BadSymbol(24), {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
    assert ctx.buy(0, 1, 100) == []
    assert ctx.open_orders == {} and ctx.state.pending_ids() == []


def test_a_cancel_or_replace_of_a_pending_order_waits_for_the_drop_copy():
    """A cancel that reached the shard before the timed-out New would come back
    UnknownOrder and make the bot forget an order the shard then accepts. So the
    bot does not send one: the order stays open and pending until its Accepted."""

    class UnknownOnCancel(TimingOutClient):
        def cancel(self, symbol, order_id):
            self.calls.append(("cancel", symbol, order_id))
            return [self._ev(REJECTED, aux=R_UNKNOWN_ORDER, symbol=symbol, id1=order_id)]

        def replace(self, symbol, orig, qty, price, order_id=None):
            self.calls.append(("replace", symbol, orig, qty, price))
            # As the engine does: a replace's reject carries its NEW id in id1.
            new_id = self.next_id() if order_id is None else order_id
            return [self._ev(REJECTED, aux=R_UNKNOWN_ORDER, symbol=symbol, id1=new_id)]

    c = UnknownOnCancel(25)
    ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
    ctx.buy(0, 2, 100)
    (oid,) = ctx.open_orders
    assert ctx.cancel(oid) == [] and ctx.replace(oid, 3, 101) == []
    ctx.cancel_all()
    assert [k for k, *_ in c.calls] == ["new"]  # nothing sent for a pending order
    assert oid in ctx.open_orders and ctx.state.pending_ids() == [oid]
    ctx.state.apply(drop_copy(c, ACCEPTED, id1=oid, price=100, qty=2))
    assert ctx.state.pending_ids() == []
    ctx.cancel(oid)  # settled: now it goes out
    assert [k for k, *_ in c.calls] == ["new", "cancel"]


class RejectingReplaceClient(FakeClient):
    """A venue that rejects every replace the way the engine does (order_book.h
    replace(): every reject names the message's order_id, the replacement's NEW id)."""

    def __init__(self, account, aux):
        super().__init__(account)
        self.aux = aux

    def replace(self, symbol, orig, qty, price, order_id=None):
        self.calls.append(("replace", symbol, orig, qty, price))
        new_id = self.next_id() if order_id is None else order_id
        return [self._ev(REJECTED, aux=self.aux, symbol=symbol, id1=new_id)]


def test_a_rejected_replace_leaves_the_original_order_open():
    """The engine rejects a replace under the replacement's new id, which the bot
    never registered, so closing id1 on a reject never forgets the live order."""
    for aux in (R_BAD_REPLACE_QTY, R_OUT_OF_BAND, R_UNKNOWN_ORDER):
        c = RejectingReplaceClient(26, aux)
        ctx = Context(c, {0: L2Book(0)}, threading.Lock(), 1, rate_limit=0)
        ctx.buy(0, 2, 100)
        (oid,) = ctx.open_orders
        (ev,) = ctx.replace(oid, 1, 101)
        assert ev.type == REJECTED and ev.id1 != oid, ev
        assert list(ctx.open_orders) == [oid], (aux, ctx.open_orders)
        assert ctx.open_orders[oid].price == 100 and ctx.open_orders[oid].qty == 2
        assert ctx.state.rejects == 1
        ctx.cancel(oid)  # still cancellable
        assert ctx.open_orders == {}


def test_a_reject_closes_only_an_order_the_venue_does_not_hold():
    """Which reject closes what. An UnknownOrder cancel names an order that is not
    resting (filled or already cancelled): closing it is right. A DuplicateOrder
    naming an order still open rejects a retry, not the order (PR 12)."""
    a = Account(27)
    c = FakeClient(27)
    a.open_orders = {k: OpenOrder(k, 0, BUY, 100, 1) for k in (5, 6)}  # as Context.send
    a.apply(drop_copy(c, REJECTED, aux=R_DUPLICATE, id1=6))  # a retry of 6
    a.apply(drop_copy(c, REJECTED, aux=R_UNKNOWN_ORDER, id1=5))  # cancel of a gone 5
    assert list(a.open_orders) == [6] and a.rejects == 2
