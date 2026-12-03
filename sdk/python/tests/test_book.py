from exchange_sdk.book import BUY, MD_LEVEL, MD_SNAPSHOT, MD_TRADE, SELL, L2Book


def test_snapshot_then_deltas_and_best_prices():
    b = L2Book(0)
    b.apply(MD_SNAPSHOT, BUY, 100, 5)
    b.apply(MD_SNAPSHOT, BUY, 99, 7)
    b.apply(MD_SNAPSHOT, SELL, 101, 3)
    assert (b.best_bid(), b.best_ask(), b.mid(), b.spread()) == (100, 101, 100.5, 1)
    b.apply(MD_LEVEL, BUY, 100, 0, seq=10)  # level removed
    assert b.best_bid() == 99 and b.last_seq == 10
    b.apply(MD_LEVEL, SELL, 101, 9)
    assert b.depth(SELL) == [(101, 9)] and b.depth(BUY, 1) == [(99, 7)]
    b.apply(MD_TRADE, BUY, 101, 2)
    assert b.last_trade_px == 101 and not b.crossed()


def test_empty_book_has_no_mid():
    b = L2Book(3)
    assert b.mid() is None and b.spread() is None and b.depth(BUY) == []
