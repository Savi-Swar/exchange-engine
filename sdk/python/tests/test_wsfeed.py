"""Websocket feed frames -> L2Book, the same book the gRPC stream would build."""

from exchange_sdk.book import BUY, SELL
from exchange_sdk.wsfeed import apply, parse


def feed(frames):
    books = {}
    for f in frames:
        p = parse(f)
        if p is not None:
            apply(books, p)
    return books


def test_snapshot_then_deltas_then_trade():
    books = feed(
        [
            '{"t":"snapshot_begin","s":0,"seq":10}',
            '{"t":"snap","s":0,"seq":10,"side":"b","px":99,"qty":5}',
            '{"t":"snap","s":0,"seq":10,"side":"s","px":101,"qty":3}',
            '{"t":"snapshot_end","s":0,"seq":10}',
            '{"t":"l2","s":0,"seq":11,"side":"b","px":100,"qty":2}',
            '{"t":"l2","s":0,"seq":12,"side":"s","px":101,"qty":0}',
            '{"t":"trade","s":0,"seq":12,"side":"b","px":101,"qty":3}',
            '{"t":"heartbeat"}',
        ]
    )
    b = books[0]
    assert b.bids == {99: 5, 100: 2} and b.asks == {}
    assert b.best_bid() == 100 and b.last_trade_px == 101 and b.last_seq == 12


def test_a_new_snapshot_replaces_the_old_book():
    books = feed(
        [
            '{"t":"snapshot_begin","s":1,"seq":1}',
            '{"t":"snap","s":1,"seq":1,"side":"b","px":50,"qty":1}',
            '{"t":"snapshot_begin","s":1,"seq":9}',
            '{"t":"snap","s":1,"seq":9,"side":"s","px":60,"qty":4}',
        ]
    )
    assert books[1].bids == {} and books[1].asks == {60: 4} and books[1].last_seq == 9


def test_sides_map_to_sdk_constants():
    assert parse('{"t":"l2","s":2,"seq":3,"side":"b","px":7,"qty":1}')[3] == BUY
    assert parse('{"t":"l2","s":2,"seq":3,"side":"s","px":7,"qty":1}')[3] == SELL
    assert parse('{"t":"heartbeat"}') is None
