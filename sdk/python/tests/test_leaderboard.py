"""Leaderboard from synthetic logs written with the wire codec (no venue needed)."""

from pathlib import Path

from exchange_sdk.leaderboard import compute, render_html, render_markdown
from exchange_sdk.wire import (
    ACCEPTED,
    BUY,
    CANCELLED,
    NEW,
    REJECTED,
    REPLACE,
    REPLACED,
    SELL,
    TRADE,
    Message,
    pack_event,
)


def write_logs(d: Path, msgs, events):
    d.mkdir(parents=True, exist_ok=True)
    (d / "input.bin").write_bytes(b"".join(m.pack() for m in msgs))
    (d / "events.bin").write_bytes(b"".join(pack_event(*e) for e in events))


def test_pnl_follows_trades_replace_and_marks(tmp_path):
    # Account 1 buys 10 @ 100 (resting), account 2 sells 4 @ 100 into it, then account 1
    # replaces the remainder to 6 @ 99 (same account), account 2 sells 6 more @ 99.
    msgs = [
        Message(NEW, BUY, 0, 0, 11, 0, 1, 100, 10),
        Message(NEW, SELL, 0, 0, 21, 0, 2, 100, 4),
        Message(REPLACE, 0, 0, 0, 12, 11, 0, 99, 10),
        Message(NEW, SELL, 0, 0, 22, 0, 2, 99, 6),
        Message(NEW, BUY, 0, 0, 31, 0, 3, 0, 0),  # rejected (bad qty)
    ]
    seq = iter(range(1, 100))
    events = [
        (ACCEPTED, 0, 0, next(seq), 11, 0, 100, 10),
        (ACCEPTED, 0, 0, next(seq), 21, 0, 100, 4),
        (TRADE, SELL, 0, next(seq), 11, 21, 100, 4),
        (REPLACED, 0, 0, next(seq), 11, 12, 99, 10),
        (ACCEPTED, 0, 0, next(seq), 22, 0, 99, 6),
        (TRADE, SELL, 0, next(seq), 12, 22, 99, 6),
        (REJECTED, 3, 0, next(seq), 31, 0, 0, 0),
        (CANCELLED, 0, 0, next(seq), 999, 0, 0, 1),  # unknown id: ignored
    ]
    write_logs(tmp_path / "shard0", msgs, events)
    board = compute([tmp_path / "shard0"])
    assert board["trades"] == 2 and board["messages"] == 5 and board["marks"] == {0: 99}
    rows = {r["account"]: r for r in board["rows"]}
    # Account 1: paid 4*100 + 6*99 = 994 for 10 lots marked at 99 -> -4.
    assert rows[1]["pnl"] == -4 and rows[1]["position"] == {"0": 10}
    assert rows[1]["maker_share"] == 1.0 and rows[1]["fills"] == 2 and rows[1]["volume"] == 10
    # Account 2: received 994 for -10 lots marked at 99 -> +4.
    assert rows[2]["pnl"] == 4 and rows[2]["maker_share"] == 0.0
    assert rows[3]["rejected"] == 1 and rows[3]["pnl"] == 0
    assert [r["account"] for r in board["rows"]] == [2, 3, 1]
    md = render_markdown(board, {1: "maker", 2: "taker"})
    assert "| 1 | taker | 4 |" in md
    html = render_html(board, "t", {1: "<maker>"})
    assert "&lt;maker&gt;" in html and "<script" not in html


def test_two_shards_are_merged(tmp_path):
    msgs = [Message(NEW, BUY, 0, 0, 1, 0, 5, 10, 1), Message(NEW, SELL, 0, 0, 2, 0, 6, 10, 1)]
    ev = [
        (ACCEPTED, 0, 0, 1, 1, 0, 10, 1),
        (ACCEPTED, 0, 0, 2, 2, 0, 10, 1),
        (TRADE, SELL, 0, 3, 1, 2, 10, 1),
    ]
    write_logs(tmp_path / "a", msgs, ev)
    msgs2 = [Message(NEW, BUY, 0, 1, 1, 0, 5, 20, 2), Message(NEW, SELL, 0, 1, 2, 0, 7, 20, 2)]
    ev2 = [
        (ACCEPTED, 0, 1, 1, 1, 0, 20, 2),
        (ACCEPTED, 0, 1, 2, 2, 0, 20, 2),
        (TRADE, SELL, 1, 3, 1, 2, 20, 2),
    ]
    write_logs(tmp_path / "b", msgs2, ev2)
    board = compute([tmp_path / "a", tmp_path / "b"])
    rows = {r["account"]: r for r in board["rows"]}
    assert rows[5]["volume"] == 3 and rows[5]["position"] == {"0": 1, "1": 2}
    assert rows[5]["pnl"] == 0 and rows[6]["pnl"] == 0 and rows[7]["pnl"] == 0


def test_fill_mismatches_are_exact():
    from exchange_sdk.compete import fill_mismatches

    me = [{"account": 1, "fills": 5}, {"account": 2, "fills": 3}, {"account": 3, "fills": 0}]
    log = [{"account": 1, "fills": 5}, {"account": 2, "fills": 4}]
    assert fill_mismatches(me, log) == {2: [3, 4]}
