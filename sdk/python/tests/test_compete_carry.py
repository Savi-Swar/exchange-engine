"""A day in parts (exchange_sdk.compete_carry): what one part hands the next, the
barrier around each part, and the bots' side of it. No venue; the end-to-end check
against real shards is tools/tests/test_compete_parts.py."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from exchange_sdk import compete_carry as cc
from exchange_sdk.botproc import id_base
from exchange_sdk.bots import Account, Bot, BotRunner, OpenOrder
from exchange_sdk.client import Event
from exchange_sdk.compete_week import check_parts, close_count, part_close_at
from exchange_sdk.wire import (
    ACCEPTED,
    BUY,
    C_IOC,
    C_USER,
    CANCEL,
    CANCELLED,
    IOC,
    NEW,
    REJECTED,
    REPLACE,
    REPLACED,
    SELL,
    TRADE,
    Message,
    pack_event,
)

SYM = 3


def write_logs(d: Path, script: list[tuple[Message, list[tuple]]]) -> None:
    """input.bin and events.bin of a shard that saw `script`: each message with the
    events (type, aux, id1, id2, price, qty) it produced."""
    d.mkdir(parents=True, exist_ok=True)
    seq = 0
    evs = []
    for _m, es in script:
        for t, aux, id1, id2, px, q in es:
            seq += 1
            evs.append(pack_event(t, aux, SYM, seq, id1, id2, px, q))
    (d / "input.bin").write_bytes(b"".join(m.pack() for m, _ in script))
    (d / "events.bin").write_bytes(b"".join(evs))


def new(oid, acct, side, px, qty, tif=0):
    return Message(
        NEW, side=side, tif=tif, symbol=SYM, order_id=oid, account=acct, price=px, qty=qty
    )


SCRIPT = [
    (new(1, 7, BUY, 100, 5), [(ACCEPTED, 0, 1, 0, 100, 5)]),
    # sells 3 into order 1: order 2 is done, order 1 has 2 left
    (new(2, 8, SELL, 100, 3), [(ACCEPTED, 0, 2, 0, 100, 3), (TRADE, SELL, 1, 2, 100, 3)]),
    # an IOC with nothing to hit: its remainder is cancelled
    (new(3, 8, BUY, 90, 2, IOC), [(ACCEPTED, 0, 3, 0, 90, 2), (CANCELLED, C_IOC, 3, 0, 0, 2)]),
    (new(9, 9, BUY, 0, 1), [(REJECTED, 4, 9, 0, 0, 0)]),
    (new(4, 9, BUY, 95, 2), [(ACCEPTED, 0, 4, 0, 95, 2)]),
    (Message(CANCEL, symbol=SYM, order_id=4), [(CANCELLED, C_USER, 4, 0, 0, 2)]),
    (new(5, 7, SELL, 120, 4), [(ACCEPTED, 0, 5, 0, 120, 4)]),
    (
        Message(REPLACE, symbol=SYM, order_id=6, orig_order_id=5, price=121, qty=4),
        [(REPLACED, 0, 5, 6, 121, 4)],
    ),
    # a later order of account 9 that rests
    (new(10, 9, SELL, 130, 1), [(ACCEPTED, 0, 10, 0, 130, 1)]),
]


def test_day_state_has_each_accounts_open_orders_position_and_cash(tmp_path):
    write_logs(tmp_path / "s0", SCRIPT)
    st = cc.day_state([tmp_path / "s0"])
    assert st["open"] == [
        [7, 1, SYM, BUY, 100, 5, 3],  # 3 of 5 filled
        [7, 6, SYM, SELL, 121, 4, 0],  # order 5, replaced: new id, price
        [9, 10, SYM, SELL, 130, 1, 0],
    ]
    assert st["accounts"] == {
        "7": {"position": {str(SYM): 3}, "cash": {str(SYM): -300}},
        "8": {"position": {str(SYM): -3}, "cash": {str(SYM): 300}},
    }
    assert cc.open_counts(st) == {7: 2, 9: 1}


def test_a_filled_order_closes_and_a_trade_on_an_unknown_id_is_ignored(tmp_path):
    script = SCRIPT[:2] + [
        (new(11, 8, SELL, 100, 2), [(ACCEPTED, 0, 11, 0, 100, 2), (TRADE, SELL, 1, 11, 100, 2)]),
        (new(12, 8, SELL, 99, 1), [(ACCEPTED, 0, 12, 0, 99, 1), (TRADE, SELL, 777, 12, 99, 1)]),
    ]
    write_logs(tmp_path / "s0", script)
    st = cc.day_state([tmp_path / "s0"])
    assert st["open"] == []  # order 1 filled 3 + 2 of 5
    assert st["accounts"]["7"]["position"] == {str(SYM): 5}
    assert st["accounts"]["8"]["position"] == {str(SYM): -6}


def test_adopt_file_round_trips_and_names_only_the_given_accounts(tmp_path):
    write_logs(tmp_path / "s0", SCRIPT)
    st = cc.day_state([tmp_path / "s0"])
    n = cc.write_adopt(tmp_path / "adopt.txt", st, {7, 8})
    assert n == 2
    back = cc.read_adopt(tmp_path / "adopt.txt")
    assert set(back) == {7, 8}
    assert back[7]["open"] == [(1, SYM, BUY, 100, 5, 3), (6, SYM, SELL, 121, 4, 0)]
    assert back[7]["position"] == {SYM: 3} and back[7]["cash"] == {SYM: -300}
    assert back[8] == {"open": [], "position": {SYM: -3}, "cash": {SYM: 300}}
    # an account left out gets neither its orders nor its position lines
    assert cc.write_adopt(tmp_path / "only7.txt", st, {7}) == 2
    assert set(cc.read_adopt(tmp_path / "only7.txt")) == {7}
    (tmp_path / "bad.txt").write_text("X 7 1\n")
    with pytest.raises(ValueError, match="bad line"):
        cc.read_adopt(tmp_path / "bad.txt")


def test_new_order_counter_counts_whole_new_records_as_the_file_grows(tmp_path):
    p = tmp_path / "input.bin"
    msgs = [new(1, 7, BUY, 1, 1), Message(CANCEL, symbol=SYM, order_id=1), new(2, 7, BUY, 1, 1)]
    raw = b"".join(m.pack() for m in msgs)
    c = cc.NewOrderCounter([p, tmp_path / "missing.bin"])
    assert c.poll() == 0
    p.write_bytes(raw[:70])  # one whole record and part of the next
    assert c.poll() == 1
    p.write_bytes(raw)
    assert c.poll() == 2  # the cancel is not a New
    with p.open("ab") as f:
        f.write(new(3, 7, BUY, 1, 1).pack())
    assert c.poll() == 3


def test_rows_minus_leaves_each_accounts_own_segment():
    before = {"7": {"orders": 2, "accepted": 2, "rejected": 0, "fills": 1, "volume": 3}}
    rows = [
        {"account": 7, "orders": 5, "accepted": 4, "rejected": 1, "fills": 3, "volume": 9},
        {"account": 8, "orders": 1, "accepted": 1, "rejected": 0, "fills": 0, "volume": 0},
    ]
    assert cc.rows_minus(rows, before) == {
        7: {"orders": 3, "accepted": 2, "rejected": 1, "fills": 2, "volume": 6},
        8: {"orders": 1, "accepted": 1, "rejected": 0, "fills": 0, "volume": 0},
    }
    board = {"rows": rows}
    assert cc.board_counts(board)["8"] == {k: rows[1][k] for k in cc.ROW_KEYS}


def test_sync_waits_for_the_harness_and_records_how_long(tmp_path):
    s = cc.Sync(tmp_path)
    got = []
    t = threading.Thread(target=lambda: got.append(s.ready_then_go(timeout=5)))
    t.start()
    import os

    me = os.getpid()
    end = time.monotonic() + 5
    while not (tmp_path / f"ready.{me}").exists() and time.monotonic() < end:
        time.sleep(0.01)
    assert cc.barrier_done(tmp_path, "ready", [me], alive=lambda p: True)
    assert not cc.barrier_done(tmp_path, "stopped", [me], alive=lambda p: True)
    # a process that exited is not waited for, but it left without its line
    assert cc.barrier_done(tmp_path, "stopped", [me], alive=lambda p: False)
    assert cc.missing_phase(tmp_path, "stopped", [me]) == [me]
    assert cc.missing_phase(tmp_path, "ready", [me]) == []
    time.sleep(0.2)
    assert t.is_alive()  # still waiting for go
    (tmp_path / cc.GO).write_text("")
    t.join(5)
    assert got == [True] and s.record["go_wait_s"] >= 0.2
    assert s.stopped_then_drain(timeout=0.2) is False
    assert s.record["drain_timeout"] is True and (tmp_path / f"stopped.{me}").exists()


def test_missing_phase_names_each_process_without_its_line(tmp_path):
    for p in (11, 13):
        (tmp_path / f"stopped.{p}").write_text("")
    (tmp_path / "ready.12").write_text("")
    assert cc.missing_phase(tmp_path, "stopped", [11, 12, 13, 14]) == [12, 14]
    assert cc.missing_phase(tmp_path, "stopped", []) == []


def test_part_end_check_compares_own_open_orders_and_position_with_the_logs(tmp_path):
    write_logs(tmp_path / "s0", SCRIPT)
    st = cc.day_state([tmp_path / "s0"])
    # what the bots say, as their JSON rows give it (keys as strings or ints, zeros)
    own_open = {7: 2, 8: 0, 9: 1}
    own_pos = {7: {str(SYM): 3}, 8: {SYM: -3, SYM + 1: 0}, 9: {}}
    assert cc.part_end_mismatches(st, own_open, own_pos) == []
    # a bot that lost an adopted order, and one that lost its carried position
    got = cc.part_end_mismatches(st, own_open | {7: 1}, own_pos | {8: {}})
    assert got == [
        {"account": 7, "field": "open_orders", "self": 1, "log": 2},
        {"account": 8, "field": "position", "self": {}, "log": {str(SYM): -3}},
    ]
    # an account the logs never saw trade: its own position must be flat
    assert cc.part_end_mismatches(st, {}, {42: {SYM: 1}}) == [
        {"account": 42, "field": "position", "self": {str(SYM): 1}, "log": {}}
    ]


def test_the_close_counts_new_orders_under_day_orders_and_messages_otherwise():
    from types import SimpleNamespace as NS

    carry = {"messages": 700}
    # --day-orders: the day's New orders so far, whatever the part's messages
    assert close_count(NS(day_orders=50), lambda: 123, 9999, carry) == 123
    assert close_count(NS(day_orders=50), lambda: 123, None, None) == 123
    # messages: this part's plus what earlier parts carried (0 before Info answers)
    assert close_count(NS(day_orders=0), lambda: 123, 40, carry) == 740
    assert close_count(NS(day_orders=0), lambda: 123, 40, None) == 40
    assert close_count(NS(day_orders=0), lambda: 123, None, carry) == 0


def test_adopted_state_is_checked_against_the_carry(tmp_path):
    write_logs(tmp_path / "s0", SCRIPT)
    st = cc.day_state([tmp_path / "s0"])
    # account 7: order 1 (5, 3 filled) and order 6 (4): 2 orders, 6 remaining, +3
    right = {
        7: {"orders": 2, "remaining": 6, "position": {SYM: 3}},
        8: {"orders": 0, "remaining": 0, "position": {str(SYM): -3}},
        9: {"orders": 1, "remaining": 1, "position": {}},
        42: None,  # nothing carried, nothing adopted
    }
    assert cc.adopt_mismatches(st, right) == []
    for acct, wrong in [
        (7, {"orders": 2, "remaining": 9, "position": {SYM: 3}}),  # filled taken as 0
        (7, {"orders": 1, "remaining": 6, "position": {SYM: 3}}),  # an order lost, qty kept
        (8, None),  # position dropped
        (9, {"orders": 0, "remaining": 0, "position": {}}),  # order dropped
        (42, {"orders": 1, "remaining": 1, "position": {}}),  # adopted what is not its
    ]:
        got = cc.adopt_mismatches(st, right | {acct: wrong})
        assert [m["account"] for m in got] == [acct], (acct, got)


def test_ids_name_the_day_and_the_part_and_part_0_is_the_old_base():
    assert id_base(5, 0) == 5 << 40
    assert id_base(5, 1) == (5 << 40) | (1 << 38)
    assert id_base(5, 1) != id_base(5, 0) and id_base(5, 1) >> 40 == 5
    with pytest.raises(ValueError):
        id_base(1, 4)
    with pytest.raises(ValueError):
        id_base(256, 0)


def test_a_part_closes_at_its_share_of_the_day():
    assert [part_close_at(14_285_715, k, 2) for k in (0, 1)] == [7_142_858, 14_285_715]
    assert part_close_at(1000, 0, 1) == 1000


@pytest.mark.parametrize(
    ("kw", "match"),
    [
        ({"part": 2, "parts": 2}, "0 <= part < parts"),
        ({"parts": 5}, "parts <= 4"),
        ({"days": 2}, "--days 1"),
        ({"host_impl": "python"}, "--host-impl cpp"),
        ({"group_size": 1}, "--group-size"),
        ({"logroot": None}, "--logroot"),
    ],
)
def test_parts_need_one_day_compiled_hosts_and_kept_logs(kw, match):
    from argparse import Namespace

    a = Namespace(parts=2, part=0, days=1, host_impl="cpp", group_size=8, logroot="/x")
    for k, v in kw.items():
        setattr(a, k, v)
    with pytest.raises(SystemExit, match=match):
        check_parts(a)
    check_parts(Namespace(parts=1, part=0, days=3, host_impl="python", group_size=1, logroot=None))


def test_an_adopted_order_fills_from_the_drop_copy_and_moves_the_carried_position():
    acct = Account(7)
    acct.adopt([OpenOrder(1, SYM, BUY, 100, 5, 3)], {SYM: 3}, {SYM: -300})
    assert acct.apply(Event(TRADE, SELL, SYM, 1, 1, 777, 100, 2))
    assert acct.position[SYM] == 5 and acct.cash[SYM] == -500
    assert acct.fills == 1 and 1 not in acct.open_orders  # 3 + 2 of 5: done


class Quoter(Bot):
    name = "quoter"

    def __init__(self, account):
        super().__init__(account, seed=1)
        self.stopped = False

    def on_tick(self, ctx) -> None:
        pass

    def on_stop(self, ctx) -> None:
        self.stopped = True


@pytest.mark.parametrize("keep", [False, True])
def test_keep_orders_skips_on_stop(keep):
    r = BotRunner([], 1, keep_orders=keep)
    b = Quoter(1)
    r._stop.set()
    r._bot_thread(b, ctx=_NullCtx())
    assert b.stopped is not keep


class _NullCtx:
    pending_expiry_s = 6.0

    class state:  # noqa: N801
        @staticmethod
        def expire_pending(now, after):
            return 0

    now = 0.0
    log: list = []
