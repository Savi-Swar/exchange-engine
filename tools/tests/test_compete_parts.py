"""A competition day in two chained parts (compete-week --parts 2) against real shards.

Part 0 runs a short day's first half and stops with the bots' orders still resting;
part 1 restarts the shards with --resume on the same logs, the bots adopt what the
logs say their accounts hold, and the day goes on. Checked here: both parts are
incident-free with every bot's own counts equal to its segment of the log; orders
from part 0 trade in part 1 and those fills reconcile; the carry the logs give each
account equals the bot's own open orders at the boundary; the day's log replays
identically end to end; ids name their part; the merged day counts both parts once.
A carry whose logs do not replay, a part under another config and a part without a
carry all refuse to start.

`day_state` itself is checked against the reference book (refbook.py) on the
committed fixture flow, cancels and replaces included; that test needs no build.

The rest is skipped unless the gRPC build with sdk_bot_host exists (EXCHANGE_BUILD or
./build).
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from exchange_sdk import wire
from exchange_sdk.compete_carry import day_state
from exchange_sdk.compete_merge import merge
from exchange_sdk.compete_week import ACCOUNT_BASE, part_close_at, population
from exchange_sdk.leaderboard import compute
from exchange_sdk.wire import (
    C_SELF_TRADE,
    CANCEL,
    CANCELLED,
    NEW,
    REPLACE,
    TRADE,
    iter_events,
    iter_messages,
)
from test_fix_gateway_shutdown import BUILD

from exchange_tools import refbook
from exchange_tools import wire as tw

ROOT = Path(__file__).resolve().parents[2]
NEEDED = [
    BUILD / "src" / "server" / n for n in ("exchange_server", "fix_gateway", "md_ws_gateway")
] + [BUILD / "src" / "replay" / "replay", BUILD / "sdk" / "cpp" / "sdk_bot_host"]
needs_build = pytest.mark.skipif(
    not all(p.is_file() for p in NEEDED),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)
DAY, GW_BASE, BOTS = 3, 0xFF00, 12
# The day closes on New orders (--day-orders): part 0 at half of DAY_ORDERS, part 1 at
# all of it. --day-messages is far above what the day trades, so a close that ignored
# --day-orders would run to the time cap instead.
DAY_ORDERS = 40000
ARGS = ["--shards", "2", "--symbols", "4", "--bots", str(BOTS), "--days", "1",
        "--day-index", str(DAY), "--day-messages", "400000", "--day-seconds", "120",
        "--day-orders", str(DAY_ORDERS), "--target", "20000", "--host-impl", "cpp",
        "--parts", "2"]  # fmt: skip
STRATEGY = ("mm", "noise", "momo", "meanrev", "arb")


def test_day_state_matches_the_reference_book_on_the_fixture_flow(tmp_path):
    raw = (ROOT / "fixtures" / "flow_20k.bin").read_bytes()
    msgs = list(tw.iter_messages(raw))
    assert {m.kind for m in msgs} >= {tw.NEW, tw.CANCEL, tw.REPLACE}
    eng = refbook.RefEngine(max(m.symbol for m in msgs) + 1)
    for m in msgs:
        eng.apply(m)
    (tmp_path / "input.bin").write_bytes(raw)
    (tmp_path / "events.bin").write_bytes(b"".join(eng.out))
    st = day_state([tmp_path])
    got = {(o[0], o[1], o[2], o[3], o[4], o[5] - o[6], o[6]) for o in st["open"]}
    want = {
        (o.account, o.id, b.symbol, o.side, o.price, o.remaining, o.filled)
        for b in eng.books
        for o in b.orders.values()
    }
    assert len(want) > 1000 and got == want
    board = compute([tmp_path])
    for r in board["rows"]:
        pos = st["accounts"].get(str(r["account"]), {"position": {}})["position"]
        assert {k: v for k, v in pos.items() if v} == r["position"], r["account"]


def part(root: Path, k: int, out: Path, *extra: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "exchange_sdk.compete_week", "--build", str(BUILD), *ARGS,
         "--part", str(k), "--logroot", str(root), "--out", str(out), *extra],
        capture_output=True, text=True, timeout=600, check=False,
    )  # fmt: skip


@pytest.fixture(scope="module")
def day(tmp_path_factory):
    base = tmp_path_factory.mktemp("parts")
    root = base / "root"
    r0 = part(root, 0, base / "p0.json")
    assert r0.returncode == 0, r0.stdout[-3000:] + r0.stderr[-3000:]
    snap = base / "after-part0"  # what part 1's job downloads
    shutil.copytree(root, snap, ignore=shutil.ignore_patterns("day*", "sync-*"))
    r1 = part(root, 1, base / "p1.json")
    assert r1.returncode == 0, r1.stdout[-3000:] + r1.stderr[-3000:]
    p0, p1 = (json.loads((base / f"p{k}.json").read_text()) for k in (0, 1))
    return {"root": root, "snap": snap, "p0": p0, "p1": p1, "base": base}


@needs_build
def test_both_parts_reconcile_their_own_segment_and_the_day_replays(day):
    for k in ("p0", "p1"):
        r = day[k]
        assert r["incident_free"], r["incidents"]
        assert r["check"]["logs_replay_identically"]
        assert r["check"]["mismatches"] == [] and r["check"]["reconciled_accounts"] > 0
        assert r["config"]["parts"] == 2 and r["config"]["part"] == int(k[1])
        b = r["days"][0]["barrier"]
        assert b["processes"] > 0 and "go_after_s" in b and "drain_after_s" in b
    # part 0 hands its orders over and leaves the leaderboard to the day's last part
    p0, p1 = day["p0"], day["p1"]
    assert p0["leaderboard"] == [] and p1["leaderboard"]
    assert p0["carry"]["open_orders"] > 0
    # every gRPC bot's own open orders and position equal the logs' at both parts' ends
    assert p0["check"]["part_end_mismatches"] == []
    assert p1["check"]["part_end_mismatches"] == []
    # what each gRPC bot adopted (read back from its state) equals the carry
    assert p0["check"]["adopt_mismatches"] is None
    assert p1["check"]["adopt_mismatches"] == [] and p1["check"]["adopt_checked_accounts"] >= 5
    assert p1["days"][0]["adopted_orders"] > 0


@needs_build
def test_part_1_resumes_the_logs_and_counts_only_its_own_segment(day):
    root, p0, p1 = day["root"], day["p0"], day["p1"]
    carry = json.loads((day["snap"] / "carry.json").read_text())
    resumed = p1["days"][0]["resumed"]["shards"]
    for i, (m, e) in enumerate(carry["marks"]):
        assert f"resumed {m} messages, {e} events" in resumed[i]
    full = compute([root / "shard0", root / "shard1"])
    assert p0["messages"] + p1["messages"] == full["messages"]
    assert p0["trades"] + p1["trades"] == full["trades"]
    assert p0["new_orders"] + p1["new_orders"] == sum(r["orders"] for r in full["rows"])
    assert {r["account"]: r["pnl"] for r in p1["leaderboard"]} == {
        r["account"]: r["pnl"] for r in full["rows"]
    }
    week = merge([p0, p1], target=10, days=None, score="new_orders")
    assert week["incident_free"] and week["missing_days"] == []
    assert week["new_orders"] == p0["new_orders"] + p1["new_orders"]


@needs_build
def test_orders_left_by_part_0_trade_in_part_1_and_their_fills_reconcile(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    adopted = {(o[2], o[1]): o[0] for o in carry["state"]["open"]}
    fills, owners = 0, set()
    for i, (_m, e) in enumerate(carry["marks"]):
        tail = (day["root"] / f"shard{i}" / "events.bin").read_bytes()[e * 48 :]
        for t, _a, _r, sym, _s, id1, _id2, _p, _q in iter_events(tail):
            if t == TRADE and (sym, id1) in adopted:
                fills += 1
                owners.add(adopted[(sym, id1)])
    assert fills > 0, "no order from part 0 traded in part 1"
    # each owner that still ran in part 1 counted those fills itself: reconciled
    rec = {m["account"] for m in day["p1"]["check"]["mismatches"]}
    assert owners and not owners & rec


@needs_build
def test_each_part_has_its_own_order_ids(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    seen = {0: set(), 1: set()}
    for i, (m, _e) in enumerate(carry["marks"]):
        raw = (day["root"] / f"shard{i}" / "input.bin").read_bytes()
        for n, msg in enumerate(iter_messages(raw)):
            if msg.kind != NEW or msg.account < ACCOUNT_BASE:  # not the sizing probes
                continue
            k = 0 if n < m else 1
            top = msg.order_id >> 48
            if top == msg.account:  # an SDK client: day and part under the account
                assert (msg.order_id >> 40) & 0xFF == DAY and (msg.order_id >> 38) & 3 == k
                seen[k].add("sdk")
            elif top & 0xFF00 == GW_BASE:  # the FIX gateway: its id names the part
                assert top == GW_BASE | (1 + k), hex(msg.order_id)
                seen[k].add("fix")
    assert seen == {0: {"sdk", "fix"}, 1: {"sdk", "fix"}}


@needs_build
def test_a_carry_that_does_not_replay_refuses_to_start(day, tmp_path):
    root = tmp_path / "root"
    shutil.copytree(day["snap"], root)
    ev = bytearray((root / "shard1" / "events.bin").read_bytes())
    ev[-48 + 40] ^= 1  # the last event's qty
    (root / "shard1" / "events.bin").write_bytes(bytes(ev))
    r = part(root, 1, tmp_path / "p1.json")
    assert r.returncode != 0 and not (tmp_path / "p1.json").exists()
    assert "exited 3" in r.stderr and "--resume refused" in r.stderr, r.stderr[-2000:]
    # shard 0 resumed before shard 1 refused: it was stopped, not left running
    assert "resumed" in (root / "shard0.err").read_text()
    left = subprocess.run(["ps", "-axo", "command"], capture_output=True, text=True).stdout
    assert str(root) not in left


@needs_build
def test_a_part_under_another_config_or_without_a_carry_refuses(day, tmp_path):
    root = tmp_path / "root"
    shutil.copytree(day["snap"], root)
    r = part(root, 1, tmp_path / "p1.json", "--seed", "2")
    assert r.returncode != 0 and "written under another config" in r.stderr, r.stderr[-2000:]
    assert not list(root.glob("shard*.err")) or "resumed" not in (root / "shard0.err").read_text()
    empty = tmp_path / "empty"
    empty.mkdir()
    r = part(empty, 1, tmp_path / "p1.json")
    assert r.returncode != 0 and "carry.json (part 0 writes it)" in r.stderr, r.stderr[-2000:]


def news(raw: bytes, upto: int | None = None) -> list:
    return [m for m in list(iter_messages(raw))[:upto] if m.kind == NEW]


@needs_build
def test_each_part_closes_on_its_share_of_the_days_new_orders(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    shards = [day["root"] / f"shard{i}" / "input.bin" for i in range(2)]
    # the close counts every New record in the logs (the sizing probes' too)
    at_close = sum(
        len(news(f.read_bytes(), m)) for f, (m, _e) in zip(shards, carry["marks"], strict=True)
    )
    half = part_close_at(DAY_ORDERS, 0, 2)
    assert half == DAY_ORDERS // 2 and half <= at_close < DAY_ORDERS, at_close
    assert sum(len(news(f.read_bytes())) for f in shards) >= DAY_ORDERS
    for k in ("p0", "p1"):
        assert day[k]["days"][0]["ended_by"] == "new-order target", day[k]["days"][0]
        assert day[k]["config"]["day_orders"] == DAY_ORDERS


@needs_build
def test_each_parts_day_line_counts_its_own_segment(day):
    full = compute([day["root"] / "shard0", day["root"] / "shard1"])
    d0, d1 = day["p0"]["days"][0], day["p1"]["days"][0]
    assert d1["messages"] == day["p1"]["messages"] and d0["messages"] == day["p0"]["messages"]
    assert d0["messages"] + d1["messages"] == full["messages"]
    assert 0 < d1["new_orders"] < sum(r["orders"] for r in full["rows"])


@needs_build
def test_a_vanished_bot_stays_gone_after_the_boundary(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    van = {p["account"] for p in population(BOTS, 1) if p["kind"] == "vanish"}
    assert van and van <= set(carry["vanished"])
    assert not any((day["root"] / f"day{DAY}-part1" / f"{a}.json").exists() for a in van)
    for i, (m, _e) in enumerate(carry["marks"]):
        raw = (day["root"] / f"shard{i}" / "input.bin").read_bytes()
        assert not [x for x in news(raw)[len(news(raw, m)) :] if x.account in van]


def mtimes(d: Path, phase: str) -> dict[int, int]:
    return {int(f.name.split(".")[1]): f.stat().st_mtime_ns for f in d.glob(f"{phase}.*")}


@needs_build
def test_the_barrier_files_show_every_process_waited_for_every_other(day):
    """Read from the sync files, not from the books: every process in the barrier
    wrote ready.<pid> before the harness wrote `go`, and every process the close
    signalled wrote stopped.<pid> before it wrote `drain`."""
    for k in (0, 1):
        d = day["root"] / f"sync-part{k}"
        b = day[f"p{k}"]["days"][0]["barrier"]
        ready, stopped = mtimes(d, "ready"), mtimes(d, "stopped")
        assert len(ready) == b["processes"] > 0
        assert max(ready.values()) <= (d / "go").stat().st_mtime_ns
        assert b["signalled"] > 0 and len(stopped) == b["signalled"]
        assert set(stopped) <= set(ready)
        assert max(stopped.values()) <= (d / "drain").stat().st_mtime_ns


def acted_on_carry(day: dict) -> tuple[dict[tuple[int, int], int], dict[int, set[int]], set]:
    """Part 1 and part 0's carried orders: each carried order's owner; for each owner
    whose carried orders part 1 cancelled or replaced by id (a Cancel's order_id, a
    Replace's orig_order_id), the account fields of those rows; and the carried orders
    the engine closed on its own. Closed is read from part 1's events: Trade events
    on the order (its id as the maker) whose quantities sum to what the carry left
    open (qty - filled), or a Cancelled with reason self-trade.

    The log keeps no account on a Cancel (types.h Message: account is New only, and
    sdk_bot_host sends none), so a Cancel is attributed through its id: an SDK id
    lives in its owner's range (id >> 48 is the account). A bot cancels only ids its
    own state holds (bot_core.h OrderCtx::cancel), so a Cancel naming a carried id
    shows that some bot in part 1 held that order; which bot's state held it, the log
    does not say. A trade or a self-trade cancel is no act of a bot at all: an order
    rests in the book whether or not any bot adopted it."""
    carry = json.loads((day["snap"] / "carry.json").read_text())
    owner = {(o[2], o[1]): o[0] for o in carry["state"]["open"]}
    left = {(o[2], o[1]): o[5] - o[6] for o in carry["state"]["open"]}
    acted: dict[int, set[int]] = {}
    closed = set()
    for i, (m, e) in enumerate(carry["marks"]):
        raw = (day["root"] / f"shard{i}" / "input.bin").read_bytes()
        for msg in list(iter_messages(raw))[m:]:
            target = {CANCEL: msg.order_id, REPLACE: msg.orig_order_id}.get(msg.kind)
            if target is not None and (msg.symbol, target) in owner:
                acted.setdefault(owner[(msg.symbol, target)], set()).add(msg.account)
        tail = (day["root"] / f"shard{i}" / "events.bin").read_bytes()[e * 48 :]
        for t, aux, _r, sym, _s, id1, _id2, _p, q in iter_events(tail):
            if (sym, id1) not in owner:
                continue
            if t == TRADE:
                left[(sym, id1)] -= q
                if left[(sym, id1)] <= 0:
                    closed.add((sym, id1))
            elif t == CANCELLED and aux == C_SELF_TRADE:
                closed.add((sym, id1))
    return owner, acted, closed


def test_only_a_cancel_or_replace_of_a_carried_id_counts_as_acting_on_it(tmp_path):
    """acted_on_carry on a hand-made two-shard log, Cancels without an account as
    sdk_bot_host sends them. Acting: a part-1 Cancel of a carried id (on either shard)
    and a part-1 Replace of one. Not acting: a Cancel of one in part 0, a New reusing
    one, a Cancel of a carried id on another symbol, a self-trade-prevention cancel, a
    trade, and a Cancel of an id placed in part 1. Closed by the engine: the order
    self-trade prevention removed (part 1's first event), the one two trades filled,
    the one a single two-lot trade filled with the aggressor selling, and the one part
    0 had half filled whose other half part 1 filled; not the one a trade only partly
    filled, and not the one part 0's last event, a trade, partly filled before the
    carry (the carry's filled counts it)."""
    # shard 0, symbol 0: id -> (owner, qty, filled); 2 lots left on each
    carried0 = {11: (1002, 2, 0), 12: (1004, 2, 0), 13: (1006, 2, 0), 14: (1009, 2, 0),
                15: (1011, 2, 0), 16: (1011, 2, 0), 17: (1003, 5, 3), 18: (1008, 2, 0),
                19: (1007, 4, 2)}  # fmt: skip
    msgs0 = [wire.Message(NEW, symbol=0, order_id=i, account=a) for i, (a, *_) in carried0.items()]
    msgs0.append(wire.Message(CANCEL, symbol=0, order_id=13))  # part 0's, rejected: 13 stays
    m0 = len(msgs0)  # part 0 ends here
    msgs0 += [
        wire.Message(CANCEL, symbol=0, order_id=11),  # a carried id
        wire.Message(REPLACE, symbol=0, order_id=99, orig_order_id=12),
        wire.Message(CANCEL, symbol=2, order_id=13),  # 13 on another symbol: not carried
        wire.Message(NEW, symbol=0, order_id=98, account=1009),  # crosses 14: STP
        wire.Message(CANCEL, symbol=0, order_id=98),  # an id placed in part 1
        wire.Message(NEW, symbol=0, order_id=13, account=1006),  # a duplicate id: rejected
        wire.Message(NEW, symbol=0, order_id=97, account=1000, side=1),  # hits 15, 16, 18, 19
    ]
    evs0 = [wire.pack_event(wire.ACCEPTED, 0, 0, 0, i, 0, 0, 0) for i in carried0]
    evs0.append(wire.pack_event(wire.REJECTED, 0, 0, 0, 13, 0, 0, 0))
    evs0.append(wire.pack_event(TRADE, 1, 0, 0, 17, 96, 10, 3))  # part 0's last: 17 filled 3
    e0 = len(evs0)
    evs0 += [
        wire.pack_event(wire.CANCELLED, wire.C_SELF_TRADE, 0, 0, 14, 0, 0, 2),
        wire.pack_event(wire.CANCELLED, wire.C_USER, 0, 0, 11, 0, 0, 2),
        wire.pack_event(wire.REPLACED, 0, 0, 0, 12, 99, 10, 2),
        wire.pack_event(TRADE, 0, 0, 0, 15, 97, 10, 1),
        wire.pack_event(TRADE, 0, 0, 0, 15, 97, 10, 1),
        wire.pack_event(TRADE, 0, 0, 0, 16, 97, 10, 1),
        wire.pack_event(TRADE, 1, 0, 0, 18, 97, 10, 2),  # aux: the aggressor sold
        wire.pack_event(TRADE, 0, 0, 0, 19, 97, 10, 2),  # 19's last 2 of 4 lots
    ]
    # shard 1, symbol 1: one carried order, cancelled in part 1
    msgs1 = [wire.Message(NEW, symbol=1, order_id=21, account=1005)]
    evs1 = [wire.pack_event(wire.ACCEPTED, 0, 1, 0, 21, 0, 0, 0)]
    m1, e1 = len(msgs1), len(evs1)
    msgs1.append(wire.Message(CANCEL, symbol=1, order_id=21))
    evs1.append(wire.pack_event(wire.CANCELLED, wire.C_USER, 1, 0, 21, 0, 0, 2))
    root = tmp_path / "root"
    for k, (msgs, evs) in enumerate(((msgs0, evs0), (msgs1, evs1))):
        (root / f"shard{k}").mkdir(parents=True)
        (root / f"shard{k}" / "input.bin").write_bytes(b"".join(x.pack() for x in msgs))
        (root / f"shard{k}" / "events.bin").write_bytes(b"".join(evs))
    # [account, id, symbol, side, price, qty, filled]
    open_ = [[a, i, 0, 0, 10, q, f] for i, (a, q, f) in carried0.items()]
    open_.append([1005, 21, 1, 0, 10, 2, 0])
    carry = {"marks": [[m0, e0], [m1, e1]], "state": {"open": open_}}
    (root / "carry.json").write_text(json.dumps(carry))
    assert {x.account for x in msgs0 + msgs1 if x.kind in (CANCEL, REPLACE)} == {0}
    owner, acted, closed = acted_on_carry({"snap": root, "root": root})
    assert owner == {(0, i): a for i, (a, *_) in carried0.items()} | {(1, 21): 1005}
    assert acted == {1002: {0}, 1004: {0}, 1005: {0}}
    assert closed == {(0, 14), (0, 15), (0, 18), (0, 19)}


@needs_build
def test_strategy_bots_keep_their_orders_across_the_boundary_and_act_on_them(day):
    """The carry is not only the vanisher's orders (it never cancels): the strategy
    bots that run in part 1 left orders resting, and for each of them part 1
    cancelled or replaced one of its carried orders by id. A Cancel carries no account
    (see acted_on_carry), so what this shows is that some bot in part 1 held the order:
    with adoption dropped no bot holds one and this fails, and so it does when a bot
    holds an order it cannot cancel. Whose state holds it, and how many orders each bot
    adopted, is part 1's read-back (adopt_mismatches, asserted in
    test_both_parts_reconcile_their_own_segment_and_the_day_replays), which compares
    counts, remaining and position per account, not ids: two accounts that swapped
    equal numbers of orders would pass both. (With adoption dropped, part 1 exits 1 and
    the day fixture fails first; the fill assertion this replaced passed on that day.)

    Why each one must act: every strategy kind runs in sdk_bot_host (--parts needs
    --host-impl cpp and --group-size >= 2), and in the day's last part (no
    --keep-orders) each bot's thread ends with on_stop, which is Bot's cancel_all over
    the open orders its state holds, the adopted ones included (bot_host.cpp
    bot_thread, bot_core.h Bot::on_stop and Ctx::cancel_all). A market maker cancels
    them sooner, on its first tick (its last mid starts empty). momo, meanrev and arb
    send IOC orders only and never hold one. A bot is not required to act when the
    engine closed every one of its carried orders first (filled, or removed by
    self-trade prevention): it has nothing left to cancel. At least one holder must
    remain required, or the test would pass on nothing.

    Known ways it could fail that are not adoption: OrderCtx::cancel skips a cancel
    over the bot's rate limit (--rate-limit, 1,000 orders/s per bot by default; a
    market maker sends at most 4 symbols x 8 messages per 50 ms tick, --tick-ms 50,
    so at most 640/s, and its cancel_all adds about 16), and a Cancel whose gRPC call
    throws before it reaches the shard leaves no row in the log (a venue failure).

    A strategy fill is not asserted. It has two channels, both timing races: a market
    maker's carried quote trades only if an order hits it before the maker's first tick
    (DESIGN, "A day in parts"), and a noise trader's carried rest, 1 to 5 ticks off part
    0's mid, trades only if part 1's prices reach it. Neither fired in 6 of 226
    attempts at aa62a69 (offload runs 51619103156 and 51628053684); the vanisher's
    carried orders traded in all 226. A carried fill is asserted on every owner
    together, in test_orders_left_by_part_0_trade_in_part_1_and_their_fills_reconcile."""
    kind = {p["account"]: p["kind"] for p in population(BOTS, 1)}
    owner, acted, closed = acted_on_carry(day)
    held = {a for a in owner.values() if kind.get(a) in STRATEGY}
    assert len(held) >= 2, sorted((a, kind.get(a)) for a in set(owner.values()))
    must = {a for k, a in owner.items() if kind.get(a) in STRATEGY and k not in closed}
    assert must, "the engine closed every strategy bot's carried orders: nothing to check"
    assert must <= set(acted), {a: kind[a] for a in must - set(acted)}
    # the rows are as the hand-made log writes them: sdk_bot_host's carry no account
    assert {x for a in must for x in acted[a]} == {0}, {a: acted[a] for a in must}


@needs_build
@pytest.mark.parametrize("field,value", [("part", 1), ("day", DAY + 1)])
def test_a_carry_from_another_part_or_day_refuses(day, tmp_path, field, value):
    root = tmp_path / "root"
    shutil.copytree(day["snap"], root)
    c = json.loads((root / "carry.json").read_text())
    c[field] = value
    (root / "carry.json").write_text(json.dumps(c))
    for f in root.glob("shard*.err"):  # part 0's
        f.unlink()
    r = part(root, 1, tmp_path / "p1.json")
    assert r.returncode != 0 and f"carry.json is day {c['day']} part {c['part']}" in r.stderr, (
        r.stderr[-2000:]
    )
    assert not list(root.glob("shard*.err"))  # refused before any shard started


@needs_build
def test_the_days_last_part_does_not_keep_its_orders(day):
    """Only a part before the last keeps its orders: at the day's end every bot that
    ran in part 1 cancelled, so what still rests is the vanisher's (it left in part 0
    without cancelling, as on any day)."""
    kind = {p["account"]: p["kind"] for p in population(BOTS, 1)}
    end = day_state([day["root"] / "shard0", day["root"] / "shard1"])
    assert {kind.get(o[0], "probe") for o in end["open"]} <= {"vanish"}, end["open"][:5]
    carry = json.loads((day["snap"] / "carry.json").read_text())
    assert {kind.get(o[0]) for o in carry["state"]["open"]} - {"vanish"}  # part 0 kept some
