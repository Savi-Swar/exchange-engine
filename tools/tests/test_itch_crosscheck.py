"""The C++ ITCH handler against the Python converter (itch_crosscheck.py).

Every message is built by hand with test_itch.Feed (the spec's offsets, junk in the
fields neither side should read); no market data is read or stored. Needs the C++
build: build/src/itch/itch_handler, or EXCHANGE_ITCH_HANDLER.
"""

from __future__ import annotations

import copy
import json
import os
import random
import shutil
import subprocess
from pathlib import Path

import pytest
from test_itch import Feed, write_input

from exchange_tools import itch
from exchange_tools import itch_crosscheck as xc

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def handler_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_HANDLER")
    cands = [Path(env)] if env else []
    cands += [REPO / "build" / "src" / "itch" / "itch_handler"]
    for c in cands:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    found = shutil.which("itch_handler")
    if found:
        return Path(found)
    pytest.skip("itch_handler not built (set EXCHANGE_ITCH_HANDLER or build into ./build)")


def hand_feed() -> list[bytes]:
    """Every book message kind, on a chosen and an unchosen stock, with the cases the
    converter treats specially (off-tick and out-of-range prices, replaces into and out of
    the range, same-price smaller replace, executions over the shares left)."""
    f = Feed()
    m = [f.directory(1, "AAA"), f.directory(2, "BBB"), f.directory(3, "ZZZ")]
    m += [
        f.add(1, 10, "B", 100, "AAA", 10000),
        f.add(1, 11, "B", 200, "AAA", 10000),
        f.add(1, 12, "S", 300, "AAA", 10100),
        f.add(1, 13, "S", 50, "AAA", 10150),  # off the cent tick
        f.add(1, 14, "S", 70, "AAA", 7_000_000),  # $700: above the engine's range
        f.add(2, 20, "B", 10, "BBB", 50000, mpid="ABCD"),
        f.add(3, 30, "B", 10, "ZZZ", 50000),  # a stock not chosen
        f.executed(1, 10, 40),
        f.executed_px(1, 12, 300, 10099, "N"),
        f.cancel(1, 11, 50),
        f.replace(1, 10, 15, 30, 10000),  # same price, smaller: to the back
        f.replace(1, 13, 16, 50, 10200),  # off-tick to on-tick: now represented
        f.replace(1, 11, 17, 150, 10133),  # on-tick to off-tick
        f.executed(2, 20, 25),  # more than is left
        f.delete(3, 30),
        f.delete(1, 999),  # unknown reference
        f.other("P", 1),
        f.other("N", 2),
        f.add(1, 18, "B", 10, "AAA", 9900),
        f.delete(1, 18),
    ]
    return m


def test_hand_built_feed_agrees_at_every_message(tmp_path, handler_bin):
    src = write_input(tmp_path, hand_feed())
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA", "BBB"], every=1)
    assert res["equal"], res["differences_shown"]
    assert res["checkpoints"] == res["messages"] == 23
    assert res["anomalies"]["unknown_ref D"] == {"python_chosen": 1, "cpp_all": 1, "ok": True}
    assert res["anomalies"]["exec_exceeds_remaining"]["python_chosen"] == 1


def test_gzip_input_and_a_message_limit(tmp_path, handler_bin):
    src = write_input(tmp_path, hand_feed(), gz=True)
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA"], every=4, max_messages=13)
    assert res["equal"], res["differences_shown"]
    assert res["messages"] == 13
    assert res["checkpoints"] == 4  # 4, 8, 12, 13


def test_the_digest_sees_queue_order(tmp_path, handler_bin):
    """Same orders, same shares, two queue orders: only the digest differs."""
    f = Feed()
    a = [
        f.directory(1, "AAA"),
        f.add(1, 1, "B", 100, "AAA", 10000),
        f.add(1, 2, "B", 100, "AAA", 10000),
    ]
    b = [a[0], a[2], a[1]]
    pa = write_input(tmp_path, a, name="a.itch")
    pb = write_input(tmp_path, b, name="b.itch")
    py_cps, py_stats = xc.python_checkpoints(str(pa), ["AAA"], 10, 100, None)
    cpp = xc.cpp_checkpoints(str(handler_bin), str(pb), ["AAA"], 10, 100, None)
    res = xc.compare(py_cps, py_stats, cpp)
    assert not res["equal"]
    fields = {d["field"] for d in res["differences_shown"]}
    assert "digest" in fields
    assert fields <= {"digest", "first_timestamp_ns", "last_timestamp_ns"}


def test_a_dropped_message_is_found(tmp_path, handler_bin):
    msgs = hand_feed()
    full = write_input(tmp_path, msgs, name="full.itch")
    cut = write_input(tmp_path, msgs[:10] + msgs[11:], name="cut.itch")  # drop one add
    py_cps, py_stats = xc.python_checkpoints(str(full), ["AAA", "BBB"], 5, 100, None)
    cpp = xc.cpp_checkpoints(str(handler_bin), str(cut), ["AAA", "BBB"], 5, 100, None)
    assert not xc.compare(py_cps, py_stats, cpp)["equal"]


def test_random_flow_on_three_stocks(tmp_path, handler_bin):
    rnd = random.Random(5)
    f = Feed()
    tickers = ["AAA", "BBB", "CCC"]
    msgs = [f.directory(i + 1, t) for i, t in enumerate(tickers)]
    live: dict[int, list] = {}  # ref -> [locate, side, shares]
    ref = 1
    for _ in range(4000):
        loc = rnd.randint(1, 3)
        op = rnd.random()
        mine = [r for r, o in live.items() if o[0] == loc]
        if op < 0.4 or not mine:
            side = rnd.choice("BS")
            # cents near 100.00, a few sub-penny and a few above the engine's range
            px = (
                (1_000_000 + (rnd.randint(-20, 20) * 100))
                if rnd.random() < 0.95
                else rnd.choice([1_000_037, 7_000_000])
            )
            shares = rnd.randint(1, 500)
            msgs.append(f.add(loc, ref, side, shares, tickers[loc - 1], px))
            live[ref] = [loc, side, shares]
            ref += rnd.randint(1, 3)
            continue
        r = rnd.choice(mine)
        o = live[r]
        if op < 0.6:
            msgs.append(f.delete(loc, r))
            del live[r]
        elif op < 0.75:
            sh = rnd.randint(1, o[2] + 10)
            msgs.append(
                f.executed(loc, r, sh) if rnd.random() < 0.7 else f.executed_px(loc, r, sh, 1, "Y")
            )
            o[2] -= sh
            if o[2] <= 0:
                del live[r]
        elif op < 0.85:
            sh = rnd.randint(1, o[2])
            msgs.append(f.cancel(loc, r, sh))
            o[2] -= sh
            if o[2] == 0:
                del live[r]
        else:
            px = 1_000_000 + rnd.randint(-20, 20) * 100
            sh = rnd.randint(1, 500)
            msgs.append(f.replace(loc, r, ref, sh, px))
            del live[r]
            live[ref] = [loc, o[1], sh]
            ref += 1
    src = write_input(tmp_path, msgs)
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA", "CCC"], every=97)
    assert res["equal"], res["differences_shown"]
    assert res["checkpoints"] == len(msgs) // 97 + (1 if len(msgs) % 97 else 0)


def test_a_ticker_not_in_the_file_is_not_a_pass(tmp_path, handler_bin):
    # All zeros on both sides would compare equal; the check must refuse it.
    src = write_input(tmp_path, hand_feed())
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["NOPE"], every=5)
    assert not res["equal"]
    assert res["orders_compared"] == 0


def test_a_replace_to_zero_shares_agrees(tmp_path, handler_bin):
    # The converter counts it as zero_shares U, the handler as replace_to_zero.
    f = Feed()
    m = [f.directory(1, "AAA"), f.add(1, 1, "B", 100, "AAA", 10050)]  # off tick
    m += [f.add(1, 2, "S", 100, "AAA", 10100), f.replace(1, 1, 3, 0, 10000)]
    src = write_input(tmp_path, m)
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA"], every=1)
    assert res["equal"], res["differences_shown"]
    assert res["anomalies"]["zero_shares U"]["ok"]


# --- The comparer itself: each check alone must turn a difference into DIFFERENT.
# One real, equal pair of results from the hand feed; each test changes one field.


@pytest.fixture
def equal_pair(tmp_path, handler_bin):
    src = write_input(tmp_path, hand_feed())
    py_cps, py_stats = xc.python_checkpoints(str(src), ["AAA", "BBB"], 5, 100, None)
    cpp = xc.cpp_checkpoints(str(handler_bin), str(src), ["AAA", "BBB"], 5, 100, None)
    assert xc.compare(py_cps, py_stats, cpp)["equal"]
    return py_cps, py_stats, cpp


def differs(py_cps, py_stats, cpp) -> set[str]:
    res = xc.compare(py_cps, py_stats, cpp)
    assert not res["equal"]
    return {d["field"] for d in res["differences_shown"]}


def test_unrepresented_count_is_compared(equal_pair):
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["checkpoints"][1]["unrepresented_orders"] += 1
    assert differs(py_cps, py_stats, cpp) == {"unrepresented_orders"}


def test_checkpoint_positions_are_compared(equal_pair):
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["checkpoints"][0]["messages"] += 1
    assert "messages" in differs(py_cps, py_stats, cpp)
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["checkpoints"].pop()
    assert "messages" in differs(py_cps, py_stats, cpp)


def test_per_type_counts_are_compared_both_ways(equal_pair):
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["counters"]["by_type"]["A"] += 1
    assert differs(py_cps, py_stats, cpp) == {"type A"}
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["counters"]["by_type"]["Q"] = 1  # a type only the handler saw
    assert differs(py_cps, py_stats, cpp) == {"type Q"}
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    py_stats["itch_types"]["Q"] = 1  # a type only the converter saw
    assert differs(py_cps, py_stats, cpp) == {"type Q"}


@pytest.mark.parametrize("field", ["first_timestamp_ns", "last_timestamp_ns", "messages"])
def test_whole_file_fields_are_compared(equal_pair, field):
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["counters"][field] += 1
    assert field in differs(py_cps, py_stats, cpp)


def test_anomaly_rule(equal_pair):
    # The converter's count over its stocks may not exceed the handler's over all.
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    py_stats["skipped"]["unknown_ref"]["D"] = 2  # handler saw 1
    assert differs(py_cps, py_stats, cpp) == {"unknown_ref D"}
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["counters"]["unknown_ref"]["D"] = 3  # more on the handler's side is fine
    assert xc.compare(py_cps, py_stats, cpp)["equal"]
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    py_stats["notes"]["exec_exceeds_remaining"] = 2  # handler saw 1
    assert differs(py_cps, py_stats, cpp) == {"exec_exceeds_remaining"}
    py_cps, py_stats, cpp = copy.deepcopy(equal_pair)
    cpp["counters"]["exec_exceeds_remaining"] = 0  # converter 1, handler none
    assert differs(py_cps, py_stats, cpp) == {"exec_exceeds_remaining"}


def test_no_adds_guard_alone(tmp_path, handler_bin):
    # QQQ is in the directory but never trades; AAA has live orders at every checkpoint.
    f = Feed()
    m = [f.directory(1, "AAA"), f.directory(2, "QQQ"), f.add(1, 1, "B", 100, "AAA", 10000)]
    src = write_input(tmp_path, m)
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA", "QQQ"], every=1)
    assert res["orders_compared"] > 0
    assert not res["equal"]
    assert {d["where"] for d in res["differences_shown"]} == {"stocks"}


def test_nothing_compared_guard_alone(tmp_path, handler_bin):
    # AAA trades, but every order is off the cent: nothing reaches the digest.
    f = Feed()
    m = [f.directory(1, "AAA"), f.add(1, 1, "B", 100, "AAA", 10050)]
    src = write_input(tmp_path, m)
    res = xc.crosscheck(str(src), str(handler_bin), symbols=["AAA"], every=1)
    assert res["orders_compared"] == 0
    assert not res["equal"]
    assert {d["where"] for d in res["differences_shown"]} == {"checkpoints"}


def wrapper(tmp_path: Path, body: str) -> Path:
    w = tmp_path / "fake_handler.sh"
    w.write_text("#!/bin/sh\n" + body + "\n")
    w.chmod(0o755)
    return w


def test_cli_exits_2_when_different(tmp_path, handler_bin):
    msgs = hand_feed()
    full = write_input(tmp_path, msgs, name="full.itch")
    cut = write_input(tmp_path, msgs[:10] + msgs[11:], name="cut.itch")
    # The handler sees the file with one add dropped.
    w = wrapper(tmp_path, f'shift; exec "{handler_bin}" "{cut}" "$@"')
    out = tmp_path / "r.json"
    args = [str(full), "--handler", str(w), "--symbols", "AAA,BBB", "--every", "5"]
    assert xc.main([*args, "--out", str(out)]) == 2
    assert json.loads(out.read_text())["equal"] is False
    assert xc.main([str(full), "--handler", str(handler_bin), "--symbols", "AAA,BBB"]) == 0


def test_a_failing_handler_is_an_error(tmp_path):
    src = write_input(tmp_path, hand_feed())
    w = wrapper(tmp_path, "echo boom >&2; exit 3")
    with pytest.raises(itch.ItchError, match="exited 3"):
        xc.cpp_checkpoints(str(w), str(src), ["AAA"], 5, 100, None)
    assert xc.main([str(src), "--handler", str(w), "--symbols", "AAA"]) == 1


def test_handler_top_ranks_by_most_adds(tmp_path, handler_bin):
    # AAA has 3 adds, BBB 1: --top 1 keeps AAA's book and counts BBB's add untracked.
    f = Feed()
    m = [f.directory(1, "AAA"), f.directory(2, "BBB")]
    m += [f.add(1, r, "B", 100, "AAA", 10000) for r in (1, 2, 3)]
    m += [f.add(2, 4, "S", 100, "BBB", 10000)]
    src = write_input(tmp_path, m)
    out = tmp_path / "h.json"
    r = subprocess.run(
        [str(handler_bin), str(src), "--top", "1", "--repeat", "1", "--json", str(out)],
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, r.stderr
    doc = json.loads(out.read_text())
    assert doc["tracked"] == {
        "stocks": 1,
        "how": "top",
        "select_seconds": doc["tracked"]["select_seconds"],
    }
    assert doc["counters"]["untracked"] == 1
    assert doc["end_state"]["live_orders"] == 3
    assert doc["build"]["type"] and doc["build"]["compiler"]
    assert len(doc["warmup_runs"]) == 0 and len(doc["runs"]) == 1


def test_handler_exits_2_when_runs_disagree(tmp_path, handler_bin):
    src = write_input(tmp_path, hand_feed())
    cmd = [str(handler_bin), str(src), "--repeat", "2", "--json", str(tmp_path / "h.json")]
    assert subprocess.run(cmd, capture_output=True).returncode == 0
    env = {**os.environ, "ITCH_TEST_DISAGREE": "1"}  # the handler's test hook
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    assert r.returncode == 2, r.stderr
    assert json.loads((tmp_path / "h.json").read_text())["runs_agree"] is False


def test_handler_keeps_the_warm_up_pass_out_of_the_timed_runs(tmp_path, handler_bin):
    # DESIGN.md 19: each process's warm-up pass is reported apart and not in the figures.
    src = write_input(tmp_path, hand_feed())
    out = tmp_path / "h.json"
    cmd = [str(handler_bin), str(src), "--warmup", "1", "--repeat", "2", "--json", str(out)]
    r = subprocess.run(cmd, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    doc = json.loads(out.read_text())
    assert len(doc["runs"]) == 2 and len(doc["warmup_runs"]) == 1
    assert doc["config"]["warmup"] == 1 and doc["config"]["repeat"] == 2


def test_handler_facts_counts_only_spans_over_65536_cents(tmp_path, handler_bin):
    # AAA spans exactly 65,536 cents (fits the engine's window, not counted), BBB 65,537
    # through a replace (counted), CCC has one off-penny price.
    f = Feed()
    m = [f.directory(1, "AAA"), f.directory(2, "BBB"), f.directory(3, "CCC")]
    m += [f.add(1, 5, "B", 100, "AAA", 10000), f.add(1, 3, "S", 100, "AAA", 10000 + 6553600)]
    m += [f.add(2, 7, "B", 100, "BBB", 10000), f.replace(2, 7, 9, 100, 10000 + 6553700)]
    m += [f.add(3, 8, "B", 100, "CCC", 10050)]
    src = write_input(tmp_path, m)
    out = tmp_path / "facts.json"
    r = subprocess.run([str(handler_bin), str(src), "--facts", str(out)], capture_output=True)
    assert r.returncode == 0, r.stderr
    assert json.loads(out.read_text()) == {
        "messages": 8,
        "orders_created": 5,
        "add_orders": 4,
        "ref_min": 3,
        "ref_max": 9,
        "refs_lower_than_previous": 2,
        "stocks_with_prices": 3,
        "price_span_cents_p50": 65536,
        "price_span_cents_p99": 65536,
        "stocks_span_over_65536_cents": 1,
        "orders_off_penny": 1,
    }
