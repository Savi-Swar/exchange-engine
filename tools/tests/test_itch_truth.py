"""itch-truth: the join of the handler's executions with the converter's takers and the
engine's event log, and the classes of the engine's disagreements (DESIGN.md 19).

Every message and record is built by hand; no market data. The end-to-end test runs
the real converter, the Python reference engine and the C++ handler on a hand feed;
the others pack takers, events and handler executions directly.
"""

from __future__ import annotations

import json
import os
import shutil
import struct
from pathlib import Path

import pytest
from test_itch import Feed, replay, write_input

from exchange_tools import itch
from exchange_tools import itch_truth as tr
from exchange_tools import wire as w

REPO = Path(__file__).resolve().parents[2]
TRADE, CANCELLED, REPLACED = itch._EV_TRADE, itch._EV_CANCELLED, tr._EV_REPLACED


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


def files(tmp_path, takers, events, seq):
    """takers: (taker, maker, shares); events: (type, id1, id2, qty); seq: (front, shares)."""
    t, e, s = tmp_path / "t.bin", tmp_path / "e.bin", tmp_path / "s.bin"
    t.write_bytes(b"".join(itch.TAKER.pack(*x) for x in takers))
    e.write_bytes(
        b"".join(
            itch._EVENT.pack(typ, 0, 0, 0, k, a, b, 0, q) for k, (typ, a, b, q) in enumerate(events)
        )
    )
    s.write_bytes(b"".join(tr.SEQ.pack(front, 2, 1, sh) for front, sh in seq))
    return t, e, s


TAKERS = [(100, 1, 10), (101, 5, 10), (102, 8, 10), (103, 9, 10), (104, 12, 10), (105, 13, 10)]
SEQ = [(0, 10), (1, 10), (1, 10), (1, 10), (1, 10), (1, 10)]


def events(replace_first: bool) -> list[tuple]:
    rep = [(REPLACED, 1, 5, 10)]  # engine Replace of maker 1 (tainted by taker 100) -> 5
    ev = [(TRADE, 2, 100, 10)]  # taker 100 fills maker 2, not 1: other_only
    ev += rep if replace_first else []
    ev += [(TRADE, 6, 101, 10)]  # taker 101 names 5: tainted only if the replace came first
    ev += [] if replace_first else rep
    ev += [(TRADE, 7, 50, 10)]  # a trade with no IOC taker (50 is not a taker): taints 7 and 50
    ev += [(TRADE, 7, 102, 10)]  # taker 102 fills 7: knock_on
    ev += [(TRADE, 11, 103, 10)]  # taker 103 fills 11: nothing touched it: other
    ev += [(TRADE, 12, 104, 10)]  # exact
    ev += [(CANCELLED, 105, 0, 10)]  # taker 105 unfilled; maker 13 untouched: other
    return ev


def test_each_disagreement_is_direct_knock_on_or_other_in_event_order(tmp_path):
    t, e, s = files(tmp_path, TAKERS, events(replace_first=True), SEQ)
    j = tr.engine_join(tr.read_seq(s), t, e)
    assert j["kinds"] == {"exact": 1, "other_only": 4, "split_or_partial": 0, "unfilled": 1}
    assert j["kinds"] == itch.agreement(t, e)["kinds"]
    assert j["disagreed"] == 5
    assert j["disagreement_classes"] == {"direct": 1, "knock_on": 2, "other": 2}
    assert j["handler_front_by_engine_kind"] == {
        "front": {"exact": 1, "other_only": 3, "split_or_partial": 0, "unfilled": 1},
        "not_front": {"exact": 0, "other_only": 1, "split_or_partial": 0, "unfilled": 0},
    }
    # The replace after taker 101's fill does not reach back: 101 becomes other.
    t, e, s = files(tmp_path, TAKERS, events(replace_first=False), SEQ)
    j = tr.engine_join(tr.read_seq(s), t, e)
    assert j["disagreement_classes"] == {"direct": 1, "knock_on": 1, "other": 3}


# One case per rule of "touched": each class below flips if its rule is dropped or widened.
TOUCH_TAKERS = [
    (200, 50, 10),
    (300, 31, 10),
    (301, 32, 10),
    (302, 31, 10),
    (400, 41, 10),
    (500, 51, 10),
    (600, 61, 10),
]
TOUCH_EVENTS = [
    (TRADE, 7, 50, 10),  # no IOC taker: touches its maker 7 AND its aggressor 50
    (TRADE, 60, 200, 10),  # 200 named 50, the aggressor above: knock_on
    (TRADE, 32, 300, 10),  # 300 named 31, filled 32, neither touched: other
    (TRADE, 33, 301, 10),  # 301 named 32, which 300 filled: knock_on (a disagreer's fill)
    (TRADE, 34, 302, 10),  # 302 named 31, which 300 named: knock_on (a disagreer's maker)
    (REPLACED, 40, 41, 10),  # a Replace of an untouched order touches nothing
    (TRADE, 42, 400, 10),  # 400 named 41, the replacement: other
    (TRADE, 51, 500, 5),  # 500 named 51: 5 shares from it,
    (TRADE, 52, 500, 5),  # 5 from 52: split_or_partial, other
    (CANCELLED, 600, 0, 10),  # 600 named 61 and filled nothing: unfilled, placed here
    (TRADE, 61, 70, 10),  # 61 is touched only after 600's place: 600 stays other
]


def test_each_rule_of_touched_decides_a_class(tmp_path):
    t, e, s = files(tmp_path, TOUCH_TAKERS, TOUCH_EVENTS, [(1, 10)] * len(TOUCH_TAKERS))
    j = tr.engine_join(tr.read_seq(s), t, e)
    assert j["kinds"] == {"exact": 0, "other_only": 5, "split_or_partial": 1, "unfilled": 1}
    assert j["kinds"] == itch.agreement(t, e)["kinds"]
    assert j["disagreement_classes"] == {"direct": 0, "knock_on": 3, "other": 4}


def test_a_direct_case_the_engine_got_right_is_not_a_disagreement(tmp_path):
    t, e, s = files(tmp_path, [(100, 1, 10)], [(TRADE, 1, 100, 10)], [(0, 10)])
    j = tr.engine_join(tr.read_seq(s), t, e)
    assert j["disagreement_classes"] == {"direct": 0, "knock_on": 0, "other": 0}
    assert j["handler_front_by_engine_kind"]["not_front"]["exact"] == 1


def test_the_join_refuses_files_that_do_not_pair_up(tmp_path):
    t, e, s = files(tmp_path, TAKERS, events(True), SEQ[:-1])
    with pytest.raises(itch.ItchError, match="6 takers but 5 handler executions"):
        tr.engine_join(tr.read_seq(s), t, e)
    t, e, s = files(tmp_path, TAKERS, events(True), [*SEQ[:-1], (1, 11)])
    with pytest.raises(itch.ItchError, match="pair 5: taker of 10 shares, execution of 11"):
        tr.engine_join(tr.read_seq(s), t, e)
    s.write_bytes(s.read_bytes()[:-1])
    with pytest.raises(itch.ItchError, match="not a whole number of executions"):
        tr.read_seq(s)


def test_the_join_refuses_a_torn_takers_or_events_file(tmp_path):
    t, e, s = files(tmp_path, TAKERS, events(True), SEQ)
    t.write_bytes(t.read_bytes()[:-1])
    with pytest.raises(itch.ItchError, match="not a whole number of taker records"):
        tr.engine_join(tr.read_seq(s), t, e)
    t, e, s = files(tmp_path, TAKERS, events(True), SEQ)
    e.write_bytes(e.read_bytes()[:-1])
    with pytest.raises(itch.ItchError, match="ends inside an event"):
        tr.engine_join(tr.read_seq(s), t, e)


def test_end_to_end_converter_engine_and_handler(tmp_path, handler_bin):
    # AAA: ref 11 executes a cent above its displayed bid, behind ref 10 (an order ranked
    # at a better, non-displayed price). The engine, which knows displayed prices only,
    # fills ref 10 instead (direct). When Nasdaq then executes ref 10, first in the
    # handler's book, the engine's ref 10 is gone and it fills ref 11 (knock_on).
    # BBB: an ordinary execution, exact; then a C above a displayed offer (short of the
    # display for a sell), first in its queue: exact.
    f = Feed()
    msgs = [f.directory(1, "AAA"), f.directory(2, "BBB")]
    msgs += [f.add(1, 10, "B", 100, "AAA", 100_000), f.add(1, 11, "B", 100, "AAA", 100_000)]
    msgs += [f.executed_px(1, 11, 100, 100_100)]
    msgs += [f.executed(1, 10, 100)]
    msgs += [f.add(2, 20, "S", 50, "BBB", 200_000), f.executed(2, 20, 50)]
    msgs += [f.add(2, 21, "S", 50, "BBB", 200_000), f.executed_px(2, 21, 50, 200_100)]
    src = write_input(tmp_path, msgs)
    out, takers = tmp_path / "day.bin", tmp_path / "day.takers"
    stats = itch.convert(src, out, top=2, takers_path=takers)
    eng, _ = replay(list(w.iter_messages(out.read_bytes())), 2)
    ev = tmp_path / "events.bin"
    ev.write_bytes(b"".join(eng.out))
    st = tmp_path / "stats.json"
    st.write_text(json.dumps(stats))
    res, detail = tmp_path / "truth.json", tmp_path / "detail"
    argv = ["--handler", str(handler_bin), "--input", str(src), "--top", "2"]
    argv += ["--takers", str(takers), "--events", str(ev), "--converter-stats", str(st)]
    argv += ["--detail-dir", str(detail), "--out", str(res)]
    assert tr.main(argv) == 0
    doc = json.loads(res.read_text())
    assert doc["checks"] == {
        "engine_kinds_equal_itch_agreement": True,
        "takers_equal_handler_executions": True,
        "converter_exec_price_differs": 2,
        "converter_exec_price_differs_equals_handler": True,
    }
    assert doc["engine"]["kinds"] == {
        "exact": 2,
        "other_only": 2,
        "split_or_partial": 0,
        "unfilled": 0,
    }
    assert doc["engine"]["disagreement_classes"] == {"direct": 1, "knock_on": 1, "other": 0}
    assert doc["input"]["bytes"] == src.stat().st_size and len(doc["input"]["sha256"]) == 64
    assert doc["every_stock"]["tracked"] == {"stocks": 2, "how": "all"}
    assert doc["top2"]["tracked"] == {"stocks": 2, "how": "top"}
    for key in ("every_stock", "top2"):
        h = doc[key]
        assert (h["executions"], h["front"], h["not_front"]) == (4, 3, 1)
        assert h["by_price"]["C_past_displayed"] == {"front": 0, "not_front": 1}
        assert h["by_price"]["C_short_of_displayed"] == {"front": 1, "not_front": 0}
        assert h["c_price_minus_displayed"] == {
            "-100": {"front": 1, "not_front": 0},
            "100": {"front": 0, "not_front": 1},
        }
        assert h["not_front_classes"] == {"executed_past_displayed_price": 1, "other": 0}
    # Per-execution files go to the detail directory only; the result holds counts.
    assert sorted(p.name for p in detail.iterdir()) == [
        "truth-all-rows.csv",
        "truth-top2-rows.csv",
        "truth-top2.seq",
    ]
    assert "AAA" not in res.read_text() and "BBB" not in res.read_text()
    assert len((detail / "truth-top2.seq").read_bytes()) == 4 * struct.calcsize("<BBHI")
    # A converter count that disagrees with the handler fails the check and the exit code.
    st.write_text(json.dumps({**stats, "notes": {**stats["notes"], "exec_price_differs": 3}}))
    assert tr.main(argv) == 2
    doc = json.loads(res.read_text())
    assert doc["checks"]["converter_exec_price_differs"] == 3
    assert doc["checks"]["converter_exec_price_differs_equals_handler"] is False


def test_the_handler_json_has_each_count_in_its_own_field(tmp_path, handler_bin):
    """Neighbouring fields of each group hold different counts (orders ahead 2/1/2/1/0,
    joined 2/3/1/0, later first events 1/2/4/3/6), so a swapped label, field or array
    fails."""
    p = 100_000
    f = Feed()
    f.ts = 32_400_000_000_000  # 09:00, before the open
    m = [f.add(1, 101, "B", 100, "AAA", p), f.add(1, 102, "B", 100, "AAA", p)]
    m += [f.executed_px(1, 102, 10, p + 100)]  # row 1: 1 ahead, joined by A, before 09:30
    f.ts -= 1_000
    m += [f.executed(1, 101, 100)]  # same ns: every order ahead of row 1 executed; first, best
    f.ts = 40_000_000_000_000  # 11:06, in the session
    m += [f.add(2, 201, "B", 100, "AAA", p), f.add(2, 202, "B", 50, "AAA", p)]
    m += [f.executed_px(2, 202, 50, p + 100)]  # row 2: 1 ahead, A, takes every displayed share
    m += [f.delete(2, 201)]  # later: deleted
    m += [f.add(3, r, "B", 100, "AAA", p) for r in (301, 302)]
    m += [f.add(3, 303, "B", 100, "AAA", p, mpid="ABCD")]
    m += [f.executed_px(3, 303, 10, p + 100)]  # row 3: 2 ahead, joined by F
    m += [f.cancel(3, 301, 10), f.delete(3, 302)]  # later: cancelled, deleted
    m += [f.add(4, 401, "B", 100, "AAA", p + 500)]  # a better level
    m += [f.add(4, r, "B", 100, "AAA", p) for r in (402, 403, 404)]
    m += [f.add(4, 405, "B", 100, "AAA", p - 200), f.replace(4, 405, 406, 100, p)]
    m += [f.executed_px(4, 406, 10, p + 100)]  # row 4: 3 ahead, joined by U, second level
    m += [f.executed(4, 402, 10)]  # later: executed; first in its queue, not the best level
    m += [f.replace(4, 403, 407, 100, p)]  # later: replaced; 404: nothing before the end
    m += [f.add(6, r, "B", 100, "AAA", p) for r in (601, 602, 603, 604)]
    m += [f.add(6, 605, "B", 100, "AAA", p, mpid="ABCD")]
    m += [f.executed_px(6, 605, 10, p + 100)]  # row 5: 4 ahead, joined by F
    m += [f.cancel(6, r, 10) for r in (601, 602, 603)] + [f.delete(6, 604)]  # 3 cancels, 1 delete
    m += [f.add(7, r, "B", 100, "AAA", p) for r in range(701, 707)]
    m += [f.add(7, 707, "B", 100, "AAA", p, mpid="ABCD")]
    m += [f.executed_px(7, 707, 10, p + 100)]  # row 6: 6 ahead, joined by F
    m += [f.executed(7, 701, 10)]  # later: executed; first, best
    m += [f.replace(7, r, r + 10, 100, p) for r in range(702, 707)]  # 5 replaced
    m += [f.add(5, 501, "B", 100, "AAA", p)]
    m += [f.executed_px(5, 501, 10, p), f.executed_px(5, 501, 10, p - 100)]  # first: C at, short
    src = write_input(tmp_path, m)
    out = tmp_path / "t.json"
    doc = tr.run_handler(str(handler_bin), str(src), out, [])
    assert doc == {
        "tool": "itch_handler --truth",
        "input": {"name": src.name},
        "tracked": {"stocks": 7, "how": "all"},
        "messages": len(m),
        "executions": 11,
        "front": 5,
        "front_at_best": 4,
        "front_not_best": 1,
        "not_front": 6,
        "crossed_at_exec": 0,
        "unknown_ref_exec": 0,
        "by_price": {
            "E": {"front": 3, "not_front": 0},
            "C_at_displayed": {"front": 1, "not_front": 0},
            "C_past_displayed": {"front": 0, "not_front": 6},
            "C_short_of_displayed": {"front": 1, "not_front": 0},
        },
        "c_price_minus_displayed": {
            "-100": {"front": 1, "not_front": 0},
            "0": {"front": 1, "not_front": 0},
            "100": {"front": 0, "not_front": 6},
        },
        "not_front_classes": {"executed_past_displayed_price": 6, "other": 0},
        "not_front_detail": {
            "orders_ahead": {"1": 2, "2": 1, "3-5": 2, "6-10": 1, "11+": 0},
            "level_not_best": 1,
            "book_locked_or_crossed": 0,
            "session": {"before_0930": 1, "0930_1600": 5, "after_1600": 0},
            "order_joined_by": {"A": 2, "F": 3, "U": 1, "unknown": 0},
            "took_every_displayed_share": 1,
            "orders_ahead_total": 17,
            "ahead_first_event_same_ns": {
                "none": 0,
                "executed": 1,
                "cancelled": 0,
                "deleted": 0,
                "replaced": 0,
            },
            "ahead_first_event_later": {
                "none": 1,
                "executed": 2,
                "cancelled": 4,
                "deleted": 3,
                "replaced": 6,
            },
            "all_ahead_executed_same_ns": 1,
        },
    }
    # The handler's own refusal reaches the caller.
    with pytest.raises(itch.ItchError, match="exited"):
        tr.run_handler(str(handler_bin), str(tmp_path / "missing.itch"), out, [])
