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
    with pytest.raises(itch.ItchError, match="not a whole number"):
        tr.read_seq(s)


def test_end_to_end_converter_engine_and_handler(tmp_path, handler_bin):
    # AAA: ref 11 executes a cent above its displayed bid, behind ref 10 (an order ranked
    # at a better, non-displayed price). The engine, which knows displayed prices only,
    # fills ref 10 instead (direct). When Nasdaq then executes ref 10, first in the
    # handler's book, the engine's ref 10 is gone and it fills ref 11 (knock_on).
    # BBB: an ordinary execution, exact.
    f = Feed()
    msgs = [f.directory(1, "AAA"), f.directory(2, "BBB")]
    msgs += [f.add(1, 10, "B", 100, "AAA", 100_000), f.add(1, 11, "B", 100, "AAA", 100_000)]
    msgs += [f.executed_px(1, 11, 100, 100_100)]
    msgs += [f.executed(1, 10, 100)]
    msgs += [f.add(2, 20, "S", 50, "BBB", 200_000), f.executed(2, 20, 50)]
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
        "converter_exec_price_differs": 1,
        "converter_exec_price_differs_equals_handler": True,
    }
    assert doc["engine"]["kinds"] == {
        "exact": 1,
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
        assert (h["executions"], h["front"], h["not_front"]) == (3, 2, 1)
        assert h["by_price"]["C_past_displayed"] == {"front": 0, "not_front": 1}
        assert h["c_price_minus_displayed"] == {"100": {"front": 0, "not_front": 1}}
        assert h["not_front_classes"] == {"executed_past_displayed_price": 1, "other": 0}
    # Per-execution files go to the detail directory only; the result holds counts.
    assert sorted(p.name for p in detail.iterdir()) == [
        "truth-all-rows.csv",
        "truth-top2-rows.csv",
        "truth-top2.seq",
    ]
    assert "AAA" not in res.read_text() and "BBB" not in res.read_text()
    assert len((detail / "truth-top2.seq").read_bytes()) == 3 * struct.calcsize("<BBHI")
