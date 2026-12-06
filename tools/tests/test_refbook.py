"""Differential tests: the C++ replay tool must agree byte-for-byte with the Python reference."""

import subprocess

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from exchange_tools import refbook
from exchange_tools import wire as w
from exchange_tools.gen_flow import generate, write


def cpp_events(replay_bin, msgs, tmp_path, book="fast", symbols=0, id_history=0):
    inp = tmp_path / "in.bin"
    out = tmp_path / f"out_{book}.bin"
    write(msgs, inp)
    cmd = [str(replay_bin), str(inp), "--book", book, "--out", str(out)]
    if symbols:
        cmd += ["--symbols", str(symbols)]
    if id_history:
        cmd += ["--id-history", str(id_history)]
    subprocess.run(cmd, check=True, capture_output=True)
    return out.read_bytes()


def test_refbook_basic_semantics():
    msgs = [
        w.Message(w.NEW, w.SELL, w.GTC, 0, 1, 0, 1, 101, 10),
        w.Message(w.NEW, w.BUY, w.GTC, 0, 2, 0, 2, 105, 4),  # trades 4 @ 101
        w.Message(w.CANCEL, order_id=1),  # 6 left
    ]
    ev = list(w.iter_events(refbook.run(msgs)))
    types = [e[0] for e in ev]
    assert types == [w.ACCEPTED, w.ACCEPTED, w.TRADE, w.CANCELLED]
    assert ev[2][7] == 101 and ev[2][8] == 4
    assert ev[3][8] == 6
    assert [e[4] for e in ev] == [1, 2, 3, 4]


def test_refbook_id_history_and_status():
    sell = w.Message(w.NEW, w.SELL, w.GTC, 0, 1, 0, 1, 101, 5)
    msgs = [
        sell,
        w.Message(w.NEW, w.BUY, w.IOC, 0, 2, 0, 2, 101, 5),  # fills 1; 2 is done too
        sell,  # 1 filled: still a duplicate
        w.Message(w.STATUS, order_id=1),  # Done
        w.Message(w.STATUS, order_id=9),  # never seen: Fenced, and remembered
        w.Message(w.NEW, w.BUY, w.GTC, 0, 9, 0, 2, 100, 1),  # the late original
        w.Message(w.STATUS, order_id=9),  # still Fenced
        w.Message(w.STATUS, order_id=0),  # id 0: Fenced, never remembered
    ]
    ev = list(w.iter_events(refbook.run(msgs, symbols=1, id_history=3)))
    kinds = [(e[0], e[1], e[5]) for e in ev]
    assert kinds == [
        (w.ACCEPTED, 0, 1),
        (w.ACCEPTED, 0, 2),
        (w.TRADE, w.BUY, 1),
        (w.REJECTED, w.R_DUPLICATE, 1),
        (w.STATUS_EVENT, w.S_DONE, 1),
        (w.STATUS_EVENT, w.S_FENCED, 9),
        (w.REJECTED, w.R_DUPLICATE, 9),
        (w.STATUS_EVENT, w.S_FENCED, 9),
        (w.STATUS_EVENT, w.S_FENCED, 0),
    ]
    # Nothing has been evicted yet, so every answer carries oldest retained seq 0.
    assert all(e[6] == 0 for e in ev if e[0] == w.STATUS_EVENT)


def test_an_id_is_forgotten_with_its_generation():
    # N = 2: ids 1-2 fill one generation, 3-4 the next, 5 drops the first.
    new = [w.Message(w.NEW, w.SELL, w.IOC, 0, i, 0, 1, 101, 1) for i in (1, 2, 3, 4, 1, 5, 1)]
    ev = list(w.iter_events(refbook.run(new, symbols=1, id_history=2)))
    assert [e[0] for e in ev] == [w.ACCEPTED, w.CANCELLED] * 4 + [w.REJECTED] + [
        w.ACCEPTED,
        w.CANCELLED,
    ] * 2


@pytest.mark.parametrize("seed", [1, 2, 3])
@pytest.mark.parametrize("book", ["fast", "map"])
def test_cpp_matches_reference_on_generated_flow(replay_bin, tmp_path, seed, book):
    msgs = generate(20_000, symbols=2, seed=seed, accounts=8)
    assert cpp_events(replay_bin, msgs, tmp_path, book) == refbook.run(msgs)


msg_strategy = st.builds(
    w.Message,
    kind=st.sampled_from([w.NEW, w.NEW, w.NEW, w.CANCEL, w.REPLACE, w.STATUS]),
    side=st.sampled_from([w.BUY, w.SELL]),
    tif=st.sampled_from([w.GTC, w.GTC, w.IOC]),
    symbol=st.integers(0, 1),
    order_id=st.integers(0, 40),
    orig_order_id=st.integers(0, 40),
    account=st.integers(0, 2),
    price=st.sampled_from([-1, 0, 1, 98, 99, 100, 101, 102, 1 << 16, (1 << 16) + 1]),
    qty=st.integers(-1, 12),
)


@settings(
    max_examples=150,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)
@given(st.lists(msg_strategy, min_size=1, max_size=60), st.sampled_from([1, 3, 8, w.ID_HISTORY]))
def test_cpp_matches_reference_on_adversarial_flow(replay_bin, tmp_path_factory, msgs, id_history):
    tmp_path = tmp_path_factory.mktemp("adv")
    # Small id space and tiny prices so duplicates, unknown ids, out-of-band,
    # self-trades and replaces of partially filled orders all happen often;
    # small id histories so ids are evicted, reused and fenced (DESIGN.md 14).
    want = refbook.run(msgs, symbols=2, id_history=id_history)
    assert cpp_events(replay_bin, msgs, tmp_path, "fast", 2, id_history) == want
    assert cpp_events(replay_bin, msgs, tmp_path, "map", 2, id_history) == want


def test_default_id_history_is_the_same_in_replay_and_the_reference(replay_bin, tmp_path):
    """Neither side is given N: the C++ default (BookConfig::id_history) and
    wire.ID_HISTORY must agree. Ids 1..2N (IOC, nothing to trade with) keep id 1,
    so reusing it is a duplicate; id 2N + 1 drops the generation holding it, so
    reusing it then is accepted. A smaller default fails the first probe, a larger
    one the second."""
    n = w.ID_HISTORY

    def new(i: int) -> w.Message:
        return w.Message(w.NEW, w.BUY, w.IOC, 0, i, 0, 1, 100, 1)

    msgs = [new(i) for i in range(1, 2 * n + 1)] + [new(1), new(2 * n + 1), new(1)]
    ref = refbook.run(msgs)
    ev = list(w.iter_events(ref))
    last = [e for e in ev if e[5] == 1][-3:]  # id 1: rejected, then accepted and cancelled
    assert [e[0] for e in last] == [w.REJECTED, w.ACCEPTED, w.CANCELLED]
    assert last[0][1] == w.R_DUPLICATE
    assert cpp_events(replay_bin, msgs, tmp_path) == ref
