"""Differential tests: the C++ replay tool must agree byte-for-byte with the Python reference."""

import subprocess

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from exchange_tools import refbook
from exchange_tools import wire as w
from exchange_tools.gen_flow import generate, write


def cpp_events(replay_bin, msgs, tmp_path, book="fast", symbols=0):
    inp = tmp_path / "in.bin"
    out = tmp_path / f"out_{book}.bin"
    write(msgs, inp)
    cmd = [str(replay_bin), str(inp), "--book", book, "--out", str(out)]
    if symbols:
        cmd += ["--symbols", str(symbols)]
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


@pytest.mark.parametrize("seed", [1, 2, 3])
@pytest.mark.parametrize("book", ["fast", "map"])
def test_cpp_matches_reference_on_generated_flow(replay_bin, tmp_path, seed, book):
    msgs = generate(20_000, symbols=2, seed=seed, accounts=8)
    assert cpp_events(replay_bin, msgs, tmp_path, book) == refbook.run(msgs)


msg_strategy = st.builds(
    w.Message,
    kind=st.sampled_from([w.NEW, w.NEW, w.NEW, w.CANCEL, w.REPLACE]),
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
@given(st.lists(msg_strategy, min_size=1, max_size=60))
def test_cpp_matches_reference_on_adversarial_flow(replay_bin, tmp_path_factory, msgs):
    tmp_path = tmp_path_factory.mktemp("adv")
    # Small id space and tiny prices so duplicates, unknown ids, out-of-band,
    # self-trades and replaces of partially filled orders all happen often.
    want = refbook.run(msgs, symbols=2)
    assert cpp_events(replay_bin, msgs, tmp_path, "fast", symbols=2) == want
    assert cpp_events(replay_bin, msgs, tmp_path, "map", symbols=2) == want
