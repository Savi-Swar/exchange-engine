"""book_h2h (src/h2h): its C++ ITCH mapping equals the Python converter byte for byte, and
its parity, classes and blind modes behave (bench/predictions/2026-12-30-book-h2h.md).

The mapping is checked on random days with every anomaly the converter handles (duplicate
and unknown references, zero shares, prices off the tick or outside the engine's range,
replaces onto a live reference, executions larger than the order, stocks never in the
directory, ties in the top-N count). The real BX day is compared once on the Mac
(scripts/book_h2h_native_check.sh); only the word "equal" and the count are committed.
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from test_itch import Feed, frame

from exchange_tools import itch
from exchange_tools import wire as w

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def h2h_bin() -> Path:
    env = os.environ.get("EXCHANGE_BOOK_H2H")
    cands = [Path(env)] if env else []
    cands.append(REPO / "build" / "src" / "h2h" / "book_h2h")
    for c in cands:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    pytest.skip("book_h2h not built (set EXCHANGE_BOOK_H2H or build into ./build)")


def dump(h2h: Path, src: Path, out: Path, top: int, tick: int = 100, stream: str = "bx"):
    """`--stream bx` loads the day whole; `--stream nq` streams it twice in chunks (the
    Nasdaq day's path, bench/predictions/2026-12-31-book-h2h-rematch.md)."""
    return subprocess.run(
        [
            str(h2h),
            "--mode",
            "dump",
            "--stream",
            stream,
            "--input",
            str(src),
            "--out",
            str(out),
            "--top",
            str(top),
            "--tick",
            str(tick),
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )


def both(tmp: Path, h2h: Path, msgs: list[bytes], top: int, gz: bool = False, tick: int = 100):
    data = frame(msgs)
    src = tmp / ("day.itch.gz" if gz else "day.itch")
    src.write_bytes(gzip.compress(data, mtime=0) if gz else data)
    py_out, cpp_out = tmp / "py.bin", tmp / "cpp.bin"
    py_err = None
    try:
        itch.convert(src, py_out, top=top, tick=tick)
    except itch.ItchError as e:
        py_err = str(e)
    r = dump(h2h, src, cpp_out, top, tick)
    return py_err, (py_out.read_bytes() if py_err is None else None), r, cpp_out


TICKERS = ["AAA", "BBB", "CCC"]
ACTION = st.tuples(st.integers(0, 9), *[st.integers(0, 100_000)] * 5)


def price_for(sel: int, r: int) -> int:
    """A price in the feed's units (tick 100): mostly in range, some off the tick, some
    outside the engine's 1..65536 ticks, one of them zero."""
    sel %= 20
    if sel == 0:
        return 0
    if sel == 1:
        return (65_536 + 1 + r % 10) * 100  # above the band
    if sel == 2:
        return (95 + r % 10) * 100 + 7  # off the tick
    return (95 + r % 10) * 100


@settings(max_examples=200, deadline=None)
@given(st.lists(ACTION, min_size=1, max_size=80), st.booleans(), st.integers(1, 3))
def test_random_days_map_to_the_converters_bytes(tmp_path_factory, h2h_bin, actions, dirs, top):
    f = Feed()
    msgs = []
    if dirs:  # sometimes the stocks are only ever named by their add orders
        msgs += [f.directory(1, "AAA"), f.directory(2, "BBB")]
    refs: list[int] = []
    next_ref = 1_000
    # every ticker has at least one add, so top <= 3 always has its stocks
    for k, t in enumerate(TICKERS):
        msgs.append(f.add(k + 1, next_ref, "B", 10, t, 10_000))
        refs.append(next_ref)
        next_ref += 1
    for kind, a, b, c, d, e in actions:
        k = a % 3
        loc = k + 1

        def ref(x: int) -> int:
            if refs and x % 7:
                return refs[x % len(refs)]
            return 900_000 + x  # unknown

        if kind <= 2:  # add, sometimes onto a live reference, sometimes zero shares
            r = refs[b % len(refs)] if b % 11 == 0 and refs else next_ref
            if r == next_ref:
                next_ref += 1 + c % 3
                refs.append(r)
            shares = 0 if d % 13 == 0 else 1 + d % 60
            msgs.append(
                f.add(
                    loc,
                    r,
                    "BS"[c % 2],
                    shares,
                    TICKERS[k],
                    price_for(e, d),
                    mpid="MPID" if e % 3 == 0 else None,
                )
            )
        elif kind == 3:
            msgs.append(f.executed(loc, ref(b), c % 70))
        elif kind == 4:
            msgs.append(f.executed_px(loc, ref(b), c % 70, 10_000, "YN"[d % 2]))
        elif kind == 5:
            msgs.append(f.cancel(loc, ref(b), c % 70))
        elif kind == 6:
            msgs.append(f.delete(loc, ref(b)))
        else:  # replace: fresh, live (refused) or the same reference; any size and price
            orig = ref(b)
            pick = c % 5
            if pick == 0 and refs:
                new = refs[d % len(refs)]
            elif pick == 1:
                new = orig
            else:
                new = next_ref
                next_ref += 1
                refs.append(new)
            shares = 0 if d % 17 == 0 else 1 + d % 60
            msgs.append(f.replace(loc, orig, new, shares, price_for(e, c)))
    tmp = tmp_path_factory.mktemp("h2h")
    py_err, py_bytes, r, cpp_out = both(tmp, h2h_bin, msgs, top, gz=len(msgs) % 2 == 0)
    assert py_err is None, py_err
    assert r.returncode == 0, r.stdout + r.stderr
    assert cpp_out.read_bytes() == py_bytes
    assert f"records={len(py_bytes) // 48}" in r.stdout
    src = next(tmp.glob("day.itch*"))
    nq = dump(h2h_bin, src, tmp / "nq.bin", top, stream="nq")
    assert nq.returncode == 0, nq.stdout + nq.stderr
    assert (tmp / "nq.bin").read_bytes() == py_bytes


def test_ties_in_the_add_count_go_by_ticker(tmp_path, h2h_bin):
    f = Feed()
    msgs = [
        f.add(3, 1, "B", 5, "ZZZ", 10_000),
        f.add(2, 2, "B", 5, "MMM", 10_000),
        f.add(1, 3, "S", 5, "AAA", 10_100),
        f.add(2, 4, "S", 5, "MMM", 10_100),
    ]
    py_err, py_bytes, r, cpp_out = both(tmp_path, h2h_bin, msgs, top=2)
    assert py_err is None and r.returncode == 0
    recs = list(w.iter_messages(cpp_out.read_bytes()))
    assert cpp_out.read_bytes() == py_bytes
    # MMM (2 adds) is symbol 0, then AAA beats ZZZ on the tie
    assert [(m.symbol, m.order_id) for m in recs] == [(0, 1), (1, 2), (0, 3)]


def test_a_bad_side_byte_fails_both(tmp_path, h2h_bin):
    f = Feed()
    msgs = [f.add(1, 1, "B", 5, "AAA", 10_000), f.add(1, 2, "Q", 5, "AAA", 10_000)]
    py_err, _, r, _ = both(tmp_path, h2h_bin, msgs, top=1)
    assert py_err is not None
    assert r.returncode != 0 and "ok=0" in r.stdout


def test_top_above_the_tickers_fails_both(tmp_path, h2h_bin):
    f = Feed()
    py_err, _, r, _ = both(tmp_path, h2h_bin, [f.add(1, 1, "B", 5, "AAA", 10_000)], top=2)
    assert py_err is not None
    assert r.returncode != 0


def test_a_truncated_last_message_fails(tmp_path, h2h_bin):
    f = Feed()
    data = frame([f.add(1, 1, "B", 5, "AAA", 10_000)])[:-3]
    src = tmp_path / "cut.itch"
    src.write_bytes(data)
    r = dump(h2h_bin, src, tmp_path / "o.bin", 1)
    assert r.returncode != 0


# ---------------------------------------------------------------- the harness modes


def flow(tmp: Path) -> Path:
    """A small synthetic flow with every op kind (gen-flow's own generator)."""
    out = tmp / "flow.bin"
    subprocess.run(
        ["uv", "run", "gen-flow", str(out), "-n", "20000", "-k", "3", "-s", "7"],
        cwd=REPO / "tools",
        check=True,
        capture_output=True,
        timeout=300,
    )
    return out


def run_mode(h2h: Path, tmp: Path, *args: str) -> tuple[subprocess.CompletedProcess, dict]:
    js = tmp / "o.json"
    r = subprocess.run(
        [str(h2h), *args, "--json", str(js)], capture_output=True, text=True, timeout=300
    )
    return r, (json.loads(js.read_text()) if js.exists() else {})


def test_parity_ours_against_the_map_book_on_a_flow(tmp_path, h2h_bin):
    r, j = run_mode(
        h2h_bin,
        tmp_path,
        "--mode",
        "parity",
        "--arm",
        "map",
        "--stream",
        "flow",
        "--input",
        str(flow(tmp_path)),
        "--book-every",
        "5000",
    )
    assert r.returncode == 0, r.stdout + r.stderr
    assert "equal=1" in r.stdout
    p = j["parity"]
    assert p["equal"] and p["against"] == "map" and p["ops"] == j["stream"]["rewrite"]["out"]
    assert p["books_compared"] >= 4 and p["fills"] > 0 and p["user_cancels"] > 0
    # gen-flow writes same-price smaller replaces; each became Cancel + New
    rw = j["stream"]["rewrite"]
    assert rw["reduce_rewrites"] > 0 and rw["out"] == rw["in"] + rw["reduce_rewrites"]


def test_blind_time_mode_has_no_timing_fields(tmp_path, h2h_bin):
    r, j = run_mode(
        h2h_bin,
        tmp_path,
        "--mode",
        "time",
        "--arm",
        "ours",
        "--stream",
        "phases",
        "--phase-orders",
        "4000",
        "--phase-takers",
        "1000",
        "--passes",
        "2",
        "--warmup",
        "0",
        "--lat-passes",
        "1",
        "--blind",
    )
    assert r.returncode == 0, r.stdout + r.stderr
    text = json.dumps(j)
    for key in (
        "ns",
        "ops_per_s",
        "p50_ns",
        "p99_ns",
        "ticks_per_ns",
        "stamp_overhead_ticks",
        "segment_ns",
        "window_ns",
        "sum_ns",
    ):
        assert f'"{key}"' not in text, key
    assert j["blind"] is True and len(j["wall"]) == 2 and "rusage" in j["wall"][0]
    lat = j["latency"][0]["classes"]
    assert lat["add"]["n"] == 4000 and lat["cancel"]["n"] == 4000
    assert lat["match"]["n"] + lat["add"]["n"] + lat["cancel"]["n"] == j["latency"][0]["ops"]
    assert j["build"]["one_binary_both_arms"] is True and j["build"]["cxx_flags_config"] != ""


def test_unblind_time_mode_reports_per_class_figures(tmp_path, h2h_bin):
    r, j = run_mode(
        h2h_bin,
        tmp_path,
        "--mode",
        "time",
        "--arm",
        "ours",
        "--stream",
        "ptlike",
        "--pt-n",
        "20000",
        "--passes",
        "1",
        "--warmup",
        "0",
        "--lat-passes",
        "1",
    )
    assert r.returncode == 0, r.stdout + r.stderr
    w0 = j["wall"][0]
    assert w0["ops"] == 20000 and w0["ns"] > 0 and w0["ops_per_s"] > 0
    assert w0["window_ns"] > w0["ns"]  # the whole pass: the book reset is in it
    cls = j["latency"][0]["classes"]
    assert cls["match"]["n"] > 0 and cls["match"]["p99_ns"] >= cls["match"]["p50_ns"]


def test_the_same_arm_hashes_the_same_in_two_processes(tmp_path, h2h_bin):
    args = (
        "--mode",
        "time",
        "--stream",
        "phases",
        "--phase-orders",
        "3000",
        "--phase-takers",
        "800",
        "--passes",
        "1",
        "--warmup",
        "0",
        "--lat-passes",
        "0",
        "--blind",
    )
    _, a = run_mode(h2h_bin, tmp_path, "--arm", "ours", *args)
    _, b = run_mode(h2h_bin, tmp_path, "--arm", "ours", *args)
    _, c = run_mode(h2h_bin, tmp_path, "--arm", "map", *args)
    assert a["hash"] == b["hash"] == c["hash"]
    assert a["hash"]["n_fills"] > 0


@pytest.mark.parametrize("stream", ["bx", "nq"])
def test_a_bad_feed_fails_the_whole_and_the_streamed_mapping(tmp_path, h2h_bin, stream):
    f = Feed()
    bad = tmp_path / "bad.itch"
    bad.write_bytes(frame([f.add(1, 1, "B", 5, "AAA", 10_000), f.add(1, 2, "Q", 5, "AAA", 10_000)]))
    cut = tmp_path / "cut.itch"
    cut.write_bytes(frame([f.add(1, 1, "B", 5, "AAA", 10_000)])[:-3])
    for src in (bad, cut):
        r = dump(h2h_bin, src, tmp_path / "o.bin", 1, stream=stream)
        assert r.returncode != 0 and "ok=0" in r.stdout, src.name
