"""scripts/repl_h2h_rules.py: the replication head-to-head's pass rule, its ladder and the
conservative bracket and ratio, each direction read against this repo."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

from exchange_tools import histogram_edges as he

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


R = load("repl_h2h_rules")
MS = 1_000_000


def client(
    rate: int,
    p99_ms: float,
    *,
    acked: int | None = None,
    errors: int = 0,
    window_s: int = 15,
    lag_ms: float = 0.05,
    **kw,
) -> dict:
    """A client record whose acknowledged requests all took p99_ms, and whose sent requests
    were all handed over lag_ms after they were due."""
    offered = rate * window_s
    acked = offered if acked is None else acked
    c = {
        "rate": rate,
        "warm_s": 3,
        "window_s": window_s,
        "offered": offered,
        "acked": acked,
        "errors": errors,
        "shed": 0,
        "unanswered": offered - acked - errors,
        "warm_acked": rate * 3,
        "warm_errors": 0,
        "warm_shed": 0,
        "response_hist": [[he.bucket(int(p99_ms * MS)), acked]] if acked else [],
        "send_lag_hist": [[he.bucket(int(lag_ms * MS)), offered]],
    }
    return c | kw


def attempt(
    rate: int, p99_ms: float, *, stable: bool = True, check: str | None = None, **kw
) -> dict:
    return {"client": client(rate, p99_ms, **kw), "leader_stable": stable, "check": check}


def test_the_edges_mirror_the_histogram():
    assert R.SUB == he.SUB and R.BUCKETS == he.BUCKETS
    for b in range(he.BUCKETS):
        assert R.lower_bound(b) == he.lower_bound(b)


def test_the_job_is_a_mirror_and_the_first_arm_alternates():
    assert R.block_order(1) == (
        "ours_grpc",
        "etcd",
        "ours_binary",
        "ours_binary",
        "etcd",
        "ours_grpc",
    )
    assert R.block_order(2) == (
        "etcd",
        "ours_grpc",
        "ours_binary",
        "ours_binary",
        "ours_grpc",
        "etcd",
    )
    assert R.block_order(3) == R.block_order(1)
    for d in (1, 2):
        o = R.block_order(d)
        assert o == o[::-1]
        for half in (o[:3], o[3:]):
            assert sorted(half) == sorted(R.ARMS)
    assert [R.pair_of(b) for b in range(6)] == [0, 0, 0, 1, 1, 1]
    with pytest.raises(ValueError):
        R.block_order(0)
    with pytest.raises(ValueError):
        R.pair_of(6)


def test_the_frozen_constants():
    assert R.COARSE == (2000, 4000, 8000, 16000, 32000, 64000, 128000)
    assert R.BOUNDS_MS == (300, 100, 20) and R.PRIMARY_MS == 300 and R.TIGHTEST_MS == 20
    assert (R.WARM_S, R.WINDOW_S, R.SUSTAIN_WINDOW_S) == (3, 15, 60)
    assert R.BISECTIONS == {"ours_grpc": 4, "etcd": 4, "ours_binary": 0}
    assert R.SERIAL_SYNCS_MIN == 4000
    assert R.ETCD_QUOTA_BYTES == 8589934592
    assert R.KEY_BYTES + R.VALUE_BYTES == 48
    # etcd's own tool: the etcd documentation's 100 connections and 1,000 clients, 200,000 puts.
    assert (R.TOOL_TOTAL, R.TOOL_CONNS, R.TOOL_CLIENTS) == (200_000, 100, 1000)
    # The memory check: the top rate for the longest rung (3 s warm-up + 60 s), 1,000 in
    # flight, in a 1,200 s phase, with a fifth of the runner's memory left available.
    assert R.FILL_WRITES == 8_064_000 == 128_000 * 63
    assert (R.FILL_INFLIGHT, R.FILL_BUDGET_S, R.MEM_MIN_PCT) == (1000, 1200, 20)


def test_p99_is_nearest_rank_over_offered_requests():
    # 100 offered: the p99 is the 99th fastest.
    assert R.p99_bucket([[10, 98], [20, 1], [30, 1]], 100) == 20
    assert R.p99_bucket([[10, 99], [30, 1]], 100) == 10
    assert R.p99_bucket([[30, 1], [10, 98], [20, 1]], 100) == 20  # any order
    # 1,000 offered: rank 990. A request that was never acknowledged is slower than all.
    assert R.p99_bucket([[10, 989], [20, 1]], 1000) == 20
    assert R.p99_bucket([[10, 989]], 1000) is None
    assert R.p99_bucket([[10, 990]], 1000) == 10
    # 150 offered: rank ceil(148.5) = 149.
    assert R.p99_bucket([[10, 148], [20, 2]], 150) == 20
    assert R.p99_bucket([[10, 149], [20, 1]], 150) == 10
    assert R.p99_bucket([], 0) is None
    with pytest.raises(ValueError):
        R.p99_bucket([[he.BUCKETS, 1]], 1)
    lo, hi = R.p99_edges_ns([[he.bucket(250 * MS), 10]], 10)
    assert lo <= 250 * MS < hi and hi == he.lower_bound(he.bucket(250 * MS) + 1)


def test_pass_rule_reasons():
    ok = attempt(2000, 5)
    for system in R.ARMS:
        for bound in R.BOUNDS_MS:
            assert R.why_fails(ok, system, bound) is None
    assert R.why_fails(attempt(2000, 5, errors=1), "etcd", 300) == "errors"
    assert R.why_fails(attempt(2000, 5, warm_errors=1), "etcd", 300) == "errors"
    assert R.why_fails(attempt(2000, 5, stable=False), "etcd", 300) == "leader changed"
    # 99% acknowledged is enough; one fewer is not.
    assert R.why_fails(attempt(2000, 5, acked=29_700), "etcd", 300) is None
    assert (
        R.why_fails(attempt(2000, 5, acked=29_699), "etcd", 300)
        == "acknowledged under 99% of offered"
    )
    assert R.why_fails(attempt(2000, 400), "etcd", 300) == "p99 over the bound"
    assert R.why_fails(attempt(2000, 400), "ours_grpc", 300) == "p99 over the bound"
    assert R.why_fails(attempt(2000, 50), "etcd", 20) == "p99 over the bound"
    assert R.why_fails(attempt(2000, 50), "etcd", 100) is None
    assert (
        R.why_fails({"client": client(0, 5), "leader_stable": True}, "etcd", 300)
        == "nothing offered"
    )
    with pytest.raises(ValueError):
        R.why_fails(ok, "etcd", 50)
    with pytest.raises(ValueError):
        R.why_fails(ok, "theirs", 300)


def test_a_slow_tail_inside_the_99_percent_fails_and_outside_it_does_not():
    rate, offered = 2000, 30_000
    fast, slow = he.bucket(5 * MS), he.bucket(900 * MS)
    c = client(rate, 5)
    c["response_hist"] = [
        [fast, offered - 300],
        [slow, 300],
    ]  # exactly 1% slow: rank 29,700 is fast
    assert R.passes({"client": c, "leader_stable": True, "check": None}, "ours_grpc", 300)
    c["response_hist"] = [[fast, offered - 301], [slow, 301]]
    assert not R.passes({"client": c, "leader_stable": True, "check": None}, "ours_grpc", 300)
    # Unacknowledged requests count in the 1% the same way.
    c = client(rate, 5, acked=offered - 300)
    assert R.passes({"client": c, "leader_stable": True, "check": None}, "ours_grpc", 300)
    c["response_hist"] = [[fast, offered - 301], [slow, 1]]
    assert not R.passes({"client": c, "leader_stable": True, "check": None}, "ours_grpc", 300)


def test_the_bound_is_read_against_this_repo_at_the_bucket_edges():
    """A p99 whose bucket straddles the bound: ours fails (upper edge), etcd passes (lower)."""
    for bound in R.BOUNDS_MS:
        b = he.bucket(bound * MS)
        lo, hi = he.lower_bound(b), he.lower_bound(b + 1)
        assert lo <= bound * MS < hi
        a = attempt(2000, bound)
        assert R.passes(a, "etcd", bound)
        if lo < bound * MS:  # the bound is inside the bucket, not on its lower edge
            assert not R.passes(a, "ours_grpc", bound) and not R.passes(a, "ours_binary", bound)
        # One bucket lower, ours passes too: its upper edge is the straddling bucket's lower.
        below = attempt(2000, 5)
        below["client"]["response_hist"] = [[b - 1, 30_000]]
        assert R.passes(below, "ours_grpc", bound)
        # One bucket higher, etcd fails as well.
        above = attempt(2000, 5)
        above["client"]["response_hist"] = [[b + 1, 30_000]]
        assert not R.passes(above, "etcd", bound)


def test_second_attempts():
    assert not R.needs_second(attempt(2000, 5), "etcd")
    assert R.needs_second(attempt(2000, 50), "etcd")  # passes at 300 and 100, fails at 20
    assert R.needs_second(attempt(2000, 5, errors=1), "ours_grpc")
    assert R.rate_passes([attempt(2000, 400), attempt(2000, 5)], "etcd", 300)
    assert not R.rate_passes([attempt(2000, 400), attempt(2000, 400)], "etcd", 300)
    with pytest.raises(ValueError):
        R.rate_passes([], "etcd", 300)
    with pytest.raises(ValueError):
        R.rate_passes([attempt(2000, 5)] * 3, "etcd", 300)


def walk(system: str, capacity: float) -> list[tuple[int, bool]]:
    """The ladder a system that passes exactly the rates below `capacity` is taken through."""
    done: list[tuple[int, bool]] = []
    while (r := R.next_rate(system, done)) is not None:
        done.append((r, r < capacity))
        assert len(done) <= len(R.COARSE) + 4
    return done


@pytest.mark.parametrize("system", ["ours_grpc", "etcd"])
def test_the_ladder_brackets_any_capacity_within_4_point_5_percent(system):
    cap = 2001.0
    while cap < 128_000:
        done = walk(system, cap)
        passed = [r for r, ok in done if ok]
        failed = [r for r, ok in done if not ok]
        lo, hi = max(passed), min(failed)
        assert lo < cap <= hi
        assert all(r < hi for r in passed) and all(r > lo for r in failed)
        assert hi / lo < 1.045, (cap, lo, hi)
        assert len(done) == len([r for r in R.COARSE if r < cap]) + 1 + 4
        cap *= 1.0173
    # The two ends: nothing passes, everything passes.
    assert walk(system, 1000) == [(2000, False)]
    assert walk(system, 1e9) == [(r, True) for r in R.COARSE]


def test_the_binary_arm_stops_at_its_first_failing_coarse_rate():
    assert walk("ours_binary", 20_000) == [
        (2000, True),
        (4000, True),
        (8000, True),
        (16000, True),
        (32000, False),
    ]


def test_the_ladder_refuses_sequences_it_does_not_produce():
    for bad in (
        [(4000, True)],  # not the first coarse rate
        [(2000, False), (4000, True)],  # went on after failing the lowest rate
        [(2000, True), (4000, False), (3000, True)],  # 3000 is not the geometric middle
        [(r, True) for r in R.COARSE] + [(256000, True)],  # past the top
    ):
        with pytest.raises(ValueError):
            R.next_rate("etcd", bad)
    with pytest.raises(ValueError):
        R.next_rate("ours_binary", [(2000, True), (4000, False), (2828, True)])
    assert R.midpoint(2000, 4000) == 2828
    assert R.next_rate("etcd", [(2000, True), (4000, False)]) == 2828
    assert R.next_rate("etcd", [(2000, True), (4000, False), (2828, False)]) == R.midpoint(
        2000, 2828
    )


def test_blind_runs_are_steered_by_a_made_up_capacity():
    for system in R.ARMS:
        done = []
        while (r := R.next_rate(system, done)) is not None:
            done.append((r, R.blind_verdict(system, r)))
        assert any(ok for _, ok in done) and any(not ok for _, ok in done)
        assert len(done) > (5 if system != "ours_binary" else 3)
    assert R.BLIND_RATE == 2000


def rates(spec: dict[int, list[float]]) -> list[tuple[int, list[dict]]]:
    return [(r, [attempt(r, ms) for ms in mss]) for r, mss in spec.items()]


def test_bracket_at_the_primary_bound():
    b = R.bracket(
        "ours_grpc", rates({2000: [5], 4000: [5], 8000: [400, 400], 5657: [5], 6727: [400, 5]}), 300
    )
    assert (b["floor"], b["ceiling"], b["top_pass"]) == (6727, 8000, 6727)
    assert b["floor_acked_per_s"] == 6727
    assert (b["retried"], b["floor_retried"], b["top_retried"]) == (1, True, True)


def test_bracket_credits_what_was_acknowledged_not_what_was_offered():
    a1 = attempt(4000, 5, acked=59_500)  # 99.2% of 60,000
    a0 = attempt(4000, 50)  # fails at 20 ms only, so a second attempt ran; both pass at 300
    b = R.bracket(
        "ours_grpc",
        [(2000, [attempt(2000, 5)]), (4000, [a0, a1]), (8000, [attempt(8000, 400)] * 2)],
        300,
    )
    assert b["floor"] == 4000
    assert b["floor_acked_per_s"] == pytest.approx(
        59_500 / 15
    )  # the lower of the two passing attempts
    assert not b["floor_retried"]  # the first attempt passed at this bound


def test_bracket_out_of_order_at_a_secondary_bound_is_read_conservatively():
    """At 20 ms: 2000 passes, 4000 fails twice, 8000 passes, 16000 fails. Our floor is 2000
    (the highest rate with nothing failing below it); etcd's ceiling is 16000 (the lowest
    rate above its highest pass), not 4000."""
    spec = {2000: [5], 4000: [50, 50], 8000: [5], 16000: [400, 400]}
    for system in ("ours_grpc", "etcd"):
        b = R.bracket(system, rates(spec), 20)
        assert (b["floor"], b["top_pass"], b["ceiling"]) == (2000, 8000, 16000)
    # Nothing passes: no floor, and the ceiling is the lowest rate tried.
    b = R.bracket("etcd", rates({2000: [50, 50], 4000: [50, 50]}), 20)
    assert (b["floor"], b["top_pass"], b["ceiling"], b["floor_acked_per_s"]) == (
        None,
        None,
        2000,
        None,
    )
    # Everything passes: no ceiling.
    b = R.bracket("etcd", rates({2000: [5], 4000: [5]}), 20)
    assert (b["floor"], b["ceiling"]) == (4000, None)
    with pytest.raises(ValueError):
        R.bracket("etcd", [], 20)
    with pytest.raises(ValueError):
        R.bracket("etcd", [(2000, [attempt(2000, 5)]), (2000, [attempt(2000, 5)])], 20)


def test_ratio_takes_the_larger_figure_for_etcd():
    ours = R.bracket("ours_grpc", rates({2000: [5], 4000: [5], 8000: [5], 16000: [400, 400]}), 300)
    etcd = R.bracket("etcd", rates({2000: [5], 4000: [400, 400]}), 300)
    r = R.ratio(ours, etcd, 3000.0)
    assert (r["ours_per_s"], r["etcd_per_s"], r["etcd_from"]) == (8000, 4000, "ceiling")
    assert r["ratio"] == 2.0
    r = R.ratio(ours, etcd, 6400.0)  # its own tool did better than its ceiling: credited that
    assert (r["etcd_per_s"], r["etcd_from"], r["ratio"]) == (6400, "own tool", 1.25)
    # etcd never failed a rate: no upper bound, so no ratio at all (never a 0 it did not earn).
    open_top = R.bracket("etcd", rates({2000: [5]}), 300)
    assert open_top["unbounded"] == "top" and open_top["highest_visited"] == 2000
    r = R.ratio(ours, open_top, 3000.0)
    assert (r["ratio"], r["etcd_per_s"], r["unbounded"], r["ours_per_s"]) == (
        None,
        None,
        "top",
        8000,
    )
    assert R.ratio(ours, etcd, 3000.0)["unbounded"] is None
    # Ours is credited what it ACKNOWLEDGED at its floor, not what it was offered there, and
    # the lower of two passing attempts: 59,500 of 60,000 in 15 s is 3,966.67/s, not 4,000.
    a0 = attempt(4000, 50)  # fails at 20 ms only, so a second attempt ran; both pass at 300
    a1 = attempt(4000, 5, acked=59_500)
    short = R.bracket(
        "ours_grpc",
        [(2000, [attempt(2000, 5)]), (4000, [a0, a1]), (8000, [attempt(8000, 400)] * 2)],
        300,
    )
    assert (short["floor"], short["floor_acked_per_s"]) == (4000, 59_500 / 15)
    r = R.ratio(short, etcd, 3000.0)
    assert r["ours_per_s"] == 59_500 / 15 < 4000 == short["floor"]
    assert r["ratio"] == (59_500 / 15) / 4000 < 1.0
    # We passed nothing: 0.
    none = R.bracket("ours_grpc", rates({2000: [400, 400]}), 300)
    assert R.ratio(none, etcd, 3000.0)["ratio"] == 0.0
    for bad in (None, 0, -1.0, "9"):
        with pytest.raises(ValueError):
            R.ratio(ours, etcd, bad)
    with pytest.raises(ValueError):
        R.ratio(ours, R.bracket("etcd", rates({2000: [5]}), 100), 3000.0)


def test_per_rung_checks():
    c = client(2000, 5)  # 6,000 warm + 30,000 window, all acknowledged
    assert R.check_ours(c, [36_000] * 3, 0, True) is None
    assert R.check_ours(c, [36_000, 36_000, 35_999], 0, True) == "replicas applied different counts"
    assert R.check_ours(c, [35_999] * 3, 0, True) == "applied count outside [acknowledged, sent]"
    assert R.check_ours(c, [36_001] * 3, 0, True) == "applied count outside [acknowledged, sent]"
    assert R.check_ours(c, [36_000] * 3, 1, True) == "rejected orders"
    assert R.check_ours(c, [36_000] * 3, 0, False) == "replica logs differ"
    assert R.check_ours(c, [36_000] * 3, 0, None) == "logs not compared"
    assert R.check_etcd(c, [36_000] * 3, [7, 7, 7]) is None
    assert R.check_etcd(c, [36_000, 36_000, 1], [7, 7, 7]) == "members hold different key counts"
    assert R.check_etcd(c, [35_000] * 3, [7, 7, 7]) == "key count outside [acknowledged, sent]"
    assert R.check_etcd(c, [36_000] * 3, [7, 7, 8]) == "member hashes differ"
    # Requests that were sent and not acknowledged may or may not have been applied.
    c = client(2000, 5, acked=29_900, shed=40, unanswered=60)
    assert R.check_ours(c, [35_900] * 3, 0, True) is None  # only the acknowledged
    assert R.check_ours(c, [35_960] * 3, 0, True) is None  # the unanswered too
    assert R.check_ours(c, [35_961] * 3, 0, True) is not None  # more than was ever sent
    assert R.check_ours(c, [35_899] * 3, 0, True) is not None  # an acknowledged write is missing
    # A request shed in the warm-up was never sent either: 10 of the 6,000 shed there, the
    # rest of the 36,000 acknowledged, is 35,990 sent and 35,990 the most a server can hold.
    c = client(2000, 5, warm_shed=10, warm_acked=5_990)
    assert R.check_ours(c, [35_990] * 3, 0, True) is None
    assert R.check_ours(c, [35_991] * 3, 0, True) == "applied count outside [acknowledged, sent]"
    assert R.check_etcd(c, [35_990] * 3, [7, 7, 7]) is None
    assert R.check_etcd(c, [35_991] * 3, [7, 7, 7]) == "key count outside [acknowledged, sent]"


# ---------------------------------------------------------------- our correctness check


def test_a_failed_check_fails_the_attempt_for_ours_only():
    """Against this repo only: our attempt must pass its correctness check to pass at all; on
    etcd's side the pass rule does not read it (the scorer voids such a job instead)."""
    bad = attempt(4000, 5, check="replica logs differ")
    for system in R.OURS:
        for bound in R.BOUNDS_MS:
            assert R.timing_passes(bad, system, bound)
            assert R.why_fails(bad, system, bound) == R.CHECK_FAILED
        assert R.needs_second(bad, system)  # so the rate gets its second attempt
        assert R.rate_passes([bad, attempt(4000, 5)], system, 300)
        assert not R.rate_passes([bad, bad], system, 300)
    assert all(R.passes(bad, "etcd", b) for b in R.BOUNDS_MS)
    # The timing reason comes first when both apply.
    slow = attempt(4000, 400, check="replica logs differ")
    assert R.why_fails(slow, "ours_grpc", 300) == "p99 over the bound"
    # A missing check field is not a passed check.
    with pytest.raises(KeyError):
        R.passes({k: v for k, v in attempt(4000, 5).items() if k != "check"}, "ours_grpc", 300)
    # In a ladder: the rate fails, so the ladder bisects below it.
    b = R.bracket("ours_grpc", [(2000, [attempt(2000, 5)]), (4000, [bad, bad])], 300)
    assert (b["floor"], b["top_pass"], b["ceiling"]) == (2000, 2000, 4000)


# ---------------------------------------------------------------- the client-limited rule


def lag_edge_ms(lag_ms: float) -> float:
    return he.lower_bound(he.bucket(int(lag_ms * MS)) + 1) / MS


def test_client_limited_is_the_send_lag_p99_over_a_tenth_of_the_bound():
    assert (R.LAG_QUANTILE_PCT, R.LAG_BOUND_DIVISOR) == (99, 10)
    # Read at the bucket's upper edge (edges are binary: 16 per power of two). 1.95 ms sits
    # in the bucket ending at 1,966,080 ns, not over a tenth of 20 ms; 1.97 ms in the one
    # ending at 2,031,616 ns, which is. So the rule bites from 1.966 ms: against this repo.
    assert lag_edge_ms(1.95) * MS == 1_966_080
    assert not R.client_limited(attempt(2000, 5, lag_ms=1.95), 20)
    assert lag_edge_ms(1.97) * MS == 2_031_616
    assert R.client_limited(attempt(2000, 5, lag_ms=1.97), 20)
    assert R.client_limited(attempt(2000, 5, lag_ms=2.0), 20)
    assert not R.client_limited(attempt(2000, 5, lag_ms=2.0), 100)
    assert lag_edge_ms(29.0) <= 30.0 < lag_edge_ms(30.0)
    assert not R.client_limited(attempt(2000, 5, lag_ms=29.0), 300)
    assert R.client_limited(attempt(2000, 5, lag_ms=30.0), 300)
    # The quantile is the 99th of the requests it sent: 1% late is not limited, 1% + 1 is.
    a = attempt(2000, 5)
    late, on_time = he.bucket(50 * MS), he.bucket(50_000)
    a["client"]["send_lag_hist"] = [[on_time, 29_700], [late, 300]]
    assert not R.client_limited(a, 20)
    a["client"]["send_lag_hist"] = [[on_time, 29_699], [late, 301]]
    assert R.client_limited(a, 20) and R.client_limited(a, 300)
    assert R.send_lag_p99_upper_ns(a) == he.lower_bound(late + 1)
    # Nothing sent in the window (all shed: the server's doing): not the client's limit.
    a["client"]["send_lag_hist"] = []
    assert R.send_lag_p99_upper_ns(a) is None and not R.client_limited(a, 20)
    with pytest.raises(ValueError):
        R.client_limited(a, 50)
    with pytest.raises(KeyError):
        R.client_limited({"client": {}}, 20)


def test_a_client_limited_attempt_never_passes_for_ours_and_still_passes_for_etcd():
    a = attempt(8000, 5, lag_ms=5.0)  # limited at 20 ms (over 2 ms), not at 100 or 300
    for system in R.OURS:
        assert R.why_fails(a, system, 20) == R.CLIENT_LIMITED
        assert R.passes(a, system, 100) and R.passes(a, system, 300)
        assert R.needs_second(a, system)
    assert all(R.passes(a, "etcd", b) for b in R.BOUNDS_MS)
    assert not R.needs_second(a, "etcd")
    b = R.bracket("ours_grpc", [(2000, [attempt(2000, 5)]), (8000, [a, a])], 20)
    assert (b["floor"], b["top_pass"], b["limited"]) == (2000, 2000, [8000])
    assert (b["ceiling_raw"], b["ceiling"], b["unbounded"]) == (8000, None, "client")
    b = R.bracket("etcd", [(2000, [attempt(2000, 5)]), (8000, [a, a])], 20)
    assert (b["floor"], b["ceiling"], b["limited"], b["unbounded"]) == (8000, None, [8000], "top")


def test_a_client_limited_failure_does_not_bound_etcd():
    """etcd passes 2,000 and fails 4,000, 8,000 and 16,000 at 300 ms. Where the client was
    late at 4,000 and 8,000, those failures say nothing about etcd: its ceiling moves up to
    16,000, the first failing rate the client drove on time."""

    def spec(late: set[int], last_late_once: bool = False):
        out = [(2000, [attempt(2000, 5)])]
        for r in (4000, 8000, 16000):
            lag = 40.0 if r in late else 0.05
            out.append((r, [attempt(r, 400, lag_ms=lag), attempt(r, 400, lag_ms=lag)]))
        if last_late_once:  # one attempt of two late: the rate is limited
            out[-1][1][1] = attempt(16000, 400, lag_ms=40.0)
        return out

    b = R.bracket("etcd", spec(set()), 300)
    assert (b["ceiling"], b["ceiling_raw"], b["skipped"], b["limited"]) == (4000, 4000, [], [])
    b = R.bracket("etcd", spec({4000, 8000}), 300)
    assert (b["top_pass"], b["ceiling"], b["ceiling_raw"]) == (2000, 16000, 4000)
    assert (b["skipped"], b["limited"], b["unbounded"]) == ([4000, 8000], [4000, 8000], None)
    # Every failure limited: etcd is not bounded here, and the bracket says why.
    b = R.bracket("etcd", spec({4000, 8000, 16000}), 300)
    assert (b["ceiling"], b["unbounded"], b["skipped"]) == (None, "client", [4000, 8000, 16000])
    b = R.bracket("etcd", spec({4000, 8000}, last_late_once=True), 300)
    assert (b["ceiling"], b["unbounded"]) == (None, "client")
    ours = R.bracket("ours_grpc", rates({2000: [5], 4000: [5], 8000: [400, 400]}), 300)
    r = R.ratio(ours, b, 3000.0)
    assert (r["ratio"], r["unbounded"], r["ours_per_s"]) == (None, "client", 4000)
    # Unless ours passed a rate at least as high through the same client in the same job:
    # then the client was shown to drive that rate, and the failure is etcd's.
    assert R.bracket("etcd", spec({4000, 8000}), 300, client_proven=3999)["ceiling"] == 16000
    assert R.bracket("etcd", spec({4000, 8000}), 300, client_proven=4000)["ceiling"] == 4000
    b = R.bracket("etcd", spec({4000, 8000}), 300, client_proven=9000)
    assert (b["ceiling"], b["skipped"], b["limited"]) == (4000, [], [4000, 8000])
    b = R.bracket("etcd", spec({4000}), 300, client_proven=None)
    assert (b["ceiling"], b["skipped"]) == (8000, [4000])
    b = R.bracket("etcd", spec({8000, 16000}), 300, client_proven=8000)
    assert (b["ceiling"], b["skipped"]) == (4000, [])
    # The rule is per bound: 5 ms of lag limits a rate at 20 ms only.
    late5 = [(2000, [attempt(2000, 50, lag_ms=5.0)] * 2), (4000, [attempt(4000, 400)] * 2)]
    assert R.bracket("etcd", late5, 20)["ceiling"] == 4000
    assert R.bracket("etcd", late5, 20)["skipped"] == [2000]
    assert R.bracket("etcd", late5, 100)["limited"] == []
