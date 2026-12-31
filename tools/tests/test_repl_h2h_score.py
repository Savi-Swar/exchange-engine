"""scripts/repl_h2h_score.py: the void rules, the conservative figures, the series rule and the
frozen wording, on jobs the real driver produced from simulated rungs."""

from __future__ import annotations

import copy
import json
import math
from pathlib import Path

import pytest
from test_repl_h2h_driver import MS, H, R, load, simulated

from exchange_tools import histogram_edges as he

S = load("repl_h2h_score")
COMMIT = "c" * 40
CAP = {"ours_grpc": 21_000.0, "etcd": 6_500.0, "ours_binary": 70_000.0}
REPORTED = "etcd Version: 3.7.5;Git SHA: fa584c3;Go Version: go1.25.5;Go OS/Arch: linux/amd64;"


def make_job(tmp: Path, monkeypatch, dispatch: int, model: str, capacity=CAP, **kw) -> dict:
    """One scored dispatch's raw record, made by the driver's own job loop."""
    root = tmp / f"sim{dispatch}-{len(list(tmp.glob('sim*')))}"
    root.mkdir()
    d, _ = simulated(root, monkeypatch, "scored", dispatch, capacity, **kw)
    assert d.run() == 0
    raw = json.loads((root / "out" / S.RESULT_NAME).read_text())
    raw["host"] = {"cpu_models": [model], "cpus": 4, "mem_total_kb": 16_000_000}
    raw["pins"]["etcd_reported"] = REPORTED
    return raw


def job(raw: dict | None, name: str = "run", rc: int | None = 0) -> dict:
    return {"id": name, "raw": raw, "rc": rc}


def series_of(raws: list[dict | None]) -> dict:
    return S.score_series(COMMIT, [job(r, f"run{i}") for i, r in enumerate(raws, start=1)])


@pytest.fixture(scope="module")
def good(tmp_path_factory):
    """Dispatches 1 to 3 of a series that holds, on three CPU models."""
    mp = pytest.MonkeyPatch()
    tmp = tmp_path_factory.mktemp("good")
    try:
        return [make_job(tmp, mp, i, f"Model {'ABC'[i - 1]}") for i in (1, 2, 3)]
    finally:
        mp.undo()


def redispatch(raw: dict, dispatch: int, model: str | None = None) -> dict:
    """The same job as another dispatch of the same parity (so the same block order)."""
    assert (dispatch - raw["dispatch"]) % 2 == 0
    out = copy.deepcopy(raw)
    out["dispatch"] = dispatch
    if model:
        out["host"]["cpu_models"] = [model]
    return out


def ladder(raw: dict, block: int) -> list[dict]:
    return [r for r in raw["records"] if r.get("kind") == "ladder" and r["block"] == block]


def blocks_of(raw: dict, system: str) -> list[int]:
    """The two blocks of one arm, first half's first."""
    return [b for b, s in enumerate(R.block_order(raw["dispatch"])) if s == system]


def shave(raw: dict, block: int, rate: int, n: int) -> None:
    """Leave n of the window's requests unanswered in every attempt of one rate of a block."""
    for r in ladder(raw, block):
        if r["named_rate"] == rate:
            c = r["client"]
            c["acked"] -= n
            c["unanswered"] += n
            c["response_hist"] = [[c["response_hist"][0][0], c["acked"]]]


# ---------------------------------------------------------------- figures


def test_a_series_that_holds(good):
    s = series_of(good)
    assert (s["dispatches"], s["scored_jobs"], s["void_jobs"], s["ended"]) == (3, 3, [], True)
    assert s["cpu_models"] == ["Model A", "Model B", "Model C"]
    c1 = s["claims"]["C1"]
    assert c1["outcome"] == "held" and len(c1["ratios"]) == 6 and not c1["missed"]
    p = s["jobs"][0]["scored"]["pairs"][0]
    ours, etcd, r = p["sides"]["ours_grpc@300"], p["sides"]["etcd@300"], p["ratios"]["C1"]
    # Ours: what it acknowledged at its highest passing rate, a lower bound on 21,000.
    assert ours["floor"] < 21_000 <= ours["ceiling"] and ours["ceiling"] / ours["floor"] < 1.045
    assert r["ours_per_s"] == ours["floor_acked_per_s"] == ours["floor"]
    # etcd: the lowest rate it failed, an upper bound on 6,500 (its tool's 4,321.5 is lower).
    assert etcd["top_pass"] < 6_500 <= etcd["ceiling"]
    assert (r["etcd_per_s"], r["etcd_from"]) == (etcd["ceiling"], "ceiling")
    assert r["ratio"] == ours["floor"] / etcd["ceiling"]
    assert 21_000 / 6_500 / 1.045**2 < r["ratio"] <= 21_000 / 6_500
    # The same rungs at 100 ms (the simulated tail is 50 ms below capacity): the same brackets.
    assert s["claims"]["S100"]["outcome"] == "held"
    assert p["ratios"]["S100"]["ratio"] == r["ratio"]
    # At 20 ms ours passes 2,000 and 4,000; etcd passes nothing, so it is credited the larger of
    # the lowest rate it was offered (2,000) and its own tool's figure: 4,000 / 4,321.5.
    s20 = p["ratios"]["S20"]
    assert p["sides"]["ours_grpc@20"]["floor"] == 4000
    assert (p["sides"]["etcd@20"]["top_pass"], p["sides"]["etcd@20"]["ceiling"]) == (None, 2000)
    assert (s20["etcd_per_s"], s20["etcd_from"]) == (4321.5, "own tool")
    assert s20["ratio"] == 4000 / 4321.5
    assert s["claims"]["S20"]["outcome"] == "not held"
    # The binary arm's coarse ladder: 64,000 passes, 128,000 does not.
    assert p["sides"]["ours_binary@300"]["floor"] == 64_000
    assert p["ratios"]["C2"]["ratio"] == 64_000 / etcd["ceiling"]
    assert s["claims"]["C2"]["outcome"] == "held"
    # Which gRPC arm ran first in each half alternates with the dispatch.
    firsts = [[q["first"] for q in e["scored"]["pairs"]] for e in s["jobs"]]
    assert firsts == [["ours_grpc", "etcd"], ["etcd", "ours_grpc"], ["ours_grpc", "etcd"]]
    # The sustain rungs: each system's highest passing rate, 60 s.
    su = s["jobs"][0]["scored"]["sustain"]
    assert su["ours_grpc"]["rate"] == ours["floor"] and su["etcd"]["rate"] == etcd["top_pass"]
    assert su["etcd"]["passes"] == {"300": True, "100": True, "20": False}


def test_latencies_are_read_at_the_edge_that_is_against_us(good):
    p = series_of(good)["jobs"][0]["scored"]["pairs"][0]
    b = he.bucket(50 * MS)  # the simulated p99 below capacity
    assert p["sides"]["ours_grpc@300"]["p99_edge_ns"] == he.lower_bound(b + 1)
    assert p["sides"]["etcd@300"]["p99_edge_ns"] == he.lower_bound(b)
    assert S.ms_up(he.lower_bound(b + 1)) == f"{math.ceil(he.lower_bound(b + 1) / 1e5) / 10:.1f}"
    assert S.ms_down(he.lower_bound(b)) == f"{math.floor(he.lower_bound(b) / 1e5) / 10:.1f}"
    lag = he.lower_bound(he.bucket(50_000) + 1)
    assert p["sides"]["ours_grpc@300"]["client_lag_p99_upper_ns"] == lag


def test_printed_figures_round_against_us():
    assert (
        S.ratio_text(1.999) == "1.99"
        and S.ratio_text(1.5) == "1.50"
        and S.ratio_text(3.1) == "3.10"
    )
    assert S.ms_up(20_000_001) == "20.1" and S.ms_down(20_099_999) == "20.0"
    assert S.ms_up(20_000_000) == "20.0"


def test_the_text_and_sentences(good):
    s = series_of(good)
    lines = S.text(s)
    assert lines[0] == "dispatches 3, scored 3, void 0, CPU models 3, series ended"
    lo, hi = min(s["claims"]["C1"]["ratios"]), max(s["claims"]["C1"]["ratios"])
    c1 = S.sentence(s, "C1")
    assert c1 == (
        "Held: this repo's replicated order entry (New limit orders, through the same gRPC client "
        "as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback "
        "(fsync on both: an answer waits for a majority of disks), highest acknowledged writes per "
        f"second with p99 under 300 ms: at least {S.ratio_text(lo)}x etcd's in every run order "
        f"({S.ratio_text(lo)}x to {S.ratio_text(hi)}x etcd's, 6 run orders of 3 jobs on 3 CPU "
        "models). Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different "
        "state machines."
    )
    s20 = S.sentence(s, "S20")
    assert s20.startswith("Not held: this repo's replicated order entry (New limit orders, through")
    assert "p99 under 20 ms: under 1.5x etcd's in 6 of 6 run orders (0.92x to 0.92x etcd's" in s20
    assert "etcd is credited its own benchmark tool's figure in 6 of 6 run orders" in s20
    c2 = S.sentence(s, "C2")
    assert "through its binary order entry, a different client protocol from etcd's gRPC" in c2
    for claim in S.CLAIMS:  # every sentence that states a ratio names its bound and the limits
        x = S.sentence(s, claim)
        assert f"p99 under {S.CLAIMS[claim][1]} ms" in x and x.endswith(f"Limits: {S.LIMITS}.")
        assert S.WHERE in x and S.SYNC in x and "New limit orders" in x
    assert any(
        line.startswith("    C1 pair 0 (ours_grpc first), p99 under 300 ms: ours ")
        for line in lines
    )
    assert "C1: held" in lines and "S20: not held" in lines
    # etcd's figures round up: its own tool's 4,321.5/s is printed as 4,322, twice.
    p = s["jobs"][0]["scored"]["pairs"][0]
    edge = S.ms_up(p["sides"]["ours_grpc@20"]["p99_edge_ns"])
    assert (
        f"    S20 pair 0 (ours_grpc first), p99 under 20 ms: ours 4000/s at p99 <= {edge} ms; "
        "etcd 4322/s (own tool; passed None, tool 4322); ratio 0.92"
    ) in lines
    etcd = p["sides"]["etcd@300"]
    assert any(
        line.endswith(
            f"; etcd {etcd['ceiling']}/s (ceiling; passed {etcd['top_pass']}, tool 4322); "
            f"ratio {S.ratio_text(p['ratios']['C1']['ratio'])}"
        )
        for line in lines
        if line.startswith("    C1 pair 0 ")
    )


def test_printed_rates_of_ours_round_down_on_fractional_values(tmp_path, monkeypatch):
    """Ours acknowledged 7 requests fewer than it was offered at its floor: floor - 7/15 per
    second. Every printed figure of ours is the whole number below it."""
    assert S.ours_span([{"ours_per_s": 4000.9}, {"ours_per_s": 4000.2}]) == "4,000/s"
    assert S.ours_span([{"ours_per_s": 20480.7}, {"ours_per_s": 20999.2}]) == "20,480 to 20,999/s"
    fast = {"ours_grpc": 21_000.0, "etcd": 1e9, "ours_binary": 70_000.0}
    raws = three(tmp_path, monkeypatch, fast)
    floor = S.score_job(raws[0])["pairs"][0]["sides"]["ours_grpc@300"]["floor"]
    # In one run order of six.
    one = edited(raws[0], lambda x: shave(x, blocks_of(x, "ours_grpc")[0], floor, 7))
    assert void_of(one) is None
    s = series_of([one, *raws[1:]])
    r = s["jobs"][0]["scored"]["pairs"][0]["ratios"]["C1"]
    assert r["ours_per_s"] == (floor * 15 - 7) / 15 and floor - 1 < r["ours_per_s"] < floor
    assert f"ours acknowledged {floor - 1:,} to {floor:,}/s (no run order" in S.sentence(s, "C1")
    assert any(
        line.startswith(
            f"    C1 pair 0 (ours_grpc first), p99 under 300 ms: ours {floor - 1}/s at p99 <= "
        )
        for line in S.text(s)
    )
    # In every run order: one figure, the lower.
    every = [
        edited(x, lambda y: [shave(y, b, floor, 7) for b in blocks_of(y, "ours_grpc")])
        for x in raws
    ]
    s = series_of(every)
    assert f"ours acknowledged {floor - 1:,}/s (no run order has a ratio" in S.sentence(s, "C1")


# ---------------------------------------------------------------- the series rule


def per_pair(pair1_ours: float):
    """Ours at 21,000/s in the first half and `pair1_ours` in the second."""

    def cap(system, block, window_s):
        if system == "ours_grpc" and block is not None and R.pair_of(block) == 1:
            return pair1_ours
        return CAP[system]

    return cap


def test_one_run_order_under_the_threshold_is_not_held(good, tmp_path, monkeypatch):
    weak = make_job(tmp_path, monkeypatch, 3, "Model C", per_pair(9_000.0))
    s = series_of([good[0], good[1], weak])
    c1 = s["claims"]["C1"]
    assert c1["outcome"] == "not held" and c1["missed"] and c1["under_threshold"] == 1
    assert sorted(x < 1.5 for x in c1["ratios"]) == [False] * 5 + [True]
    assert 9_000 / 6_500 / 1.045**2 < c1["min"] < 1.5
    x = S.sentence(s, "C1")
    assert x.startswith("Not held: ") and "under 1.5x etcd's in 1 of 6 run orders" in x
    # The binary claim reads other rungs and still holds.
    assert s["claims"]["C2"]["outcome"] == "held"
    # A miss is a miss before the series has three models too, once it has ended at the cap.
    two = [redispatch(weak, i, "Model C") for i in (1, 3, 5, 7)]
    two += [redispatch(good[1], i, "Model B") for i in (2, 4, 6, 8)]
    s = series_of(sorted(two, key=lambda r: r["dispatch"]))
    assert (s["ended"], len(s["cpu_models"]), s["claims"]["C1"]["outcome"]) == (True, 2, "not held")


def test_a_ratio_of_exactly_the_threshold_holds(tmp_path, monkeypatch):
    """ "At least 1.5": ours 3,363/s against an etcd credited 2,242/s is 1.5 exactly, and held;
    one acknowledged request fewer in one run order is under it."""
    f = R.midpoint(R.midpoint(2000, 4000), 4000)
    assert f == 3363 and f % 3 == 0
    cap = {"ours_grpc": f + 1.0, "etcd": 2_100.0, "ours_binary": 70_000.0}
    raws = three(tmp_path, monkeypatch, cap, tool_per_s=2 * f / 3)
    s = series_of(raws)
    p = s["jobs"][0]["scored"]["pairs"][0]
    assert p["sides"]["ours_grpc@300"]["floor"] == f
    assert p["sides"]["etcd@300"]["ceiling"] < 2242
    r = p["ratios"]["C1"]
    assert (r["etcd_per_s"], r["etcd_from"], r["ratio"]) == (2242.0, "own tool", 1.5)
    c1 = s["claims"]["C1"]
    assert c1["ratios"] == [1.5] * 6
    assert (c1["under_threshold"], c1["missed"], c1["outcome"]) == (0, False, "held")
    assert "at least 1.50x etcd's in every run order (1.50x to 1.50x etcd's" in S.sentence(s, "C1")
    under = edited(raws[0], lambda x: shave(x, blocks_of(x, "ours_grpc")[0], f, 1))
    assert void_of(under) is None
    c1 = series_of([under, *raws[1:]])["claims"]["C1"]
    assert c1["min"] == (f * 15 - 1) / 15 / 2242 < 1.5
    assert (c1["under_threshold"], c1["outcome"]) == (1, "not held")


def test_not_decided_on_3_models_at_the_cap(good):
    raws = [redispatch(good[(i - 1) % 2], i, f"Model {'AB'[(i - 1) % 2]}") for i in range(1, 9)]
    s = series_of(raws)
    assert (s["dispatches"], s["ended"], s["cpu_models"]) == (8, True, ["Model A", "Model B"])
    assert s["claims"]["C1"]["outcome"] == "not decided on 3 models"
    x = S.sentence(s, "C1")
    assert (
        x.startswith("Not decided on 3 models: ") and "16 run orders of 8 jobs on 2 CPU models" in x
    )
    assert "8 dispatches, 0 void" in x
    # Before the cap the series is open: no outcome, no sentence.
    s = series_of(raws[:5])
    assert s["ended"] is False
    assert all(c["outcome"] is None for c in s["claims"].values())
    assert S.sentence(s, "C1") is None and "series OPEN" in S.text(s)[0]
    # Void dispatches use up the 8 and carry no model.
    voided = [None if i in (2, 4, 6) else r for i, r in enumerate(raws, start=1)]
    voided[7] = redispatch(good[1], 8, "Model C")
    s = series_of(voided)
    assert (s["scored_jobs"], len(s["void_jobs"]), s["cpu_models"]) == (
        5,
        3,
        ["Model A", "Model C"],
    )
    assert s["claims"]["C1"]["outcome"] == "not decided on 3 models"
    assert "8 dispatches, 3 void" in S.sentence(s, "C1")
    # Nothing scored at all.
    s = series_of([None] * 8)
    assert s["claims"]["C1"]["outcome"] == "not decided on 3 models"
    assert "no dispatch of 8 could be scored" in S.sentence(s, "C1")


def test_the_series_ends_at_three_models_and_takes_nothing_after(good):
    with pytest.raises(S.Refused, match="after the series ended"):
        series_of([*good, redispatch(good[1], 4, "Model D")])
    with pytest.raises(S.Refused, match="at most 8"):
        series_of([None] * 9)
    with pytest.raises(S.Refused, match="no dispatch"):
        series_of([])
    # Three models reached late: a void dispatch and a repeated model in between.
    s = series_of(
        [good[0], None, redispatch(good[0], 3), redispatch(good[1], 4), redispatch(good[2], 5)]
    )
    assert (s["ended"], s["dispatches"], s["scored_jobs"]) == (True, 5, 4)
    assert s["claims"]["C1"]["outcome"] == "held" and len(s["claims"]["C1"]["ratios"]) == 8


# ---------------------------------------------------------------- void and refused


def test_files_that_are_not_this_series_are_refused(good):
    for change, match in (
        ({"stage": "blind"}, "not a scored job"),
        ({"blind": True}, "not a scored job"),
        ({"commit": "d" * 40}, "ran commit"),
        ({"dispatch": 3}, "given as number 1"),
    ):
        with pytest.raises(S.Refused, match=match):
            series_of([good[0] | change])


def void_of(raw: dict | None, rc: int | None = 0) -> str | None:
    return S.void_reason(job(raw, "x", rc), raw["dispatch"] if raw else 1, COMMIT)


def test_job_level_void_rules(good):
    g = good[0]
    assert void_of(g) is None
    assert void_of(None) == "no result file"
    assert void_of(g | {"complete": False}) == "the job did not finish"
    assert void_of(g, rc=1) == "the job did not finish"
    assert void_of(g, rc=None) == "the job did not finish"
    for k, v in (("etcd_version", "v3.7.4"), ("etcd_commit", "0" * 40), ("etcd_sha256", "0" * 64)):
        assert void_of(g | {"pins": g["pins"] | {k: v}}) == "not the pinned etcd"
    for reported in (
        "",
        "etcd Version: 3.7.4;Git SHA: fa584c3;",
        "etcd Version: 3.7.5;Git SHA: 0000000;",
    ):
        assert (
            void_of(g | {"pins": g["pins"] | {"etcd_reported": reported}}) == "not the pinned etcd"
        )
    flags = {"ours": g["flags"]["ours"][:-1], "etcd": g["flags"]["etcd"]}  # fsync off on our side
    assert void_of(g | {"flags": flags}) == "not the frozen flags"
    flags = {"ours": g["flags"]["ours"], "etcd": [*g["flags"]["etcd"], "--unsafe-no-fsync"]}
    assert void_of(g | {"flags": flags}) == "not the frozen flags"
    assert void_of(g | {"host": g["host"] | {"cpu_models": ["A", "B"]}}) == "no single CPU model"
    assert void_of(g | {"host": g["host"] | {"cpu_models": []}}) == "no single CPU model"
    assert void_of(g | {"host": g["host"] | {"cpus": 2}}) == "not a 4-vCPU runner"
    assert void_of(g | {"order": list(R.block_order(2))}) == "procedure: block order"


def edited(raw: dict, fn) -> dict:
    out = copy.deepcopy(raw)
    fn(out)
    return out


def drop(raw: dict, pred) -> None:
    raw["records"] = [r for r in raw["records"] if not pred(r)]


def test_durability_and_tool_void_rules(good):
    g = good[0]
    serial = lambda r: r.get("kind") == "serial"  # noqa: E731
    tool = lambda r: r.get("kind") == "tool"  # noqa: E731
    assert void_of(edited(g, lambda x: drop(x, serial))) == "durability check missing"
    assert void_of(edited(g, lambda x: drop(x, lambda r: serial(r) and r["system"] == "etcd"))) == (
        "durability check missing"
    )

    def first(x, pred):
        return next(r for r in x["records"] if pred(r))

    # One sync short on either count, on either side: the check fails by the scorer's own sum.
    short = edited(g, lambda x: first(x, serial).update(strace_syncs=[1333, 1333, 1333]))
    assert void_of(short) == "durability check failed on ours"
    short = edited(g, lambda x: first(x, serial).update(counter_syncs=[3999, 0, 0]))
    assert void_of(short) == "durability check failed on ours"
    etcd_serial = lambda r: serial(r) and r["system"] == "etcd"  # noqa: E731
    short = edited(g, lambda x: first(x, etcd_serial).update(acked=1999))
    assert void_of(short) == "durability check failed on etcd"
    exact = edited(
        g, lambda x: first(x, serial).update(strace_syncs=[4000, 0, 0], counter_syncs=[0, 0, 4000])
    )
    assert void_of(exact) is None
    assert void_of(edited(g, lambda x: first(x, serial).update(error="Harness: x"))) == (
        "durability check did not run"
    )
    assert (
        void_of(edited(g, lambda x: first(x, serial).update(durable=False)))
        == "durability check missing"
    )
    # etcd's own tool: once per half, with a figure, as planned.
    assert void_of(edited(g, lambda x: drop(x, lambda r: tool(r) and r["pair"] == 1))) == (
        "etcd's own tool did not run in each half"
    )
    for change in ({"requests_per_s": 0}, {"requests_per_s": None}, {"ok": False}, {"error": "x"}):
        bad = edited(g, lambda x, c=change: first(x, tool).update(c))
        assert void_of(bad) == "etcd's own tool did not run in each half"
    for change in ({"clients": 10}, {"key_space": 1}, {"total": 100_000}):
        bad = edited(g, lambda x, c=change: first(x, tool).update(c))
        assert void_of(bad) == "etcd's own tool not run as the plan says"


def test_procedure_void_rules(good):
    g = good[0]

    def attempt(x, block=0, i=0):
        return ladder(x, block)[i]

    def reason(fn):
        return void_of(edited(g, fn))

    assert reason(lambda x: attempt(x).update(error="Harness: x")) == (
        "procedure: an attempt could not be run"
    )
    assert (
        reason(lambda x: attempt(x).update(rate=2500))
        == "procedure: an attempt not run as the plan says"
    )
    for k, v in (
        ("window_s", 10),
        ("warm_s", 0),
        ("conns", 8),
        ("pacers", 1),
        ("seed", 2),
        ("cap", 1),
    ):
        assert reason(lambda x, k=k, v=v: attempt(x)["client"].update({k: v})) == (
            "procedure: an attempt not run as the plan says"
        ), k
    # The binary arm ran on 8 connections, the gRPC arms on 100.
    assert attempt(g, 2)["client"]["conns"] == 8 and attempt(g, 0)["client"]["conns"] == 100
    assert reason(lambda x: attempt(x, 2)["client"].update(conns=100)) == (
        "procedure: an attempt not run as the plan says"
    )
    assert reason(lambda x: attempt(x)["client"].update(acked=29_999)) == (
        "procedure: a histogram that does not hold its acknowledged requests"
    )

    # A window that offered fewer requests than rate x window, every count consistent with it.
    def fewer(x):
        c = attempt(x)["client"]
        n = c["offered"] - 100
        assert n == c["rate"] * c["window_s"] - 100
        c.update(offered=n, acked=n)
        c["response_hist"] = [[c["response_hist"][0][0], n]]
        c["send_lag_hist"] = [[c["send_lag_hist"][0][0], n]]

    assert reason(fewer) == "procedure: an attempt not run as the plan says"
    assert (
        reason(lambda x: attempt(x)["client"].update(shed=1))
        == "procedure: counts that do not add up"
    )
    assert (
        reason(lambda x: attempt(x).pop("client"))
        == "procedure: an attempt without its client record"
    )
    assert reason(lambda x: attempt(x).pop("check")) == "procedure: an attempt without its check"
    for field in ("leader_stable", "members_alive"):
        assert reason(lambda x, f=field: attempt(x).pop(f)) == (
            "procedure: an attempt without its check"
        ), field
    assert reason(lambda x: attempt(x)["client"].update(send_lag_hist=[])) == (
        "procedure: a send-lag histogram that does not hold its sent requests"
    )
    assert reason(lambda x: attempt(x).update(pair=1)) == "procedure: a block in the wrong half"
    # A rate whose first attempt failed at 20 ms and has no second attempt.
    retried = [r for r in ladder(g, 1) if r["attempt"] == 2]
    assert retried, "the simulated etcd block has second attempts"
    assert (
        reason(lambda x: drop(x, lambda r: r is ladder(x, 1)[1] and r["attempt"] == 2)) is not None
    )
    assert reason(lambda x: drop(x, lambda r: r.get("block") == 1 and r.get("attempt") == 2)) == (
        "procedure: the second-attempt rule was not followed"
    )

    # A second attempt nobody was owed.
    def extra(x):
        i = x["records"].index(attempt(x))
        x["records"].insert(i + 1, copy.deepcopy(attempt(x)) | {"attempt": 2})

    assert reason(extra) == "procedure: the second-attempt rule was not followed"
    # A ladder that skips a rate, stops early, or is missing.
    assert reason(
        lambda x: drop(x, lambda r: r.get("block") == 0 and r.get("named_rate") == 4000)
    ) == ("procedure: not the ladder")
    last = ladder(g, 0)[-1]["named_rate"]
    assert reason(
        lambda x: drop(x, lambda r: r.get("block") == 0 and r.get("named_rate") == last)
    ) == ("procedure: a ladder stopped early")
    assert reason(lambda x: drop(x, lambda r: r.get("kind") == "ladder" and r["block"] == 5)) == (
        "procedure: a block is missing"
    )

    # A rate the rule did not name: the block's last rate moved by one, and a rate run after
    # the ladder had finished. Each record is consistent in itself.
    def retarget(r, rate):
        scale = {"rate": rate, "cap": rate, "offered": rate * 15, "acked": rate * 15}
        r["client"] = r["client"] | scale
        r["client"]["response_hist"] = [[r["client"]["response_hist"][0][0], rate * 15]]
        r["client"]["send_lag_hist"] = [[r["client"]["send_lag_hist"][0][0], rate * 15]]
        r["named_rate"] = r["rate"] = rate

    def move_last(x):
        for r in ladder(x, 0):
            if r["named_rate"] == last:
                retarget(r, last + 1)

    assert reason(move_last) == "procedure: not the ladder"

    def one_more(x):
        end = ladder(x, 0)[-1]
        more = copy.deepcopy(ladder(x, 0)[0])  # a passing attempt, so it needs no second
        retarget(more, last + 1)
        x["records"].insert(x["records"].index(end) + 1, more)

    assert reason(one_more) == "procedure: not the ladder"


def test_the_verdict_is_recomputed_from_the_attempts(good):
    """A rate the job treated as passing, whose histogram says it failed: the rates after it are
    not the ladder the rule produces, so the job is void rather than scored as it claimed."""
    g = good[0]
    slow = he.bucket(900 * MS)

    def spoil(x):
        for r in ladder(x, 0):
            if r["named_rate"] == 8000:
                r["client"]["response_hist"] = [[slow, r["client"]["acked"]]]

    assert void_of(edited(g, spoil)) in (
        "procedure: the second-attempt rule was not followed",
        "procedure: not the ladder",
    )


def test_sustain_void_rules(good):
    g = good[0]
    sus = lambda r: r.get("kind") == "sustain"  # noqa: E731
    assert void_of(edited(g, lambda x: drop(x, sus))) == "procedure: sustain"
    assert void_of(edited(g, lambda x: drop(x, lambda r: sus(r) and r["system"] == "etcd"))) == (
        "procedure: sustain"
    )

    def wrong_rate(x):
        for r in x["records"]:
            if sus(r) and r["system"] == "ours_grpc":
                r["named_rate"] = r["rate"] = 2000
                r["client"] = r["client"] | {"rate": 2000, "cap": 2000, "offered": 120_000}

    assert void_of(edited(g, wrong_rate)) == "procedure: sustain"

    def short_window(x):
        next(r for r in x["records"] if sus(r))["client"]["window_s"] = 15

    assert void_of(edited(g, short_window)) == (
        "procedure: sustain: an attempt not run as the plan says"
    )

    def stray(x):
        x["records"].append(next(r for r in x["records"] if sus(r)) | {"system": "ours_binary"})

    assert void_of(edited(g, stray)) == "procedure: sustain"


def test_a_system_that_passed_nothing_has_one_sustain_record_with_no_rate(tmp_path, monkeypatch):
    dead = {"ours_grpc": 1000.0, "etcd": 6_500.0, "ours_binary": 70_000.0}
    raw = make_job(tmp_path, monkeypatch, 1, "M1", dead)
    mine = lambda r: r.get("kind") == "sustain" and r["system"] == "ours_grpc"  # noqa: E731
    recs = [r for r in raw["records"] if mine(r)]
    assert len(recs) == 1 and recs[0]["named_rate"] is None
    assert void_of(raw) is None
    assert void_of(edited(raw, lambda x: drop(x, mine))) == "procedure: sustain"

    def twice(x):
        x["records"].append(copy.deepcopy(next(r for r in x["records"] if mine(r))))

    assert void_of(edited(raw, twice)) == "procedure: sustain"

    def named(x):
        next(r for r in x["records"] if mine(r))["named_rate"] = 2000

    assert void_of(edited(raw, named)) == "procedure: sustain"


def test_a_void_job_is_listed_and_not_scored(good):
    bad = good[1] | {"complete": False}
    s = series_of([good[0], bad, good[2]])
    assert s["void_jobs"] == [{"id": "run2", "dispatch": 2, "why": "the job did not finish"}]
    assert (s["scored_jobs"], s["cpu_models"], s["ended"]) == (2, ["Model A", "Model C"], False)
    assert "scored" not in s["jobs"][1]
    assert "  dispatch 2 (run2): VOID, the job did not finish" in S.text(s)


# ---------------------------------------------------------------- what stands beside a ratio


def test_notes_beside_the_ratio(tmp_path, monkeypatch):
    # etcd's own tool beat its ceiling: etcd is credited the tool's figure, and the row says so.
    s = series_of(three(tmp_path, monkeypatch, tool_per_s=9000.0))
    r = s["jobs"][0]["scored"]["pairs"][0]["ratios"]["C1"]
    assert (r["etcd_per_s"], r["etcd_from"]) == (9000.0, "own tool")
    assert "etcd is credited its own benchmark tool's figure in 6 of 6 run orders" in S.sentence(
        s, "C1"
    )
    # The tool's figure is read per run order: only the half where it beat the ceiling uses it.
    s = series_of(three(tmp_path, monkeypatch, tool_per_s={0: 9000.0, 1: 3000.0}))
    pairs = s["jobs"][0]["scored"]["pairs"]
    assert [p["ratios"]["C1"]["etcd_from"] for p in pairs] == ["own tool", "ceiling"]
    assert [p["tool_per_s"] for p in pairs] == [9000.0, 3000.0]
    assert pairs[0]["ratios"]["C1"]["ratio"] < pairs[1]["ratios"]["C1"]["ratio"]
    assert "its own benchmark tool's figure in 3 of 6 run orders" in S.sentence(s, "C1")
    # Our scored rate needed its second attempt, etcd's never did.
    floor = s["jobs"][0]["scored"]["pairs"][0]["sides"]["ours_grpc@300"]["floor"]
    raws = [
        make_job(tmp_path, monkeypatch, i, f"M{i}", flaky={("ours_grpc", floor)}) for i in (1, 2, 3)
    ]
    s = series_of(raws)
    side = s["jobs"][0]["scored"]["pairs"][0]["sides"]["ours_grpc@300"]
    assert side["floor"] == floor and side["floor_retried"] and side["scored_retried"]
    assert (
        "ours scored rate passed only on its second attempt in 6 of 6 run orders; "
        "the other side's never" in S.sentence(s, "C1")
    )
    assert "second attempt" not in S.sentence(s, "C2")  # the binary arm's rungs were not retried
    # Both sides retried at their scored rates: nothing to say.
    top = s["jobs"][0]["scored"]["pairs"][0]["sides"]["etcd@300"]["top_pass"]
    both = {("ours_grpc", floor), ("etcd", top)}
    raws = [make_job(tmp_path, monkeypatch, i, f"M{i}", flaky=both) for i in (1, 2, 3)]
    assert "second attempt" not in S.sentence(series_of(raws), "C1")

    # A system that does not hold its highest passing rate for 60 s.
    def tired(system, block, window_s):
        return CAP[system] / 2 if system == "etcd" and window_s == 60 else CAP[system]

    raws = [make_job(tmp_path, monkeypatch, i, f"M{i}", tired) for i in (1, 2, 3)]
    s = series_of(raws)
    assert s["jobs"][0]["scored"]["sustain"]["etcd"]["passes"]["300"] is False
    assert s["jobs"][0]["scored"]["sustain"]["ours_grpc"]["passes"]["300"] is True
    assert s["claims"]["C1"]["outcome"] == "held"  # the sustain rung is not part of the claim
    assert "etcd did not hold its highest passing rate for 60 s in 3 of 3 jobs" in S.sentence(
        s, "C1"
    )
    assert "sustain etcd at" in "\n".join(S.text(s)) and "300 ms FAILED" in "\n".join(S.text(s))
    # The sustain rungs are the two gRPC systems'. The note stands beside the binary arm's
    # claim as well, at that claim's bound.
    assert "etcd did not hold its highest passing rate for 60 s in 3 of 3 jobs" in S.sentence(
        s, "C2"
    )
    assert "ours" not in S.sentence(s, "C2").split("Beside it:")[1].split("Limits:")[0]

    # Ours does not hold it: said beside C1 as ours, and beside C2 as the other client path's
    # (the binary arm has no sustain rung of its own).
    def ours_tired(system, block, window_s):
        return CAP[system] / 2 if system == "ours_grpc" and window_s == 60 else CAP[system]

    s = series_of(three(tmp_path, monkeypatch, ours_tired))
    assert s["jobs"][0]["scored"]["sustain"]["ours_grpc"]["passes"]["300"] is False
    assert s["claims"]["C1"]["outcome"] == "held" and s["claims"]["C2"]["outcome"] == "held"
    c1, c2 = S.sentence(s, "C1"), S.sentence(s, "C2")
    assert "Beside it: ours did not hold its highest passing rate for 60 s in 3 of 3 jobs." in c1
    assert (
        "Beside it: ours through the gRPC client did not hold its highest passing rate for 60 s "
        "in 3 of 3 jobs." in c2
    )
    assert "through the gRPC client did not" not in c1 and "etcd did not hold" not in c1 + c2
    # Both held: nothing beside either claim about it.
    s = series_of(three(tmp_path, monkeypatch))
    assert "did not hold" not in S.sentence(s, "C1") + S.sentence(s, "C2")


def three(tmp, monkeypatch, capacity=CAP, **kw) -> list[dict]:
    return [make_job(tmp, monkeypatch, i, f"M{i}", capacity, **kw) for i in (1, 2, 3)]


def test_ours_passing_nothing_is_a_ratio_of_zero(tmp_path, monkeypatch):
    dead = {"ours_grpc": 1000.0, "etcd": 6_500.0, "ours_binary": 70_000.0}
    s = series_of(three(tmp_path, monkeypatch, dead))
    assert s["claims"]["C1"]["ratios"] == [0.0] * 6 and s["claims"]["C1"]["outcome"] == "not held"
    assert s["jobs"][0]["scored"]["sustain"]["ours_grpc"] == {
        "rate": None,
        "passes": None,
        "limited": None,
        "attempts": 0,
    }
    assert any("ours passed no rate; etcd" in line for line in S.text(s))
    x = S.sentence(s, "C1")
    assert "under 1.5x etcd's in 6 of 6 run orders (0.00x to 0.00x etcd's" in x


def test_etcd_passing_the_highest_rate_is_not_a_ratio_of_zero(tmp_path, monkeypatch):
    """etcd passes 128,000/s: nothing bounds it, so there is no ratio to print. The claim is
    not held, in the frozen words, with what ours acknowledged."""
    fast = {"ours_grpc": 21_000.0, "etcd": 1e9, "ours_binary": 70_000.0}
    s = series_of(three(tmp_path, monkeypatch, fast))
    c1 = s["claims"]["C1"]
    assert c1["ratios"] == [None] * 6 and (c1["min"], c1["max"]) == (None, None)
    assert (c1["etcd_passed_top"], c1["under_threshold"], c1["outcome"]) == (6, 0, "not held")
    r = s["jobs"][0]["scored"]["pairs"][0]["ratios"]["C1"]
    assert (r["ratio"], r["etcd_per_s"], r["unbounded"], r["ours_unbounded"]) == (None,) * 2 + (
        "top",
        None,
    )
    ours = math.floor(r["ours_per_s"])
    assert 20_000 < ours < 21_000
    x = S.sentence(s, "C1")
    assert x.startswith("Not held: this repo's replicated order entry")
    assert (
        "p99 under 300 ms: etcd passed the highest rate offered (128,000/s) in 6 of 6 run orders, "
        f"so its capacity is not bounded; ours acknowledged {ours:,}/s (no run order has a ratio, "
        "6 run orders of 3 jobs on 3 CPU models)." in x
    )
    assert any(
        "etcd not bounded (passed the highest rate offered); ratio none" in line
        for line in S.text(s)
    )
    # Both pass the highest rate: the ladder ran out, and the sentence says exactly that.
    both = {"ours_grpc": 1e9, "etcd": 1e9, "ours_binary": 1e9}
    s = series_of(three(tmp_path, monkeypatch, both))
    for claim in ("C1", "S100", "C2"):
        x = S.sentence(s, claim)
        assert s["claims"][claim]["outcome"] == "not held"
        assert (
            "both passed the highest rate offered (128,000/s) in 6 of 6 run orders: the ladder "
            "ran out, etcd's capacity is not bounded; ours acknowledged 128,000/s" in x
        ), claim
        assert "etcd passed the highest" not in x
    assert s["claims"]["S20"]["etcd_passed_top"] == 6
    # One run order of six is enough for "not held", and the others keep their ratios.

    def one_fast(system, block, window_s):
        return 1e9 if system == "etcd" and block == 1 else CAP[system]

    raws = [make_job(tmp_path, monkeypatch, 1, "M1", one_fast)]
    raws += [make_job(tmp_path, monkeypatch, i, f"M{i}") for i in (2, 3)]
    s = series_of(raws)
    c1 = s["claims"]["C1"]
    assert (c1["etcd_passed_top"], c1["under_threshold"], c1["outcome"]) == (1, 0, "not held")
    assert c1["ratios"].count(None) == 1 and c1["min"] >= 1.5
    x = S.sentence(s, "C1")
    assert "etcd passed the highest rate offered (128,000/s) in 1 of 6 run orders" in x
    assert "x etcd's in the 5 run orders with a ratio, 6 run orders of 3 jobs on 3 CPU models)" in x


# ---------------------------------------------------------------- a correctness check on our side


def test_a_failed_check_on_ours_is_a_result_not_a_void(tmp_path, monkeypatch):
    """Our replicas' logs differ on one attempt that met the timing rule. The job is scored
    (no replacement), the rate failed for ours, and every claim on that arm is not held in
    words that name the check, whatever the ratios are."""

    def logs_differ(system, rate, attempt, kind):
        hit = (system, rate, attempt, kind) == ("ours_grpc", 8000, 1, "ladder")
        return "replica logs differ" if hit else None

    raws = [make_job(tmp_path, monkeypatch, 1, "M1", check=logs_differ)]
    raws += [make_job(tmp_path, monkeypatch, i, f"M{i}") for i in (2, 3)]
    assert void_of(raws[0]) is None
    s = series_of(raws)
    assert (s["scored_jobs"], s["void_jobs"], len(s["cpu_models"])) == (3, [], 3)
    found = s["jobs"][0]["scored"]["findings"]
    assert [(f["arm"], f["rate"], f["attempt"], f["pair"], f["met_timing"]) for f in found] == [
        ("ours_grpc", 8000, 1, 0, True),
        ("ours_grpc", 8000, 1, 1, True),
    ]
    # The attempt failed, so the rate got its second attempt, which passed: the ratios are
    # what they would have been, and the claim is still not held.
    c1 = s["claims"]["C1"]
    assert min(c1["ratios"]) >= 1.5 and c1["under_threshold"] == 0
    assert (c1["outcome"], c1["missed"], len(c1["correctness_findings"])) == ("not held", True, 2)
    assert {f["dispatch"] for f in c1["correctness_findings"]} == {1}
    x = S.sentence(s, "C1")
    assert (
        "p99 under 300 ms: ours failed a correctness check at 8,000/s offered (replica logs "
        "differ; dispatch 1) and 1 more, in 1 of 3 scored jobs (" in x
    )
    assert x.startswith("Not held: ")
    for claim in ("S100", "S20"):
        assert s["claims"][claim]["outcome"] == "not held"
        assert "ours failed a correctness check at 8,000/s offered" in S.sentence(s, claim)
    # The binary arm's claim keeps its own outcome and carries the finding beside it.
    assert s["claims"]["C2"]["outcome"] == "held"
    assert (
        "Beside it: ours failed a correctness check through its other client path (replica logs "
        "differ at 8,000/s offered)" in S.sentence(s, "C2")
    )
    assert "    FINDING: ours_grpc ladder at 8000/s, attempt 1: replica logs differ" in S.text(s)

    # Both attempts fail the check: the rate fails for ours and the ladder goes below it.
    def always(system, rate, attempt, kind):
        return "rejected orders" if (system, rate) == ("ours_grpc", 8000) else None

    raws[0] = make_job(tmp_path, monkeypatch, 1, "M1", check=always)
    s = series_of(raws)
    side = s["jobs"][0]["scored"]["pairs"][0]["sides"]["ours_grpc@300"]
    assert 7_500 < side["floor"] < 8000 and side["ceiling"] == 8000
    assert s["claims"]["C1"]["under_threshold"] == 2  # under 8,000 / 6,500 is under 1.5

    # On the binary arm, and on a sustain rung: the same, for that arm's claims.
    def binary(system, rate, attempt, kind):
        return "replicas disagree" if (system, rate) == ("ours_binary", 2000) else None

    raws[0] = make_job(tmp_path, monkeypatch, 1, "M1", check=binary)
    s = series_of(raws)
    assert [s["claims"][c]["outcome"] for c in S.CLAIMS] == ["held", "held", "not held"] + [
        "not held"
    ]
    assert "ours failed a correctness check at 2,000/s offered" in S.sentence(s, "C2")
    assert "through its other client path (replicas disagree" in S.sentence(s, "C1")

    def sustain(system, rate, attempt, kind):
        return "rejected orders" if (system, kind, attempt) == ("ours_grpc", "sustain", 1) else None

    raws[0] = make_job(tmp_path, monkeypatch, 1, "M1", check=sustain)
    s = series_of(raws)
    assert s["claims"]["C1"]["outcome"] == "not held" and s["claims"]["C2"]["outcome"] == "held"
    assert s["jobs"][0]["scored"]["findings"][0]["kind"] == "sustain"

    # An attempt that also failed every bound (overload): listed, not a finding.
    def overloaded(system, rate, attempt, kind):
        return "not converged" if system == "ours_grpc" and rate >= 22_000 else None

    raws[0] = make_job(tmp_path, monkeypatch, 1, "M1", check=overloaded)
    s = series_of(raws)
    found = s["jobs"][0]["scored"]["findings"]
    assert found and not any(f["met_timing"] for f in found)
    assert s["claims"]["C1"]["outcome"] == "held" and "check" not in S.sentence(s, "C1")
    assert any(
        line.startswith("    check failed on an attempt over every bound: ours_grpc ladder at")
        for line in S.text(s)
    )


def test_a_failed_check_on_etcd_is_a_void_and_no_credit(tmp_path, monkeypatch):
    def hashes(system, rate, attempt, kind):
        return "member hashes differ" if (system, rate, attempt) == ("etcd", 4000, 2) else None

    raw = make_job(tmp_path, monkeypatch, 1, "M1", check=hashes)
    assert void_of(raw) == "check failed on etcd: member hashes differ"
    s = series_of([raw])
    assert s["scored_jobs"] == 0 and "scored" not in s["jobs"][0]

    # On an etcd attempt that failed every bound as well: recorded, scored.
    def overloaded(system, rate, attempt, kind):
        return "not converged" if system == "etcd" and rate >= 8000 else None

    raw = make_job(tmp_path, monkeypatch, 1, "M1", check=overloaded)
    assert void_of(raw) is None
    found = S.score_job(raw)["findings"]
    assert {(f["arm"], f["met_timing"]) for f in found} == {("etcd", False)}


# ---------------------------------------------------------------- a member dies, a leader changes

DIED = {"members_alive": False, "leader_stable": False, "check": "a member died"}
MOVED = {"leader_stable": False}


def test_an_etcd_member_that_dies_during_a_rung_voids_the_dispatch(tmp_path, monkeypatch):
    """A failure on the baseline's side is a void, never etcd failing a rate."""
    died = "an etcd member died during a rung"

    def at(*where):
        return lambda system, rate, attempt, kind: (
            DIED if (system, rate, attempt, kind)[: len(where)] == where else None
        )

    # On the first attempt at a rate whose second attempt passes: every rate and ratio is what
    # it would have been, and the dispatch is void all the same.
    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=at("etcd", 4000, 1))
    block = blocks_of(raw, "etcd")[0]
    at_4000 = [r for r in ladder(raw, block) if r["named_rate"] == 4000]
    assert [(r["attempt"], r["members_alive"]) for r in at_4000] == [(1, False), (2, True)]
    assert void_of(raw) == died
    s = series_of([raw])
    assert s["void_jobs"] == [{"id": "run1", "dispatch": 1, "why": died}]
    assert s["scored_jobs"] == 0 and "scored" not in s["jobs"][0] and s["cpu_models"] == []
    assert f"  dispatch 1 (run1): VOID, {died}" in S.text(s)
    # On both attempts: scored, this would have been etcd "failing" 4,000/s and being credited
    # 4,000/s as its upper bound, under the 6,500/s it passes here. Not scored: void.
    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=at("etcd", 4000))
    assert void_of(raw) == died
    side = S.score_job(raw)["pairs"][0]["sides"]["etcd@300"]
    assert side["ceiling"] == 4000 < 6_500 and 3_800 < side["top_pass"] < 4000
    # On an attempt that was over every bound as well, and on the sustain rung.
    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=at("etcd", 8000, 2))
    assert [r["members_alive"] for r in ladder(raw, block) if r["named_rate"] == 8000] == [
        True,
        False,
    ]
    assert void_of(raw) == died

    def in_sustain(system, rate, attempt, kind):
        return DIED if (system, kind, attempt) == ("etcd", "sustain", 1) else None

    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=in_sustain)
    assert all(r["members_alive"] for r in raw["records"] if r.get("kind") == "ladder")
    assert void_of(raw) == died

    # A member of OURS that dies is not a void: the attempt fails for ours, the job is scored.
    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=at("ours_grpc", 4000, 1))
    assert void_of(raw) is None
    found = S.score_job(raw)["findings"]
    assert {(f["arm"], f["rate"], f["attempt"], f["check"], f["met_timing"]) for f in found} == {
        ("ours_grpc", 4000, 1, "a member died", False)
    }
    raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=at("ours_grpc", 4000))
    assert void_of(raw) is None
    side = S.score_job(raw)["pairs"][0]["sides"]["ours_grpc@300"]
    assert 3_800 < side["floor"] < 4000 and side["ceiling"] == 4000


def test_a_leader_change_is_a_failed_attempt_on_either_side(tmp_path, monkeypatch):
    """Every member alive and the leader moved: the attempt fails the timing rule, the job is
    scored, and a rate where it happens twice is a failed rate, for etcd as for ours."""
    for system in ("etcd", "ours_grpc"):

        def moved(s, rate, attempt, kind, system=system):
            return MOVED if (s, rate, kind) == (system, 4000, "ladder") else None

        raw = make_job(tmp_path, monkeypatch, 1, "M1", fault=moved)
        hit = [r for r in ladder(raw, blocks_of(raw, system)[0]) if r["named_rate"] == 4000]
        assert [(r["leader_stable"], r["members_alive"]) for r in hit] == [(False, True)] * 2
        assert void_of(raw) is None, system
        job = S.score_job(raw)
        side = job["pairs"][0]["sides"][f"{system}@300"]
        assert side["ceiling"] == 4000 and 3_800 < side["top_pass"] < 4000, system
        assert job["findings"] == []


# ---------------------------------------------------------------- client-limited rates


def test_a_client_limited_failure_does_not_bound_etcd(tmp_path, monkeypatch):
    """The client hands requests over 40 ms late whenever it drives etcd at 8,000/s or more.
    etcd's first failing rate (8,000) and its bisection failures up there say nothing about
    etcd, so they do not bound it."""

    def late(threshold):
        return lambda system, rate: 40.0 if system == "etcd" and rate >= threshold else 0.05

    # Ours passed rates up to about 20,500/s through the same client in the same job, so the
    # client was shown to drive those rates: etcd's failures below that count as etcd's.
    s = series_of(three(tmp_path, monkeypatch, lag_ms=late(6_600)))
    job = s["jobs"][0]["scored"]
    side = job["pairs"][0]["sides"]["etcd@300"]
    assert side["limited"] and min(side["limited"]) > 6_500
    assert (side["ceiling"], side["skipped"]) == (side["ceiling_raw"], [])
    assert job["client_proven"]["300"] >= max(side["limited"])
    assert job["client_limited"]["etcd@300"] == side["limited"]
    assert s["claims"]["C1"]["outcome"] == "held"
    x = S.sentence(s, "C1")
    assert "client-limited rates at this bound: ours in 0, etcd in 6 of 6 run orders" in x
    assert "moved past" not in x
    assert any(
        line.startswith("    client-limited rates at 300 ms: ours_grpc none; etcd [")
        for line in S.text(s)
    )
    # Ours cannot prove the client there (it passes under 5,000/s): etcd's failures at
    # client-limited rates do not count, every failing rate etcd has is one, so etcd is not
    # bounded and the claim is not held, in words.
    weak = {"ours_grpc": 5_000.0, "etcd": 6_500.0, "ours_binary": 70_000.0}
    s = series_of(three(tmp_path, monkeypatch, weak, lag_ms=late(6_600)))
    job = s["jobs"][0]["scored"]
    side = job["pairs"][0]["sides"]["etcd@300"]
    assert job["client_proven"]["300"] < 5_000
    assert (side["ceiling"], side["unbounded"]) == (None, "client")
    assert side["ceiling_raw"] is not None and side["skipped"] == side["limited"]
    c1 = s["claims"]["C1"]
    assert (c1["etcd_only_client_limited"], c1["etcd_passed_top"], c1["outcome"]) == (
        6,
        0,
        "not held",
    )
    x = S.sentence(s, "C1")
    assert (
        "p99 under 300 ms: every rate etcd failed was client-limited in 6 of 6 run orders, so "
        "its capacity is not bounded; ours acknowledged 4," in x
    )
    assert any(
        "etcd not bounded (every rate it failed was client-limited); ratio none" in line
        for line in S.text(s)
    )
    # The binary arm is another client path: its passes prove nothing about the gRPC client,
    # so C2 reads the same unbounded etcd.
    assert s["claims"]["C2"]["etcd_only_client_limited"] == 6

    # The client is late only at 8,000/s, which is not etcd's lowest failing rate: nothing moves.
    def late_at_8000(system, rate):
        return 40.0 if system == "etcd" and rate == 8000 else 0.05

    s = series_of(three(tmp_path, monkeypatch, weak, lag_ms=late_at_8000))
    side = s["jobs"][0]["scored"]["pairs"][0]["sides"]["etcd@300"]
    assert (side["limited"], side["skipped"]) == ([8000], [])
    assert side["ceiling"] == side["ceiling_raw"] < 8000
    assert "moved past" not in S.sentence(s, "C1")

    # The client is late at etcd's lowest failing rates (4,177 and 4,362/s) and ours passed
    # only 4,000/s: etcd's ceiling moves up to the first failing rate the client drove on
    # time, and the row says the bound was moved.
    low = {"ours_grpc": 4_050.0, "etcd": 4_100.0, "ours_binary": 70_000.0}

    def late_low(system, rate):
        return 40.0 if system == "etcd" and 4_100 <= rate < 4_500 else 0.05

    s = series_of(three(tmp_path, monkeypatch, low, lag_ms=late_low))
    job = s["jobs"][0]["scored"]
    side = job["pairs"][0]["sides"]["etcd@300"]
    assert job["client_proven"]["300"] == 4000 == side["top_pass"]
    assert (side["ceiling_raw"], side["skipped"], side["ceiling"]) == (4177, [4177, 4362], 4757)
    r = job["pairs"][0]["ratios"]["C1"]
    assert (r["etcd_per_s"], r["etcd_from"], r["ratio"]) == (4757.0, "ceiling", 4000 / 4757)
    x = S.sentence(s, "C1")
    assert "etcd's upper bound was moved past client-limited rates in 6 of 6 run orders" in x


def test_the_client_is_proven_by_the_higher_of_our_two_blocks(tmp_path, monkeypatch):
    """Ours tops out near 20,500/s in one half and under 5,000/s in the other. The client was
    shown to drive the higher: etcd's client-limited failures between the two count as etcd's,
    in both halves."""

    def late(system, rate):
        return 40.0 if system == "etcd" and rate >= 6_600 else 0.05

    s = series_of(three(tmp_path, monkeypatch, per_pair(5_000.0), lag_ms=late))
    job = s["jobs"][0]["scored"]
    tops = [p["sides"]["ours_grpc@300"]["top_pass"] for p in job["pairs"]]
    assert tops[1] < 5_000 < 20_000 < tops[0]
    assert job["client_proven"]["300"] == tops[0]
    for p in job["pairs"]:
        side = p["sides"]["etcd@300"]
        assert side["limited"] and tops[1] < min(side["limited"]) <= max(side["limited"]) < tops[0]
        assert (side["ceiling"], side["skipped"], side["unbounded"]) == (
            side["ceiling_raw"],
            [],
            None,
        )
        assert side["ceiling"] in side["limited"]
        assert p["ratios"]["C1"]["ratio"] is not None


def test_a_rate_limited_in_one_run_order_only_is_still_listed(good):
    """The client was late at etcd's 2,000/s in the first half only (etcd still passes it: a
    client-limited attempt that meets the timing rule passes for etcd)."""

    def late(x):
        for r in ladder(x, blocks_of(x, "etcd")[0]):
            if r["named_rate"] == 2000:
                c = r["client"]
                c["send_lag_hist"] = [[he.bucket(40 * MS), c["offered"]]]

    one = edited(good[0], late)
    assert void_of(one) is None
    job = S.score_job(one)
    assert [p["sides"]["etcd@300"]["limited"] for p in job["pairs"]] == [[2000], []]
    assert job["client_limited"]["etcd@300"] == [2000]
    assert job["client_limited"]["ours_grpc@300"] == []
    assert (
        "    client-limited rates at 300 ms: ours_grpc none; etcd [2000]; ours_binary none"
        in S.text(series_of([one, *good[1:]]))
    )


def test_a_client_limited_rate_never_passes_for_ours(tmp_path, monkeypatch):
    """The client is 40 ms late whenever it drives ours at 8,000/s or more: those attempts meet
    the timing rule and still do not pass, so ours is credited under 8,000/s."""

    def late(system, rate):
        return 40.0 if system == "ours_grpc" and rate >= 8000 else 0.05

    s = series_of(three(tmp_path, monkeypatch, lag_ms=late))
    job = s["jobs"][0]["scored"]
    side = job["pairs"][0]["sides"]["ours_grpc@300"]
    assert (side["floor"], side["top_pass"]) == (side["floor"], side["floor"])
    assert 7_500 < side["floor"] < 8000 and 8000 in side["limited"]
    assert job["client_proven"]["300"] == side["floor"]
    c1 = s["claims"]["C1"]
    assert c1["outcome"] == "not held" and c1["under_threshold"] == 6
    assert "client-limited rates at this bound: ours in 6, etcd in 0 of 6" in S.sentence(s, "C1")
    assert job["sustain"]["ours_grpc"]["limited"] == {"300": False, "100": False, "20": False}
    # 5 ms late limits a rate at 20 ms only (over 2 ms, under 10 and 30).
    s = series_of(three(tmp_path, monkeypatch, lag_ms=lambda system, rate: 5.0))
    job = s["jobs"][0]["scored"]
    assert job["client_limited"]["ours_grpc@300"] == [] == job["client_limited"]["etcd@100"]
    assert job["client_limited"]["ours_grpc@20"] and job["client_limited"]["etcd@20"]
    assert job["pairs"][0]["sides"]["ours_grpc@20"]["floor"] is None
    assert s["claims"]["C1"]["outcome"] == "held" and s["claims"]["S20"]["outcome"] == "not held"


# ---------------------------------------------------------------- build | check


def write_dir(root: Path, name: str, raw: dict | None, rc: int | None = 0) -> Path:
    d = root / name
    (d / "out").mkdir(parents=True)
    if raw is not None:
        (d / "out" / S.RESULT_NAME).write_text(json.dumps(raw))
    if rc is not None:
        (d / "offload.log").write_text(f"some line\n--- rc={rc}\n--- reaped 0\n")
    return d


def test_build_and_check(good, tmp_path, capsys):
    dirs = [write_dir(tmp_path, f"5200{i}", r) for i, r in enumerate(good, start=1)]
    out = tmp_path / "score.json"
    assert S.main(["x", "build", str(out), COMMIT, *map(str, dirs)]) == 0
    printed = capsys.readouterr().out
    assert "C1: held" in printed and "dispatch 2 (52002): Model B" in printed
    doc = json.loads(out.read_text())
    assert doc["prediction"] == "bench/predictions/2026-12-30-repl-h2h-etcd.md"
    assert [j["id"] for j in doc["raw"]] == ["52001", "52002", "52003"]
    assert doc["raw"][0]["raw"] == json.loads(json.dumps(good[0], sort_keys=True))
    assert doc["sentences"]["C1"] == S.sentence(doc["series"], "C1")
    assert S.main(["x", "check", str(out)]) == 0
    assert S.main(["x", "check", str(out), *map(str, dirs)]) == 0
    assert "check: same" in capsys.readouterr().out
    # A changed figure, a changed sentence, a changed raw record, another folder: DIFFERENT.
    for change in (
        lambda d: d["series"]["claims"]["C1"]["ratios"].__setitem__(0, 9.9),
        lambda d: d["sentences"].__setitem__(
            "C1", d["sentences"]["C1"].replace("Held", "Held easily")
        ),
        lambda d: d["raw"][0]["raw"]["records"][10]["client"].__setitem__("acked", 1),
        lambda d: d["series"]["claims"]["S20"].__setitem__("outcome", "held"),
    ):
        bad = copy.deepcopy(doc)
        change(bad)
        other = tmp_path / "bad.json"
        other.write_text(json.dumps(bad))
        assert S.main(["x", "check", str(other)]) in (1, 2)
    other_dirs = [dirs[0], dirs[2], dirs[1]]
    assert S.main(["x", "check", str(out), *map(str, other_dirs)]) == 1
    # A job whose command exited non-zero, and one that left no file, are void dispatches.
    dirs2 = [
        dirs[0],
        write_dir(tmp_path, "52009", good[1], rc=1),
        write_dir(tmp_path, "52010", None),
    ]
    assert S.main(["x", "build", str(out), COMMIT, *map(str, dirs2)]) == 0
    doc = json.loads(out.read_text())
    assert [v["why"] for v in doc["series"]["void_jobs"]] == [
        "the job did not finish",
        "no result file",
    ]
    # Refused inputs exit 2 and write nothing.
    out2 = tmp_path / "refused.json"
    assert S.main(["x", "build", str(out2), "d" * 40, *map(str, dirs)]) == 2
    assert not out2.exists() and "REFUSED" in capsys.readouterr().out
    assert S.main(["x"]) == 2


def test_two_result_files_in_one_folder_are_no_result_file(good, tmp_path):
    d = write_dir(tmp_path, "52001", good[0])
    one = S.load(d)
    assert (one["files"], one["rc"]) == (1, 0) and one["raw"] is not None
    (d / "again").mkdir()
    (d / "again" / S.RESULT_NAME).write_text(json.dumps(good[0]))
    two = S.load(d)
    assert (two["raw"], two["files"], two["rc"]) == (None, 2, 0)
    assert S.void_reason(two, 1, COMMIT) == "no result file"


def test_the_scorer_restates_the_plan():
    """The constants the prediction quotes, in one place a reader can diff against it."""
    assert (S.THRESHOLD, S.MODELS_NEEDED, S.MAX_DISPATCHES, S.RUNNER_CPUS) == (1.5, 3, 8, 4)
    assert S.CLAIMS == {
        "C1": ("ours_grpc", 300),
        "S100": ("ours_grpc", 100),
        "S20": ("ours_grpc", 20),
        "C2": ("ours_binary", 300),
    }
    assert H.OursCluster(Path("b"), Path("r"), None).flags() == S.OURS_FLAGS
    assert H.EtcdCluster(Path("e"), Path("r"), None).flags() == S.ETCD_FLAGS
    assert S.WHERE == "a single 4-vCPU runner, one shared virtual disk, loopback"
    assert (
        S.LIMITS
        == "one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines"
    )
    assert S.SYNC == "fsync on both: an answer waits for a majority of disks"
