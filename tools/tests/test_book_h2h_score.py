"""scripts/book_h2h_score.py: rounding against this repo, the void rules, figures per order
group, and claims judged on unrounded values."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "book_h2h_score", REPO / "scripts" / "book_h2h_score.py"
)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

COMMIT = "e" * 40
BUILD = {
    "type": "Release",
    "compiler": "GNU 15.2.0",
    "cxx_flags": "",
    "cxx_flags_config": "-O3 -DNDEBUG",
    "one_binary_both_arms": True,
    "liquibook_commit": sc.LB_COMMIT,
    "liquibook": True,
    "stamp": "rdtsc",
}
HOST = {"cpu_model": "Test CPU", "constant_tsc": True, "nonstop_tsc": True}
RATE = {"ours": 10e6, "liquibook": 2e6}  # ops/s per arm in the fake runs
OPS = {"bx": 4_839_295, "flow": 1_012_310, "phases": 450_000, "ptlike": 1_000_000}


def time_json(s: str, arm: str, rate: float) -> dict:
    ops = OPS[s]
    segs = (
        [
            {"name": n, "ops": o}
            for n, o in (
                ("add", 200_000),
                ("cancel", 200_000),
                ("seed", 200_000),
                ("match", 50_000),
            )
        ]
        if s == "phases"
        else [{"name": s, "ops": ops}]
    )
    seg_ns = [int(x["ops"] * 1e9 / rate) if x["name"] != "seed" else 0 for x in segs]
    wall = [
        {
            "ops": ops,
            "ns": int(ops * 1e9 / rate),
            "window_ns": int(ops * 1e9 / rate),
            "ops_per_s": rate,
            "segment_ns": seg_ns,
            "rusage": {"nivcsw": 1},
        }
        for _ in range(sc.PASSES)
    ]
    per_op_ns = 1e9 / rate
    lat = [
        {
            "ops": ops,
            "classes": {
                c: {
                    "n": 100,
                    "p50_ns": per_op_ns,
                    "p99_ns": 3 * per_op_ns,
                    "sum_ns": 100 * per_op_ns,
                }
                for c in ("add", "match", "cancel")
            },
        }
        for _ in range(sc.LAT_PASSES)
    ]
    return {
        "blind": False,
        "build": dict(BUILD),
        "host": dict(HOST),
        "tsc": {"residual": 1e-5, "ticks_per_ns": 2.0},
        "stamp_overhead_ticks": 0,
        "pinned": True,
        "wall": wall,
        "latency": lat,
        "stream": {"segments": segs},
        "hash": {"fills": "1", "book": "2"},
        "classes": {"add": 1},
        "arm": arm,
    }


def make_dispatch(tmp: Path, rates=RATE, mutate=None) -> Path:
    d = tmp / "d"
    d.mkdir()
    files = {}
    for s in sc.STREAMS:
        files[f"parity-{s}"] = {"parity": {"equal": True}}
        files[f"counters-{s}"] = {"liquibook_counters": {"cancel_walked": {"mean": 3.0}}}
        for i, arm in enumerate(sc.ORDER):
            files[f"time-{s}-{i}-{arm}"] = time_json(
                s, arm, rates[arm] if callable(rates) is False else rates(s, i, arm)
            )
        for arm in sc.ARMS:
            files[f"alloc-{s}-{arm}"] = {
                "alloc": {"ops": 100, "allocations": 0 if arm == "ours" else 50}
            }
    if mutate:
        mutate(files)
    for k, v in files.items():
        (d / f"{k}.json").write_text(json.dumps(v))
    (d / "liquibook.sha256").write_bytes(sc.LB_MANIFEST.read_bytes())
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        "RESULT book_h2h_job stage=scored ok=1 bad=0\n--- rc=0 seconds=600\n"
    )
    return d


def test_rounding_goes_against_us_in_every_direction():
    assert sc.against_us(2.348, "ratio") == "2.34"
    assert sc.against_us(0.999, "ratio") == "0.99"  # theirs faster: still down
    assert sc.against_us(1.231, "ours_cost") == "1.24"
    assert sc.against_us(1.231, "their_cost") == "1.23"
    assert sc.against_us(1.239, "their_cost") == "1.23"
    assert sc.against_us(5.001, "their_rate") == "5.01"
    assert sc.against_us(5.009, "ours_rate") == "5.00"
    assert sc.against_us(812.2, "ours_cost", 0) == "813"
    assert sc.against_us(2.34, "ratio") == "2.34"  # exact stays (no float drift down)
    assert sc.against_us(1.24, "ours_cost") == "1.24"
    assert sc.against_us(None, "ratio") == "n/a"


def test_a_clean_dispatch_scores_every_claim(tmp_path):
    a = sc.score(sc.load(make_dispatch(tmp_path)), COMMIT)
    assert a["void"] == []
    assert a["figures"]["bx"]["blended"]["ratio"] == pytest.approx(5.0)
    assert a["figures"]["bx"]["blended"]["groups"]["ours_first"] == pytest.approx(5.0)
    assert not a["claims"]["1_bx_blended"]["held"]  # 5.0 is above the two-sided band
    assert a["primary_wording"].startswith("faster than Liquibook on a real day")
    assert "5.00" in a["primary_wording"]
    assert not a["claims"]["2_flow_blended"]["held"]  # 5 < 10
    assert a["claims"]["2_flow_blended"]["in_band"] is False
    assert a["claims"]["3a_phase_cancel"]["held"] and not a["claims"]["3a_phase_cancel"]["in_band"]
    assert a["claims"]["4a_bx_add"]["ratio"] == pytest.approx(5.0)
    assert a["figures"]["phases"]["phase_cancel"]["ratio"] == pytest.approx(5.0)
    assert a["figures"]["bx"]["latency"]["add"]["p99_ns"]["theirs_over_ours"] == pytest.approx(5.0)
    assert a["figures"]["bx"]["alloc_per_op"] == {"ours": 0.0, "liquibook": 0.5}
    assert not a["primary_held"]


def test_a_claim_must_hold_in_each_order_group(tmp_path):
    # Liquibook fast in one process that ran first in its pair: the median over all its
    # processes still gives 10 (flow's bound), but the liquibook_first group gives 4.
    def rates(s, i, arm):
        if arm == "ours":
            return 10e6
        return 4e6 if i == 2 else 1e6

    a = sc.score(sc.load(make_dispatch(tmp_path, rates)), COMMIT)
    c = a["claims"]["2_flow_blended"]
    assert c["ratio"] == pytest.approx(10.0)
    assert c["groups"]["liquibook_first"] == pytest.approx(4.0)
    assert not c["held"]


def test_claims_use_unrounded_values(tmp_path):
    # 9.9999 prints as 9.99 and does not hold; 10 exactly holds. 1.6000001 is outside.
    a = sc.score(sc.load(make_dispatch(tmp_path, {"ours": 9.9999e6, "liquibook": 1e6})), COMMIT)
    assert not a["claims"]["2_flow_blended"]["held"]
    assert "9.99" in " ".join(sc.text(a))
    b_dir = tmp_path / "b"
    b_dir.mkdir()
    b = sc.score(sc.load(make_dispatch(b_dir, {"ours": 10e6, "liquibook": 1e6})), COMMIT)
    assert b["claims"]["2_flow_blended"]["held"]
    c_dir = tmp_path / "c"
    c_dir.mkdir()
    c = sc.score(sc.load(make_dispatch(c_dir, {"ours": 1.6000001e6, "liquibook": 1e6})), COMMIT)
    assert not c["primary_held"]
    assert c["primary_wording"] == (
        "faster than Liquibook on a real day (BX, 2019-12-30): ours/Liquibook 1.60"
    )


@pytest.mark.parametrize(
    "mutate,reason",
    [
        (lambda f: f["parity-bx"]["parity"].update(equal=False), "parity not equal: bx"),
        (lambda f: f["time-flow-3-ours"].update(blind=True), "blind run flow 3"),
        (lambda f: f["time-bx-1-liquibook"]["tsc"].update(residual=0.01), "tsc residual"),
        (lambda f: f["time-bx-1-liquibook"]["host"].update(nonstop_tsc=False), "no invariant TSC"),
        (
            lambda f: f["time-bx-2-liquibook"].update(build=dict(BUILD, cxx_flags="-O0")),
            "compiler flags differ",
        ),
        (
            lambda f: f["time-bx-2-liquibook"].update(hash={"fills": "9", "book": "2"}),
            "did different work: bx",
        ),
        (lambda f: f["time-ptlike-0-ours"].update(pinned=False), "not pinned"),
        (lambda f: f["time-phases-0-ours"]["wall"][0].update(ops=1), "ops per pass"),
        (
            lambda f: f["time-bx-0-ours"]["host"].update(cpu_model="Other"),
            "more than one CPU model",
        ),
        (lambda f: f.pop("time-bx-7-ours"), "missing time file bx 7"),
        (lambda f: f["time-bx-1-liquibook"]["tsc"].pop("residual"), "tsc residual"),
        (lambda f: f["time-flow-4-ours"]["latency"][2].update(ops=7), "ops per pass"),
        (lambda f: f["time-flow-5-liquibook"]["latency"].pop(), "pass count: flow 5"),
        (lambda f: f["time-bx-0-ours"]["wall"][3].pop("window_ns"), "without window_ns"),
        (
            lambda f: [
                t["build"].update(liquibook_commit="0" * 40)
                for k, t in f.items()
                if k.startswith("time-")
            ],
            "not built against Liquibook",
        ),
        (
            lambda f: [
                w["rusage"].update(nivcsw=1000)
                for i in (1, 2)
                for w in f[f"time-bx-{i}-liquibook"]["wall"]
            ],
            "involuntary switches/s: bx liquibook",
        ),
    ],
)
def test_void_rules(tmp_path, mutate, reason):
    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=mutate)), COMMIT)
    assert any(reason in v for v in a["void"]), a["void"]
    assert "claims" not in a


def test_log_rules_void(tmp_path):
    d = make_dispatch(tmp_path)
    log = (d / "offload.log").read_text()
    (d / "offload.log").write_text(log.replace("--- rc=0", "--- rc=1"))
    assert "rc not 0" in sc.score(sc.load(d), COMMIT)["void"]
    (d / "offload.log").write_text(log.replace("stage=scored", "stage=dry"))
    assert any("scored stage" in v for v in sc.score(sc.load(d), COMMIT)["void"])
    assert "log does not name the commit" in sc.score(sc.load(d), "f" * 40)["void"]
    (d / "offload.log").write_text(log)
    (d / "liquibook.sha256").write_bytes(b"x")
    assert "liquibook sha256 manifest differs" in sc.score(sc.load(d), COMMIT)["void"]


def test_build_scores_the_first_dispatch_that_is_not_void_and_check_repeats_it(tmp_path):
    bad = tmp_path / "one"
    bad.mkdir()
    good = tmp_path / "two"
    good.mkdir()
    b = make_dispatch(bad, mutate=lambda f: f["parity-flow"]["parity"].update(equal=False))
    g = make_dispatch(good)
    out = tmp_path / "out.json"
    doc = sc.build(out, COMMIT, [b, g])
    assert doc["attempts"][0]["void"] and doc["scored"]["dir"] == "d"
    assert doc["scored"] == doc["attempts"][1]
    assert sc.main(["x", "check", str(out), str(b), str(g)]) == 0
    with pytest.raises(SystemExit):
        sc.build(out, COMMIT, [g, g, g, g])
    d2 = copy.deepcopy(json.loads(out.read_text()))
    d2["attempts"][1]["claims"]["1_bx_blended"]["ratio"] = 1.0
    out.write_text(json.dumps(d2))
    assert sc.main(["x", "check", str(out), str(b), str(g)]) == 1


def test_a_long_pass_is_not_hit_for_its_length(tmp_path):
    # 124 switches in a 10 s pass (12.4/s) is not contention; 124 in 0.1 s would be.
    def long(f):
        for i in (1, 2, 5, 6):
            for w in f[f"time-flow-{i}-liquibook"]["wall"]:
                w["window_ns"] = 10_000_000_000
                w["rusage"]["nivcsw"] = 124

    assert sc.score(sc.load(make_dispatch(tmp_path, mutate=long)), COMMIT)["void"] == []
    short = tmp_path / "short"
    short.mkdir()

    def brief(f):
        for i in (1, 2):
            for w in f[f"time-flow-{i}-liquibook"]["wall"]:
                w["window_ns"] = 100_000_000
                w["rusage"]["nivcsw"] = 124

    v = sc.score(sc.load(make_dispatch(short, mutate=brief)), COMMIT)["void"]
    assert any("switches/s: flow liquibook" in x for x in v)


@pytest.mark.parametrize(
    "ours,lb,case,held",
    [
        (0.5e6, 1e6, "Liquibook is faster", False),
        (1.0e6, 1e6, "about as fast as Liquibook", True),
        (1.6e6, 1e6, "about as fast as Liquibook", True),
        (1.61e6, 1e6, "faster than Liquibook", False),
        (0.6e6, 1e6, "about as fast as Liquibook", True),
    ],
)
def test_primary_is_two_sided_with_frozen_wording(tmp_path, ours, lb, case, held):
    a = sc.score(sc.load(make_dispatch(tmp_path, {"ours": ours, "liquibook": lb})), COMMIT)
    assert a["primary_held"] is held
    assert a["primary_wording"].startswith(case)


def test_inside_overall_but_not_in_a_group_says_so(tmp_path):
    def rates(s, i, arm):
        if arm == "ours":
            return 1.0e6
        return 0.5e6 if i in (2, 6) else 1.0e6  # liquibook_first group: 2.0

    a = sc.score(sc.load(make_dispatch(tmp_path, rates)), COMMIT)
    assert not a["primary_held"]
    assert "not inside the band in every order group" in a["primary_wording"]


def test_class_rate_takes_the_stamp_cost_out(tmp_path):
    def over(f):
        for k, t in f.items():
            if k.startswith("time-"):
                t["stamp_overhead_ticks"] = 2 * 20  # 20 ns at 2 ticks/ns

    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=over)), COMMIT)
    # fake per-op times: 100 ns ours (10M/s), 500 ns Liquibook; less 20 ns: 80 and 480
    assert a["figures"]["bx"]["class_rate"]["add"]["ours"] == pytest.approx(1e9 / 80)
    assert a["claims"]["4a_bx_add"]["ratio"] == pytest.approx(6.0)


def test_the_scorer_holds_the_predictions_numbers_and_strings():
    import re

    text = re.sub(r"\s+", " ", sc.PREDICTION.read_text())
    for name, c in sc.CLAIMS.items():
        if c["kind"] == "two_sided":
            assert f"in [{c['lo']}, {c['hi']}]" in text, name
        else:
            assert f"at or above {c['lo']:g}" in text, name
        if c.get("band"):
            assert f"{c['band'][0]:g} to {c['band'][1]:g}" in text, name
    for w in sc.WORDING.values():
        assert w.split(": ours/Liquibook")[0] in text
    assert sc.FLOW_LABEL in text
    assert "Liquibook is faster on <op> on the real day" in text
    assert f"{sc.NIVCSW_RATE_CAP:g} involuntary switches per second" in text
    assert f"Over {sc.NIVCSW_HIT_MAX} hit passes" in text
    assert f"above {sc.TSC_RESIDUAL_MAX:g}" in text
    for s, n in sc.EXPECTED_OPS.items():
        assert f"{s} {n:,}" in text, s
    assert "Not run yet." in text


def test_class_wording_names_each_op_where_liquibook_is_faster(tmp_path):
    def slow_cancel(f):
        for k, t in f.items():
            if k.startswith("time-bx-") and k.endswith("-ours"):
                for lp in t["latency"]:
                    lp["classes"]["cancel"]["sum_ns"] = 100 * 1000.0

    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=slow_cancel)), COMMIT)
    assert a["class_wording"] == {"cancel": "Liquibook is faster on cancel on the real day"}


def test_an_exact_zero_residual_is_not_void(tmp_path):
    def zero(f):
        for k, t in f.items():
            if k.startswith("time-"):
                t["tsc"]["residual"] = 0.0

    assert sc.score(sc.load(make_dispatch(tmp_path, mutate=zero)), COMMIT)["void"] == []


def hits(n: int):
    """n Liquibook bx wall passes at 1,000 switches in 1 s each (1,000/s: hit)."""

    def mutate(f):
        passes = [w for i in (1, 2, 5, 6) for w in f[f"time-bx-{i}-liquibook"]["wall"]]
        for w in passes[:n]:
            w["window_ns"] = 1_000_000_000
            w["rusage"]["nivcsw"] = 1000

    return mutate


def test_exactly_the_allowed_hit_passes_is_not_void_and_one_more_is(tmp_path):
    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=hits(sc.NIVCSW_HIT_MAX))), COMMIT)
    assert a["void"] == []
    more = tmp_path / "more"
    more.mkdir()
    b = sc.score(sc.load(make_dispatch(more, mutate=hits(sc.NIVCSW_HIT_MAX + 1))), COMMIT)
    assert any("involuntary switches/s: bx liquibook" in v for v in b["void"]), b["void"]


def test_the_switch_rate_uses_the_whole_pass_window_not_the_timed_ns(tmp_path):
    # 150 switches: over 200/s of a 0.5 s timed span, under it over the 1 s whole pass.
    def slow_reset(f):
        for i in (1, 2, 5, 6):
            for w in f[f"time-bx-{i}-liquibook"]["wall"]:
                w["ns"] = 500_000_000
                w["window_ns"] = 1_000_000_000
                w["rusage"]["nivcsw"] = 150

    assert sc.score(sc.load(make_dispatch(tmp_path, mutate=slow_reset)), COMMIT)["void"] == []


def test_a_dispatch_after_the_scored_one_is_void_and_the_first_is_scored(tmp_path):
    one, two, three = (tmp_path / n for n in ("one", "two", "three"))
    for d in (one, two, three):
        d.mkdir()
    a = make_dispatch(one, {"ours": 1.0e6, "liquibook": 1e6})
    b = make_dispatch(two, {"ours": 3.0e6, "liquibook": 1e6})
    c = make_dispatch(three, mutate=lambda f: f["parity-bx"]["parity"].update(equal=False))
    out = tmp_path / "out.json"
    doc = sc.build(out, COMMIT, [a, b, c])
    assert doc["scored"] == doc["attempts"][0]
    assert doc["scored"]["claims"]["1_bx_blended"]["ratio"] == pytest.approx(1.0)
    assert doc["attempts"][1] == {"dir": "d", "void": [sc.AFTER_SCORED]}
    assert sc.AFTER_SCORED in doc["attempts"][2]["void"]
    assert "claims" not in doc["attempts"][2]
    assert sc.main(["x", "check", str(out), str(a), str(b), str(c)]) == 0


def test_check_compares_scored_and_the_manifest_hash(tmp_path):
    g = make_dispatch(tmp_path)
    out = tmp_path / "out.json"
    sc.build(out, COMMIT, [g])
    assert sc.main(["x", "check", str(out), str(g)]) == 0
    doc = json.loads(out.read_text())
    doc["scored"]["primary_held"] = not doc["scored"]["primary_held"]
    out.write_text(json.dumps(doc))
    assert sc.main(["x", "check", str(out), str(g)]) == 1
    sc.build(out, COMMIT, [g])
    doc = json.loads(out.read_text())
    doc["manifest_sha256"] = "0" * 64
    out.write_text(json.dumps(doc))
    assert sc.main(["x", "check", str(out), str(g)]) == 1


def test_class_wording_applies_below_one_not_only_far_below(tmp_path):
    # Liquibook 500 ns per bx cancel; ours 500 / 0.95 ns: ratio 0.95, Liquibook faster.
    def cancel_095(f):
        for k, t in f.items():
            if k.startswith("time-bx-") and k.endswith("-ours"):
                for lp in t["latency"]:
                    lp["classes"]["cancel"]["sum_ns"] = 100 * 500 / 0.95

    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=cancel_095)), COMMIT)
    assert a["claims"]["4b_bx_cancel"]["ratio"] == pytest.approx(0.95)
    assert a["class_wording"] == {"cancel": "Liquibook is faster on cancel on the real day"}


def test_a_group_ratio_is_the_median_of_its_processes(tmp_path):
    # ours_first pairs (0, 1), (4, 5): ours 10M and 20M, median 15M, Liquibook 2M: 7.5.
    def rates(s, i, arm):
        if arm == "liquibook":
            return 2e6
        return {0: 10e6, 4: 20e6}.get(i, 15e6)

    a = sc.score(sc.load(make_dispatch(tmp_path, rates)), COMMIT)
    g = a["figures"]["bx"]["blended"]["groups"]
    assert g["ours_first"] == pytest.approx(7.5)
    assert g["liquibook_first"] == pytest.approx(7.5)


def test_a_process_rate_is_the_median_of_its_passes(tmp_path):
    def spread(f):
        for k, t in f.items():
            if k.startswith("time-bx-") and k.endswith("-ours"):
                for w, r in zip(t["wall"], (1e6, 2e6, 3e6, 4e6, 100e6), strict=True):
                    w["ops_per_s"] = r

    a = sc.score(sc.load(make_dispatch(tmp_path, mutate=spread)), COMMIT)
    assert a["figures"]["bx"]["blended"]["ours"] == pytest.approx(3e6)
    assert a["figures"]["bx"]["blended"]["ratio"] == pytest.approx(1.5)


def test_a_zero_window_is_void(tmp_path):
    # Added after the pin (m43, a mutant that took 0 as present): the pinned scorer already
    # voids it; the scorer itself is unchanged from book-h2h-pin.
    def zero(f):
        f["time-flow-6-liquibook"]["wall"][1]["window_ns"] = 0

    v = sc.score(sc.load(make_dispatch(tmp_path, mutate=zero)), COMMIT)["void"]
    assert "wall pass without window_ns: flow 6" in v
