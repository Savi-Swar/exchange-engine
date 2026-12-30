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
OPS = {"bx": 1000, "flow": 2000, "phases": 450_000, "ptlike": 1_000_000}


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
        "tsc": {"residual": 1e-5},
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
    assert a["claims"]["1_bx_blended"]["held"] and a["claims"]["1_bx_blended"]["in_band"]
    assert a["figures"]["phases"]["phase_cancel"]["ratio"] == pytest.approx(5.0)
    assert a["figures"]["bx"]["latency"]["add"]["p99_ns"]["theirs_over_ours"] == pytest.approx(5.0)
    assert a["figures"]["bx"]["alloc_per_op"] == {"ours": 0.0, "liquibook": 0.5}
    assert a["primary_held"]


def test_a_claim_must_hold_in_each_order_group(tmp_path):
    # Liquibook fast only in the processes that ran first in their pair: the median over
    # all processes still clears 1.5, but the liquibook_first group does not.
    def rates(s, i, arm):
        if arm == "ours":
            return 10e6
        return 8e6 if i in (2, 6) else 2e6

    a = sc.score(sc.load(make_dispatch(tmp_path, rates)), COMMIT)
    c = a["claims"]["1_bx_blended"]
    assert c["groups"]["liquibook_first"] == pytest.approx(1.25)
    assert not c["held"]


def test_claims_use_unrounded_values(tmp_path):
    # 1.4999 prints as 1.49 and does not hold; 1.5 exactly holds.
    a = sc.score(sc.load(make_dispatch(tmp_path, {"ours": 1.4999e6, "liquibook": 1e6})), COMMIT)
    assert not a["claims"]["1_bx_blended"]["held"]
    b_dir = tmp_path / "b"
    b_dir.mkdir()
    b = sc.score(sc.load(make_dispatch(b_dir, {"ours": 1.5e6, "liquibook": 1e6})), COMMIT)
    assert b["claims"]["1_bx_blended"]["held"]
    assert "1.49" in " ".join(sc.text(a))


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
        (
            lambda f: [
                w["rusage"].update(nivcsw=99)
                for i in (1, 2)
                for w in f[f"time-bx-{i}-liquibook"]["wall"]
            ],
            "involuntary switches: bx liquibook",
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
    d2["attempts"][1]["claims"]["1_bx_blended"]["held"] = False
    out.write_text(json.dumps(d2))
    assert sc.main(["x", "check", str(out), str(b), str(g)]) == 1
