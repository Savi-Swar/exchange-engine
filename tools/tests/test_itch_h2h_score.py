"""scripts/itch_h2h_score.py: rounding against this repo, the void rules, the fastest-build
rule, order groups, the two-model stop and the frozen wording of every outcome."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "itch_h2h_score", REPO / "scripts" / "itch_h2h_score.py"
)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

COMMIT = "e" * 40
MANIFEST_TEXT = b"0000  CppTrader d9625c8 files=1 licences=LICENSE:00\n"
OURS_NS = 50.0
# ns per message of each baseline arm in the fake runs: ours is 50.
BASE_NS = {
    "mm": 200.0,
    "mm_warm": 150.0,
    "mm_lto": 180.0,
    "mm_lto_warm": 140.0,
    "opt": 60.0,
    "agg": 45.0,
}
END = {"hash": "00000000000000aa", "books": 0, "levels": 0, "orders": 0, "shares": 0}


@pytest.fixture(autouse=True)
def manifest(tmp_path, monkeypatch):
    m = tmp_path / "manifest.sha256"
    m.write_bytes(MANIFEST_TEXT)
    monkeypatch.setattr(sc, "MANIFEST", m)


def build_json(arm: str) -> dict:
    a = sc.ARM["mm" if arm == sc.SMALL else arm]
    return {
        "binary": "mm",
        "base": a["base"],
        "view": a["view"],
        "type": "Release",
        "compiler": "GNU 15.2.0",
        "cxx_flags": "",
        "cxx_flags_config": "-O3 -DNDEBUG",
        "ipo": a["ipo"],
        "cpptrader_commit": sc.CT_COMMIT,
        "standin": False,
    }


def time_json(arm: str, who: str, ns: float, day: dict, model: str) -> dict:
    m = day["messages"]
    passes = [
        {
            "timed": k >= sc.WARMUP,
            "recycled": who == "base" and sc.ARM[arm]["reuse"] and k >= 1,
            "messages": m,
            "ns": int(ns * m),
            "rusage": {"minflt": 10, "majflt": 0, "nvcsw": 0, "nivcsw": 1},
            "end": dict(END),
        }
        for k in range(sc.WARMUP + day["passes"])
    ]
    t = {
        "tool": "itch_h2h",
        "mode": "time",
        "blind": False,
        "ok": True,
        "build": build_json(arm),
        "host": {"cpu_model": model},
        "input": {"messages": m},
        "arm": "base" if who == "base" else "ours",
        "reuse": who == "base" and sc.ARM[arm]["reuse"],
        "pinned": True,
        "cpu": sc.CPU,
        "warmup": sc.WARMUP,
        "passes": passes,
        "recycle_ok": True,
    }
    if who != "base":
        t["config"] = dict(sc.SMALL_CONFIG if who == sc.SMALL else sc.OURS_CONFIG)
    return t


def parity_json(arm: str, day: dict) -> dict:
    a = sc.ARM[arm]
    rounds = [
        {
            "recycled": k == 1,
            "recycle_ok": True,
            "checkpoints": day["checkpoints"],
            "mismatched": 0,
            "order_mismatches": 0,
            "nonempty": day["checkpoints"] - 1,
            "ours_messages": day["messages"],
            "base_messages": day["messages"] - 7,
            "base_errors": 7,
        }
        for k in range(2 if a["reuse"] else 1)
    ]
    return {
        "mode": "parity",
        "ok": True,
        "parity": True,
        "within_limits": True,
        "build": build_json(arm),
        "input": {"messages": day["messages"]},
        "every": day["every"],
        "reuse": a["reuse"],
        "input_unchanged": True,
        "rounds": rounds,
    }


def make_dispatch(
    tmp: Path, name="d", base_ns=None, model="Test CPU", ours=None, mutate=None
) -> Path:
    """One dispatch's directory. base_ns: arm -> ns per message, or a function (arm, i);
    ours: a function (arm, i) for this repo's processes."""
    day = sc.DAYS["bx"]
    base_ns = base_ns or BASE_NS
    d = tmp / name
    d.mkdir()
    files = {}
    for arm in (*day["l3"], *day["l2"]):
        files[f"parity-{arm}"] = parity_json(arm, day)
        for i, who in enumerate(day["order"]):
            if who == "base":
                ns = base_ns(arm, i) if callable(base_ns) else base_ns[arm]
            else:
                ns = ours(arm, i) if ours else OURS_NS
            files[f"time-{arm}-{i}-{who}"] = time_json(arm, who, ns, day, model)
    if day["small"]:
        for i, who in enumerate(sc.SMALL_ORDER):
            ns = OURS_NS * (1.5 if who == sc.SMALL else 1.0)
            files[f"time-small-{i}-{who}"] = time_json(sc.SMALL, who, ns, day, model)
    files["job"] = {
        "stage": day["stage"],
        "day": day["day"],
        "pinned": 1,
        "failed": [],
        "parity_failed": "",
        "attribution": "",
        "done": 1,
    }
    if mutate:
        mutate(files)
    for k, v in files.items():
        (d / f"{k}.json").write_text(json.dumps(v))
    (d / "cpptrader.sha256").write_bytes(MANIFEST_TEXT)
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        f"RESULT itch_h2h_job stage={day['stage']} ok=1 bad=0\n--- rc=0 seconds=600\n"
    )
    return d


def one(tmp: Path, **kw) -> dict:
    return sc.score(sc.load(make_dispatch(tmp, **kw)), COMMIT)


# ---------------------------------------------------------------- rounding


def test_rounding_goes_against_us_in_every_direction():
    assert sc.against_us(2.348, "ratio") == "2.34"
    assert sc.against_us(0.999, "ratio") == "0.99"  # theirs faster: still down
    assert sc.against_us(1.999, "ratio") == "1.99"  # never rounds up to the target
    assert sc.against_us(41.01, "ours_cost", 1) == "41.1"
    assert sc.against_us(98.79, "their_cost", 1) == "98.7"
    assert sc.against_us(1.2301, "times_slower") == "1.24"
    assert sc.against_us(None, "ratio") == "n/a"


# ---------------------------------------------------------------- one clean dispatch


def test_a_clean_dispatch_scores_against_the_fastest_build(tmp_path):
    r = one(tmp_path)
    assert r["void"] == []
    # The fastest build of the L3 book is the reused LTO one: 140 / 50.
    assert r["l3"]["fastest_build"] == "mm_lto_warm"
    assert r["l3"]["ratio"] == pytest.approx(2.8)
    assert r["l3"]["held"] is True
    assert r["figures"]["blocks"]["mm"]["ratio"] == pytest.approx(4.0)
    assert r["figures"]["ours_ns"] == pytest.approx(50.0)
    assert r["ours_ns_in_band"] is True
    assert r["l2"]["opt"]["ratio"] == pytest.approx(1.2) and r["l2"]["opt"]["held"]
    assert r["l2"]["agg"]["ratio"] == pytest.approx(0.9) and r["l2"]["agg"]["held"]
    assert r["reread"] == ["agg"]  # under 1: the adapter is re-read before any README line
    assert r["figures"]["small"]["ratio"] == pytest.approx(1.5)


def test_the_default_build_alone_does_not_carry_the_claim(tmp_path):
    # 4x against the documented build, 1.9x against the reused manager: not held.
    r = one(tmp_path, base_ns={**BASE_NS, "mm_warm": 95.0})
    assert r["figures"]["blocks"]["mm"]["ratio"] == pytest.approx(4.0)
    assert r["l3"]["fastest_build"] == "mm_warm"
    assert r["l3"]["ratio"] == pytest.approx(1.9)
    assert r["l3"]["held"] is False


def test_each_run_order_must_hold_on_its_own(tmp_path):
    # Base processes 1, 2, 5, 6. ours_first pairs read bases 1 and 5, base_first 2 and 6.
    def base(arm, i):
        if arm != "mm":
            return BASE_NS[arm]
        return 240.0 if i in (1, 5) else 96.0  # 4.8x in one order, 1.92x in the other

    r = one(tmp_path, base_ns=base)
    b = r["figures"]["blocks"]["mm"]
    assert b["groups"]["ours_first"] == pytest.approx(4.8)
    assert b["groups"]["base_first"] == pytest.approx(1.92)
    assert b["ratio"] > 2.0  # pooled: median of 240, 96, 240, 96 over 50
    assert r["l3"]["held"] is False
    assert r["l3"]["smallest_of_all"] == pytest.approx(1.92)


def test_a_group_pairs_each_base_process_with_its_own_neighbour(tmp_path):
    # ours processes 0, 3, 4, 7; a slow process 3 moves the base_first group only.
    def ours(arm, i):
        return 100.0 if (arm == "mm" and i == 3) else OURS_NS

    r = one(tmp_path, ours=ours)
    g = r["figures"]["blocks"]["mm"]["groups"]
    assert g["ours_first"] == pytest.approx(4.0)  # 200 / median(50, 50)
    assert g["base_first"] == pytest.approx(200.0 / 75.0)  # 200 / median(100, 50)


def test_a_block_figure_is_the_median_over_its_processes_on_each_side(tmp_path):
    # ours processes 0, 3, 4, 7 and base processes 1, 2, 5, 6, all different: the median of
    # four is neither the smallest (which would favour this repo on ours) nor the largest.
    ours_ns = {0: 40.0, 3: 50.0, 4: 60.0, 7: 90.0}
    base_ns = {1: 150.0, 2: 200.0, 5: 220.0, 6: 300.0}

    def ours(arm, i):
        return ours_ns[i] if arm == "mm" else OURS_NS

    def base(arm, i):
        return base_ns[i] if arm == "mm" else BASE_NS[arm]

    r = one(tmp_path, ours=ours, base_ns=base)
    b = r["figures"]["blocks"]["mm"]
    assert b["ours_ns"] == pytest.approx(55.0)  # not 40 (the smallest), not the mean 60
    assert b["base_ns"] == pytest.approx(210.0)  # not 300 (the largest), not the mean 217.5
    assert b["ratio"] == pytest.approx(210.0 / 55.0)
    # A group is one pair of processes of each side: (0, 1), (4, 5) and (3, 2), (7, 6).
    assert b["groups"]["ours_first"] == pytest.approx(185.0 / 50.0)
    assert b["groups"]["base_first"] == pytest.approx(250.0 / 70.0)
    # This repo's figure for the job: the median over the plain-build blocks' ours
    # processes (mm: 40, 50, 60, 90; mm_warm, opt, agg: 50 each).
    assert r["figures"]["ours_ns"] == pytest.approx(50.0)
    r2 = one(tmp_path, name="e", ours=lambda arm, i: {0: 40.0, 3: 45.0, 4: 60.0, 7: 90.0}[i])
    assert r2["figures"]["ours_ns"] == pytest.approx(52.5)  # not 40
    assert r2["figures"]["blocks"]["mm_lto"]["ours_ns"] == pytest.approx(52.5)


def test_a_claim_is_judged_unrounded(tmp_path):
    r = one(tmp_path, base_ns={**BASE_NS, "mm_lto_warm": 99.99})
    assert r["l3"]["ratio"] == pytest.approx(1.9998)
    assert r["l3"]["held"] is False
    assert sc.against_us(r["l3"]["ratio"], "ratio") == "1.99"


def test_exactly_two_holds(tmp_path):
    r = one(tmp_path, base_ns={**BASE_NS, "mm_lto_warm": 100.0})
    assert r["l3"]["ratio"] == 2.0 and r["l3"]["held"] is True


def test_an_l2_band_must_hold_in_each_run_order(tmp_path):
    def base(arm, i):
        if arm != "opt":
            return BASE_NS[arm]
        return 120.0 if i in (1, 5) else 60.0  # 2.4 with ours first, 1.2 the other way

    r = one(tmp_path, base_ns=base)
    opt = r["l2"]["opt"]
    assert opt["ratio"] == pytest.approx(1.8)  # pooled: inside [0.5, 2.0]
    assert opt["groups"]["ours_first"] == pytest.approx(2.4)
    assert opt["held"] is False


def test_a_ratio_above_eight_is_flagged_for_a_reread(tmp_path):
    r = one(tmp_path, base_ns={**BASE_NS, "mm": 450.0})
    assert r["reread"] == ["agg", "mm"]


def test_l2_bands_are_two_sided(tmp_path):
    r = one(tmp_path, base_ns={**BASE_NS, "opt": 110.0, "agg": 15.0})
    assert r["l2"]["opt"]["ratio"] == pytest.approx(2.2) and not r["l2"]["opt"]["held"]
    assert r["l2"]["agg"]["ratio"] == pytest.approx(0.3) and not r["l2"]["agg"]["held"]


def test_ours_ns_band(tmp_path):
    x4 = {k: 4 * v for k, v in BASE_NS.items()}
    slow = one(tmp_path, name="s", ours=lambda arm, i: 95.0, base_ns=x4)
    assert slow["void"] == [] and slow["ours_ns_in_band"] is False
    fast = one(tmp_path, name="f", ours=lambda arm, i: 25.0)
    assert fast["void"] == [] and fast["ours_ns_in_band"] is False
    edge = one(tmp_path, name="e", ours=lambda arm, i: 90.0, base_ns=x4)
    assert edge["ours_ns_in_band"] is True


def test_ours_figure_is_from_the_plain_build_blocks(tmp_path):
    # This repo's handler built with link-time optimization is not the README's handler.
    ours = {"mm": 50.0, "mm_warm": 50.0, "opt": 60.0, "agg": 60.0, "mm_lto": 40.0}
    r = one(tmp_path, ours=lambda arm, i: ours.get(arm, 40.0))
    assert r["figures"]["ours_ns"] == pytest.approx(55.0)  # over all six blocks it would be 50
    assert r["figures"]["blocks"]["mm_lto"]["ours_ns"] == pytest.approx(40.0)


def test_warm_up_passes_are_not_figures_and_not_hits(tmp_path):
    def mutate(f):
        for k, t in f.items():
            if k.startswith("time-"):
                t["passes"][0]["ns"] *= 50
                t["passes"][0]["rusage"]["majflt"] = 9

    r = one(tmp_path, mutate=mutate)
    assert r["void"] == []
    assert r["figures"]["blocks"]["mm"]["ratio"] == pytest.approx(4.0)


def test_a_process_figure_is_the_median_of_its_passes(tmp_path):
    def two(f):
        f["time-mm-1-base"]["passes"][1]["ns"] *= 3  # one slow pass of five
        for p in f["time-mm-5-base"]["passes"][4:]:  # two slow passes of five
            p["ns"] = int(p["ns"] * 1.5)

    b = one(tmp_path, name="a", mutate=two)["figures"]["blocks"]["mm"]
    assert b["ratio"] == pytest.approx(4.0)
    assert b["groups"]["ours_first"] == pytest.approx(4.0)

    def three(f):
        for p in f["time-mm-1-base"]["passes"][3:]:  # three of five: the median moves
            p["ns"] = int(p["ns"] * 1.5)

    g = one(tmp_path, name="b", mutate=three)["figures"]["blocks"]["mm"]["groups"]
    assert g["ours_first"] == pytest.approx(5.0)  # median(300, 200) / 50
    assert g["base_first"] == pytest.approx(4.0)


# ---------------------------------------------------------------- void rules


def drop(key):
    return lambda f: f.pop(key)


def edit(key, fn):
    def go(f):
        fn(f[key])

    return go


VOIDS = [
    (drop("time-mm-3-ours"), "missing time file mm 3"),
    (edit("time-mm-1-base", lambda t: t.update(blind=True)), "blind run mm 1"),
    (edit("time-mm-1-base", lambda t: t["build"].update(standin=True)), "not this arm's build"),
    (
        edit("time-mm_lto-1-base", lambda t: t["build"].update(ipo=False)),
        "not this arm's build",
    ),
    (
        edit("time-mm-0-ours", lambda t: t["build"].update(cpptrader_commit="f" * 40)),
        "not this arm's build",
    ),
    (edit("time-mm-0-ours", lambda t: t["build"].update(type="Debug")), "not this arm's build"),
    (edit("time-opt-2-base", lambda t: t["build"].update(base="x")), "not this arm's build"),
    (edit("time-mm-0-ours", lambda t: t.update(pinned=False)), "pin or warm-up: mm 0"),
    (edit("time-mm-0-ours", lambda t: t.update(cpu=0)), "pin or warm-up: mm 0"),
    (edit("time-mm-0-ours", lambda t: t.update(warmup=0)), "pin or warm-up: mm 0"),
    (edit("time-mm-0-ours", lambda t: t["input"].update(messages=1)), "other input: mm 0"),
    (edit("time-mm-1-base", lambda t: t.update(arm="ours")), "wrong arm in file: mm 1"),
    (edit("time-mm_warm-1-base", lambda t: t.update(reuse=False)), "reuse flag: mm_warm 1"),
    (edit("time-mm-1-base", lambda t: t.update(reuse=True)), "reuse flag: mm 1"),
    (edit("time-mm_warm-1-base", lambda t: t.update(recycle_ok=False)), "reuse flag: mm_warm 1"),
    (  # a reused build with a timed pass on a fresh manager
        edit("time-mm_warm-1-base", lambda t: t["passes"][-1].update(recycled=False)),
        "reuse flag: mm_warm 1",
    ),
    (  # the documented build with a timed pass on a recycled one
        edit("time-mm-1-base", lambda t: t["passes"][-1].update(recycled=True)),
        "reuse flag: mm 1",
    ),
    (
        edit("time-mm_warm-2-base", lambda t: t["passes"][2].pop("recycled")),
        "reuse flag: mm_warm 2",
    ),
    (
        edit("time-mm-0-ours", lambda t: t["config"].update(order_cap=1 << 20)),
        "handler sizes: mm 0",
    ),
    (
        edit("time-small-1-small", lambda t: t["config"].update(ref_log2=18)),
        "handler sizes: small 1",
    ),
    (edit("time-mm-0-ours", lambda t: t.update(reuse=True)), "handler sizes: mm 0"),
    (edit("time-mm_warm-3-ours", lambda t: t.update(reuse=True)), "handler sizes: mm_warm 3"),
    (edit("time-small-2-small", lambda t: t.update(reuse=True)), "handler sizes: small 2"),
    (edit("time-mm-0-ours", lambda t: t["passes"].pop()), "pass count: mm 0"),
    (
        edit("time-mm-0-ours", lambda t: t["passes"].insert(0, dict(t["passes"][0]))),
        "pass count: mm 0",  # two warm-up passes: not the frozen run
    ),
    (
        edit("time-mm-0-ours", lambda t: t["passes"][0].update(timed=True)),
        "pass count: mm 0",
    ),
    (
        edit("time-mm-0-ours", lambda t: t["passes"][2].update(messages=5)),
        "a timed pass without the whole day",
    ),
    (edit("time-mm-0-ours", lambda t: t["passes"][2].pop("ns")), "a timed pass without"),
    (
        edit("time-mm-1-base", lambda t: t["passes"][0]["end"].update(hash="bb")),
        "ended with different books: mm",
    ),
    (edit("time-mm-1-base", lambda t: t.update(ok=False)), "not an ok time file: mm 1"),
    (
        edit("time-mm-1-base", lambda t: t["build"].update(cxx_flags="-march=native")),
        "compiler flags differ inside a block: mm",
    ),
    (edit("time-agg-7-ours", lambda t: t["host"].update(cpu_model="Other")), "one CPU model"),
    (edit("parity-mm", lambda p: p.update(parity=False)), "parity not true: mm"),
    (drop("parity-mm_lto"), "parity not true: mm_lto"),
    (edit("parity-mm", lambda p: p.update(every=5)), "parity on other input or spacing: mm"),
    (edit("parity-mm", lambda p: p["build"].update(view="l2")), "parity file is not this arm's"),
    (edit("parity-mm_warm", lambda p: p["rounds"].pop()), "parity rounds: mm_warm"),
    (
        edit("parity-mm_warm", lambda p: p["rounds"][1].update(recycled=False)),
        "parity round 1 does not show the gate passing: mm_warm",
    ),
    (
        edit("parity-mm", lambda p: p["rounds"][0].update(mismatched=1)),
        "parity round 0 does not show the gate passing: mm",
    ),
    (
        edit("parity-mm", lambda p: p["rounds"][0].update(nonempty=3)),
        "parity round 0 does not show the gate passing: mm",
    ),
    (
        edit("parity-mm", lambda p: p["rounds"][0].update(checkpoints=2)),
        "parity round 0 does not show the gate passing: mm",
    ),
    (
        edit("parity-mm", lambda p: p["rounds"][0].update(base_errors=8)),
        "parity round 0 does not show the gate passing: mm",
    ),
    (
        edit("parity-opt", lambda p: p["rounds"][0].update(order_mismatches=2)),
        "parity round 0 does not show the gate passing: opt",
    ),
    (edit("parity-mm", lambda p: p.update(input_unchanged=False)), "parity reuse or input flag"),
    (
        edit("parity-mm", lambda p: p["rounds"][0].update(nonempty=28)),  # 30 checkpoints
        "parity round 0 does not show the gate passing: mm",
    ),
    (
        edit("parity-mm_lto", lambda p: p["rounds"][0].update(ours_messages=5)),
        "parity round 0 does not show the gate passing: mm_lto",
    ),
    (
        edit("parity-mm_warm", lambda p: p["rounds"][1].update(recycle_ok=False)),
        "parity round 1 does not show the gate passing: mm_warm",
    ),
    (edit("parity-mm_warm", lambda p: p.update(reuse=False)), "parity reuse or input flag"),
    (edit("parity-mm", lambda p: p["input"].update(messages=3)), "parity on other input"),
    (edit("parity-mm", lambda p: p["build"].update(base="x")), "parity file is not this arm's"),
    (edit("parity-mm", lambda p: p.update(ok=False)), "parity not true: mm"),
    (edit("time-mm-1-base", lambda t: t.update(mode="parity")), "not an ok time file: mm 1"),
    (edit("job", lambda j: j.update(day="other.gz")), "job file is not this stage"),
    (edit("job", lambda j: j.update(pinned=0)), "job file is not this stage"),
    (edit("job", lambda j: j.update(stage="dry")), "job file is not this stage"),
    (edit("job", lambda j: j.update(done=0)), "the job did not reach its own end"),
    (edit("job", lambda j: j.pop("done")), "the job did not reach its own end"),
]


@pytest.mark.parametrize("mutate,reason", VOIDS)
def test_void_rules(tmp_path, mutate, reason):
    r = one(tmp_path, mutate=mutate)
    assert any(reason in v for v in r["void"]), r["void"]
    assert "figures" not in r


def test_void_on_the_log_and_the_manifest(tmp_path):
    d = make_dispatch(tmp_path)
    log = (d / "offload.log").read_text()
    (d / "offload.log").write_text(log.replace("--- rc=0", "--- rc=1"))
    assert "rc not 0" in sc.score(sc.load(d), COMMIT)["void"]
    (d / "offload.log").write_text(log.replace("ok=1", "ok=0"))
    assert any("no ok RESULT" in v for v in sc.score(sc.load(d), COMMIT)["void"])
    (d / "offload.log").write_text(log.replace("stage=scored", "stage=dry"))
    assert any("no ok RESULT" in v for v in sc.score(sc.load(d), COMMIT)["void"])
    (d / "offload.log").write_text(log)
    assert "log does not name the commit" in sc.score(sc.load(d), "a" * 40)["void"]
    (d / "cpptrader.sha256").write_bytes(b"other\n")
    assert "cpptrader sha256 manifest differs" in sc.score(sc.load(d), COMMIT)["void"]
    (d / "cpptrader.sha256").unlink()
    assert "cpptrader sha256 manifest differs" in sc.score(sc.load(d), COMMIT)["void"]


def test_no_committed_manifest_voids_everything(tmp_path, monkeypatch):
    d = make_dispatch(tmp_path)
    monkeypatch.setattr(sc, "MANIFEST", tmp_path / "absent")
    assert "cpptrader sha256 manifest differs" in sc.score(sc.load(d), COMMIT)["void"]


def test_preempted_or_faulting_passes_void_past_a_fifth(tmp_path):
    def hit(n, key, value):
        def go(f):
            done = 0
            for i in (1, 2, 5, 6):
                for p in f[f"time-mm-{i}-base"]["passes"]:
                    if p["timed"] and done < n:
                        p["rusage"][key] = value
                        done += 1

        return go

    # 20 timed base passes in the block: 4 hit is a fifth (allowed), 5 is over.
    assert one(tmp_path, name="a", mutate=hit(4, "majflt", 1))["void"] == []
    v = one(tmp_path, name="b", mutate=hit(5, "majflt", 1))["void"]
    assert v == ["5 of 20 timed passes preempted or page-faulted: mm base"]
    # 200 ns x 29,156,757 messages is 5.8 s: 1,200 switches is over 200 a second, 1,100 not.
    assert one(tmp_path, name="c", mutate=hit(5, "nivcsw", 1100))["void"] == []
    assert one(tmp_path, name="e", mutate=hit(5, "nivcsw", 1200))["void"] != []


def test_an_l2_variant_that_failed_parity_loses_its_row_only(tmp_path):
    def mutate(f):
        f["parity-opt"] = {"mode": "parity", "ok": False, "parity": False, "within_limits": True}
        for i, who in enumerate(sc.DAYS["bx"]["order"]):
            del f[f"time-opt-{i}-{who}"]

    r = one(tmp_path, mutate=mutate)
    assert r["void"] == []
    assert r["figures"]["dropped"] == ["opt"]
    assert r["l2"]["opt"] == {
        "lo": 0.5,
        "hi": 2.0,
        "measured": False,
        "ratio": None,
        "groups": {},
        "held": False,
    }
    assert r["l3"]["held"] is True
    c = sc.claims([r])
    assert c["c2_opt"]["case"] == "unmeasured" and c["c2_opt"]["held"] is False
    assert "not measured" in c["c2_opt"]["wording"]


def test_a_day_past_a_variants_arrays_is_a_dropped_row(tmp_path):
    def mutate(f):
        f["parity-agg"] = {"mode": "parity", "ok": False, "within_limits": False}
        for i, who in enumerate(sc.DAYS["bx"]["order"]):
            del f[f"time-agg-{i}-{who}"]

    assert one(tmp_path, mutate=mutate)["figures"]["dropped"] == ["agg"]


def test_an_l3_arm_is_never_dropped(tmp_path):
    def mutate(f):
        f["parity-mm_warm"] = {"mode": "parity", "ok": False, "parity": False}

    assert "parity not true: mm_warm" in one(tmp_path, mutate=mutate)["void"]


# ---------------------------------------------------------------- a defect is a result


def parity_failure(arm="mm", attribution=None):
    """The job's files after an L3 gate failed: no time files, the attribution beside it."""
    day = sc.DAYS["bx"]

    def go(f):
        for k in [k for k in f if k.startswith("time-")]:
            del f[k]
        f[f"parity-{arm}"].update(parity=False, ok=False)
        f[f"parity-{arm}"]["rounds"][0].update(
            mismatched=3,
            first_mismatch=11,
            ours_at_first_mismatch={"hash": "aa", "books": 9, "levels": 80, "orders": 500},
            base_at_first_mismatch={"hash": "bb", "books": 9, "levels": 80, "orders": 501},
        )
        f["job"].update(
            parity_failed=arm,
            failed=[{"name": f"parity-{arm}", "rc": 2}],
            attribution={None: "failed", True: "reference_equal", False: "reference_differs"}[
                attribution
            ],
        )
        if attribution is not None:
            f["attribution-crosscheck"] = {
                "equal": attribution,
                "messages": day["messages"],
                "every": day["every"],
                "checkpoints": day["checkpoints"],
                "checkpoints_differing": 0 if attribution else 4,
                "stocks": 24,
                "orders_compared": 27563,
            }

    return go


def failed_log(d: Path, stage="scored"):
    log = (d / "offload.log").read_text()
    (d / "offload.log").write_text(
        log.replace("ok=1 bad=0", "ok=0 why=parity arm=mm").replace("--- rc=0", "--- rc=1")
    )
    return d


def test_a_parity_difference_the_reference_lays_at_our_handler_is_a_result(tmp_path):
    d = failed_log(make_dispatch(tmp_path, "a", mutate=parity_failure(attribution=False)))
    r = sc.score(sc.load(d), COMMIT)
    assert r["void"] == []
    assert r["defect"]["kind"] == "book" and r["defect"]["arm"] == "mm"
    assert r["defect"]["checkpoints_differing"] == 4
    assert r["defect"]["parity_counts"]["mm"]["rounds"][0]["first_mismatch"] == 11
    assert "figures" not in r
    b = make_dispatch(tmp_path, "b", model="CPU B")
    doc = all_of(tmp_path, [d, b])
    assert doc["bx"]["scored"] == ["a"]  # the defect ends the dispatching: never re-run away
    assert doc["bx"]["attempts"][1]["void"] == [sc.AFTER_STOP]
    c = doc["claims"]
    assert c["defect"] is True
    assert c["c1"]["case"] == "defect" and c["c1"]["held"] is False
    assert c["c1"]["wording"] == (
        "no speed is claimed: on the Nasdaq BX day (2019-12-30) this repo's ITCH handler "
        "built books that differ from the repo's own reference book (4 of 30 checkpoints, "
        "the 24 stocks with the most add orders)"
    )
    assert c["c2_opt"]["held"] is False and c["c3"]["held"] is False


def test_a_defect_after_a_good_job_still_fails_the_claims(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    d = failed_log(make_dispatch(tmp_path, "d", mutate=parity_failure(attribution=False)))
    doc = all_of(tmp_path, [a, d])
    assert doc["bx"]["scored"] == ["a", "d"]
    c = doc["claims"]
    assert c["c1"]["case"] == "defect" and c["c1"]["held"] is False
    assert c["c1"]["ratio"] == pytest.approx(2.8)  # the good job's figure is still recorded
    assert c["c2_opt"]["held"] is False and c["c2_agg"]["held"] is False
    assert c["c3"]["held"] is False


def test_a_parity_difference_the_reference_does_not_lay_at_us_is_a_void_with_counts(tmp_path):
    for name, attribution in (("eq", True), ("none", None)):
        d = failed_log(
            make_dispatch(tmp_path, name, mutate=parity_failure(attribution=attribution))
        )
        r = sc.score(sc.load(d), COMMIT)
        assert "defect" not in r
        assert "parity not true: mm" in r["void"] and "rc not 0" in r["void"]
        counts = r["parity_counts"]
        assert sorted(counts) == ["attribution", "mm"]  # only the gates that did not pass
        assert counts["mm"]["rounds"][0]["mismatched"] == 3
        assert counts["mm"]["rounds"][0]["base_at_first_mismatch"]["orders"] == 501
        assert counts["attribution"] == ("reference_equal" if attribution else "failed")


@pytest.mark.parametrize(
    "spoil",
    [
        lambda f: f["attribution-crosscheck"].update(messages=5),
        lambda f: f["attribution-crosscheck"].update(checkpoints=3),
        lambda f: f["attribution-crosscheck"].update(every=7),
        lambda f: f["attribution-crosscheck"].update(checkpoints_differing=0),
        lambda f: f["attribution-crosscheck"].update(equal=None),
        lambda f: f["job"].update(parity_failed="opt"),
        lambda f: (f["job"].update(parity_failed="opt"), f["parity-opt"].update(parity=False)),
        lambda f: f["job"].update(parity_failed=""),
        lambda f: f["parity-mm"].update(parity=True),
        lambda f: f["parity-mm"].update(parity=None),  # no verdict: the gate did not finish
        lambda f: f["parity-mm"].pop("parity"),
        lambda f: f.pop("parity-mm"),  # the parity process died before writing its file
        lambda f: f.update({"parity-mm": None}),  # or left one that does not parse
        lambda f: f["job"].update(pinned=0),
        lambda f: f["job"].update(stage="dry"),
        lambda f: f["job"].update(done=0),
        lambda f: f["job"].pop("done"),
    ],
)
def test_a_defect_needs_the_whole_reference_check_at_the_pin(tmp_path, spoil):
    def mutate(f):
        parity_failure(attribution=False)(f)
        spoil(f)

    d = failed_log(make_dispatch(tmp_path, mutate=mutate))
    r = sc.score(sc.load(d), COMMIT)
    assert "defect" not in r and r["void"]


def test_a_defect_needs_the_pinned_commit_and_sources(tmp_path):
    d = failed_log(make_dispatch(tmp_path, mutate=parity_failure(attribution=False)))
    assert "defect" not in sc.score(sc.load(d), "a" * 40)
    (d / "cpptrader.sha256").write_bytes(b"other\n")
    assert "defect" not in sc.score(sc.load(d), COMMIT)


@pytest.mark.parametrize(
    "name,rc,defect",
    [
        ("time-mm-0-ours", 2, True),  # it did not parse every message of the day
        ("time-mm_lto-3-ours", 139, True),  # it died on a signal
        ("time-small-1-small", 134, True),
        ("time-mm-0-ours", 1, False),  # usage or input: the rig
        ("time-mm-1-base", 139, False),  # the baseline's process: a void
        ("time-opt-2-base", 2, False),
        ("parity-mm", 139, False),  # both arms in one process: not attributable
    ],
)
def test_our_own_process_failing_is_a_result_and_theirs_is_a_void(tmp_path, name, rc, defect):
    def mutate(f):
        f.pop(name)
        f["job"]["failed"] = [{"name": name, "rc": rc}]

    d = failed_log(make_dispatch(tmp_path, mutate=mutate))
    r = sc.score(sc.load(d), COMMIT)
    if defect:
        assert r["void"] == [] and r["defect"] == {"kind": "process", "name": name, "rc": rc}
        c1 = sc.claims([r])["c1"]
        assert c1["case"] == "defect"
        assert c1["wording"] == (
            "no speed is claimed: on the Nasdaq BX day (2019-12-30) this repo's ITCH handler "
            f"failed under the head-to-head's load (a process of its own exited {rc})"
        )
    else:
        assert "defect" not in r and r["void"]


def test_a_job_cut_short_is_void_whatever_its_record_holds(tmp_path, capsys):
    """The job writes its record after every process. A runner killed at its time cap can
    leave one of this repo's processes recorded as killed: that is the rig, not a defect."""

    def mutate(f):
        f.pop("time-mm-3-ours")
        f["job"].update(done=0, failed=[{"name": "time-mm-3-ours", "rc": 143}])

    d = make_dispatch(tmp_path, "cut", mutate=mutate)
    log = (d / "offload.log").read_text()
    (d / "offload.log").write_text(
        log.replace("RESULT itch_h2h_job stage=scored ok=1 bad=0\n", "").replace("rc=0", "rc=124")
    )
    r = sc.score(sc.load(d), COMMIT)
    assert "defect" not in r and "the job did not reach its own end" in r["void"]
    assert r["failed_processes"] == [{"name": "time-mm-3-ours", "rc": 143}]
    out = tmp_path / "out.json"
    assert sc.main(["x", "build", str(out), COMMIT, "--bx", str(d)]) == 0
    printed = capsys.readouterr().out
    assert "bx cut: void:" in printed
    assert 'processes that did not exit 0: [{"name": "time-mm-3-ours", "rc": 143}]' in printed
    # The same record from a job that reached its end is the handler's own failure.
    (d / "job.json").write_text(json.dumps({**json.loads((d / "job.json").read_text()), "done": 1}))
    assert sc.score(sc.load(d), COMMIT)["defect"]["kind"] == "process"


def test_build_prints_a_defect_and_a_voids_counts(tmp_path, capsys):
    d = failed_log(make_dispatch(tmp_path, "v", mutate=parity_failure(attribution=True)))
    e = failed_log(make_dispatch(tmp_path, "d", mutate=parity_failure(attribution=False)))
    out = tmp_path / "out.json"
    assert sc.main(["x", "build", str(out), COMMIT, "--bx", str(d), str(e)]) == 0
    printed = capsys.readouterr().out
    assert "bx v: void:" in printed and "parity counts:" in printed
    assert "bx d: DEFECT of this repo's handler (a result, not a void)" in printed
    assert "c1: NOT held: no speed is claimed" in printed
    assert sc.main(["x", "check", str(out), "--bx", str(d), str(e)]) == 0


# ---------------------------------------------------------------- dispatches and the stop


def all_of(tmp, bx):
    return sc.score_all(COMMIT, list(bx))


def test_two_models_hold_the_primary_claim(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU B", base_ns={**BASE_NS, "mm_lto_warm": 110.0})
    doc = all_of(tmp_path, [a, b])
    c1 = doc["claims"]["c1"]
    assert doc["bx"]["scored"] == ["a", "b"]
    assert c1["held"] is True and c1["case"] == "held" and c1["models"] == ["CPU A", "CPU B"]
    assert c1["ratio"] == pytest.approx(2.2)  # the worse job
    assert c1["wording"] == (
        "2.20x faster than CppTrader's L3 order book (MarketManager) at building every "
        "stock's order book from one day of Nasdaq BX ITCH (2019-12-30, 29.2M messages), "
        "against its fastest build, on 2 CPU models"
    )


def test_the_stop_voids_any_dispatch_after_two_models(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU B")
    c = make_dispatch(tmp_path, "c", model="CPU C", base_ns={k: 10.0 for k in BASE_NS})
    doc = all_of(tmp_path, [a, b, c])
    assert doc["bx"]["scored"] == ["a", "b"]
    assert doc["bx"]["attempts"][2]["void"] == [sc.AFTER_STOP]
    assert doc["claims"]["c1"]["held"] is True


def test_a_second_job_on_the_same_model_still_counts_against_the_claim(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU A", base_ns={**BASE_NS, "mm": 90.0})
    c = make_dispatch(tmp_path, "c", model="CPU B")
    doc = all_of(tmp_path, [a, b, c])
    assert doc["bx"]["scored"] == ["a", "b", "c"]
    c1 = doc["claims"]["c1"]
    assert c1["held"] is False and c1["case"] == "faster" and c1["ratio"] == pytest.approx(1.8)
    assert c1["wording"].startswith("1.80x faster than CppTrader's L3 order book (MarketManager)")
    assert c1["wording"].endswith("(the 2x target was not met)")


def test_one_model_is_said_as_one_model(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU A")
    c1 = all_of(tmp_path, [a, b])["claims"]["c1"]
    assert c1["held"] is False and c1["case"] == "one_model"
    assert "on one CPU model (the two-model claim was not measured)" in c1["wording"]


def test_a_void_dispatch_is_listed_and_not_scored(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A", mutate=drop("time-mm-3-ours"))
    b = make_dispatch(tmp_path, "b", model="CPU A")
    doc = all_of(tmp_path, [a, b])
    assert doc["bx"]["scored"] == ["b"]
    assert doc["bx"]["attempts"][0]["void"]


def test_slower_is_printed_as_slower(tmp_path):
    a = make_dispatch(tmp_path, "a", base_ns={**BASE_NS, "mm_lto": 40.0})
    c = all_of(tmp_path, [a])["claims"]
    assert c["c1"]["case"] == "slower" and c["c1"]["held"] is False
    assert c["c1"]["wording"] == (
        "CppTrader's L3 order book (MarketManager) is faster than this repo's handler at "
        "building every stock's order book from one day of Nasdaq BX ITCH (2019-12-30, "
        "29.2M messages): ours takes 1.25x its time"
    )
    assert "mm_lto" in c["reread"]


def test_exactly_equal_is_not_called_faster(tmp_path):
    a = make_dispatch(tmp_path, "a", base_ns={**BASE_NS, "mm": 50.0})
    assert all_of(tmp_path, [a])["claims"]["c1"]["case"] == "slower"


def test_l2_wording_is_printed_whichever_way(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU B", base_ns={**BASE_NS, "opt": 55.0})
    c = all_of(tmp_path, [a, b])["claims"]
    assert c["c2_opt"]["ratio"] == pytest.approx(1.1) and c["c2_opt"]["held"] is True
    assert c["c2_opt"]["wording"] == (
        "1.10x faster than CppTrader's optimized L2 variant, which keeps price levels only"
    )
    assert c["c2_agg"]["ratio"] == pytest.approx(0.9)
    assert c["c2_agg"]["wording"] == (
        "CppTrader's aggressive L2 variant, which keeps price levels only, is faster: ours "
        "takes 1.12x its time"
    )


def test_no_bx_job_is_not_measured(tmp_path):
    c = all_of(tmp_path, [])["claims"]
    assert c["c1"]["case"] == "none" and c["c1"]["held"] is False
    assert c["c1"]["wording"] == "not measured: no scored BX job"
    assert c["c3"]["held"] is False and "c4" not in c


def test_every_scored_job_must_be_in_the_bands(tmp_path):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(
        tmp_path,
        "b",
        model="CPU B",
        ours=lambda arm, i: 25.0,
        base_ns={**{k: v / 2 for k, v in BASE_NS.items()}, "opt": 60.0},
    )
    c = all_of(tmp_path, [a, b])["claims"]
    assert c["c3"]["held"] is False  # 25 ns on the second job
    assert [j["ours_ns"] for j in c["c3"]["per_job"]] == [pytest.approx(50.0), pytest.approx(25.0)]
    assert c["c2_opt"]["held"] is False  # 1.2 on the first job, 2.4 on the second
    assert c["c2_opt"]["ratio"] == pytest.approx(1.2)
    assert c["c2_agg"]["held"] is True
    assert c["c1"]["held"] is True


def test_an_l2_variant_at_exactly_one_is_not_called_faster(tmp_path):
    a = make_dispatch(tmp_path, "a", base_ns={**BASE_NS, "opt": 50.0})
    c = all_of(tmp_path, [a])["claims"]["c2_opt"]
    assert c["case"] == "slower" and "ours takes 1.00x its time" in c["wording"]


def test_the_dispatch_caps(tmp_path):
    d = [make_dispatch(tmp_path, f"x{i}") for i in range(5)]
    assert sc.MAX_BX == 4
    assert sc.score_all(COMMIT, d[:4])["bx"]["scored"] == ["x0", "x1", "x2", "x3"]
    with pytest.raises(SystemExit, match="at most 4 dispatches"):
        sc.score_all(COMMIT, d)


def test_the_directories_are_named_after_bx(tmp_path):
    d = make_dispatch(tmp_path)
    out = tmp_path / "out.json"
    for args in (
        [str(d)],
        ["--nasdaq", str(d)],
        [str(d), "--bx"],
        ["--bx", str(d), "--nasdaq", str(d)],
        ["--bx", str(d), "--bx", str(d)],
    ):
        with pytest.raises(SystemExit, match="after --bx"):
            sc.main(["x", "build", str(out), COMMIT, *args])
    assert not out.exists()


def test_build_then_check_and_a_changed_file_is_different(tmp_path, capsys):
    a = make_dispatch(tmp_path, "a", model="CPU A")
    b = make_dispatch(tmp_path, "b", model="CPU B")
    out = tmp_path / "out.json"
    assert sc.main(["x", "build", str(out), COMMIT, "--bx", str(a), str(b)]) == 0
    printed = capsys.readouterr().out
    assert "c1: held: 2.80x faster than CppTrader's L3 order book (MarketManager)" in printed
    assert "adapter re-read by the verifier" in printed
    assert sc.main(["x", "check", str(out), "--bx", str(a), str(b)]) == 0
    t = json.loads((b / "time-mm-1-base.json").read_text())
    for p in t["passes"]:  # one slow pass would not move a median: slow the whole process
        p["ns"] *= 2
    (b / "time-mm-1-base.json").write_text(json.dumps(t))
    assert sc.main(["x", "check", str(out), "--bx", str(a), str(b)]) == 1
    assert sc.main(["x"]) == 2


def test_check_reads_the_manifest_even_with_no_dispatch(tmp_path, capsys):
    out = tmp_path / "out.json"
    assert sc.main(["x", "build", str(out), COMMIT, "--bx"]) == 0
    assert sc.main(["x", "check", str(out), "--bx"]) == 0
    sc.MANIFEST.write_bytes(MANIFEST_TEXT + b"1111  other 0 files=1 licences=none\n")
    assert sc.main(["x", "check", str(out), "--bx"]) == 1
    capsys.readouterr()


def test_the_committed_manifest_names_the_jobs_pins():
    """One line per repository the job fetches: sha256, name, the pinned commit, counts."""
    job = (REPO / "scripts" / "itch_h2h_job.sh").read_text()
    manifest = (REPO / "bench" / "h2h" / "cpptrader-d9625c8.sha256").read_text()
    assert manifest.endswith("\n") and not any(x != x.rstrip() for x in manifest.splitlines())
    lines = [x.split() for x in manifest.splitlines()]
    assert len(lines) == 9 and len({x[1] for x in lines}) == 9
    for sha, name, commit, files, *licences in lines:
        assert len(sha) == 64 and int(sha, 16) >= 0
        assert len(commit) == 40
        assert f'"{name}|https://github.com/' in job
        want = "$CT_COMMIT" if name == "CppTrader" else commit
        assert f"|{want}|" in job.split(f'"{name}|', 1)[1].split("\n", 1)[0]
        assert int(files.removeprefix("files=")) > 0
        assert licences and licences[0].startswith("licences=") and licences[0] != "licences=none"
    assert lines[0][1:3] == ["CppTrader", sc.CT_COMMIT]


def _doc() -> str:
    text = (REPO / "bench" / "predictions" / "2026-12-31-itch-h2h.md").read_text()
    return " ".join(text.split("\n## Results\n")[0].replace("**", "").split())


def test_the_prediction_holds_the_scorers_wording():
    doc = _doc()
    x = {"r": "X", "t": "T", "n": "N"}
    for case, template in sc.C1_WORDING.items():
        s = template.format(**x)
        if case in ("one_model", "faster"):  # written as "the same up to ..., then ..."
            s = s.split("against its fastest build", 1)[1].lstrip(", ")
        assert s in doc, case
    for arm in sc.L2_ARMS:
        for case, template in sc.C2_WORDING.items():
            s = template.format(name=sc.NAMES[arm], **x)
            if arm != sc.L2_ARMS[0]:  # 'the same three with "aggressive" for "optimized"'
                s = s.replace("aggressive", "optimized")
            assert s in doc, (arm, case)
    assert 'the same three with "aggressive" for "optimized"' in doc
    book = sc.DEFECT_WORDING["book"].format(day=sc.DAY_NAME, n="N", m="M", stocks=24)
    process = sc.DEFECT_WORDING["process"].format(day=sc.DAY_NAME, rc="N")
    assert book in doc and process in doc


def test_the_prediction_holds_the_scorers_numbers():
    doc = _doc()
    lo2, hi2 = sc.C2["opt"]
    lo3, hi3 = sc.C2["agg"]
    for s in (
        f"at least {sc.C1_MIN} times as fast",
        f"at or above {sc.C1_MIN} for each of the four builds",
        f"[{lo2}, {hi2}]",
        f"[{lo3}, {hi3}]",
        f"between {sc.C3_NS[0]:.0f} and {sc.C3_NS[1]:.0f} ns per message",
        f"At most {sc.MAX_BX} scored dispatches, every one at the pin tag",
        f"if {sc.MAX_BX} dispatches all land on one model",
        f"cover {sc.MODELS_WANTED} CPU models",
        f"more than {sc.NIVCSW_RATE_CAP:.0f} involuntary context switches per second",
        "More than a fifth of an arm's timed passes",
        f"A ratio above {sc.REREAD_ABOVE:.0f}, or below {sc.REREAD_BELOW:.0f},",
        f"pinned to CPU {sc.CPU}",
        f"{sc.WARMUP} warm-up pass and {sc.DAYS['bx']['passes']} timed passes",
        f"{sc.DAYS['bx']['checkpoints']} checkpoints on the BX day",
        f"{sc.DAYS['bx']['checkpoints'] - 1} of the {sc.DAYS['bx']['checkpoints']} checkpoints",
        f"{sc.SMALL_CONFIG['order_cap']:,} orders, {sc.SMALL_CONFIG['level_cap']:,} levels",
        f"{sc.OURS_CONFIG['order_cap']:,} orders, {sc.OURS_CONFIG['level_cap']:,} levels",
        sc.CT_COMMIT,
        "does not say the job reached its own end",
        "No speed on a full Nasdaq day is claimed or measured here",
        "--stage scored'",
    ):
        assert s in doc, s
    assert sc.HIT_FRACTION == 0.2
    # The dropped claim left nothing behind in the scorer or the job.
    assert not hasattr(sc, "C4_WORDING") and "nasdaq-" not in doc.split("## The commands")[1]
    job = (REPO / "scripts" / "itch_h2h_job.sh").read_text()
    assert "NASDAQ_ITCH50" not in job and "nasdaq-" not in job


def test_the_head_to_head_compiles_nothing_of_the_matching_engine():
    """The prediction says so: six headers of src/itch, none including src/exchange."""
    import re

    seen, todo = set(), list((REPO / "src" / "itch_h2h").glob("*.[hc]*"))
    while todo:
        f = todo.pop()
        if f in seen or not f.exists():
            continue
        seen.add(f)
        todo += [REPO / "src" / m for m in re.findall(r'#include "([^"]+)"', f.read_text())]
    ours = sorted(str(f.relative_to(REPO / "src")) for f in seen if f.parent.name != "itch_h2h")
    assert ours == [
        f"itch/{n}.h" for n in ("book", "fillgrade", "fillgrade_synth", "handler", "itch", "load")
    ]
    doc = _doc()
    assert all(f"`{Path(o).name}`" in doc for o in ours)


def test_the_scorers_arm_names_views_and_sizes_are_the_programs_own():
    """Read from the C++, not from the scorer: each baseline's name and view as its adapter
    declares them, the view's spelling in the JSON, and the handler's default sizes."""
    import re

    src = REPO / "src"
    names = re.search(
        r'return v == View::L3 \? "(\w+)" : v == View::L2Counted \? "(\w+)" : "(\w+)";',
        (src / "itch_h2h" / "view.h").read_text(),
    )
    assert names, "view_name() changed shape"
    spelled = {"L3": names.group(1), "L2Counted": names.group(2), "L2": names.group(3)}
    assert spelled == {"L3": "l3", "L2Counted": "l2_counted", "L2": "l2"}
    for arm, header in (
        ("mm", "cpptrader_l3_arm.h"),
        ("opt", "variant_opt.h"),
        ("agg", "variant_agg.h"),
    ):
        text = (src / "itch_h2h" / header).read_text()
        name = re.search(r'static constexpr const char\* kName = "(\w+)";', text).group(1)
        view = re.search(r"static constexpr View kView = View::(\w+);", text).group(1)
        assert sc.ARM[arm]["base"] == name, arm
        assert sc.ARM[arm]["view"] == spelled[view], arm
    for arm in sc.L3_ARMS:
        assert (sc.ARM[arm]["base"], sc.ARM[arm]["view"]) == (sc.ARM["mm"]["base"], "l3")
    handler = (src / "itch" / "handler.h").read_text()
    order_cap = int(re.search(r"uint32_t order_cap = 1u << (\d+);", handler).group(1))
    level_cap = int(re.search(r"uint32_t level_cap = 1u << (\d+);", handler).group(1))
    ref_log2 = int(re.search(r"uint32_t ref_log2 = (\d+);", handler).group(1))
    in_handler = {"order_cap": 1 << order_cap, "level_cap": 1 << level_cap, "ref_log2": ref_log2}
    assert in_handler == sc.OURS_CONFIG
    # The driver writes the sizes it ran with under these keys, from the Config it was given.
    driver = (src / "itch_h2h" / "driver.h").read_text()
    for key in sc.OURS_CONFIG:
        assert f'.num("{key}", a.cfg.{key})' in driver
    assert '.str("view", view_name(Base::kView))' in driver
    assert '.str("base", Base::kName)' in driver


def test_the_scorer_restates_the_job(tmp_path):
    """The constants the scorer holds are the ones the job script runs with."""
    job = (REPO / "scripts" / "itch_h2h_job.sh").read_text()
    assert f"CT_COMMIT={sc.CT_COMMIT}" in job
    assert sc.MANIFEST.name != "" and "bench/h2h/cpptrader-d9625c8.sha256" in job
    bx = sc.DAYS["bx"]
    assert list(sc.DAYS) == ["bx"] and "unit | dry | scored) ;;" in job
    assert f'BX_NAME="{bx["day"]}"' in job and f"BX_MESSAGES={bx['messages']}" in job
    assert f"every={bx['every']}" in job
    assert "order=(" + " ".join(bx["order"]) + ")" in job
    assert f': "${{passes:={bx["passes"]}}}"' in job
    assert '"done":$job_done}' in job and job.count("job_done=1") == 2
    assert f"warmup={sc.WARMUP} cpu={sc.CPU}" in job
    assert "for who in " + " ".join(sc.SMALL_ORDER) + "; do" in job
    s = sc.SMALL_CONFIG
    assert (
        f"--order-cap {s['order_cap']} --level-cap {s['level_cap']} --ref-log2 {s['ref_log2']}"
        in job
    )
    for arm in (*sc.L3_ARMS, *sc.L2_ARMS):
        assert f"[{arm}]=" in job
    assert bx["checkpoints"] == bx["messages"] // bx["every"] + 1
