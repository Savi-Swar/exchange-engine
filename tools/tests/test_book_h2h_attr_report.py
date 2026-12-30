"""scripts/book_h2h_attr_report.py: the attribution plan's formulas, the parity gate per arm
per job, the A/A floor over both jobs, the both-orders rule and the dominant rule."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "book_h2h_attr_report", REPO / "scripts" / "book_h2h_attr_report.py"
)
ar = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ar)

COMMIT = "a" * 40
MODEL = "AMD EPYC 9V74 80-Core Processor"
OPS = 4839295

# ns/op per arm and class (add, match, cancel, blended); base_first/base_last differ by the floor
T = {
    "base_first": (150.0, 146.0, 46.0, 91.0),
    "base_last": (148.0, 145.0, 45.0, 90.0),
    "A1": (100.0, 96.0, 46.0, 70.0),
    "A2": (147.0, 143.0, 45.0, 89.0),
    "A3": (149.0, 145.5, 45.5, 90.4),
    "A4": (149.0, 140.0, 45.5, 89.0),
    "A5": (139.0, 135.0, 40.0, 84.0),
    "A6": (70.0, 66.0, 40.0, 60.0),
    "A7": (120.0, 118.0, 44.0, 80.0),
    "A8": (80.0, 75.0, 44.0, 65.0),
    "Aall": (85.0, 80.0, 39.0, 64.0),
    "liquibook": (64.0, 61.0, 72.0, 72.0),
}
CLS = ("add", "match", "cancel")


def proc(key: str, mask: int, t=T, blind=False, h=("1", "2")) -> dict:
    add, match, cancel, blended = t[key]
    lat = {
        "classes": {
            c: {"n": 1000, "sum_ns": v * 1000}
            for c, v in zip(CLS, (add, match, cancel), strict=True)
        }
    }
    return {
        "blind": blind,
        "arm": "liquibook" if key == "liquibook" else "ours",
        "build": {"ablate": mask},
        "host": {"cpu_model": MODEL},
        "stream": {"name": "bx"},
        "hash": {"fills": h[0], "book": h[1]},
        "tsc": {"ticks_per_ns": 1.0},
        "stamp_overhead_ticks": 0,
        "wall": [{"ops": OPS, "ns": blended * OPS} for _ in range(ar.PASSES)],
        "latency": [copy.deepcopy(lat) for _ in range(ar.LAT_PASSES)],
    }


def write_job(d: Path, stage: str, t=T, override=None, result=None) -> Path:
    d.mkdir(parents=True, exist_ok=True)
    if result is None:
        result = f"RESULT book_h2h_attr_job stage={stage} ok=1 bad=0 processes={len(ar.ARMS)}"
    (d / "offload.log").write_text(f"repo x commit {COMMIT}\n---\n{result}\n--- rc=0\n")
    arms = ar.order(stage)
    for i, (name, mask) in enumerate(arms):
        key = name if name != "base" else ("base_first" if i == 0 else "base_last")
        doc = proc(key, mask, t)
        if override and key in override:
            doc = override[key](doc)
        if doc is not None:
            (d / f"attr-{stage}-{i:02d}-{name}.json").write_text(json.dumps(doc))
    return d


def build(tmp: Path, fwd=None, rev=None, t_rev=T) -> dict:
    f = write_job(tmp / "f", "forward", T, fwd)
    r = write_job(tmp / "r", "reverse", t_rev, rev)
    return ar.report(COMMIT, [f, r])


def test_the_formulas_on_a_clean_pair(tmp_path):
    doc = build(tmp_path)
    j = doc["jobs"][0]["classes"]["add"]
    assert j["base"] == 149.0 and j["floor"] == 2.0
    assert j["G"] == pytest.approx(149.0 - 64.0)
    assert j["D"]["A1"] == pytest.approx(49.0)
    assert j["share"]["A6"] == pytest.approx(79.0 / 85.0)
    s = 49.0 + 2.0 + 0.0 + 0.0 + 10.0
    assert j["residual"] == pytest.approx(85.0 - s)
    assert j["interaction"] == pytest.approx(64.0 - s)
    assert doc["cpu_models"] == [MODEL]


def test_resolved_and_dominant(tmp_path):
    c = build(tmp_path)["combined"]["add"]
    assert c["floor"] == 2.0 and c["G_resolved"]
    a = c["arms"]
    assert a["A1"]["resolved"] and a["A1"]["dominant"]  # 49 of 85: share 0.576 in both jobs
    assert a["A6"]["dominant"] and a["A8"]["dominant"]
    assert a["A1"]["share"][0] == pytest.approx(49.0 / 85.0)
    assert not a["A3"]["resolved"] and not a["A4"]["resolved"]  # 0 inside the floor
    assert a["A5"]["resolved"] and not a["A5"]["dominant"]
    assert (
        a["A2"]["D"] == [2.0, 2.0] and not a["A2"]["resolved"]
    )  # equal to the floor: not above it


def test_dominant_needs_the_gap_itself_above_the_floor(tmp_path):
    t = dict(T)
    t["base_last"] = (139.0, 145.0, 45.0, 90.0)  # reverse floor 11
    t["liquibook"] = (140.0, 61.0, 72.0, 72.0)  # reverse G 4.5, inside it
    c = build(tmp_path, t_rev=t)["combined"]["add"]
    assert not c["G_resolved"]
    assert c["arms"]["A6"]["resolved"] and not c["arms"]["A6"]["dominant"]


def test_one_job_gives_no_floor(tmp_path):
    j = ar.job(ar.load(write_job(tmp_path / "f", "forward"), "forward"), COMMIT)
    c = ar.combine([j])
    assert c["add"]["floor"] is None and not c["add"]["arms"]["A6"]["resolved"]
    with pytest.raises(SystemExit):
        ar.report(COMMIT, [tmp_path / "f"])


def test_dominant_needs_half_the_gap_in_both_orders(tmp_path):
    t = dict(T)
    t["A1"] = (106.5, 96.0, 46.0, 70.0)  # D 42.5 of G 85: exactly 0.5
    doc = build(tmp_path, t_rev=t)
    a = doc["combined"]["add"]["arms"]["A1"]
    assert a["share"][1] == 0.5 and a["dominant"]  # exactly half counts
    t2 = dict(T)
    t2["A1"] = (106.6, 96.0, 46.0, 70.0)  # just below half in the reverse job
    doc2 = build(tmp_path / "2", t_rev=t2)
    assert not doc2["combined"]["add"]["arms"]["A1"]["dominant"]


def test_the_floor_is_the_larger_over_both_jobs(tmp_path):
    t = dict(T)
    t["base_last"] = (139.0, 145.0, 45.0, 90.0)  # reverse job: |150 - 139| = 11
    doc = build(tmp_path, t_rev=t)
    c = doc["combined"]["add"]
    assert c["floor"] == 11.0
    assert not c["arms"]["A5"]["resolved"]  # D 10 in the forward job is inside 11


def test_a_sign_change_between_orders_is_not_resolved(tmp_path):
    t = dict(T)
    t["A2"] = (160.0, 143.0, 45.0, 89.0)  # slower than base in the reverse job
    t["base_first"] = T["base_first"]
    doc = build(tmp_path, t_rev=t)
    a = doc["combined"]["add"]["arms"]["A2"]
    assert not a["resolved"] and a["why"]
    t3 = dict(T)
    t3["A2"] = (100.0, 143.0, 45.0, 89.0)
    t4 = dict(T)
    t4["A2"] = (200.0, 143.0, 45.0, 89.0)
    doc = ar.report(
        COMMIT,
        [
            write_job(tmp_path / "s" / "f", "forward", t3),
            write_job(tmp_path / "s" / "r", "reverse", t4),
        ],
    )
    assert not doc["combined"]["add"]["arms"]["A2"]["resolved"]


def test_the_parity_gate_voids_an_arm(tmp_path):
    def bad_book(d):
        d["hash"]["book"] = "999"
        return d

    doc = build(tmp_path, fwd={"A3": bad_book})
    j = doc["jobs"][0]
    assert j["void"] == {"A3": "parity gate: book hash differs from base"}
    assert "A3" not in j["classes"]["add"]["D"]
    assert j["classes"]["add"]["residual"] is None and j["classes"]["add"]["interaction"] is None
    a = doc["combined"]["add"]["arms"]["A3"]
    assert not a["resolved"] and a["why"] == "void in a job"


def test_the_gate_reads_fills_and_the_liquibook_arm_too(tmp_path):
    def bad_fills(d):
        d["hash"]["fills"] = "0"
        return d

    doc = build(tmp_path, rev={"liquibook": bad_fills})
    j = doc["jobs"][1]
    assert j["void"] == {"liquibook": "parity gate: fills hash differs from base"}
    assert j["classes"]["add"]["G"] is None
    assert not doc["combined"]["add"]["G_resolved"]


@pytest.mark.parametrize(
    "change,why",
    [
        (lambda d: None, "missing"),
        (lambda d: {**d, "blind": True}, "blind"),
        (lambda d: {**d, "build": {"ablate": 2}}, "not the plan's mask"),
        (lambda d: {**d, "arm": "liquibook"}, "not the plan's arm"),
        (lambda d: {**d, "stream": {"name": "flow"}}, "not the BX stream"),
        (lambda d: {**d, "wall": d["wall"][:4]}, "pass count"),
        (lambda d: {**d, "latency": d["latency"][:2]}, "pass count"),
    ],
)
def test_void_reasons(tmp_path, change, why):
    doc = build(tmp_path, fwd={"A1": change})
    assert doc["jobs"][0]["void"] == {"A1": why}


def test_another_commit_voids_every_arm(tmp_path):
    f = write_job(tmp_path / "f", "forward")
    r = write_job(tmp_path / "r", "reverse")
    doc = ar.report("b" * 40, [f, r])
    assert len(doc["jobs"][0]["void"]) == len(ar.ARMS)
    assert doc["combined"]["add"]["floor"] is None


def test_a_void_base_leaves_no_floor(tmp_path):
    doc = build(tmp_path, fwd={"base_last": lambda d: None})
    assert doc["jobs"][0]["classes"]["add"]["floor"] is None
    assert doc["combined"]["add"]["floor"] is None
    assert doc["combined"]["add"]["arms"]["A6"]["why"] == (
        "nothing attributed: forward job: base_last void"
    )
    assert ar.combine(doc["jobs"])["add"]["arms"]["A6"]["why"] == "no floor (a base arm is void)"


@pytest.mark.parametrize("stage", ["forward", "reverse"])
def test_the_gate_is_the_base_that_runs_first(tmp_path, stage):
    def bad(d):
        d["hash"]["book"] = "other"
        return d

    D = ar.load(write_job(tmp_path, stage, override={"base_last": bad}), stage)
    j = ar.job(D, COMMIT)
    assert j["void"] == {"base_last": "parity gate: book hash differs from base"}
    D = ar.load(write_job(tmp_path / "2", stage, override={"base_first": bad}), stage)
    j = ar.job(D, COMMIT)
    assert "base_first" not in j["void"] and "base_last" in j["void"] and "A1" in j["void"]


def test_t_subtracts_the_stamps_and_takes_the_median(tmp_path):
    p = proc("A1", 1)
    p["tsc"]["ticks_per_ns"] = 2.0
    p["stamp_overhead_ticks"] = 20  # 10 ns per op
    for k, lp in enumerate(p["latency"]):
        lp["classes"]["add"]["sum_ns"] = (100.0 + 10 + k * 5) * 1000  # 110, 115, 120
    assert ar.proc_t(p, "add") == pytest.approx(105.0)
    p["wall"][0]["ns"] = 1  # one fast pass does not move the median
    assert ar.proc_t(p, "blended") == pytest.approx(70.0)


def test_build_and_check(tmp_path, capsys):
    f = write_job(tmp_path / "f", "forward")
    r = write_job(tmp_path / "r", "reverse")
    out = tmp_path / "out.json"
    assert ar.main(["x", "build", str(out), COMMIT, str(f), str(r)]) == 0
    assert ar.main(["x", "check", str(out), str(f), str(r)]) == 0
    assert "check: same" in capsys.readouterr().out
    doc = json.loads(out.read_text())
    doc["combined"]["add"]["floor"] = 0.0
    out.write_text(json.dumps(doc))
    assert ar.main(["x", "check", str(out), str(f), str(r)]) == 1
    assert ar.main(["x", "nonsense"]) == 2


def test_the_reverse_order_is_the_forward_reversed():
    assert ar.order("reverse") == list(reversed(ar.order("forward")))
    assert ar.order("forward")[0] == ("base", 0) and ar.order("forward")[-1] == ("base", 0)
    assert ("liquibook", 0) in ar.order("forward")
    assert dict(ar.ARMS)["Aall"] == sum(dict(ar.ARMS)[n] for n in ar.SUM_ARMS)


def test_the_job_script_runs_the_reports_arms_in_its_order():
    job = (REPO / "scripts" / "book_h2h_attr_job.sh").read_text()
    line = next(x for x in job.splitlines() if x.startswith("ARMS=("))
    arms = [tuple(a.split("=")) for a in line[len("ARMS=(") : -1].split()]
    assert [(n, int(m)) for n, m in arms] == list(ar.ARMS)


def test_the_plan_and_the_code_say_the_same():
    plan = (REPO / "bench" / "predictions" / "2026-12-30-book-h2h-attribution-plan.md").read_text()
    flat = " ".join(plan.split())
    for name, mask in ar.ARMS:
        if name in ("base", "liquibook"):
            continue
        assert f"| {name} | {mask} |" in plan, name
    assert f"share_k ≥ {ar.DOMINANT} in both jobs" in flat
    assert (
        f"over its {ar.LAT_PASSES} latency passes" in flat
        and f"over its {ar.PASSES} wall passes" in flat
    )
    assert "residual** = G − (D_A1 + D_A2 + D_A3 + D_A4 + D_A5)" in flat
    assert "interaction** = D_Aall − (D_A1 + ... + D_A5)" in flat
    assert "larger over both jobs of |t(base, first) − t(base, last)|" in flat
    assert "exceeds the floor in both jobs, with the same sign in both" in flat
    assert "## Results\n\nNot run yet.\n" in plan  # the frozen text stays a byte prefix
    arm = (REPO / "src" / "h2h" / "ours_arm.h").read_text()
    assert "kPrefetchAhead = 8;" in arm and "The distance is fixed at 8 ops." in flat
    assert (
        "cfg.initial_orders = 1024;" in arm and "`initial_orders` 1,024 instead of 65,536" in flat
    )
    ablate = (REPO / "src" / "exchange" / "ablate.h").read_text()
    for name, mask in ar.ARMS:
        if name.startswith("A") and name != "Aall":
            assert f"//   {mask:<3} {name}" in ablate, name


def two_jobs(tmp_path, fwd=None, rev=None):
    f = write_job(tmp_path / "f", "forward", **(fwd or {}))
    r = write_job(tmp_path / "r", "reverse", **(rev or {}))
    return ar.report(COMMIT, [f, r])


def test_a_clean_pair_is_attributed(tmp_path):
    doc = two_jobs(tmp_path)
    assert doc["attributed"] and doc["not_attributed_why"] == []
    assert doc["combined"]["add"]["arms"]["A6"]["resolved"]


def test_a_void_ablation_arm_leaves_the_rest_attributed(tmp_path):
    doc = two_jobs(tmp_path, rev={"override": {"A6": lambda d: None}})
    assert doc["attributed"]
    a = doc["combined"]["add"]["arms"]
    assert not a["A6"]["resolved"] and a["A6"]["why"] == "void in a job"
    assert a["A1"]["resolved"] and doc["combined"]["add"]["residual"][0] is not None


@pytest.mark.parametrize(
    "rev, why",
    [
        ({"override": {"liquibook": lambda d: None}}, "reverse job: liquibook void"),
        ({"override": {"base_last": lambda d: None}}, "reverse job: base_last void"),
        ({"override": {"base_first": lambda d: None}}, "reverse job: base_first void"),
        ({"result": "RESULT book_h2h_attr_job stage=reverse ok=0 why=build"}, "did not run"),
        ({"result": ""}, "did not run"),
        ({"result": "RESULT book_h2h_attr_job stage=forward ok=1 bad=0 processes=12"}, "did not"),
        ({"result": "RESULT book_h2h_attr_job stage=reverse ok=1 bad=0 processes=11"}, "did not"),
    ],
)
def test_a_failed_job_attributes_nothing(tmp_path, rev, why):
    doc = two_jobs(tmp_path, rev=rev)
    assert not doc["attributed"] and why in doc["not_attributed_why"][0]
    for c in ar.CLASSES:
        r = doc["combined"][c]
        assert not r["G_resolved"]
        for a in r["arms"].values():
            assert not a["resolved"] and not a["dominant"]
            assert a["why"].startswith("nothing attributed: ")
    assert any(ln.startswith("NOTHING ATTRIBUTED") for ln in ar.text(doc))


def test_one_void_arm_with_rc_1_is_still_attributed(tmp_path):
    res = f"RESULT book_h2h_attr_job stage=forward ok=0 bad=1 processes={len(ar.ARMS)}"
    doc = two_jobs(tmp_path, fwd={"result": res, "override": {"A3": lambda d: None}})
    assert doc["attributed"] and not doc["combined"]["add"]["arms"]["A3"]["resolved"]


def test_an_arm_slower_than_base_in_both_jobs_is_resolved_not_dominant(tmp_path):
    t = dict(T)
    t["A3"] = (160.0, 145.5, 45.5, 90.4)  # add: D = -11 in both jobs, floor 2
    f = write_job(tmp_path / "f", "forward", t)
    r = write_job(tmp_path / "r", "reverse", t)
    a = ar.report(COMMIT, [f, r])["combined"]["add"]["arms"]["A3"]
    assert a["D"] == [pytest.approx(-11.0), pytest.approx(-11.0)]
    assert a["resolved"] and not a["dominant"]


def test_t_is_the_median_not_the_mean_of_the_latency_passes():
    p = proc("A1", 1)
    for lp, v in zip(p["latency"], (100.0, 104.0, 160.0), strict=True):
        lp["classes"]["add"]["sum_ns"] = v * 1000
    assert ar.proc_t(p, "add") == pytest.approx(104.0)  # the mean would be 121.33
