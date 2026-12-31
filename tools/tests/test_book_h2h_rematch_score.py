"""scripts/book_h2h_rematch_score.py on made-up dispatch folders: the two-model rule (first
job that is not void per CPU model scored, later ones recorded, void after two models, cap 6),
the frozen bands and target readings, the class wording and headline, the Nasdaq stage's own
void rules and cap, `check`, and the constants against the prediction's text."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


rs = _load("book_h2h_rematch_score", REPO / "scripts" / "book_h2h_rematch_score.py")
sc = rs.sc
fx = _load("_book_h2h_score_fixtures", Path(__file__).with_name("test_book_h2h_score.py"))
COMMIT = fx.COMMIT
PREDICTION = REPO / "bench" / "predictions" / "2026-12-31-book-h2h-rematch.md"

# ours / Liquibook per stream: inside every band and every kept claim
RATIO = {"bx": 1.5, "flow": 50.0, "phases": 20.0, "ptlike": 1.0}
LB = 1e6  # slow enough that one switch per pass stays under the rate cap
NQ_OPS = 30_000_000


def rates(ratio: dict):
    return lambda s, i, arm: LB * (ratio[s] if arm == "ours" else 1.0)


def set_model(model: str):
    def m(files):
        for k, v in files.items():
            if k.startswith("time-"):
                v["host"]["cpu_model"] = model

    return m


def bx_dir(tmp: Path, name: str, model: str, ratio=None, mutate=None) -> Path:
    sub = tmp / name
    sub.mkdir()

    def m(files):
        set_model(model)(files)
        if mutate:
            mutate(files)

    d = fx.make_dispatch(sub, rates({**RATIO, **(ratio or {})}), m)
    return d.rename(sub / name)  # offload directories have distinct names


def nq_dir(tmp: Path, name: str, model: str, ratio: float = 1.5, mutate=None, stage="nq"):
    d = tmp / name
    d.mkdir()
    files = {"parity-nq": {"parity": {"equal": True, "ops": NQ_OPS}}}
    for i, arm in enumerate(sc.ORDER):
        t = fx.time_json("ptlike", arm, LB * (ratio if arm == "ours" else 1.0))
        for p in [*t["wall"], *t["latency"]]:
            p["ops"] = NQ_OPS
        t["host"]["cpu_model"] = model
        files[f"time-nq-{i}-{arm}"] = t
    files["offload.log"] = (
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        f"RESULT book_h2h_job stage={stage} ok=1 bad=0\n--- rc=0 seconds=900\n"
    )
    files["liquibook.sha256"] = sc.LB_MANIFEST.read_bytes()
    if mutate:
        mutate(files)  # the log text and the manifest bytes are in `files` too
    (d / "offload.log").write_text(files.pop("offload.log"))
    (d / "liquibook.sha256").write_bytes(files.pop("liquibook.sha256"))
    for k, v in files.items():
        (d / f"{k}.json").write_text(json.dumps(v))
    return d


def nq_proc(files: dict, i: int, rate: float) -> None:
    """Replace Nasdaq process i's time file with one at `rate` ops/s (same model and ops)."""
    arm = sc.ORDER[i]
    old = files[f"time-nq-{i}-{arm}"]
    t = fx.time_json("ptlike", arm, rate)
    for p in [*t["wall"], *t["latency"]]:
        p["ops"] = NQ_OPS
    t["host"] = old["host"]
    files[f"time-nq-{i}-{arm}"] = t


def run(bx, nq=()):
    return rs.score_all(COMMIT, list(bx), list(nq))


# ---------------------------------------------------------------- the two-model rule


def test_two_models_scored_every_claim_and_target_held(tmp_path):
    doc = run([bx_dir(tmp_path, "a", "CPU A"), bx_dir(tmp_path, "b", "CPU B")])
    comb = doc["bx"]["combined"]
    assert comb["met"] is True and comb["models"] == ["CPU A", "CPU B"]
    assert all(comb["claims"].values()) and comb["primary_held"] is True
    assert comb["targets"] == {"blended": True, "add": True, "match": True, "cancel": True}
    assert [a["status"] for a in doc["bx"]["attempts"]] == ["scored", "scored"]
    assert comb["headline"].startswith(
        "Against Liquibook on a real day (BX, 2019-12-30), on CPU A and CPU B: "
        "faster than Liquibook on all operations (ours/Liquibook 1.50); "
    )
    assert comb["headline"].endswith("faster than Liquibook on cancel (ours/Liquibook 1.50).")


def test_one_model_only_reads_two_model_requirement_not_met(tmp_path):
    doc = run([bx_dir(tmp_path, "a", "CPU A"), bx_dir(tmp_path, "b", "CPU A")])
    comb = doc["bx"]["combined"]
    assert [a["status"] for a in doc["bx"]["attempts"]] == ["scored", "recorded"]
    assert comb["met"] is False and comb["models"] == ["CPU A"]
    assert set(comb["claims"].values()) == {rs.NOT_MET}
    assert set(comb["targets"].values()) == {rs.NOT_MET}
    assert comb["headline"] == rs.NOT_MET and comb["primary_held"] == rs.NOT_MET
    # the one model's own verdicts are still reported
    assert all(comb["per_model"]["CPU A"]["claims"].values())


def test_a_directory_after_two_models_is_void(tmp_path):
    dirs = [bx_dir(tmp_path, n, m) for n, m in (("a", "CPU A"), ("b", "CPU B"), ("c", "CPU C"))]
    a = run(dirs)["bx"]["attempts"]
    assert [x["status"] for x in a] == ["scored", "scored", "void"]
    assert a[2]["void"] == [rs.AFTER_SCORED] and "claims" not in a[2]


def test_a_void_job_does_not_take_its_model(tmp_path):
    def bad(files):
        files["parity-bx"] = {"parity": {"equal": False}}

    dirs = [
        bx_dir(tmp_path, "a", "CPU A", mutate=bad),
        bx_dir(tmp_path, "b", "CPU A"),
        bx_dir(tmp_path, "c", "CPU B"),
    ]
    doc = run(dirs)
    assert [x["status"] for x in doc["bx"]["attempts"]] == ["void", "scored", "scored"]
    assert "parity not equal: bx" in doc["bx"]["attempts"][0]["void"]
    assert doc["bx"]["combined"]["per_model"]["CPU A"]["dir"] == "b"


def test_at_most_six_bx_and_two_nq_dispatches(tmp_path):
    seven = [bx_dir(tmp_path, f"x{i}", "CPU A") for i in range(7)]
    with pytest.raises(SystemExit):
        run(seven)
    three = [nq_dir(tmp_path, f"n{i}", "CPU A") for i in range(3)]
    with pytest.raises(SystemExit):
        run(seven[:1], three)


def test_six_dispatches_on_one_model_stay_one_model(tmp_path):
    doc = run([bx_dir(tmp_path, f"x{i}", "CPU A") for i in range(6)])
    st = [a["status"] for a in doc["bx"]["attempts"]]
    assert st == ["scored"] + ["recorded"] * 5 and doc["bx"]["combined"]["met"] is False


# ---------------------------------------------------------------- bands and targets


def test_band_edges_are_inside_and_one_model_out_fails_the_claim(tmp_path):
    lo, hi = rs.BANDS["blended"]
    doc = run(
        [
            bx_dir(tmp_path, "a", "CPU A", {"bx": lo}),
            bx_dir(tmp_path, "b", "CPU B", {"bx": hi}),
        ]
    )
    comb = doc["bx"]["combined"]
    assert comb["claims"]["1_bx_blended"] is True
    doc = run(
        [
            bx_dir(tmp_path, "c", "CPU A", {"bx": 1.5}),
            bx_dir(tmp_path, "d", "CPU B", {"bx": 1.28}),
        ]
    )
    comb = doc["bx"]["combined"]
    assert comb["per_model"]["CPU A"]["claims"]["1_bx_blended"] is True
    assert comb["per_model"]["CPU B"]["claims"]["1_bx_blended"] is False
    assert comb["claims"]["1_bx_blended"] is False


def test_an_order_group_outside_the_band_fails_the_claim(tmp_path):
    # one Liquibook-first pair slower: that group's ratio falls below the band
    def r(s, i, arm):
        if s == "bx" and arm == "liquibook" and i == 6:
            return LB * 2.0
        return rates(RATIO)(s, i, arm)

    sub = tmp_path / "g"
    sub.mkdir()
    d = fx.make_dispatch(sub, r, set_model("CPU A"))
    job = rs.score_bx_job(sc.load(d), COMMIT)
    c = job["claims"]["1_bx_blended"]
    assert c["groups"]["liquibook_first"] < rs.BANDS["blended"][0] <= c["ratio"]
    assert c["held"] is False


def test_targets_need_the_value_or_more_on_both_models(tmp_path):
    t = rs.TARGETS["blended"]
    doc = run([bx_dir(tmp_path, "a", "CPU A", {"bx": t}), bx_dir(tmp_path, "b", "CPU B")])
    assert doc["bx"]["combined"]["targets"]["blended"] is True
    doc = run([bx_dir(tmp_path, "c", "CPU A", {"bx": 1.19}), bx_dir(tmp_path, "d", "CPU B")])
    assert doc["bx"]["combined"]["targets"]["blended"] is False
    assert doc["bx"]["combined"]["per_model"]["CPU B"]["targets"]["blended"] is True


def lb_proc6_rate(factor: float):
    """Liquibook's process 6 (the second Liquibook-first pair) runs `factor` times faster on
    BX: the liquibook_first group drops to 1.5 / ((1 + factor) / 2) while the ratio stays 1.5."""

    def r(s, i, arm):
        if s == "bx" and arm == "liquibook" and i == 6:
            return LB * factor
        return rates(RATIO)(s, i, arm)

    return r


def test_a_target_needs_both_order_groups_not_only_the_ratio(tmp_path):
    sub = tmp_path / "g"
    sub.mkdir()
    g = fx.make_dispatch(sub, lb_proc6_rate(2.0), set_model("CPU A")).rename(sub / "g")
    doc = run([g, bx_dir(tmp_path, "b", "CPU B")])
    e = doc["bx"]["attempts"][0]["figures"]["bx"]["blended"]
    assert e["ratio"] >= rs.TARGETS["blended"] > e["groups"]["liquibook_first"]
    comb = doc["bx"]["combined"]
    assert comb["per_model"]["CPU A"]["targets"]["blended"] is False
    assert comb["per_model"]["CPU B"]["targets"]["blended"] is True
    assert comb["targets"]["blended"] is False


def phase_seg(seg: str, r: float):
    """Our phases-stream segment `seg` runs at r times Liquibook's rate in every wall pass."""
    k = ["add", "cancel", "seed", "match"].index(seg)

    def m(files):
        for i, arm in enumerate(sc.ORDER):
            if arm == "ours":
                lb = files[f"time-phases-{i - 1 if i % 4 else i + 1}-liquibook"]
                for w, wl in zip(files[f"time-phases-{i}-ours"]["wall"], lb["wall"], strict=True):
                    w["segment_ns"][k] = int(wl["segment_ns"][k] / r)

    return m


@pytest.mark.parametrize(
    "name,seg,at,below",
    [
        ("3a_phase_cancel", "cancel", 5.0, 4.9),
        ("3b_phase_add", "add", 1.5, 1.49),
        ("3c_phase_match", "match", 1.0, 0.99),
    ],
)
def test_every_kept_phase_claim_is_judged_at_its_threshold(tmp_path, name, seg, at, below):
    assert sc.CLAIMS[name]["lo"] == at
    ok = run(
        [bx_dir(tmp_path, "a", "CPU A", mutate=phase_seg(seg, at)), bx_dir(tmp_path, "b", "CPU B")]
    )
    assert ok["bx"]["attempts"][0]["kept"][name]["ratio"] >= at
    assert ok["bx"]["combined"]["claims"][name] is True
    no = run(
        [
            bx_dir(tmp_path, "c", "CPU A", mutate=phase_seg(seg, below)),
            bx_dir(tmp_path, "d", "CPU B"),
        ]
    )
    comb = no["bx"]["combined"]
    assert comb["per_model"]["CPU A"]["kept"][name] is False
    assert comb["claims"][name] is False
    others = set(rs.KEPT) - {name}
    assert all(comb["claims"][k] for k in others)


def test_all_four_kept_claims_are_reported(tmp_path):
    doc = run([bx_dir(tmp_path, "a", "CPU A"), bx_dir(tmp_path, "b", "CPU B")])
    comb = doc["bx"]["combined"]
    kept = ("2_flow_blended", "3a_phase_cancel", "3b_phase_add", "3c_phase_match")
    assert kept == rs.KEPT
    for m in ("CPU A", "CPU B"):
        assert set(comb["per_model"][m]["kept"]) == set(kept)
    assert all(comb["claims"][k] is True for k in kept)


def test_the_kept_flow_claim_is_judged_at_ten(tmp_path):
    assert sc.CLAIMS["2_flow_blended"]["lo"] == 10.0
    ok = run([bx_dir(tmp_path, "a", "CPU A", {"flow": 10.0}), bx_dir(tmp_path, "b", "CPU B")])
    assert ok["bx"]["combined"]["claims"]["2_flow_blended"] is True


def test_kept_claims_are_the_originals(tmp_path):
    doc = run(
        [
            bx_dir(tmp_path, "a", "CPU A", {"flow": 9.9}),
            bx_dir(tmp_path, "b", "CPU B"),
        ]
    )
    comb = doc["bx"]["combined"]
    assert comb["claims"]["2_flow_blended"] is False
    assert comb["claims"]["3a_phase_cancel"] is True
    job = doc["bx"]["attempts"][0]
    assert job["kept"]["2_flow_blended"]["lo"] == sc.CLAIMS["2_flow_blended"]["lo"]


# ---------------------------------------------------------------- wording


@pytest.mark.parametrize(
    "a,b,case",
    [
        (1.0, 1.4, "faster"),
        (0.99, 1.4, "about"),
        (0.6, 0.7, "about"),
        (0.59, 1.4, "slower"),
    ],
)
def test_class_wording_by_the_frozen_rule(tmp_path, a, b, case):
    doc = run(
        [bx_dir(tmp_path, "a", "CPU A", {"bx": a}), bx_dir(tmp_path, "b", "CPU B", {"bx": b})]
    )
    c = doc["bx"]["combined"]["classes"]["blended"]
    assert c["case"] == case
    lo, hi = sc.against_us(min(a, b), "ratio"), sc.against_us(max(a, b), "ratio")
    assert c["text"] == rs.PHRASE[case].format(op="all operations", r=f"{lo} to {hi}")


def test_figures_in_wording_round_down():
    assert rs.span([1.0399, 1.2]) == "1.03 to 1.20"
    assert rs.span([0.999]) == "0.99"


# ---------------------------------------------------------------- the Nasdaq stage


def test_nq_scored_per_model_with_readings(tmp_path):
    doc = run(
        [bx_dir(tmp_path, "a", "CPU A")],
        [nq_dir(tmp_path, "n1", "CPU A", 1.3), nq_dir(tmp_path, "n2", "CPU B", 0.8)],
    )
    a = doc["nq"]["attempts"]
    assert [x["status"] for x in a] == ["scored", "scored"]
    assert doc["nq"]["scored_models"] == ["CPU A", "CPU B"]
    assert a[0]["targets"] == {"blended": True, "add": True, "match": True, "cancel": True}
    assert a[1]["targets"]["blended"] is False and a[1]["targets"]["cancel"] is False
    assert a[0]["readings"]["headline"].startswith(
        "Against Liquibook on the 24 most active stocks of a Nasdaq day (2019-12-30), on CPU A: "
    )
    assert a[1]["readings"]["classes"]["add"]["case"] == "about"


@pytest.mark.parametrize("factor,case", [(1.0, "faster"), (3.0, "about"), (5.0, "slower")])
def test_nq_wording_reads_the_order_groups_too(tmp_path, factor, case):
    # Liquibook's process 6 `factor` times faster: the ratio stays 1.5, the liquibook_first
    # group drops to 1.5, 0.75 or 0.5, and only that group moves the wording
    d = nq_dir(tmp_path, "n", "CPU A", mutate=lambda f: nq_proc(f, 6, LB * factor))
    a = run([bx_dir(tmp_path, "a", "CPU A")], [d])["nq"]["attempts"][0]
    e = a["figures"]["nq"]["blended"]
    assert e["ratio"] == pytest.approx(1.5)
    assert a["readings"]["classes"]["blended"]["case"] == case
    assert a["readings"]["classes"]["blended"]["text"] == rs.PHRASE[case].format(
        op="all operations", r="1.50"
    )


def test_nq_second_job_on_the_same_model_is_recorded(tmp_path):
    doc = run(
        [bx_dir(tmp_path, "a", "CPU A")],
        [nq_dir(tmp_path, "n1", "CPU A"), nq_dir(tmp_path, "n2", "CPU A")],
    )
    assert [x["status"] for x in doc["nq"]["attempts"]] == ["scored", "recorded"]


@pytest.mark.parametrize(
    "mutate,stage,why",
    [
        (lambda f: f["parity-nq"]["parity"].update(equal=False), "nq", "parity not equal: nq"),
        (
            lambda f: f["time-nq-3-ours"]["wall"][0].update(ops=NQ_OPS - 1),
            "nq",
            f"ops per pass not the parity run's {NQ_OPS}: nq 3",
        ),
        (lambda f: f["parity-nq"]["parity"].pop("ops"), "nq", "no op count in parity: nq"),
        (lambda f: f["time-nq-0-ours"].update(blind=True), "nq", "blind run nq 0"),
        (lambda f: f["time-nq-5-liquibook"].update(pinned=False), "nq", "not pinned: nq 5"),
        (
            lambda f: f["time-nq-1-liquibook"]["host"].update(cpu_model="Other"),
            "nq",
            "more than one CPU model",
        ),
        (None, "scored", "no ok RESULT line for the nq stage"),
        (
            lambda f: f.update({"offload.log": f["offload.log"].replace("--- rc=0", "--- rc=1")}),
            "nq",
            "rc not 0",
        ),
        (
            lambda f: f.update({"offload.log": f["offload.log"].replace(COMMIT, "f" * 40)}),
            "nq",
            "log does not name the commit",
        ),
        (
            lambda f: f["time-nq-2-liquibook"]["tsc"].update(residual=sc.TSC_RESIDUAL_MAX * 2),
            "nq",
            f"tsc residual over {sc.TSC_RESIDUAL_MAX}: nq 2",
        ),
        (
            lambda f: f["time-nq-4-ours"]["host"].update(nonstop_tsc=False),
            "nq",
            "no invariant TSC: nq 4",
        ),
        (lambda f: f["time-nq-7-ours"]["latency"].pop(), "nq", "pass count: nq 7"),
        (
            lambda f: f["time-nq-1-liquibook"]["wall"][0].pop("window_ns"),
            "nq",
            "wall pass without window_ns: nq 1",
        ),
        (
            lambda f: f["time-nq-3-ours"]["hash"].update(book="9"),
            "nq",
            "arms or processes did different work: nq",
        ),
        (
            lambda f: f.update({"liquibook.sha256": f["liquibook.sha256"] + b"x\n"}),
            "nq",
            "liquibook sha256 manifest differs",
        ),
        (
            lambda f: f["time-nq-0-ours"]["build"].update(liquibook_commit="0" * 40),
            "nq",
            f"not built against Liquibook {sc.LB_COMMIT[:7]}: nq 0",
        ),
    ],
)
def test_nq_void_rules(tmp_path, mutate, stage, why):
    d = nq_dir(tmp_path, "n", "CPU A", mutate=mutate, stage=stage)
    assert why in rs.nq_void(sc.load(d), COMMIT)


def test_nq_switch_rate_cap(tmp_path):
    def many(files):
        for i in (0, 3):
            for w in files[f"time-nq-{i}-ours"]["wall"]:
                w["rusage"]["nivcsw"] = int(w["window_ns"] * 300 / 1e9) + 1

    d = nq_dir(tmp_path, "n", "CPU A", mutate=many)
    v = rs.nq_void(sc.load(d), COMMIT)
    assert any("involuntary switches/s: nq ours" in x for x in v)


@pytest.mark.parametrize("hits,void", [(sc.NIVCSW_HIT_MAX, False), (sc.NIVCSW_HIT_MAX + 1, True)])
def test_nq_switch_rate_cap_boundary(tmp_path, hits, void):
    """At most NIVCSW_HIT_MAX hit passes per arm: that many is fine, one more voids."""

    def some(files):
        passes = [w for i in (0, 3, 4, 7) for w in files[f"time-nq-{i}-ours"]["wall"]]
        for w in passes[:hits]:
            w["rusage"]["nivcsw"] = int(w["window_ns"] * 300 / 1e9) + 1

    d = nq_dir(tmp_path, "n", "CPU A", mutate=some)
    v = rs.nq_void(sc.load(d), COMMIT)
    assert any("involuntary switches/s: nq ours" in x for x in v) is void


def slow_match(files, stream="bx", factor=3.0, cls="match"):
    """Our `cls` ops take `factor` times longer in every per-op pass; the other classes do not."""
    for k, t in files.items():
        if k.startswith(f"time-{stream}-") and k.endswith("-ours"):
            for lp in t["latency"]:
                lp["classes"][cls]["sum_ns"] *= factor


def slow_cancel(factor: float):
    return lambda f: slow_match(f, factor=factor, cls="cancel")


def test_slow_cancel_alone_fails_the_cancel_claim_only(tmp_path):
    dirs = [
        bx_dir(tmp_path, n, m, mutate=slow_cancel(3.0)) for n, m in (("a", "CPU A"), ("b", "CPU B"))
    ]
    doc = run(dirs)
    job = doc["bx"]["attempts"][0]
    assert job["claims"]["2c_bx_cancel"]["ratio"] == pytest.approx(0.5)
    comb = doc["bx"]["combined"]
    assert comb["claims"]["2c_bx_cancel"] is False
    assert comb["claims"]["2a_bx_add"] is True and comb["claims"]["2b_bx_match"] is True
    assert comb["targets"]["cancel"] is False and comb["classes"]["cancel"]["case"] == "slower"


def test_the_cancel_claim_uses_the_cancel_band(tmp_path):
    # ours/Liquibook 1.0 on cancel: inside match's band, below cancel's
    lo_m, hi_m = rs.BANDS["match"]
    lo_c, _ = rs.BANDS["cancel"]
    dirs = [
        bx_dir(tmp_path, n, m, mutate=slow_cancel(1.5)) for n, m in (("a", "CPU A"), ("b", "CPU B"))
    ]
    doc = run(dirs)
    c = doc["bx"]["attempts"][0]["claims"]["2c_bx_cancel"]
    assert lo_m <= c["ratio"] <= hi_m and c["ratio"] < lo_c
    assert (c["lo"], c["hi"]) == rs.BANDS["cancel"] and c["held"] is False
    assert doc["bx"]["combined"]["claims"]["2c_bx_cancel"] is False


def test_each_class_claim_reads_its_own_class(tmp_path):
    dirs = [bx_dir(tmp_path, n, m, mutate=slow_match) for n, m in (("a", "CPU A"), ("b", "CPU B"))]
    doc = run(dirs)
    comb = doc["bx"]["combined"]
    job = doc["bx"]["attempts"][0]
    assert job["claims"]["2b_bx_match"]["ratio"] == pytest.approx(0.5)
    assert job["claims"]["2a_bx_add"]["ratio"] == pytest.approx(1.5)
    assert comb["claims"]["2b_bx_match"] is False and comb["claims"]["2a_bx_add"] is True
    assert comb["claims"]["2c_bx_cancel"] is True
    assert comb["targets"]["match"] is False and comb["targets"]["add"] is True
    assert comb["classes"]["match"]["case"] == "slower"
    assert comb["classes"]["add"]["case"] == "faster"


def test_each_nq_reading_reads_its_own_class(tmp_path):
    d = nq_dir(tmp_path, "n", "CPU A", mutate=lambda f: slow_match(f, "nq"))
    a = run([bx_dir(tmp_path, "a", "CPU A")], [d])["nq"]["attempts"][0]
    assert a["targets"]["match"] is False and a["targets"]["add"] is True
    assert a["readings"]["classes"]["match"]["case"] == "slower"
    assert a["readings"]["classes"]["cancel"]["case"] == "faster"


# ---------------------------------------------------------------- build / check


def test_frozen_records_the_liquibook_manifest_hash():
    f = rs.frozen()
    assert f["manifest_sha256"] == sc.manifest_sha256()
    assert re.fullmatch(r"[0-9a-f]{64}", f["manifest_sha256"])


def test_check_agrees_and_catches_an_edit(tmp_path, capsys):
    bx = [bx_dir(tmp_path, "a", "CPU A"), bx_dir(tmp_path, "b", "CPU B")]
    nq = [nq_dir(tmp_path, "n", "CPU A")]
    out = tmp_path / "out.json"
    args = ["--bx", *map(str, bx), "--nq", *map(str, nq)]
    assert rs.main(["x", "build", str(out), COMMIT, *args]) == 0
    assert rs.main(["x", "check", str(out), *args]) == 0
    doc = json.loads(out.read_text())
    doc["bx"]["combined"]["claims"]["2a_bx_add"] = False
    out.write_text(json.dumps(doc))
    assert rs.main(["x", "check", str(out), *args]) == 1
    assert "check: DIFFERENT" in capsys.readouterr().out


# ---------------------------------------------------------------- the prediction's numbers


def test_the_scorer_holds_the_predictions_numbers():
    text = PREDICTION.read_text()
    for c, (lo, hi) in rs.BANDS.items():
        assert re.search(rf"\| {c.capitalize()} \|[^\n]*\*\*{lo:.2f} to {hi:.2f}\*\*", text), c
    for c, p in rs.P_BX.items():
        assert f"| {c} | >= {rs.TARGETS[c]:g} | {p:.2f} |" in text, c
    for c, p in rs.P_NQ.items():
        assert f"| nq {c} | >= {rs.TARGETS[c]:g} | {p:.2f} |" in text, c
    assert f"**Cap: {rs.MAX_BX} dispatches**" in text
    assert f"**Cap: {rs.MAX_NQ} dispatches**" in text
    for case, phrase in rs.PHRASE.items():
        assert phrase.format(op="X", r="R") in text, case
    assert rs.BX_HEAD.format(models="M1 and M2") in text
    assert rs.NQ_HEAD.format(m="M") in text
    assert rs.NOT_MET in text
