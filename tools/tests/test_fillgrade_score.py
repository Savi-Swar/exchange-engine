"""scripts/fillgrade_score.py: attempts, void rules, each claim's verdict, check."""

from __future__ import annotations

import copy
import gzip
import importlib.util
import json
import os
import re
import struct
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


sc = load("fillgrade_score")
fs = load("fillgrade_summarize")

COMMIT = "c8e130380846a9f2b55b2ae02b4182ec2e125bc3"
BID, ASK = 100_000, 100_100


def row(stock, filled, mid2):
    r = {
        "stock": stock,
        "large_tick": stock % 2,
        "side": 0,
        "t_place": 0,
        "price": BID,
        "mid2_0": BID + ASK,
        "level0": 100,
        "c_with_display": 0,
    }
    for a in fs.ARMS:
        f = a in filled
        r[f"{a}_state"] = fs.FILLED if f else fs.WITHDRAWN
        r[f"{a}_why"] = "x"
        r[f"{a}_ts"] = 10 if f else 0
        for h in fs.HORIZONS:
            r[f"{a}_m{h}"] = mid2 if f else -1
    for age in fs.AGES:
        for q in fs.QUEUE_ARMS:
            r[f"q{age}_{q}_valid"] = 0
            r[f"q{age}_{q}_err"] = 0.0
            r[f"q{age}_{q}_truth"] = 0
            r[f"q{age}_{q}_level"] = 0
    return r


def day():
    """50 stocks; per stock a front-only fill, a joint fill, and a miss. Mids vary by stock
    so the bootstrap has spread; QV is positive in every stock."""
    rows = []
    every = ["front", "front_no_c", "on_touch", "queue_all"]
    for s in range(50):
        up = BID + ASK + 2 * (s % 5)
        rows.append(row(s, every, up))
        joint = ["truth", "truth_no_c", "l3_fifo", "queue_prorata", "queue_none", "queue_power2"]
        rows.append(row(s, [*joint, *every], up))
        rows.append(row(s, ["on_through"], up - 300))
    return rows


def meta(n):
    return {
        "input": {"name": sc.INPUT_NAME, "bytes": sc.INPUT_BYTES},
        "config": dict(sc.CONFIG),
        "handler": {"messages": 1, "bytes_fed": 1, "anomalies": 0, "peak_live": 1},
        "counts": {
            "chosen": 50,
            "placed": n,
            "skipped_after_end": 0,
            "markouts_no_mid": 0,
            "c_with_display": 0,
        },
        "arms": fs.ARMS,
    }


@pytest.fixture(scope="module")
def artifacts():
    rows = day()
    m = meta(len(rows))
    agg = fs.summarize(rows, m, boot=300, seed=1)
    agg["bootstrap"] = dict(sc.BOOTSTRAP)  # the scorer checks the predicted count
    host = {"mode": "bx", "input_sha256": sc.INPUT_SHA256, "seed": 1, "boot": 10_000}
    return {"fillgrade.json": agg, "fillgrade-meta.json": m, "fillgrade-host.json": host}


def dispatch(tmp_path, run, art=None, rc=0, ok=True, commit=COMMIT):
    d = tmp_path / run
    (d / "a").mkdir(parents=True)
    log = f"repo Savi-Swar/exchange-engine commit {commit}\nrunner x86_64\n"
    log += "fillgrade_job ok\n" if ok else ""
    log += f"--- reaped 0 process(es)\n--- rc={rc} seconds=100\n"
    (d / "a" / "offload.log").write_text(log)
    for name, obj in (art or {}).items():
        (d / "a" / name).write_text(json.dumps(obj))
    return f"{run}={d}"


def test_a_clean_dispatch_scores_and_check_agrees(tmp_path, artifacts, capsys):
    out = tmp_path / "r.json"
    res = sc.build(out, COMMIT, [dispatch(tmp_path, "1", artifacts)])
    o = res["outcome"]
    assert o["status"] == "scored"
    c = o["claims"]
    assert o["primary"] == c["c1_on_touch_half_qv"]["verdict"] == "held"
    assert c["c2_on_through_pessimistic"]["verdict"] == "missed"  # 1/3 vs truth's 1/3
    assert c["c3_queue_all_most_optimistic"]["verdict"] == "held"
    assert c["c4_l3_fifo_close"]["verdict"] == "held"
    assert c["c5_no_hidden_trade_before_display"]["verdict"] == "held"
    assert sc.check(out) == 0
    # an edited verdict is caught
    bad = json.loads(out.read_text())
    bad["outcome"]["claims"]["c2_on_through_pessimistic"]["verdict"] = "held"
    out.write_text(json.dumps(bad))
    with pytest.raises(sc.ScoreError):
        sc.check(out)


@pytest.mark.parametrize(
    "edit, reason",
    [
        (lambda a: a["fillgrade-host.json"].update(mode="synthetic"), "not bx"),
        (lambda a: a["fillgrade-host.json"].update(input_sha256=None), "sha256"),
        (lambda a: a["fillgrade-meta.json"]["config"].update(seed=2), "configuration"),
        (lambda a: a["fillgrade-meta.json"]["input"].update(bytes=1), "size"),
        (lambda a: a["fillgrade.json"]["bootstrap"].update(resamples=100), "bootstrap"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(skipped_after_end=3), "truncated"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(chosen=49), "stocks chosen"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(markouts_no_mid=1), "no mid"),
        (lambda a: a["fillgrade-meta.json"]["input"].update(name="day.gz"), "name or size"),
        (lambda a: a.pop("fillgrade-host.json"), "missing artifact"),
    ],
)
def test_void_rules(artifacts, edit, reason):
    a = copy.deepcopy(artifacts)
    edit(a)
    v = sc.void_reasons(a)
    assert any(reason in x for x in v), v


def test_attempts_and_the_stopping_rule(tmp_path, artifacts):
    out = tmp_path / "r.json"
    one = dispatch(tmp_path, "1", rc=1)
    two = dispatch(tmp_path, "2", artifacts, ok=False)
    res = sc.build(out, COMMIT, [one, two])
    assert [a["status"] for a in res["attempts"]] == ["no_result", "no_result"]
    assert res["outcome"]["status"] == "open"
    three = dispatch(tmp_path, "3", rc=1)
    assert sc.build(out, COMMIT, [one, two, three])["outcome"]["status"] == "not measured"
    with pytest.raises(sc.ScoreError):
        sc.build(out, COMMIT, [one, two, three, dispatch(tmp_path, "4", artifacts)])
    good = dispatch(tmp_path, "5", artifacts)
    with pytest.raises(sc.ScoreError, match="after the result"):
        sc.build(out, COMMIT, [good, one])
    with pytest.raises(sc.ScoreError, match="commit"):
        sc.build(out, COMMIT, [dispatch(tmp_path, "6", artifacts, commit="0" * 40)])
    with pytest.raises(sc.ScoreError, match="twice"):
        sc.build(out, COMMIT, [one, one])


def test_void_dispatch_counts_as_an_attempt(tmp_path, artifacts):
    a = copy.deepcopy(artifacts)
    a["fillgrade-host.json"]["input_sha256"] = None
    out = tmp_path / "r.json"
    res = sc.build(out, COMMIT, [dispatch(tmp_path, "1", a), dispatch(tmp_path, "2", artifacts)])
    assert res["attempts"][0]["status"] == "void"
    assert res["outcome"]["status"] == "scored" and res["outcome"]["run"] == "2"


def test_c1_and_c4_are_undefined_when_qv_is_not_above_zero(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    agg["groups"]["all"]["qv"]["h60"]["ci95"] = [-0.01, 0.3]
    c = sc.claims(agg)
    assert c["c1_on_touch_half_qv"]["verdict"] == "undefined"
    assert c["c4_l3_fifo_close"]["verdict"] == "undefined"


def test_c1_band_edge(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    m = agg["groups"]["all"]["estimators"]["on_touch"]["h60"]["multiple_of_qv"]
    m["ci95"] = [0.5, 1.2]
    assert sc.claims(agg)["c1_on_touch_half_qv"]["verdict"] == "held"
    m["ci95"] = [0.4999, 1.2]
    assert sc.claims(agg)["c1_on_touch_half_qv"]["verdict"] == "missed"


def test_c2_needs_both_the_interval_and_the_share(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    g = agg["groups"]["all"]
    e = g["estimators"]["on_through"]
    e["fill_rate_minus_truth"]["ci95"] = [-0.3, -0.01]
    e["fill_rate"] = 0.5 * g["regular"]["fill_rate"]
    assert sc.claims(agg)["c2_on_through_pessimistic"]["verdict"] == "held"
    e["fill_rate"] = 0.51 * g["regular"]["fill_rate"]
    assert sc.claims(agg)["c2_on_through_pessimistic"]["verdict"] == "missed"


def test_c3_needs_queue_all_largest(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    e = agg["groups"]["all"]["estimators"]
    e["queue_none"]["h60"]["pnl_error"]["value"] = -9.0
    assert sc.claims(agg)["c3_queue_all_most_optimistic"]["verdict"] == "missed"


def test_c5_counts_any_hidden_trade_before_display(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    agg["c_with_display"]["regular_truth_fills_first_by_c_with_display"] = 1
    assert sc.claims(agg)["c5_no_hidden_trade_before_display"]["verdict"] == "missed"


def test_the_constants_restate_the_prediction():
    text = (REPO / sc.PREDICTION).read_text()
    for s in ("0.5", "0.9", "0.25", "10,000", "seed 1", sc.INPUT_SHA256, "390,561,039"):
        assert s in text, s


def test_qv_lower_end_exactly_zero_is_undefined(artifacts):
    # "lies above 0": a lower end of exactly 0 does not.
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    agg["groups"]["all"]["qv"]["h60"]["ci95"] = [0.0, 0.3]
    c = sc.claims(agg)
    assert c["c1_on_touch_half_qv"]["verdict"] == "undefined"
    assert c["c4_l3_fifo_close"]["verdict"] == "undefined"
    agg["groups"]["all"]["qv"]["h60"]["ci95"] = [1e-9, 0.3]
    assert sc.claims(agg)["c1_on_touch_half_qv"]["verdict"] != "undefined"


def test_c2_upper_end_exactly_zero_misses(artifacts):
    # "below 0": an upper end of exactly 0 is not.
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    g = agg["groups"]["all"]
    e = g["estimators"]["on_through"]
    e["fill_rate"] = 0.1 * g["regular"]["fill_rate"]
    e["fill_rate_minus_truth"]["ci95"] = [-0.3, 0.0]
    assert sc.claims(agg)["c2_on_through_pessimistic"]["verdict"] == "missed"
    e["fill_rate_minus_truth"]["ci95"] = [-0.3, -1e-9]
    assert sc.claims(agg)["c2_on_through_pessimistic"]["verdict"] == "held"


def test_c4_reads_the_absolute_multiple(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    m = agg["groups"]["all"]["estimators"]["l3_fifo"]["h60"]["multiple_of_qv"]
    for value, verdict in ((-0.25, "held"), (0.25, "held"), (-0.26, "missed"), (-5.0, "missed")):
        m["value"] = value
        assert sc.claims(agg)["c4_l3_fifo_close"]["verdict"] == verdict, value


def test_c4_precision_and_recall_bands(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    l3 = agg["groups"]["all"]["estimators"]["l3_fifo"]
    l3["h60"]["multiple_of_qv"]["value"] = 0.0
    for p, r, verdict in (
        (0.9, 0.9, "held"),
        (0.8999, 1.0, "missed"),
        (1.0, 0.8999, "missed"),
        (None, 1.0, "missed"),
    ):
        l3["precision"], l3["recall"] = p, r
        assert sc.claims(agg)["c4_l3_fifo_close"]["verdict"] == verdict, (p, r)


# ------------------------------------------- the job's own invocation, through the tool


JOB = REPO / "scripts" / "fillgrade_job.sh"


def fillgrade_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_FILLGRADE")
    for c in ([Path(env)] if env else []) + [REPO / "build" / "src" / "itch" / "itch_fillgrade"]:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    pytest.skip("itch_fillgrade not built (set EXCHANGE_ITCH_FILLGRADE or build into ./build)")


def job_value(name: str) -> str:
    m = re.search(rf'^{name}="?([^"\n]+)"?$', JOB.read_text(), re.M)
    assert m, name
    return m.group(1)


def test_the_job_downloads_and_passes_the_file_under_its_real_name():
    text = JOB.read_text()
    assert job_value("NAME") == sc.INPUT_NAME
    assert int(job_value("BYTES")) == sc.INPUT_BYTES
    assert job_value("SHA256") == sc.INPUT_SHA256
    assert job_value("URL").endswith("/$NAME")
    assert '-o "$work/in/$NAME"' in text
    assert 'input=("$work/in/$NAME")' in text
    assert "day.gz" not in text
    # the tool line the BX run uses: defaults except --seed, which defaults to 1
    assert re.search(r"^mode=.* seed=1 boot=10000 ", text, re.M)
    assert 'itch_fillgrade "${input[@]}" \\\n  --seed "$seed" --orders "$work/orders.csv" ' in text


def test_a_gzip_run_the_way_the_job_runs_it_is_not_void(tmp_path, artifacts, monkeypatch):
    """The scorer tests build meta by hand; this one takes input and config from the built
    tool, run on a gzip file named and passed as the job does (Verifier 2, PR 219)."""
    tool = fillgrade_bin()
    stream = struct.pack(">H", 12) + b"S" + struct.pack(">HH", 1, 0) + (0).to_bytes(6, "big")
    stream += b"O"
    src = tmp_path / "in" / job_value("NAME")
    src.parent.mkdir()
    src.write_bytes(gzip.compress(stream, mtime=0))
    meta_path = tmp_path / "fillgrade-meta.json"
    subprocess.run(
        [str(tool), str(src), "--seed", "1", "--orders", str(tmp_path / "orders.csv")]
        + ["--json", str(meta_path)],
        check=True,
        capture_output=True,
        timeout=60,
    )
    tm = json.loads(meta_path.read_text())
    on_disk = src.stat().st_size
    assert on_disk != len(stream)  # the size is the file's, not the decompressed stream's
    assert tm["input"] == {"name": sc.INPUT_NAME, "bytes": on_disk}
    assert tm["handler"]["bytes_fed"] == len(stream)
    assert tm["config"] == sc.CONFIG

    rows = day()
    m = meta(len(rows))
    m["input"], m["config"] = tm["input"], tm["config"]
    art = copy.deepcopy(artifacts)
    art["fillgrade-meta.json"] = m
    art["fillgrade.json"] = fs.summarize(rows, m, boot=300, seed=1)
    art["fillgrade.json"]["bootstrap"] = dict(sc.BOOTSTRAP)  # as the fixture does
    # Only the size can differ: the test file is not the 390,561,039-byte day.
    assert sc.void_reasons(art) == ["input name or size differs"]
    monkeypatch.setattr(sc, "INPUT_BYTES", on_disk)
    assert sc.void_reasons(art) == []
