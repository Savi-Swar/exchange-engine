"""scripts/auction_callback_ab_report.py on synthetic arms."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "auction_callback_ab_report", REPO / "scripts" / "auction_callback_ab_report.py"
)
ab = importlib.util.module_from_spec(spec)
sys.modules["auction_callback_ab_report"] = ab
spec.loader.exec_module(ab)


def rnd(offered, achieved, cpu=60.0, cores=1.9, forks=0.3, rtt=900, errors=0, rc=0):
    return {
        "layer": "grpc", "offered_per_s": offered, "achieved_per_s": achieved,
        "server_cpu_us_per_auction": cpu, "server_cpu_cores": cores,
        "forks_per_auction": forks, "rtt_us": {"p50": 1_280, "p99": rtt},
        "errors": errors, "rc": rc, "threads": 64, "loadgen_cpu_cores": 1.7,
        "machine_busy_cores": 3.0,
    }  # fmt: skip


def arm(change: bool, ceiling: float, **kw) -> dict:
    cpu = 42.0 if change else 60.0
    forks = 0.001 if change else 0.3
    cores = 2.5 if change else 1.95
    return {
        "partial": False,
        "log_replay": {"identical": True},
        "rounds": [
            rnd(20_000, 19_990, cpu=cpu, forks=forks, rtt=kw.get("rtt", 900)),
            rnd(40_000, ceiling, cpu=cpu, cores=cores, forks=forks),
            rnd(80_000, ceiling - 100, cpu=cpu, cores=cores, forks=forks),
        ],
    }


def arms(base_ceiling=30_000.0, change_ceiling=40_000.0, **kw):
    return [
        {"pair": p, "arm": a, "result": arm(a == "change", c, **kw)}
        for p in range(3)
        for a, c in (("base", base_ceiling), ("change", change_ceiling))
    ]


def test_a_change_that_does_what_was_predicted_holds_every_prediction():
    s = ab.summarize(arms())["score"]
    assert s["p1_churn_gone"] and s["p2_cpu_falls"] and s["p3_ceiling_rises"]
    assert s["p4_transport_bound"] and s["p5_two_core_stop_lifts"]
    assert s["p6_no_latency_cost"] and s["p7_same_answers"] and s["fixed_rate_kept"]
    assert s["p2_cpu_worst_ratio_by_first_arm"] == {"base": 0.7, "change": 0.7}
    assert s["p3_ceiling_worst_ratio_by_first_arm"]["change"] == pytest.approx(1.3333, abs=1e-4)


def test_each_prediction_can_fail():
    s = ab.summarize(arms(change_ceiling=33_000.0))["score"]
    assert not s["p3_ceiling_rises"]  # 1.10x
    s = ab.summarize(arms(change_ceiling=51_000.0))["score"]
    assert s["p3_ceiling_rises"] and not s["p4_transport_bound"]
    x = arms()
    x[3]["result"]["rounds"][0]["server_cpu_us_per_auction"] = 55.0  # pair 1, change first
    s = ab.summarize(x)["score"]
    assert not s["p2_cpu_falls"] and s["p2_cpu_worst_ratio_by_first_arm"]["base"] == 0.7
    x = arms()
    x[1]["result"]["rounds"][2]["forks_per_auction"] = 0.02
    assert not ab.summarize(x)["score"]["p1_churn_gone"]
    x = arms()
    x[0]["result"]["rounds"][1]["forks_per_auction"] = 0.1
    assert not ab.summarize(x)["score"]["p1_churn_gone"]
    x = arms()
    x[5]["result"]["rounds"][1]["server_cpu_cores"] = 2.0
    assert not ab.summarize(x)["score"]["p5_two_core_stop_lifts"]
    x = arms()
    for a in x:
        if a["arm"] == "change":
            a["result"]["rounds"][0]["rtt_us"]["p99"] = 1_000
    assert not ab.summarize(x)["score"]["p6_no_latency_cost"]  # 1.11x
    x = arms()
    x[2]["result"]["log_replay"] = {"identical": False}
    assert not ab.summarize(x)["score"]["p7_same_answers"]
    x = arms()
    x[4]["result"]["rounds"][2]["errors"] = 1
    assert not ab.summarize(x)["score"]["p7_same_answers"]


def log(tmp_path, name, xs):
    p = tmp_path / name / "x" / "offload.log"
    p.parent.mkdir(parents=True)
    body = "".join(
        f"==CB_JSON_BEGIN {x['pair']} {x['arm']}\n{json.dumps(x['result'])}\n==CB_JSON_END\n"
        for x in xs
    )
    head = f"BUILD_OK\n{'c' * 40}\nBASE: {'b' * 40}\nMODEL: CPU X\n"
    p.write_text(head + body + "--- rc=0 seconds=9\n")
    return str(p)


def test_build_check_and_refusals(tmp_path):
    out = tmp_path / "r.json"
    assert ab.main(["build", str(out), "c" * 40, "doc", log(tmp_path, "9", arms())]) == 0
    d = json.loads(out.read_text())
    (x,) = d["runners"]
    assert (x["run"], x["cpu_model"], x["command_rc"]) == ("9", "CPU X", 0)
    assert x["built_commit"] == "c" * 40 and x["base_commit"] == "b" * 40
    assert ab.main(["check", str(out)]) == 0
    x["summary"]["score"]["p2_cpu_falls"] = False
    out.write_text(json.dumps(d))
    assert ab.main(["check", str(out)]) == 1
    with pytest.raises(SystemExit, match="3 pairs"):
        ab.main(["build", str(out), "c", "d", log(tmp_path, "8", arms()[:5])])
    xs = arms()
    xs[0]["result"]["partial"] = True
    with pytest.raises(SystemExit, match="partial"):
        ab.main(["build", str(out), "c", "d", log(tmp_path, "7", xs)])


def test_the_thread_cell_is_kept_apart_and_checked(tmp_path):
    cell = [
        {"pair": 9, "arm": a, "result": arm(a == "change", 48_000.0)} for a in ("base", "change")
    ]
    out = tmp_path / "r.json"
    logs = [log(tmp_path, "9", arms()), log(tmp_path, "5", cell)]
    assert ab.main(["build", str(out), "c" * 40, "doc", *logs]) == 0
    d = json.loads(out.read_text())
    assert [x["run"] for x in d["runners"]] == ["9"]
    (c,) = d["unscored_threads"]
    assert c["run"] == "5" and "summary" not in c and len(c["rows"]) == 6
    row = next(r for r in c["rows"] if r["arm"] == "change" and r["offered_per_s"] == 40_000)
    assert row["achieved_per_s"] == 48_000.0 and row["threads_over_p50_per_s"] == 50_000.0
    assert row["replay_identical"] is True and row["errors"] == 0
    assert ab.main(["check", str(out)]) == 0
    c["rows"][0]["achieved_per_s"] = 1.0
    out.write_text(json.dumps(d))
    assert ab.main(["check", str(out)]) == 1
