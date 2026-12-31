"""scripts/itch_h2h_facts.py: the run facts beside the scorer's figures (aggregates only)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
import test_itch_h2h_score as base
from test_itch_h2h_score import COMMIT, make_dispatch

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "itch_h2h_facts", REPO / "scripts" / "itch_h2h_facts.py"
)
fa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fa)
sc = fa.sc
ARMS = [*sc.L3_ARMS, *sc.L2_ARMS]
RESULT = "RESULT itch_h2h_job stage=scored ok=1 bad=0 timed_arms=6 dropped_arms=0 pinned=1"


def dispatch(tmp: Path, name="offload-123-o1", log=True, mutate=None, **kw) -> Path:
    def with_job(files):
        files["job"].update(
            {
                "timed_arms": ",".join(ARMS),
                "messages": sc.DAYS["bx"]["messages"],
                "passes": 5,
                "warmup": 1,
                "cpu": 2,
            }
        )
        if mutate:
            mutate(files)

    d = make_dispatch(tmp, name=name, mutate=with_job, **kw)
    if log:
        (d / "offload.log").write_text(
            f"repo Savi-Swar/exchange-engine commit {COMMIT}\n{RESULT}\n"
            "--- reaped 1 process(es) left in the command's group\n"
            "--- alive after the group kill: 0\n--- rc=0 seconds=600\n"
        )
    return d


def test_facts_of_a_clean_dispatch(tmp_path):
    f = fa.facts(dispatch(tmp_path))
    assert f["offload_run"] == "123" and f["commit"] == COMMIT
    assert f["result_line"] == RESULT
    assert (f["rc"], f["seconds"], f["reaped"], f["alive_after_group_kill"]) == (0, 600, 1, 0)
    assert f["cpu_model"] == f["machine"]["cpu_model"] == "Test CPU"
    assert f["block_order"] == [*ARMS, "small"]
    assert (f["processes"], f["timed_passes"], f["hit_passes"]) == (52, 260, 0)
    for a in ARMS:
        b = f["blocks"][a]
        assert b["processes"] == 8 and b["timed_passes"] == {"ours": 20, "base": 20}, a
        assert b["build"]["base"] == sc.ARM[a]["base"] and b["build"]["ipo"] is sc.ARM[a]["ipo"]
        assert b["process_ns"]["base"] == pytest.approx([base.BASE_NS[a]] * 4)
        assert f["parity"][a]["parity"] is True
        assert len(f["parity"][a]["rounds"]) == (2 if sc.ARM[a]["reuse"] else 1)
    assert f["blocks"]["small"]["timed_passes"] == {"ours": 10, "small": 10}


def test_process_medians_keep_the_run_order_and_feed_the_spread(tmp_path):
    ns = {0: 41.0, 3: 42.0, 4: 43.0, 7: 70.0}
    f = fa.facts(dispatch(tmp_path, ours=lambda a, i: ns[i] if a == "agg" else 50.0))
    assert f["blocks"]["agg"]["process_ns"]["ours"] == pytest.approx([41.0, 42.0, 43.0, 70.0])
    # Every process of ours, the small-start block's as-built ones included, and not `small`.
    o = f["ours_process_ns"]
    assert o["processes"] == 26
    assert (o["min"], o["max"]) == (pytest.approx(41.0), pytest.approx(70.0))


def test_a_process_median_leaves_the_warm_up_out(tmp_path):
    def mutate(files):
        files["time-mm-0-ours"]["passes"][0]["ns"] *= 50

    f = fa.facts(dispatch(tmp_path, mutate=mutate))
    assert f["ours_process_ns"]["max"] == pytest.approx(50.0)


def test_hits_are_counted_on_the_side_and_block_they_fell_in(tmp_path):
    def mutate(files):
        t = files["time-opt-1-base"]["passes"]
        t[0]["rusage"]["majflt"] = 3  # the warm-up pass: not a timed pass
        t[1]["rusage"]["majflt"] = 1
        t[2]["rusage"]["nivcsw"] = 10**6
        files["time-small-1-small"]["passes"][1]["rusage"]["majflt"] = 1

    f = fa.facts(dispatch(tmp_path, mutate=mutate))
    assert f["blocks"]["opt"]["hit_passes"] == {"ours": 0, "base": 2}
    assert f["blocks"]["small"]["hit_passes"] == {"ours": 0, "small": 1}
    assert f["hit_passes"] == 3


def test_disagreement_and_a_missing_log_are_recorded_as_none(tmp_path):
    def mutate(files):
        files["time-agg-7-ours"]["host"]["cpu_model"] = "Other CPU"
        files["time-mm-1-base"]["build"]["compiler"] = "GNU 14"

    f = fa.facts(dispatch(tmp_path, mutate=mutate))
    assert f["machine"] is None and f["cpu_model"] is None
    assert f["blocks"]["mm"]["build"] is None and f["blocks"]["opt"]["build"] is not None
    d = dispatch(tmp_path, name="offload-124-o2")
    (d / "offload.log").write_text("")
    g = fa.facts(d)
    keys = ("commit", "result_line", "rc", "seconds", "reaped", "alive_after_group_kill")
    assert all(g[k] is None for k in keys)


def test_main_writes_one_record_per_dispatch_in_order(tmp_path, capsys):
    a, b = dispatch(tmp_path), dispatch(tmp_path, name="offload-124-o2", model="B")
    out = tmp_path / "facts.json"
    assert fa.main(["x", str(out), "--bx", str(a), str(b)]) == 0
    doc = json.loads(out.read_text())
    assert [f["offload_run"] for f in doc["bx"]] == ["123", "124"]
    assert [f["cpu_model"] for f in doc["bx"]] == ["Test CPU", "B"]
    capsys.readouterr()
    assert fa.main(["x", str(out)]) == 2


def test_sizes_and_growths_are_recorded_for_our_sides_only(tmp_path):
    def mutate(files):
        for name, t in files.items():
            if name.startswith("time-") and not name.endswith("-base"):
                n = 6 if name.endswith("-small") else 0
                for p in t["passes"]:
                    p.update({k: n for k in fa.GROWTHS})
        # One pass that grew once: the side's passes no longer agree.
        files["time-mm-4-ours"]["passes"][3]["ref_table_growths"] = 1

    b = fa.facts(dispatch(tmp_path, mutate=mutate))["blocks"]
    assert b["small"]["config"] == {"ours": sc.OURS_CONFIG, "small": sc.SMALL_CONFIG}
    assert b["small"]["growths_per_pass"] == {
        "ours": dict.fromkeys(fa.GROWTHS, 0),
        "small": dict.fromkeys(fa.GROWTHS, 6),
    }
    assert b["mm"]["growths_per_pass"] == {"ours": None}
    assert b["opt"]["config"] == {"ours": sc.OURS_CONFIG}
