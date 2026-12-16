"""scripts/m4_3shard_score.py: the M4 3-shard binary verdicts, one edge per bound,
and the committed result (bench/results/m4-3shard-binary-20261216.json) as the
scorer's own output on its raw rows. README.md and the prediction's outcome quote
its `scored` block."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "m4-3shard-binary-20261216.json"
spec = importlib.util.spec_from_file_location(
    "m4_3shard_score", REPO / "scripts" / "m4_3shard_score.py"
)
ms = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ms)

ORDER = ["engine", "echo", "echo", "engine", "engine", "echo"]


def row(arm, run, *, p99=150_000, resp=180_000, busiest=0.5, achieved=149_500.0, **kw):
    return {
        "arm": arm,
        "run": run,
        "loadgen": {
            "achieved_rate": achieved,
            "errors": kw.get("errors", 0),
            "status_frames": kw.get("status", 0),
            "messages": 3_000_000,
            "seconds": kw.get("seconds", 20.05),
            "max_behind_schedule_ns": kw.get("behind", 1_000_000),
            "rtt": {"p50_ns": 50_000, "p99_ns": p99, "p999_ns": 2 * p99},
            "response_time": {"p50_ns": 60_000, "p99_ns": resp, "p999_ns": 2 * resp},
        },
        "shard_cpu_s": [6.0, 6.0, 6.0],
        "shard_cores": [0.3, 0.3, 0.3],
        "loadgen_thread_cores": [0.2, busiest, 0.0],
        "logs_replay_identical": kw.get("replay", [True] * 3) if arm == "engine" else None,
        "public_servers": {"8790": {"pids": [1], "cores": 0.0}, "8000": {"pids": [], "cores": 0.0}},
        "cool_down": {"waited_s": 1.5, "cpubusy": 0.5, "quiet_gate_met": True},
        "machine_before": {"cpubusy": 0.5, "load_1m": 3.0},
    }


def result(over=None):
    """Six runs in the prediction's order; over maps (arm, run) -> row kwargs."""
    over = over or {}
    seen = {"engine": 0, "echo": 0}
    rows = []
    for arm in ORDER:
        k = seen[arm]
        seen[arm] += 1
        rows.append(row(arm, k, **over.get((arm, k), {})))
    return {"rate": 150000.0, "rows": rows}


def claims(d):
    return ms.score(d)["claims"]


def test_all_claims_hold_on_a_clean_result():
    assert all(claims(result()).values())


@pytest.mark.parametrize(
    "kw,holds",
    [
        ({"achieved": 148_500.0}, True),  # exactly 99%
        ({"achieved": 148_499.0}, False),
        ({"errors": 1}, False),
        ({"status": 1}, False),
        ({"replay": [True, False, True]}, False),
        ({"replay": []}, False),
    ],
)
def test_claim_1_soundness(kw, holds):
    assert claims(result({("engine", 1): kw}))["1_sound"] is holds


def test_claim_1_ignores_replay_on_echo_runs():
    d = result()
    d["rows"][1]["logs_replay_identical"] = None
    assert claims(d)["1_sound"]


@pytest.mark.parametrize("p99,holds", [(999_999, True), (1_000_000, False)])
def test_claim_2_rtt_p99_under_1ms_on_every_engine_run(p99, holds):
    assert claims(result({("engine", 2): {"p99": p99}}))["2_rtt_p99_under_1ms"] is holds


def test_claim_2_does_not_score_echo_runs():
    assert claims(result({("echo", 0): {"p99": 5_000_000}}))["2_rtt_p99_under_1ms"]


@pytest.mark.parametrize("resp,holds", [(1_999_999, True), (2_000_000, False)])
def test_claim_3_response_p99_under_2ms(resp, holds):
    assert claims(result({("engine", 0): {"resp": resp}}))["3_response_p99_under_2ms"] is holds


@pytest.mark.parametrize("busiest,holds", [(0.799, True), (0.80, False)])
def test_claim_4_busiest_thread_on_every_run_echo_included(busiest, holds):
    c = claims(result({("echo", 2): {"busiest": busiest}}))
    assert c["4_busiest_thread_under_0_80"] is holds


def test_claim_5_ratio_of_medians():
    # engine medians 150 us; echo median 100 -> 1.5 holds, 99.9 -> 1.502 does not
    ok = result({("echo", k): {"p99": 100_000} for k in range(3)})
    assert claims(ok)["5_engine_over_echo_le_1_5"]
    bad = result({("echo", k): {"p99": 99_900} for k in range(3)})
    assert not claims(bad)["5_engine_over_echo_le_1_5"]


def test_saturation_tests_are_counted_separately():
    d = result(
        {
            ("engine", 0): {"busiest": 0.90},
            ("echo", 0): {"achieved": 148_000.0},
            ("echo", 1): {"p99": 100_000, "resp": 200_001},
            ("echo", 2): {"p99": 100_000, "resp": 200_000},
        }
    )
    assert ms.score(d)["runs_saturated_by"] == {
        "busiest_thread": 1,
        "achieved_rate": 1,
        "response_time": 1,
    }


def test_busiest_thread_is_the_largest_of_any_order():
    d = result()
    d["rows"][0]["loadgen_thread_cores"] = [0.3, 0.0, 0.95]
    s = ms.score(d)["runs"][0]
    assert (s["busiest_thread_cores"], s["second_thread_cores"]) == (0.95, 0.3)


def test_shard_cpu_per_message_is_total_over_messages_sent():
    assert ms.score(result())["runs"][0]["shard_cpu_us_per_message"] == 6.0


def test_run_end_splits_the_time_past_the_schedule():
    # 3,000,000 at 150,000/s is a 20 s schedule; 20.1 s is 100 ms past it, and a send
    # at most 2.5 ms late leaves at least 97.5 ms after the last send
    d = result({("echo", 1): {"seconds": 20.1, "behind": 2_500_000}})
    e = ms.score(d)["run_end"]
    assert e["past_schedule_ms"] == [50.0, 100.0]
    assert e["max_behind_schedule_ms"] == [1.0, 2.5]
    assert e["after_last_send_ms"] == [49.0, 97.5]


def test_committed_result_is_the_scorers_output():
    d = json.loads(RESULT.read_text())
    assert d["scored"] == ms.score(d)
    raw = copy.deepcopy(d)
    raw.pop("scored")
    assert ms.score(raw) == d["scored"]


def test_committed_verdicts():
    s = json.loads(RESULT.read_text())["scored"]
    assert s["claims"] == {
        "1_sound": True,
        "2_rtt_p99_under_1ms": True,
        "3_response_p99_under_2ms": True,
        "4_busiest_thread_under_0_80": False,
        "5_engine_over_echo_le_1_5": True,
    }
    assert s["runs_saturated_by"] == {"busiest_thread": 6, "achieved_rate": 0, "response_time": 0}
    assert s["machine"]["public_8000_listening_runs"] == 1
    assert s["machine"]["public_8790_listening_runs"] == 6
