"""scripts/auction_1m_score.py verdicts on made-up runner results: one edge per bound,
the worst repeat, the ceiling rule, block pairing for the log cost, that a missing
figure makes its claim false, and that `check` catches an edited result. Also
scripts/auction_1m.py's row rotation."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sc = load("auction_1m_score")

CPU = "AMD EPYC 7763 64-Core Processor"
# Made-up aggregates: bin-s2 keeps up to 1.5M/s, bin-s1 to 750k/s.
AGG = {
    ("bin-s2", 500_000): 500_010.0,
    ("bin-s2", 1_050_000): 1_049_900.0,
    ("bin-s2", 1_500_000): 1_499_000.0,
    ("bin-s2", 2_000_000): 1_700_000.0,
    ("bin-s1", 750_000): 749_950.0,
    ("bin-s1", 1_050_000): 900_000.0,
    ("bin-s1", 1_500_000): 905_000.0,
}


def bin_round(cell: str, rate: int, block: int) -> dict:
    shards = 2 if cell == "bin-s2" else 1
    count = rate * 5
    each = count // shards
    per = [
        {
            "shard": i,
            "seed": 101 + i,
            "rc": 0,
            "counters": {
                "auctions": each,
                "binary_requests": each,
                "binary_settled": each,
                "binary_responses": each,
            },
            "verify": {
                "rc": 0,
                "log_auctions": each,
                "replay_mismatches": 0,
                "answers_checked": each,
                "answers_differ": 0,
                "replay_identical": True,
                "answers_identical": True,
            },
        }
        for i in range(shards)
    ]
    return {
        "row": f"{cell}@{rate}",
        "cell": cell,
        "block": block,
        "shards": shards,
        "offered_per_s": rate,
        "count": count,
        "rc": 0,
        "loadgen": {
            "answered": count,
            "errors": 0,
            "order_errors": 0,
            "malformed": 0,
            "per_target_answered": [each] * shards,
            "response_ns": {"p50": 60_000, "p99": 400_000},
            "max_behind_schedule_ns": 200_000,
        },
        "aggregate_per_s": AGG[(cell, rate)],
        "server_cpu_us_per_auction": 1.4,
        "loadgen_cpu_us_per_auction": 0.6,
        "machine_busy_cores": 2.3,
        "dirty_peak_kb": 900_000,
        "per_shard": per,
    }


def raw_result() -> dict:
    rounds = []
    for b in range(3):
        rounds.append(
            {
                "row": "core",
                "cell": "core",
                "block": b,
                "rc": 0,
                "auctions_per_s": 1.4e6,
                "cpu_us_per_auction": 0.70,
            }
        )
        rounds.append(
            {
                "row": "core-log",
                "cell": "core-log",
                "block": b,
                "rc": 0,
                "auctions_per_s": 1.3e6,
                "cpu_us_per_auction": 0.78,
            }
        )
        for cell, rate in AGG:
            rounds.append(bin_round(cell, rate, b))
        for rate in (40_000, 80_000):
            rounds.append(
                {
                    "row": f"grpc@{rate}",
                    "cell": "grpc",
                    "block": b,
                    "achieved_per_s": 34_000.0,
                    "server_cpu_us_per_auction": 30.0,
                }
            )
    rows = sorted({r["row"] for r in rounds})
    return {"cpu_model": CPU, "commit": "c" * 40, "partial": False, "rows": rows, "rounds": rounds}


def runners(raw: dict | None = None, n: int = 3) -> list[dict]:
    return [{"run": str(100 + i), "result": copy.deepcopy(raw or raw_result())} for i in range(n)]


def first(raw: dict, row: str, block: int = 0) -> dict:
    return next(r for r in raw["rounds"] if r["row"] == row and r["block"] == block)


def verdict(raw: dict) -> dict:
    """Claims when every runner has `raw` (each claim scored on each runner)."""
    return sc.score(runners(raw), None)["claims"]


def test_made_up_good_result_holds_every_claim_and_needs_three_runners():
    doc = sc.score(runners(), None)
    assert doc["claims"] == {str(k): True for k in range(1, 8)}
    assert doc["claims_held"] == "7 of 7"
    two = sc.score(runners(n=2), None)
    assert not any(two["claims"].values())


def test_claim_1_every_round_at_least_1m_and_exactly_once():
    raw = raw_result()
    first(raw, "bin-s2@1050000", 2)["aggregate_per_s"] = 1_000_000.0
    assert verdict(raw)["1"]
    first(raw, "bin-s2@1050000", 2)["aggregate_per_s"] = 999_999.9
    assert not verdict(raw)["1"]
    raw = raw_result()
    first(raw, "bin-s2@1050000", 1)["loadgen"]["errors"] = 1
    v = verdict(raw)
    assert not v["1"] and not v["2"]
    raw = raw_result()
    raw["rounds"].remove(first(raw, "bin-s2@1050000", 1))
    v = verdict(raw)
    assert not v["1"] and not v["2"] and not v["3"] and not v["7"]


@pytest.mark.parametrize(
    "edit",
    [
        lambda r: r["per_shard"][1]["counters"].__setitem__("binary_settled", 2_624_999),
        lambda r: r["per_shard"][0]["verify"].__setitem__("answers_differ", 1),
        lambda r: r["per_shard"][0]["verify"].__setitem__("answers_identical", False),
        lambda r: r["per_shard"][0]["verify"].__setitem__("replay_mismatches", None),
        lambda r: r["per_shard"][1].__setitem__("rc", 1),
        lambda r: r["loadgen"].__setitem__("order_errors", 3),
        lambda r: r["loadgen"].__setitem__("per_target_answered", [2_625_001, 2_624_999]),
        lambda r: r.__setitem__("rc", 1),
        # a missing error count is not a zero one
        lambda r: r["loadgen"].pop("errors"),
        lambda r: r["loadgen"].pop("order_errors"),
        lambda r: r["loadgen"].pop("malformed"),
    ],
)
def test_claim_2_any_failed_check_on_any_shard_fails_it(edit):
    raw = raw_result()
    edit(first(raw, "bin-s2@1050000", 0))
    v = verdict(raw)
    assert not v["2"] and not v["1"]
    # An overloaded row: exactly once must hold there too, not only where it keeps up.
    raw = raw_result()
    edit(first(raw, "bin-s2@2000000", 1))
    v = verdict(raw)
    assert not v["2"] and v["1"]


# Listed here, not read from the scorer, so a row dropped from BIN_ROWS is caught.
ROWS7 = [
    "bin-s2@500000",
    "bin-s2@1050000",
    "bin-s2@1500000",
    "bin-s2@2000000",
    "bin-s1@750000",
    "bin-s1@1050000",
    "bin-s1@1500000",
]


@pytest.mark.parametrize("row", ROWS7)
def test_claim_2_needs_every_binary_row_three_times(row):
    raw = raw_result()
    raw["rounds"].remove(first(raw, row, 2))
    v = verdict(raw)
    assert not v["2"]
    assert v["1"] == (row != "bin-s2@1050000")


@pytest.mark.parametrize(
    ("key", "ok", "bad"),
    [
        ("server_cpu_us_per_auction", 2.5, 2.5001),
        ("loadgen_cpu_us_per_auction", 1.5, 1.5001),
        ("machine_busy_cores", 3.6, 3.6001),
    ],
)
def test_claim_3_bounds_on_every_round(key, ok, bad):
    raw = raw_result()
    first(raw, "bin-s2@1050000", 1)[key] = ok
    assert verdict(raw)["3"]
    first(raw, "bin-s2@1050000", 1)[key] = bad
    assert not verdict(raw)["3"]
    first(raw, "bin-s2@1050000", 1)[key] = None
    assert not verdict(raw)["3"]


def test_claim_3_ratio_is_the_worst_binary_round_over_the_cheapest_grpc_round():
    raw = raw_result()
    first(raw, "grpc@80000", 2)["server_cpu_us_per_auction"] = 14.0  # cheapest gRPC
    assert verdict(raw)["3"]  # 1.4 / 14.0 = 0.1
    first(raw, "bin-s2@1050000", 0)["server_cpu_us_per_auction"] = 1.41
    assert not verdict(raw)["3"]
    raw = raw_result()
    raw["rounds"] = [r for r in raw["rounds"] if r["cell"] != "grpc"]
    assert not verdict(raw)["3"]


def test_claim_4_every_15m_round_keeps_up():
    raw = raw_result()
    first(raw, "bin-s2@1500000", 2)["aggregate_per_s"] = 0.98 * 1_500_000
    assert verdict(raw)["4"]
    first(raw, "bin-s2@1500000", 2)["aggregate_per_s"] = 0.98 * 1_500_000 - 1
    assert not verdict(raw)["4"]
    raw = raw_result()
    first(raw, "bin-s2@1500000", 0)["per_shard"][0]["verify"]["answers_identical"] = False
    assert not verdict(raw)["4"]


def test_claim_5_pairs_core_and_core_log_by_block():
    raw = raw_result()
    first(raw, "core-log", 1)["cpu_us_per_auction"] = 0.70 + 0.3
    assert verdict(raw)["5"]
    # A slow block slows both rows: paired by block it is not the log's cost.
    first(raw, "core", 2)["cpu_us_per_auction"] = 0.95
    first(raw, "core-log", 2)["cpu_us_per_auction"] = 1.0
    assert verdict(raw)["5"]
    first(raw, "core-log", 1)["cpu_us_per_auction"] = 0.70 + 0.3001
    assert not verdict(raw)["5"]
    raw = raw_result()
    raw["rounds"].remove(first(raw, "core", 0))
    assert not verdict(raw)["5"]
    raw = raw_result()
    first(raw, "core-log", 0)["rc"] = 1
    assert not verdict(raw)["5"]


def test_ceiling_is_the_highest_rate_every_repeat_keeps_up_at_and_its_worst_aggregate():
    raw = raw_result()
    assert sc.ceiling(raw, "bin-s2") == {"offered_per_s": 1_500_000, "aggregate_per_s": 1_499_000.0}
    first(raw, "bin-s2@1500000", 1)["aggregate_per_s"] = 1_480_000.0
    assert sc.ceiling(raw, "bin-s2")["aggregate_per_s"] == 1_480_000.0
    first(raw, "bin-s2@1500000", 1)["aggregate_per_s"] = 1_460_000.0  # under 0.98x
    assert sc.ceiling(raw, "bin-s2") == {"offered_per_s": 1_050_000, "aggregate_per_s": 1_049_900.0}
    raw["rounds"].remove(first(raw, "bin-s2@1050000", 2))  # two repeats are not a ceiling
    assert sc.ceiling(raw, "bin-s2")["offered_per_s"] == 500_000
    for r in raw["rounds"]:
        if r["cell"] == "bin-s1":
            r["loadgen"]["errors"] = 1
    assert sc.ceiling(raw, "bin-s1") == {"offered_per_s": 0, "aggregate_per_s": 0.0}


def test_claim_6_one_shard_at_most_075_of_two():
    raw = raw_result()  # 749,950 / 1,499,000 = 0.50
    assert verdict(raw)["6"]
    for b in range(3):
        first(raw, "bin-s1@1050000", b)["aggregate_per_s"] = 1_049_000.0  # bin-s1 keeps up at 1.05M
    # 1,049,000 / 1,499,000 = 0.70
    assert verdict(raw)["6"]
    for b in range(3):
        first(raw, "bin-s2@1500000", b)["aggregate_per_s"] = 1_400_000.0  # bin-s2 tops at 1.05M
    assert not verdict(raw)["6"]  # 1,049,000 / 1,049,900 > 0.75
    raw = raw_result()
    for b in range(3):
        for rate in (500_000, 1_050_000, 1_500_000):
            first(raw, f"bin-s2@{rate}", b)["loadgen"]["malformed"] = 1
    assert not verdict(raw)["6"]  # no two-shard ceiling: no ratio


def test_claim_7_p99_on_every_round_as_reported():
    raw = raw_result()
    first(raw, "bin-s2@1050000", 2)["loadgen"]["response_ns"]["p99"] = 2_000_000
    assert verdict(raw)["7"]
    first(raw, "bin-s2@1050000", 2)["loadgen"]["response_ns"]["p99"] = 2_000_001
    assert not verdict(raw)["7"]
    del first(raw, "bin-s2@1050000", 2)["loadgen"]["response_ns"]["p99"]
    assert not verdict(raw)["7"]


def test_a_claim_fails_when_one_runner_fails_it():
    rs = runners()
    first(rs[1]["result"], "bin-s2@1050000", 0)["aggregate_per_s"] = 990_000.0
    doc = sc.score(rs, None)
    assert not doc["claims"]["1"] and doc["claims"]["2"]
    assert [r["claims"]["1"]["holds"] for r in doc["runners"]] == [True, False, True]


def test_speed_anchor_flags_a_slow_runner():
    anchor = {
        "runners": [
            # the ceiling file's shape: cpu_model sits in the summary, not on the runner
            {
                "run": "1",
                "summary": {"cpu_model": CPU, "inproc": {"one_process_per_s": 1_356_079.6}},
            }
        ]
    }
    s = sc.summarize(raw_result(), anchor)
    assert s["speed_anchor"]["ratio"] == round(1.4e6 / 1_356_079.6, 4)
    assert not s["speed_anchor"]["slow_flag"]
    raw = raw_result()
    first(raw, "core", 1)["auctions_per_s"] = 0.84 * 1_356_079.6
    assert sc.summarize(raw, anchor)["speed_anchor"]["slow_flag"]


def test_speed_anchor_reads_the_committed_ceiling_file():
    anchor = sc.load_anchor(REPO)
    assert anchor is not None
    for model, rate in [(CPU, 1_356_079.6), ("Intel(R) Xeon(R) 6975P-C", 1_831_483.1)]:
        raw = raw_result()
        raw["cpu_model"] = model
        assert sc.summarize(raw, anchor)["speed_anchor"]["anchor_one_process_per_s"] == rate


def test_aa_spread_per_row():
    raw = raw_result()
    first(raw, "bin-s2@1050000", 1)["aggregate_per_s"] = 1_040_000.0
    s = sc.summarize(raw, None)["rows"]["bin-s2@1050000"]
    assert s["aa_spread"]["aggregate_per_s"] == 9_900.0
    assert s["rounds"] == 3 and s["blocks"] == [0, 1, 2]


def test_build_then_check_and_check_catches_edits(tmp_path):
    paths = []
    for i in range(3):
        p = tmp_path / f"raw{i}.json"
        p.write_text(json.dumps(raw_result()))
        paths.append(f"{500 + i}={p}")
    out = tmp_path / "out.json"
    assert sc.main(["build", str(out), *paths]) == 0
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    doc["claims"]["4"] = False
    out.write_text(json.dumps(doc))
    assert sc.main(["check", str(out)]) == 1
    doc = json.loads((tmp_path / "out.json").read_text())
    doc["claims"]["4"] = True
    first(doc["runners"][0]["result"], "bin-s2@1500000", 0)["aggregate_per_s"] = 1.0
    out.write_text(json.dumps(doc))
    assert sc.main(["check", str(out)]) == 1


def test_harness_rotates_rows_by_block():
    h = load("auction_1m")
    a = h.argparse.Namespace(s2_rates=[1, 2], s1_rates=[3], grpc_rates=[4])
    names = [h.row_name(r) for r in h.rows_for(a)]
    assert names == ["core", "core-log", "bin-s2@1", "bin-s2@2", "bin-s1@3", "grpc@4"]


def test_claim_6_edge_at_exactly_075():
    raw = raw_result()
    for b in range(3):
        # bin-s1 keeps up at 1.05M/s: its ceiling over bin-s2's 1,499,000 is the ratio.
        first(raw, "bin-s1@1050000", b)["aggregate_per_s"] = 1_124_250.0  # 0.75 exactly
    assert verdict(raw)["6"]
    first(raw, "bin-s1@1050000", 1)["aggregate_per_s"] = 1_124_251.0
    first(raw, "bin-s1@1050000", 0)["aggregate_per_s"] = 1_124_251.0
    first(raw, "bin-s1@1050000", 2)["aggregate_per_s"] = 1_124_251.0
    assert not verdict(raw)["6"]


def test_claim_3_ratio_edge_at_exactly_01():
    raw = raw_result()
    for b in range(3):
        first(raw, "bin-s2@1050000", b)["server_cpu_us_per_auction"] = 1.5
    first(raw, "grpc@40000", 0)["server_cpu_us_per_auction"] = 15.0  # 1.5 / 15.0 == 0.1
    assert verdict(raw)["3"]
    first(raw, "grpc@40000", 0)["server_cpu_us_per_auction"] = 14.99
    assert not verdict(raw)["3"]


def test_claim_2_per_shard_answers_must_sum_to_the_count():
    raw = raw_result()
    r = first(raw, "bin-s2@500000", 2)
    n = r["count"] // 2 - 1  # each shard consistent with itself, one auction short each
    r["loadgen"]["per_target_answered"] = [n, n]
    for s in r["per_shard"]:
        s["counters"] = dict.fromkeys(s["counters"], n)
        s["verify"]["log_auctions"] = s["verify"]["answers_checked"] = n
    assert sc.exactly_once(r) == [f"per-shard answers sum {2 * n} != {r['count']}"]
    assert not verdict(raw)["2"]


def test_claim_4_needs_all_three_rounds():
    raw = raw_result()
    raw["rounds"].remove(first(raw, "bin-s2@1500000", 1))
    v = verdict(raw)
    assert not v["4"] and v["1"]
