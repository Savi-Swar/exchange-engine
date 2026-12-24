"""scripts/m4_grpc_clients_score.py: the verdicts on the gRPC stream clients for the
M4 3-shard cell, one edge per bound, and the committed result as the scorer's own
output on its raw rows. README.md and the prediction's outcome quote its `scored`
block."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "m4-3shard-grpc-clients-20261217.json"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


gs = load("m4_grpc_clients_score")
runner = load("m4_3shard")

CLIENTS = ["sync", "cb", "cbsleep", "cb1conn"]
P99_NS = {"sync": 230_000_000, "cb": 4_000_000, "cbsleep": 3_000_000, "cb1conn": 5_000_000}
CORES = {"sync": 6.0, "cb": 4.5, "cbsleep": 3.0, "cb1conn": 4.0}
SHARD_CPU_S = {"sync": 6.0, "cb": 6.0, "cbsleep": 6.0, "cb1conn": 5.0}


def row(block, client, arm, run, **kw):
    p99 = kw.get("p99", P99_NS[client])
    return {
        "client": client,
        "block": block,
        "arm": arm,
        "run": run,
        "loadgen": {
            "achieved_rate": kw.get("achieved", 149_400.0),
            "errors": kw.get("errors", 0),
            "streams_failed": kw.get("streams_failed", 0),
            "status_frames": kw.get("status", 0),
            "messages": 3_000_000,
            "max_behind_schedule_ns": 2_000_000,
            "rtt": {"p50_ns": p99 // 10, "p99_ns": p99, "p999_ns": 2 * p99},
            "response_time": {"p50_ns": p99 // 5, "p99_ns": 2 * p99, "p999_ns": 3 * p99},
        },
        "shard_cpu_s": [kw.get("shard_cpu", SHARD_CPU_S[client])] * 3,
        "shard_cores": [0.9, 0.9, 0.9],
        "loadgen_cores": kw.get("cores", CORES[client]),
        "loadgen_threads": 62 if client == "sync" else 17,
        "logs_replay_identical": kw.get("replay", [True] * 3) if arm == "engine" else None,
        "public_servers": {"8790": {"pids": [1], "cores": 0.0}, "8000": {"pids": [], "cores": 0.0}},
        "cool_down": {"waited_s": 1.5, "cpubusy": 0.5, "quiet_gate_met": True},
        "machine_before": {"cpubusy": 0.5, "load_1m": 3.0},
    }


def result(over=None):
    """24 runs in the runner's order; over maps (block, client, arm) -> row kwargs."""
    over = over or {}
    rows, count = [], {}
    for block, client, arm in runner.client_order(CLIENTS, 3):
        k = count.get((client, arm), 0)
        count[(client, arm)] = k + 1
        rows.append(row(block, client, arm, k, **over.get((block, client, arm), {})))
    return {"rate": 150000, "rows": rows}


def claims(over=None):
    return gs.score(result(over))["claims"]


def test_every_claim_holds_on_the_expected_shape():
    s = gs.score(result())
    assert all(s["claims"].values()), s["claims"]
    assert s["missing"] == [] and s["unsound_runs"] == []
    assert s["blocks"] == [0, 1, 2]
    assert s["median_rtt_p99_us"]["sync"] == {"engine": 230_000.0, "echo": 230_000.0}
    assert s["against_sync_per_block"]["cbsleep"]["engine"]["rtt_p99_ratio"] == [0.013] * 3
    assert s["against_sync_per_block"]["cbsleep"]["echo"]["loadgen_cores_ratio"] == [0.5] * 3
    assert s["shard_cpu_cb1conn_over_cb_per_block"] == [0.8333] * 3
    assert s["lowest_median_engine_callback_client"] == "cbsleep"
    assert s["runs"][0]["shard_cpu_us_per_message"] == 6.0
    assert len(s["runs"]) == 24


def test_the_runner_order_rotates_clients_and_alternates_each_clients_arms():
    order = runner.client_order(CLIENTS, 3)
    firsts = [[c for b, c, a in order if b == k][::2] for k in range(3)]
    assert firsts == [
        ["sync", "cb", "cbsleep", "cb1conn"],
        ["cb", "cbsleep", "cb1conn", "sync"],
        ["cbsleep", "cb1conn", "sync", "cb"],
    ]
    for c in CLIENTS:
        arms = [[a for b, cc, a in order if b == k and cc == c] for k in range(3)]
        assert arms[0] != arms[1] and arms[1] != arms[2], c
        assert all(sorted(x) == ["echo", "engine"] for x in arms)
    # With no clients: the binary run's order, unchanged.
    assert [a for _, _, a in runner.client_order([], 3)] == [
        "engine",
        "echo",
        "echo",
        "engine",
        "engine",
        "echo",
    ]


@pytest.mark.parametrize(
    "kw",
    [
        {"errors": 1},
        {"streams_failed": 1},
        {"status": 1},
        {"achieved": 148_499.0},
        {"replay": [True, False, True]},
        {"replay": []},
    ],
)
def test_claim_1_one_unsound_run_fails_it(kw):
    s = gs.score(result({(1, "cb1conn", "engine"): kw}))
    assert s["claims"]["1_sound"] is False
    assert s["unsound_runs"] == [[1, "cb1conn", "engine"]]
    assert claims({(1, "cb1conn", "engine"): {"achieved": 148_500.0}})["1_sound"] is True


def test_claim_1_echo_runs_need_no_replay():
    assert claims({(0, "sync", "echo"): {"replay": [False]}})["1_sound"] is True


def test_claim_2_every_sync_engine_run_over_100_ms():
    key = "2_sync_engine_rtt_p99_over_100ms"
    assert claims({(2, "sync", "engine"): {"p99": 100_000_000}})[key] is False
    assert claims({(2, "sync", "engine"): {"p99": 100_100_000}})[key] is True
    assert claims({(2, "sync", "echo"): {"p99": 1_000_000}})[key] is True  # engine runs only


@pytest.mark.parametrize("arm", ["engine", "echo"])
def test_claim_3_holds_in_each_block_and_arm_or_fails(arm):
    key = "3_cbsleep_rtt_p99_le_tenth_of_sync"
    assert claims({(1, "cbsleep", arm): {"p99": 23_000_000}})[key] is True  # exactly a tenth
    assert claims({(1, "cbsleep", arm): {"p99": 23_100_000}})[key] is False
    # The comparison is with sync's run in the same block, not sync's best or median.
    assert claims({(1, "sync", arm): {"p99": 29_000_000}})[key] is False
    assert claims({(1, "cb", arm): {"p99": 200_000_000}})[key] is True  # another client


@pytest.mark.parametrize("arm", ["engine", "echo"])
def test_claim_4_cores_at_most_two_thirds_in_each_block_and_arm(arm):
    key = "4_cbsleep_cores_le_two_thirds_of_sync"
    assert claims({(2, "cbsleep", arm): {"cores": 4.0}})[key] is True
    assert claims({(2, "cbsleep", arm): {"cores": 4.01}})[key] is False
    s = gs.score(result({(2, "cbsleep", arm): {"cores": None}}))
    assert s["claims"][key] is False
    assert s["missing"] == [f"block 2 {arm} loadgen_cores: cbsleep None, sync 6.0"]
    assert s["ranges"]["cbsleep"][arm]["loadgen_cores"] == [3.0, 3.0]


def test_claim_5_every_cbsleep_engine_run_under_10_ms():
    key = "5_cbsleep_engine_rtt_p99_under_10ms"
    assert claims({(0, "cbsleep", "engine"): {"p99": 10_000_000}})[key] is False
    assert claims({(0, "cbsleep", "engine"): {"p99": 9_900_000}})[key] is True
    assert claims({(0, "cbsleep", "echo"): {"p99": 20_000_000}})[key] is True


def test_claim_6_fails_when_any_clients_median_is_under_1_ms():
    key = "6_no_client_median_engine_rtt_p99_under_1ms"
    one = {(0, "cb", "engine"): {"p99": 900_000}}
    assert claims(one)[key] is True  # one run of three does not move the median
    two = one | {(1, "cb", "engine"): {"p99": 999_900}}
    s = gs.score(result(two))
    assert s["claims"][key] is False
    assert s["median_rtt_p99_us"]["cb"]["engine"] == 999.9
    assert s["lowest_median_engine_callback_client"] == "cb"
    exactly = one | {(1, "cb", "engine"): {"p99": 1_000_000}}
    assert claims(exactly)[key] is True
    echo = {(b, "cb", "echo"): {"p99": 500_000} for b in range(3)}
    assert claims(echo)[key] is True


def test_claim_7_shard_cpu_below_cbs_in_each_block():
    key = "7_cb1conn_shard_cpu_below_cb"
    assert claims({(1, "cb1conn", "engine"): {"shard_cpu": 6.0}})[key] is False  # equal
    assert claims({(1, "cb1conn", "engine"): {"shard_cpu": 5.99}})[key] is True
    assert claims({(1, "cb1conn", "echo"): {"shard_cpu": 9.0}})[key] is True  # engine runs only


def test_foreign_processes_are_counted_per_reading_with_their_cpu_range():
    doc = result()
    rows = doc["rows"]
    rows[0]["machine_before"]["over_half_core"] = [
        {"pid": 5, "pcpu": 95.4, "comm": "spotlightknowledged"},
        {"pid": 6, "pcpu": 60.0, "comm": "mdworker"},
        {"pid": 7, "pcpu": 55.0, "comm": "mdworker"},  # two processes of a name add up
    ]
    rows[1]["machine_before"]["over_half_core"] = [
        {"pid": 5, "pcpu": 100.0, "comm": "spotlightknowledged"}
    ]
    rows[2]["machine_after"] = {
        "over_half_core": [{"pid": 5, "pcpu": 77.4, "comm": "spotlightknowledged"}]
    }
    m = gs.score(doc)["machine"]
    assert m["over_half_core_before"] == {
        "mdworker": {"runs": 1, "pcpu": [115.0, 115.0]},
        "spotlightknowledged": {"runs": 2, "pcpu": [95.4, 100.0]},
    }
    assert m["over_half_core_after"] == {"spotlightknowledged": {"runs": 1, "pcpu": [77.4, 77.4]}}
    assert gs.score(result())["machine"]["over_half_core_before"] == {}


def test_spotlight_cpu_over_a_run_is_summed_with_no_names():
    # since bench/predictions/2026-12-24-m4-grpc-quiet.md: a total and a process count,
    # not cores per process name (BENCH-PROTOCOL); older results keep `by_name`. Since its
    # 2026-12-24 addendum it reads all_cpu() samples (pid -> (ppid, category, seconds)).
    a = {1: (1, "spotlight", 10.0), 2: (1, "spotlight", 100.0), 3: (1, "spotlight", 1.0)}
    b = {
        1: (1, "spotlight", 10.5),
        2: (1, "spotlight", 119.0),
        4: (1, "spotlight", 2.0),  # started during the run: counts from zero
        5: (1, "other", 30.0),
    }
    assert runner.spotlight_cores([(0.0, a), (20.0, b)]) == {"cores": 1.075, "processes": 3}
    for name, hit in (
        ("mds", True),
        ("mds_stores", True),
        ("mdworker_shared", True),
        ("spotlightknowledged", True),
        ("corespotlightd", True),
        ("mdsx", False),
        ("exchange_server", False),
    ):
        assert bool(runner.SPOTLIGHT.match(name)) is hit, name


def test_a_missing_or_doubled_cell_is_refused():
    d = result()
    del d["rows"][5]
    with pytest.raises(SystemExit, match="do not cover"):
        gs.score(d)
    d = result()
    d["rows"].append(copy.deepcopy(d["rows"][0]))
    with pytest.raises(SystemExit, match="two runs"):
        gs.score(d)


def test_build_writes_scored_and_check_notices_an_edit(tmp_path, capsys):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(result()))
    assert gs.main(["build", str(p)]) == 0
    assert gs.main(["check", str(p)]) == 0
    d = json.loads(p.read_text())
    assert d["scored"]["prediction"] == gs.PREDICTION
    d["rows"][3]["loadgen"]["rtt"]["p99_ns"] += 1_000_000
    p.write_text(json.dumps(d))
    assert gs.main(["check", str(p)]) == 1
    assert gs.main(["check"]) == 2
    capsys.readouterr()


def test_input_detail_counts_messages_per_symbol_from_the_records(tmp_path):
    # Symbols 7, 7, 2 with every other field set so that no other offset reads as those
    # counts: order ids, account and qty are large and distinct.
    from exchange_tools import wire as w

    recs = [
        w.MSG.pack(w.NEW, w.BUY, w.GTC, 0, 7, 1_000_001, 0, 99, 0, 100, 5),
        w.MSG.pack(w.CANCEL, w.SELL, w.IOC, 0, 7, 1_000_002, 1_000_001, 98, 0, 101, 6),
        w.MSG.pack(w.NEW, w.SELL, w.GTC, 0, 2, 1_000_003, 0, 97, 0, 102, 7),
    ]
    f = tmp_path / "flow.bin"
    f.write_bytes(b"".join(recs))
    d = gs.input_detail(f)
    assert d["messages_per_symbol"] == [1, 2]  # symbol 2 once, symbol 7 twice
    assert d["bytes"] == 3 * 48 and d["file"] == "flow.bin"


def test_the_committed_result_is_the_scorers_output():
    d = json.loads(RESULT.read_text())
    assert d["scored"] == gs.score(d)
    assert (REPO / d["scored"]["prediction"]).is_file()
    assert d["mode"] == "stream" and d["source_dirty"] is False
    assert list(d["clients"]) == CLIENTS
    assert [tuple(x) for x in d["order"]] == runner.client_order(CLIENTS, 3)
    assert [(r["block"], r["client"], r["arm"]) for r in d["rows"]] == [
        tuple(x) for x in d["order"]
    ]
    for r in d["rows"]:
        lg = r["loadgen"]
        want = {
            "sync": ("sync", "per-symbol", "spin"),
            "cb": ("callback", "per-symbol", "spin"),
            "cbsleep": ("callback", "per-symbol", "sleep"),
            "cb1conn": ("callback", "per-target", "spin"),
        }[r["client"]]
        assert (lg["stream_client"], lg["stream_channels"], lg["wait"]) == want
        assert lg["offered_rate"] == 150000
