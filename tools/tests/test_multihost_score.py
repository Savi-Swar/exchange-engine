"""scripts/multihost_score.py verdicts (one edge per bound) and scripts/multihost_cell.py's
row order, echo server and ping-pong, on made-up rows and loopback."""

from __future__ import annotations

import importlib.util
import json
import socket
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


ms = load("multihost_score")
cellmod = load("multihost_cell")

TUNNEL = {"p50_ms": 60.0, "p99_ms": 62.0, "max_ms": 63.0, "n": 100}
RTT = {
    ("remote", "engine"): (60_300_000, 63_000_000),
    ("remote", "echo"): (60_250_000, 62_900_000),
    ("local", "engine"): (40_000, 300_000),
    ("local", "echo"): (35_000, 250_000),
}


def row(where, arm, block, p50=None, p99=None, before=None, after=None):
    q50, q99 = RTT[(where, arm)]
    r = {
        "block": block,
        "where": where,
        "arm": arm,
        "rc": 0,
        "loadgen": {
            "achieved_rate": 149_900.0,
            "errors": 0,
            "rtt": {"p50_ns": p50 or q50, "p99_ns": p99 or q99, "p999_ns": 2 * (p99 or q99)},
        },
        "logs_replay_identical": [True] * 3 if arm == "engine" else None,
    }
    if where == "remote":
        r["tunnel_before"] = dict(before or TUNNEL)
        r["tunnel_after"] = dict(after or TUNNEL)
    return r


def doc():
    rows = [row(w, a, b) for b in range(3) for w, a in RTT]
    return {
        "rate": 150_000.0,
        "blocks": 3,
        "rows": rows,
        "client_machine": {"region": "westus", "cpu_model": "X"},
        "shard_machine": {"region": "eastus2", "cpu_model": "Y"},
    }


def rows_of(d, where, arm):
    return [r for r in d["rows"] if r["where"] == where and r["arm"] == arm]


def test_all_hold_on_the_predicted_shape():
    out = ms.score(doc())
    assert out["claims"] == {str(k): True for k in range(1, 7)}
    s = out["summary"]
    assert s["regions"] == {"client": "westus", "shards": "eastus2"}
    assert s["added_ms"]["p50"] == [0.25, 0.3] and s["added_ms"]["p99"] == [0.9, 1.0]
    assert s["tunnel_p50_ms"] == [60.0, 60.0]


@pytest.mark.parametrize("where, claim", [("remote", "1"), ("local", "2")])
@pytest.mark.parametrize(
    "change", ["errors", "rate", "rc", "replay", "replay_missing", "replay_two_shards"]
)
def test_1_2_soundness(where, claim, change):
    d = doc()
    r = rows_of(d, where, "engine")[1]
    if change == "errors":
        r["loadgen"]["errors"] = 1
    elif change == "rate":
        r["loadgen"]["achieved_rate"] = 148_499.0
    elif change == "rc":
        r["rc"] = 1
    elif change == "replay":
        r["logs_replay_identical"] = [True, False, True]
    elif change == "replay_missing":
        r["logs_replay_identical"] = None
    else:
        r["logs_replay_identical"] = [True, True]
    c = ms.score(d)["claims"]
    assert c[claim] is False and c["2" if claim == "1" else "1"] is True


def test_rate_at_exactly_99_percent_is_sound():
    d = doc()
    rows_of(d, "remote", "echo")[0]["loadgen"]["achieved_rate"] = 148_500.0
    assert ms.score(d)["claims"]["1"] is True


@pytest.mark.parametrize(
    "p50_ns, ok", [(60_000_000, True), (59_999_000, False), (61_000_000, True), (61_001_000, False)]
)
def test_3_added_p50_within_0_to_1_ms(p50_ns, ok):
    d = doc()
    rows_of(d, "remote", "echo")[2]["loadgen"]["rtt"]["p50_ns"] = p50_ns
    assert ms.score(d)["claims"]["3"] is ok


def test_3_uses_the_mean_of_before_and_after():
    d = doc()
    r = rows_of(d, "remote", "engine")[0]
    r["tunnel_before"]["p50_ms"], r["tunnel_after"]["p50_ms"] = 59.0, 61.6
    r["loadgen"]["rtt"]["p50_ns"] = 61_300_000  # mean 60.3: added 1.0
    assert ms.score(d)["claims"]["3"] is True
    r["loadgen"]["rtt"]["p50_ns"] = 61_301_000
    assert ms.score(d)["claims"]["3"] is False


@pytest.mark.parametrize("p99_ns, ok", [(67_000_000, True), (67_001_000, False)])
def test_4_added_p99_against_the_larger_tunnel_p99(p99_ns, ok):
    d = doc()
    r = rows_of(d, "remote", "engine")[1]
    r["tunnel_after"]["p99_ms"] = 61.0  # the larger (62.0, before) counts
    r["loadgen"]["rtt"]["p99_ns"] = p99_ns
    assert ms.score(d)["claims"]["4"] is ok


@pytest.mark.parametrize("echo_p50_ns, ok", [(60_800_000, True), (60_801_000, False)])
def test_5_engine_echo_within_drift_plus_half_ms(echo_p50_ns, ok):
    d = doc()
    e, h = rows_of(d, "remote", "engine")[1], rows_of(d, "remote", "echo")[1]
    e["loadgen"]["rtt"]["p50_ns"] = 60_200_000
    h["tunnel_after"]["p50_ms"] = 60.1  # drift 0.1: allowed 0.6
    h["loadgen"]["rtt"]["p50_ns"] = echo_p50_ns
    assert ms.score(d)["claims"]["5"] is ok


@pytest.mark.parametrize("p99_ns, ok", [(999_999, True), (1_000_000, False)])
def test_6_local_p99_under_1_ms(p99_ns, ok):
    d = doc()
    rows_of(d, "local", "echo")[2]["loadgen"]["rtt"]["p99_ns"] = p99_ns
    assert ms.score(d)["claims"]["6"] is ok


def test_a_missing_row_fails_every_claim():
    d = doc()
    d["rows"] = [
        r
        for r in d["rows"]
        if not (r["where"] == "local" and r["block"] == 2 and r["arm"] == "echo")
    ]
    assert not any(ms.score(d)["claims"].values())


def test_a_remote_row_without_tunnel_figures_fails_3_4_5():
    d = doc()
    rows_of(d, "remote", "echo")[0]["tunnel_after"] = None
    c = ms.score(d)["claims"]
    assert (c["3"], c["4"], c["5"]) == (False, False, False) and c["1"] is True


def test_build_then_check(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(doc()))
    assert ms.main(["build", str(p)]) == 0
    assert ms.main(["check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["scored"]["claims"]["6"] = False
    p.write_text(json.dumps(d))
    assert ms.main(["check", str(p)]) == 1


def test_order_rotates_four_cells_per_block():
    o = cellmod.order(3)
    assert len(o) == 12 and [b for b, _, _ in o] == [0] * 4 + [1] * 4 + [2] * 4
    for k in range(3):
        cells = [(w, a) for b, w, a in o if b == k]
        assert sorted(cells) == sorted(RTT)
    firsts = [o[4 * k][1:] for k in range(3)]
    assert len(set(firsts)) == 3


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_echo_server_and_pingpong_over_loopback():
    port = free_port()
    cellmod.echo_server("127.0.0.1", port)
    first = cellmod.pingpong("127.0.0.1", port, n=50)
    again = cellmod.pingpong("127.0.0.1", port, n=20)  # a second connection is served too
    assert first["n"] == 50 and again["n"] == 20
    assert 0 < first["p50_ms"] <= first["p99_ms"] <= first["max_ms"] < 1000


def test_5_checks_the_last_block_too():
    d = doc()
    h = rows_of(d, "remote", "echo")[2]  # block 2, the last
    h["loadgen"]["rtt"]["p50_ns"] = 60_250_000 + 2_000_000  # far outside drift + 0.5 ms
    c = ms.score(d)["claims"]
    assert c["5"] is False and c["3"] is False and c["1"] is True


RESULT = REPO / "bench/results/multihost-cell-gha-50137987544-20261217.json"


def test_the_committed_result_rescores_to_its_claims():
    d = json.loads(RESULT.read_text())
    assert ms.main(["check", str(RESULT)]) == 0
    claims = ms.score(d)["claims"]
    assert claims == d["scored"]["claims"]
    assert [k for k, v in claims.items() if v] == ["1", "6"]
