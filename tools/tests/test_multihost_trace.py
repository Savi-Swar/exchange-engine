"""bench/predictions/2026-12-24-multihost-trace.md: scripts/multihost_trace_score.py (one
edge per bound, claims 2 to 5 need claim 1, a run with no tunnel is not measured) and the
harness parts it reads: multihost_cell's trace reduction, nearest rank, bucket bounds,
the open-loop probe on loopback, the remote row order, multihost_probe's punch plan and
NAT pair, and the workflow's flags."""

from __future__ import annotations

import copy
import importlib.util
import json
import socket
import struct
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


ts = load("multihost_trace_score")
cell = load("multihost_cell")
probe = sys.modules["multihost_probe"]

MS = 1_000_000
IDLE100 = {"n": 100, "p50_ms": 37.0, "p99_ms": 38.0, "max_ms": 38.0}
PROBE = {"sent": 3000, "received": 3000, "settle_s": 0.5, "rtt": {"p99_ns": 37_500_000}}


def row(block, arm, *, p99=41.0, steady=39.0, first=50.0, c_run=38.0, c_steady=38.0,
        c_first=38.5, before=None, after=None, **kw):  # fmt: skip
    r = {
        "block": block,
        "where": kw.get("where", "remote"),
        "arm": arm,
        "rc": kw.get("rc", 0),
        "loadgen": {
            "errors": kw.get("errors", 0),
            "achieved_rate": kw.get("achieved", 148_790.0),
            "rtt": {"p99_ns": 41_943_040, "count": 1_970_000},
        },
        "logs_replay_identical": kw.get("replay", [True] * 3) if arm == "engine" else None,
        "tunnel_before": before or dict(IDLE100),
        "tunnel_after": after or dict(IDLE100),
        "probe_idle_before": dict(PROBE),
        "probe_idle_after": dict(PROBE),
        "trace": {
            "histogram_count_agrees": kw.get("count_agrees", True),
            "histogram_bucket_agrees": {"p99": True},
            "rtt": {"p99_ns": int(p99 * MS)},
            "steady_rtt": {"p99_ns": int(steady * MS)},
            "first_rtt": {"p99_ns": int(first * MS)},
        },
        "probe_concurrent": {
            "probe": {"sent": kw.get("sent", 14000), "received": 14000},
            "covers_run": kw.get("covers", True),
            "run": {"p99_ns": int(c_run * MS)},
            "steady": {"p99_ns": int(c_steady * MS)},
            "first": {"p99_ns": int(c_first * MS)},
        },
    }
    return r


def result(over=None):
    over = over or {}
    rows = [row(b, a, **over.get((b, a), {})) for b, _, a in cell.remote_order(3)]
    return {
        "rate": 150000,
        "rows": rows,
        "tunnel": {"nat": {"mode": "both"}},
        "client_machine": {"cloud": "azure", "region": "westus3", "cpu_model": "x"},
        "shard_machine": {"cloud": "aws", "region": "us-west-2", "cpu_model": "y"},
    }


def claims(over=None):
    return ts.score(result(over))["claims"]


def test_every_claim_holds_on_the_expected_shape():
    assert all(claims().values())


def test_b1_edge_against_the_larger_100_ping_max():
    # idle100 = max(before, after) = 38.0; 43.0 - 38.0 = 5.0 holds, 43.001 does not
    k = "2_b1_idle100_le_5ms"
    assert claims({(1, "echo"): {"p99": 43.0}})[k] is True
    assert claims({(1, "echo"): {"p99": 43.001}})[k] is False
    later = {"n": 100, "p50_ms": 37.0, "p99_ms": 40.0, "max_ms": 40.0}
    assert claims({(1, "echo"): {"p99": 45.0, "after": later}})[k] is True


def test_b2_edge():
    k = "3_b2_concurrent_le_5ms"
    assert claims({(2, "engine"): {"p99": 43.0, "c_run": 38.0}})[k] is True
    assert claims({(2, "engine"): {"p99": 43.0, "c_run": 37.999}})[k] is False


def test_b3_edge():
    k = "4_b3_steady_le_5ms"
    assert claims({(0, "engine"): {"steady": 43.0, "c_steady": 38.0}})[k] is True
    assert claims({(0, "engine"): {"steady": 43.001, "c_steady": 38.0}})[k] is False


def test_diagnostic_ratio_and_floor():
    k = "5_diagnostic_first_ge_3x_steady"
    # steady excess 1.0 ms: first excess must be at least 3.0 ms
    assert claims({(0, "echo"): {"first": 41.5, "c_first": 38.5}})[k] is True
    assert claims({(0, "echo"): {"first": 41.499, "c_first": 38.5}})[k] is False
    # steady excess 0.1 ms: the 0.5 ms floor makes the bar 1.5 ms
    tiny = {"steady": 38.1, "c_steady": 38.0, "c_first": 38.0}
    assert claims({(0, "echo"): {**tiny, "first": 39.5}})[k] is True
    assert claims({(0, "echo"): {**tiny, "first": 39.499}})[k] is False


@pytest.mark.parametrize(
    "kw",
    [
        {"rc": 1},
        {"errors": 1},
        {"achieved": 148_499.0},
        {"replay": [True, False, True]},
        {"count_agrees": False},
        {"covers": False},
        {"sent": 14001},
        {"before": {"n": 99, "p50_ms": 37.0, "p99_ms": 38.0}},
    ],  # fmt: skip
)
def test_soundness_and_what_needs_it(kw):
    c = claims({(1, "engine"): kw})
    assert not any(c.values())


def test_the_row_set_must_be_six_remote_rows():
    d = result()
    d["rows"].pop()
    assert not any(ts.score(d)["claims"].values())
    d = result()
    d["rows"].append(copy.deepcopy(d["rows"][0]))
    assert not any(ts.score(d)["claims"].values())
    d = result()
    d["rows"][0]["where"] = "local"
    assert not any(ts.score(d)["claims"].values())


def test_a_run_with_no_tunnel_is_not_measured():
    d = {"tunnel_error": "no ping across the tunnel in 60 s", "rows": [],
         "tunnel": {"nat": {"mode": "learn"}}, "machine": {}}  # fmt: skip
    s = ts.score(d)
    assert s["measured"] is False and not any(s["claims"].values())
    assert s["pair"]["nat"] == {"mode": "learn"}


def test_the_pair_names_clouds_and_regions():
    s = ts.score(result())
    assert s["pair"]["client"]["cloud"] == "azure" and s["pair"]["shards"]["cloud"] == "aws"


def test_build_then_check_round_trips(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(result()))
    assert ts.main(["build", str(p)]) == 0
    assert ts.main(["check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["scored"]["claims"]["1_sound"] = False
    p.write_text(json.dumps(d))
    assert ts.main(["check", str(p)]) == 1


# -- the harness --


def test_nearest_rank_is_histogram_h_rule():
    s = list(range(1, 1001))  # 1..1000
    assert cell.nearest_rank(s, 9990) == 999  # rank ceil(9990 x 1000 / 10000) = 999
    assert cell.nearest_rank(s, 9900) == 990
    assert cell.nearest_rank(s, 5000) == 500
    assert cell.nearest_rank([7], 9900) == 7


def test_bucket_lower_matches_loadgen_readings():
    for v in (41_943_040, 46_137_344, 52_428_800, 950_272, 983_040, 1_048_576):
        assert cell.bucket_lower(v) == v
    assert cell.bucket_lower(46_137_345) == 46_137_344
    assert cell.bucket_lower(48_234_495) == 46_137_344  # one below the next bucket
    assert cell.bucket_lower(48_234_496) == 48_234_496
    assert cell.bucket_lower(15) == 15


def write_trace(path: Path, recs, warm: int, n=None):
    head = struct.pack("<4Q", cell.TRACE_MAGIC, 32, len(recs) if n is None else n, warm)
    path.write_bytes(head + b"".join(cell.TRACE_REC.pack(*r) for r in recs))


def test_trace_summary_counts_warmup_windows_and_seconds(tmp_path):
    t0 = 10_000_000_000
    recs = []
    # 2 connections, 5 orders each, one every 0.6 s; RTT grows with the sequence
    for sym in (0, 1):
        for seq in range(5):
            sent = t0 + seq * 600_000_000 + sym
            recs.append((sym, 0, seq, sent, sent + (seq + 1) * 1_000_000 + sym))
    p = tmp_path / "t.trace"
    write_trace(p, recs, warm=1)
    out = cell.trace_summary(p, 2.0, {"count": 8, "p50_ns": cell.bucket_lower(3_000_000),
                                      "p90_ns": 0, "p99_ns": cell.bucket_lower(5_000_001),
                                      "p999_ns": 0})  # fmt: skip
    assert out["t0_ns"] == t0 and out["last_send_ns"] == t0 + 4 * 600_000_000 + 1
    assert out["rtt"]["count"] == 8  # seq 0 of each connection is warmup
    assert out["rtt"]["p99_ns"] == 5_000_001 and out["rtt"]["max_ns"] == 5_000_001
    # sent from t0 + 2 s: seq 4 (2.4 s) only; seq 1-3 (0.6, 1.2, 1.8 s) are first
    assert out["steady_rtt"]["count"] == 2 and out["first_rtt"]["count"] == 6
    assert [x["second"] for x in out["per_second"]] == [0, 1, 2]
    assert [x["count"] for x in out["per_second"]] == [2, 4, 2]
    assert out["histogram_count_agrees"] is True
    assert out["histogram_bucket_agrees"]["p99"] is True
    assert out["histogram_bucket_agrees"]["p90"] is False


def test_trace_summary_refuses_a_bad_file(tmp_path):
    p = tmp_path / "t.trace"
    write_trace(p, [(0, 0, 0, 1, 2)], warm=0, n=2)
    with pytest.raises(RuntimeError):
        cell.trace_summary(p, 2.0)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_the_probe_on_loopback_gets_every_message_back():
    port = free_port()
    cell.echo_server("127.0.0.1", port)
    pr = cell.Prober("127.0.0.1", port, 500)
    time.sleep(0.3)
    counts = pr.stop()
    assert counts["sent"] >= 50 and counts["received"] == counts["sent"]
    w = pr.window()
    assert w["count"] == counts["sent"] and 0 < w["p99_ns"] < 200 * MS
    later = pr.window(pr.samples[-1][0])
    assert later["count"] == 1
    out = cell.idle_probe("127.0.0.1", port, 500, 0.2)
    assert out["sent"] == out["received"] and 0 < out["rtt"]["count"] < out["sent"]


def test_remote_order_alternates_arms_by_block():
    assert cell.remote_order(3) == [
        (0, "remote", "engine"), (0, "remote", "echo"),
        (1, "remote", "echo"), (1, "remote", "engine"),
        (2, "remote", "engine"), (2, "remote", "echo"),
    ]  # fmt: skip


def side(port=None, stun_ports=(5000, 6000), ip="1.2.3.4"):
    return {
        "public_ip": ip,
        "mapped_port": port,
        "endpoint_independent_mapping": port is not None,
        "stun": [{"mapped": [ip, x]} for x in stun_ports],
        "where": {"cloud": "azure" if port else "aws"},
    }


def test_the_punch_plan():
    eim, edm = side(61504, (61504, 61504), "52.0.0.1"), side(None, (8890, 60218), "3.0.0.1")
    assert probe.plan(eim, side(7000, (7000, 7000), "9.9.9.9")) == {
        "mode": "both", "target": ["9.9.9.9", 7000]}  # fmt: skip
    assert probe.plan(edm, eim) == {"mode": "to-peer", "target": ["52.0.0.1", 61504]}
    assert probe.plan(eim, edm) == {"mode": "learn", "target": ["3.0.0.1", 8890]}
    assert probe.plan(edm, side(None, (1, 2)))["mode"] == "none"
    pair = probe.nat_pair(eim, edm, probe.plan(eim, edm))
    assert pair == {
        "mode": "learn",
        "self": {"mapping": "endpoint-independent", "cloud": "azure"},
        "peer": {"mapping": "endpoint-dependent", "cloud": "aws"},
    }


def test_punch_learns_the_peer_address_and_answers_there():
    a = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    b = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    a.bind(("127.0.0.1", 0))
    b.bind(("127.0.0.1", 0))
    wrong = ("127.0.0.1", free_port())  # where a thinks b is: nothing listens there
    import threading

    res = {}
    t = threading.Thread(target=lambda: res.update(a=probe.punch(a, wrong, 1.0, "a")))
    t.start()
    res["b"] = probe.punch(b, a.getsockname(), 1.0, "b")
    t.join()
    assert res["a"]["learned"] == list(b.getsockname())
    assert res["b"]["pongs"] > 0 and res["a"]["pongs"] > 0
    a.close()
    b.close()


def test_the_workflow_runs_the_predicted_design():
    wf = (REPO / ".github/workflows/multihost.yml").read_text()
    flags = " ".join(wf.split("CELL_FLAGS: >-", 1)[1].split("steps:", 1)[0].split())
    assert flags == (
        "--rows remote --trace --probe-hz 1000 --idle-probe-s 3 --steady-from-s 2 "
        "--prediction bench/predictions/2026-12-24-multihost-trace.md"
    )
    assert "$CELL_FLAGS" in wf
    assert ts.PREDICTION == "bench/predictions/2026-12-24-multihost-trace.md"


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError("no ping across the tunnel in 60 s"),
        cell.subprocess.CalledProcessError(1, ["wg", "set"]),
    ],  # fmt: skip
)
def test_a_tunnel_that_never_comes_up_is_written_as_data(monkeypatch, tmp_path, exc):
    def no_tunnel(a, side, info):
        info["nat"] = {"mode": "to-peer"}
        raise exc

    monkeypatch.setattr(cell, "tunnel", no_tunnel)
    monkeypatch.setattr(cell, "machine", lambda: {"cloud": "aws"})
    out = tmp_path / "cell.json"
    argv = ["--role", "client", "--build", str(tmp_path), "--addr-out", str(tmp_path / "a.json"),
            "--peer-file", str(tmp_path / "p.json"), "--out", str(out),
            "--input", str(tmp_path / "in.bin")]  # fmt: skip
    assert cell.main(argv) == 0
    d = json.loads(out.read_text())
    assert d["rows"] == [] and d["tunnel"]["nat"] == {"mode": "to-peer"}
    assert d["tunnel_error"].startswith(type(exc).__name__)
    s = ts.score(d)
    assert s["measured"] is False and not any(s["claims"].values())
