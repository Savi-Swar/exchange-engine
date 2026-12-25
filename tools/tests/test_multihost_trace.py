"""bench/predictions/2026-12-24-multihost-trace.md: scripts/multihost_trace_score.py (one
edge per bound, claims 2 to 5 need claim 1, a run with no tunnel is not measured) and the
harness parts it reads: multihost_cell's trace reduction, nearest rank, bucket bounds,
the open-loop probe on loopback, the remote row order, multihost_probe's punch plan and
NAT pair, and the workflow's flags."""

from __future__ import annotations

import contextlib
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
        "role": "client",
        "run_id": "1000",
        "rate": 150000,
        "warmup": 30000,
        "input": "flow_2m_24sym.bin",
        "input_detail": {"bytes": 96_000_000, "sha256": ts.INPUT_SHA256},
        "instrument": {"steady_from_s": 2.0, "probe_hz": 1000},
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
    assert claims({(1, "echo"): {"p99": 43.0004}})[k] is False  # rounding never widens 5 ms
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
    assert claims({(0, "echo"): {**tiny, "first": 39.4998}})[k] is False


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
    d = {"role": "client", "tunnel_error": "no ping across the tunnel in 60 s", "rows": [],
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
    """The 2026-12-24 run's flags are still the head of the workflow's; since
    bench/predictions/2026-12-25-multihost-connect-first.md it adds the steady rule and
    the diagnostic rows and names that prediction (pinned in test_multihost_connect.py)."""
    wf = (REPO / ".github/workflows/multihost.yml").read_text()
    flags = " ".join(wf.split("CELL_FLAGS: >-", 1)[1].split("steps:", 1)[0].split())
    assert flags.startswith(
        "--rows remote --trace --probe-hz 1000 --idle-probe-s 3 --steady-from-s 2 "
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
    monkeypatch.setenv("GITHUB_RUN_ID", "51700000000")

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
    assert d["role"] == "client" and d["run_id"] == "51700000000"
    s = ts.score(d)
    assert s["measured"] is False and not any(s["claims"].values())


# -- after Verifier 2, round 1 (the prediction's second 2026-12-24 addendum) --


def test_the_reference_is_the_max_of_100_pings(monkeypatch):
    # 12-17's pingpong p99 is q[int(0.99 n)]: with n = 100 that is the largest of 100
    rtts = [float(x) for x in range(1, 101)]
    order = rtts[50:] + rtts[:50]
    clock = iter(t for ms in order for t in (0.0, ms / 1e3))

    class Sock:
        def setsockopt(self, *a):
            pass

        def settimeout(self, *a):
            pass

        def sendall(self, m):
            pass

        def recv(self, n, flags=0):
            return b"x" * n

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(probe, "connect", lambda ip, port: Sock())
    monkeypatch.setattr(cell, "time", type("T", (), {"perf_counter": lambda: next(clock)}))
    out = cell.pingpong("10.0.0.1", 1)
    assert out == {"n": 100, "p50_ms": 50.5, "p99_ms": 100.0, "max_ms": 100.0}


@pytest.mark.parametrize("key", list(ts.CONFIG))
def test_claim_1_needs_the_predicted_configuration(key):
    for how in ("changed", "absent"):
        d = result()
        *path, last = key.split(".")
        node = d
        for k in path:
            node = node[k]
        if how == "absent":
            del node[last]
        else:
            v = node[last]
            node[last] = v + "x" if isinstance(v, str) else v * 2
        s = ts.score(d)
        assert s["config_mismatch"] == [key], how
        assert not any(s["claims"].values()), how
    assert ts.score(result())["config_mismatch"] == []


def test_the_configuration_is_the_prediction_s():
    assert ts.CONFIG == {
        "rate": 150000, "warmup": 30000, "instrument.steady_from_s": 2.0,
        "instrument.probe_hz": 1000, "input": "flow_2m_24sym.bin",
        "input_detail.bytes": 96_000_000, "input_detail.sha256": ts.INPUT_SHA256,
    }  # fmt: skip
    assert ts.MAX_ATTEMPTS == 4
    assert ts.SOUND_SHARE * ts.RATE == 148_500.0


def test_only_a_client_result_is_scored():
    d = result()
    del d["role"]
    with pytest.raises(SystemExit):
        ts.score(d)
    with pytest.raises(SystemExit):  # the shards job's file
        ts.score({"role": "shards", "served": [], "tunnel": {}})
    with pytest.raises(SystemExit):  # a client result with no rows and no tunnel_error
        ts.score({"role": "client", "rows": [], "tunnel": {}})


def drop(d: dict, path: str):
    *head, last = path.split(".")
    for k in head:
        d = d[k]
    del d[last]


@pytest.mark.parametrize(
    "path,falls",
    [
        ("trace.steady_rtt", {"4_b3_steady_le_5ms", "5_diagnostic_first_ge_3x_steady"}),
        ("trace.first_rtt", {"5_diagnostic_first_ge_3x_steady"}),
        ("probe_concurrent.first", {"5_diagnostic_first_ge_3x_steady"}),
        ("probe_concurrent.run", {"3_b2_concurrent_le_5ms"}),
        ("probe_concurrent.steady", {"4_b3_steady_le_5ms", "5_diagnostic_first_ge_3x_steady"}),
        ("trace.rtt", {"2_b1_idle100_le_5ms", "3_b2_concurrent_le_5ms"}),
        ("tunnel_after.p99_ms", {"2_b1_idle100_le_5ms"}),
        ("tunnel_before.p99_ms", {"2_b1_idle100_le_5ms"}),
    ],  # fmt: skip
)
def test_a_missing_figure_makes_its_claims_false(path, falls):
    d = result()
    drop(d["rows"][3], path)
    c = ts.score(d)["claims"]
    assert c["1_sound"] is True
    assert {k for k, v in c.items() if not v} == falls


def test_b1_against_an_earlier_larger_reference():
    k = "2_b1_idle100_le_5ms"
    before = {"n": 100, "p50_ms": 37.0, "p99_ms": 40.0, "max_ms": 40.0}
    assert claims({(1, "echo"): {"p99": 45.0, "before": before}})[k] is True
    assert claims({(1, "echo"): {"p99": 45.001, "before": before}})[k] is False


def test_each_bound_reads_its_own_reference():
    # run probe, steady probe, first probe and idle100 all differ: each claim reads one
    refs = {"c_run": 36.0, "c_steady": 39.0, "c_first": 35.0}
    b1, b2, b3, d5 = ("2_b1_idle100_le_5ms", "3_b2_concurrent_le_5ms", "4_b3_steady_le_5ms",
                      "5_diagnostic_first_ge_3x_steady")  # fmt: skip
    # idle100 38: p99 43 is B1's edge; c_run 36 makes B2 7 ms
    c = claims({(0, "echo"): {**refs, "p99": 43.0, "steady": 44.0, "first": 41.0}})
    assert (c[b1], c[b2], c[b3]) == (True, False, True)  # B3 = 44 - 39 = 5.0
    c = claims({(0, "echo"): {**refs, "p99": 41.0, "steady": 44.001, "first": 41.0}})
    assert (c[b1], c[b2], c[b3]) == (True, True, False)
    # steady excess 44 - 39 = 5; first excess must be >= 15 over c_first 35
    assert claims({(0, "echo"): {**refs, "p99": 41.0, "steady": 44.0, "first": 50.0}})[d5]
    assert not claims({(0, "echo"): {**refs, "p99": 41.0, "steady": 44.0, "first": 49.999}})[d5]
    s = ts.score(result({(0, "echo"): {**refs, "p99": 41.5, "steady": 40.0, "first": 47.25}}))
    x = next(r for r in s["rows"] if (r["block"], r["arm"]) == (0, "echo"))
    assert x["added_ms"] == {"b1_idle100": 3.5, "b2_concurrent": 5.5, "b3_steady": 1.0,
                             "first": 12.25}  # fmt: skip


def unsound(mutate) -> bool:
    d = result()
    mutate(d["rows"][2])
    return not any(ts.score(d)["claims"].values())


def test_soundness_needs_each_check():
    assert not unsound(lambda r: None)
    assert unsound(lambda r: r["trace"].pop("histogram_count_agrees"))
    assert unsound(lambda r: r["probe_concurrent"].pop("covers_run"))
    assert unsound(lambda r: r["probe_concurrent"].update(probe={"sent": 0, "received": 0}))
    assert unsound(lambda r: r["probe_concurrent"].update(probe={"sent": 10, "received": 11}))
    assert unsound(lambda r: r.update(probe_idle_before={**PROBE, "received": 2999}))
    assert unsound(lambda r: r.update(probe_idle_after={**PROBE, "received": 2999}))
    assert unsound(lambda r: r.update(probe_idle_after={**PROBE, "sent": 0, "received": 0}))
    assert unsound(lambda r: r.update(tunnel_after={**IDLE100, "n": 99}))
    assert unsound(lambda r: r.update(tunnel_after={**IDLE100, "n": 101}))
    assert unsound(lambda r: r.update(tunnel_before={**IDLE100, "n": 101}))
    assert unsound(lambda r: r["loadgen"].update(errors=1))
    assert unsound(lambda r: r.update(rc=None))


def test_engine_rows_need_three_replays_and_echo_rows_none():
    eng = (1, "engine")
    assert not any(claims({eng: {"replay": [True, True]}}).values())
    assert not any(claims({eng: {"replay": [True] * 4}}).values())
    assert not any(claims({eng: {"replay": []}}).values())
    assert all(claims().values())  # echo rows carry no replay and are sound


def test_the_99_percent_edge():
    assert claims({(1, "engine"): {"achieved": 148_500.0}})["1_sound"] is True
    assert claims({(1, "engine"): {"achieved": 148_499.99}})["1_sound"] is False


def test_the_blocks_are_0_1_2_and_no_local_row_rides_along():
    d = result()
    d["rows"][5]["block"] = 3
    assert not any(ts.score(d)["claims"].values())
    d = result()
    d["rows"].append({**copy.deepcopy(d["rows"][0]), "where": "local"})
    s = ts.score(d)
    assert not any(s["claims"].values())
    assert len(s["rows"]) == 6 and {r["block"] for r in s["rows"]} == {0, 1, 2}


def recs_for(rtts_ns, t0=10**12, step=1000):
    return [(0, 0, i, t0 + i * step, t0 + i * step + x) for i, x in enumerate(rtts_ns)]


def test_trace_quantiles_use_the_named_basis_points(tmp_path):
    p = tmp_path / "t.trace"
    write_trace(p, recs_for([(k + 1) * 1000 for k in range(1000)][::-1]), warm=0)
    out = cell.trace_summary(p, 2.0)
    r = out["rtt"]
    assert (r["p50_ns"], r["p90_ns"], r["p99_ns"], r["p999_ns"]) == (
        500_000, 900_000, 990_000, 999_000)  # fmt: skip
    assert r["count"] == 1000


def test_steady_and_first_split_by_send_time(tmp_path):
    t0, cut = 10**12, 10**12 + 2 * 10**9
    recs = [
        (0, 0, 0, t0, t0 + 1_000_000),
        (0, 0, 1, cut - 1, cut + 50_000_000),  # sent before the cut, answered after
        (0, 0, 2, cut, cut + 2_000_000),  # sent exactly at the cut
        (0, 0, 3, cut + 10**9, cut + 10**9 + 3_000_000),
    ]
    p = tmp_path / "t.trace"
    write_trace(p, recs, warm=0)
    out = cell.trace_summary(p, 2.0, {"count": 4, "p99_ns": 0})
    assert out["first_rtt"]["count"] == 2 and out["first_rtt"]["max_ns"] == 50_000_001
    assert out["steady_rtt"]["count"] == 2 and out["steady_rtt"]["max_ns"] == 3_000_000
    assert out["histogram_count_agrees"] is True
    assert cell.trace_summary(p, 2.0, {"count": 3})["histogram_count_agrees"] is False
    assert cell.trace_summary(p, 2.0, {"count": 5})["histogram_count_agrees"] is False


def test_probe_samples_are_keyed_by_send_time_and_keep_the_schedule():
    # an echo that answers 100 ms late: a sample keyed by its send time starts at the
    # probe's start; one keyed by its receive time would start 100 ms later
    port = free_port()
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(1)
    import threading

    def slow_echo():
        c, _ = srv.accept()
        with c:
            while True:
                d = c.recv(probe.MSG, socket.MSG_WAITALL)
                if len(d) != probe.MSG:
                    return
                threading.Timer(0.1, lambda d=d: _send(c, d)).start()

    def _send(c, d):
        with contextlib.suppress(OSError):
            c.sendall(d)

    threading.Thread(target=slow_echo, daemon=True).start()
    pr = cell.Prober("127.0.0.1", port, 200)
    time.sleep(0.5)
    t_stop = time.monotonic_ns()
    counts = pr.stop()
    srv.close()
    keys = sorted(t for t, _ in pr.samples)
    assert keys and keys[0] - pr.start_ns < 50 * MS
    assert all(r >= 100 * MS for _, r in pr.samples)
    expected = (t_stop - pr.start_ns) / 1e9 * 200
    assert counts["sent"] >= 0.8 * expected and counts["received"] == counts["sent"]


T0 = 10**12
S = 10**9


class FakeProber(cell.Prober):
    """The real window(), over samples placed around the trace's send times."""

    keys: list[int] = []

    def __init__(self, ip, port, hz):
        self.start_ns = T0 - S
        self.samples = [(k, 30 * MS + i * MS) for i, k in enumerate(self.keys)]
        self.sent = len(self.samples)

    def stop(self, drain_s=5.0):
        return {"sent": self.sent, "received": len(self.samples)}


def fake_client(monkeypatch, tmp_path, keys, fail_at=None):
    import argparse
    import types

    FakeProber.keys = keys
    replies = [{"machine": {"cloud": "aws", "region": "r", "cpu_model": "m"}}]
    for _ in range(6):
        replies += [{"ok": True, "ports": [1, 2, 3], "load_1m": 0.1},
                    {"load_1m": 0.2, "logs_replay_identical": [True] * 3}]  # fmt: skip
    work = tmp_path / "work"
    work.mkdir()

    calls = []

    def fake_loadgen(build, ip, ports, a, js, trace):
        calls.append(1)
        if len(calls) == fail_at:
            raise RuntimeError("client died mid-run")
        sends = [T0, T0 + S, T0 + 2 * S, T0 + 3 * S]
        write_trace(trace, [(0, 0, i, t, t + 40 * MS) for i, t in enumerate(sends)], warm=0)
        return {"rc": 0, "wall_s": 3.0, "loadgen": {"errors": 0, "achieved_rate": 149_000.0,
                                                    "rtt": {"count": 4}}}  # fmt: skip

    monkeypatch.setattr(probe, "connect", lambda *a, **k: None)
    monkeypatch.setattr(cell, "control_channel", lambda *a, **k: None)
    monkeypatch.setattr(cell, "lines", lambda c: iter(replies))
    monkeypatch.setattr(cell, "send", lambda c, obj: None)
    monkeypatch.setattr(cell, "pingpong", lambda ip, port: dict(IDLE100))
    monkeypatch.setattr(cell, "idle_probe", lambda *a: dict(PROBE))
    monkeypatch.setattr(cell, "Prober", FakeProber)
    monkeypatch.setattr(cell, "loadgen", fake_loadgen)
    monkeypatch.setattr(cell, "machine", lambda: {"cloud": "azure"})
    monkeypatch.setattr(cell, "time", types.SimpleNamespace(sleep=lambda s: None))
    inp = tmp_path / "in.bin"
    inp.write_bytes(b"abc")
    a = argparse.Namespace(blocks=3, rows="remote", probe_hz=1000, trace=True,
                           steady_from_s=2.0, idle_probe_s=3, build=tmp_path, rate=150000,
                           warmup=30000, symbols=24, input=inp, out=tmp_path / "c.json",
                           prediction=ts.PREDICTION)  # fmt: skip
    d = cell.client_role(a, work, {})
    assert not list(work.glob("*.trace"))  # per-order records never leave the runner
    return d


def test_client_role_cuts_the_probe_by_the_trace_s_send_times(monkeypatch, tmp_path):
    mid, last = T0 + 2 * S, T0 + 3 * S
    keys = [T0 - MS, T0, T0 + S, mid - 1, mid, last, last + MS]
    d = fake_client(monkeypatch, tmp_path, keys)
    assert d["role"] == "client" and len(d["rows"]) == 6
    assert d["input_detail"] == {"bytes": 3, "sha256": cell.hashlib.sha256(b"abc").hexdigest()}
    pc = d["rows"][0]["probe_concurrent"]
    assert pc["covers_run"] is True and pc["probe"] == {"sent": 7, "received": 7}
    # samples i -> RTT 30 + i ms; run = keys 1..5, steady = 4..5, first = 1..3
    assert (pc["run"]["count"], pc["steady"]["count"], pc["first"]["count"]) == (5, 2, 3)
    assert (pc["run"]["p50_ns"], pc["run"]["max_ns"]) == (33 * MS, 35 * MS)
    assert (pc["steady"]["p50_ns"], pc["steady"]["max_ns"]) == (34 * MS, 35 * MS)
    assert (pc["first"]["p50_ns"], pc["first"]["max_ns"]) == (32 * MS, 33 * MS)
    assert d["rows"][0]["trace"]["t0_ns"] == T0
    assert ts.score({**d, "tunnel": {}})["config_mismatch"] == [
        "input", "input_detail.bytes", "input_detail.sha256"]  # fmt: skip


@pytest.mark.parametrize("keys", [[T0 + 1, T0 + 3 * S + 1], [T0 - 1, T0 + 3 * S - 1]])
def test_covers_run_needs_both_ends(monkeypatch, tmp_path, keys):
    d = fake_client(monkeypatch, tmp_path, keys)
    assert d["rows"][0]["probe_concurrent"]["covers_run"] is False


def test_tunnel_up_is_logged(monkeypatch, tmp_path, capsys):
    def boom(a, work, info):
        raise KeyError("client died")

    monkeypatch.setattr(cell, "tunnel", lambda a, side, info: info)
    monkeypatch.setattr(cell, "client_role", boom)
    argv = ["--role", "client", "--build", str(tmp_path), "--addr-out", str(tmp_path / "a.json"),
            "--peer-file", str(tmp_path / "p.json"), "--out", str(tmp_path / "o.json"),
            "--input", str(tmp_path / "in.bin")]  # fmt: skip
    with pytest.raises(KeyError):
        cell.main(argv)
    assert "TUNNEL_UP" in capsys.readouterr().out
    assert not (tmp_path / "o.json").exists()


def no_tunnel(run_id):
    return {"role": "client", "run_id": str(run_id), "tunnel_error": "RuntimeError: no ping",
            "rows": [], "tunnel": {"nat": {"mode": "learn"}}}  # fmt: skip


def attempts(tmp_path, entries):
    """entries: dicts written as result files, or hand entries (kept as given)."""
    out = []
    for i, e in enumerate(entries):
        if "role" in e:
            name = f"a{i}.json"
            (tmp_path / name).write_text(json.dumps(e))
            out.append({"run_id": e["run_id"], "result": name})
        else:
            out.append(e)
    return {"attempts": out}


def scored_result(run_id):
    return {**result(), "run_id": str(run_id)}


def test_outcome_the_first_tunnel_up_attempt_is_scored(tmp_path):
    o = ts.outcome(attempts(tmp_path, [scored_result(10)]), tmp_path)
    assert o["verdict"] == "scored" and o["scored"]["run_id"] == "10"
    assert all(o["scored"]["claims"].values())
    lst = attempts(tmp_path, [no_tunnel(10), {"run_id": "11", "no_tunnel_report": "build failed"},
                              scored_result(12)])  # fmt: skip
    o = ts.outcome(lst, tmp_path)
    assert o["scored"]["run_id"] == "12"
    assert [x["kind"] for x in o["attempts"]] == ["result", "no_tunnel_report", "result"]
    assert o["attempts"][0]["measured"] is False


def test_outcome_refuses_a_run_after_the_scored_one(tmp_path):
    with pytest.raises(SystemExit):
        ts.outcome(attempts(tmp_path, [scored_result(10), no_tunnel(11)]), tmp_path)
    with pytest.raises(SystemExit):
        ts.outcome(attempts(tmp_path, [scored_result(10), scored_result(11)]), tmp_path)
    up = {"run_id": "10", "tunnel_up_no_result": "TUNNEL_UP logged, no result file"}
    with pytest.raises(SystemExit):
        ts.outcome(attempts(tmp_path, [up, scored_result(11)]), tmp_path)


def test_outcome_tunnel_up_with_no_result_is_scored_all_false(tmp_path):
    up = {"run_id": "11", "tunnel_up_no_result": "TUNNEL_UP logged, no result file"}
    o = ts.outcome(attempts(tmp_path, [no_tunnel(10), up]), tmp_path)
    assert o["verdict"] == "scored" and o["scored"]["run_id"] == "11"
    assert o["scored"]["claims"] == dict.fromkeys(ts.NAMES, False)


def test_outcome_counts_every_attempt(tmp_path):
    four = [no_tunnel(10), {"run_id": "11", "no_tunnel_report": "runner never acquired"},
            no_tunnel(12), {"run_id": "13", "no_tunnel_report": "cancelled"}]  # fmt: skip
    o = ts.outcome(attempts(tmp_path, four), tmp_path)
    assert o["verdict"] == "not measured: rig unavailable" and o["scored"] is None
    o = ts.outcome(attempts(tmp_path, four[:3]), tmp_path)
    assert o["verdict"].startswith("incomplete: 3 of 4")
    with pytest.raises(SystemExit):  # a fifth attempt is past the frozen count
        ts.outcome(attempts(tmp_path, [*four, scored_result(14)]), tmp_path)
    with pytest.raises(SystemExit):
        ts.outcome({"attempts": []}, tmp_path)


@pytest.mark.parametrize(
    "bad",
    [
        [no_tunnel(11), no_tunnel(10)],  # not in dispatch order
        [no_tunnel(10), no_tunnel(10)],  # the same run twice
        [{"run_id": "10", "no_tunnel_report": "x", "tunnel_up_no_result": "y"}],
        [{"run_id": "10"}],
        [{"role": "shards", "run_id": "10", "served": []}],  # the shards job's file
        [{"role": "client", "run_id": "10", "rows": []}],  # no rows, no tunnel_error
    ],  # fmt: skip
)
def test_outcome_refuses_a_bad_list(tmp_path, bad):
    with pytest.raises(SystemExit):
        ts.outcome(attempts(tmp_path, bad), tmp_path)


def test_outcome_refuses_a_result_from_another_run(tmp_path):
    lst = attempts(tmp_path, [no_tunnel(10)])
    lst["attempts"][0]["run_id"] = "99"
    with pytest.raises(SystemExit):
        ts.outcome(lst, tmp_path)


def test_outcome_build_then_check(tmp_path):
    p = tmp_path / "attempts.json"
    p.write_text(json.dumps(attempts(tmp_path, [no_tunnel(10), scored_result(11)])))
    assert ts.main(["outcome", "build", str(p)]) == 0
    assert ts.main(["outcome", "check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["outcome"]["verdict"] = "not measured: rig unavailable"
    p.write_text(json.dumps(d))
    assert ts.main(["outcome", "check", str(p)]) == 1


def test_loadgen_s_seconds_end_before_the_trace_is_written():
    # achieved_rate = messages / seconds; the trace write (~77 ms for 2M records on a
    # hosted runner) inside seconds would cost claim 1 its 99% by itself
    src = (REPO / "src/server/loadgen_main.cpp").read_text()
    body = src.split("for (auto& t : threads) t.join();", 1)[1]
    end = body.index("auto end = Clock::now();")
    assert end < body.index("write_trace(a.trace") and end < body.index("progress.join()")
    assert body.index("double seconds = std::chrono::duration<double>(end - start)") > end


def test_the_shards_job_s_file_says_so_and_is_refused(monkeypatch, tmp_path):
    monkeypatch.setattr(cell, "tunnel", lambda a, side, info: info)
    monkeypatch.setattr(cell, "shard_role", lambda a, work: {"served": []})
    out = tmp_path / "s.json"
    argv = ["--role", "shards", "--build", str(tmp_path), "--addr-out", str(tmp_path / "a.json"),
            "--peer-file", str(tmp_path / "p.json"), "--out", str(out)]  # fmt: skip
    assert cell.main(argv) == 0
    d = json.loads(out.read_text())
    assert d["role"] == "shards"
    with pytest.raises(SystemExit):
        ts.score(d)


# Outcome PR (Verifier 3, round 2): three tests, the scorer frozen


def test_the_result_file_is_written_after_every_row(monkeypatch, tmp_path):
    """A client that dies mid-run leaves the rows it measured: scored as it is."""
    with pytest.raises(RuntimeError, match="mid-run"):
        fake_client(monkeypatch, tmp_path, [T0 - MS, T0 + 3 * S + MS], fail_at=3)
    d = json.loads((tmp_path / "c.json").read_text())
    assert len(d["rows"]) == 2 and d["role"] == "client"
    assert ts.score({**d, "tunnel": {}})["claims"]["1_sound"] is False  # 2 of 6 rows


def test_a_full_run_leaves_the_file_with_every_row(monkeypatch, tmp_path):
    d = fake_client(monkeypatch, tmp_path, [T0 - MS, T0 + 3 * S + MS])
    on_disk = json.loads((tmp_path / "c.json").read_text())
    assert on_disk["rows"] == json.loads(json.dumps(d["rows"])) and len(on_disk["rows"]) == 6


def test_a_failed_tunnel_does_not_log_tunnel_up(monkeypatch, tmp_path, capsys):
    def no_tunnel_up(a, side, info):
        info["nat"] = {"mode": "learn"}
        raise RuntimeError("no ping through the punched port")

    monkeypatch.setattr(cell, "tunnel", no_tunnel_up)
    monkeypatch.setattr(cell, "machine", lambda: {"cloud": "azure"})
    argv = ["--role", "client", "--build", str(tmp_path), "--addr-out", str(tmp_path / "a.json"),
            "--peer-file", str(tmp_path / "p.json"), "--out", str(tmp_path / "o.json"),
            "--input", str(tmp_path / "in.bin")]  # fmt: skip
    assert cell.main(argv) == 0
    out = capsys.readouterr().out
    assert "TUNNEL_UP" not in out and "tunnel never came up" in out
    d = json.loads((tmp_path / "o.json").read_text())
    assert d["rows"] == [] and d["tunnel_error"].startswith("RuntimeError: no ping")
    assert d["tunnel"] == {"nat": {"mode": "learn"}}


def test_outcome_records_a_scored_run_whose_claims_are_not_all_true():
    """The committed attempt (run 51688010696): claim 1 met, claims 2 to 5 not met."""
    base = REPO / "bench" / "results"
    lst = json.loads((base / "multihost-trace-attempts-20261224.json").read_text())
    o = ts.outcome(lst, base)
    assert o["verdict"] == "scored" and o["scored"]["run_id"] == 51688010696
    assert o["scored"]["claims"] == {
        "1_sound": True,
        "2_b1_idle100_le_5ms": False,
        "3_b2_concurrent_le_5ms": False,
        "4_b3_steady_le_5ms": False,
        "5_diagnostic_first_ge_3x_steady": False,
    }
    d = json.loads((base / "multihost-trace-gha-51688010696-20261224.json").read_text())
    assert o["scored"]["claims"] == ts.score(d)["claims"] == d["scored"]["claims"]
    assert lst["outcome"] == json.loads(json.dumps(o))
    assert d["commit"] == "cab892febd199fd51f6884e8b0e8ad385e8fe31f"


def test_outcome_copies_a_mixed_score_claim_for_claim(tmp_path):
    r = scored_result(20)
    r["rows"][0]["trace"]["steady_rtt"]["p99_ns"] += 10 * MS  # one row's steady tail
    want = ts.score(r)["claims"]
    assert want["1_sound"] and not all(want.values())
    o = ts.outcome(attempts(tmp_path, [no_tunnel(19), r]), tmp_path)
    assert o["scored"] == {"run_id": "20", "claims": want}


# The README's figures for the 2026-12-24 rerun (Verifier 3, at the outcome)

NEW = "bench/results/multihost-trace-gha-51688010696-20261224.json"
OLD = "bench/results/multihost-cell-gha-50137987544-20261217.json"


def _manifest():
    return json.loads((REPO / "readme-numbers.json").read_text())


def test_the_0_19_under_declaration_is_bound_to_the_negative_value(tmp_path):
    """'from 0.19 ms under' is declared with scale -1: a sign flip in the result fails."""
    from exchange_tools import readme_check

    ctx = "0.19 ms under to 2.09 ms over"
    ents = [e for e in _manifest()["measured"] if e["context"] == ctx]
    assert {e["number"]: e.get("scale", 1.0) for e in ents} == {"0.19": -1, "2.09": 1.0}
    man = {"measured": ents, "literal": []}
    text = f"after the first 2 s, from {ctx} the concurrent probe"
    text = text.replace("2 s", "two seconds")
    d = json.loads((REPO / NEW).read_text())
    assert d["scored"]["rows"][2]["added_ms"]["b3_steady"] < 0
    (tmp_path / "bench" / "results").mkdir(parents=True)
    (tmp_path / NEW).write_text(json.dumps(d))
    assert readme_check.check_numbers(text, man, tmp_path) == []
    d["scored"]["rows"][2]["added_ms"]["b3_steady"] *= -1
    (tmp_path / NEW).write_text(json.dumps(d))
    errs = readme_check.check_numbers(text, man, tmp_path)
    assert len(errs) == 1 and "measured '0.19'" in errs[0] and "b3_steady" in errs[0]


def test_each_run_s_figures_stay_on_its_side_of_the_rerun_line():
    """The cross-host row quotes both runs (the 'another pair of runners' label lets the
    paragraph hold three CPU models): every declared figure from the 12-17 file sits
    before 'Rerun on 2026-12-24', every one from the 12-24 file after it, and the
    rerun paragraph holds 12-24 figures only."""
    import re

    readme = (REPO / "README.md").read_text()
    row = next(ln for ln in readme.splitlines() if "Rerun on 2026-12-24 on another pair" in ln)
    before, after = row.split("Rerun on 2026-12-24 on another pair", 1)
    flat = re.sub(r"\s+", " ", readme)
    start = flat.index("**Rerun with exact quantiles on another pair of runners, 2026-12-24")
    para = flat[start : flat.index("- Prediction (claim 1 of 5 held)", start)]
    seen = {OLD: 0, NEW: 0}
    for e in _manifest()["measured"]:
        if e["file"] not in seen:
            continue
        ctx = re.sub(r"\s+", " ", e["context"])
        if e["file"] == OLD and ctx in row:
            assert ctx in before and ctx not in after, ctx
            seen[OLD] += 1
        if e["file"] == NEW and (ctx in row or ctx in para):
            assert ctx not in before, ctx
            seen[NEW] += 1
        if e["file"] == OLD:
            assert ctx not in para, ctx
    assert seen[OLD] >= 5 and seen[NEW] >= 15


def test_check_passes_on_the_committed_result_and_attempts(tmp_path):
    """The committed files are what the frozen scorer builds: `check` (and `outcome check`)
    read 0 on them, and an edit of a stored figure, such as a sign flip, reads 1."""
    base = REPO / "bench" / "results"
    assert ts.main(["check", str(REPO / NEW)]) == 0
    assert ts.main(["outcome", "check", str(base / "multihost-trace-attempts-20261224.json")]) == 0
    d = json.loads((REPO / NEW).read_text())
    d["scored"]["ranges_ms"]["added_b3_steady"][0] *= -1
    p = tmp_path / "flipped.json"
    p.write_text(json.dumps(d))
    assert ts.main(["check", str(p)]) == 1
