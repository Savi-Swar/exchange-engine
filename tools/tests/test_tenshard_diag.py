"""The 10-shard tail diagnosis (scripts/tenshard_diag.py, plan
bench/predictions/2026-12-24-tenshard-diag.md; exploratory, not scored).

Hand-built traces check the join (request -> the shard's Batch by symbol and tag), that
the three segments add up to the RTT, the episodes and the plan's labels and verdicts.
A short live run (Linux, gRPC build) checks the shard's trace on a real round: every
request joined, log writes and flushes recorded, the replay identical.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys

import numpy as np
import pytest
from test_replication import REPO

sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "tenshard_diag", REPO / "scripts" / "tenshard_diag.py"
)
td = importlib.util.module_from_spec(spec)
sys.modules["tenshard_diag"] = td
spec.loader.exec_module(td)
import order_trace_report as otr  # noqa: E402

BUILD = REPO / "build"
SERVER = BUILD / "src" / "server" / "exchange_server"
MS = 1_000_000
START = 10_000 * MS


def server_recs(recs):
    a = np.zeros(len(recs), otr.SERVER_DT)
    for k, (kind, sym, idx, seq, t) in enumerate(recs):
        a[k] = (kind, 0, 0, sym, idx, seq, tuple(t) + (0,) * (5 - len(t)))
    return a


def client_recs(recs):
    return np.array([(s, 0, q, t0, t1) for s, q, t0, t1 in recs], otr.CLIENT_DT)


def steady_round(n=1000, gap=MS, slow=(), flush_at=()):
    """n requests on symbol 1, one per gap from START, each alone in a batch: read 10 us
    after the send, applied 5 us later, sent 5 us after that, answered 10 us later.
    `slow` maps request index -> extra ns it waited before the worker read it.
    `flush_at`: (release time, hold) of LogFlush records."""
    cl, sv = [], []
    for i in range(n):
        sent = START + i * gap
        extra = dict(slow).get(i, 0)
        t_recv = sent + 10_000 + extra
        t_app, t_send = t_recv + 5_000, t_recv + 10_000
        cl.append((1, i, sent, t_send + 10_000))
        sv.append((td.KIND_BATCH, 1, 1, i, (t_recv - 1_000, t_recv, t_app, t_send, 0)))
    for rel, hold in flush_at:
        sv.append((td.KIND_LOGFLUSH, 0, 0, 0, (rel - hold - 100, rel - hold, rel - 50, rel)))
    return client_recs(cl), server_recs(sv)


def intervals(n_ms=1000, run=1.0, wait=0.0, steal=0.0, same=False, at=None):
    """10 ms sampler intervals from START; `at` (ms0, ms1, overrides) changes a stretch."""
    out = []
    for k in range(n_ms // 10):
        iv = {
            "mid": START + k * 10 * MS + 5 * MS,
            "dt": 10 * MS,
            td.WORKER: {"run": run, "wait": wait, "cpu": 0},
            td.SENDER: {"run": 1.0, "wait": 0.0, "cpu": 1 if same else 2},
            td.READER: {"run": 0.1, "wait": 0.0, "cpu": 3},
            "steal": steal,
            "same_core_sender": same,
        }
        if at and at[0] <= k * 10 < at[1]:
            o = at[2]
            iv[td.WORKER] = {**iv[td.WORKER], **{x: o[x] for x in ("run", "wait") if x in o}}
            if "steal" in o:
                iv["steal"] = o["steal"]
            if "same" in o:
                iv["same_core_sender"] = o["same"]
                iv[td.SENDER]["cpu"] = 1 if o["same"] else 2
        out.append(iv)
    return out


def test_cpulist_and_pinning():
    assert td.parse_cpulist("0-1,4\n") == (0, 1, 4)
    smt = {0: (0, 1), 1: (0, 1), 2: (2, 3), 3: (2, 3)}
    assert td.pin_sets(smt) == ([0], [2, 3])  # the worker's sibling is left to others
    flat = {c: (c,) for c in range(4)}
    assert td.pin_sets(flat) == ([0], [1])
    assert td.pin_sets({0: (0,)}) == ([0], [0])


def test_segments_add_up_to_the_rtt_and_an_unbatched_request_is_not_joined():
    cl, sv = steady_round(n=100)
    sv = sv[sv["seq"] != 50]  # request 50's batch is missing
    red = td.reduce(cl, sv, intervals(), START, 1000, 0.1)
    assert red["requests"] == 100 and red["joined"] == 99
    assert red["rtt"]["p50_us"] == 30.0
    seg = red["segments"]
    assert seg["wait_in"]["p50_us"] == 10.0
    assert seg["pass"]["p50_us"] == 10.0
    assert seg["wait_out"]["p50_us"] == 10.0
    assert sum(red["tail_shares"].values()) == pytest.approx(1.0, abs=1e-3)
    assert red["batches"]["count"] == 99 and red["batches"]["requests_mean"] == 1.0


def test_a_stall_before_the_read_is_a_shard_queue_episode_after_a_long_flush():
    # requests 500..539 wait up to 40 ms before the worker reads them (a 40 ms stall at
    # 500 ms, drained by 540 ms); a flush held the lock 3 ms, released at 498 ms
    slow = [(i, (540 - i) * MS) for i in range(500, 540)]
    cl, sv = steady_round(
        slow=slow, flush_at=[(START + 498 * MS, 3 * MS), (START + 298 * MS, 200_000)]
    )
    red = td.reduce(cl, sv, intervals(), START, 1000, 1.0)
    assert red["tail_shares"]["wait_in"] > 0.9
    assert td.segment(red["tail_shares"]) == "shard_queue"
    (ep,) = red["episodes"]
    assert ep["start_ms"] == 500 and ep["peak_rtt_us"] == 40_030
    assert ep["input_position"] == 500
    assert ep["weight"] == pytest.approx(1.0)
    assert ep["flush_hold_us"] == 3000 and ep["flush_release_to_start_ms"] == 2.0
    assert td.label(ep, 0.0) == "flush"
    assert red["flushes"]["count"] == 2
    assert red["series"]["rtt_max_us"][50] == 40_030


def test_labels_in_the_plans_order():
    base = {"flush_hold_us": 0, "log_write_max_us": 0, "worker_run": 1.0, "worker_wait": 0.0,
            "steal": 0.0, "same_core_sender": 0.0}  # fmt: skip
    assert td.label(base, 0.0) == "unattributed_on_cpu"
    assert td.label({**base, "flush_hold_us": 1500, "flush_release_to_start_ms": 11}, 0) != "flush"
    assert td.label({**base, "flush_hold_us": 1500, "flush_release_to_start_ms": 10}, 0) == "flush"
    assert td.label({**base, "log_write_max_us": 1000}, 0.0) == "log_write"
    assert td.label({**base, "worker_run": 0.7, "worker_wait": 0.2}, 0.0) == "preempted"
    assert td.label({**base, "worker_run": 0.7, "worker_wait": 0.05}, 0.0) == "blocked"
    assert td.label({**base, "steal": 0.1}, 0.0) == "steal"
    assert td.label({**base, "same_core_sender": 0.5}, 0.19) == "placement"
    assert td.label({**base, "same_core_sender": 0.5}, 0.2) != "placement"  # placed so anyway
    assert td.label({**base, "input_matched": True}, 0.0) == "input_state"
    assert td.label({**base, "worker_run": 0.9}, 0.0) == "unlabelled"


def test_sampler_values_reach_the_episode():
    slow = [(i, (540 - i) * MS) for i in range(500, 540)]
    cl, sv = steady_round(slow=slow)
    iv = intervals(at=(450, 560, {"steal": 0.3, "same": True}))
    red = td.reduce(cl, sv, iv, START, 1000, 1.0)
    (ep,) = red["episodes"]
    assert ep["steal"] == pytest.approx(0.3)
    assert ep["same_core_sender"] == 1.0
    assert red["same_core_sender_outside_episodes"] < 0.2
    assert td.label(ep, red["same_core_sender_outside_episodes"]) == "steal"


def made_job(cause="flush", p99=50_000.0, short_p99=50_000.0, nolog=50_000.0, pinned=50_000.0):
    def row(name, p, eps=(), shares=None):
        red = {
            "rtt": {"p99_us": p},
            "episodes": list(eps),
            "same_core_sender_outside_episodes": 0.0,
        }
        if shares:
            red["tail_shares"] = shares
        return {"name": name, "reduced": red}

    ep = {"start_ms": 100, "input_position": 100_000, "weight": 1.0, "worker_run": 1.0,
          "worker_wait": 0.0, "steal": 0.0, "same_core_sender": 0.0, "flush_hold_us": 0,
          "log_write_max_us": 0}  # fmt: skip
    if cause == "flush":
        ep.update(flush_hold_us=2000, flush_release_to_start_ms=1.0)
    sh = {"wait_in": 0.8, "pass": 0.1, "wait_out": 0.1}
    return {
        "rounds": [
            row("r1m", p99, [ep], sh),
            row("r1m-short", short_p99, [ep], sh),
            row("r1.25m", p99, [ep], sh),
            row("r1m-nolog", nolog),
            row("r1m-pinned", pinned),
            row("r1m-untraced", p99, [ep]),
            row("r0.75m", 1500.0),
            row("r0.5m", 900.0),
        ]
    }


def test_verdicts_on_a_made_up_job():
    v = td.verdicts(made_job())
    assert v["segment"] == "shard_queue" and v["cause"] == "flush"
    assert v["logs_arm"] == "not_implicated" and v["placement_arm"] == "not_implicated"
    assert v["trace_perturbs"] is False
    assert v["other_loads"]["r0.75m"]["under_2ms"] is True
    v2 = td.verdicts(made_job(cause="none", nolog=20_000.0, pinned=110_000.0))
    assert v2["cause"] == "unattributed_on_cpu"
    assert v2["logs_arm"] == "implicated" and v2["placement_arm"] == "worse"
    # input/state needs round 2's p99 at most half of round 1's and a match in round 6
    v3 = td.verdicts(made_job(cause="none", short_p99=20_000.0))
    assert v3["label_weights"]["input_state"] == pytest.approx(1 / 3, abs=1e-3)


def arms_job(buf, reserve, both, pos=1_640_000):
    ep = {"start_ms": 1640, "input_position": pos, "weight": 0.75}
    far = {"start_ms": 500, "input_position": 500_000, "weight": 0.25}

    def row(name, p, eps=()):
        return {"name": name, "reduced": {"rtt": {"p99_us": p}, "episodes": list(eps)}}

    return {
        "rounds": [
            row("r1m", 100_000.0, [ep, far]),
            row("r1m-buf1m", buf, [ep, far]),
            row("r1m-reserve", reserve, [far]),
            row("r1m-both", both),
        ]
    }


def test_the_separation_arms_read_against_the_same_jobs_r1m():
    v = td.verdicts(arms_job(buf=90_000.0, reserve=30_000.0, both=50_000.0))
    assert v["buf1m_arm"] == "not_implicated" and v["buf1m_arm_p99_ratio"] == 0.9
    assert v["reserve_arm"] == "implicated" and v["both_arm"] == "implicated"
    # 1,640,000 is within 5% of the first growth position (1,634,000); 500,000 is not
    assert v["growth_weight"] == {"r1m": 0.75, "r1m-buf1m": 0.75, "r1m-reserve": 0.0,
                                  "r1m-both": 0.0}  # fmt: skip
    assert td.verdicts(arms_job(250_000.0, 100_000.0, 100_000.0))["buf1m_arm"] == "worse"
    far = td.verdicts(arms_job(1.0, 1.0, 1.0, pos=1_800_000))["growth_weight"]["r1m"]
    assert far == 0.0
    # the arm set's rounds: r1m, then the three arms; the plan set has no arm
    names = [r["name"] for r in td.ROUNDS if r["name"] == "r1m" or r["group"] == "arms"]
    assert names == ["r1m", "r1m-buf1m", "r1m-reserve", "r1m-both"]
    assert all(r["extra"] == [] for r in td.ROUNDS if r["group"] == "plan")
    # agreement counts only the jobs that have the key: plan jobs have no arm verdict
    jobs = {"p": {"verdicts": td.verdicts(made_job())}}
    for k in range(3):
        jobs[f"a{k}"] = {"verdicts": td.verdicts(arms_job(90_000.0, 30_000.0, 50_000.0))}
    jobs["a2"]["verdicts"]["reserve_arm"] = "not_implicated"
    agreed = td.agree(jobs)
    assert agreed["reserve_arm"] == "implicated" and agreed["buf1m_arm"] == "not_implicated"
    # and within each CPU model: two 9V74 jobs agree, the lone 7763 job stands alone
    for k, m in (("a0", "9V74"), ("a1", "7763"), ("a2", "9V74")):
        jobs[k]["cpu_model"] = m
    jobs["a2"]["verdicts"]["reserve_arm"] = "implicated"
    by = td.agree_by_model({k: v for k, v in jobs.items() if k != "p"})
    assert by["9V74"]["jobs"] == ["a0", "a2"] and by["9V74"]["agree"]["reserve_arm"] == "implicated"
    assert by["7763"]["agree"]["reserve_arm"] == "mixed"  # one job is not two


def test_two_of_three_jobs_must_agree():
    jobs = {str(k): {"verdicts": td.verdicts(made_job())} for k in range(3)}
    assert td.agree(jobs)["cause"] == "flush"
    jobs["1"]["verdicts"]["cause"] = "steal"
    assert td.agree(jobs)["cause"] == "flush"
    jobs["2"]["verdicts"]["cause"] = "placement"
    assert td.agree(jobs)["cause"] == "mixed"


def test_coarse_series_keeps_maxima_and_sums_counts():
    s = {"bin_ms": 10, "count": [1, 2, 3, 4, 5, 6], "rtt_max_us": [1, 9, 2, 3, 4, 5],
         "worker_run": [1.0, None, 0.5, 1.0, 1.0, None],
         "worker_cpu": [0, 0, 1, 1, 3, 2]}  # fmt: skip
    c = td.coarse(s, factor=5)
    assert c["bin_ms"] == 50 and c["count"] == [15, 6] and c["rtt_max_us"] == [9, 5]
    assert c["worker_run"] == [0.875, None] and c["worker_cpu"] == [3, 2]


def test_build_and_check_catch_an_edited_verdict(tmp_path):
    for k in range(3):
        (tmp_path / f"j{k}.json").write_text(json.dumps(made_job()))
    out = tmp_path / "out.json"
    args = ["build", str(out), "--commit", "abc"]
    for k in range(3):
        args += ["--run-id", f"{k}={tmp_path / f'j{k}.json'}"]
    assert td.main(args) == 0
    assert td.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    assert doc["agree_by_model"]["unknown"]["jobs"] == ["0", "1", "2"]
    assert td.main(args + ["--job-commit", "1=def"]) == 0
    assert json.loads(out.read_text())["jobs"]["1"]["commit"] == "def"
    doc = json.loads(out.read_text())
    assert doc["scored"] is False and doc["agree"]["cause"] == "flush"
    doc["jobs"]["0"]["verdicts"]["cause"] = "steal"
    out.write_text(json.dumps(doc))
    assert td.main(["check", str(out)]) == 1


@pytest.mark.skipif(
    not SERVER.exists() or not sys.platform.startswith("linux"),
    reason="needs the gRPC build and Linux (/proc, schedstat, taskset)",
)
def test_live_rounds_join_every_request_and_record_the_logs(tmp_path):
    flow = tmp_path / "flow.bin"
    subprocess.run(
        ["uv", "run", "gen-flow", str(flow), "-n", "60000", "-k", "8", "-s", "1"],
        cwd=REPO / "tools", check=True, capture_output=True,
    )  # fmt: skip
    out = tmp_path / "job.json"
    rc = td.main(
        ["run", "--build", str(BUILD), "--input", str(flow), "--out", str(out),
         "--work", str(tmp_path / "w"), "--only", "r1m,r1m-pinned,r1m-untraced,r1m-both",
         "--scale", "0.005"]
    )  # fmt: skip
    assert rc == 0
    doc = json.loads(out.read_text())
    assert doc["partial"] is False and doc["topology"]["siblings"]
    rows = {r["name"]: r for r in doc["rounds"]}
    for name, r in rows.items():
        assert r["loadgen_rc"] == 0, (name, r["loadgen_stderr_tail"])
        assert r["replay"]["identical"], name
        assert r["reduced"]["requests"] == r["count"] == 50_000
        assert r["samples"] > 0
    traced = rows["r1m"]["reduced"]
    assert traced["joined"] == 50_000
    # the stdio buffer glibc really allocates (it ignores setvbuf's size with a null
    # buffer): every write() it makes is a record, at least one per buffer of input
    lw = traced["log_writes"]
    assert lw["buffer_bytes"] and lw["count"] >= 50_000 * 48 // lw["buffer_bytes"]
    assert rows["r1m"]["server_trace"]["dropped"] == 0
    assert "joined" not in rows["r1m-untraced"]["reduced"]  # no shard trace there
    assert rows["r1m-pinned"]["pinned"]["shard"] and rows["r1m-pinned"]["pinned"]["loadgen"]
    assert not list((tmp_path / "w").glob("*/lg-trace.bin"))  # per-request files deleted
    # flags off by default: r1m runs no extra flag, its logs keep glibc's own buffer
    # (st_blksize of the log's file system, not a size the server chose) and replay
    # byte-identical (asserted for every logged round above, r1m-both included: the
    # pre-reserve and the supplied buffer leave the event log unchanged)
    assert rows["r1m"]["extra"] == [] and rows["r1m-both"]["replay"]["identical"]
    assert lw["buffer_bytes"] == os.stat(tmp_path).st_blksize
    # the arm's supplied buffer is the size asked for: 2.4 MB of input, flushed at most
    # once in the round, fills 1 MiB at least once
    both = rows["r1m-both"]
    assert both["extra"] == ["--log-buffer-bytes", "1048576", "--initial-orders", "524288"]
    assert both["reduced"]["log_writes"]["buffer_bytes"] == 1 << 20
    assert both["reduced"]["log_writes"]["count"] >= 1
