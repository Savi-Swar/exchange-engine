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
from pathlib import Path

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
    for k, (kind, sym, idx, seq, t, *typ) in enumerate(recs):  # typ: a LogWrite's log
        a[k] = (kind, typ[0] if typ else 0, 0, sym, idx, seq, tuple(t) + (0,) * (5 - len(t)))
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


def made_ep(cause, weight=1.0):
    """An episode whose rule-2 label is cause ("none": on CPU throughout, unattributed)."""
    ep = {"start_ms": 100, "input_position": 100_000, "weight": weight, "worker_run": 1.0,
          "worker_wait": 0.0, "steal": 0.0, "same_core_sender": 0.0, "flush_hold_us": 0,
          "log_write_max_us": 0}  # fmt: skip
    if cause == "flush":
        ep.update(flush_hold_us=2000, flush_release_to_start_ms=1.0)
    elif cause == "log_write":
        ep.update(log_write_max_us=2000)
    elif cause == "steal":
        ep.update(steal=0.2)
    return ep


def made_eps(cause):
    """A round's episodes: "several" is half flush, half steal; "quiet" has none."""
    if cause == "several":
        return [made_ep("flush", 0.5), made_ep("steal", 0.5)]
    return [] if cause == "quiet" else [made_ep(cause)]


SHARES = {
    "shard_queue": {"wait_in": 0.8, "pass": 0.1, "wait_out": 0.1},
    "batch": {"wait_in": 0.1, "pass": 0.8, "wait_out": 0.1},
    "mixed": {"wait_in": 0.4, "pass": 0.3, "wait_out": 0.3},
}


def made_job(
    cause="flush", p99=50_000.0, short_p99=50_000.0, nolog=50_000.0, pinned=50_000.0,
    seg="shard_queue",
):  # fmt: skip
    def row(name, p, eps=(), shares=None):
        red = {
            "rtt": {"p99_us": p},
            "episodes": list(eps),
            "same_core_sender_outside_episodes": 0.0,
        }
        if shares:
            red["tail_shares"] = shares
        return {"name": name, "reduced": red}

    eps, sh = made_eps(cause), SHARES[seg]
    return {
        "set": "plan",
        "rounds": [
            row("r1m", p99, eps, sh),
            row("r1m-short", short_p99, eps, sh),
            row("r1.25m", p99, eps, sh),
            row("r1m-nolog", nolog),
            row("r1m-pinned", pinned),
            row("r1m-untraced", p99, eps),
            row("r0.75m", 1500.0),
            row("r0.5m", 900.0),
        ],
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


# what each round of an arm job shows when its flags took effect: the books' reserve as
# the server reads it back, and each log's stdio buffer (4096: glibc's own on ext4)
DEFAULT_RES, ARM_RES = (
    {"orders": 65_536, "id_slots": 131_072},
    {"orders": 524_288, "id_slots": 1_048_576},
)
ARM_RECORDS = {
    "r1m": (DEFAULT_RES, 4096),
    "r1m-buf1m": (DEFAULT_RES, 1_048_576),
    "r1m-reserve": (ARM_RES, 4096),
    "r1m-both": (ARM_RES, 1_048_576),
}


def arms_job(buf, reserve, both, pos=1_640_000, r1m_cause=None, r1m_seg="shard_queue"):
    """An arm job; r1m_cause gives its r1m round tail shares and that cause (an arm job's
    r1m is a core round, so it gets a segment and a cause it must not vote with)."""
    ep = {"start_ms": 1640, "input_position": pos, "weight": 0.75}
    far = {"start_ms": 500, "input_position": 500_000, "weight": 0.25}

    def row(name, p, eps=()):
        res, buf = ARM_RECORDS[name]
        return {
            "name": name,
            "book_reserve": dict(res),
            "reduced": {
                "rtt": {"p99_us": p},
                "episodes": list(eps),
                "log_writes": {"buffer_bytes_by_type": {"input": buf, "events": buf}},
            },
        }

    r1m = row("r1m", 100_000.0, [ep, far])
    if r1m_cause is not None:
        r1m["reduced"].update(episodes=made_eps(r1m_cause), tail_shares=SHARES[r1m_seg],
                              same_core_sender_outside_episodes=0.0)  # fmt: skip
    return {
        "set": "arms",
        "rounds": [
            r1m,
            row("r1m-buf1m", buf, [ep, far]),
            row("r1m-reserve", reserve, [far]),
            row("r1m-both", both),
        ],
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
    # the arm verdicts are voted on by the arm jobs only
    jobs = {"p": {"set": "plan", "verdicts": td.verdicts(made_job())}}
    for k in range(3):
        jobs[f"a{k}"] = {
            "set": "arms",
            "verdicts": td.verdicts(arms_job(90_000.0, 30_000.0, 50_000.0)),
        }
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
    jobs = {str(k): {"set": "plan", "verdicts": td.verdicts(made_job())} for k in range(3)}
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


def six(tmp_path, out, plan=None, arms=None):
    """build's arguments for three plan jobs (run ids 0 to 2) and three arm jobs (a0 to a2)
    written to tmp_path."""
    plan = plan or [made_job() for _ in range(3)]
    arms = arms or [arms_job(90_000.0, 30_000.0, 50_000.0) for _ in range(3)]
    args = ["build", str(out), "--commit", "abc"]
    for n, (rid, j) in enumerate(
        [(str(k), j) for k, j in enumerate(plan)] + [(f"a{k}", j) for k, j in enumerate(arms)]
    ):
        j = json.loads(json.dumps(j))
        for r in j.get("rounds") or []:
            r.setdefault("wall_s", 10.0 + n / 1000)  # six real jobs never match exactly
        f = tmp_path / f"j{rid}.json"
        f.write_text(json.dumps(j))
        args += ["--run-id", f"{rid}={f}"]
    return args


def test_build_refuses_one_job_twice_and_a_label_that_disagrees_with_its_rounds(tmp_path, capsys):
    out = tmp_path / "out.json"
    args = six(tmp_path, out)
    assert td.main(args) == 0
    capsys.readouterr()

    def refused(argv, *why):
        assert td.main(argv) == 2
        text = capsys.readouterr().out
        assert text.startswith("build: refused: ") and all(w in text for w in why), text

    # the same file under two run ids (a third plan job left out so the count still holds)
    paths = dict(a.split("=", 1) for a in args if "=" in a)
    head = args[: args.index("--run-id")]
    without2 = head + [
        x for rid, p in paths.items() if rid != "2" for x in ("--run-id", f"{rid}={p}")
    ]
    dup = without2 + ["--run-id", f"2={paths['0']}"]
    refused(dup, f"{paths['0']} given for runs 0 and 2", "jobs 0 and 2 hold the same rounds")
    # the same content at another path
    copy = tmp_path / "copy.json"
    copy.write_text(Path(paths["0"]).read_text())
    refused(without2 + ["--run-id", f"2={copy}"],
            "jobs 0 and 2 hold the same rounds")  # fmt: skip
    # a run id given twice
    refused(args + ["--run-id", f"0={paths['1']}"], "run id 0 given twice")
    # one plan and one arm label swapped: each set would still count three jobs
    for rid, other in (("0", "plan"), ("a0", "arms")):
        j = json.loads(Path(paths[rid]).read_text())
        j["set"] = "arms" if other == "plan" else "plan"
        Path(paths[rid]).write_text(json.dumps(j))
    refused(args, "job 0 is labelled arms but holds rounds ['r1m', 'r1m-short'",
            "job a0 is labelled plan but holds rounds ['r1m', 'r1m-buf1m'")  # fmt: skip
    # check refuses the same in a built file
    assert td.main(six(tmp_path, out)) == 0
    doc = json.loads(out.read_text())
    doc["jobs"]["0"]["set"], doc["jobs"]["a0"]["set"] = "arms", "plan"
    out.write_text(json.dumps(doc))
    capsys.readouterr()
    assert td.main(["check", str(out)]) == 1
    text = capsys.readouterr().out
    assert "job 0 is labelled arms" in text and "job a0 is labelled plan" in text, text


def test_build_and_check_catch_an_edited_verdict(tmp_path):
    out = tmp_path / "out.json"
    args = six(tmp_path, out)
    assert td.main(args) == 0
    assert td.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    assert doc["agree_by_model"]["unknown"]["jobs"] == ["0", "1", "2", "a0", "a1", "a2"]
    assert td.main(args + ["--job-commit", "1=def"]) == 0
    assert json.loads(out.read_text())["jobs"]["1"]["commit"] == "def"
    doc = json.loads(out.read_text())
    assert doc["scored"] is False and doc["agree"]["cause"] == "flush"
    doc["jobs"]["0"]["verdicts"]["cause"] = "steal"
    out.write_text(json.dumps(doc))
    assert td.main(["check", str(out)]) == 1


# Each live round: 1M/s x 10 s x LIVE_SCALE = LIVE_N messages, 48 B each into the input
# log. A LogWrite record (traced_fwrite) is made only when a write does not fit in the
# log's buffer, and it carries the buffer's size; a log whose buffer never fills between
# two flushes leaves no record (None), and rule 7 voids a 1 MiB arm. The main loop
# flushes at least 200 ms apart, so k flushes inside a round cut its input into k + 1
# parts, and one part fills 1 MiB whenever the round has more than (k + 1) MiB of input.
# 100,000 messages = 4.8 MB (4.58 MiB) survive up to three flushes inside the round; a
# fourth needs the round, offered in 100 ms, to spread past 600 ms. 50,000 (2.4 MB, the
# earlier scale) survived one: two need only 200 ms. That is the inferred cause of the one
# failure in 76 Linux runs that should pass; no failure text was kept.
LIVE_SCALE, LIVE_N = 0.01, 100_000


@pytest.mark.skipif(
    not SERVER.exists() or not sys.platform.startswith("linux"),
    reason="needs the gRPC build and Linux (/proc, schedstat, taskset)",
)
def test_live_rounds_join_every_request_and_record_the_logs(tmp_path):
    assert int(1_000_000 * 10.0 * LIVE_SCALE) == LIVE_N and LIVE_N * 48 > 4 * (1 << 20)
    flow = tmp_path / "flow.bin"
    subprocess.run(
        ["uv", "run", "gen-flow", str(flow), "-n", "120000", "-k", "8", "-s", "1"],
        cwd=REPO / "tools", check=True, capture_output=True,
    )  # fmt: skip
    out = tmp_path / "job.json"
    rc = td.main(
        ["run", "--build", str(BUILD), "--input", str(flow), "--out", str(out),
         "--work", str(tmp_path / "w"), "--only",
         "r1m,r1m-pinned,r1m-untraced,r1m-buf1m,r1m-reserve,r1m-both",
         "--scale", str(LIVE_SCALE)]
    )  # fmt: skip
    assert rc == 0
    doc = json.loads(out.read_text())
    assert doc["partial"] is False and doc["topology"]["siblings"]
    rows = {r["name"]: r for r in doc["rounds"]}
    for name, r in rows.items():
        assert r["loadgen_rc"] == 0, (name, r["loadgen_stderr_tail"])
        assert r["replay"]["identical"], name
        assert r["reduced"]["requests"] == r["count"] == LIVE_N
        assert r["samples"] > 0
    traced = rows["r1m"]["reduced"]
    assert traced["joined"] == LIVE_N
    # the stdio buffer glibc really allocates (it ignores setvbuf's size with a null
    # buffer): every write() it makes is a record, at least one per buffer of input
    lw = traced["log_writes"]
    assert lw["buffer_bytes"] and lw["count"] >= LIVE_N * 48 // lw["buffer_bytes"]
    assert rows["r1m"]["server_trace"]["dropped"] == 0
    assert "joined" not in rows["r1m-untraced"]["reduced"]  # no shard trace there
    assert rows["r1m-pinned"]["pinned"]["shard"] and rows["r1m-pinned"]["pinned"]["loadgen"]
    assert not list((tmp_path / "w").glob("*/lg-trace.bin"))  # per-request files deleted
    # flags off by default: r1m runs no extra flag, its logs keep glibc's own buffer
    # (st_blksize of the log's file system, not a size the server chose) and replay
    # byte-identical (asserted for every logged round above, r1m-both included: the
    # pre-reserve and the supplied buffer leave the event log unchanged)
    assert rows["r1m"]["extra"] == [] and rows["r1m-both"]["replay"]["identical"]
    blk = os.stat(tmp_path).st_blksize
    assert lw["buffer_bytes_by_type"] == {"input": blk, "events": blk}
    # the arm's supplied buffer is the size asked for: 4.8 MB of input fills 1 MiB at
    # least once unless four or more flushes fall inside the round (see LIVE_N)
    both = rows["r1m-both"]
    assert both["extra"] == ["--log-buffer-bytes", "1048576", "--initial-orders", "524288"]
    assert both["reduced"]["log_writes"]["buffer_bytes_by_type"] == {
        "input": 1 << 20,
        "events": 1 << 20,
    }
    assert both["reduced"]["log_writes"]["count"] >= 1
    assert (
        "diagnosis arms: log buffer 1048576 bytes, initial orders 524288"
        in both["server_stderr_head"]
    )
    assert "diagnosis arms" not in rows["r1m"]["server_stderr_head"]
    # the books' reserves as the server read them from the books it built (not the flag
    # echoed): the reserve arm's 524,288 orders and 2^20 id slots per book, the default
    # 65,536 and 131,072 elsewhere; no line without the trace or an arm flag
    default, reserved = (
        {"orders": 1 << 16, "id_slots": 1 << 17},
        {"orders": 1 << 19, "id_slots": 1 << 20},
    )
    # so no arm is void: each arm's verdict counts (rule 7, addendum of the re-read)
    assert "void" not in doc["verdicts"]
    assert {doc["verdicts"][k] for k in ("buf1m_arm", "reserve_arm", "both_arm")} <= {
        "implicated",
        "not_implicated",
        "worse",
    }
    assert {n: r["book_reserve"] for n, r in rows.items()} == {
        "r1m": default, "r1m-pinned": default, "r1m-untraced": None,
        "r1m-buf1m": default, "r1m-reserve": reserved, "r1m-both": reserved,
    }  # fmt: skip
    assert rows["r1m-buf1m"]["reduced"]["log_writes"]["buffer_bytes_by_type"] == {
        "input": 1 << 20,
        "events": 1 << 20,
    }
    assert rows["r1m-reserve"]["reduced"]["log_writes"]["buffer_bytes_by_type"] == {
        "input": blk,
        "events": blk,
    }
    # Linux records the plan's rules read: both logs' writes (glibc's 4 KiB buffer: input
    # 48 B a message, events 48 B an event, ~1.19 events a message), each timed from
    # before its write (a 4 KiB write() takes microseconds), and the flushes (every
    # 200 ms over the server's ~4 s life before and through the round)
    bt = lw["by_type"]
    assert 0.9 * LIVE_N * 48 / 4096 <= bt["input"] <= 1.1 * LIVE_N * 48 / 4096
    assert bt["events"] >= bt["input"]
    assert lw["p50_us"] >= 0.3
    assert traced["flushes"]["count"] >= 5 and traced["flushes"]["hold"]["p50_us"] > 0
    # the round's time axis starts at loadgen's message 0 (start_steady_ns): its sends
    # spread over the round's 10 ms bins (~10,000 each), not all past its end
    assert max(traced["series"]["count"]) < 25_000
    assert traced["applies"]["p50_us"] > 0 and traced["longest_applies"]


# ---------------------------------------------------------------- pins (verifier 3, PR 186)
# Each test below fixes a definition, threshold or order that decides a label or a
# verdict: the per-request files are deleted on the runner, so none can be recomputed.


def round_of(reqs, extra_recs=(), n_bins=None):
    """Requests (sym 1) as (index, sent, wait_in, apply, wait_out) in ns; each alone in a
    batch. Returns (client, server)."""
    cl, sv = [], []
    for i, sent, w_in, app, w_out in reqs:
        t_recv = sent + w_in
        t_app = t_recv + app
        t_send = t_app + 1_000
        cl.append((1, i, sent, t_send + w_out))
        sv.append((td.KIND_BATCH, 1, 1, i, (t_recv - 500, t_recv, t_app, t_send, 0)))
    sv.extend(extra_recs)
    return client_recs(cl), server_recs(sv)


def plain(n=1000, gap=MS, slow=None, app=None, w_out=None):
    """n requests, one per gap from START: 10 us in, 5 us apply, 10 us out; `slow`,
    `app`, `w_out` map an index to its wait_in, apply or wait_out instead."""
    slow, app, w_out = slow or {}, app or {}, w_out or {}
    return [
        (i, START + i * gap, slow.get(i, 10_000), app.get(i, 5_000), w_out.get(i, 10_000))
        for i in range(n)
    ]


def flush(release, hold, want_before=100):
    """A LogFlush record (literal kind 8, as in order_trace.h)."""
    return (8, 0, 0, 0, (release - hold - want_before, release - hold, release - 50, release))


def logwrite(start, dur, buf=4096, typ=0):
    """A LogWrite record (literal kind 7) of log `typ` (0 input, 1 events)."""
    return (7, 0, 0, 0, (start, start + dur, buf), typ)


def test_each_log_reports_its_own_buffer_through_reduce():
    """Rule 7 reads buffer_bytes_by_type: each log's largest write, not the round's."""
    lws = [logwrite(START + k * MS, 5_000, buf=4096, typ=0) for k in range(5)]
    lws += [logwrite(START + k * MS, 5_000, buf=1 << 20, typ=1) for k in range(5, 8)]
    lws += [logwrite(START + 9 * MS, 5_000, buf=700, typ=1)]  # a flush's short write
    cl, sv = round_of(plain(100), lws)
    lw = td.reduce(cl, sv, intervals(), START, 1000, 0.1)["log_writes"]
    assert lw["by_type"] == {"input": 5, "events": 4}
    assert lw["buffer_bytes_by_type"] == {"input": 4096, "events": 1 << 20}
    assert lw["buffer_bytes"] == 1 << 20
    # swapped: the per-log selection follows the record's type, not its position
    swapped = [(*r[:5], 1 - r[5]) for r in lws]
    cl, sv = round_of(plain(100), swapped)
    lw = td.reduce(cl, sv, intervals(), START, 1000, 0.1)["log_writes"]
    assert lw["buffer_bytes_by_type"] == {"input": 1 << 20, "events": 4096}
    # and rule 7 voids a 1 MiB arm whose input log kept glibc's buffer
    row = {"name": "r1m-buf1m", "book_reserve": DEFAULT_RES,
           "reduced": {"log_writes": {"buffer_bytes_by_type": {"input": 4096,
                                                               "events": 1 << 20}}}}  # fmt: skip
    assert td.arm_problems(row) == ["r1m-buf1m: log buffers {'input': 4096, 'events': 1048576}"]


def test_record_kinds_match_order_trace_h():
    src = (REPO / "src/server/order_trace.h").read_text()
    for name, k in (("Batch", td.KIND_BATCH), ("LogWrite", td.KIND_LOGWRITE),
                    ("LogFlush", td.KIND_LOGFLUSH)):  # fmt: skip
        assert f"  {name} = {k}," in src
    assert (td.KIND_BATCH, td.KIND_LOGWRITE, td.KIND_LOGFLUSH) == (6, 7, 8)
    # the reducer reads records by those literal kinds
    cl, sv = round_of(plain(100), [logwrite(START, 5_000), flush(START + 50 * MS, 2 * MS),
                                   flush(START + 90 * MS, 1 * MS)])  # fmt: skip
    red = td.reduce(cl, sv, intervals(), START, 1000, 0.1)
    assert red["log_writes"]["count"] == 1 and red["flushes"]["count"] == 2


def test_log_write_and_flush_durations_read_the_right_fields():
    lws = [logwrite(START + k * MS, 5_000) for k in range(10)]
    fls = [flush(START + 50 * MS, 2 * MS, want_before=8 * MS)]
    cl, sv = round_of(plain(100), lws + fls)
    red = td.reduce(cl, sv, intervals(), START, 1000, 0.1)
    assert red["log_writes"]["p50_us"] == 5.0 and red["log_writes"]["buffer_bytes"] == 4096
    assert red["log_writes"]["by_type"] == {"input": 10, "events": 0}
    assert red["log_writes"]["buffer_bytes_by_type"] == {"input": 4096, "events": None}
    # hold: acquired to released (2 ms), not wanted to released (10 ms)
    assert red["flushes"]["hold"]["p50_us"] == 2000.0
    assert red["flushes"]["lock_wait"]["p50_us"] == 8000.0


def test_hot_means_over_2_ms_exactly():
    # one request 2.5 ms (hot), one exactly 2 ms (not hot): one episode
    reqs = plain(1000, slow={300: 2_500_000 - 16_000, 700: 2_000_000 - 16_000})
    cl, sv = round_of(reqs)
    red = td.reduce(cl, sv, intervals(), START, 1000, 1.0)
    assert [e["start_ms"] for e in red["episodes"]] == [300]
    assert red["series"]["rtt_max_us"][70] == 2000


def test_hot_bins_one_apart_are_one_episode_two_apart_are_two():
    one = td.reduce(*round_of(plain(1000, slow={500: 3 * MS, 520: 3 * MS})), intervals(),
                    START, 1000, 1.0)  # fmt: skip
    assert [(e["start_ms"], e["end_ms"]) for e in one["episodes"]] == [(500, 530)]
    two = td.reduce(*round_of(plain(1000, slow={500: 3 * MS, 530: 3 * MS})), intervals(),
                    START, 1000, 1.0)  # fmt: skip
    assert [e["start_ms"] for e in two["episodes"]] == [500, 530]


def test_onset_window_ends_with_the_peak_bin_and_input_position_is_the_start():
    # episode bins 50..53, peak at bin 51 (510..520 ms); flushes released at 515 ms
    # (in the window, hold 1.5 ms) and 525 ms (after it, hold 2.5 ms)
    reqs = plain(1000, slow={500: 3 * MS, 510: 10 * MS, 530: 3 * MS})
    fls = [flush(START + 515 * MS, 1_500_000), flush(START + 525 * MS, 2_500_000)]
    red = td.reduce(*round_of(reqs, fls), intervals(), START, 2000, 1.0)
    (ep,) = red["episodes"]
    assert (ep["start_ms"], ep["peak_ms"], ep["end_ms"]) == (500, 510, 540)
    assert ep["flush_hold_us"] == 1500
    assert ep["input_position"] == 1000  # 0.5 s x 2,000/s: the start, at the given rate


def test_flush_attaches_by_its_release_and_hold_and_reports_the_nearest_release():
    # stall at 500 ms, peak bin 50: onset window [450, 510) ms
    reqs = plain(1000, slow={i: (540 - i) * MS for i in range(500, 540)})
    fls = [
        flush(START + 498 * MS, 1_500_000),  # nearest release: 2 ms before the start
        flush(START + 470 * MS, 1_200_000),  # 30 ms before
        flush(START + 499 * MS, 500_000),  # held under 1 ms: never attached, though nearer
        flush(START + 520 * MS, 2 * MS, want_before=50 * MS),  # wanted in, released after
    ]
    (ep,) = td.reduce(*round_of(reqs, fls), intervals(), START, 1000, 1.0)["episodes"]
    assert ep["flush_hold_us"] == 1500
    assert ep["flush_release_to_start_ms"] == 2.0


def test_log_writes_attach_by_start_time_and_the_longest_counts():
    reqs = plain(1000, slow={i: (540 - i) * MS for i in range(500, 540)})
    lws = [logwrite(START + 200 * MS, 5 * MS), logwrite(START + 480 * MS, 1_200_000),
           logwrite(START + 490 * MS, 300_000)]  # fmt: skip
    (ep,) = td.reduce(*round_of(reqs, lws), intervals(), START, 1000, 1.0)["episodes"]
    assert ep["log_write_max_us"] == 1200


def test_the_tail_is_the_top_percent():
    # 10 requests waited 5 ms to be read (the top 1%); 100 more waited 1 ms for the
    # reader: the tail's segment is the read wait, not a mix
    reqs = plain(1000, slow={i: 5 * MS for i in range(10)},
                 w_out={i: 1 * MS for i in range(10, 110)})  # fmt: skip
    red = td.reduce(*round_of(reqs), intervals(), START, 1000, 1.0)
    assert red["tail_shares"]["wait_in"] > 0.95


def test_the_onset_window_is_clipped_at_the_rounds_start():
    # a hot first bin; the sampler's intervals before the round show an idle worker
    pre = [{"mid": START - k * 10 * MS + 5 * MS, "dt": 10 * MS,
            td.WORKER: {"run": 0.0, "wait": 0.0, "cpu": 0}} for k in range(1, 6)]  # fmt: skip
    red = td.reduce(*round_of(plain(1000, slow={0: 3 * MS})), pre + intervals(), START,
                    1000, 1.0)  # fmt: skip
    (ep,) = red["episodes"]
    assert ep["start_ms"] == 0 and ep["worker_run"] == 1.0
    assert td.label(ep, 0.0) == "unattributed_on_cpu"


def test_longest_applies_are_kept_with_their_input_position():
    reqs = plain(1000, app={400: 3 * MS, 700: 1 * MS}, slow={401: 3 * MS})
    red = td.reduce(*round_of(reqs), intervals(), START, 2000, 1.0)
    la = red["longest_applies"]
    assert len(la) == td.LONGEST_APPLIES == 20
    assert la[0] == {"apply_us": 3000.0, "at_ms": 400.0, "input_position": 800, "requests": 1}
    assert la[1]["apply_us"] == 1000.0 and la[1]["input_position"] == 1400
    (ep,) = red["episodes"]  # request 401 waited behind the 3 ms apply
    assert ep["apply_max_us"] == 3000.0 and ep["apply_max_input_position"] == 800


def test_label_boundaries_and_order():
    base = {"flush_hold_us": 0, "log_write_max_us": 0, "worker_run": 1.0, "worker_wait": 0.0,
            "steal": 0.0, "same_core_sender": 0.0}  # fmt: skip
    fl = {"flush_hold_us": 1000, "flush_release_to_start_ms": 10}
    assert td.label({**base, **fl}, 0.0) == "flush"  # 1 ms hold, 10 ms away: inclusive
    assert td.label({**base, **fl, "flush_hold_us": 999}, 0.0) != "flush"
    assert td.label({**base, "log_write_max_us": 999}, 0.0) != "log_write"
    assert td.label({**base, "worker_run": 0.8}, 0.0) == "unlabelled"  # < 0.8 is off CPU
    assert td.label({**base, "worker_run": 0.85}, 0.0) == "unlabelled"
    assert td.label({**base, "worker_run": 0.5, "worker_wait": 0.1}, 0.0) == "blocked"
    assert td.label({**base, "worker_run": 0.5, "worker_wait": 0.11}, 0.0) == "preempted"
    assert td.label({**base, "worker_run": 0.95}, 0.0) == "unattributed_on_cpu"
    assert td.label({**base, "steal": 0.0999}, 0.0) == "unattributed_on_cpu"
    # the plan's order: flush, log_write, off CPU, steal, placement, input, on CPU
    assert td.label({**base, **fl, "log_write_max_us": 5000}, 0.0) == "flush"
    assert td.label({**base, "worker_run": 0.5, "steal": 0.3}, 0.0) == "blocked"
    plc = {"same_core_sender": 0.5, "input_matched": True}
    assert td.label({**base, **plc}, 0.1) == "placement"
    assert td.label({**base, "steal": 0.2, **plc}, 0.1) == "steal"


def test_segment_names():
    assert td.segment({"wait_in": 0.6, "pass": 0.2, "wait_out": 0.2}) == "shard_queue"
    assert td.segment({"wait_in": 0.2, "pass": 0.2, "wait_out": 0.6}) == "reader"
    assert td.segment({"wait_in": 0.2, "pass": 0.6, "wait_out": 0.2}) == "batch"
    assert td.segment({"wait_in": 0.5, "pass": 0.0, "wait_out": 0.5}) == "mixed"


def job(rounds: dict, eps: dict | None = None, shares=None, extra=None):
    """A job from {round: p99_us}; eps maps a round to its episodes (dicts)."""
    eps = eps or {}
    sh = shares or {"wait_in": 0.8, "pass": 0.1, "wait_out": 0.1}
    out = []
    for n, p in rounds.items():
        red = {"rtt": {"p99_us": p}, "episodes": eps.get(n, []),
               "same_core_sender_outside_episodes": 0.0}  # fmt: skip
        if n in ("r1m", "r1m-short", "r1.25m") or (extra and n in extra):
            red["tail_shares"] = (extra or {}).get(n, sh)
        out.append({"name": n, "reduced": red})
    return {"rounds": out}


def ep(start_ms=100, pos=100_000, w=1.0, **kw):
    e = {"start_ms": start_ms, "input_position": pos, "weight": w, "worker_run": 1.0,
         "worker_wait": 0.0, "steal": 0.0, "same_core_sender": 0.0, "flush_hold_us": 0,
         "log_write_max_us": 0}  # fmt: skip
    e.update(kw)
    return e


P = {"r1m": 50_000.0, "r1m-short": 50_000.0, "r1.25m": 50_000.0, "r1m-nolog": 50_000.0,
     "r1m-pinned": 50_000.0, "r1m-untraced": 50_000.0}  # fmt: skip
FL = {"flush_hold_us": 2000, "flush_release_to_start_ms": 1.0}


def test_the_cause_needs_60_percent():
    # flush 0.55 of the weight in every core round, on-CPU 0.45: several
    e = [ep(w=0.55, **FL), ep(start_ms=500, pos=500_000, w=0.45)]
    v = td.verdicts(job(P, {n: e for n in ("r1m", "r1m-short", "r1.25m")}))
    assert v["label_weights"]["flush"] == pytest.approx(0.55) and v["cause"] == "several"
    e = [ep(w=0.6, **FL), ep(start_ms=500, pos=500_000, w=0.4)]
    assert td.verdicts(job(P, {n: e for n in ("r1m", "r1m-short", "r1.25m")}))["cause"] == "flush"


def test_off_cpu_labels_sum_for_the_cause_and_stay_apart():
    e = [ep(w=0.5, worker_run=0.5, worker_wait=0.3), ep(start_ms=500, w=0.5, worker_run=0.5)]
    v = td.verdicts(job(P, {n: e for n in ("r1m", "r1m-short", "r1.25m")}))
    assert v["label_weights"] == {"blocked": 0.5, "preempted": 0.5}
    assert v["cause_weights"] == {"worker_off_cpu": 1.0} and v["cause"] == "worker_off_cpu"


def test_a_core_round_with_no_episode_adds_no_weight():
    v = td.verdicts(job(P, {"r1m": [ep(**FL)]}))
    assert v["label_weights"] == {"flush": 0.3333} and v["cause"] == "several"


def test_input_state_needs_round_2_at_half_and_a_match_in_round_6():
    on = {"r1m": [ep()], "r1m-short": [ep()], "r1.25m": [ep()], "r1m-untraced": [ep()]}
    half = {**P, "r1m-short": 25_000.0}
    v = td.verdicts(job(half, on))  # at exactly half: matched; at most 1/3 (r1m only)
    assert v["label_weights"]["input_state"] == pytest.approx(1 / 3, abs=1e-3)
    assert v["cause"] == "unattributed_on_cpu"
    assert "input_state" not in td.verdicts(job({**P, "r1m-short": 35_000.0}, on))["label_weights"]
    assert "input_state" not in td.verdicts(job(P, on))["label_weights"]  # round 2 not short
    far = {**on, "r1m-untraced": [ep(pos=200_000)]}  # 100k messages away: no match
    assert "input_state" not in td.verdicts(job(half, far))["label_weights"]
    near = {**on, "r1m-untraced": [ep(pos=150_000)]}  # 50k: a match
    assert "input_state" in td.verdicts(job(half, near))["label_weights"]
    none6 = {k: v for k, v in on.items() if k != "r1m-untraced"}  # round 6 has no episode
    assert "input_state" not in td.verdicts(job(half, none6))["label_weights"]


def test_the_flush_period_reads_gaps_against_200_ms():
    e = [ep(start_ms=100), ep(start_ms=300), ep(start_ms=600)]  # gaps 200 and 300
    assert td.verdicts(job(P, {"r1m": e}))["flush_period_gaps"] == 0.5
    e = [ep(start_ms=100), ep(start_ms=319), ep(start_ms=540)]  # 219 (in), 221 (out)
    assert td.verdicts(job(P, {"r1m": e}))["flush_period_gaps"] == 0.5


def test_the_reader_rule():
    rd = {"wait_in": 0.1, "pass": 0.1, "wait_out": 0.8}
    j = job(P, shares=rd)
    for r in j["rounds"]:
        r["reduced"]["reader_at_tail"] = {"run": 0.5, "wait": 0.1}
    assert td.verdicts(j)["reader"] == "cpu_contention"
    for r in j["rounds"]:
        r["reduced"]["reader_at_tail"] = {"run": 0.5, "wait": 0.09}
    assert td.verdicts(j)["reader"] == "slow_per_answer"


def test_the_core_rounds_are_rounds_1_to_3_only():
    pinned = {"r1m-pinned": {"wait_in": 0.0, "pass": 0.0, "wait_out": 1.0}}
    v = td.verdicts(job(P, extra=pinned))
    assert v["tail_shares"]["wait_in"] == 0.8 and v["segment"] == "shard_queue"


def test_rule_4_arms_against_the_mean_of_rounds_1_and_6():
    base = {**P, "r1m": 50_000.0, "r1m-untraced": 30_000.0}  # base 40,000
    v = td.verdicts(job({**base, "r1m-nolog": 20_000.0, "r1m-pinned": 22_000.0}))
    assert v["base_p99_us"] == 40_000.0
    assert v["logs_arm"] == "implicated" and v["placement_arm"] == "not_implicated"
    v = td.verdicts(job({**base, "r1m-nolog": 28_000.0, "r1m-pinned": 80_000.0}))
    assert v["logs_arm"] == "not_implicated" and v["placement_arm"] == "worse"


def test_rule_5_both_ways():
    for r6, perturbs in ((125_000.0, True), (20_000.0, True), (26_000.0, False),
                         (99_000.0, False)):  # fmt: skip
        v = td.verdicts(job({**P, "r1m-untraced": r6}))
        assert v["trace_perturbs"] is perturbs, r6


def test_agree_covers_every_verdict_key_and_check_compares_it(tmp_path):
    jobs = {
        str(k): {"set": "plan", "verdicts": td.verdicts(made_job(nolog=20_000.0, pinned=110_000.0))}
        for k in range(3)
    }
    a = td.agree(jobs)
    assert a["logs_arm"] == "implicated" and a["placement_arm"] == "worse"
    out = tmp_path / "out.json"
    assert td.main(six(tmp_path, out)) == 0
    doc = json.loads(out.read_text())
    doc["agree"]["cause"] = "steal"
    out.write_text(json.dumps(doc))
    assert td.main(["check", str(out)]) == 1


def test_build_recomputes_verdicts_and_coarsens_the_series(tmp_path):
    j = made_job()
    j["verdicts"] = {"cause": "made up"}
    j["rounds"][0]["reduced"]["series"] = {"bin_ms": 10, "count": [1] * 10}
    out = tmp_path / "out.json"
    assert td.main(six(tmp_path, out, plan=[j, made_job(), made_job()])) == 0
    doc = json.loads(out.read_text())
    assert doc["jobs"]["0"]["verdicts"]["cause"] == "flush"
    assert doc["jobs"]["0"]["rounds"][0]["reduced"]["series"] == {"bin_ms": 50, "count": [5, 5]}


def test_the_round_table_is_the_plans():
    rows = {r["name"]: (r["rate"], r["seconds"], r["trace"], r["logs"], r["pin"], r["load"],
                        r["extra"], r["group"]) for r in td.ROUNDS}  # fmt: skip
    buf, res = ["--log-buffer-bytes", "1048576"], ["--initial-orders", "524288"]
    assert rows == {
        "r1m": (1_000_000, 10.0, True, True, False, "target", [], "plan"),
        "r1m-short": (1_000_000, 6.25, True, True, False, "target", [], "plan"),
        "r1.25m": (1_250_000, 5.0, True, True, False, "target", [], "plan"),
        "r1m-nolog": (1_000_000, 10.0, True, False, False, "target", [], "plan"),
        "r1m-pinned": (1_000_000, 10.0, True, True, True, "target", [], "plan"),
        "r1m-untraced": (1_000_000, 10.0, False, True, False, "target", [], "plan"),
        "r0.75m": (750_000, 10.0, True, True, False, "different", [], "plan"),
        "r0.5m": (500_000, 10.0, True, True, False, "different", [], "plan"),
        "r1m-buf1m": (1_000_000, 10.0, True, True, False, "target", buf, "arms"),
        "r1m-reserve": (1_000_000, 10.0, True, True, False, "target", res, "arms"),
        "r1m-both": (1_000_000, 10.0, True, True, False, "target", buf + res, "arms"),
    }
    assert [r["name"] for r in td.ROUNDS][:8] == ["r1m", "r1m-short", "r1.25m", "r1m-nolog",
        "r1m-pinned", "r1m-untraced", "r0.75m", "r0.5m"]  # fmt: skip
    assert (td.TICK_US, td.SYMBOLS, td.HOT_NS, td.BIN_NS, td.ONSET_LEAD_NS) == (
        50, 8, 2_000_000, 10_000_000, 50_000_000)  # fmt: skip
    assert (td.INPUT_MATCH, td.SHARE_DOMINANT) == (50_000, 0.6)


def test_commands_of_a_round(tmp_path):
    b, d = Path("/b"), Path("/w/r")
    rd = {r["name"]: r for r in td.ROUNDS}
    srv = td.server_cmd(b, rd["r1m"], d, 1, 2, None)
    assert srv == ["/b/src/server/exchange_server", "--port", "1", "--shard", "0", "--shards",
                   "1", "--symbols", "8", "--binary-port", "2", "--binary-threads", "1",
                   "--log-dir", "/w/r/log", "--order-trace", "--order-trace-file",
                   "/w/r/srv-trace.bin", "--initial-orders", "65536"]  # fmt: skip
    # the study's own reserve on every round (the server's id map starts at 1,024 without
    # the flag since 2026-12-30), and a round's own reserve after it, so that one wins
    reserve = td.server_cmd(b, rd["r1m-reserve"], d, 1, 2, None)
    assert reserve[-4:] == ["--initial-orders", "65536", "--initial-orders", "524288"]
    assert "--log-dir" not in td.server_cmd(b, rd["r1m-nolog"], d, 1, 2, None)
    assert "--order-trace" not in td.server_cmd(b, rd["r1m-untraced"], d, 1, 2, None)
    assert td.server_cmd(b, rd["r1m-both"], d, 1, 2, None)[-4:] == rd["r1m-both"]["extra"]
    assert td.server_cmd(b, rd["r1m-pinned"], d, 1, 2, [0])[:3] == ["taskset", "-c", "0"]
    lg = td.loadgen_cmd(b, Path("/in.bin"), rd["r1m"], d, 2, [2, 3], 10, 77)
    assert lg == ["taskset", "-c", "2,3", "/b/src/server/loadgen", "--targets",
                  "127.0.0.1:2", "--input", "/in.bin", "--count", "10", "--mode", "binary",
                  "--binary-client", "tick", "--binary-tick-us", "50", "--rate", "1000000",
                  "--pace", "file", "--json", "/w/r/loadgen.json", "--trace",
                  "/w/r/lg-trace.bin", "--start-at-unix-ms", "77"]  # fmt: skip


def test_thread_names_match_the_binaries():
    assert '"bin-work-" + std::to_string(idx)' in (REPO / "src/server/binary_server.h").read_text()
    lg = (REPO / "src/server/loadgen_main.cpp").read_text()
    assert '"lg-%s-%d"' in lg and '"send"' in lg and '"read"' in lg
    assert (td.WORKER, td.SENDER, td.READER) == ("bin-work-0", "lg-send-0", "lg-read-0")


def test_sampler_parsing_and_intervals():
    # /proc/<pid>/task/<tid>/stat: field 39 (processor) is 5, field 38 is 9
    fields = [str(k) for k in range(3, 53)]
    fields[38 - 3], fields[39 - 3] = "9", "5"
    stat = "1234 (bin-work-0) " + " ".join(fields)
    assert td.thread_sample("8000 1000 7\n", stat) == (8000, 1000, 5)
    sib = {0: (0, 1), 1: (0, 1), 2: (2, 3), 3: (2, 3)}
    cpu0 = [0] * 8
    a = {"t": 0, "th": {td.WORKER: (0, 0, 0), td.SENDER: (0, 0, 1), td.READER: (0, 0, 2)},
         "cpus": {0: cpu0}}  # fmt: skip
    b = {"t": 10 * MS, "th": {td.WORKER: (8 * MS, 1 * MS, 0), td.SENDER: (MS, 0, 1),
                              td.READER: (MS, 0, 2)},
         "cpus": {0: [50, 0, 10, 10, 0, 0, 10, 20]}}  # fmt: skip
    (iv,) = td.sampler_intervals([a, b], sib)
    assert iv[td.WORKER] == {"run": 0.8, "wait": 0.1, "cpu": 0}
    assert iv["steal"] == 0.2  # index 7 of the cpu line, not softirq (6)
    assert iv["same_core_sender"] is True and iv["same_core_reader"] is False


def test_raw_json_is_written_after_every_round(tmp_path, monkeypatch):
    inp = tmp_path / "in.bin"
    inp.write_bytes(b"\0" * 48 * 2000)
    calls = []

    def fake_round(a, rd, sib, work):
        if calls:
            raise RuntimeError("runner lost")
        calls.append(rd["name"])
        return {"name": rd["name"], "reduced": {}}

    monkeypatch.setattr(td, "one_round", fake_round)
    monkeypatch.setattr(td, "topology", lambda: {})
    out = tmp_path / "job.json"
    with pytest.raises(RuntimeError):
        td.main(["run", "--build", str(tmp_path), "--input", str(inp), "--out", str(out),
                 "--work", str(tmp_path / "w"), "--scale", "0.0001"])  # fmt: skip
    doc = json.loads(out.read_text())
    assert doc["partial"] is True and [r["name"] for r in doc["rounds"]] == ["r1m"]


def test_an_episode_keeps_the_longest_apply_of_its_own_onset_window():
    # a 1.9 ms apply at 200 ms (under 2 ms: no episode); a read stall at 500 ms whose
    # window holds a 1 ms apply at 480 ms
    # window holds a 1 ms apply at 480 ms; a longer 1.5 ms apply at 520 ms began after
    # the window's end (the end of the peak bin, 500 to 510 ms) and is not the episode's
    reqs = plain(1000, app={200: 1_900_000, 480: 1 * MS, 520: 1_500_000},
                 slow={i: (540 - i) * MS for i in range(500, 540)})  # fmt: skip
    red = td.reduce(*round_of(reqs), intervals(), START, 1000, 1.0)
    (ep,) = red["episodes"]
    assert ep["peak_ms"] == 500
    assert ep["apply_max_us"] == 1000.0 and ep["apply_max_input_position"] == 480
    assert red["longest_applies"][0]["apply_us"] == 1900.0


def test_growth_positions_and_tolerance():
    def g(pos):
        return td.growth_weight({"episodes": [{"input_position": pos, "weight": 1.0}]})

    assert (g(1_634_000), g(3_268_000), g(6_536_000)) == (1.0, 1.0, 1.0)
    assert g(int(6_536_000 * 1.05)) == 1.0 and g(int(6_536_000 * 1.06)) == 0.0
    assert g(int(1_634_000 * 0.94)) == 0.0 and g(2_500_000) == 0.0


def test_check_compares_the_per_model_agreement(tmp_path):
    out = tmp_path / "out.json"
    assert td.main(six(tmp_path, out)) == 0
    doc = json.loads(out.read_text())
    doc["agree_by_model"]["unknown"]["agree"]["cause"] = "steal"
    out.write_text(json.dumps(doc))
    assert td.main(["check", str(out)]) == 1


def test_the_two_sets_of_rounds(tmp_path, monkeypatch):
    inp = tmp_path / "in.bin"
    inp.write_bytes(b"\0" * 48 * 2000)
    seen = []
    monkeypatch.setattr(td, "one_round", lambda a, rd, sib, work: seen.append(rd["name"]) or
                        {"name": rd["name"], "reduced": {}})  # fmt: skip
    monkeypatch.setattr(td, "topology", lambda: {})
    base = ["run", "--build", str(tmp_path), "--input", str(inp), "--out",
            str(tmp_path / "j.json"), "--work", str(tmp_path / "w"),
            "--scale", "0.0001"]  # fmt: skip
    assert td.main(base) == 0
    assert seen == ["r1m", "r1m-short", "r1.25m", "r1m-nolog", "r1m-pinned", "r1m-untraced",
                    "r0.75m", "r0.5m"]  # fmt: skip
    assert json.loads((tmp_path / "j.json").read_text())["set"] == "plan"
    seen.clear()
    assert td.main(base + ["--set", "arms"]) == 0
    assert seen == ["r1m", "r1m-buf1m", "r1m-reserve", "r1m-both"]
    assert json.loads((tmp_path / "j.json").read_text())["set"] == "arms"
    # a job of picked rounds votes in no set (build refuses it)
    assert td.main(base + ["--set", "arms", "--only", "r1m"]) == 0
    assert json.loads((tmp_path / "j.json").read_text())["set"] == "only"


def test_each_set_votes_only_on_its_own_conclusions(tmp_path):
    """Verifier 3's two inputs (re-read at 79894b4), all six jobs in one build."""
    out = tmp_path / "out.json"
    # input 1: plan jobs all shard_queue, causes flush / steal / log_write; the arm jobs'
    # r1m rounds read unknown / none (no tail shares). Before: segment unknown or
    # shard_queue by hash order (3-3), cause none (3 of 6)
    plan = [made_job(cause=c) for c in ("flush", "steal", "log_write")]
    assert [td.verdicts(j)["cause"] for j in plan] == ["flush", "steal", "log_write"]
    arm = td.verdicts(arms_job(90_000.0, 30_000.0, 50_000.0))
    assert (arm["segment"], arm["cause"]) == ("unknown", "none")
    assert td.main(six(tmp_path, out, plan=plan)) == 0
    agreed = json.loads(out.read_text())["agree"]
    assert agreed == {"segment": "shard_queue", "cause": "mixed", "logs_arm": "not_implicated",
                      "placement_arm": "not_implicated", "buf1m_arm": "not_implicated",
                      "reserve_arm": "implicated", "both_arm": "implicated"}  # fmt: skip
    assert td.main(["check", str(out)]) == 0
    # input 2: plan causes flush / several / none (segments shard_queue / mixed / batch);
    # arm jobs whose r1m causes are flush / log_write / steal. Before: cause flush, 2 of 6
    plan = [made_job(cause="flush"), made_job(cause="several", seg="mixed"),
            made_job(cause="quiet", seg="batch")]  # fmt: skip
    assert [td.verdicts(j)["cause"] for j in plan] == ["flush", "several", "none"]
    arms = [
        arms_job(90_000.0, 30_000.0, 50_000.0, r1m_cause=c) for c in ("flush", "log_write", "steal")
    ]
    assert [td.verdicts(j)["cause"] for j in arms] == ["flush", "log_write", "steal"]
    assert td.main(six(tmp_path, out, plan=plan, arms=arms)) == 0
    agreed = json.loads(out.read_text())["agree"]
    assert (agreed["segment"], agreed["cause"]) == ("mixed", "mixed")
    # a job without a verdict (a skipped round) does not vote: two arm jobs left still
    # agree, and one left is not two
    v = {f"a{k}": {"set": "arms", "verdicts": td.verdicts(arms_job(90_000.0, 30_000.0, 50_000.0))}
         for k in range(3)}  # fmt: skip
    del v["a2"]["verdicts"]["reserve_arm"]
    assert td.agree(v)["reserve_arm"] == "implicated"
    del v["a1"]["verdicts"]["reserve_arm"]
    assert td.agree(v)["reserve_arm"] == "mixed"
    del v["a0"]["verdicts"]["reserve_arm"]
    assert "reserve_arm" not in td.agree(v)


def test_build_and_check_refuse_anything_but_three_finished_jobs_per_set(tmp_path, capsys):
    out = tmp_path / "out.json"
    args = six(tmp_path, out)
    assert td.main(args[:-2]) == 2  # two arm jobs
    assert "the arms set has 2 jobs, needs 3" in capsys.readouterr().out
    four = tmp_path / "j3.json"
    four.write_text(json.dumps(made_job()))
    assert td.main(args + ["--run-id", f"3={four}"]) == 2  # four plan jobs
    assert "the plan set has 4 jobs, needs 3" in capsys.readouterr().out
    assert not out.exists()
    for bad, says in (({"set": "only"}, "has set 'only'"), ({"partial": True}, "did not finish")):
        (tmp_path / "j0.json").write_text(json.dumps({**made_job(), **bad}))
        assert td.main(args) == 2
        assert says in capsys.readouterr().out
    (tmp_path / "j0.json").write_text(json.dumps(made_job()))
    assert td.main(args) == 0
    doc = json.loads(out.read_text())
    del doc["jobs"]["a2"]
    out.write_text(json.dumps(doc))
    capsys.readouterr()
    assert td.main(["check", str(out)]) == 1
    assert "the arms set has 2 jobs, needs 3" in capsys.readouterr().out
    # check refuses a job marked unfinished even when every verdict still matches
    doc = json.loads(out.read_text())
    doc["jobs"]["a2"] = dict(doc["jobs"]["a1"])
    doc["jobs"]["a2"]["partial"] = True
    doc["agree_by_model"] = td.agree_by_model(doc["jobs"])
    out.write_text(json.dumps(doc))
    assert td.main(["check", str(out)]) == 1
    assert "job a2 did not finish" in capsys.readouterr().out


def test_a_tie_reads_mixed_whatever_the_hash_seed():
    """flush, flush, steal, steal took max over a set: steal under PYTHONHASHSEED=0, flush
    under 1 to 4. Run in fresh interpreters with different seeds."""
    code = (
        "import importlib.util,json,sys;"
        f"sys.path.insert(0,{str(REPO / 'scripts')!r});"
        "s=importlib.util.spec_from_file_location("
        f"'td',{str(REPO / 'scripts' / 'tenshard_diag.py')!r});"
        "td=importlib.util.module_from_spec(s);s.loader.exec_module(td);"
        "j=lambda c:{'set':'plan','verdicts':{'cause':c}};"
        "print(json.dumps([td.agree({str(i):j(c) for i,c in enumerate(cs)})['cause'] for cs in"
        " (['flush','flush','steal','steal'],['steal','steal','flush','flush'],"
        "['flush','steal'],['flush','flush','steal'],['steal','flush','flush'])]))"
    )
    outs = set()
    for seed in ("0", "1", "2", "3"):
        r = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True,
                           env={**os.environ, "PYTHONHASHSEED": seed}, check=True)  # fmt: skip
        outs.add(r.stdout.strip())
    assert outs == {json.dumps(["mixed", "mixed", "mixed", "flush", "flush"])}
    assert td.strict_majority(["a", "b", "a", "b", "c"]) is None
    assert td.strict_majority(["b", "a", "b"]) == "b"


@pytest.mark.parametrize(
    "arm_p99,want",
    [
        (50_000.0, "implicated"),  # exactly 0.5
        (50_001.0, "not_implicated"),
        (55_000.0, "not_implicated"),  # between 0.5 and 0.6
        (59_999.0, "not_implicated"),
        (199_999.0, "not_implicated"),
        (200_000.0, "worse"),  # exactly 2
    ],
)
def test_rule7_thresholds_at_and_around_their_edges(arm_p99, want):
    v = td.verdicts(arms_job(arm_p99, arm_p99, arm_p99))  # r1m is 100,000 us
    assert v["buf1m_arm"] == v["reserve_arm"] == v["both_arm"] == want


def test_an_arm_counts_only_with_the_reserve_and_buffers_it_was_meant_to_have(tmp_path, capsys):
    good = arms_job(30_000.0, 30_000.0, 30_000.0)
    v = td.verdicts(good)
    assert "void" not in v and v["buf1m_arm"] == v["reserve_arm"] == v["both_arm"] == "implicated"

    def broken(name, what, value):
        j = json.loads(json.dumps(good))
        row = next(r for r in j["rounds"] if r["name"] == name)
        if what == "reserve":
            row["book_reserve"] = value
        else:
            row["reduced"]["log_writes"]["buffer_bytes_by_type"] = value
        return td.verdicts(j)

    cases = [
        ("r1m-reserve", "reserve", DEFAULT_RES, {"reserve_arm"}),  # the reserve did nothing
        ("r1m-reserve", "reserve", None, {"reserve_arm"}),  # no reserve line
        ("r1m-both", "reserve", DEFAULT_RES, {"both_arm"}),
        ("r1m-buf1m", "reserve", ARM_RES, {"buf1m_arm"}),
        ("r1m-buf1m", "buffer", {"input": 4096, "events": 4096}, {"buf1m_arm"}),
        ("r1m-buf1m", "buffer", {"input": 1_048_576, "events": 4096}, {"buf1m_arm"}),
        ("r1m-buf1m", "buffer", {"input": 1_048_576, "events": None}, {"buf1m_arm"}),
        ("r1m-both", "buffer", {"input": 4096, "events": 4096}, {"both_arm"}),
        ("r1m-reserve", "buffer", {"input": 1_048_576, "events": 1_048_576}, {"reserve_arm"}),
        ("r1m-reserve", "buffer", {"input": 4096, "events": None}, {"reserve_arm"}),
        # the job's r1m is every arm's base: wrong there voids all three
        ("r1m", "reserve", ARM_RES, {"buf1m_arm", "reserve_arm", "both_arm"}),
        ("r1m", "buffer", {"input": 1_048_576, "events": 1_048_576},
         {"buf1m_arm", "reserve_arm", "both_arm"}),
    ]  # fmt: skip
    for name, what, value, want in cases:
        v = broken(name, what, value)
        got = {k for k in ("buf1m_arm", "reserve_arm", "both_arm") if v[k] == "void"}
        assert got == want, (name, what, value)
        assert set(v["void"]) == {n for n, k in td.ARMS.items() if k in want}
    # build and check refuse a void arm job (it is run again, once)
    out = tmp_path / "out.json"
    j = json.loads(json.dumps(good))
    j["rounds"][2]["book_reserve"] = DEFAULT_RES
    args = six(tmp_path, out, arms=[good, good, j])
    assert td.main(args) == 2
    assert "job a2 is void (r1m-reserve: book_reserve" in capsys.readouterr().out
