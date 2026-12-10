"""scripts/md_write_profile_report.py: parsing perf and strace output, counting writes."""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "md_write_profile_report", REPO / "scripts" / "md_write_profile_report.py"
)
mwp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mwp)

PERF_TRACE_S = """
 Summary of events:

 md-send-0 (4101), 3000 events, 50.0%

   syscall            calls  errors  total       min       avg       max       stddev
                                     (msec)    (msec)    (msec)    (msec)        (%)
   --------------- --------  ------ -------- --------- --------- ---------     ------
   sendmsg             1200      0    12.000     0.005     0.010     0.100      1.00%
   futex                 30      2     3.500     0.001     0.116     1.000      9.00%

 grpc_global_tim (4102), 10 events, 1.0%

   syscall            calls  errors  total       min       avg       max       stddev
                                     (msec)    (msec)    (msec)    (msec)        (%)
   --------------- --------  ------ -------- --------- --------- ---------     ------
   futex                900      0     1.000     0.001     0.001     0.010      1.00%

 md-send-1 (4103), 2000 events, 40.0%

   syscall            calls  errors  total       min       avg       max       stddev
                                     (msec)    (msec)    (msec)    (msec)        (%)
   --------------- --------  ------ -------- --------- --------- ---------     ------
   sendmsg              800      0     8.000     0.005     0.010     0.100      1.00%
"""

STRACE_C = """% time     seconds  usecs/call     calls    errors syscall
------ ----------- ----------- --------- --------- ----------------
 70.00    0.070000          35      2000           sendmsg
 20.00    0.020000         666        30         2 futex
 10.00    0.010000          10      1000           epoll_wait
------ ----------- ----------- --------- --------- ----------------
100.00    0.100000          33      3030         2 total
"""

PERF_REPORT = """# Overhead  Shared Object
# ........  ..................
#
    52.31%  [kernel.kallsyms]
    30.02%  libgrpc.so.29
     9.10%  libc.so.6
"""


def test_perf_trace_counts_only_sender_threads(tmp_path):
    (tmp_path / "trace-s.txt").write_text(PERF_TRACE_S)
    s = mwp.syscalls(tmp_path)
    assert s["sendmsg"]["calls"] == 2000
    assert s["futex"]["calls"] == 30  # gRPC's timer thread's 900 are not ours
    assert abs(s["sendmsg"]["msec"] - 20.0) < 1e-9


def test_strace_fallback_counts_without_times(tmp_path):
    (tmp_path / "strace-c.txt").write_text(STRACE_C)
    s = mwp.syscalls(tmp_path)
    assert s == {
        "sendmsg": {"calls": 2000, "msec": None},
        "futex": {"calls": 30, "msec": None},
        "epoll_wait": {"calls": 1000, "msec": None},
    }


def test_perf_report_shares(tmp_path):
    p = tmp_path / "by-dso.txt"
    p.write_text(PERF_REPORT)
    s = mwp.perf_shares(p, 10)
    assert [x["dso"] for x in s] == ["[kernel.kallsyms]", "libgrpc.so.29", "libc.so.6"]
    assert s[0]["pct"] == 52.31


def test_passes_in_counts_each_sender_pass_once(tmp_path):
    csv = tmp_path / "server.csv"
    head = (
        "sender,seq,t_append_ns,t_wake_ns,t_pass0_ns,t_pass1_ns,t_done_ns,"
        "writes_started,batch,cpu_pass_ns"
    )
    csv.write_text(
        "\n".join(
            [
                head,
                "0,1,0,0,100,200,0,500,2,1000",  # two entries in one pass: counted once
                "0,2,0,0,100,200,0,500,2,1000",
                "1,1,0,0,150,260,0,500,2,3000",
                "0,3,0,0,900,950,0,500,1,7000",  # outside the window
            ]
        )
        + "\n"
    )
    assert mwp.passes_in(csv, 50, 800) == (2, 1000, 4000)


def test_summarize_writes_one_object_with_per_write_ratios(tmp_path, monkeypatch):
    work = tmp_path / "work"
    d = work / "cq100c-1"
    d.mkdir(parents=True)
    head = (
        "sender,seq,t_append_ns,t_wake_ns,t_pass0_ns,t_pass1_ns,t_done_ns,"
        "writes_started,batch,cpu_pass_ns"
    )
    # record window [0, 1000): 2 passes, 1,000 writes; syscall window [1000, 2000): 1 pass, 500
    (d / "server.csv").write_text(
        f"{head}\n0,1,0,0,100,200,0,500,1,1000000\n1,1,0,0,150,260,0,500,1,1000000\n"
        "0,2,0,0,1500,1600,0,500,1,900000\n"
    )
    th = {"4101": {"utime": 0, "stime": 0, "vcsw": 0, "ncsw": 0}}
    th1 = {"4101": {"utime": 150, "stime": 50, "vcsw": 100, "ncsw": 10}}
    marks = {
        "rec0": {"t_ns": 0, "threads": th},
        "rec1": {"t_ns": 1000, "threads": th1},
        "sys1": {"t_ns": 2000, "threads": th1},
    }
    (d / "marks.json").write_text(mwp.json.dumps(marks))
    (d / "fanout.json").write_text('{"client": "cq", "complete": true, "unmatched": 0}')
    (d / "tids").write_text("4101\n")
    (d / "trace-s.txt").write_text(PERF_TRACE_S)
    (d / "by-dso.txt").write_text(PERF_REPORT)
    monkeypatch.setattr(mwp.os, "sysconf", lambda _: 100)
    out = tmp_path / "out.json"
    mwp.summarize(str(work), str(out), "abc", "perf", "0,2", "1,3", "30", "1")
    doc = mwp.json.loads(out.read_text())
    assert isinstance(doc, dict) and doc["profiler"] == "perf"
    (r,) = doc["runs"]
    assert (r["config"], r["repeat"], r["client"]) == ("cq100c", 1, "cq")
    rw, sw = r["record_window"], r["syscall_window"]
    assert rw["writes"] == 1000 and rw["thread_cpu_s"] == 2.0  # 200 ticks at 100 Hz
    assert rw["thread_cpu_per_write_us"] == 2000.0
    assert rw["pass_cpu_per_write_us"] == 2.0  # 2 ms of pass CPU over 1,000 writes
    assert rw["vcsw_per_write"] == 0.1
    assert sw["writes"] == 500 and sw["syscalls_per_write"]["sendmsg"] == 4.0
    assert r["by_dso"][0]["dso"] == "[kernel.kallsyms]"


def test_passes_in_window_is_half_open(tmp_path):
    csv = tmp_path / "server.csv"
    csv.write_text(
        "sender,seq,t_append_ns,t_wake_ns,t_pass0_ns,t_pass1_ns,t_done_ns,"
        "writes_started,batch,cpu_pass_ns\n"
        "0,1,0,0,100,200,0,500,1,1000\n"  # starts at t0: in
        "0,2,0,0,800,900,0,500,1,7000\n"  # starts at t1: the next window's
    )
    assert mwp.passes_in(csv, 100, 800) == (1, 500, 1000)
    assert mwp.passes_in(csv, 800, 1600) == (1, 500, 7000)
