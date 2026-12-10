"""scripts/md_trace_report.py: stages from a server and a client trace on one clock."""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "md_trace_report", REPO / "scripts" / "md_trace_report.py"
)
mtr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mtr)

SERVER = "sender,seq,t_append_ns,t_wake_ns,t_pass0_ns,t_pass1_ns,t_done_ns,writes_started,batch"
CLIENT = (
    "seq,t_intended_ns,t_submit_ns,t_submit_done_ns,recv_n,t_first_ns,t_p50_ns,t_p99_ns,t_last_ns"
)


def write(tmp, server_rows, cpu: bool):
    s = tmp / "s.csv"
    s.write_text("\n".join([SERVER + (",cpu_pass_ns" if cpu else "")] + server_rows) + "\n")
    c = tmp / "c.csv"
    # one order (seq 10), intended at 0; receipts from 2.0 ms to 5.0 ms
    c.write_text(f"{CLIENT}\n10,0,1,2,1000,2000000,3000000,4900000,5000000\n")
    return str(s), str(c)


def test_pass_cpu_is_the_cpu_of_the_sender_whose_pass_ended_last(tmp_path):
    rows = [
        # sender 0: pass 1.0 -> 2.5 ms wall, 0.8 ms CPU
        "0,10,500000,600000,1000000,2500000,2600000,500,1,800000",
        # sender 1: pass 1.1 -> 3.1 ms wall (ends last), 1.2 ms CPU
        "1,10,500000,700000,1100000,3100000,3200000,500,1,1200000",
    ]
    r = mtr.report(*write(tmp_path, rows, cpu=True))
    assert r["issue"]["p50"] == 2000.0  # latest start (1.1) to latest end (3.1)
    assert r["pass_wall"]["p50"] == 2000.0  # sender 1's own pass
    assert r["pass_cpu"]["p50"] == 1200.0  # sender 1's CPU, not sender 0's
    assert r["pass_cpu_all"]["p50"] == 2000.0
    assert r["last"]["p50"] == 5000.0


def test_old_traces_without_cpu_still_report(tmp_path):
    rows = ["0,10,500000,600000,1000000,2500000,2600000,500,1"]
    r = mtr.report(*write(tmp_path, rows, cpu=False))
    assert r["issue"]["p50"] == 1500.0
    assert "pass_cpu" not in r and r["pass_wall"]["p50"] == 1500.0


def test_pass_fields_follow_the_sender_that_ended_last_even_if_it_started_first(tmp_path):
    rows = [
        # sender 0 starts first (0.9 ms) and ends last (3.4 ms): 2.5 ms wall, 1.5 ms CPU
        "0,10,500000,600000,900000,3400000,3500000,500,1,1500000",
        # sender 1 starts last (1.2 ms), ends first (2.2 ms): 1.0 ms wall, 0.7 ms CPU
        "1,10,500000,700000,1200000,2200000,2300000,500,1,700000",
    ]
    r = mtr.report(*write(tmp_path, rows, cpu=True))
    assert r["issue"]["p50"] == 2200.0  # latest start (1.2) to latest end (3.4)
    assert r["pass_wall"]["p50"] == 2500.0  # sender 0's own pass, not issue
    assert r["pass_cpu"]["p50"] == 1500.0  # sender 0, not the latest starter
