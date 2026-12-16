"""scripts/auction_ceiling.py's CPU accounting on fake /proc text, a fake load
generator and a fixed clock: every CPU figure a result reports is pinned to the
inputs that make it (the verifier's surviving mutants A9, A10, A12, A14 and the
/proc field read, PR 115)."""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "auction_ceiling_acct", REPO / "scripts" / "auction_ceiling.py"
)
ac = importlib.util.module_from_spec(spec)
sys.modules["auction_ceiling_acct"] = ac
spec.loader.exec_module(ac)


def test_proc_cpu_s_reads_utime_and_stime_after_the_comm(monkeypatch, tmp_path):
    # Fields after "pid (comm)": state is field 3, utime 14, stime 15 (man 5 proc).
    # A comm with spaces and a ")" must not shift them.
    after = ["S"] + [str(i) for i in range(4, 14)] + ["250", "150"] + ["7"] * 30
    (tmp_path / "stat").write_text("4242 (auc tion) srv) " + " ".join(after) + "\n")
    monkeypatch.setattr(ac, "Path", lambda p: tmp_path / "stat")
    monkeypatch.setattr(ac, "TICK", 100)
    assert ac.proc_cpu_s(4242) == 4.0  # (250 + 150) / 100


def test_wait_rusage_counts_user_and_system_time(monkeypatch):
    ru = types.SimpleNamespace(ru_utime=1.25, ru_stime=0.5)
    monkeypatch.setattr(ac.os, "wait4", lambda pid, opts: (pid, 0, ru))
    monkeypatch.setattr(ac.os, "waitstatus_to_exitcode", lambda s: 0)
    p = types.SimpleNamespace(pid=77, returncode=None)
    assert ac.wait_rusage(p, timeout=5) == (0, 1.75)


class Clock:
    def __init__(self, *ts):
        self.ts = list(ts)

    def __call__(self):
        return self.ts.pop(0)


class FakePopen:
    """Writes the load generator's JSON (or the in-process one) like the binary."""

    def __init__(self, cmd, **kw):
        self.cmd, self.pid, self.returncode, self.stderr = cmd, 99, None, None
        out = Path(cmd[cmd.index("--json") + 1])
        if "--inproc" in cmd:
            out.write_text(json.dumps({"auctions": 1000, "auctions_per_s": 500.0}))
        else:
            out.write_text(
                json.dumps(
                    {"ok": 8000, "sent": 8000, "errors": 0, "auctions_per_s": 2000.0,
                     "seconds": 4.0, "rtt_us": {"p50": 900}, "response_us": {}}
                )
            )  # fmt: skip


def args(tmp_path, **kw):
    a = dict(build=tmp_path, seconds=4.0, bidders=20, timeout=60, perf_at=[],
             perf_seconds=3.0, inproc_count=1000)  # fmt: skip
    a.update(kw)
    return types.SimpleNamespace(**a)


def test_grpc_round_cores_and_cpu_per_auction(monkeypatch, tmp_path):
    """Server 6 s and load generator 3 s of CPU over 4 s of wall, 8,000 auctions:
    1.5 and 0.75 cores, 750 and 375 µs per auction, 3 of 4 CPUs busy."""
    srv = iter([10.0, 16.0])
    monkeypatch.setattr(ac, "proc_cpu_s", lambda pid: next(srv))
    mach = iter([(1000.0, 4000.0), (1300.0, 4400.0)])  # 300 of 400 jiffies busy
    monkeypatch.setattr(ac, "machine_cpu", lambda: next(mach))
    forks = iter([500, 2500])
    monkeypatch.setattr(ac, "machine_forks", lambda: next(forks))
    monkeypatch.setattr(ac, "threads_cpu", lambda pid: {})
    monkeypatch.setattr(ac, "vm_hwm_kb", lambda pid: 1)
    monkeypatch.setattr(ac.os, "cpu_count", lambda: 4)
    monkeypatch.setattr(ac.subprocess, "Popen", FakePopen)
    monkeypatch.setattr(ac, "wait_rusage", lambda p, t: (0, 3.0))
    # proc_stat() would read the real /proc/stat (and the clock) on Linux: feed it
    stat = iter(
        [
            {"t": 99.9, "rows": {"cpu": [600, 0, 400, 3000, 0, 0, 0, 0, 0, 0],
                                 "cpu0": [150, 0, 100, 750, 0, 0, 0, 0, 0, 0]}},
            {"t": 104.1, "rows": {"cpu": [800, 0, 500, 3100, 0, 0, 0, 0, 0, 0],
                                  "cpu0": [200, 0, 120, 780, 0, 0, 0, 0, 0, 0]}},
        ]
    )  # fmt: skip
    monkeypatch.setattr(ac, "proc_stat", lambda: next(stat))
    monkeypatch.setattr(ac.time, "monotonic", Clock(100.0, 104.0))
    r = ac.grpc_round(args(tmp_path), 4242, 1, 2000, 8, 0, tmp_path)
    assert (r["rc"], r["ok"], r["wall_s"]) == (0, 8000, 4.0)
    assert (r["server_cpu_cores"], r["loadgen_cpu_cores"]) == (1.5, 0.75)
    assert r["server_cpu_us_per_auction"] == 750.0
    assert r["loadgen_cpu_us_per_auction"] == 375.0
    assert r["machine_busy_cores"] == 3.0
    assert (r["machine_forks"], r["forks_per_auction"]) == (2000, 0.25)
    w = r["machine_stat"]
    assert (w["read0_s"], w["load_end_s"], w["read1_s"]) == (-0.1, 4.0, 4.1)
    assert (w["cpu_delta"]["user"], w["cpu_delta"]["system"], w["cpu_delta"]["idle"]) == (
        200, 100, 100,
    )  # fmt: skip
    assert w["per_cpu_busy"] == {"cpu0": 70}


def test_machine_cpu_and_proc_stat_read_a_fake_proc_stat(monkeypatch, tmp_path):
    """busy = every field but idle and iowait; total = all of them."""
    stat = tmp_path / "stat"
    stat.write_text(
        "cpu  10 1 5 100 4 2 3 0 0 0\n"
        "cpu0 6 1 3 50 2 1 2 0 0 0\n"
        "cpu1 4 0 2 50 2 1 1 0 0 0\n"
        "intr 1 2 3\nprocesses 77\n"
    )
    real = ac.Path
    monkeypatch.setattr(ac, "Path", lambda p: stat if p == "/proc/stat" else real(p))
    assert ac.machine_cpu() == (21.0, 125.0)  # 10+1+5+2+3 busy of 125
    monkeypatch.setattr(ac.time, "monotonic", lambda: 42.0)
    snap = ac.proc_stat()
    assert snap["t"] == 42.0 and set(snap["rows"]) == {"cpu", "cpu0", "cpu1"}
    assert snap["rows"]["cpu1"] == [4, 0, 2, 50, 2, 1, 1, 0, 0, 0]
    # machine busy cores over a window from two such reads, 2 CPUs
    monkeypatch.setattr(ac.os, "cpu_count", lambda: 2)
    assert ac.busy_cores((21.0, 125.0), (71.0, 225.0)) == 1.0
    assert ac.busy_cores((21.0, 125.0), (21.0, 125.0)) is None
    stat.write_text("intr 1\n")
    assert ac.machine_cpu() is None and ac.proc_stat() is None


def test_inproc_round_counts_every_process(monkeypatch, tmp_path):
    """Two processes of 1,000 auctions, 0.5 s and 0.7 s of CPU: 600 µs each."""
    cpu = iter([(0, 0.5), (0, 0.7)])
    monkeypatch.setattr(ac, "wait_rusage", lambda p, t: next(cpu))
    monkeypatch.setattr(ac, "machine_cpu", lambda: None)
    monkeypatch.setattr(ac.subprocess, "Popen", FakePopen)
    monkeypatch.setattr(ac.time, "monotonic", Clock(10.0, 12.0))
    r = ac.inproc_round(args(tmp_path), 2, tmp_path)
    assert (r["auctions"], r["aggregate_per_s"]) == (2000, 1000.0)
    assert r["process_cpu_s"] == [0.5, 0.7]
    assert r["cpu_us_per_auction"] == 600.0
