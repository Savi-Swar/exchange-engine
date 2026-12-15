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
    monkeypatch.setattr(ac.time, "monotonic", Clock(100.0, 104.0))
    r = ac.grpc_round(args(tmp_path), 4242, 1, 2000, 8, 0, tmp_path)
    assert (r["rc"], r["ok"], r["wall_s"]) == (0, 8000, 4.0)
    assert (r["server_cpu_cores"], r["loadgen_cpu_cores"]) == (1.5, 0.75)
    assert r["server_cpu_us_per_auction"] == 750.0
    assert r["loadgen_cpu_us_per_auction"] == 375.0
    assert r["machine_busy_cores"] == 3.0
    assert (r["machine_forks"], r["forks_per_auction"]) == (2000, 0.25)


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
