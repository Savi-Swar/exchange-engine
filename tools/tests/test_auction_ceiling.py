"""scripts/auction_ceiling.py: one round per layer on the real binaries (skipped
without the gRPC build), and its helpers."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
spec = importlib.util.spec_from_file_location(
    "auction_ceiling", REPO / "scripts" / "auction_ceiling.py"
)
ac = importlib.util.module_from_spec(spec)
sys.modules["auction_ceiling"] = ac
spec.loader.exec_module(ac)

HAVE = (BUILD / "src/server/auction_server").exists() and (
    BUILD / "src/server/auction_loadgen"
).exists()


def test_busy_cores_is_the_busy_share_times_the_cpus(monkeypatch):
    monkeypatch.setattr(ac.os, "cpu_count", lambda: 4)
    assert ac.busy_cores((100.0, 1000.0), (400.0, 1400.0)) == 3.0
    assert ac.busy_cores(None, (1.0, 2.0)) is None
    assert ac.busy_cores((1.0, 2.0), (1.0, 2.0)) is None


def test_each_round_is_written_as_it_finishes(tmp_path, capsys):
    out = ac.Out(tmp_path / "o.json", {"cpu_model": "x"})
    out.add({"layer": "grpc", "ok": 1})
    d = json.loads((tmp_path / "o.json").read_text())
    assert d["partial"] is True and d["rounds"] == [{"layer": "grpc", "ok": 1}]
    assert capsys.readouterr().out.startswith('ROUND_JSON {"layer":"grpc"')
    out.add({"layer": "grpc", "ok": 2})
    out.done()
    d = json.loads((tmp_path / "o.json").read_text())
    assert d["partial"] is False and [r["ok"] for r in d["rounds"]] == [1, 2]


@pytest.mark.skipif(not HAVE, reason="needs the gRPC build in build/")
def test_one_round_of_each_layer(tmp_path):
    out = tmp_path / "c.json"
    rc = ac.main(
        [
            "--build", str(BUILD), "--out", str(out), "--max-processes", "2",
            "--inproc-count", "20000", "--rates", "1000", "--threads", "4", "--seconds", "1",
            "--verify-log",
        ]
    )  # fmt: skip
    assert rc == 0
    d = json.loads(out.read_text())
    assert d["partial"] is False and d["cpus"] >= 1
    inproc = [r for r in d["rounds"] if r["layer"] == "inproc"]
    assert [r["processes"] for r in inproc] == [1, 2]
    assert all(r["rcs"] == [0] * r["processes"] for r in inproc)
    assert inproc[1]["auctions"] == 40000 and inproc[1]["aggregate_per_s"] > 0
    (g,) = [r for r in d["rounds"] if r["layer"] == "grpc"]
    assert g["rc"] == 0 and g["ok"] == g["sent"] == 1000 and g["errors"] == 0
    replay = d["log_replay"]
    assert replay["rc"] == 0 and replay["identical"] is True, replay
    assert "1000 auctions replayed, 0 mismatches: identical" in replay["last_line"]
    # The load generator's CPU comes from wait4, on every platform.
    assert g["loadgen_cpu_us_per_auction"] > 0
    if sys.platform.startswith("linux"):
        assert g["server_cpu_us_per_auction"] > 0
        # /proc/stat books busy time by sampling each 10 ms tick, so a round this light can
        # show no machine busy time at all while the server used ~7 jiffies of CPU (offload
        # 49918925672; 50 rounds in 49925418474 had aggregate busy 1 to 69 jiffies against
        # 6 to 9 of server CPU). Check the value is there and the window covers the load.
        assert g["machine_busy_cores"] is not None and g["machine_busy_cores"] >= 0
        w = g["machine_stat"]
        assert w["read0_s"] <= 0 <= w["load_end_s"] <= w["read1_s"], w
        # the load's end is the call site's, not t0's: at least the generator's own run
        assert w["load_end_s"] >= g["loadgen_seconds"] and w["load_end_s"] == g["wall_s"], w
        assert sum(w["cpu_delta"].values()) > 0 and w["per_cpu_busy"]
        assert all(k.startswith("cpu") and v >= 0 for k, v in w["per_cpu_busy"].items())


def test_threads_delta_is_cores_per_thread_name():
    before = {"grpcpp_sync_ser": [4, 10.0], "auction_server": [1, 1.0]}
    after = {"grpcpp_sync_ser": [6, 16.0], "auction_server": [1, 1.5], "new": [1, 2.0]}
    d = ac.threads_delta(before, after, 2.0)
    assert d == {
        "auction_server": {"threads": 1, "cores": 0.25},
        "grpcpp_sync_ser": {"threads": 6, "cores": 3.0},
        "new": {"threads": 1, "cores": 1.0},
    }
    assert ac.threads_delta(None, after, 2.0) is None


def test_machine_forks_reads_the_processes_line(monkeypatch, tmp_path):
    stat = tmp_path / "stat"
    stat.write_text("cpu  1 2 3 4 5 6 7 8\nctxt 99\nprocesses 12345\nprocs_running 2\n")
    real = ac.Path
    monkeypatch.setattr(ac, "Path", lambda p: stat if p == "/proc/stat" else real(p))
    assert ac.machine_forks() == 12345
    stat.write_text("cpu  1 2 3 4\n")
    assert ac.machine_forks() is None


def test_stat_window_reports_read_times_fields_and_per_cpu_busy():
    p0 = {
        "t": 10.0,
        "rows": {
            "cpu": [1, 0, 1, 100, 0, 0, 0, 0, 0, 0],
            "cpu0": [1, 0, 1, 50, 0, 0, 0, 0, 0, 0],
            "cpu1": [0, 0, 0, 50, 0, 0, 0, 0, 0, 0],
        },
    }
    p1 = {"t": 11.5, "rows": {"cpu": [5, 0, 3, 300, 2, 1, 0, 0, 0, 0],
                              "cpu0": [4, 0, 2, 150, 1, 1, 0, 0, 0, 0],
                              "cpu1": [1, 0, 1, 150, 1, 0, 0, 0, 0, 0]}}  # fmt: skip
    w = ac.stat_window(p0, p1, 10.1, 11.4)
    assert w["read0_s"] == -0.1 and w["load_end_s"] == 1.3 and w["read1_s"] == 1.4
    assert w["cpu_delta"]["user"] == 4 and w["cpu_delta"]["idle"] == 200
    assert w["cpu_delta"]["iowait"] == 2 and w["cpu_delta"]["irq"] == 1
    # busy per CPU leaves out idle and iowait: cpu0 3+1+1 = 5, cpu1 1+1 = 2
    assert w["per_cpu_busy"] == {"cpu0": 5, "cpu1": 2}
    assert ac.stat_window(None, p1, 0.0, 1.0) is None
