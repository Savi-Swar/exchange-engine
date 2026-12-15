"""scripts/auction_ceiling_report.py on synthetic rounds."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "auction_ceiling_report", REPO / "scripts" / "auction_ceiling_report.py"
)
rep = importlib.util.module_from_spec(spec)
sys.modules["auction_ceiling_report"] = rep
spec.loader.exec_module(rep)


def grpc(ach, *, errors=0, rc=0, srv=60.0, lg=40.0, **kw):
    r = {
        "layer": "grpc", "rep": 0, "offered_per_s": 2 * int(ach), "threads": 64,
        "rc": rc, "errors": errors, "ok": int(ach * 4), "achieved_per_s": ach,
        "rtt_us": {"p99": 900}, "server_cpu_cores": 2.0, "loadgen_cpu_cores": 1.2,
        "machine_busy_cores": 3.3, "server_cpu_us_per_auction": srv,
        "loadgen_cpu_us_per_auction": lg,
    }  # fmt: skip
    r.update(kw)
    return r


def inproc(p, agg, cpu):
    return {"layer": "inproc", "processes": p, "aggregate_per_s": agg,
            "cpu_us_per_auction": cpu, "machine_busy_cores": float(p)}  # fmt: skip


def result(rounds):
    return {"cpu_model": "X", "cpus": 4, "partial": False, "rounds": rounds}


def test_the_ceiling_is_the_best_round_without_errors():
    s = rep.summarize(
        result(
            [
                inproc(1, 1_500_000.0, 0.6),
                inproc(4, 4_000_000.0, 0.9),
                grpc(30_000.0, srv=58.0, lg=37.0),
                grpc(40_000.0, errors=3),  # higher, but lost calls
                grpc(41_000.0, rc=1),
                grpc(20_000.0),
            ]
        )
    )
    assert s["grpc"]["ceiling_per_s"] == 30_000.0 and s["grpc"]["rounds"] == 2
    assert s["inproc"]["one_process_per_s"] == 1_500_000.0
    assert s["inproc"]["processes"] == 4 and s["inproc"]["aggregate_per_s"] == 4e6
    assert s["cores_for_1m"] == {
        "grpc_server_and_loadgen": 95.0,
        "grpc_server_only": 58.0,
        "inproc_core": 0.6,
    }


def test_profile_fields_come_from_the_rounds_that_have_them():
    threads = {"a": {"threads": 1, "cores": 0.3}, "b": {"threads": 4, "cores": 0.1}}
    perf = {"by_dso": ["  40.00%  [kernel.kallsyms]", "  30.00%  libgrpc.so.29.0.0",
                       "   5.00%  libgpr.so.29.0.0", "   8.00%  libabsl_base.so.1",
                       "   4.00%  libabsl_synchronization.so.1", "   6.00%  libc.so.6",
                       "   1.00%  ld-linux-x86-64.so.2"]}  # fmt: skip
    s = rep.summarize(
        result(
            [
                grpc(10_000.0, server_threads=threads, forks_per_auction=0.4),
                grpc(30_000.0, server_threads=threads, forks_per_auction=0.25, perf=perf),
                grpc(20_000.0, perf={"by_dso": []}),
            ]
        )
    )
    assert s["threads_alive_share_of_server_cpu"] == [0.2, 0.2]
    assert s["forks_per_auction"] == [0.25, 0.4]
    (p,) = s["perf"]
    assert p["offered_per_s"] == 60_000
    assert p["shares"] == {"kernel": 40.0, "grpc": 35.0, "absl": 12.0, "libc": 6.0,
                           "other": 1.0}  # fmt: skip
    assert "perf" not in rep.summarize(result([grpc(1.0)]))


def log(tmp_path, name, *results, built="a" * 40, rc=0):
    p = tmp_path / name / "x" / "offload.log"
    p.parent.mkdir(parents=True)
    body = "".join(f"==CEIL_JSON_BEGIN\n{json.dumps(r)}\n==CEIL_JSON_END\n" for r in results)
    p.write_text(f"BUILD_OK\n{built}\nMODEL: X\n{body}--- rc={rc} seconds=9\n")
    return str(p)


def test_build_then_check_and_check_catches_an_edit(tmp_path):
    good = result([grpc(30_000.0)])
    out = tmp_path / "r.json"
    assert rep.main(["build", str(out), "c" * 40, "doc", log(tmp_path, "111", good)]) == 0
    d = json.loads(out.read_text())
    (x,) = d["runners"]
    assert x["run"] == "111" and x["built_commit"] == "a" * 40 and x["command_rc"] == 0
    assert rep.main(["check", str(out)]) == 0
    x["summary"]["grpc"]["ceiling_per_s"] = 31_000.0
    out.write_text(json.dumps(d))
    assert rep.main(["check", str(out)]) == 1


def test_build_refuses_two_results_or_a_partial_one(tmp_path):
    r = result([grpc(1.0)])
    two = log(tmp_path, "1", r, r)
    with pytest.raises(SystemExit, match="2 results"):
        rep.main(["build", str(tmp_path / "o.json"), "c", "d", two])
    partial = log(tmp_path, "2", {**r, "partial": True})
    with pytest.raises(SystemExit, match="partial"):
        rep.main(["build", str(tmp_path / "o.json"), "c", "d", partial])


def test_build_records_the_commands_rc_from_the_log(tmp_path):
    """A job whose command failed keeps its rc (mutant R25: rc always 0)."""
    out = tmp_path / "r.json"
    bad = log(tmp_path, "222", result([grpc(30_000.0)]), rc=1)
    assert rep.main(["build", str(out), "c" * 40, "doc", bad]) == 0
    (x,) = json.loads(out.read_text())["runners"]
    assert x["command_rc"] == 1
