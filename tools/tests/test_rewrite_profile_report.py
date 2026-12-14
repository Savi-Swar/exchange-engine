"""scripts/rewrite_profile_report.py: the log rewrite's parts per replica and run."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "rewrite_profile_report", REPO / "scripts" / "rewrite_profile_report.py"
)
rp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rp)

C25, C50 = rp.C25, rp.C50
BUCKETS = 24


def stage(count: int, sum_ns: int, bucket: int = 10) -> dict:
    hist = [0] * BUCKETS
    hist[bucket] = count
    return {"count": count, "sum_ns": sum_ns, "hist": hist}


def info(n: int, wall_us: float, parts_us: dict, cpu_us: float, **counters) -> dict:
    """A replica's Info after n rewrites of these mean times (us)."""
    st = {
        "rewrite": stage(n, int(n * wall_us * 1000), bucket=12),
        "rewrite_cpu": stage(n, int(n * cpu_us * 1000)),
    }
    for p in rp.PARTS:
        st["rewrite_" + p] = stage(n, int(n * parts_us.get(p, 0) * 1000))
    d = {"raft_stages": st}
    for k in rp.COUNTERS:
        d[k] = counters.get(k, 0)
    return d


ZERO = info(0, 0, {}, 0)


def row(cell: str, lead: int = 0, after=None) -> dict:
    after = after or [
        info(
            4,
            3000,
            {"write": 2000, "flush": 500, "aside": 100},
            1200,
            rewrite_entries=4000,
            rewrite_bytes=4 * 102400,
            rewrite_voluntary_switches=8,
            rewrite_involuntary_switches=2,
        ),
        info(2, 5000, {"write": 3000}, 1000, rewrite_entries=1000, rewrite_bytes=2048),
        ZERO,
    ]
    return {
        "cell": cell,
        "arm": "change",
        "pair": 0,
        "leader": lead,
        "leader_after": lead,
        "elections_during_run": 0,
        "loadgen": {"rtt": {"p99_ns": 1_500_000}},
        "mem_available_min_kb": 12_000_000,
        "replicas_vmhwm_kb": [1, 2, 3],
        "raft_before": [ZERO, ZERO, ZERO],
        "raft_after": after,
    }


def test_a_replicas_means_are_per_rewrite():
    p = rp.run_profile(row(C25))["leader"]
    assert p["rewrites"] == 4
    assert p["wall_us"] == 3000 and p["cpu_us"] == 1200 and p["not_running_us"] == 1800
    assert p["parts_us"]["write"] == 2000 and p["parts_us"]["flush"] == 500
    assert p["parts_us"]["close"] == 0
    assert p["entries"] == 1000 and p["kib"] == 100
    assert p["voluntary_switches"] == 2 and p["involuntary_switches"] == 0.5
    # Its rewrites are in the bucket of 2,048 to 4,096 us: all over 1 ms.
    assert p["at_least_1ms"] == 4 and p["wall_us_at_most_p99"] == 4096


def test_a_replica_with_no_rewrite_and_one_without_the_parts():
    r = row(C25)
    f = rp.run_profile(r)["followers"]
    assert f[0]["rewrites"] == 2 and f[1] == {"rewrites": 0}
    r["raft_after"][2] = {"raft_stages": {"rewrite": stage(1, 1000)}}  # an older build
    assert rp.run_profile(r)["followers"][1] is None


def test_the_cell_summary_keeps_leader_and_followers_apart():
    res = {"rows": [row(C25), row(C25, lead=1), row(C50)]}
    s = rp.summarize(res)
    lead = s[C25]["leader"]
    assert lead["replica_runs_with_rewrites"] == 2
    assert lead["wall_us_range"] == [3000, 5000]
    f = s[C25]["followers"]
    assert f["replica_runs_with_rewrites"] == 2  # replica 2 never rewrote
    assert s[C50]["leader"]["replica_runs_with_rewrites"] == 1


def log_text(result: dict, model="Test CPU", commit="ab" * 20) -> str:
    return (
        f"BUILD_OK\n{commit}\nMODEL: {model}\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result)
        + "\n==AB_JSON_END\n"
    )


def test_build_then_check_and_check_sees_an_edit(tmp_path, capsys):
    res = {"base_args": "x", "change_args": "x", "rows": [row(C25), row(C50)]}
    log = tmp_path / "123" / "o" / "offload.log"
    log.parent.mkdir(parents=True)
    log.write_text(log_text(res))
    out = tmp_path / "r.json"
    assert rp.main(["build", str(out), "c" * 40, "doc", str(log)]) == 0
    d = json.loads(out.read_text())
    assert d["runners"][0]["run"] == "123" and d["runners"][0]["built_commit"] == "ab" * 20
    assert rp.main(["check", str(out)]) == 0
    d["runners"][0]["result"]["rows"][0]["raft_after"][0]["raft_stages"]["rewrite"]["sum_ns"] *= 2
    out.write_text(json.dumps(d))
    assert rp.main(["check", str(out)]) == 1


def test_build_refuses_an_ab(tmp_path):
    res = {"base_args": "x", "change_args": "y", "rows": []}
    log = tmp_path / "1" / "o" / "offload.log"
    log.parent.mkdir(parents=True)
    log.write_text(log_text(res))
    with pytest.raises(SystemExit, match="not an A/A"):
        rp.main(["build", str(tmp_path / "r.json"), "c", "doc", str(log)])
