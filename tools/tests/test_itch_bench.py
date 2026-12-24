"""scripts/itch_bench.py: the contention flag, the committed (public) form of the machine
samples (process categories, never names), summarize(), and the harness loop's wiring
with a fake sampler and fake handler. No market data; the samples are made up."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    sys.path.insert(0, str(REPO / "scripts"))
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


bench = load("itch_bench")

MET = {"quiet_gate_met": True, "load_gate_met": True}


def sample(busy=(), big=()) -> dict:
    return {
        "load_1m": 0.8,
        "over_half_core": [{"pid": 1, "pcpu": p, "comm": "python"} for p in busy],
        "resident_1gb": [{"pid": 2, "rss_mb": 1500, "pcpu": 1.0, "comm": "x"} for _ in big],
        "top10": [
            "101.0 900000 /Users/someone/.venv/bin/python",
            "20.0 1000 /System/Library/mds_stores",
            "3.0 10 top",
            "1.0 10 zsh",
        ],
        "pmset": [
            "hibernatefile        /var/vm/sleepimage",
            "sleep                0 (sleep prevented by Claude, caffeinate, Grok Bot Helper)",
            "lowpowermode         0",
        ],
    }


def test_quiet_run_is_not_contended():
    assert not bench.contended(MET, sample(), sample())


def test_a_foreign_busy_process_before_or_after_marks_contention():
    # The PR 172 busy run: a foreign python at a full core with the gate met.
    assert bench.contended(MET, sample(busy=[101.0]), sample())
    assert bench.contended(MET, sample(), sample(busy=[55.0]))


def test_a_foreign_large_process_marks_contention():
    assert bench.contended(MET, sample(big=[1]), sample())


def test_a_missed_gate_marks_contention():
    assert bench.contended({"quiet_gate_met": True, "load_gate_met": False}, sample())
    assert bench.contended({"quiet_gate_met": False}, sample())


def test_public_form_keeps_counts_and_three_categories_only():
    pub = bench.public_state(sample(busy=[101.0], big=[1]))
    assert pub["over_half_core_count"] == 1 and pub["resident_1gb_count"] == 1
    assert pub["top3"] == [
        {"category": "other", "pcpu": 101.0},
        {"category": "system", "pcpu": 20.0},
        {"category": "system", "pcpu": 3.0},
    ]
    assert pub["pmset"] == [
        "hibernatefile        /var/vm/sleepimage",
        "sleep                0 (sleep prevented by 3 processes: claude/session, system, other)",
        "lowpowermode         0",
    ]
    text = json.dumps({k: v for k, v in pub.items() if k != "pmset"})
    assert "/" not in text and "pid" not in text
    proc_text = json.dumps([pub["top3"], pub["pmset"]])
    for name in ("python", "mds_stores", "top", "Claude", "caffeinate", "Grok"):
        assert name not in proc_text, name


def test_public_doc_has_no_home_directory():
    home = str(Path.home())
    proc = {"machine_before": sample(), "machine_after": sample(), "result": {}}
    doc = {
        "input": {"name": "day.gz"},
        "args": {"input": f"{home}/x/day.gz", "out": f"{home}/x/raw.json", "rounds": 6},
        "argv": ["itch_bench.py", "--input", f"{home}/x/day.gz"],
        "processes": [proc],
        "python": {},
    }
    pub = bench.public_doc(doc)
    assert home not in json.dumps(pub)
    assert pub["args"]["input"] == "data/day.gz" and pub["argv"][-1] == "data/day.gz"
    assert pub["args"]["out"] == "~/x/raw.json" and pub["args"]["rounds"] == 6


def test_the_category_table_names_only_categories():
    cases = {
        "claude": "claude/session",
        "/Applications/Claude.app/Contents/MacOS/Claude": "claude/session",
        "Claude Helper (Renderer)": "claude/session",
        "cc1plus": "build/compile",
        "/usr/bin/ld": "build/compile",
        "ninja": "build/compile",
        "Google Chrome Helper (Renderer)": "browser",
        "com.docker.backend": "docker/vm",
        "kernel_task": "system",
        "WindowServer": "system",
        "mds_stores": "system",
        "com.apple.DriverKit-AppleBCMWLAN": "system",
        "/usr/libexec/trustd": "system",
        "python": "other",
        "Grok Bot Helper": "other",
    }
    for comm, cat in cases.items():
        assert bench.category(comm) == cat, comm
    assert {
        "claude/session",
        "build/compile",
        "browser",
        "docker/vm",
        "system",
        "other",
    } == bench.CATEGORY_SET


def check_process_fields(pub: dict) -> int:
    vals = bench.process_values(pub)
    assert vals and set(vals) <= bench.CATEGORY_SET, set(vals) - bench.CATEGORY_SET
    return len(vals)


def test_the_committed_result_holds_only_categories():
    pub = json.loads((REPO / "bench/results/itch-handler-bx-20261224.json").read_text())
    assert check_process_fields(pub) > 0
    for rec in pub["processes"] + list(pub["python"].values()):
        for k in ("machine_before", "machine_after"):
            for ln in rec[k]["pmset"]:
                if "prevented" in ln:
                    assert ln.split("(")[1].startswith("sleep prevented by "), ln


def test_process_values_refuses_a_name():
    pub = {"processes": [{"machine_before": bench.public_state(sample())}], "python": {}}
    check_process_fields(pub)
    pub["processes"][0]["machine_before"]["top3"][0]["category"] = "python"
    with pytest.raises(AssertionError):
        check_process_fields(pub)
    pub["processes"][0]["machine_before"] = bench.public_state(sample())
    pub["processes"][0]["machine_before"]["pmset"][1] = "sleep 0 (sleep prevented by Claude)"
    with pytest.raises(AssertionError):
        check_process_fields(pub)
    pub["processes"][0]["machine_before"] = sample()  # a raw sample
    with pytest.raises(AssertionError):
        check_process_fields(pub)


# summarize(): pure over a doc.


def proc(rnd, arm, passes, contended=False):
    return {
        "round": rnd,
        "arm": arm,
        "contended": contended,
        "result": {"runs": [{"ns_per_msg": x} for x in passes]},
    }


def doc_of(procs, python=None):
    return {"messages": 1000, "processes": procs, "python": python or {}}


def test_summary_arm_figure_is_the_median_of_process_medians():
    # Process medians 10, 20, 90 (and 30 for map): the arm figure is 20, not the min 10.
    procs = [
        proc(0, "vector", [9, 10, 11]),
        proc(0, "map", [29, 30, 31]),
        proc(0, "map", [30, 30, 30]),
        proc(0, "vector", [19, 20, 21]),
        proc(1, "map", [30, 30, 30]),
        proc(1, "vector", [89, 90, 91]),
        proc(1, "vector", [20, 20, 20]),
        proc(1, "map", [30, 30, 30]),
    ]
    s = bench.summarize(doc_of(procs))
    v = s["arms"]["vector"]
    assert v["processes"] == 4 and v["ns_per_msg_median"] == 20.0
    assert v["ns_per_msg_min"] == 10.0 and v["ns_per_msg_max"] == 90.0
    assert v["noise_floor_ns"] == 80.0 and v["msgs_per_sec_median"] == 50_000_000


def test_summary_ratio_is_map_over_vector_from_the_rounds_pooled_passes():
    # Round 0 (vector first): vector passes 10,10,10 and 12,13,14 pool to median 11.0
    # (the median of the process medians would be 11.5); map passes all 22: ratio 2.0.
    # Round 1 (map first): map 15, vector 10: ratio 1.5.
    procs = [
        proc(0, "vector", [10, 10, 10]),
        proc(0, "map", [22, 22, 22]),
        proc(0, "map", [22, 22, 22]),
        proc(0, "vector", [12, 13, 14]),
        proc(1, "map", [15, 15, 15]),
        proc(1, "vector", [10, 10, 10]),
        proc(1, "vector", [10, 10, 10]),
        proc(1, "map", [15, 15, 15]),
        proc(2, "vector", [10, 10, 10]),  # a round still running: skipped
    ]
    s = bench.summarize(doc_of(procs))
    assert s["map_over_vector_by_order"] == {"vector_first": [2.0], "map_first": [1.5]}
    assert s["map_over_vector_median"] == 1.75
    assert s["vector_faster_in_every_round"] and s["vector_faster_in_each_order"]


def test_summary_counts_contended_python_rows_too():
    procs = [proc(0, "vector", [10]), proc(0, "map", [20], contended=True)]
    python = {
        "top24": {"contended": True, "runs": [{"ns_per_msg": 300.0}]},
        "all": {"contended": False, "runs": [{"ns_per_msg": 600.0}]},
    }
    s = bench.summarize(doc_of(procs, python))
    assert s["contended_processes"] == 2
    assert s["python_top24"]["ns_per_msg_median"] == 300.0
    assert s["python_all_over_vector"] == 60.0


def test_bg_work_is_false_only_when_every_process_ran_under_a_hard_lock():
    hard = {"machine_before": {"bench_lock": "lane 2026-12-24T09:16:35Z HARD what"}}
    soft = {"machine_before": {"bench_lock": "lane 2026-12-24T09:16:35Z SOFT what"}}
    none = {"machine_before": {"bench_lock": None}}
    assert bench.bg_work([hard, hard]) is False
    assert bench.bg_work([hard, soft]) is True
    assert bench.bg_work([hard, none]) is True


def test_the_load_gate_is_met_only_under_max_load(monkeypatch):
    monkeypatch.setattr(bench, "cool_down", lambda limit, cap: {"quiet_gate_met": True})

    class A:
        gate, gate_cap_s, max_load = 1.5, 0.0, 1.5

    monkeypatch.setattr(bench.os, "getloadavg", lambda: (2.0, 0.0, 0.0))
    g = bench.quiet_gate(A)
    assert g["load_gate_met"] is False and g["load_1m"] == 2.0
    assert bench.contended(g, sample())
    monkeypatch.setattr(bench.os, "getloadavg", lambda: (1.2, 0.0, 0.0))
    assert bench.quiet_gate(A)["load_gate_met"] is True


def test_the_load_gate_waits_for_the_load_to_drop_within_its_cap(monkeypatch):
    monkeypatch.setattr(bench, "cool_down", lambda limit, cap: {"quiet_gate_met": True})
    clock = iter(range(0, 10_000, 10))  # a fake clock: 10 s per reading, no real sleep
    monkeypatch.setattr(bench.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(bench.time, "sleep", lambda s: None)

    class A:
        gate, gate_cap_s, max_load = 1.5, 60.0, 1.5

    loads = iter([3.0, 2.0, 1.6, 1.0, 9.0])  # under 1.5 on the 4th reading
    monkeypatch.setattr(bench.os, "getloadavg", lambda: (next(loads), 0.0, 0.0))
    g = bench.quiet_gate(A)
    assert g["load_gate_met"] is True and g["load_1m"] == 1.0 and next(loads) == 9.0
    # Load that never drops: gives up at the cap, not met.
    monkeypatch.setattr(bench.os, "getloadavg", lambda: (2.0, 0.0, 0.0))
    g = bench.quiet_gate(A)
    assert g["load_gate_met"] is False and 60 <= g["waited_s"] <= 80


# The harness loop, with a fake sampler, gate, handler and converter.


def run_fake_harness(tmp_path, monkeypatch, lock, busy=(3, 21), missed=()):
    """10 handler processes (2 rounds of 4 + top10), then the converter's top24 and all
    rows. Sample n: process n // 2, before if n is even, after if odd (handler processes
    take samples 0-19, top24 20-21, all 22-23). Gate call k: process k (top24 is 10,
    all is 11). `busy` samples see a foreign process at 0.9 cores; `missed` gates fail."""
    samples = iter(range(10_000))
    gates = iter(range(10_000))

    def fake_state():
        m = sample(busy=[90.0] if next(samples) in busy else ())
        m["bench_lock"] = lock
        return m

    def fake_gate(a):
        met = next(gates) not in missed
        return {"quiet_gate_met": met, "load_gate_met": True, "cpubusy": 0.2}

    def fake_handler(a, arm):
        ns = {"vector": 10.0, "map": 20.0}.get(arm, 2.0)
        return {"runs": [{"ns_per_msg": ns}] * a.repeat, "counters": {"messages": 1000}}

    monkeypatch.setattr(bench, "state", fake_state)
    monkeypatch.setattr(bench, "quiet_gate", fake_gate)
    monkeypatch.setattr(bench, "run_handler", fake_handler)
    monkeypatch.setattr(bench, "run_python", lambda a, t, runs: [{"ns_per_msg": 300.0}] * runs)
    monkeypatch.setattr(bench, "run_text", lambda cmd: "x")
    monkeypatch.setattr(bench, "lock_line", lambda: lock)
    day = tmp_path / "day.itch"
    day.write_bytes(b"\0\0")
    counts = tmp_path / "counts.json"
    counts.write_text(json.dumps({"add_orders": {"AAA": 3, "BBB": 1}}))
    out, pub = tmp_path / "raw.json", tmp_path / "pub.json"
    argv = ["--handler", "h", "--input", str(day), "--rounds", "2", "--repeat", "2"]
    argv += ["--python-runs", "2", "--tracked", "10", "--counts", str(counts)]
    argv += ["--out", str(out), "--public-out", str(pub)]
    assert bench.main(argv) == 0
    return json.loads(out.read_text()), json.loads(pub.read_text())


def flagged(raw):
    hp = [i for i, p in enumerate(raw["processes"]) if p["contended"]]
    return hp, sorted(k for k, r in raw["python"].items() if r["contended"])


def test_the_loop_flags_a_process_from_its_before_sample_or_its_gate(tmp_path, monkeypatch):
    # Process 2: busy before-sample (4); process 5: missed gate; the converter's top24 row:
    # missed gate (call 10); its all row: busy before-sample (22). Nothing else.
    raw, _ = run_fake_harness(tmp_path, monkeypatch, None, busy=(4, 22), missed=(5, 10))
    assert flagged(raw) == ([2, 5], ["all", "top24"])
    assert raw["summary"]["contended_processes"] == 4


def test_the_loop_flags_a_process_from_its_after_sample(tmp_path, monkeypatch):
    raw, pub = run_fake_harness(tmp_path, monkeypatch, None)
    assert flagged(raw) == ([1], ["top24"])
    flags = [(p["round"], p["slot"], p["contended"]) for p in raw["processes"]]
    assert flags[1] == (0, 1, True) and sum(f[2] for f in flags) == 1
    assert len(raw["processes"]) == 10 and set(raw["python"]) == {"top24", "all"}
    assert raw["python"]["top24"]["contended"] and not raw["python"]["all"]["contended"]
    s = raw["summary"]
    assert s["contended_processes"] == 2 and s["map_over_vector_median"] == 2.0
    assert raw["bg_work"] is True  # no lock
    assert check_process_fields(pub) == 2 * 12 * 6  # 12 records x 2 samples x (3 + 3)
    assert pub["summary"] == s


def test_the_loop_records_no_background_work_under_a_hard_lock(tmp_path, monkeypatch):
    raw, _ = run_fake_harness(tmp_path, monkeypatch, "lane 2026-12-24T09:16:35Z HARD x")
    assert raw["bg_work"] is False
