"""The drop diagnosis (scripts/repl_drop_diag.py): its limits, its rows and their order, and the
seconds it reads them from, on made-up samples."""

import importlib.util
import os
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("repl_drop_diag", REPO / "scripts/repl_drop_diag.py")
D = importlib.util.module_from_spec(spec)
sys.modules["repl_drop_diag"] = D
spec.loader.exec_module(D)

HZ = os.sysconf("SC_CLK_TCK")
RATE = 1000
PARTS = {f"{q}_us": 0 for q in D.PARTS}


def means(**kw) -> dict:
    base = {"run": 0.2, "wait": 0.2, "blocked": 0.1, "asleep": 0.5}
    return base | {"long": 0.2, "disk": 0.2, "idle_cores": 0.5} | kw


@pytest.mark.parametrize(
    ("share", "want"), [(1.0, "C"), (0.95, "C"), (0.949, "m"), (0.70, "m"), (0.699, "D"), (0, "D")]
)
def test_second_class(share, want):
    assert D.second_class(share * RATE, RATE) == want


def test_split_adds_up_to_one():
    s = D.split(0.3, 0.1, passes=0.8, passes_cpu=0.25)
    assert s["blocked"] == pytest.approx(0.45)
    assert sum(s.values()) == pytest.approx(1)
    # waiting for a CPU inside a pass is not blocked, and nothing goes below zero
    assert D.split(0.2, 0.6, passes=0.7, passes_cpu=0.2)["blocked"] == 0
    assert D.split(0.9, 0.3, passes=1.0, passes_cpu=0.1)["asleep"] == 0


ROW_CASES = [
    ("waits_for_cpu", {"wait": 0.30, "idle_cores": 0.24}, {"wait": 0.29}),
    ("waits_for_cpu", {"wait": 0.30, "idle_cores": 0.24}, {"idle_cores": 0.25}),
    ("own_work", {"run": 0.50, "long": 0.50}, {"run": 0.49}),
    ("own_work", {"run": 0.50, "long": 0.50}, {"long": 0.49}),
    ("blocked_in_pass", {"blocked": 0.30}, {"blocked": 0.29}),
    ("syncs", {"asleep": 0.50, "disk": 0.50}, {"disk": 0.49}),
    ("syncs", {"asleep": 0.50, "disk": 0.50}, {"asleep": 0.49}),
    ("before_the_loop", {"disk": 0.09, "long": 0.09}, {"disk": 0.10}),
    ("before_the_loop", {"disk": 0.09, "long": 0.09}, {"long": 0.10}),
    ("before_the_loop", {"disk": 0.09, "long": 0.09}, {"asleep": 0.49}),
]


@pytest.mark.parametrize(("row", "at", "less"), ROW_CASES)
def test_each_row_at_its_limit_and_just_short(row, at, less):
    assert D.rows(means(**at), []) == [row]
    assert D.rows(means(**at | less), []) == []


def test_two_rows_at_once_come_in_the_tables_order():
    both = means(run=0.5, long=0.9, wait=0.4, idle_cores=0.0, asleep=0.1)
    assert D.rows(both, []) == ["waits_for_cpu", "own_work"]


def test_the_followers_are_read_only_when_the_leader_sleeps_and_both_agree():
    busy, idle = means(run=0.6, long=0.6, asleep=0.1), means(disk=0.0, long=0.0)
    assert D.rows(idle, [busy, busy]) == ["followers_own_work"]
    assert D.rows(idle, [busy, idle]) == ["before_the_loop"]
    assert D.rows(means(asleep=0.4), [busy, busy]) == []
    assert D.rows(busy, [busy, busy]) == ["own_work"]
    assert D.rows(idle, [idle, idle]) == ["before_the_loop"]


def test_ruled_out():
    assert D.ruled_out(means(wait=0.1, long=0.1, disk=0.1)) == []
    assert D.ruled_out(means(wait=0.09)) == ["waits_for_cpu"]
    assert D.ruled_out(means(wait=0.9, idle_cores=1.0)) == ["waits_for_cpu"]
    assert D.ruled_out(means(long=0.09)) == ["own_work"]
    assert D.ruled_out(means(disk=0.09)) == ["syncs"]


def attempt(rows, n=5, info=False, out=()):
    return {"rows": list(rows), "dropped_s": n, "info": info, "out": list(out)}


def test_verdict_needs_three_dropped_attempts_and_three_quarters():
    a = attempt(["own_work"], out=["syncs"])
    v = D.verdict([a, a, attempt([], n=2)])
    assert (v["row"], v["dropped_attempts"]) == ("too_few_dropped", 2)
    assert D.verdict([a, a, attempt([], n=3)])["row"] == "no_single_row"  # 2 of 3
    v = D.verdict([a, a, a, attempt(["syncs", "own_work"][:1], info=True)])
    assert (v["row"], v["also"], v["out"]) == ("own_work", [], [])
    assert (v["dropped_info_on"], v["dropped_info_off"]) == ([1, 1], [3, 3])


def test_verdict_names_the_first_row_and_keeps_the_others():
    v = D.verdict([attempt(["waits_for_cpu", "own_work"], out=["syncs"])] * 3)
    assert (v["row"], v["also"], v["out"]) == ("waits_for_cpu", ["own_work"], ["syncs"])


def test_plan_is_the_one_written_down():
    for model, low, high in [
        ("AMD EPYC 7763 64-Core Processor", 23_629, 32_000),
        ("AMD EPYC 9V45 96-Core Processor", 38_055, 45_255),
        ("Intel(R) Xeon(R) 6975P-C", 45_255, 53_817),
        ("another", 23_629, 32_000),
    ]:
        p = D.plan(model)
        kinds = [(x["system"], x["rate"], x["window_s"]) for x in p]
        assert kinds.count((D.R.OURS_GRPC, low, 60)) == 6
        assert kinds.count((D.R.OURS_GRPC, high, 15)) == 6
        assert kinds.count((D.R.OURS_GRPC, 16_000, 60)) == 2
        assert kinds.count((D.R.OURS_BINARY, low, 60)) == 2
        assert len(p) == 16
        for k in set(kinds):
            on = [x["info"] for x in p if (x["system"], x["rate"], x["window_s"]) == k]
            assert sum(on) * 2 == len(on)


def test_slow_pass_lines_are_read():
    line = (
        "raft-slow-pass replica=2 t_ns=5000 late_us=1 pass_us=70 step_us=1 meta_us=2 snapshot_us=3 "
        "rewrite_us=4 append_us=5 send_us=6 restore_us=7 apply_us=8 image_us=9 extend_us=10 "
        "cpu_us=60 vcsw=1 ivcsw=2 role=L term=4"
    )
    (p,) = D.slow_passes(f"noise\n{line}\nraft-other x=1\n")
    assert (p["pass_us"], p["role"], p["term"], p["extend_us"]) == (70, "L", 4, 10)
    source = (REPO / "src/raft/slow_pass.h").read_text()
    assert all(f'"{q}"' in source for q in D.PARTS) and len(D.PARTS) == 10


def test_store_threads_are_the_unnamed_ones():
    names = {7: "exchange_server", 8: "exchange_server", 9: "raft-loop", 10: "grpc_global_tim"}
    assert D.store_threads(names, 7, "exchange_server") == [8]


# ---- seconds


def made(per_s, run=0.1, wait=0.0, disk=False, idle=2.0, step=0.05, skip=()):
    """Samples of three equal replicas: per_s orders applied in each second of load."""
    out, done = [], 0.0
    n = round(len(per_s) / step)
    for i in range(-20, n + 20):
        s = i * step
        if 0 <= i - 1 < n:
            done += per_s[min(len(per_s) - 1, int((i - 1) * step))] * step
        if any(a <= s < b for a, b in skip):
            continue
        t = 10**12 + round(s * 1e9)
        r = {"bytes": round(done) * 48, "run": s * run * 1e9, "wait": s * wait * 1e9}
        r |= {"disk": disk, "cpu": s * HZ}
        out.append({"t": t, "r": [dict(r) for _ in range(3)], "idle": s * idle * HZ})
    return out


def a_pass(at_s, ms, term=1, cpu=1.0, **parts):
    us = round(ms * 1000)
    d = {"t_ns": 10**12 + round(at_s * 1e9), "pass_us": us, "cpu_us": round(us * cpu)}
    return d | PARTS | {f"{k}_us": v for k, v in parts.items()} | {"term": term, "role": "L"}


SPEC = {"rate": RATE, "window_s": 7}  # 10 s of load: seconds 1 to 8 are read


def analyse(samples, passes=(), terms=(1, 1)):
    return D.analyse(samples, [list(passes), [], []], 0, terms, SPEC)


def test_the_seconds_are_the_loads_own():
    a = analyse(made([1000] * 4 + [400] * 3 + [800] + [1000] * 2))
    assert a["seconds"] == "CCCDDDmC"
    assert a["dropped_s"] == 3
    assert a["dropped"]["leader"]["applied"] == pytest.approx(400, rel=0.02)
    assert a["clean"]["leader"]["applied"] == pytest.approx(1000, rel=0.02)
    assert a["before_first_drop"]["k"] == 3
    assert a["dropped"]["leader"]["idle_cores"] == pytest.approx(2)
    assert a["dropped"]["leader"]["server_cores"] == pytest.approx(1)


def test_the_load_begins_at_the_sample_before_the_first_growth():
    samples = made([1000] * 10)
    grew = next(i for i, x in enumerate(samples) if x["r"][0]["bytes"] > 0)
    first = D.seconds(samples, [[], [], []], 0, SPEC)[0]
    assert (first["k"], first["t"]) == (1, samples[grew - 1]["t"] + 10**9)


def test_no_load_reads_nothing():
    a = analyse(made([0] * 10))
    assert (a["seconds"], a["dropped_s"], a["rows"], a["out"]) == ("", 0, [], [])


def test_a_gap_in_the_samples_takes_its_seconds_out():
    a = analyse(made([400] * 10, skip=[(3.3, 3.7)]))
    assert a["seconds"] == "DDuDDDDD"


def test_two_dropped_seconds_are_not_a_dropped_attempt():
    a = analyse(made([1000] * 4 + [400] * 2 + [1000] * 4))
    assert (a["dropped_s"], a["rows"], a["out"]) == (2, [], [])


def test_long_passes_split_by_step_and_entries():
    passes = [a_pass(k / 5, 190, apply=150_000, append=38_000) for k in range(50)]
    a = analyse(made([400] * 10, run=0.95), passes)
    d = a["dropped"]["leader"]
    assert d["long"] == pytest.approx(0.95, rel=0.02)
    assert d["entries_per_pass"] == pytest.approx(80, rel=0.03)
    assert d["part_us_per_entry"]["apply"] == pytest.approx(1875, rel=0.03)
    assert d["part_us_per_entry"]["append"] == pytest.approx(475, rel=0.03)
    assert a["rows"] == ["own_work"]
    assert a["out"] == ["waits_for_cpu", "syncs"]


def test_a_short_pass_is_not_a_long_one_and_low_cover_states_no_batch():
    passes = [a_pass(k / 5, 49, apply=49_000) for k in range(50)]
    d = analyse(made([400] * 10, run=0.95), passes)["dropped"]["leader"]
    assert d["long"] == 0
    assert d["entries_per_pass"] is None


def test_blocked_passes_and_store_threads_in_disk_waits():
    passes = [a_pass(k / 5, 190, cpu=0.1, append=180_000) for k in range(50)]
    a = analyse(made([400] * 10, run=0.1), passes)
    assert a["rows"] == ["blocked_in_pass"]
    assert analyse(made([400] * 10, disk=True))["rows"] == ["syncs"]
    assert analyse(made([400] * 10))["rows"] == ["before_the_loop"]


def test_seconds_from_an_election_on_are_not_dropped_ones():
    passes = [a_pass(2.5, 10), a_pass(5.5, 10, term=2), a_pass(6, 10, term=2)]
    a = analyse(made([400] * 10), passes, terms=(1, 2))
    assert a["seconds"] == "DDDDEEEE"
    assert a["election_at_s"] == pytest.approx(5.5, abs=0.06)
    # an election that no logged pass dates: no second is known to come before it
    assert analyse(made([400] * 10), terms=(1, 2))["seconds"] == "EEEEEEEE"
    assert analyse(made([400] * 10), terms=None)["seconds"] == "DDDDDDDD"


def test_rounded_keeps_the_shape():
    assert D.rounded({"a": [1.23456, None, "x", True], "b": 3}) == {
        "a": [1.2346, None, "x", True],
        "b": 3,
    }
