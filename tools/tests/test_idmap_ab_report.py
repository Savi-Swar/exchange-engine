"""scripts/idmap_ab_report.py on made-up job folders: parity withholds every timing figure
when it fails, change/main ratios with their order groups and A/A, ours/Liquibook for both
builds, the server's paired RTT ratios and cross-arm log check, and `check`."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "idmap_ab_report", REPO / "scripts" / "idmap_ab_report.py"
)
rep = importlib.util.module_from_spec(spec)
sys.modules["idmap_ab_report"] = rep
spec.loader.exec_module(rep)

COMMIT = "e" * 40
FIXTURE = (REPO / "fixtures" / "flow_20k.events.sha256").read_text()[:64]
RATE = {"main": 10e6, "change": 11e6, "liquibook": 12e6}
OPS = rep.sc.EXPECTED_OPS


def time_doc(arm: str, scale: float = 1.0, stream: str = "bx") -> dict:
    r = RATE[arm] * scale
    ns_per = 1e9 / r
    cls = {
        c: {"n": 1000, "sum_ns": 1000 * ns_per, "p50_ns": ns_per, "p99_ns": 3 * ns_per}
        for c in rep.CLASSES
    }
    return {
        "hash": {"fills": "1", "book": "2"},
        "classes": {"add": 5},
        "tsc": {"ticks_per_ns": 1.0, "residual": 0.0001},
        "stamp_overhead_ticks": 0,
        "stream": {"segments": [{"ops": 1000}] * 4},
        "wall": [
            {
                "ops_per_s": r,
                "window_ns": 1,
                "segment_ns": [1000 * ns_per] * 4,
                "ops": OPS[stream],
                "rusage": {"nivcsw": 0},
            }
        ]
        * 5,
        "latency": [{"classes": cls, "ops": OPS[stream]}] * 3,
        "blind": False,
        "pinned": True,
        "host": {
            "cpu_model": "AMD EPYC 7763 64-Core Processor",
            "constant_tsc": True,
            "nonstop_tsc": True,
        },
        "build": {"flags": "-O3"},
    }


def write(d: Path, name: str, doc) -> None:
    (d / f"{name}.json").write_text(json.dumps(doc))


def inproc_dir(tmp: Path, mutate=None) -> Path:
    d = tmp / "inproc"
    d.mkdir()
    (d / "offload.log").write_text(
        f"offload {COMMIT}\ncpu: AMD EPYC 7763 64-Core Processor, nproc 4\n"
        "RESULT idmap_ab_job stage=inproc ok=1 bad=0\n--- rc=0 seconds=600\n"
    )
    for s in rep.STREAMS:
        write(d, f"parity-{s}", {"parity": {"equal": True}})
        for b in ("main", "change"):
            write(d, f"hash-{s}-{b}", time_doc(b, stream=s))
        for i, arm in enumerate(rep.H2H_ORDER):
            write(d, f"time-{s}-{i}-{arm}", time_doc(arm, stream=s))
    sha = {f: {"main": "a" * 64, "change": "a" * 64, "bytes": 48} for f in rep.PARITY_FLOWS}
    sha["fixture"] = {"main": FIXTURE, "change": FIXTURE, "bytes": 48}
    write(d, "replay-parity", {"replay_events_sha256": sha, "parity": 1})
    for fl in rep.REPLAY_FLOWS:
        for i, arm in enumerate(rep.REPLAY_ORDER):
            r = RATE[arm]
            runs = [
                {
                    "msgs_per_sec": r,
                    "p99_ns": 1e9 / r,
                    "p999_ns": 2e9 / r,
                    "max_ns": 9e9 / r,
                    "resting_orders": 7,
                }
            ]
            write(d, f"replay-{fl}-{i}-{arm}", {"runs": runs * 5})
    if mutate:
        mutate(d)
    return d


def test_inproc_ratios_groups_aa_and_liquibook(tmp_path):
    doc = rep.build(COMMIT, inproc_dir(tmp_path), None)
    st = doc["inproc"]
    assert st["job"] == {
        "names_commit": True,
        "rc": 0,
        "result_ok": True,
        "cpu_model": "AMD EPYC 7763 64-Core Processor",
        "nproc": 4,
    }
    assert st["parity"]["ok"] is True
    assert st["soundness"] == []
    bx = st["figures"]["bx"]
    b = bx["rates"]["blended"]
    assert b["ratio"] == pytest.approx(1.1)
    assert b["groups"] == {"main_first": pytest.approx(1.1), "change_first": pytest.approx(1.1)}
    assert b["aa"] == {"main": pytest.approx(1.0), "change": pytest.approx(1.0)}
    assert b["outside_aa"] is True
    assert bx["rates"]["add"]["ratio"] == pytest.approx(1.1)
    assert bx["vs_liquibook"]["blended"]["change_over_liquibook"] == pytest.approx(11 / 12)
    assert bx["vs_liquibook"]["blended"]["main_over_liquibook"] == pytest.approx(10 / 12)
    assert bx["vs_liquibook"]["blended"]["change_groups"] == {
        "change_first": pytest.approx(11 / 12),
        "liquibook_first": pytest.approx(11 / 12),
    }
    assert bx["latency"]["add"]["p99_ns"]["ratio"] == pytest.approx(1 / 1.1)
    assert set(st["figures"]["phases"]["rates"]) >= {"phase_add", "phase_cancel", "phase_match"}
    r = st["figures"]["replay"]["flow_1m"]
    assert r["msgs_per_sec"]["ratio"] == pytest.approx(1.1)
    assert r["max_ns"]["ratio"] == pytest.approx(1 / 1.1)
    assert r["resting_orders"] == [7]


def test_a_ratio_inside_the_aa_spread_or_split_by_order_is_not_outside(tmp_path):
    def noisy(d):  # main-first positions of main 20% faster: A/A 1.2, wider than 1.1
        for s in rep.STREAMS:
            for i in (0, 8):
                write(d, f"time-{s}-{i}-main", time_doc("main", 1.2))

    b = rep.build(COMMIT, inproc_dir(tmp_path, noisy), None)["inproc"]["figures"]["bx"]["rates"][
        "blended"
    ]
    assert b["aa"]["main"] == pytest.approx(1.2)
    assert b["outside_aa"] is False


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: write(d, "parity-flow", {"parity": {"equal": False}}),
        lambda d: write(
            d, "hash-bx-change", {**time_doc("change"), "hash": {"fills": "9", "book": "2"}}
        ),
        lambda d: write(d, "hash-ptlike-change", {**time_doc("change"), "classes": {"add": 6}}),
        lambda d: (d / "hash-phases-main.json").unlink(),
        lambda d: write(
            d, "replay-parity", {**json.loads((d / "replay-parity.json").read_text()), "parity": 0}
        ),
    ],
)
def test_a_parity_failure_withholds_every_timing_figure(tmp_path, mutate):
    st = rep.build(COMMIT, inproc_dir(tmp_path, mutate), None)["inproc"]
    assert st["parity"]["ok"] is False
    assert "figures" not in st


@pytest.mark.parametrize("flow,side", [("reuse_1m", "change"), ("fixture", "both")])
def test_replay_parity_needs_equal_logs_and_the_fixture_hash(tmp_path, flow, side):
    def mutate(d):
        doc = json.loads((d / "replay-parity.json").read_text())
        e = doc["replay_events_sha256"][flow]
        if side == "both":
            e["main"] = e["change"] = "b" * 64  # equal to each other, not to the committed hash
        else:
            e[side] = "c" * 64
        write(d, "replay-parity", doc)

    st = rep.build(COMMIT, inproc_dir(tmp_path, mutate), None)["inproc"]
    assert st["parity"]["replay"][flow] is False and st["parity"]["ok"] is False


def e2e_row(arm, pair, first, p99, inp="i1", ev="e1"):
    return {
        "arm": arm,
        "pair": pair,
        "first": first,
        "log_reproduced": True,
        "log_sha256": {"input": inp, "events": ev},
        "loadgen": {
            "errors": 0,
            "rtt": {"p50_ns": p99 / 4, "p99_ns": p99, "p999_ns": 2 * p99, "max_ns": 9 * p99},
        },
    }


def server_dir(tmp: Path, mutate=None) -> Path:
    d = tmp / "server"
    d.mkdir()
    (d / "offload.log").write_text(
        f"offload {COMMIT}\nRESULT idmap_ab_job stage=server ok=1 bad=0\n--- rc=0 x\n"
    )
    ab = []
    for p, first in enumerate(["base", "change", "change", "base", "base", "change"]):
        ab += [
            e2e_row("base", p, first, 100_000),
            e2e_row("change", p, first, 110_000 if first == "base" else 120_000),
        ]
    write(d, "e2e-ab", {"rows": ab})
    aa = []
    for p, first in enumerate(["base", "change", "base", "change"]):
        aa += [e2e_row("base", p, first, 100_000), e2e_row("change", p, first, 101_000)]
    write(d, "e2e-aa", {"rows": aa})
    for i, arm in enumerate(rep.MEM_ARMS):
        write(
            d,
            f"mem-{i}-{arm}",
            {
                "fit": {
                    "bytes_per_resting_order": 76.0 if arm == "base" else 120.0,
                    "intercept_bytes": 1,
                    "r2": 0.99,
                },
                "final": {"resting_orders": 950_000, "rss_bytes": 2},
                "server_args": [],
            },
        )
    for i, arm in enumerate(rep.CELL_ORDER):
        init = 131_072 if arm == "base" else 2048
        books = [
            {
                "id_initial": init,
                "id_slots": 131_072,
                "pool_initial": 65_536,
                "pool_capacity": 65_536,
                "peak": 50_000,
            }
        ] * 8
        write(
            d,
            f"cell-{i}-{arm}",
            {
                "rounds": [
                    {
                        "replay": {"identical": True},
                        "books": books,
                        "loadgen": {"rtt": {"p99_ns": 9e7, "p999_ns": 1e8}},
                    }
                ]
            },
        )
    if mutate:
        mutate(d)
    return d


def test_server_pairs_groups_aa_memory_and_cells(tmp_path):
    st = rep.build(COMMIT, None, server_dir(tmp_path))["server"]
    assert st["parity"] == {
        "e2e_runs": 20,
        "e2e_logs_reproduced": True,
        "distinct_inputs": 1,
        "equal_inputs_equal_events": True,
        "cells_replay_identical": True,
        "ok": True,
    }
    f = st["figures"]
    assert f["e2e"]["p99_ns"]["groups"] == {
        "base": pytest.approx(1.1),
        "change": pytest.approx(1.2),
    }
    assert f["e2e"]["p99_ns"]["ratio"] == pytest.approx(1.15)
    assert f["e2e_aa"]["p999_ns"]["ratio"] == pytest.approx(1.01)
    assert f["memory"]["base"]["bytes_per_resting_order"] == 76.0
    cells = f["ten_shard_cell"]
    assert [c["books_whose_id_map_grew"] for c in cells] == [0, 8, 8, 0]
    assert cells[1]["id_initial"] == [2048] and cells[0]["id_initial"] == [131_072]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda rows: rows[3].update(log_reproduced=False),
        lambda rows: rows[3].update(
            log_sha256={"input": "i1", "events": "e2"}
        ),  # same input, other events
    ],
)
def test_server_parity_fails_on_a_log_that_differs(tmp_path, mutate):
    def m(d):
        doc = json.loads((d / "e2e-ab.json").read_text())
        mutate(doc["rows"])
        write(d, "e2e-ab", doc)

    st = rep.build(COMMIT, None, server_dir(tmp_path, m))["server"]
    assert st["parity"]["ok"] is False and "figures" not in st


def test_runs_with_other_input_orders_may_have_other_events(tmp_path):
    def m(d):
        doc = json.loads((d / "e2e-ab.json").read_text())
        doc["rows"][3]["log_sha256"] = {"input": "i2", "events": "e2"}
        write(d, "e2e-ab", doc)

    st = rep.build(COMMIT, None, server_dir(tmp_path, m))["server"]
    assert st["parity"]["ok"] is True and st["parity"]["distinct_inputs"] == 2


def test_check_agrees_and_catches_an_edit(tmp_path):
    i, s = inproc_dir(tmp_path), server_dir(tmp_path)
    out = tmp_path / "out.json"
    assert rep.main(["build", str(out), COMMIT, "--inproc", str(i), "--server", str(s)]) == 0
    assert rep.main(["check", str(out), "--inproc", str(i), "--server", str(s)]) == 0
    doc = json.loads(out.read_text())
    bad = copy.deepcopy(doc)
    bad["inproc"]["figures"]["bx"]["rates"]["blended"]["ratio"] = 1.5
    out.write_text(json.dumps(bad))
    assert rep.main(["check", str(out), "--inproc", str(i), "--server", str(s)]) == 1


@pytest.mark.parametrize(
    "edit,line",
    [
        (lambda t: t.update(pinned=False), "not pinned flow 4"),
        (lambda t: t.update(blind=True), "blind flow 4"),
        (lambda t: t["tsc"].update(residual=0.01), "tsc residual flow 4"),
        (lambda t: t.update(latency=t["latency"][:2]), "pass count flow 4"),
        (lambda t: t.update(wall=[{**t["wall"][0], "ops": 7}] * 5), "ops per pass flow 4"),
        (
            lambda t: t.update(hash={"fills": "3", "book": "2"}),
            "processes did different work: flow",
        ),
        (lambda t: t["host"].update(cpu_model="other"), "more than one CPU model"),
        (
            lambda t: t.update(wall=[{**t["wall"][0], "rusage": {"nivcsw": 1}}] * 5),
            "5 wall passes over the switch cap: flow change",
        ),
    ],
)
def test_soundness_lists_each_scored_run_condition(tmp_path, edit, line):
    def m(d):
        t = time_doc("change", stream="flow")
        edit(t)
        write(d, "time-flow-4-change", t)

    st = rep.build(COMMIT, inproc_dir(tmp_path, m), None)["inproc"]
    assert line in st["soundness"] and "figures" in st
