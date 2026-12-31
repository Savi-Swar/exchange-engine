"""The scored ten-shard attempt with the order reserve set for the run's size
(bench/predictions/2026-12-25-tenshard-reserve.md): scripts/tenshard_reserve_score.py on
made-up job results (one edge per bound, each refusal, a missing figure, `check` against an
edit), the per-book lines scripts/ten_shards_cell.py reads back pinned to the format string
exchange_server prints them with, and one short live cell with the scored shard flags."""

from __future__ import annotations

import copy
import importlib.util
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sys.path.insert(0, str(REPO / "scripts"))
sc = load("tenshard_reserve_score")
cellmod = load("ten_shards_cell")

MODEL = "AMD EPYC 7763 64-Core Processor"


T0_MS = 1_800_000_000_000


def made_job(
    p99: int = 400_000, grown: bool = False, vmhwm: int | None = 600_000, cell: int = 0
) -> dict:
    """One cell as ten-shards.yml's scored dispatch writes it, every request answered."""
    books = [
        {"book": b, "resting": 401_000, "peak": 401_700,
         "pool_capacity": 1_048_576 if grown and b == 3 else 524_288, "pool_initial": 524_288,
         "id_slots": 1_048_576, "id_initial": 1_048_576}
        for b in range(8)
    ]  # fmt: skip
    row = {
        "round": 0, "cells": 1, "rate": 1_000_000, "seconds": 10.0, "count": 10_000_000,
        "idle": False, "loadgen_rc": 0, "server_rc": 0, "start_unix_ms": T0_MS,
        "loadgen": {"mode": "binary", "binary_client": "tick", "binary_tick_us": 50.0,
                    "pace": "file", "warmup": 0,
                    "messages": 10_000_000, "errors": 0, "status_frames": 0,
                    "seconds": 10.004, "start_unix_ns": T0_MS * 1_000_000,
                    "rtt": {"p50_ns": 60_000, "p90_ns": 120_000, "p99_ns": p99,
                            "p999_ns": 900_000, "max_ns": 3_000_000}},
        "replay": {"identical": True},
        "books": books, "book_reserve": {"orders": 524_288, "id_slots": 1_048_576},
        "server_vmhwm_kb": vmhwm, "mem_available_kb_at_start": 15_000_000, "startup_s": 0.3,
    }  # fmt: skip
    return {
        "kind": "ten-shards-cell", "cell": cell, "cpu_model": MODEL, "nproc": 4,
        "input_messages": 10_000_000, "symbols": 8, "tick_us": 50.0, "client": "binary",
        "warmup": 0, "server_args": ["--initial-orders", "524288", "--book-stats"],
        "rounds_spec": [{"cells": 10, "rate": 1_000_000, "seconds": 10.0}],
        "cell_started_unix_ms": T0_MS - 600_000 - 1000 * cell,
        "start_unix_ms": T0_MS, "period_s": 45.0, "rounds": [row],
    }  # fmt: skip


def jobs(**changes) -> dict[str, dict]:
    """The ten cells keyed by cell number; changes={"c4": job} replaces cell 4."""
    out = {str(i): made_job(cell=i) for i in range(10)}
    for key, job in changes.items():
        c = key.removeprefix("c")
        if job is None:
            del out[c]
        else:
            job["cell"] = int(c)
            out[c] = job
    return out


def claims(js: dict[str, dict]) -> dict:
    return sc.score(js, "run", "sha")["claims"]


def held(js: dict[str, dict]) -> list[bool]:
    return [c["held"] for c in claims(js).values()]


def test_every_claim_holds_on_ten_good_jobs():
    assert held(jobs()) == [True, True, True]


def test_claim_1_edge_is_the_last_bucket_wholly_under_2ms():
    # loadgen reports a bucket's lower bound: [1,900,544, 1,966,080) is under 2 ms,
    # [1,966,080, 2,031,616) is not.
    assert sc.bucket(1_900_544) == [1_900_544, 1_966_080]
    assert sc.bucket(1_966_080) == [1_966_080, 2_031_616]
    assert sc.bucket(1_966_080)[1] > 2_000_000 >= sc.bucket(1_900_544)[1]
    assert held(jobs(**{"c4": made_job(p99=1_900_544)}))[0] is True
    assert held(jobs(**{"c4": made_job(p99=1_966_080)}))[0] is False


def cells_ok_after(change) -> tuple[bool, int]:
    j = made_job()
    change(j["rounds"][0])
    c = claims(jobs(c1=j))["1_p99_under_2ms_every_cell"]
    return c["held"], c["cells_ok"]


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r["replay"].update(identical=False),
        lambda r: r["loadgen"].update(seconds=10_000_000 / 989_999),  # under 990,000/s
        lambda r: r.update(server_rc=-9),  # the shard did not stop cleanly
        lambda r: r.update(loadgen_rc=1),
        lambda r: r["loadgen"].update(errors=1),
        lambda r: r["loadgen"].update(status_frames=1),
        lambda r: r["loadgen"].update(messages=9_999_999),  # rate still over 990,000/s
        lambda r: r.update(book_reserve={"orders": 65_536, "id_slots": 131_072}),  # not taken
        lambda r: r.update(start_unix_ms=T0_MS + 45_000),  # the round's own start, not T0
        lambda r: r.update(books=r["books"][:7]),  # a book line missing
    ],
)
def test_claim_1_needs_every_ok_condition(change):
    assert cells_ok_after(change) == (False, 9)


def test_a_grown_book_misses_claim_2_and_leaves_claim_1_as_measured():
    c = claims(jobs(c7=made_job(grown=True)))
    assert c["2_no_growth_inside_the_reserve"]["held"] is False
    assert c["2_no_growth_inside_the_reserve"]["books_grown"]["7"] == [3]
    assert c["2_no_growth_inside_the_reserve"]["cells_failing"] == [7]
    assert c["1_p99_under_2ms_every_cell"]["held"] is True
    j = made_job()
    j["rounds"][0]["books"][5]["id_slots"] = 2_097_152  # an id-map doubling alone counts too
    c = claims(jobs(c7=j))
    assert c["2_no_growth_inside_the_reserve"]["held"] is False
    assert c["2_no_growth_inside_the_reserve"]["books_grown"]["7"] == [5]


@pytest.mark.parametrize(
    "field", ["peak", "pool_capacity", "pool_initial", "id_slots", "id_initial"]
)
@pytest.mark.parametrize("bad", ["missing", None, "524288", 524_288.0, True])
def test_claim_2_needs_every_book_figure_as_an_int(field, bad):
    j = made_job()
    if bad == "missing":
        del j["rounds"][0]["books"][2][field]
    else:
        j["rounds"][0]["books"][2][field] = bad
    c = claims(jobs(c4=j))["2_no_growth_inside_the_reserve"]
    assert c["held"] is False and c["cells_failing"] == [4]


def test_claim_2_reads_book_ids_not_entries():
    j = made_job()
    j["rounds"][0]["books"][7]["book"] = 3  # book 3 twice, book 7 missing
    c = claims(jobs(c4=j))["2_no_growth_inside_the_reserve"]
    assert c["held"] is False and c["cells_failing"] == [4]


def test_claim_2_needs_the_books_built_with_the_reserve():
    j = made_job()
    for b in j["rounds"][0]["books"]:  # grown nowhere, but built with the default reserve
        b["pool_capacity"] = b["pool_initial"] = 65_536
    assert held(jobs(c4=j))[1] is False
    j = made_job()
    for b in j["rounds"][0]["books"]:
        b["id_slots"] = b["id_initial"] = 131_072
    assert held(jobs(c4=j))[1] is False


def test_claim_2_peak_edge_is_the_reserve():
    j = made_job()
    j["rounds"][0]["books"][0]["peak"] = 524_288
    assert held(jobs(**{"c0": j}))[1] is True
    j["rounds"][0]["books"][0]["peak"] = 524_289
    assert held(jobs(**{"c0": j}))[1] is False


def test_claim_3_edge_1gib_and_a_missing_rss_is_false():
    assert held(jobs(**{"c2": made_job(vmhwm=1_048_576)}))[2] is True
    assert held(jobs(**{"c2": made_job(vmhwm=1_048_577)}))[2] is False
    assert held(jobs(**{"c2": made_job(vmhwm=None)}))[2] is False


def test_a_model_outside_the_arm_jobs_is_marked_not_judged_differently():
    js = jobs()
    js["3"]["cpu_model"] = "Intel(R) Xeon(R) 6973P-C"
    cells = {c["cell"]: c for c in sc.score(js, "run", "sha")["cells"]}
    assert cells[3]["model_in_arm_jobs"] is True
    assert cells[3]["arm_p99_ns_same_model"] == 360_448
    assert cells[0]["model_in_arm_jobs"] is False
    assert held(js) == [True, True, True]


def write(tmp_path: Path, js: dict[str, dict]) -> list[str]:
    files = []
    for c, job in js.items():
        f = tmp_path / f"cell-{c}.json"
        f.write_text(json.dumps(job))
        files.append(str(f))
    return files


def test_a_missing_or_roundless_cell_is_void_and_every_claim_reads_not_held(tmp_path):
    js = jobs(c9=None)
    doc = sc.build(tmp_path / "out.json", "run", "sha", write(tmp_path, js))
    assert doc["cells"][9] == {"cell": 9, "void": True, "ok": False, "cpu_model": None,
                               "why": "no result file"}  # fmt: skip
    assert [c["held"] for c in doc["claims"].values()] == [False, False, False]
    assert doc["claims"]["1_p99_under_2ms_every_cell"]["void_cells"] == [9]
    j = made_job()
    j["rounds"] = []  # the job ran but never wrote its round
    c = claims(jobs(c2=j))
    assert c["1_p99_under_2ms_every_cell"]["void_cells"] == [2]
    assert [v["held"] for v in c.values()] == [False, False, False]


def test_a_cell_that_did_not_start_on_the_common_instant_is_not_ok():
    j = made_job()
    j["rounds"][0]["loadgen"]["start_unix_ns"] = (T0_MS + 1) * 1_000_000
    c = claims(jobs(c6=j))
    assert c["1_p99_under_2ms_every_cell"]["held"] is False
    assert c["1_p99_under_2ms_every_cell"]["cells_ok"] == 9


def test_the_ready_margin_is_recorded():
    doc = sc.score(jobs(), "run", "sha")
    assert doc["cells"][0]["ready_s_before_start"] == 600.0
    assert doc["ready_s_before_start_min_max"] == [600.0, 609.0]


@pytest.mark.parametrize(
    "change, words",
    [
        (lambda j: j["rounds"][0].update(count=12_000_001), "past 12000000"),
        (lambda j: j["rounds"][0].update(count=11_000_000), "the plan's is 10000000"),
        (lambda j: j.update(server_args=["--initial-orders", "524288"]), "shard arguments"),
        (lambda j: j.update(rounds_spec=[{"cells": 10, "rate": 1_250_000, "seconds": 10.0}]),
         "rounds"),
        (lambda j: j.update(rounds_spec=[{"cells": 1, "rate": 200_000, "seconds": 2.0}]),
         "rounds"),  # the smoke
        (lambda j: j.update(rounds_spec=[{"cells": 9, "rate": 1_000_000, "seconds": 10.0}]),
         "rounds"),  # cells alone
        (lambda j: j.update(rounds_spec=[{"cells": 10, "rate": 1_000_000, "seconds": 9.0}]),
         "rounds"),  # seconds alone
        (lambda j: j["rounds"][0]["loadgen"].update(binary_tick_us=100.0), "client"),
        (lambda j: j["rounds"][0]["loadgen"].update(binary_client="shared"), "client"),
        (lambda j: j["rounds"][0]["loadgen"].update(mode="stream", binary_client="none"),
         "client"),  # the gRPC client
        (lambda j: j["rounds"][0]["loadgen"].update(warmup=30_000), "client"),
        (lambda j: j["rounds"][0]["loadgen"].update(mode="unary"), "client"),  # mode alone
        (lambda j: j["rounds"][0]["loadgen"].update(pace="symbol"), "client"),
        (lambda j: j["rounds"][0]["loadgen"].pop("pace"), "client"),
        (lambda j: j.update(input_messages=6_250_000), "input"),
        (lambda j: j.update(start_unix_ms=None), "no common start"),
        (lambda j: j["rounds"].append(dict(j["rounds"][0], round=1)), "more than one round"),
    ],
)  # fmt: skip
def test_build_refuses_a_cell_that_is_not_the_plans(tmp_path, change, words):
    js = jobs()
    change(js["5"])
    with pytest.raises(sc.Refused, match=words):
        sc.build(tmp_path / "out.json", "run", "sha", write(tmp_path, js))


def test_build_refuses_two_runs_a_cell_twice_and_a_cell_out_of_range(tmp_path):
    js = jobs()
    js["4"]["start_unix_ms"] = T0_MS + 45_000
    with pytest.raises(sc.Refused, match="not one run"):
        sc.build(tmp_path / "out.json", "run", "sha", write(tmp_path, js))
    files = write(tmp_path, jobs())
    with pytest.raises(sc.Refused, match="cell 3 given twice"):
        sc.build(tmp_path / "out.json", "run", "sha", files + [files[3]])
    js = jobs()
    js["9"]["cell"] = 10
    with pytest.raises(sc.Refused, match="cell 10"):
        sc.build(tmp_path / "out.json", "run", "sha", write(tmp_path, js))


def test_check_recomputes_and_catches_an_edit(tmp_path):
    out = tmp_path / "out.json"
    sc.build(out, "run", "sha", write(tmp_path, jobs()))
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    bad = copy.deepcopy(doc)
    bad["claims"]["1_p99_under_2ms_every_cell"]["held"] = False
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1
    bad = copy.deepcopy(doc)
    bad["raw"]["6"]["rounds"][0]["loadgen"]["rtt"]["p99_ns"] = 1_966_080
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1
    bad = copy.deepcopy(doc)
    bad["raw"]["2"]["server_args"] = ["--book-stats"]  # no figure moves: only a refusal sees it
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1


def aggregate(tmp_path: Path, files: list[str], monkeypatch) -> tuple[int, dict, str]:
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    out = tmp_path / "tenshard-reserve-gha-1.json"
    rc = sc.main(["aggregate", str(out), "--run", "1", "--commit", "sha", *files])
    record = json.loads((tmp_path / "tenshard-reserve-gha-1.rc.json").read_text())
    return rc, record, summary.read_text()


def test_aggregate_scores_a_good_run(tmp_path, monkeypatch):
    rc, record, summary = aggregate(tmp_path, write(tmp_path, jobs()), monkeypatch)
    assert rc == 0 and record["rc"] == 0
    assert "REFUSED" not in summary and "1_p99_under_2ms_every_cell: held" in summary


def test_aggregate_saves_a_refusal_and_does_not_fail_the_job(tmp_path, monkeypatch):
    js = jobs()
    js["0"]["rounds_spec"] = [{"cells": 1, "rate": 200_000, "seconds": 2.0}]  # the smoke
    rc, record, summary = aggregate(tmp_path, write(tmp_path, js), monkeypatch)
    assert rc == 0 and record["rc"] == 2
    assert "refused: cell 0: rounds" in record["stderr"]
    assert summary.startswith("REFUSED: refused: cell 0: rounds")
    assert not (tmp_path / "tenshard-reserve-gha-1.json").exists()


def test_aggregate_fails_the_job_on_anything_but_a_refusal(tmp_path, monkeypatch):
    bad = tmp_path / "cell-0.json"
    bad.write_text("{not json")
    rc, record, summary = aggregate(tmp_path, [str(bad)], monkeypatch)
    assert rc == 1 and record["rc"] == 1
    assert "JSONDecodeError" in record["stderr"] and summary.startswith("FAILED (exit 1)")
    rc, record, summary = aggregate(tmp_path, ["--bogus"], monkeypatch)
    assert rc == 64 and record["rc"] == 64  # a wrong command line is not a refusal


def test_the_cells_book_line_matches_what_exchange_server_prints():
    src = (REPO / "src" / "server" / "server_main.cpp").read_text()
    m = re.search(r'"(exchange_server shard %u book %zu:[^"]*)"\s*"([^"]*)\\n"', src)
    assert m, "the --book-stats format string moved"
    fmt = m.group(1) + m.group(2)
    numbers = iter(range(10, 100))  # a different number per field, in printf order
    line = re.sub(r"%(u|zu|llu)", lambda _: str(next(numbers)), fmt)
    got = cellmod.shard_lines(line)["books"]
    # %u is the shard (not kept), then book, resting, peak, capacity, initial, slots, initial
    assert got == [{"book": 11, "resting": 12, "peak": 13, "pool_capacity": 14,
                    "pool_initial": 15, "id_slots": 16, "id_initial": 17}]  # fmt: skip
    m = re.search(r'"(exchange_server books reserve: [^"]*)\\n"', src)
    assert m, "the books reserve format string moved"
    numbers = iter(range(20, 100))
    line = re.sub(r"%zu", lambda _: str(next(numbers)), m.group(1))
    assert cellmod.shard_lines(line)["book_reserve"] == {"orders": 20, "id_slots": 21}


def test_the_cell_header_keeps_the_shard_args_and_drops_the_host_on_request():
    import argparse

    a = argparse.Namespace(
        cell=3, omit_host=True, tick_us=50.0, client="binary", warmup=0, start_unix_ms=T0_MS,
        period_s=45.0, server_arg=["--initial-orders", "524288", "--book-stats"],
        build=Path("/b"),
    )  # fmt: skip
    h = cellmod.header(a, [{"cells": 10, "rate": 1_000_000, "seconds": 10.0}], 10_000_000)
    assert "host" not in h
    assert h["server_args"] == ["--initial-orders", "524288", "--book-stats"]
    a.omit_host = False
    assert "host" in cellmod.header(a, [], 1)
    cmd = cellmod.server_cmd(a, 5001, 5002, Path("/log"))
    assert cmd[-3:] == ["--initial-orders", "524288", "--book-stats"]
    assert cmd[cmd.index("--binary-port") + 1] == "5002"


def run_cell(tmp_path: Path, reserve: int | None) -> dict:
    tmp_path.mkdir(parents=True, exist_ok=True)
    flow = tmp_path / "flow.bin"
    subprocess.run(
        [sys.executable, "-m", "exchange_tools.gen_flow", str(flow), "-n", "100000", "-k", "8",
         "-s", "1"], check=True, cwd=REPO / "tools", capture_output=True,
    )  # fmt: skip
    out = tmp_path / "cell.json"
    r = subprocess.run(
        [sys.executable, "-B", str(REPO / "scripts" / "ten_shards_cell.py"), "--build",
         str(BUILD), "--input", str(flow), "--out", str(out), "--cell", "0", "--rounds",
         "1@50000x1", "--work", str(tmp_path / "work"), "--omit-host",
         *(["--server-arg=--initial-orders", f"--server-arg={reserve}"] if reserve else []),
         "--server-arg=--book-stats"],
        capture_output=True, text=True, timeout=120,
    )  # fmt: skip
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(out.read_text())


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_a_short_cell_with_the_scored_shard_flags_reports_every_book(tmp_path):
    before_ms = time.time() * 1000
    doc = run_cell(tmp_path, 524_288)
    assert "host" not in doc
    assert before_ms <= doc["cell_started_unix_ms"] <= time.time() * 1000
    assert doc["server_args"] == ["--initial-orders", "524288", "--book-stats"]
    row = doc["rounds"][0]
    assert row["book_reserve"] == {"orders": 524_288, "id_slots": 1_048_576}
    assert sorted(b["book"] for b in row["books"]) == list(range(8))
    assert sum(b["resting"] for b in row["books"]) > 0
    for b in row["books"]:
        assert b["pool_capacity"] == b["pool_initial"] == 524_288
        assert b["id_slots"] == b["id_initial"] == 1_048_576
        assert b["resting"] <= b["peak"] <= 50_000
    assert row["startup_s"] > 0
    if sys.platform.startswith("linux"):
        assert row["server_vmhwm_kb"] > 0 and row["mem_available_kb_at_start"] > 0
    assert row["replay"]["identical"] is True


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_a_shard_that_grows_past_its_reserve_shows_it_in_every_book(tmp_path):
    """The line prints current figures beside the built ones: with a 1,024-order reserve,
    50,000 messages over 8 books rest past it, so capacity and slots differ in each."""
    row = run_cell(tmp_path, 1024)["rounds"][0]
    assert row["book_reserve"] == {"orders": 1024, "id_slots": 2048}
    assert sorted(b["book"] for b in row["books"]) == list(range(8))
    for b in row["books"]:
        assert b["pool_initial"] == 1024 and b["id_initial"] == 2048
        assert b["peak"] > 1024
        assert b["pool_capacity"] > b["pool_initial"] and b["id_slots"] > b["id_initial"]


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_without_the_flag_the_id_map_starts_small_and_the_flag_sets_both(tmp_path):
    """Since 2026-12-30 a default shard's books reserve 65,536 orders but start their id
    maps at 1,024 (2,048 slots); --initial-orders N sets both, so --initial-orders 65536
    gives the 131,072 id slots every book had before. The log replays the same either way."""
    row = run_cell(tmp_path / "default", None)["rounds"][0]
    assert row["book_reserve"] is None  # no arm flag: the server prints no reserve line
    assert sorted(b["book"] for b in row["books"]) == list(range(8))
    for b in row["books"]:
        assert b["pool_initial"] == 65_536 and b["id_initial"] == 2048
        assert b["peak"] > 1024 and b["id_slots"] > b["id_initial"]  # these books grew
    assert row["replay"]["identical"] is True
    row = run_cell(tmp_path / "old", 65_536)["rounds"][0]
    assert row["book_reserve"] is None  # 65,536 is the pool's default: still no line
    for b in row["books"]:
        assert b["pool_initial"] == 65_536 and b["id_initial"] == b["id_slots"] == 131_072
    assert row["replay"]["identical"] is True


def test_the_workflow_carries_the_scored_inputs_and_keeps_the_12_18_defaults():
    import yaml

    wf_text = (REPO / ".github" / "workflows" / "ten-shards.yml").read_text()
    wf = yaml.safe_load(wf_text)
    on = wf[True]  # YAML 1.1 reads the key `on` as True
    assert on["push"] == {"branches": ["claude/ten-shards-run"]}  # no other branch runs it
    inputs = on["workflow_dispatch"]["inputs"]
    assert inputs["server_args"]["default"] == ""
    assert inputs["omit_host"]["default"] == "false"
    assert inputs["scorer"]["default"] == "ten_shards"
    assert "inputs.server_args || ''" in wf_text and "inputs.scorer || 'ten_shards'" in wf_text
    assert 'extra+=("--server-arg=$arg")' in wf_text and "extra+=(--omit-host)" in wf_text
    # the aggregate step hands the reserve scorer's exit code straight to the job: no `||`,
    # no `exit 0`, no `set +e` (the scorer's `aggregate` alone turns a refusal into 0)
    steps = wf["jobs"]["aggregate"]["steps"]
    run = next(st["run"] for st in steps if st.get("name") == "Aggregate")
    branch = run.split('if [ "$SCORER" = tenshard_reserve ]; then', 1)[1].split("\n  else", 1)[0]
    code = [
        ln.strip() for ln in branch.splitlines() if ln.strip() and not ln.strip().startswith("#")
    ]
    assert code[0].startswith("python3 -B scripts/tenshard_reserve_score.py aggregate ")
    assert code[0].endswith("\\") and code[1].endswith("cells/cell-*.json")
    assert code[2:] == ["else"] or code[2] == "else", code
    for bad in ("||", "exit", "set +e", "true"):
        assert bad not in " ".join(code[:2]), bad
    upload = next(st for st in steps if "upload-artifact" in st.get("uses", ""))
    assert (
        upload.get("if") == "always()" and "tenshard-reserve-gha-*.json" in upload["with"]["path"]
    )
    # the plan's dispatch names inputs the workflow has, with the scorer's values
    plan = (REPO / "bench" / "predictions" / "2026-12-25-tenshard-reserve.md").read_text()
    lines = re.findall(
        r"gh workflow run ten-shards\.yml --ref tenshard-reserve-pin ([^\n`]+)", plan
    )
    runs = [dict(re.findall(r'-f (\w+)=("[^"]*"|\S+)', line)) for line in lines]
    assert len(runs) == 2, "the plan names the smoke and the scored dispatch"
    for given in runs:
        assert set(given) <= set(inputs)
        assert given["server_args"].strip('"').split() == sc.SERVER_ARGS
        assert given["omit_host"] == "true" and given["scorer"] == "tenshard_reserve"
    smoke, scored = sorted(runs, key=lambda g: int(g["cells"]))
    assert scored["cells"] == "10" and scored["rounds"] == "10@1000000"
    assert scored["seconds"] == "10" and "lead_s" not in scored
    assert smoke["cells"] == "1" and smoke["rounds"] == "1@200000x2"  # the scorer refuses it


sizing = load("tenshard_reserve_sizing")


def test_sizing_peak_is_the_most_resting_at_once():
    w = sizing.w

    def new(oid: int, price: int):
        return w.Message(kind=w.NEW, side=w.BUY, order_id=oid, account=1, price=price, qty=1)

    msgs = [new(1, 99), new(2, 98), new(3, 97), w.Message(kind=w.CANCEL, order_id=2), new(4, 90)]
    data = b"".join(m.pack() for m in msgs)
    doc = sizing.sizing(data, symbols=2, checkpoints=(3, 4, 5))
    assert doc["checkpoints"]["3"] == {
        "resting": [3, 0],
        "peak": [3, 0],
        "peak_minus_resting_max": 0,
    }
    assert doc["checkpoints"]["4"] == {
        "resting": [2, 0],
        "peak": [3, 0],
        "peak_minus_resting_max": 1,
    }
    assert doc["checkpoints"]["5"]["resting"] == [3, 0] and doc["input_per_book"] == [5, 0]


REPLAY = BUILD / "src" / "replay" / "replay"


@pytest.mark.skipif(not REPLAY.exists(), reason="needs the replay build")
def test_sizing_counts_match_the_cpp_engine(tmp_path):
    flow = tmp_path / "flow.bin"
    subprocess.run(
        [sys.executable, "-m", "exchange_tools.gen_flow", str(flow), "-n", "200000", "-k", "8",
         "-s", "1"], check=True, cwd=REPO / "tools", capture_output=True,
    )  # fmt: skip
    j = tmp_path / "r.json"
    subprocess.run(
        [str(REPLAY), str(flow), "--symbols", "8", "--json", str(j)],
        check=True, capture_output=True, timeout=120,
    )  # fmt: skip
    cpp = json.loads(j.read_text())["runs"][0]
    doc = sizing.sizing(flow.read_bytes(), checkpoints=(200_000,))
    assert sum(doc["checkpoints"]["200000"]["resting"]) == cpp["resting_orders"]
    assert doc["events"] == cpp["events"]


def test_aggregate_with_no_cell_file_scores_every_cell_void(tmp_path, monkeypatch):
    """No cell wrote a file: the workflow's `cells/cell-*.json` reaches the scorer unmatched.
    Every cell is void and every claim reads not held; it is not a refusal or a failure."""
    rc, record, summary = aggregate(
        tmp_path, [str(tmp_path / "cells" / "cell-*.json")], monkeypatch
    )
    assert rc == 0 and record["rc"] == 0
    doc = json.loads((tmp_path / "tenshard-reserve-gha-1.json").read_text())
    assert doc["cells_reported"] == []
    assert [c["void"] for c in doc["cells"]] == [True] * 10
    assert {c["why"] for c in doc["cells"]} == {"no result file"}
    assert [c["held"] for c in doc["claims"].values()] == [False, False, False]
    assert doc["claims"]["1_p99_under_2ms_every_cell"]["void_cells"] == list(range(10))
    assert "REFUSED" not in summary and "MISSED" in summary


def test_ci_runs_this_file_in_the_grpc_job():
    """The live --book-stats tests need a gRPC build: CI's grpc-build job lists this file."""
    import yaml

    wf = yaml.safe_load((REPO / ".github" / "workflows" / "ci.yml").read_text())
    runs = [st.get("run", "") for st in wf["jobs"]["grpc-build"]["steps"]]
    lines = [ln for r in runs for ln in r.splitlines() if "uv run pytest" in ln]
    assert any("tests/test_tenshard_reserve.py" in ln.split() for ln in lines), lines


RESULT = REPO / "bench/results/tenshard-reserve-gha-51776372289.json"


def test_the_scored_run_rescores_to_its_outcome():
    """The scored run (ten-shards 51776372289 at tenshard-reserve-pin, main's 0c1f92f):
    `check` rebuilds it from the raw cells, and the figures the README and D21 quote are
    the ones it holds. Claim 1 missed on cell 0 alone; claims 2 and 3 held."""
    d = json.loads(RESULT.read_text())
    assert sc.main(["check", str(RESULT)]) == 0
    assert d["run"] == "51776372289"
    assert d["commit"] == "0c1f92fc11c3b959fb340a9eff7cde34569ed8e0"
    held = {k: c["held"] for k, c in d["claims"].items()}
    assert held == {
        "1_p99_under_2ms_every_cell": False,
        "2_no_growth_inside_the_reserve": True,
        "3_peak_rss_under_1gib_every_shard": True,
    }
    assert d["cells_reported"] == list(range(10))
    assert d["claims"]["1_p99_under_2ms_every_cell"]["void_cells"] == []
    cells = d["cells"]
    assert [c["cell"] for c in cells] == list(range(10)) and not any(c["void"] for c in cells)
    # claim 1: cell 0 is the only cell over the bound; the other nine and the banded two
    over = [c["cell"] for c in cells if c["rtt_ns"]["p99_ns"] > sc.P99_NS_MAX]
    assert over == [0]
    assert cells[0]["cpu_model"] == "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz"
    assert cells[0]["cpu_model"] not in sc.ARM_P99_NS
    assert cells[0]["rtt_ns"] == {
        "p50_ns": 884_736,
        "p90_ns": 46_137_344,
        "p99_ns": 113_246_208,
        "p999_ns": 125_829_120,
        "max_ns": 131_816_473,
    }
    rest = sorted(c["rtt_ns"]["p99_ns"] for c in cells[1:])
    assert (rest[0], rest[-1]) == (262_144, 1_376_256)
    banded = [c["cell"] for c in cells if c["cpu_model"] in sc.ARM_P99_NS]
    assert banded == [2, 7]
    assert all(250_000 <= cells[c]["rtt_ns"]["p99_ns"] <= 1_250_000 for c in banded)
    # every cell's round: all 10,000,000 answered, the log replayed, 8 books at the reserve
    books = 0
    for c in range(10):
        r = d["raw"][str(c)]["rounds"]
        assert len(r) == 1 and r[0]["answered"] == 10_000_000 and r[0]["replay"]["identical"]
        assert [b["book"] for b in r[0]["books"]] == list(range(8))
        for b in r[0]["books"]:
            assert (b["pool_capacity"], b["pool_initial"]) == (524_288, 524_288)
            assert (b["id_slots"], b["id_initial"]) == (1_048_576, 1_048_576)
            assert b["peak"] <= 524_288
            books += 1
        assert cells[c]["peak_resting_max"] == 401_724
    assert books == 80
    assert d["claims"]["2_no_growth_inside_the_reserve"]["peak_resting_max"] == 401_724
    assert d["claims"]["3_peak_rss_under_1gib_every_shard"]["max_vmhwm_kb"] == 335_444


def test_the_readme_states_the_scored_run_as_scored():
    """The README quotes the scorer's verdicts verbatim and names the one cell over the
    bound; nothing in it reads that cell away, since the bound was every cell."""
    d = json.loads(RESULT.read_text())
    text = (REPO / "README.md").read_text()
    for name, cl in d["claims"].items():
        assert f"{name}: {'held' if cl['held'] else 'MISSED'}\n" in text
    assert "claim 1 MISSED; claims 2 and 3 held." in text
    assert (
        "Cell 0's p99 was 117.5 ms, against 0.28 to 1.45 ms in the other nine cells "
        "(bucket upper edges)" in text
    )
    assert "Cell 0 is the only cell over the bound" in text
    assert "Cell 0's tail is unexplained by any recorded field." in text
    assert "The ten-shard p99 row stays missed" in text
    assert (
        "RTT p99 **MISSED** again, 117.5 ms on one runner against "
        "0.28 to 1.45 ms on the other nine (bucket upper edges)" in text
    )
    # no pass count for claim 1: the bound was every cell
    assert not re.search(r"\b(9|nine) (of|out of) (10|ten)\b", text, re.IGNORECASE)
    assert "other nine cells passed" not in text
    assert "No recorded field establishes a cause" in text


def test_the_readme_lists_every_cell_outside_the_evidence():
    """The plan: a cell on a model none of the arm jobs ran on has no band, and the outcome
    lists it as outside the evidence. Every such cell, from model_in_arm_jobs, is named
    with its model; the banded ones are named as banded."""
    d = json.loads(RESULT.read_text())
    text = (REPO / "README.md").read_text()
    outside: dict[str, list[int]] = {}
    for c in d["cells"]:
        if not c["model_in_arm_jobs"]:
            outside.setdefault(c["cpu_model"], []).append(c["cell"])
    assert sorted(x for v in outside.values() for x in v) == [0, 1, 3, 4, 5, 6, 8, 9]
    assert len(outside) == 4
    names = {
        "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": "Intel Xeon Platinum 8370C",
        "INTEL(R) XEON(R) PLATINUM 8573C": "Intel Xeon Platinum 8573C",
        "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
        "AMD EPYC 9V45 96-Core Processor": "AMD EPYC 9V45",
    }
    assert set(outside) == set(names)
    for model, cs in outside.items():
        nums = [str(c) for c in cs]
        listed = nums[0] if len(nums) == 1 else ", ".join(nums[:-1]) + " and " + nums[-1]
        word = "cell" if len(nums) == 1 else "cells"
        assert f"{word} {listed} ({names[model]})" in text, (model, listed)
    banded = [c["cell"] for c in d["cells"] if c["model_in_arm_jobs"]]
    assert banded == [2, 7] and "Cells 2 and 7 were the only banded cells." in text
    assert (
        "eight cells, on four models none of the diagnosis's three reserve-arm jobs ran on" in text
    )


def test_the_readme_gives_the_replay_rate_of_every_cell():
    """Each cell's replay of the input after the round (raw.N.rounds.0.replay.stderr_tail):
    cell 0 is the slowest of the ten, and the README's figures are those rates."""
    d = json.loads(RESULT.read_text())
    rates = {}
    for c in range(10):
        tail = d["raw"][str(c)]["rounds"][0]["replay"]["stderr_tail"]
        rates[c] = int(re.search(r"= (\d+) msgs/s", tail).group(1))
    assert min(rates, key=rates.get) == 0
    rest = [rates[c] for c in range(1, 10)]
    shown = (
        f"{rates[0] / 1e6:.2f}M msgs/s ({min(rest) / 1e6:.2f}M to {max(rest) / 1e6:.2f}M msgs/s)"
    )
    assert shown == "2.48M msgs/s (3.25M to 4.07M msgs/s)"
    text = (REPO / "README.md").read_text()
    assert f"replay of the shard's input after the round {shown}" in text
