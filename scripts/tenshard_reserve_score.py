#!/usr/bin/env python3
"""Scores the ten-shard attempt with the order reserve set for the run's size
(bench/predictions/2026-12-25-tenshard-reserve.md).

  tenshard_reserve_score.py build OUT.json --run RUN --commit SHA CELL.json [...]
  tenshard_reserve_score.py check OUT.json
  tenshard_reserve_score.py aggregate OUT.json --run RUN --commit SHA CELL.json [...]

The scored run is one dispatch of .github/workflows/ten-shards.yml: ten cells on ten
hosted runners (one exchange_server and one loadgen --binary-client tick each), one round
of 10,000,000 messages at 1,000,000/s per cell started on one wall-clock instant, every
shard started with `--initial-orders 524288 --book-stats`. `build` takes the cells' raw
scripts/ten_shards_cell.py results, keeps them whole, and adds the per-cell figures and
the claims' verdicts. A cell with no file, or whose file holds no round, is void: listed,
and every claim reads not held, since each needs all ten. `build` refuses (exit 2, naming
the problem) results that are not the plan's run: a cell number given twice or outside
0..9, a cell whose round table, rate, input or shard arguments differ from the plan, cells
of different starts (not one run), or a round of more than 12,000,000 messages. `check`
recomputes everything from the raw results kept in OUT and exits 1 if any figure or
verdict differs. A missing figure makes its claim false. `aggregate` is what the workflow
runs: `build`, with its exit code and output saved to OUT's name with .rc.json (uploaded
with the aggregate artifact) and a plain-text line in the step summary, REFUSED and the
reason for a refusal. A refusal (build's exit 2) exits 0, since the smoke ends that way;
any other failure exits non-zero and fails the job.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import traceback
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-25-tenshard-reserve.md"
CELLS = 10
RATE = 1_000_000
SECONDS = 10.0
COUNT = 10_000_000
MAX_COUNT = 12_000_000  # past this the largest book nears the reserve (about 13.05M)
INPUT_MESSAGES = 10_000_000
SYMBOLS = 8
SERVER_ARGS = ["--initial-orders", "524288", "--book-stats"]
RESERVE = {"orders": 524_288, "id_slots": 1_048_576}
# the client of the 2026-12-18 cell, as loadgen records it in its JSON
CLIENT = {"mode": "binary", "binary_client": "tick", "binary_tick_us": 50, "pace": "file",
          "warmup": 0}  # fmt: skip
# what each book's --book-stats line must carry for claim 2
BOOK_FIELDS = ("peak", "pool_capacity", "pool_initial", "id_slots", "id_initial")
CELL_KEEP = 990_000  # answered/s at 1M offered, as 2026-12-18's claim 1
# Claim 1: loadgen reports a percentile as the lower bound of its histogram bucket (16
# per power of two: 65,536 ns wide between 2^20 and 2^21 ns). The bucket that starts at
# 1,900,544 ns ends at 1,966,080 ns, the last one wholly under 2 ms; the next starts at
# 1,966,080 and ends past 2 ms. So "p99 under 2 ms" is p99_ns <= 1,900,544.
P99_NS_MAX = 1_900_544
BUCKET_NS_AT_2MS = 65_536
RSS_KB_MAX = 1_048_576  # claim 3: 1 GiB per shard
# The reserve arm's three jobs (2026-12-24 diagnosis, unscored): loadgen's RTT p99 in
# r1m-reserve, by CPU model as each job recorded it. Evidence for the expectation only;
# no claim reads it.
ARM_P99_NS = {
    "Intel(R) Xeon(R) 6975P-C": 311_296,
    "Intel(R) Xeon(R) 6973P-C": 360_448,
    "AMD EPYC 9V74 80-Core Processor": 1_114_112,
}


USAGE = 64  # a wrong command line; 2 is a refusal only


class Refused(Exception):
    pass


def the_round(job: dict) -> dict | None:
    rows = [r for r in job.get("rounds", []) if not r.get("idle")]
    return rows[0] if len(rows) == 1 else None


def plan_problems(run: str, job: dict) -> list[str]:
    """Why a cell's result is not one of this plan's, or [] if it is. `run` names it."""
    p = []
    spec = job.get("rounds_spec")
    if not isinstance(job.get("cell"), int) or not 0 <= job["cell"] < CELLS:
        p.append(f"{run}: cell {job.get('cell')!r}, the plan's are 0 to {CELLS - 1}")
    if not job.get("start_unix_ms"):
        p.append(f"{run}: no common start (--start-unix-ms)")
    if spec != [{"cells": CELLS, "rate": RATE, "seconds": SECONDS}]:
        p.append(f"{run}: rounds {spec!r}, the plan runs one round of {RATE}/s for {SECONDS} s")
    if job.get("server_args") != SERVER_ARGS:
        p.append(f"{run}: shard arguments {job.get('server_args')!r}, the plan's are {SERVER_ARGS}")
    if job.get("input_messages") != INPUT_MESSAGES or job.get("symbols") != SYMBOLS:
        p.append(f"{run}: input {job.get('input_messages')} messages over {job.get('symbols')}")
    r = the_round(job)
    if len([x for x in job.get("rounds", []) if not x.get("idle")]) > 1:
        p.append(f"{run}: more than one round run")
    elif r is None:
        pass  # a void cell: listed, not refused
    elif (r.get("count") or 0) > MAX_COUNT:
        p.append(f"{run}: a round of {r.get('count')} messages, past {MAX_COUNT}")
    elif r.get("count") != COUNT:
        p.append(f"{run}: a round of {r.get('count')} messages, the plan's is {COUNT}")
    if r is not None:
        lg = r.get("loadgen") or {}
        client = {k: lg.get(k) for k in CLIENT}
        if client != CLIENT:
            p.append(f"{run}: client {client!r}, the plan's is {CLIENT!r}")
    return p


def answered_rate(r: dict) -> float | None:
    lg = r.get("loadgen") or {}
    s = lg.get("seconds")
    if not s:
        return None
    return (lg.get("messages", 0) - lg.get("errors", 0) - lg.get("status_frames", 0)) / s


def cell(c: int, job: dict | None) -> dict:
    """One cell's figures; a cell with no file or no round is void."""
    r = the_round(job or {})
    if r is None:
        return {"cell": c, "void": True, "ok": False, "cpu_model": (job or {}).get("cpu_model"),
                "why": "no result file" if job is None else "no round written"}  # fmt: skip
    job = job or {}
    lg = r.get("loadgen") or {}
    rtt = lg.get("rtt") or {}
    rate = answered_rate(r)
    books = r.get("books") or []
    reserve_ok = r.get("book_reserve") == RESERVE
    start_ms = job.get("start_unix_ms")
    together = (
        start_ms is not None
        and r.get("start_unix_ms") == start_ms
        and lg.get("start_unix_ns") == start_ms * 1_000_000
    )
    ok = (
        r.get("loadgen_rc") == 0
        and r.get("server_rc") == 0
        and lg.get("errors") == 0
        and lg.get("status_frames") == 0
        and lg.get("messages") == r.get("count") == COUNT
        and (r.get("replay") or {}).get("identical") is True
        and rate is not None
        and rate >= CELL_KEEP
        and reserve_ok
        and together
        and sorted(b.get("book") for b in books) == list(range(SYMBOLS))
    )
    model = job.get("cpu_model")
    ids_ok = sorted(b.get("book") for b in books) == list(range(SYMBOLS))
    fields_ok = all(
        isinstance(b.get(k), int) and not isinstance(b.get(k), bool)
        for b in books
        for k in BOOK_FIELDS
    )
    grown = (
        sorted(
            b["book"]
            for b in books
            if b["pool_capacity"] != b["pool_initial"] or b["id_slots"] != b["id_initial"]
        )
        if fields_ok
        else None
    )
    peak_max = max((b["peak"] for b in books), default=None) if fields_ok else None
    claim2_ok = (
        ids_ok
        and grown == []  # None unless every book's figures are all ints
        and all(
            b["pool_initial"] == RESERVE["orders"] and b["id_initial"] == RESERVE["id_slots"]
            for b in books
        )
        and peak_max is not None
        and peak_max <= RESERVE["orders"]
    )
    started = job.get("cell_started_unix_ms")
    return {
        "cell": c,
        "void": False,
        "cpu_model": model,
        "ok": ok,
        "reserve_took_effect": reserve_ok,
        "started_on_the_common_instant": together,
        "ready_s_before_start": round((start_ms - started) / 1000, 3)
        if start_ms is not None and started is not None
        else None,
        "answered_rate": round(rate, 1) if rate is not None else None,
        "rtt_ns": {k: rtt.get(k) for k in ("p50_ns", "p90_ns", "p99_ns", "p999_ns", "max_ns")},
        "p99_bucket_ns": bucket(rtt["p99_ns"]) if rtt.get("p99_ns") is not None else None,
        "books_reported": len(books),
        "book_ids_ok": ids_ok,
        "book_fields_complete": fields_ok,
        "books_grown": grown,
        "peak_resting_max": peak_max,
        "no_growth_inside_the_reserve": claim2_ok,
        "server_vmhwm_kb": r.get("server_vmhwm_kb"),
        "mem_available_kb_at_start": r.get("mem_available_kb_at_start"),
        "startup_s": r.get("startup_s"),
        "model_in_arm_jobs": model in ARM_P99_NS,
        "arm_p99_ns_same_model": ARM_P99_NS.get(model),
    }


def claims_for(all_cells: list[dict]) -> dict:
    full = len(all_cells) == CELLS and not any(c["void"] for c in all_cells)
    cells = [c for c in all_cells if not c["void"]]
    p99s = [c["rtt_ns"]["p99_ns"] for c in cells]
    c1 = (
        full
        and all(c["ok"] for c in cells)
        and all(p is not None and p <= P99_NS_MAX for p in p99s)
    )
    c2 = full and all(c["no_growth_inside_the_reserve"] for c in cells)
    rss = [c["server_vmhwm_kb"] for c in cells]
    c3 = full and all(x is not None and x <= RSS_KB_MAX for x in rss)
    return {
        "1_p99_under_2ms_every_cell": {
            "held": c1,
            "cells_ok": sum(c["ok"] for c in cells),
            "void_cells": [c["cell"] for c in all_cells if c["void"]],
            "max_p99_ns": max((p for p in p99s if p is not None), default=None),
            "bound_p99_ns": P99_NS_MAX,
            "bucket_ns_at_2ms": BUCKET_NS_AT_2MS,
        },
        "2_no_growth_inside_the_reserve": {
            "held": c2,
            "books_grown": {str(c["cell"]): c["books_grown"] for c in cells},
            "cells_failing": [c["cell"] for c in cells if not c["no_growth_inside_the_reserve"]],
            "peak_resting_max": max(
                (c["peak_resting_max"] for c in cells if c["peak_resting_max"] is not None),
                default=None,
            ),
        },
        "3_peak_rss_under_1gib_every_shard": {
            "held": c3,
            "max_vmhwm_kb": max((x for x in rss if x is not None), default=None),
        },
    }


def score(raw: dict[str, dict], run: str, commit: str) -> dict:
    """raw: the cells' results keyed by cell number (as a string)."""
    cells = [cell(c, raw.get(str(c))) for c in range(CELLS)]
    started = [
        c["ready_s_before_start"] for c in cells if c.get("ready_s_before_start") is not None
    ]
    return {
        "kind": "tenshard-reserve-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "cells_reported": sorted(int(c) for c in raw),
        "cpu_models": sorted({c["cpu_model"] or "?" for c in cells if not c["void"]}),
        # how long before the common start each cell was ready (recorded; the start itself
        # is one instant by construction: loadgen --start-at-unix-ms)
        "ready_s_before_start_min_max": [min(started), max(started)] if started else None,
        "cells": cells,
        "claims": claims_for(cells),
    }


def bucket(lower: int) -> list[int]:
    """The [lower, upper) range of the loadgen histogram bucket that starts at `lower`."""
    if lower < 16:
        return [lower, lower + 1]
    width = 1 << (lower.bit_length() - 1 - 4)  # 16 sub-buckets per power of two
    return [lower, lower + width]


def problems_of(raw: dict[str, dict]) -> list[str]:
    p = [x for c, job in sorted(raw.items()) for x in plan_problems(f"cell {c}", job)]
    starts = {job.get("start_unix_ms") for job in raw.values()}
    if len(starts) > 1:
        p.append(f"cells of {len(starts)} different starts: not one run")
    return p


def build(out: Path, run: str, commit: str, files: list[str]) -> dict:
    raw: dict[str, dict] = {}
    problems = []
    for f in files:
        if "*" in f and not Path(f).exists():
            continue  # an unmatched shell glob: no cell wrote a file
        job = json.loads(Path(f).read_text())
        key = str(job.get("cell"))
        if key in raw:
            problems.append(f"cell {key} given twice")
            continue
        raw[key] = job
    problems += problems_of(raw)
    if problems:
        raise Refused("; ".join(problems))
    doc = score(raw, run, commit)
    doc["raw"] = raw
    out.write_text(json.dumps(doc, indent=1) + "\n")
    return doc


def aggregate(argv: list[str]) -> int:
    out = Path(argv[0])
    err, std = io.StringIO(), io.StringIO()
    with contextlib.redirect_stderr(err), contextlib.redirect_stdout(std):
        try:
            rc = main(["build", *argv])
        except Exception:
            traceback.print_exc()
            rc = 1
    record = out.with_name(out.stem + ".rc.json")
    record.write_text(
        json.dumps({"rc": rc, "stdout": std.getvalue(), "stderr": err.getvalue()}, indent=1) + "\n"
    )
    sys.stdout.write(std.getvalue())
    sys.stderr.write(err.getvalue())
    if rc == 0:
        line = "tenshard reserve scored: " + "; ".join(std.getvalue().split("\n")).strip("; ")
    elif rc == 2:
        line = "REFUSED: " + err.getvalue().strip()
    else:
        line = f"FAILED (exit {rc}): " + err.getvalue().strip()[-2000:]
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(line + "\n")
    print(line)
    return 0 if rc in (0, 2) else rc


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "aggregate":
        return aggregate(argv[1:])
    if len(argv) >= 2 and argv[0] == "build":
        out, rest = Path(argv[1]), argv[2:]
        opts, files = {"run": "", "commit": ""}, []
        i = 0
        while i < len(rest):
            if rest[i] in ("--run", "--commit") and i + 1 < len(rest):
                opts[rest[i][2:]] = rest[i + 1]
                i += 2
            elif rest[i].startswith("--"):
                print(f"unknown argument {rest[i]!r}", file=sys.stderr)
                return USAGE
            else:
                files.append(rest[i])
                i += 1
        try:
            doc = build(out, opts["run"], opts["commit"], files)
        except Refused as e:
            print(f"refused: {e}", file=sys.stderr)
            return 2
        for name, cl in doc["claims"].items():
            print(f"{name}: {'held' if cl['held'] else 'MISSED'}")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        raw = doc["raw"]
        problems = problems_of(raw)
        if problems:
            print("refused: " + "; ".join(problems))
            return 1
        again = score(raw, doc["run"], doc["commit"])
        bad = [k for k in again if again[k] != doc.get(k)]
        if bad:
            print(f"differs: {bad}")
            return 1
        print("ok")
        return 0
    print(__doc__, file=sys.stderr)
    return USAGE


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
