#!/usr/bin/env python3
"""Score: the Nasdaq BX day, timed, against synthetic flow of the same size.

bench/predictions/2026-12-17-bx-timed-replay.md

  bx_replay_score.py build INPROC.json E2E.json OUT.json   score both results into OUT
  bx_replay_score.py check OUT.json                         recompute from the two results
                                                            OUT names; exit 1 on a difference

INPROC is scripts/bx_inproc.py's result (inputs `bx` and `synthetic`), E2E is
scripts/m4_3shard.py's with clients `bx` and `synthetic` (both `--pace file`).
Claims, as the prediction words them:
  A1 BX's median throughput (of its processes' medians) is at least 1.5x synthetic's,
     and the two ranges do not overlap
  A2 BX's per-message p99 and p99.9 are below synthetic's in every latency run: read
     strictly, every BX run's value under every synthetic run's
  A3 BX's per-message p99.9 is under 1 us in every latency run
  A4 every BX run gives 4,923,747 events and 112,129 trades
  B5 sound: every row 0 errors and achieved at least 99% of the offered rate; every
     engine row's shard logs replay to the same events
  B6 every BX engine row: RTT p99 under 1 ms
  B7 each block: BX engine RTT p99 / synthetic engine RTT p99 within 0.67 to 1.5
  B8 each block: the echo rows' ratio within 0.67 to 1.5
  B9 BX's in-process p99 (median of its latency runs) is under 1% of BX's engine RTT
     p99 (median of its rows)
Noise: in process, a difference counts only when the two ranges do not overlap. End to
end, the synthetic engine rows' spread (max / min RTT p99) is the floor; a BX-to-
synthetic difference is stated only when every block's ratio is on the same side of 1
and beyond that spread. A claim that needs a figure a run did not record is false.
Standard library only.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-17-bx-timed-replay.md"
BX_EVENTS, BX_TRADES = 4_923_747, 112_129
CLIENTS, ARMS = ("bx", "synthetic"), ("engine", "echo")


def span(xs: list[float]) -> list[float]:
    return [min(xs), max(xs)]


def start_busy(r: dict) -> float | None:
    """The busy cores the cool-down last saw before the run, or None."""
    return (r.get("cool_down") or {}).get("cpubusy")


def known_span(xs: list) -> list | None:
    """[min, max] of the values that were recorded, None when none were."""
    xs = [x for x in xs if x is not None]
    return span(xs) if xs else None


def inproc(d: dict) -> tuple[dict, dict]:
    tp = {n: [r["median_msgs_per_sec"] for r in d["rows"]
              if r["input"] == n and r["kind"] == "throughput"] for n in CLIENTS}  # fmt: skip
    lat = {n: [run for r in d["rows"] if r["input"] == n and r["kind"] == "latency"
               for run in r["replay"]["runs"]] for n in CLIENTS}  # fmt: skip
    bx_runs = [run for r in d["rows"] if r["input"] == "bx" for run in r["replay"]["runs"]]
    med = {n: statistics.median(tp[n]) for n in CLIENTS}
    q = {n: {k: [run[k] for run in lat[n]] for k in ("p50_ns", "p99_ns", "p999_ns")}
         for n in CLIENTS}  # fmt: skip
    summary = {
        "throughput_median": med,
        "throughput_range": {n: span(tp[n]) for n in CLIENTS},
        "throughput_processes": {n: len(tp[n]) for n in CLIENTS},
        "latency_runs": {n: len(lat[n]) for n in CLIENTS},
        "latency_ns": {n: {k: span(v) for k, v in q[n].items()} for n in CLIENTS},
        "latency_median_ns": {
            n: {k: statistics.median(v) for k, v in q[n].items()} for n in CLIENTS
        },  # fmt: skip
        "ranges_overlap": tp["bx"]
        and tp["synthetic"]
        and not (min(tp["bx"]) > max(tp["synthetic"]) or max(tp["bx"]) < min(tp["synthetic"])),
    }
    claims = {
        "A1": bool(tp["bx"] and tp["synthetic"])
        and med["bx"] >= 1.5 * med["synthetic"]
        and min(tp["bx"]) > max(tp["synthetic"]),
        "A2": bool(lat["bx"] and lat["synthetic"])
        and all(max(q["bx"][k]) < min(q["synthetic"][k]) for k in ("p99_ns", "p999_ns")),
        "A3": bool(lat["bx"]) and max(q["bx"]["p999_ns"]) < 1000,
        "A4": bool(bx_runs)
        and all(
            run["events"] == BX_EVENTS and run["trades"] == BX_TRADES for run in bx_runs
        ),  # fmt: skip
    }
    return summary, claims


def e2e(d: dict, bx_p99_inproc: float | None) -> tuple[dict, dict]:
    rate = d["rate"]
    rows = d["rows"]
    by = {(r["client"], r["arm"], r["block"]): r for r in rows}
    blocks = sorted({r["block"] for r in rows})

    def p99(c: str, arm: str, b: int) -> float | None:
        r = by.get((c, arm, b))
        return r["loadgen"]["rtt"]["p99_ns"] if r else None

    per_row = [{
        "client": r["client"], "arm": r["arm"], "block": r["block"],
        "achieved": r["loadgen"]["achieved_rate"], "errors": r["loadgen"]["errors"],
        "rtt_ns": {k: r["loadgen"]["rtt"][k] for k in ("p50_ns", "p99_ns", "p999_ns", "max_ns")},
        "logs_replay_identical": r.get("logs_replay_identical"),
        "shard_cores": r["shard_cores"], "load_1m_before": r["machine_before"]["load_1m"],
    } for r in rows]  # fmt: skip
    ratio = {arm: [None if not (p99("bx", arm, b) and p99("synthetic", arm, b))
                   else p99("bx", arm, b) / p99("synthetic", arm, b) for b in blocks]
             for arm in ARMS}  # fmt: skip
    syn_eng = [p99("synthetic", "engine", b) for b in blocks]
    floor = max(syn_eng) / min(syn_eng) if all(syn_eng) else None
    bx_eng = [p99("bx", "engine", b) for b in blocks]
    bx_eng_med = statistics.median(bx_eng) if all(bx_eng) else None

    def beyond(rs: list) -> str:
        if floor is None or None in rs:
            return "missing"
        if all(x > floor for x in rs):
            return "bx higher"
        if all(x < 1 / floor for x in rs):
            return "bx lower"
        return "not distinguishable"

    summary = {
        "rate": rate,
        "blocks": len(blocks),
        "rows": per_row,
        "p99_ratio_bx_over_synthetic": ratio,
        "synthetic_engine_spread": floor,
        "reading": {arm: beyond(ratio[arm]) for arm in ARMS},
        "median_rtt_ns": {
            f"{c}_{arm}": {
                k: statistics.median(
                    r["loadgen"]["rtt"][k] for r in rows if r["client"] == c and r["arm"] == arm
                )
                for k in ("p50_ns", "p99_ns", "p999_ns")
            }
            for c in CLIENTS
            for arm in ARMS
        },  # fmt: skip
        "rtt_range_ns": {
            f"{c}_{arm}": {
                k: span(
                    [r["loadgen"]["rtt"][k] for r in rows if r["client"] == c and r["arm"] == arm]
                )
                for k in ("p50_ns", "p99_ns", "p999_ns")
            }
            for c in CLIENTS
            for arm in ARMS
        },
        # Not predicted (read after the runs): rows split by the busy cores the cool-down
        # last saw before the run (scripts/m4_3shard.py cool_down), under 1 or not.
        "post_hoc_by_start_busy": {
            name: {
                "rows": [f"{r['client']} {r['arm']} {r['block']}" for r in grp],
                "start_busy": known_span([start_busy(r) for r in grp]),
                "busy_before_launch": known_span(
                    [(r.get("machine_before") or {}).get("cpubusy") for r in grp]
                ),
                "p99_ns": known_span([r["loadgen"]["rtt"]["p99_ns"] for r in grp]),
            }
            # a row without a cool-down reading is in neither group
            for name, grp in (
                ("under_1", [r for r in rows if start_busy(r) is not None and start_busy(r) < 1]),
                (
                    "1_or_more",
                    [r for r in rows if start_busy(r) is not None and start_busy(r) >= 1],
                ),
            )
        },
        "inproc_p99_share_of_rtt_p99": (
            bx_p99_inproc / bx_eng_med if bx_p99_inproc is not None and bx_eng_med else None
        ),  # fmt: skip
    }
    full = all((c, a, b) in by for c in CLIENTS for a in ARMS for b in blocks) and blocks
    claims = {
        "B5": bool(full)
        and all(
            r["loadgen"]["errors"] == 0
            and r["loadgen"]["achieved_rate"] >= 0.99 * rate
            and (r["arm"] != "engine" or (r.get("logs_replay_identical") or [False]) == [True] * 3)
            for r in rows
        ),  # fmt: skip
        "B6": bool(full) and all(x < 1_000_000 for x in bx_eng),
        "B7": bool(full) and all(x is not None and 0.67 <= x <= 1.5 for x in ratio["engine"]),
        "B8": bool(full) and all(x is not None and 0.67 <= x <= 1.5 for x in ratio["echo"]),
        "B9": summary["inproc_p99_share_of_rtt_p99"] is not None
        and summary["inproc_p99_share_of_rtt_p99"] < 0.01,
    }
    return summary, claims


def score(inproc_path: Path, e2e_path: Path) -> dict:
    a = json.loads(inproc_path.read_text())
    b = json.loads(e2e_path.read_text())
    sa, ca = inproc(a)
    sb, cb = e2e(b, sa["latency_median_ns"]["bx"]["p99_ns"] if sa["latency_runs"]["bx"] else None)
    loads = [r["machine_before"]["load_1m"] for r in a["rows"]] + [
        r["machine_before"]["load_1m"] for r in b["rows"]
    ]
    power = sorted({r[k].get("power", "") for d in (a, b) for r in d["rows"]
                    for k in ("machine_before", "machine_after")})  # fmt: skip
    gate = [r["cool_down"]["quiet_gate_met"] for d in (a, b) for r in d["rows"] if r["cool_down"]]
    return {
        "prediction": PREDICTION,
        "inproc": str(inproc_path),
        "e2e": str(e2e_path),
        "cpu_model": a.get("cpu_model"),
        "commits": {"inproc": a.get("commit"), "e2e": b.get("commit")},
        "source_dirty": {"inproc": a.get("source_dirty"), "e2e": b.get("source_dirty")},
        "machine": {
            "load_1m_before_max": max(loads),
            "power": power,
            "quiet_gate_met": f"{sum(gate)} of {len(gate)}",
            # the gate's last reading (cool_down) and the one just before launch
            # (machine_before, taken after the cool-down): busy cores, every run
            "cool_down_cpubusy": span(
                [r["cool_down"]["cpubusy"] for d in (a, b) for r in d["rows"] if r["cool_down"]]
            ),
            "cpubusy_before_launch": span(
                [r["machine_before"]["cpubusy"] for d in (a, b) for r in d["rows"]]
            ),
        },  # fmt: skip
        "inproc_summary": sa,
        "e2e_summary": sb,
        "claims": {**ca, **cb},
    }


def main(argv: list[str]) -> int:
    if len(argv) == 4 and argv[0] == "build":
        out = score(Path(argv[1]), Path(argv[2]))
        Path(argv[3]).write_text(json.dumps(out, indent=1) + "\n")
        print(json.dumps(out["claims"]))
        return 0
    if len(argv) == 2 and argv[0] == "check":
        have = json.loads(Path(argv[1]).read_text())
        want = json.loads(json.dumps(score(Path(have["inproc"]), Path(have["e2e"]))))
        if want != have:
            print(f"{argv[1]}: differs from a fresh score", file=sys.stderr)
            return 1
        print(f"{argv[1]}: matches; claims {json.dumps(have['claims'])}")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
