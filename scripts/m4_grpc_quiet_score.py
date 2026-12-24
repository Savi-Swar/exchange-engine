#!/usr/bin/env python3
"""Score: the 3-shard gRPC cell on a quiet Apple M4.

bench/predictions/2026-12-24-m4-grpc-quiet.md

  m4_grpc_quiet_score.py build RESULT.json INPUT.bin   record the input's hash and messages
                                                       per symbol, then add `scored` to the
                                                       result (scripts/m4_3shard.py --client ...)
  m4_grpc_quiet_score.py check RESULT.json             recompute `scored`, exit 1 on any
                                                       difference

Clients: cb1conn (primary: the 2026-12-17 row's client, unchanged) and cb1sleep (the same
with --wait sleep; recorded only, in no claim). loadgen's percentiles are the lower bound
of a histogram bucket 1/16 of a power of two wide; between 524,288 and 1,048,576 ns a
bucket is 32,768 ns wide, so a reported 950,272 ns means under 983,040 ns (under 1 ms),
983,040 ns straddles 1 ms (undecided, not met), and 1,015,808 ns or more is over.

Claims, as the prediction words them:
  1 sound, every run: errors 0, failed streams 0, status frames 0, achieved at least 99%
    of the offered rate; engine runs' shard logs replay to the same events; the input is
    the 2026-12-17 file (sha256 a9961146...)
  2 quiet, every run: the cool-down gate met; foreign CPU recorded over the run, under 0.5
    core for every single foreign process and at most 1.0 core in total; Spotlight at
    most 0.25 core over the run; AC power before and after
  3 the target, needs 1 and 2: every cb1conn engine run's RTT p99 reads at most 950,272 ns
  4 needs 1 and 2: every cb1conn echo run's RTT p99 reads at most 950,272 ns
  5 needs 1 and 2: the median cb1conn engine RTT p99 is below 1,179,648 ns (the
    2026-12-17 median)
The run set must be 3 blocks x 2 clients x 2 arms, or the scorer exits. A claim that needs
a figure a run did not record is false, and `missing` lists the run. Standard library only.
"""

from __future__ import annotations

import hashlib
import json
import statistics
import struct
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-24-m4-grpc-quiet.md"
PRIMARY, SECONDARY = "cb1conn", "cb1sleep"
CLIENTS = (PRIMARY, SECONDARY)
ARMS = ("engine", "echo")
BLOCKS = (0, 1, 2)
SOUND_SHARE = 0.99
INPUT_SHA256 = "a9961146dbf05c7d581b8640bcec2594f956b6cff6de7779edd65512a27382ab"
MET_MAX_NS = 950_272  # reported lower bound; its bucket ends at 983,040 ns
STRADDLE_NS = 983_040  # the bucket [983,040, 1,015,808) holds 1 ms
OLD_MEDIAN_NS = 1_179_648  # cb1conn engine median RTT p99, 2026-12-17
FOREIGN_PROCESS_LT = 0.5
FOREIGN_TOTAL_LE = 1.0
SPOTLIGHT_LE = 0.25

MESSAGE_BYTES = 48
SYMBOL_OFFSET = 4  # Message: kind, side, tif, flags (1 byte each), then uint32 symbol


def input_detail(path: Path) -> dict:
    b = path.read_bytes()
    counts: dict[int, int] = {}
    for i in range(0, len(b), MESSAGE_BYTES):
        sym = struct.unpack_from("<I", b, i + SYMBOL_OFFSET)[0]
        counts[sym] = counts.get(sym, 0) + 1
    return {
        "file": path.name,
        "bytes": len(b),
        "sha256": hashlib.sha256(b).hexdigest(),
        "messages_per_symbol": [counts[k] for k in sorted(counts)],
    }


def reading(ns: int) -> str:
    """What a reported RTT p99 says about 1 ms."""
    if ns <= MET_MAX_NS:
        return "under"
    if ns == STRADDLE_NS:
        return "undecided"
    return "over"


def per_run(r: dict, offered: float, missing: list[str]) -> dict:
    lg = r["loadgen"]
    rtt, resp = lg["rtt"], lg["response_time"]
    share = lg["achieved_rate"] / offered
    replay = r.get("logs_replay_identical")
    name = f"block {r['block']} {r['client']} {r['arm']}"
    sound = (
        lg["errors"] == 0
        and lg["streams_failed"] == 0
        and lg["status_frames"] == 0
        and share >= SOUND_SHARE
        and (r["arm"] != "engine" or (bool(replay) and all(replay)))
    )
    fg = r.get("foreign")
    sp = (r.get("spotlight") or {}).get("cores")
    cool = (r.get("cool_down") or {}).get("quiet_gate_met") is True
    power = all(
        "AC Power" in ((r.get(k) or {}).get("power") or "")
        for k in ("machine_before", "machine_after")
    )
    if fg is None:
        missing.append(f"{name}: foreign")
    if sp is None:
        missing.append(f"{name}: spotlight")
    quiet = (
        cool
        and power
        and fg is not None
        and fg["max_process_cores"] < FOREIGN_PROCESS_LT
        and fg["cores"] <= FOREIGN_TOTAL_LE
        and sp is not None
        and sp <= SPOTLIGHT_LE
    )
    lc = r.get("loadgen_cores")
    return {
        "client": r["client"],
        "block": r["block"],
        "arm": r["arm"],
        "run": r["run"],
        "sound": sound,
        "quiet": quiet,
        "achieved_share": round(share, 4),
        "rtt_p50_ns": rtt["p50_ns"],
        "rtt_p99_ns": rtt["p99_ns"],
        "rtt_p99_reading": reading(rtt["p99_ns"]),
        "rtt_p999_ns": rtt["p999_ns"],
        "response_p99_ns": resp["p99_ns"],
        "max_behind_schedule_ms": round(lg["max_behind_schedule_ns"] / 1e6, 2),
        "loadgen_cores": lc,
        "shard_cores": r["shard_cores"],
        "busy_cores_ours": None if lc is None else round(lc + sum(r["shard_cores"]), 3),
        "shard_cpu_us_per_message": round(sum(r["shard_cpu_s"]) * 1e6 / lg["messages"], 3),
        "foreign_cores": None if fg is None else fg["cores"],
        "foreign_max_process_cores": None if fg is None else fg["max_process_cores"],
        "foreign_max_process_category": None if fg is None else fg["max_process_category"],
        "spotlight_cores": sp,
        "cool_down_met": cool,
        "ac_power": power,
    }


def score(d: dict) -> dict:
    offered = float(d["rate"])
    missing: list[str] = []
    runs = [per_run(r, offered, missing) for r in d["rows"]]
    cell = {(x["block"], x["client"], x["arm"]): x for x in runs}
    want = {(b, c, a) for b in BLOCKS for c in CLIENTS for a in ARMS}
    if len(cell) != len(runs) or set(cell) != want:
        raise SystemExit(
            f"runs are not 3 blocks x {list(CLIENTS)} x {list(ARMS)} once each: "
            f"{sorted(want ^ set(cell))}, {len(runs)} runs"
        )
    sha = (d.get("input_detail") or {}).get("sha256")
    if sha is None:
        missing.append("input_detail.sha256")

    def of(client: str, arm: str) -> list[dict]:
        return [cell[(b, client, arm)] for b in BLOCKS]

    sound = sha == INPUT_SHA256 and all(x["sound"] for x in runs)
    quiet = all(x["quiet"] for x in runs)
    base = sound and quiet
    median = {
        c: {arm: statistics.median(x["rtt_p99_ns"] for x in of(c, arm)) for arm in ARMS}
        for c in CLIENTS
    }

    def ratios(arm: str) -> list[float]:
        return [
            round(
                cell[(b, SECONDARY, arm)]["rtt_p99_ns"] / cell[(b, PRIMARY, arm)]["rtt_p99_ns"],
                4,
            )
            for b in BLOCKS
        ]

    def span(xs: list) -> list | None:
        xs = [x for x in xs if x is not None]
        return [min(xs), max(xs)] if xs else None

    def ranges(xs: list[dict]) -> dict:
        keys = (
            "achieved_share",
            "rtt_p50_ns",
            "rtt_p99_ns",
            "rtt_p999_ns",
            "response_p99_ns",
            "max_behind_schedule_ms",
            "loadgen_cores",
            "busy_cores_ours",
            "shard_cpu_us_per_message",
            "foreign_cores",
            "spotlight_cores",
        )
        out = {k: span([x[k] for x in xs]) for k in keys}
        out["shard_cores"] = span([c for x in xs for c in x["shard_cores"]])
        return out

    return {
        "prediction": PREDICTION,
        "claims": {
            "1_sound": sound,
            "2_quiet": quiet,
            "3_cb1conn_engine_rtt_p99_under_1ms_every_run": base
            and all(x["rtt_p99_ns"] <= MET_MAX_NS for x in of(PRIMARY, "engine")),
            "4_cb1conn_echo_rtt_p99_under_1ms_every_run": base
            and all(x["rtt_p99_ns"] <= MET_MAX_NS for x in of(PRIMARY, "echo")),
            "5_cb1conn_engine_median_below_20261217": base
            and median[PRIMARY]["engine"] < OLD_MEDIAN_NS,
        },
        "missing": missing,
        "input_sha256": sha,
        "unsound_runs": [[x["block"], x["client"], x["arm"]] for x in runs if not x["sound"]],
        "unquiet_runs": [[x["block"], x["client"], x["arm"]] for x in runs if not x["quiet"]],
        "primary_engine_readings": [x["rtt_p99_reading"] for x in of(PRIMARY, "engine")],
        "median_rtt_p99_ns": median,
        # recorded only: cb1sleep's RTT p99 over cb1conn's, same block and arm
        "cb1sleep_over_cb1conn_rtt_p99": {arm: ratios(arm) for arm in ARMS},
        "ranges": {c: {arm: ranges(of(c, arm)) for arm in ARMS} for c in CLIENTS},
        "runs": runs,
    }


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[0] == "build" or len(argv) == 2 and argv[0] == "check":
        path = Path(argv[1])
        d = json.loads(path.read_text())
        if argv[0] == "build":
            d["input_detail"] = input_detail(Path(argv[2]))
        s = score(d)
        if argv[0] == "build":
            d["scored"] = s
            path.write_text(json.dumps(d, indent=2) + "\n")
        elif d.get("scored") != s:
            print("scored differs from the recomputed block")
            return 1
        print(f"claims {s['claims']}")
        print(f"median RTT p99 (ns) {s['median_rtt_p99_ns']}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
