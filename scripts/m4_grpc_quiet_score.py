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

Since the prediction's 2026-12-24 addendum (Verifier 1, round 1):
  - claim 1 also needs the run's settings to be the prediction's (SETTINGS, ORDER: rate,
    mode, warmup, symbols, both clients' flags, no other loadgen flags, the gate at the
    top and in every run's cool-down, a clean source tree, the run order as run, and
    input_detail.file equal to `input`); `settings_mismatch` names each that is not
  - a run whose loadgen failed is a row with `error`: unsound, so claim 1 is false and
    claims 3 to 5 are not scored (`status` says "not scored (needs 1)"); no rerun
  - `status` gives each claim as met, not met, or not scored (needs 1 / needs 2)
  - claim 2's cool-down also needs the recorded cpubusy at most 0.5, not only
    quiet_gate_met (the addendum's second note)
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

CLIENT_FLAGS = ["--stream-client", "callback", "--stream-channels", "per-target"]
SETTINGS = {
    "rate": 150000,
    "mode": "stream",
    "warmup": 30000,
    "symbols": 24,
    "loadgen_args": [],
    "clients": {PRIMARY: CLIENT_FLAGS, SECONDARY: [*CLIENT_FLAGS, "--wait", "sleep"]},
    "gate": {"busy_cores": 0.5, "cap_s": 600},
    "source_dirty": False,
}
# scripts/m4_3shard.py client_order([cb1conn, cb1sleep], 3): ABBA over 3 blocks
_AB = [(PRIMARY, "engine"), (PRIMARY, "echo"), (SECONDARY, "echo"), (SECONDARY, "engine")]
ORDER = [[b, c, a] for b in BLOCKS for c, a in (_AB if b % 2 == 0 else _AB[::-1])]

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


def settings_mismatch(d: dict) -> list[str]:
    """The keys whose values are not the prediction's."""
    bad = [k for k, v in SETTINGS.items() if d.get(k, "absent") != v]
    if d.get("order") != ORDER:
        bad.append("order")
    if [[r.get("block"), r.get("client"), r.get("arm")] for r in d["rows"]] != ORDER:
        bad.append("rows in run order")
    for i, r in enumerate(d["rows"]):
        cd = r.get("cool_down") or {}
        if (cd.get("limit"), cd.get("cap_s")) != (SETTINGS["gate"]["busy_cores"],
                                                  SETTINGS["gate"]["cap_s"]):  # fmt: skip
            bad.append(f"rows[{i}].cool_down")
    if (d.get("input_detail") or {}).get("file") != d.get("input"):
        bad.append("input_detail.file")
    return bad


def per_run(r: dict, offered: float, missing: list[str]) -> dict:
    lg = r.get("loadgen") or {}
    rtt, resp = lg.get("rtt") or {}, lg.get("response_time") or {}
    share = (lg.get("achieved_rate") or 0) / offered
    replay = r.get("logs_replay_identical")
    name = f"block {r['block']} {r['client']} {r['arm']}"
    if "error" in r:
        missing.append(f"{name}: failed run ({r['error']})")
    sound = (
        "error" not in r
        and lg.get("errors") == 0
        and lg.get("streams_failed") == 0
        and lg.get("status_frames") == 0
        and share >= SOUND_SHARE
        and (r["arm"] != "engine" or (bool(replay) and all(replay)))
    )
    fg = r.get("foreign")
    sp = (r.get("spotlight") or {}).get("cores")
    cd = r.get("cool_down") or {}
    busy = cd.get("cpubusy")
    gate = SETTINGS["gate"]["busy_cores"]
    cool = cd.get("quiet_gate_met") is True and busy is not None and busy <= gate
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
    p99 = rtt.get("p99_ns")
    behind = lg.get("max_behind_schedule_ns")
    cpu_s, msgs = r.get("shard_cpu_s"), lg.get("messages")
    shards = r.get("shard_cores") or []
    return {
        "client": r["client"],
        "block": r["block"],
        "arm": r["arm"],
        "run": r["run"],
        "sound": sound,
        "quiet": quiet,
        "error": r.get("error"),
        "achieved_share": round(share, 4),
        "rtt_p50_ns": rtt.get("p50_ns"),
        "rtt_p99_ns": p99,
        "rtt_p99_reading": None if p99 is None else reading(p99),
        "rtt_p999_ns": rtt.get("p999_ns"),
        "response_p99_ns": resp.get("p99_ns"),
        "max_behind_schedule_ms": None if behind is None else round(behind / 1e6, 2),
        "loadgen_cores": lc,
        "shard_cores": shards,
        "busy_cores_ours": None if lc is None or not shards else round(lc + sum(shards), 3),
        "shard_cpu_us_per_message": (round(sum(cpu_s) * 1e6 / msgs, 3) if cpu_s and msgs else None),
        "foreign_cores": None if fg is None else fg["cores"],
        "foreign_max_process_cores": None if fg is None else fg["max_process_cores"],
        "foreign_max_process_category": None if fg is None else fg["max_process_category"],
        "spotlight_cores": sp,
        "cool_down_met": cool,
        "ac_power": power,
    }


def score(d: dict) -> dict:
    offered = float(d.get("rate") or SETTINGS["rate"])  # an absent rate is a mismatch
    missing: list[str] = []
    runs = [per_run(r, offered, missing) for r in d["rows"]]
    cell = {(x["block"], x["client"], x["arm"]): x for x in runs}
    want = {(b, c, a) for b in BLOCKS for c in CLIENTS for a in ARMS}
    if len(cell) != len(runs) or set(cell) != want:
        raise SystemExit(
            "not a scored set (a partial window, or not the predicted runs): "
            f"runs are not 3 blocks x {list(CLIENTS)} x {list(ARMS)} once each: "
            f"{sorted(want ^ set(cell))}, {len(runs)} runs"
        )
    sha = (d.get("input_detail") or {}).get("sha256")
    if sha is None:
        missing.append("input_detail.sha256")

    def of(client: str, arm: str) -> list[dict]:
        return [cell[(b, client, arm)] for b in BLOCKS]

    mismatch = settings_mismatch(d)
    sound = sha == INPUT_SHA256 and not mismatch and all(x["sound"] for x in runs)
    quiet = all(x["quiet"] for x in runs)
    base = sound and quiet

    def med(xs: list) -> float | None:
        return None if None in xs else statistics.median(xs)

    median = {c: {arm: med([x["rtt_p99_ns"] for x in of(c, arm)]) for arm in ARMS} for c in CLIENTS}

    def ratios(arm: str) -> list[float | None]:
        out = []
        for b in BLOCKS:
            x, y = cell[(b, SECONDARY, arm)]["rtt_p99_ns"], cell[(b, PRIMARY, arm)]["rtt_p99_ns"]
            out.append(None if x is None or not y else round(x / y, 4))
        return out

    def under(arm: str) -> bool:
        ns = [x["rtt_p99_ns"] for x in of(PRIMARY, arm)]
        return None not in ns and all(v <= MET_MAX_NS for v in ns)

    m5 = median[PRIMARY]["engine"]
    claims = {
        "1_sound": sound,
        "2_quiet": quiet,
        "3_cb1conn_engine_rtt_p99_under_1ms_every_run": base and under("engine"),
        "4_cb1conn_echo_rtt_p99_under_1ms_every_run": base and under("echo"),
        "5_cb1conn_engine_median_below_20261217": base and m5 is not None and m5 < OLD_MEDIAN_NS,
    }

    def word(k: str) -> str:
        if k[0] in "345" and not sound:
            return "not scored (needs 1)"
        if k[0] in "345" and not quiet:
            return "not scored (needs 2)"
        return "met" if claims[k] else "not met"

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
        "claims": claims,
        "status": {k: word(k) for k in claims},
        "settings_mismatch": mismatch,
        "failed_runs": [
            [x["block"], x["client"], x["arm"], x["error"]] for x in runs if x["error"]
        ],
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
        print(f"claims {s['status']}")
        print(f"median RTT p99 (ns) {s['median_rtt_p99_ns']}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
