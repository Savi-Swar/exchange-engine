#!/usr/bin/env python3
"""Score: three shards at 50,000 orders/s each, binary entry, one Apple M4.

bench/predictions/2026-12-16-m4-three-shards-binary.md

  m4_3shard_score.py build RESULT.json [INPUT.bin]   add `scored` to the result
                                                    (scripts/m4_3shard.py's); with the
                                                    input, record its hash and messages
                                                    per symbol as `input_detail` first
  m4_3shard_score.py check RESULT.json               recompute `scored`, exit 1 on any difference

Claims, as the prediction words them:
  1 sound, every run: errors 0, status frames 0, achieved at least 99% of the offered
    rate; engine runs' shard logs replay to the same events
  2 every engine run: RTT p99 under 1,000 us
  3 every engine run: response-time p99 under 2,000 us
  4 every run: the busiest loadgen thread under 0.80 of a core
  5 median engine RTT p99 over median echo RTT p99 at most 1.5
A run's client is saturated if any of: busiest thread at 0.90 of a core or more,
achieved under 99% of offered, response p99 over twice RTT p99. Each test is
recorded on its own.

The schedule (`schedule`, `run_end`): loadgen gives each symbol its own connection,
paced at offered / symbols, and sends message i of a symbol at start + i / that
rate, so the schedule ends at the busiest symbol's last message, not at messages /
offered. Its `seconds` runs from start until every thread has joined.
Standard library only.
"""

from __future__ import annotations

import hashlib
import json
import statistics
import struct
import sys
from pathlib import Path

SOUND_SHARE = 0.99
RTT_TARGET_NS = 1_000_000
RESPONSE_LIMIT_NS = 2_000_000
HEADROOM_CORES = 0.80
SATURATED_CORES = 0.90
ENGINE_OVER_ECHO = 1.5


def us(ns: float) -> float:
    return round(ns / 1e3, 1)


def span(xs: list[float]) -> list[float]:
    return [min(xs), max(xs)]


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


def schedule(d: dict) -> dict:
    """When each symbol's connection is due to send its last message."""
    counts = d["input_detail"]["messages_per_symbol"]
    per_conn = float(d["rate"]) / len(counts)
    ends = [(n - 1) / per_conn for n in counts]
    nominal = sum(counts) / float(d["rate"])
    return {
        "per_connection_rate": per_conn,
        "messages_per_symbol": span(counts),
        "nominal_s": nominal,
        "first_connection_done_s": round(min(ends), 6),
        "last_scheduled_send_s": round(max(ends), 6),
        "connections_done_before_nominal": sum(e < nominal for e in ends),
    }


def per_run(r: dict, offered: float, last_send_s: float) -> dict:
    lg = r["loadgen"]
    rtt, resp = lg["rtt"], lg["response_time"]
    threads = sorted(r["loadgen_thread_cores"], reverse=True)
    share = lg["achieved_rate"] / offered
    replay = r.get("logs_replay_identical")
    sound = (
        lg["errors"] == 0
        and lg["status_frames"] == 0
        and share >= SOUND_SHARE
        and (r["arm"] != "engine" or (bool(replay) and all(replay)))
    )
    return {
        "arm": r["arm"],
        "run": r["run"],
        "sound": sound,
        "achieved_share": round(share, 4),
        "rtt_p50_us": us(rtt["p50_ns"]),
        "rtt_p99_us": us(rtt["p99_ns"]),
        "rtt_p999_us": us(rtt["p999_ns"]),
        "response_p99_us": us(resp["p99_ns"]),
        "response_over_rtt_p99": round(resp["p99_ns"] / rtt["p99_ns"], 3),
        "max_behind_schedule_ms": round(lg["max_behind_schedule_ns"] / 1e6, 2),
        "seconds": lg["seconds"],
        # the run's clock (start to the last thread's join) past the last scheduled send
        "after_last_scheduled_send_ms": round((lg["seconds"] - last_send_s) * 1e3, 3),
        "busiest_thread_cores": threads[0],
        "second_thread_cores": threads[1],
        "shard_cores": r["shard_cores"],
        "shard_cpu_us_per_message": round(sum(r["shard_cpu_s"]) * 1e6 / lg["messages"], 3),
        "rtt_p99_under_target": rtt["p99_ns"] < RTT_TARGET_NS,
        "response_p99_under_limit": resp["p99_ns"] < RESPONSE_LIMIT_NS,
        "thread_has_headroom": threads[0] < HEADROOM_CORES,
        "saturated_by": {
            "busiest_thread": threads[0] >= SATURATED_CORES,
            "achieved_rate": share < SOUND_SHARE,
            "response_time": resp["p99_ns"] > 2 * rtt["p99_ns"],
        },
    }


def score(d: dict) -> dict:
    offered = float(d["rate"])
    sched = schedule(d)
    runs = [per_run(r, offered, sched["last_scheduled_send_s"]) for r in d["rows"]]
    eng = [x for x in runs if x["arm"] == "engine"]
    ech = [x for x in runs if x["arm"] == "echo"]
    med_eng = statistics.median(x["rtt_p99_us"] for x in eng)
    med_ech = statistics.median(x["rtt_p99_us"] for x in ech)
    ratio = round(med_eng / med_ech, 3)

    def ranges(xs: list[dict]) -> dict:
        return {
            k: span([x[k] for x in xs])
            for k in (
                "achieved_share",
                "rtt_p50_us",
                "rtt_p99_us",
                "rtt_p999_us",
                "response_p99_us",
                "busiest_thread_cores",
                "second_thread_cores",
                "shard_cpu_us_per_message",
            )
        } | {"shard_cores": span([c for x in xs for c in x["shard_cores"]])}

    rows = d["rows"]
    pub = [r["public_servers"] for r in rows]
    return {
        "prediction": "bench/predictions/2026-12-16-m4-three-shards-binary.md",
        "claims": {
            "1_sound": all(x["sound"] for x in runs),
            "2_rtt_p99_under_1ms": all(x["rtt_p99_under_target"] for x in eng),
            "3_response_p99_under_2ms": all(x["response_p99_under_limit"] for x in eng),
            "4_busiest_thread_under_0_80": all(x["thread_has_headroom"] for x in runs),
            "5_engine_over_echo_le_1_5": ratio <= ENGINE_OVER_ECHO,
        },
        "median_rtt_p99_us": {"engine": med_eng, "echo": med_ech},
        "engine_over_echo_rtt_p99": ratio,
        "runs_saturated_by": {
            k: sum(x["saturated_by"][k] for x in runs)
            for k in ("busiest_thread", "achieved_rate", "response_time")
        },
        "ranges": {"engine": ranges(eng), "echo": ranges(ech)},
        "schedule": sched,
        "run_end": {
            k: span([x[k] for x in runs])
            for k in ("seconds", "after_last_scheduled_send_ms", "max_behind_schedule_ms")
        },
        "runs": runs,
        "machine": {
            "quiet_gate_met_runs": sum(r["cool_down"]["quiet_gate_met"] for r in rows),
            "cool_down_s": span([r["cool_down"]["waited_s"] for r in rows]),
            "cpubusy_before": span([r["machine_before"]["cpubusy"] for r in rows]),
            "load_1m_before": span([r["machine_before"]["load_1m"] for r in rows]),
            "public_8790_listening_runs": sum(bool(p["8790"]["pids"]) for p in pub),
            "public_8790_cores": span([p["8790"]["cores"] for p in pub]),
            "public_8000_listening_runs": sum(bool(p["8000"]["pids"]) for p in pub),
            "public_8000_cores": span([p["8000"]["cores"] for p in pub]),
        },
    }


def main(argv: list[str]) -> int:
    if 2 <= len(argv) <= 3 and argv[0] in ("build", "check"):
        if argv[0] == "check" and len(argv) == 3:
            print(__doc__)
            return 2
        path = Path(argv[1])
        d = json.loads(path.read_text())
        if len(argv) == 3:
            d["input_detail"] = input_detail(Path(argv[2]))
        s = score(d)
        if argv[0] == "build":
            d["scored"] = s
            path.write_text(json.dumps(d, indent=2) + "\n")
        elif d.get("scored") != s:
            print("scored differs from the recomputed block")
            return 1
        c = s["claims"]
        print(f"claims {c}; engine/echo p99 {s['engine_over_echo_rtt_p99']}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
