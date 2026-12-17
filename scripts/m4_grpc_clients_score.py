#!/usr/bin/env python3
"""Score: gRPC stream clients for the 3-shard cell on one Apple M4.

bench/predictions/2026-12-17-grpc-stream-client-m4.md

  m4_grpc_clients_score.py build RESULT.json [INPUT.bin]   add `scored` to the result
                                                          (scripts/m4_3shard.py --client ...);
                                                          with the input, record its hash and
                                                          messages per symbol first
  m4_grpc_clients_score.py check RESULT.json               recompute `scored`, exit 1 on any
                                                          difference

Clients: sync (today's), cb, cbsleep, cb1conn. Claims, as the prediction words them:
  1 sound, every run: errors 0, failed streams 0, status frames 0, achieved at least
    99% of the offered rate; engine runs' shard logs replay to the same events
  2 every sync engine run: RTT p99 over 100 ms
  3 each block, engine and echo: cbsleep RTT p99 at most one tenth of sync's
  4 each block, engine and echo: cbsleep loadgen cores at most two thirds of sync's
  5 every cbsleep engine run: RTT p99 under 10 ms
  6 every client's median engine RTT p99 is 1,000 us or more (the roadmap's 1 ms is
    not met)
  7 each block, engine runs: cb1conn shard CPU per message below cb's
A comparison between two clients uses the two runs of the same arm in the same
block. A claim that needs a figure a run did not record (loadgen cores come from ps
samples) is false, and `missing` lists the run.
Standard library only.
"""

from __future__ import annotations

import hashlib
import json
import statistics
import struct
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-17-grpc-stream-client-m4.md"
CLIENTS = ("sync", "cb", "cbsleep", "cb1conn")
ARMS = ("engine", "echo")
SOUND_SHARE = 0.99
BASELINE_FLOOR_NS = 100_000_000
RTT_RATIO = 0.1
CORES_RATIO = 2 / 3
CBSLEEP_LIMIT_NS = 10_000_000
TARGET_US = 1_000.0

MESSAGE_BYTES = 48
SYMBOL_OFFSET = 4  # Message: kind, side, tif, flags (1 byte each), then uint32 symbol


def us(ns: float) -> float:
    return round(ns / 1e3, 1)


def span(xs: list[float]) -> list[float]:
    return [min(xs), max(xs)]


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


def per_run(r: dict, offered: float) -> dict:
    lg = r["loadgen"]
    rtt, resp = lg["rtt"], lg["response_time"]
    share = lg["achieved_rate"] / offered
    replay = r.get("logs_replay_identical")
    sound = (
        lg["errors"] == 0
        and lg["streams_failed"] == 0
        and lg["status_frames"] == 0
        and share >= SOUND_SHARE
        and (r["arm"] != "engine" or (bool(replay) and all(replay)))
    )
    return {
        "client": r["client"],
        "block": r["block"],
        "arm": r["arm"],
        "run": r["run"],
        "sound": sound,
        "achieved_share": round(share, 4),
        "rtt_p50_us": us(rtt["p50_ns"]),
        "rtt_p99_us": us(rtt["p99_ns"]),
        "rtt_p999_us": us(rtt["p999_ns"]),
        "response_p99_us": us(resp["p99_ns"]),
        "max_behind_schedule_ms": round(lg["max_behind_schedule_ns"] / 1e6, 2),
        "loadgen_cores": r["loadgen_cores"],
        "loadgen_threads": r["loadgen_threads"],
        "shard_cores": r["shard_cores"],
        "shard_cpu_us_per_message": round(sum(r["shard_cpu_s"]) * 1e6 / lg["messages"], 3),
    }


def score(d: dict) -> dict:
    offered = float(d["rate"])
    runs = [per_run(r, offered) for r in d["rows"]]
    cell = {(x["block"], x["client"], x["arm"]): x for x in runs}
    if len(cell) != len(runs):
        raise SystemExit("two runs of one client and arm in one block")
    blocks = sorted({x["block"] for x in runs})
    want = {(b, c, a) for b in blocks for c in CLIENTS for a in ARMS}
    if set(cell) != want:
        raise SystemExit(
            f"runs do not cover every block, client and arm: {sorted(want ^ set(cell))}"
        )

    missing: list[str] = []

    def ratio(b: int, arm: str, key: str, num: str, den: str) -> float | None:
        n, m = cell[(b, num, arm)][key], cell[(b, den, arm)][key]
        if n is None or m is None or m == 0:
            missing.append(f"block {b} {arm} {key}: {num} {n}, {den} {m}")
            return None
        return round(n / m, 4)

    against_sync = {
        c: {
            arm: {
                "rtt_p99_ratio": [ratio(b, arm, "rtt_p99_us", c, "sync") for b in blocks],
                "loadgen_cores_ratio": [ratio(b, arm, "loadgen_cores", c, "sync") for b in blocks],
            }
            for arm in ARMS
        }
        for c in CLIENTS
        if c != "sync"
    }
    shard_cpu_1conn_over_cb = [
        ratio(b, "engine", "shard_cpu_us_per_message", "cb1conn", "cb") for b in blocks
    ]

    def of(client: str, arm: str) -> list[dict]:
        return [cell[(b, client, arm)] for b in blocks]

    medians = {
        c: {arm: statistics.median(x["rtt_p99_us"] for x in of(c, arm)) for arm in ARMS}
        for c in CLIENTS
    }

    def within(arm: str, key: str, num: str, den: str, limit: float, strict: bool = False) -> bool:
        """num's figure at most limit x den's (below it if strict) in every block, on
        the figures themselves: the ratios above are rounded for reading."""
        for b in blocks:
            n, m = cell[(b, num, arm)][key], cell[(b, den, arm)][key]
            if n is None or m is None or not (n < limit * m if strict else n <= limit * m):
                return False
        return True

    def ranges(xs: list[dict]) -> dict:
        out = {
            k: span([x[k] for x in xs])
            for k in (
                "achieved_share",
                "rtt_p50_us",
                "rtt_p99_us",
                "rtt_p999_us",
                "response_p99_us",
                "max_behind_schedule_ms",
                "loadgen_threads",
                "shard_cpu_us_per_message",
            )
        }
        cores = [x["loadgen_cores"] for x in xs if x["loadgen_cores"] is not None]
        out["loadgen_cores"] = span(cores) if cores else None
        out["shard_cores"] = span([c for x in xs for c in x["shard_cores"]])
        return out

    callback = [c for c in CLIENTS if c != "sync"]
    rows = d["rows"]
    pub = [r["public_servers"] for r in rows]
    return {
        "prediction": PREDICTION,
        "claims": {
            "1_sound": all(x["sound"] for x in runs),
            "2_sync_engine_rtt_p99_over_100ms": all(
                x["rtt_p99_us"] * 1e3 > BASELINE_FLOOR_NS for x in of("sync", "engine")
            ),
            "3_cbsleep_rtt_p99_le_tenth_of_sync": all(
                within(arm, "rtt_p99_us", "cbsleep", "sync", RTT_RATIO) for arm in ARMS
            ),
            "4_cbsleep_cores_le_two_thirds_of_sync": all(
                within(arm, "loadgen_cores", "cbsleep", "sync", CORES_RATIO) for arm in ARMS
            ),
            "5_cbsleep_engine_rtt_p99_under_10ms": all(
                x["rtt_p99_us"] * 1e3 < CBSLEEP_LIMIT_NS for x in of("cbsleep", "engine")
            ),
            "6_no_client_median_engine_rtt_p99_under_1ms": all(
                medians[c]["engine"] >= TARGET_US for c in CLIENTS
            ),
            "7_cb1conn_shard_cpu_below_cb": within(
                "engine", "shard_cpu_us_per_message", "cb1conn", "cb", 1.0, strict=True
            ),
        },
        "missing": missing,
        "unsound_runs": [[x["block"], x["client"], x["arm"]] for x in runs if not x["sound"]],
        "blocks": blocks,
        "median_rtt_p99_us": medians,
        "against_sync_per_block": against_sync,
        "shard_cpu_cb1conn_over_cb_per_block": shard_cpu_1conn_over_cb,
        # The README row if claims 3 and 5 hold: the callback client with the lowest
        # median engine RTT p99 (the first of CLIENTS' order on a tie).
        "lowest_median_engine_callback_client": min(callback, key=lambda c: medians[c]["engine"]),
        "ranges": {c: {arm: ranges(of(c, arm)) for arm in ARMS} for c in CLIENTS},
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
            # Foreign processes over half a core at the ps reading before and after each
            # run: how many of the readings list each name, and its %CPU range there.
            "over_half_core_before": foreign(rows, "machine_before"),
            "over_half_core_after": foreign(rows, "machine_after"),
        },
    }


def foreign(rows: list[dict], key: str) -> dict:
    by_name: dict[str, list[float]] = {}
    for r in rows:
        seen: dict[str, float] = {}
        for x in r.get(key, {}).get("over_half_core", []):
            seen[x["comm"]] = seen.get(x["comm"], 0.0) + x["pcpu"]
        for name, pcpu in seen.items():
            by_name.setdefault(name, []).append(pcpu)
    return {n: {"runs": len(v), "pcpu": span(v)} for n, v in sorted(by_name.items())}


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
        print(f"claims {s['claims']}")
        print(f"median RTT p99 (us) {s['median_rtt_p99_us']}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
