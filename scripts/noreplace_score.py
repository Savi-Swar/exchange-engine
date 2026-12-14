#!/usr/bin/env python3
"""Score: no file synced or renamed over another on the image path.

bench/predictions/2026-12-14-files-without-replace.md

  noreplace_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result
  noreplace_score.py check RESULT.json                         recompute `scored`

Each log prints `MODEL: <cpu>` and one e2e_profile.py --replicas 3 result between
==AB_JSON_BEGIN tick50 and ==AB_JSON_END. Both arms are binary order entry (shared
client) against 3 replicas on one runner at --raft-tick-ms 50, on the image thread:
arm `base` runs --raft-rename-over (the image fsynced, the image and the rewritten log
renamed over the old files, as at 2689482), arm `change` the default. Cells:
sleep-engine-25000 (scored) and sleep-engine-50000 (data). A step time is the longest
over the three replicas in one run. A ratio holds on a runner only if it holds in each
first-arm group, on that group's medians. Written before any measured run.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import snapoff_score as ss  # noqa: E402

C25, C50, PAIRS = ss.C25, ss.C50, ss.PAIRS
REWRITE_US = 5_000
APPEND_US = 10_000
LOOP_US = 8_000
SLOW_STEP_US = 15_000  # the slow-disk rule: a base run with a step this long ...
SLOW_RUNS = 2  # ... in at least this many of the 6 base runs
SLOW_P99_NS = 10_000_000
P99_RATIO, P50_RATIO, CPU_RATIO = 1.20, 1.11, 1.05


def step_us(r: dict, key: str) -> int:
    return max(v or 0 for v in ss.after(r, key))


def rtt_p999(r: dict) -> float:
    return r["loadgen"]["rtt"]["p999_ns"]


def sound(r: dict) -> bool:
    """snapoff_score.sound, with both arms on the image thread and each arm on its
    own file path (Info.raft_rename_over on every replica of a base run only)."""
    lg = r["loadgen"]
    on_loop = ss.after(r, "image_on_loop")
    over = ss.after(r, "raft_rename_over")
    return (
        r.get("replicas") == 3
        and ss.tick_of(r) == 50
        and lg.get("mode") == "binary"
        and lg.get("binary_client") == "shared"
        and ss.achieved(r) >= 0.99
        and lg["errors"] == 0
        and lg.get("status_frames", 0) == 0
        and lg.get("streams_failed", 0) == 0
        and r["leader"] == r["leader_after"]
        and r.get("elections_during_run") == 0
        and r["converged"] is True
        and r.get("log_reproduced") is True
        and len(on_loop) == 3
        and all(v is False for v in on_loop)
        and len(over) == 3
        and all(v is (r["arm"] == "base") for v in over)
    )


def slow_runs(result: dict) -> int:
    """Base runs at 25,000/s whose longest log rewrite or append is 15 ms or more."""
    return sum(
        step_us(r, "log_rewrite_max_us") >= SLOW_STEP_US
        or step_us(r, "log_append_max_us") >= SLOW_STEP_US
        for r in ss.rows_of(result, C25, "base")
    )


def cell_summary(result: dict, cell: str) -> dict:
    out = ss.cell_summary(result, cell)
    for arm in ("base", "change"):
        rs = ss.rows_of(result, cell, arm)
        out[arm]["sound_runs"] = sum(sound(r) for r in rs)  # this A/B's rule
        out[arm]["rtt_p999_by_run_ms"] = [round(rtt_p999(r) / 1e6, 2) for r in rs]
        out[arm]["rename_over"] = [ss.after(r, "raft_rename_over") for r in rs]
    return out


def score(result: dict) -> dict:
    firsts = ("base", "change")
    ratios = {
        f: {
            "rtt_p99_25": ss.ratio(result, C25, ss.rtt_p99, f),
            "rtt_p50_25": ss.ratio(result, C25, ss.rtt_p50, f),
            "replicas_cpu_25": ss.ratio(result, C25, ss.replicas_us, f),
            "rtt_p999_25": ss.ratio(result, C25, rtt_p999, f),
            "rtt_p99_50": ss.ratio(result, C50, ss.rtt_p99, f),
        }
        for f in firsts
    }

    def each(key, bound) -> bool:
        return all(
            ratios[f][key] is not None and ratios[f][key] <= bound for f in firsts
        )

    ch = ss.rows_of(result, C25, "change")
    full = len(ch) == PAIRS
    n_slow = slow_runs(result)
    slow = n_slow >= SLOW_RUNS

    def every(test) -> bool:
        return full and all(test(r) for r in ch)

    held = {
        "W1_change_log_rewrite_at_most_5ms_every_run": every(
            lambda r: step_us(r, "log_rewrite_max_us") <= REWRITE_US
        ),
        "W2_change_log_append_at_most_10ms_every_run": every(
            lambda r: step_us(r, "log_append_max_us") <= APPEND_US
        ),
        "W3_change_image_loop_max_at_most_8ms_every_run": every(
            lambda r: ss.loop_max_us(r) <= LOOP_US
        ),
        "W4_rtt_p99_at_most_1.20x": each("rtt_p99_25", P99_RATIO),
        # None: not a slow-disk runner, so the claim does not apply to it.
        "W5_slow_disk_change_rtt_p99_under_10ms_every_run": (
            every(lambda r: ss.rtt_p99(r) < SLOW_P99_NS) if slow else None
        ),
        "W6_rtt_p50_at_most_1.11x": each("rtt_p50_25", P50_RATIO),
        "W7_replicas_cpu_per_order_at_most_1.05x": each("replicas_cpu_25", CPU_RATIO),
        "W8_every_change_run_sound_with_5_leader_images": every(
            lambda r: sound(r) and ss.leader_images(r) >= ss.MIN_LEADER_IMAGES
        ),
    }
    applies = [v for v in held.values() if v is not None]
    busy = [r["machine_busy_cores"] for r in ch]
    return {
        "cells": {c: cell_summary(result, c) for c in (C25, C50)},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "change_25k_median_busy_cores": statistics.median(busy) if busy else None,
        "slow_base_runs": n_slow,
        "slow_disk_runner": slow,
        "held": held,
        "held_count": sum(applies),
        "claims_applying": len(applies),
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            cells = re.findall(
                r"==AB_JSON_BEGIN tick50\n(.*?)\n==AB_JSON_END", text, re.S
            )
            if len(cells) != 1:
                raise SystemExit(f"{log}: {len(cells)} tick50 results, want 1")
            result = json.loads(cells[0])
            x = {
                "run": p.parent.parent.name,
                "cpu_model": ss.model_of(text),
                "result": result,
                "scored": score(result),
            }
            s = x["scored"]
            print(
                x["run"],
                x["cpu_model"],
                "slow-disk" if s["slow_disk_runner"] else "fast-disk",
                f"{s['held_count']} of {s['claims_applying']}",
                s["held"],
            )
            runners.append(x)
        d = {"_doc": doc, "commit": commit, "runners": runners}
        out.write_text(json.dumps(d, indent=1) + "\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if score(x["result"]) != x["scored"]]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
