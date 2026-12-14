#!/usr/bin/env python3
"""Score the state image off the Raft loop.

bench/predictions/2026-12-13-image-off-loop.md
bench/predictions/2026-12-13-image-publish-off-loop.md (the same claims, rerun)

  snapoff_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result
  snapoff_score.py check RESULT.json                         recompute `scored`

Each log prints `MODEL: <cpu>` and one e2e_profile.py --replicas 3 result between
==AB_JSON_BEGIN tick50 and ==AB_JSON_END. Both arms are binary order entry (shared
client) against 3 replicas on one runner at --raft-tick-ms 50, loadgen at the leader:
arm `base` runs --image-on-loop (the state image serialized on the Raft loop), arm
`change` the image thread. Cells: sleep-engine-25000 (scored) and sleep-engine-50000
(data). A ratio holds on a runner only if it holds in each first-arm group, on that
group's medians. Written before any measured run.

For the second prediction, before any run of it: a log may carry a second result
between ==AB_JSON_BEGIN stagger and ==AB_JSON_END (base --image-phase 0, change the
default, 25,000/s only). It is stored with its summary and ratios as data and takes no
part in the verdicts. The cell summary also lists the loop's longest single steps.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

C25, C50 = "sleep-engine-25000", "sleep-engine-50000"
PAIRS = 6  # per cell: 12 runs, half with base first
CHANGE_P99_NS = 25_000_000
CHANGE_LOOP_US = 15_000
MIN_LEADER_IMAGES = 5


def rows_of(result: dict, cell: str, arm: str, first: str | None = None) -> list[dict]:
    return [
        r
        for r in result["rows"]
        if r["cell"] == cell
        and r["arm"] == arm
        and (first is None or r.get("first") == first)
    ]


def rtt_p99(r: dict) -> float:
    return r["loadgen"]["rtt"]["p99_ns"]


def rtt_p50(r: dict) -> float:
    return r["loadgen"]["rtt"]["p50_ns"]


def replicas_us(r: dict) -> float:
    return r["replicas_total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def achieved(r: dict) -> float:
    return r["loadgen"]["achieved_rate"] / r["loadgen"]["offered_rate"]


def tick_of(r: dict) -> int:
    a = r.get("server_args", [])
    return int(a[a.index("--raft-tick-ms") + 1]) if "--raft-tick-ms" in a else 5


def after(r: dict, key: str) -> list:
    return [(x or {}).get(key) for x in r["raft_after"]]


def loop_max_us(r: dict) -> int:
    """The longest Raft-loop time on one image, over the three replicas."""
    return max(v or 0 for v in after(r, "image_loop_max_us"))


def leader_images(r: dict) -> int:
    i = r["leader"]
    return (r["raft_after"][i] or {}).get("snapshots_taken", 0) - (
        r["raft_before"][i] or {}
    ).get("snapshots_taken", 0)


def taken_or_installed(r: dict, key: str) -> list[int]:
    return [
        (a or {}).get(key, 0) - (b or {}).get(key, 0)
        for a, b in zip(r["raft_after"], r["raft_before"], strict=True)
    ]


STEPS = (
    "image_compact_max_us",
    "snapshot_save_max_us",
    "log_rewrite_max_us",
    "log_append_max_us",
)


def step_max_ms(rs: list[dict], key: str) -> list[float] | None:
    """Per run, a loop step's longest time over the replicas (None: not recorded)."""
    if not any(v is not None for r in rs for v in after(r, key)):
        return None
    return sorted(round(max(v or 0 for v in after(r, key)) / 1e3, 2) for r in rs)


def sound(r: dict) -> bool:
    lg = r["loadgen"]
    on_loop = after(r, "image_on_loop")
    return (
        r.get("replicas") == 3
        and tick_of(r) == 50
        and lg.get("mode") == "binary"
        and lg.get("binary_client") == "shared"
        and achieved(r) >= 0.99
        and lg["errors"] == 0
        and lg.get("status_frames", 0) == 0
        and lg.get("streams_failed", 0) == 0
        and r["leader"] == r["leader_after"]
        and r.get("elections_during_run") == 0
        and r["converged"] is True
        and r.get("log_reproduced") is True
        and len(on_loop) == 3
        and all(v is (r["arm"] == "base") for v in on_loop)
    )


def ratio(result: dict, cell: str, f, first: str) -> float | None:
    b, c = rows_of(result, cell, "base", first), rows_of(result, cell, "change", first)
    if not b or not c or len(b) != len(c):
        return None
    y = statistics.median(f(r) for r in b)
    return None if not y else statistics.median(f(r) for r in c) / y


def cell_summary(result: dict, cell: str) -> dict:
    out = {}
    for arm in ("base", "change"):
        rs = rows_of(result, cell, arm)
        out[arm] = {
            "runs": len(rs),
            "rtt_p99_ms": sorted(round(rtt_p99(r) / 1e6, 2) for r in rs),
            "rtt_p50_us": sorted(round(rtt_p50(r) / 1e3, 1) for r in rs),
            "rtt_p999_ms": sorted(
                round(r["loadgen"]["rtt"]["p999_ns"] / 1e6, 2) for r in rs
            ),
            "achieved_over_offered": sorted(round(achieved(r), 5) for r in rs),
            "replicas_cpu_us_per_order": sorted(round(replicas_us(r), 2) for r in rs),
            "replicas_cpu_cores": sorted(r["replicas_total"]["cpu"] for r in rs),
            "replicas_runq_cores": sorted(r["replicas_total"]["runq_wait"] for r in rs),
            "machine_busy_cores": sorted(r["machine_busy_cores"] for r in rs),
            "image_loop_max_ms": sorted(round(loop_max_us(r) / 1e3, 2) for r in rs),
            "serialize_max_ms": sorted(
                round(max(v or 0 for v in after(r, "snapshot_max_us")) / 1e3, 2)
                for r in rs
            ),
            "image_lag_max": sorted(
                max(v or 0 for v in after(r, "image_lag_max")) for r in rs
            ),
            "loop_step_max_ms": {k: step_max_ms(rs, k) for k in STEPS},
            "leader_images": sorted(leader_images(r) for r in rs),
            "images_taken_per_replica": [
                taken_or_installed(r, "snapshots_taken") for r in rs
            ],
            "images_installed_per_replica": [
                taken_or_installed(r, "snapshots_installed") for r in rs
            ],
            "append_gap_max_ms": sorted(
                round(max(v or 0 for v in after(r, "append_gap_max_us")) / 1e3, 1)
                for r in rs
            ),
            "append_delay_max_ms": sorted(
                round(max(v or 0 for v in after(r, "append_delay_max_us")) / 1e3, 1)
                for r in rs
            ),
            "vmhwm_mb_per_replica": [
                [round(x / 1024, 1) for x in r.get("replicas_vmhwm_kb", [])] for r in rs
            ],
            "sound_runs": sum(sound(r) for r in rs),
            "elections_during_run": [r.get("elections_during_run") for r in rs],
            "errors": sorted(r["loadgen"]["errors"] for r in rs),
            "status_frames": sorted(r["loadgen"].get("status_frames", 0) for r in rs),
        }
    return out


def score(result: dict) -> dict:
    firsts = ("base", "change")
    ratios = {
        f: {
            "rtt_p99_25": ratio(result, C25, rtt_p99, f),
            "rtt_p50_25": ratio(result, C25, rtt_p50, f),
            "replicas_cpu_25": ratio(result, C25, replicas_us, f),
            "rtt_p99_50": ratio(result, C50, rtt_p99, f),
        }
        for f in firsts
    }

    def each(key, test) -> bool:
        return all(ratios[f][key] is not None and test(ratios[f][key]) for f in firsts)

    ch = rows_of(result, C25, "change")
    every = rows_of(result, C25, "base") + ch
    held = {
        "S1_rtt_p99_at_most_0.2x": each("rtt_p99_25", lambda x: x <= 0.2),
        "S2_change_rtt_p99_under_25ms_every_run": len(ch) == PAIRS
        and all(rtt_p99(r) < CHANGE_P99_NS for r in ch),
        "S3_change_image_loop_max_at_most_15ms_every_run": len(ch) == PAIRS
        and all(loop_max_us(r) <= CHANGE_LOOP_US for r in ch),
        "S4_leader_took_at_least_5_images_every_change_run": len(ch) == PAIRS
        and all(leader_images(r) >= MIN_LEADER_IMAGES for r in ch),
        "S5_every_run_sound": len(every) == 2 * PAIRS and all(sound(r) for r in every),
        "S6_rtt_p50_at_most_1.10x": each("rtt_p50_25", lambda x: x <= 1.10),
        "S7_replicas_cpu_per_order_at_most_1.25x": each(
            "replicas_cpu_25", lambda x: x <= 1.25
        ),
    }
    busy = [r["machine_busy_cores"] for r in ch]
    return {
        "cells": {c: cell_summary(result, c) for c in (C25, C50)},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "change_25k_median_busy_cores": statistics.median(busy) if busy else None,
        "held": held,
        "held_count": sum(held.values()),
    }


def stagger_summary(result: dict) -> dict:
    """The stagger A/B (data): base --image-phase 0, change staggered images."""
    ratios = {
        f: {
            "rtt_p99_25": ratio(result, C25, rtt_p99, f),
            "rtt_p50_25": ratio(result, C25, rtt_p50, f),
            "replicas_cpu_25": ratio(result, C25, replicas_us, f),
        }
        for f in ("base", "change")
    }
    return {
        "cells": {C25: cell_summary(result, C25)},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
    }


def model_of(text: str) -> str:
    m = re.search(r"^MODEL: (.+)$", text, re.M)
    if not m:
        raise SystemExit("log has no MODEL line")
    return m.group(1).strip()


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
                "cpu_model": model_of(text),
                "result": result,
                "scored": score(result),
            }
            stagger = re.findall(
                r"==AB_JSON_BEGIN stagger\n(.*?)\n==AB_JSON_END", text, re.S
            )
            if len(stagger) > 1:
                raise SystemExit(f"{log}: {len(stagger)} stagger results, want 0 or 1")
            if stagger:
                x["stagger_result"] = json.loads(stagger[0])
                x["stagger"] = stagger_summary(x["stagger_result"])
            s = x["scored"]
            print(
                x["run"],
                x["cpu_model"],
                f"{s['held_count']} of {len(s['held'])}",
                s["held"],
            )
            runners.append(x)
        d = {"_doc": doc, "commit": commit, "runners": runners}
        out.write_text(json.dumps(d, indent=1) + "\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [
            x["run"]
            for x in d["runners"]
            if score(x["result"]) != x["scored"]
            or (
                "stagger_result" in x
                and stagger_summary(x["stagger_result"]) != x.get("stagger")
            )
        ]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
