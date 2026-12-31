#!/usr/bin/env python3
"""Run facts for the scored ITCH head-to-head dispatches, aggregates only.

  itch_h2h_facts.py OUT.json --bx DIR [DIR ...]

DIR is the offload directory the scorer read (offload.log plus the job's OUT files), in
dispatch order. The record says which machine and builds a dispatch ran on, what its log's
closing lines were, how many passes and processes each block timed, how many timed passes
the scorer's disturbance rule counts as hit, what the parity gates compared, the sizes this
repo's handler started with and how often a pass grew them, and each process's median ns
per message in the order the processes ran: the facts the README states beside the scorer's
figures. The spread of this repo's process medians is read from it, and the scorer does not
print that. No per-order or per-stock data is read, and scripts/itch_h2h_score.py stays the
only source of a claim's figure.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "itch_h2h_score", Path(__file__).resolve().parent / "itch_h2h_score.py"
)
sc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sc)

DAY = sc.DAYS["bx"]
HOST = ("cpu_model", "kernel", "os", "nproc")
GROWTHS = ("order_pool_growths", "level_pool_growths", "ref_table_growths")


def only(found: set[str]) -> object:
    """The one value every process agrees on, or None."""
    return json.loads(found.pop()) if len(found) == 1 else None


def block(D: dict, arm: str) -> dict:
    """One block as it ran: counts, hit passes and process medians, per side."""
    n = len(sc.SMALL_ORDER) if arm == sc.SMALL else len(DAY["order"])
    out = {"processes": 0, "timed_passes": {}, "hit_passes": {}, "process_ns": {}}
    builds, configs, growths = set(), {}, {}
    for i in range(n):
        t = sc.time_file(D, arm, DAY, i)
        if t is None:
            continue
        side = sc.who(arm, DAY, i)
        ps = sc.timed_passes(t)
        out["processes"] += 1
        out["timed_passes"][side] = out["timed_passes"].get(side, 0) + len(ps)
        hit = sum(sc.is_hit(p) for p in ps)
        out["hit_passes"][side] = out["hit_passes"].get(side, 0) + hit
        out["process_ns"].setdefault(side, []).append(sc.proc_ns(t))
        builds.add(json.dumps(t.get("build", {}), sort_keys=True))
        if side != "base":  # this repo's handler: its sizes, and how often a pass grew them
            configs.setdefault(side, set()).add(json.dumps(t.get("config"), sort_keys=True))
            seen = growths.setdefault(side, set())
            seen.update(json.dumps({k: p.get(k) for k in GROWTHS}, sort_keys=True) for p in ps)
    out["build"] = only(builds)
    out["config"] = {s: only(v) for s, v in configs.items()}
    out["growths_per_pass"] = {s: only(v) for s, v in growths.items()}
    return out


def parity(D: dict, arm: str) -> dict:
    p = D["files"].get(f"parity-{arm}") or {}
    keep = ("checkpoints", "mismatched", "order_mismatches", "nonempty", "recycled")
    return {
        "parity": p.get("parity"),
        "rounds": [{k: rd.get(k) for k in keep} for rd in p.get("rounds", [])],
    }


def facts(d: Path) -> dict:
    D = sc.load(d)
    log = D["log"]
    job = D["files"].get("job") or {}

    def found(pattern: str) -> str | None:
        m = re.search(pattern, log, re.M)
        return m.group(1) if m else None

    def count(pattern: str) -> int | None:
        x = found(pattern)
        return None if x is None else int(x)

    run = re.search(r"offload-(\d+)-", d.name)
    arms = [a for a in str(job.get("timed_arms") or "").split(",") if a]
    machines = {
        json.dumps({k: t.get("host", {}).get(k) for k in HOST}, sort_keys=True)
        for name, t in D["files"].items()
        if name.startswith("time-") and t
    }
    machine = only(machines)
    # The job runs its blocks in the order of its timed arms, then the small-start block.
    order = [*arms, sc.SMALL]
    blocks = {a: block(D, a) for a in order}
    ours = [x for b in blocks.values() for x in b["process_ns"].get("ours", [])]
    return {
        "offload_run": run.group(1) if run else None,
        "commit": found(r"\Arepo \S+ commit ([0-9a-f]{40})$"),
        "result_line": found(r"^(RESULT itch_h2h_job .*)$"),
        "rc": count(r"^--- rc=(\d+)"),
        "seconds": count(r"^--- rc=\d+ seconds=(\d+)"),
        "reaped": count(r"^--- reaped (\d+)"),
        "alive_after_group_kill": count(r"^--- alive after the group kill: (\d+)"),
        "cpu_model": (machine or {}).get("cpu_model"),
        "machine": machine,
        "messages": job.get("messages"),
        "timed_passes_per_process": job.get("passes"),
        "warmup_passes_per_process": job.get("warmup"),
        "pinned_cpu": job.get("cpu"),
        "mem_available_kb_min": job.get("mem_available_kb_min"),
        "block_order": order,
        "blocks": blocks,
        "parity": {a: parity(D, a) for a in arms},
        "processes": sum(b["processes"] for b in blocks.values()),
        "timed_passes": sum(sum(b["timed_passes"].values()) for b in blocks.values()),
        "hit_passes": sum(sum(b["hit_passes"].values()) for b in blocks.values()),
        "ours_process_ns": {
            "processes": len(ours),
            "min": min(ours, default=None),
            "max": max(ours, default=None),
        },
    }


def main(argv: list[str]) -> int:
    if len(argv) < 4 or argv[2] != "--bx":
        print(__doc__)
        return 2
    doc = {"bx": [facts(Path(x)) for x in argv[3:]]}
    Path(argv[1]).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    print(json.dumps([[f["offload_run"], f["rc"], f["timed_passes"]] for f in doc["bx"]]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
