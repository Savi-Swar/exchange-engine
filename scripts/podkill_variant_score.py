#!/usr/bin/env python3
"""Scores the pod-kill variant run (bench/predictions/2026-12-25-podkill-deployments.md).

  podkill_variant_score.py build OUT.json --run RUN --commit SHA CELLS_DIR
  podkill_variant_score.py check OUT.json

CELLS_DIR holds what each runner's k8s/podkill_variant_cell.sh wrote: cell-<n>/cell.json
and its blocks (k8s/podkill_phases.py --selector results, one fresh kind cluster each).
`build` keeps every file whole under "raw" and adds per arm the recovery figures, the
first-kill figures, the claims and the README branch they select. `check` recomputes
everything from "raw" and exits 1 if anything differs.

A kill's recovery is `ready`: seconds from `kubectl delete pod` returning to a pod with a
new uid seen Ready (one `kubectl get pods -l` per poll, every 20 ms plus the call's round
trip). A first kill is kill 0 of a block: the first kill on a node that just came up.

An incomplete run (a missing cell, block or kill, a block whose arm or selector is not
the one its cell's order puts there, a cell not on the scored commit) makes every claim
false. Claims 4 and 6 also need every kill's containerd times (all four, in every arm:
the prediction's rule, read literally), and claim 7 each dep500 block's node facts; a kill
or block without them makes those claims false. Node facts from a failed read (a kubectl
call that did not return 0, no allocatable CPU, or no pod requests) count as missing.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-25-podkill-deployments.md"
CELLS = 8
KILLS = 8
ORDERS = {c: ("ABCBCACAB" if c % 2 == 0 else "ACBCBABAC") for c in range(CELLS)}
ARMS = {"A": "base", "B": "sts500", "C": "dep500"}
SELECTORS = {
    "base": "statefulset.kubernetes.io/pod-name=exchange-1",
    "sts500": "statefulset.kubernetes.io/pod-name=exchange-1",
    "dep500": "app=exchange,shard=1",
}
TARGET_S = 5.0  # the roadmap's: every pod kill under 5 s (claims 1 and 8)
PAIR_MARGIN_S = 0.8  # claim 2: dep500's first-kill median this much below base's, each order
FIRST_GAP_S = 0.5  # claim 3: dep500's first-kill median at most this above its later kills'
SANDBOX_S = 1.0  # claim 4: dep500's replacement sandbox started within this of the delete
STS500_BAND_S = 0.5  # claim 5: sts500's first-kill median within this of base's, either way
OVERLAP_S = 5.0  # claim 6: the old process outlives the replacement's Ready by less than this
CONTAINERD_TIMES = ("old_stop_call_s", "old_exit_s", "old_stop_returned_s", "new_sandbox_s")
NODE_READS = ("node", "pods", "events")
# Claims 5 and 8 are secondary in this attempt (the prediction's 2026-12-25 addendum): the file
# was first committed after the unscored smoke, which showed both claims' events. They are
# scored and reported, never counted among the claims held; claim 8 only switches the README
# wording between branches A and B. No attribution sentence (claim 2 with claim 5) is made.
PRIMARY = (
    "1_dep500_every_kill_under_5s",
    "2_dep500_first_kills_beat_base_each_order_and_runner",
    "3_dep500_first_kill_near_its_later_kills",
    "4_mechanism_replacement_starts_without_waiting",
    "6_dep500_overlap_under_5s",
    "7_dep500_replacement_never_unschedulable",
)
SECONDARY = ("5_sts500_first_kills_within_band_of_base", "8_base_reproduces_the_cold_miss")
ATTRIBUTION = (
    "not made in this attempt: claim 5 is secondary, so the first-kill figures of all three "
    "arms and the sts500-minus-base difference are description only; putting the gain on the "
    "controller kind would need its own prediction"
)
PHASES = (
    "old_not_ready",
    "old_stopped",
    "gone",
    "new_seen",
    "scheduled",
    "running",
    "ready",
)


def med(v: list[float]) -> float | None:
    return statistics.median(v) if v else None


def q(v: list[float], p: float) -> float | None:
    """Nearest-rank quantile; None for no values."""
    if not v:
        return None
    s = sorted(v)
    return s[min(len(s) - 1, max(0, int(-(-p * len(s) // 1)) - 1))]


def ms(x: float) -> float:
    """Rounded to the millisecond, the kills' own resolution, before a band compare the
    prediction says is rounded (claims 3 and 5)."""
    return round(x, 3)


def us(x: float) -> int:
    """Whole microseconds: an exact compare for values the harness writes to the
    millisecond (and their medians), with no rounding of the difference (claim 2)."""
    return round(x * 1_000_000)


def has_times(k: dict) -> bool:
    c = k.get("containerd") or {}
    return all(c.get(t) is not None for t in CONTAINERD_TIMES)


def kills_without_times(blocks: list[dict]) -> int:
    """Kills in any arm missing any of their containerd times: one makes claims 4 and 6
    false (the prediction's rule)."""
    return sum(1 for b in blocks for k in b["block"].get("kills", []) if not has_times(k))


def node_ok(node: dict | None) -> bool:
    """Node facts that were read: every kubectl call returned 0, the node has allocatable
    CPU and at least one pod request."""
    if not node:
        return False
    rcs = node.get("read_rcs") or {}
    return (
        all(rcs.get(r) == 0 for r in NODE_READS)
        and bool(node.get("allocatable_cpu"))
        and bool(node.get("pod_cpu_requests"))
    )


def blocks_of(raw: dict) -> list[dict]:
    """Every block as {cell, order, index, arm, block}, in cell then run order; a block whose
    arm or selector is not the one its cell's order puts there is dropped (so it counts as
    missing)."""
    out = []
    for c in sorted(raw, key=int):
        cell = raw[c]["cell"]
        order = cell.get("order", "")
        for i, name in enumerate(cell.get("blocks", [])):
            b = raw[c]["blocks"].get(name)
            arm = ARMS.get(order[i]) if i < len(order) else None
            if b is None or arm is None or b.get("label") != arm:
                continue
            if b.get("selector") != SELECTORS[arm]:
                continue
            out.append({"cell": int(c), "order": order, "index": i, "arm": arm, "block": b})
    return out


def complete(blocks: list[dict], raw: dict, commit: str) -> bool:
    """Every cell there with its order and the scored commit, 9 blocks of KILLS kills each,
    each kill with a ready time and a delete time."""
    if sorted(int(c) for c in raw) != list(range(CELLS)):
        return False
    for c, d in raw.items():
        cell = d["cell"]
        if cell.get("order") != ORDERS[int(c)] or cell.get("commit") != commit:
            return False
    per: dict[int, int] = {}
    for b in blocks:
        ks = b["block"].get("kills", [])
        if len(ks) != KILLS or any(
            k.get("ready") is None or k.get("delete_unix_s") is None for k in ks
        ):
            return False
        per[b["cell"]] = per.get(b["cell"], 0) + 1
    return per == {c: len(ORDERS[c]) for c in range(CELLS)}


def kills_of(blocks: list[dict], arm: str, which: str = "all") -> list[dict]:
    out = []
    for b in blocks:
        if b["arm"] != arm:
            continue
        ks = b["block"].get("kills", [])
        out += ks[:1] if which == "first" else ks[1:] if which == "later" else ks
    return out


def ready_of(ks: list[dict]) -> list[float]:
    return [k["ready"] for k in ks if k.get("ready") is not None]


def containerd_lag(ks: list[dict]) -> list[float]:
    """StopContainer's return after the old process's exit event (s): containerd's part of
    the stop (description only)."""
    out = []
    for k in ks:
        c = k.get("containerd") or {}
        if c.get("old_stop_returned_s") is not None and c.get("old_exit_s") is not None:
            out.append(ms(c["old_stop_returned_s"] - c["old_exit_s"]))
    return out


def arm_figures(blocks: list[dict], arm: str) -> dict:
    ks = kills_of(blocks, arm)
    ready = ready_of(ks)
    first = ready_of(kills_of(blocks, arm, "first"))
    later = ready_of(kills_of(blocks, arm, "later"))
    waits = [
        ms(b["block"]["kills"][0]["delete_unix_s"] - b["block"]["rollout_done_unix_s"])
        for b in blocks
        if b["arm"] == arm
        and b["block"].get("kills")
        and b["block"].get("rollout_done_unix_s") is not None
        and b["block"]["kills"][0].get("delete_unix_s") is not None
    ]
    requests = sorted(
        {
            ms(sum(b["block"]["node"]["pod_cpu_requests"].values()))
            for b in blocks
            if b["arm"] == arm and b["block"].get("node")
        }
    )
    return {
        "kills": len(ready),
        "median_s": med(ready),
        "p90_s": q(ready, 0.9),
        "max_s": max(ready) if ready else None,
        "over_target": sum(1 for r in ready if r >= TARGET_S),
        "first_kill_s": first,
        "first_kill_median_s": med(first),
        "first_kill_max_s": max(first) if first else None,
        "later_kill_median_s": med(later),
        "later_kill_max_s": max(later) if later else None,
        "phase_median_s": {p: med([k[p] for k in ks if k.get(p) is not None]) for p in PHASES},
        "first_kill_after_rollout_s": [min(waits), max(waits)] if waits else None,
        "containerd_stop_after_exit_s": {
            "first": med(containerd_lag(kills_of(blocks, arm, "first"))),
            "first_max": max(containerd_lag(kills_of(blocks, arm, "first")), default=None),
            "later": med(containerd_lag(kills_of(blocks, arm, "later"))),
        },
        "node_cpu_requests_total": requests,
    }


def first_medians(blocks: list[dict], arm: str, key: str, value) -> float | None:
    return med(
        ready_of(
            [
                b["block"]["kills"][0]
                for b in blocks
                if b["arm"] == arm and b[key] == value and b["block"].get("kills")
            ]
        )
    )


def claim2(blocks: list[dict]) -> dict:
    orders = {}
    for o in sorted(set(ORDERS.values())):
        d, base = (
            first_medians(blocks, "dep500", "order", o),
            first_medians(blocks, "base", "order", o),
        )
        orders[o] = {
            "dep500_first_median_s": d,
            "base_first_median_s": base,
            "held": d is not None and base is not None and us(base) - us(d) >= us(PAIR_MARGIN_S),
        }
    cells = {}
    for c in range(CELLS):
        d, base = (
            first_medians(blocks, "dep500", "cell", c),
            first_medians(blocks, "base", "cell", c),
        )
        cells[str(c)] = {
            "dep500_first_median_s": d,
            "base_first_median_s": base,
            "held": d is not None and base is not None and d < base,
        }
    return {
        "orders": orders,
        "cells": cells,
        "held": all(r["held"] for r in orders.values()) and all(r["held"] for r in cells.values()),
    }


def claim4(blocks: list[dict]) -> dict:
    dep, sts_ok, missing = [], True, kills_without_times(blocks)
    for b in blocks:
        for k in b["block"].get("kills", []):
            c = k.get("containerd") or {}
            sb = c.get("new_sandbox_s")
            if b["arm"] == "dep500":
                if sb is not None:
                    dep.append(sb)
            else:
                ret = c.get("old_stop_returned_s")
                if sb is not None and ret is not None and sb < ret:
                    sts_ok = False
    return {
        "dep500_sandbox_max_s": max(dep) if dep else None,
        "dep500_sandbox_median_s": med(dep),
        "sts_arms_sandbox_after_old_stop": sts_ok,
        "kills_without_times": missing,
        "held": missing == 0 and bool(dep) and max(dep) <= SANDBOX_S and sts_ok,
    }


def overlaps(k: dict) -> tuple[float | None, float | None]:
    """(poll, journal) seconds the old pod outlived the replacement's Ready. The poll measure
    uses old_stopped, or `gone` if the stop fell between two polls (gone is later)."""
    r = k.get("ready")
    stop = k.get("old_stopped") if k.get("old_stopped") is not None else k.get("gone")
    ex = (k.get("containerd") or {}).get("old_exit_s")
    poll = ms(stop - r) if stop is not None and r is not None else None
    jour = ms(ex - r) if ex is not None and r is not None else None
    return poll, jour


def claim6(blocks: list[dict]) -> dict:
    ks = kills_of(blocks, "dep500")
    pairs = [overlaps(k) for k in ks]
    polls = [p for p, _ in pairs if p is not None]
    jours = [j for _, j in pairs if j is not None]
    missing = kills_without_times(blocks)
    complete_ = bool(ks) and len(polls) == len(ks) and len(jours) == len(ks) and missing == 0
    return {
        "poll_max_s": max(polls) if polls else None,
        "journal_max_s": max(jours) if jours else None,
        "kills_old_outlived_ready_journal": sum(1 for j in jours if j > 0),
        "kills_without_times": missing,
        "held": complete_ and max(polls) < OVERLAP_S and max(jours) < OVERLAP_S,
    }


def claim7(blocks: list[dict]) -> dict:
    """No poll sees a dep500 replacement Unschedulable, and no FailedScheduling event names
    a replacement's uid. Events for other pods (the cluster's own start) are not counted."""
    seen, events, missing = 0, 0, 0
    other = 0
    for b in blocks:
        if b["arm"] != "dep500":
            continue
        ks = b["block"].get("kills", [])
        seen += sum(1 for k in ks if k.get("unschedulable_first_s") is not None)
        node = b["block"].get("node")
        if not node_ok(node):
            missing += 1
            continue
        uids = {k.get("new_uid") for k in ks if k.get("new_uid")}
        for e in node.get("failed_scheduling", []):
            if e.get("uid") in uids:
                events += 1
            else:
                other += 1
    return {
        "polls_unschedulable": seen,
        "replacement_events": events,
        "other_failed_scheduling_events": other,
        "blocks_without_node_facts": missing,
        "held": seen == 0 and events == 0 and missing == 0,
    }


def score(raw: dict, run: str, commit: str) -> dict:
    blocks = blocks_of(raw)
    ok = complete(blocks, raw, commit)
    arms = {a: arm_figures(blocks, a) for a in ("base", "sts500", "dep500")}
    d, b, s = arms["dep500"], arms["base"], arms["sts500"]
    gap = (
        ms(d["first_kill_median_s"] - d["later_kill_median_s"])
        if d["first_kill_median_s"] is not None and d["later_kill_median_s"] is not None
        else None
    )
    diff5 = (
        ms(s["first_kill_median_s"] - b["first_kill_median_s"])
        if s["first_kill_median_s"] is not None and b["first_kill_median_s"] is not None
        else None
    )
    c2, c4, c6, c7 = claim2(blocks), claim4(blocks), claim6(blocks), claim7(blocks)
    claims = {
        "1_dep500_every_kill_under_5s": {
            "held": ok and d["kills"] > 0 and d["over_target"] == 0,
            "kills": d["kills"],
            "max_s": d["max_s"],
            "first_kill_max_s": d["first_kill_max_s"],
        },
        "2_dep500_first_kills_beat_base_each_order_and_runner": {**c2, "held": ok and c2["held"]},
        "3_dep500_first_kill_near_its_later_kills": {
            "gap_s": gap,
            "held": ok and gap is not None and gap <= FIRST_GAP_S,
        },
        "4_mechanism_replacement_starts_without_waiting": {**c4, "held": ok and c4["held"]},
        "5_sts500_first_kills_within_band_of_base": {
            "difference_s": diff5,
            "held": ok and diff5 is not None and abs(diff5) <= STS500_BAND_S,
        },
        "6_dep500_overlap_under_5s": {**c6, "held": ok and c6["held"]},
        "7_dep500_replacement_never_unschedulable": {**c7, "held": ok and c7["held"]},
        "8_base_reproduces_the_cold_miss": {
            "held": ok and b["over_target"] > 0,
            "over_target": b["over_target"],
            "max_s": b["max_s"],
        },
    }
    c1, c8 = (
        claims["1_dep500_every_kill_under_5s"]["held"],
        claims["8_base_reproduces_the_cold_miss"]["held"],
    )
    branch = "incomplete" if not ok else ("A" if c1 and c8 else "B" if c1 else "C")
    return {
        "kind": "podkill-variant-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "complete": ok,
        "definition": "kubectl delete pod (5 s grace) to a pod with a new uid seen Ready "
        "(k8s/podkill_phases.py --selector, one kubectl get pods -l per poll every 20 ms)",
        "cpu_models": {c: raw[c]["cell"].get("cpu_model") for c in sorted(raw, key=int)},
        "arms": arms,
        "claims": claims,
        "primary": list(PRIMARY),
        "secondary": list(SECONDARY),
        "primary_held": sum(1 for k in PRIMARY if claims[k]["held"]),
        "attribution": ATTRIBUTION,
        "readme_branch": branch,
    }


def load(cells_dir: Path) -> dict:
    raw = {}
    for cj in sorted(cells_dir.rglob("cell.json")):
        cell = json.loads(cj.read_text())
        blocks = {}
        for name in cell.get("blocks", []):
            f = cj.parent / name
            if f.exists():
                blocks[name] = json.loads(f.read_text())
        raw[str(cell["cell"])] = {"cell": cell, "blocks": blocks}
    return raw


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "build":
        out, rest = Path(argv[1]), argv[2:]
        opts, dirs = {}, []
        i = 0
        while i < len(rest):
            if rest[i] in ("--run", "--commit"):
                opts[rest[i][2:]] = rest[i + 1]
                i += 2
            else:
                dirs.append(Path(rest[i]))
                i += 1
        raw = {}
        for d in dirs:
            raw.update(load(d))
        if not opts.get("commit"):
            print("build needs --commit SHA (the dispatched commit)", file=sys.stderr)
            return 2
        doc = score(raw, opts.get("run", ""), opts["commit"])
        doc["raw"] = raw
        out.write_text(json.dumps(doc, indent=1) + "\n")
        for name, cl in doc["claims"].items():
            tag = " (secondary)" if name in SECONDARY else ""
            print(f"{name}: {'held' if cl['held'] else 'MISSED'}{tag}")
        print(f"primary claims held: {doc['primary_held']} of {len(PRIMARY)}")
        print(f"README branch: {doc['readme_branch']}")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        again = score(doc["raw"], doc["run"], doc["commit"])
        bad = [k for k in again if again[k] != doc.get(k)]
        if bad:
            print(f"differs: {bad}")
            return 1
        print("ok")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
