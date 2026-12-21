#!/usr/bin/env python3
"""Scores the pod-kill run (bench/predictions/2026-12-21-podkill.md).

  podkill_score.py build OUT.json --run RUN --commit SHA CELLS_DIR
  podkill_score.py check OUT.json

CELLS_DIR holds what each runner's k8s/podkill_cell.sh wrote: cell-<n>/cell.json and
its blocks (k8s/podkill_phases.py results, one fresh kind cluster each). `build` keeps
every file whole under "raw" and adds per arm the recovery figures, per phase medians,
the first-kill figures and the claims. `check` recomputes everything from "raw" and
exits 1 if anything differs. A missing cell, block or kill makes its claims false.

A kill's recovery is `ready`: seconds from `kubectl delete pod` returning to a pod with a
new uid seen Ready (one kubectl get per poll, every 20 ms plus the call's round trip).
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-21-podkill.md"
BASE_COMMIT = "b92ba0a90ae0ef6b3e96d773b01e1a003d680180"
CELLS = 4
KILLS = 30
ORDERS = {0: "ABBA", 1: "BAAB", 2: "ABBA", 3: "BAAB"}
TARGET_S = 5.0  # the roadmap's: every pod kill under 5 s
FASTER_S = 0.10  # claims 2 and 3: the change's median at least this much lower, each order
FIRST_SLOWEST_MIN = 12  # claim 4: of the 16 blocks
PHASES = (
    "old_not_ready",
    "old_stopped",
    "gone",
    "new_seen",
    "scheduled",
    "running",
    "ready",
)
ARMS = {"A": "base", "B": "change"}


def q(v: list[float], p: float) -> float | None:
    """Nearest-rank quantile; None for no values."""
    if not v:
        return None
    s = sorted(v)
    return s[min(len(s) - 1, max(0, int(-(-p * len(s) // 1)) - 1))]


def blocks_of(raw: dict) -> list[dict]:
    """Every block as {cell, order, index, arm, kills}, in cell then run order; a block whose
    arm is not the one its cell's order puts there is dropped (and so counts as missing)."""
    out = []
    for c in sorted(raw, key=int):
        cell = raw[c]["cell"]
        order = cell.get("order", "")
        for i, name in enumerate(cell.get("blocks", [])):
            b = raw[c]["blocks"].get(name)
            arm = ARMS.get(order[i]) if i < len(order) else None
            if b is None or arm is None or b.get("label") != arm:
                continue
            out.append(
                {
                    "cell": int(c),
                    "order": order,
                    "index": i,
                    "arm": arm,
                    "kills": b["kills"],
                }
            )
    return out


def complete(blocks: list[dict], raw: dict, commit: str, warm_s: int = 0) -> bool:
    """Every cell there with its order, the pinned base, the scored commit as its change,
    the run's warm-up (0 here; scripts/podkill_warm_score.py passes its own), 4 blocks of
    KILLS kills each."""
    if sorted(int(c) for c in raw) != list(range(CELLS)):
        return False
    for c, d in raw.items():
        cell = d["cell"]
        if (
            cell.get("order") != ORDERS[int(c)]
            or cell.get("base_commit") != BASE_COMMIT
            or cell.get("change_commit") != commit
            or cell.get("warm_s", 0) != warm_s
        ):
            return False
    per = {}
    for b in blocks:
        if len(b["kills"]) != KILLS or any(k.get("ready") is None for k in b["kills"]):
            return False
        per[b["cell"]] = per.get(b["cell"], 0) + 1
    return per == {c: 4 for c in range(CELLS)}


def arm_figures(blocks: list[dict], arm: str) -> dict:
    ks = [k for b in blocks if b["arm"] == arm for k in b["kills"]]
    # a kill with no ready time leaves the figures (and makes the run incomplete)
    ready = [k["ready"] for k in ks if k.get("ready") is not None]
    first = [
        b["kills"][0]["ready"]
        for b in blocks
        if b["arm"] == arm and b["kills"] and b["kills"][0].get("ready") is not None
    ]
    rest = [
        k["ready"]
        for b in blocks
        if b["arm"] == arm
        for k in b["kills"][1:]
        if k.get("ready") is not None
    ]
    return {
        "kills": len(ready),
        "median_s": statistics.median(ready) if ready else None,
        "p90_s": q(ready, 0.9),
        "max_s": max(ready) if ready else None,
        "over_target": sum(1 for r in ready if r >= TARGET_S),
        "first_kill_s": first,
        "later_kills_max_s": max(rest) if rest else None,
        "phase_median_s": {
            p: statistics.median(v) if (v := [k[p] for k in ks if k.get(p) is not None]) else None
            for p in PHASES
        },
    }


def by_order(blocks: list[dict], order: str, arm: str, phase: str) -> float | None:
    v = [
        k[phase]
        for b in blocks
        if b["order"] == order and b["arm"] == arm
        for k in b["kills"]
        if k.get(phase) is not None
    ]
    return statistics.median(v) if v else None


def faster_each_order(blocks: list[dict], phase: str) -> dict:
    rows = {}
    for order in ("ABBA", "BAAB"):
        base, change = (
            by_order(blocks, order, "base", phase),
            by_order(blocks, order, "change", phase),
        )
        rows[order] = {
            "base_median_s": base,
            "change_median_s": change,
            "held": base is not None and change is not None and change <= base - FASTER_S,
        }
    return {"orders": rows, "held": all(r["held"] for r in rows.values())}


def score(raw: dict, run: str, commit: str) -> dict:
    blocks = blocks_of(raw)
    ok = complete(blocks, raw, commit)
    arms = {a: arm_figures(blocks, a) for a in ("base", "change")}
    first_slowest = [  # a tie with the block's slowest counts as the slowest
        b["kills"][0]["ready"] == max(k["ready"] for k in b["kills"])
        for b in blocks
        if b["kills"] and all(k.get("ready") is not None for k in b["kills"])
    ]
    c2 = faster_each_order(blocks, "ready")
    c3 = faster_each_order(blocks, "old_stopped")
    claims = {
        "1_change_every_kill_under_5s": {
            "held": ok and arms["change"]["over_target"] == 0,
            "max_s": arms["change"]["max_s"],
        },
        "2_change_recovers_sooner_each_order": {**c2, "held": ok and c2["held"]},
        "3_old_pod_stops_sooner_each_order": {**c3, "held": ok and c3["held"]},
        "4_first_kill_slowest_of_its_block": {
            "blocks": len(first_slowest),
            "first_slowest": sum(first_slowest),
            "held": ok and sum(first_slowest) >= FIRST_SLOWEST_MIN,
        },
        "5_base_every_kill_under_5s": {
            "held": ok and arms["base"]["over_target"] == 0,
            "max_s": arms["base"]["max_s"],
        },
    }
    return {
        "kind": "podkill-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "base_commit": BASE_COMMIT,
        "complete": ok,
        "definition": "kubectl delete pod (5 s grace) to a pod with a new uid seen Ready "
        "(k8s/podkill_phases.py, one kubectl get per poll every 20 ms)",
        "cpu_models": sorted({d["cell"].get("cpu_model") or "?" for d in raw.values()}),
        "arms": arms,
        "claims": claims,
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
        doc = score(raw, opts.get("run", ""), opts.get("commit", ""))
        doc["raw"] = raw
        out.write_text(json.dumps(doc, indent=1) + "\n")
        for name, cl in doc["claims"].items():
            print(f"{name}: {'held' if cl['held'] else 'MISSED'}")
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
