#!/usr/bin/env python3
"""Scores the warm-node pod-kill run (bench/predictions/2026-12-21-podkill-warm.md).

  podkill_warm_score.py build OUT.json --run RUN --commit SHA CELLS_DIR
  podkill_warm_score.py check OUT.json

The run is podkill.yml with warm_s=30: the cold run's design (4 runners, ABBA/BAAB, 16
fresh kind clusters of 30 kills, base = main before PR 145, change = the dispatched
commit), except that each block waits WARM_S after its rollout before the first kill.
The figures, `raw` and `check` are scripts/podkill_score.py's; completeness also needs
every cell's warm_s to be WARM_S, and the claims are this prediction's.
"""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "podkill_score", Path(__file__).resolve().parent / "podkill_score.py"
)
ps = importlib.util.module_from_spec(_spec)
sys.modules.setdefault("podkill_score", ps)
_spec.loader.exec_module(ps)

PREDICTION = "bench/predictions/2026-12-21-podkill-warm.md"
WARM_S = 30
COLD_RUN = (
    "50772755866"  # the cold run this one follows (bench/results/podkill-score-50772755866.json)
)
FIRST_UNDER_S = 3.5  # claim 2: every warm first kill of the change under this
FIRST_GAP_S = 0.5  # claim 4: the 16 first kills' median at most this far above the later kills'


def waits(raw: dict) -> list[float | None]:
    """Each block's wait, in cell then run order: kill 0's delete_unix_s minus the block's
    rollout_done_unix_s (both wall-clock, from the same runner). None if either is missing."""
    out = []
    for c in sorted(raw, key=int):
        for name in raw[c]["cell"].get("blocks", []):
            b = raw[c]["blocks"].get(name) or {}
            rolled = b.get("rollout_done_unix_s")
            kills = b.get("kills") or [{}]
            deleted = kills[0].get("delete_unix_s")
            out.append(None if rolled is None or deleted is None else round(deleted - rolled, 3))
    return out


def score(raw: dict, run: str, commit: str) -> dict:
    blocks = ps.blocks_of(raw)
    waited = waits(raw)
    # complete as the cold run, warm_s = WARM_S in every cell, and every block's first
    # kill shown WARM_S or more after its rollout (addendum 2026-12-21 to the prediction)
    ok = (
        ps.complete(blocks, raw, commit, WARM_S)
        and len(waited) == ps.CELLS * 4
        and all(w is not None and w >= WARM_S for w in waited)
    )
    arms = {a: ps.arm_figures(blocks, a) for a in ("base", "change")}
    every = [
        b for b in blocks if b["kills"] and all(k.get("ready") is not None for k in b["kills"])
    ]
    first_all = [b["kills"][0]["ready"] for b in every]
    later_all = [k["ready"] for b in every for k in b["kills"][1:]]
    first_med = statistics.median(first_all) if first_all else None
    later_med = statistics.median(later_all) if later_all else None
    # first minus later median, to the ms the times are recorded in
    gap = None if first_med is None or later_med is None else round(first_med - later_med, 3)
    first_slowest = [  # reported, not claimed; a tie with the block's slowest counts
        b["kills"][0]["ready"] == max(k["ready"] for k in b["kills"]) for b in every
    ]
    c3 = ps.faster_each_order(blocks, "ready")
    first = arms["change"]["first_kill_s"]
    claims = {
        "1_change_every_kill_under_5s_after_warmup": {
            "held": ok and arms["change"]["over_target"] == 0,
            "max_s": arms["change"]["max_s"],
        },
        "2_change_every_first_kill_under_3_5s": {
            "held": ok and len(first) == 8 and max(first) < FIRST_UNDER_S,
            "first_kill_s": first,
        },
        "3_change_recovers_sooner_each_order": {**c3, "held": ok and c3["held"]},
        "4_first_kills_within_0_5s_of_later_kills": {
            "first_kills": len(first_all),
            "first_median_s": first_med,
            "later_kills": len(later_all),
            "later_median_s": later_med,
            "gap_s": gap,
            "first_slowest": sum(first_slowest),
            "held": ok and gap is not None and gap <= FIRST_GAP_S,
        },
        "5_base_every_kill_under_5s_after_warmup": {
            "held": ok and arms["base"]["over_target"] == 0,
            "max_s": arms["base"]["max_s"],
        },
    }
    return {
        "kind": "podkill-warm-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "base_commit": ps.BASE_COMMIT,
        "warm_s": WARM_S,
        "first_kill_after_rollout_s": waited,
        "cold_run": COLD_RUN,
        "complete": ok,
        "definition": "kubectl delete pod (5 s grace) to a pod with a new uid seen Ready "
        "(k8s/podkill_phases.py, one kubectl get per poll every 20 ms); each block's first "
        f"kill {WARM_S} s after its rollout",
        "cpu_models": sorted({d["cell"].get("cpu_model") or "?" for d in raw.values()}),
        "arms": arms,
        "claims": claims,
    }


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
            raw.update(ps.load(d))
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
