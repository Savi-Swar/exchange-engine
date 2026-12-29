#!/usr/bin/env python3
"""Score: the sleep-paced gRPC client on the M4 under the frozen void-and-replace rule.

bench/predictions/2026-12-29-m4-grpc-submsec.md

  m4_grpc_submsec_score.py build RESULT.json INPUT.bin   record the input's hash, then add
                                                         `scored` (scripts/m4_grpc_submsec.py)
  m4_grpc_submsec_score.py check RESULT.json             recompute `scored`, exit 1 on any
                                                         difference

The run is the sleep-pacing prediction's design (cb1sleep primary, cb1conn the reference,
ABBA over 3 blocks, the same command, gate and quiet record) plus a replacement rule new
to this prediction (#3 and the sleep-pacing prediction had none):

  - a sound run that is not quiet (scripts/m4_grpc_quiet_score.py per_run) is void;
  - its cell (block, client, arm) gets one replacement after the 12 runs, in the order
    the voids happened; a void replacement queues another; at most REPLACE_MAX (3);
  - an unsound run is never replaced.

This scorer refuses a run set (exit, "not a scored set") where the first 12 runs are not
the predicted order, where a replacement exists for a quiet or unsound run, where more
than REPLACE_MAX exist, where a replacement is out of order or names another cell, where
a void run has no replacement while the bound allows one (a partial window), where a
row's recorded `void` or `replaces` disagrees with the rule, or where the rule's settings
are not the prediction's (replace_max 3, the harness, the gate in every row).

The scored set is each cell's last run: its one quiet run, or, when the bound ran out, a
void run (then claim 2 fails: not decided). Claims 1 to 6 are scripts/m4_grpc_sleep_score.py
score() on that set, unchanged (claim 1 also covers every void run: a void run is sound by
the rule). Void runs' figures, both clients, against the bound, are under `voided_runs`.
Standard library only.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "m4_grpc_sleep_score", Path(__file__).with_name("m4_grpc_sleep_score.py")
)
s = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(s)
q = s.q  # the quiet scorer, as the sleep scorer loaded it

PREDICTION = "bench/predictions/2026-12-29-m4-grpc-submsec.md"
REPLACE_MAX = 3
HARNESS = "scripts/m4_grpc_submsec.py"
MET_MAX_NS = q.MET_MAX_NS


def refuse(why: str) -> None:
    raise SystemExit(f"not a scored set: {why}")


def cell_of(r: dict) -> tuple:
    return (r.get("block"), r.get("client"), r.get("arm"))


def replay_rule(d: dict, offered: float) -> tuple[list[int], list[int], list[list[int]]]:
    """Check the rows against the rule. Returns (the scored rows' indexes in ORDER, the void
    rows' indexes, the [void, replacement] pairs)."""
    rows = d["rows"]
    n = len(q.ORDER)
    if len(rows) < n or [list(cell_of(r)) for r in rows[:n]] != q.ORDER:
        refuse("the first 12 runs are not the predicted order")
    if len(rows) - n > REPLACE_MAX:
        refuse(f"{len(rows) - n} replacements, more than {REPLACE_MAX}")
    runs = [q.per_run(r, offered, []) for r in rows]
    void = [x["sound"] and not x["quiet"] for x in runs]
    pending: list[tuple[tuple, int]] = []
    queued, pairs = 0, []
    for i, r in enumerate(rows):
        if r.get("seq") != i:
            refuse(f"row {i} records seq {r.get('seq')}")
        if r.get("void") is not void[i]:
            refuse(f"row {i} records void {r.get('void')}, the rule says {void[i]}")
        if i < n:
            if r.get("replaces") is not None:
                refuse(f"row {i}, one of the 12, records replaces {r.get('replaces')}")
        else:
            if not pending:
                refuse(f"row {i} replaces no void run (a quiet or unsound run, or a chosen cell)")
            want, of = pending.pop(0)
            if cell_of(r) != want or r.get("replaces") != of:
                refuse(
                    f"row {i} is {cell_of(r)} replacing {r.get('replaces')}; the next replacement "
                    f"in void order is {want} replacing {of}"
                )
            pairs.append([of, i])
        if void[i] and queued < REPLACE_MAX:
            pending.append((cell_of(r), i))
            queued += 1
    if pending:
        refuse(f"void runs {[i for _, i in pending]} have no replacement (a partial window)")
    if d.get("replacements") != pairs:
        refuse(f"replacements {d.get('replacements')} differ from the rows' {pairs}")
    last = {cell_of(r): i for i, r in enumerate(rows)}
    scored = [last[tuple(c)] for c in q.ORDER]
    return scored, [i for i, v in enumerate(void) if v], pairs


def rule_mismatch(d: dict) -> list[str]:
    bad = []
    if d.get("replace_max") != REPLACE_MAX:
        bad.append("replace_max")
    if d.get("harness") != HARNESS:
        bad.append("harness")
    for i, r in enumerate(d["rows"]):
        cd = r.get("cool_down") or {}
        gate = q.SETTINGS["gate"]
        if (cd.get("limit"), cd.get("cap_s")) != (gate["busy_cores"], gate["cap_s"]):
            bad.append(f"rows[{i}].cool_down")
    return bad


def figures(i: int, r: dict) -> dict:
    lg = r.get("loadgen") or {}
    resp = (lg.get("response_time") or {}).get("p99_ns")
    rtt = (lg.get("rtt") or {}).get("p99_ns")
    return {
        "seq": i,
        "block": r.get("block"),
        "client": r.get("client"),
        "arm": r.get("arm"),
        "response_p99_ns": resp,
        "response_p99_reading": None if resp is None else q.reading(resp),
        "rtt_p99_ns": rtt,
        "rtt_p99_reading": None if rtt is None else q.reading(rtt),
        "decision": r.get("decision"),
    }


def score(d: dict) -> dict:
    offered = float(d.get("rate") or q.SETTINGS["rate"])
    bad = rule_mismatch(d)
    if bad:
        refuse(f"the rule's settings are not the prediction's: {bad}")
    scored, voids, pairs = replay_rule(d, offered)
    reduced = {**d, "rows": [d["rows"][i] for i in scored]}
    out = s.score(reduced)
    out["prediction"] = PREDICTION
    out["claims_from"] = "scripts/m4_grpc_sleep_score.py score() on the scored set"
    out["scored_seq"] = scored
    vf = [figures(i, d["rows"][i]) for i in voids]
    out["replacement"] = {
        "rule": "new to this prediction; #3 and the sleep-pacing prediction had none",
        "max": REPLACE_MAX,
        "voided": len(voids),
        "replaced": len(pairs),
        "pairs": pairs,
        "bound_ran_out": len(voids) > len(pairs),
    }
    out["voided_runs"] = vf
    out["voided_over_bound"] = [
        [x["seq"], x["client"], x["arm"], m]
        for x in vf
        for m in ("response_p99", "rtt_p99")
        if x[f"{m}_reading"] not in (None, "under")
    ]
    return out


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[0] == "build" or len(argv) == 2 and argv[0] == "check":
        path = Path(argv[1])
        d = json.loads(path.read_text())
        if argv[0] == "build":
            d["input_detail"] = q.input_detail(Path(argv[2]))
        sc = score(d)
        if argv[0] == "build":
            d["scored"] = sc
            path.write_text(json.dumps(d, indent=2) + "\n")
        elif d.get("scored") != sc:
            print("scored differs from the recomputed block")
            return 1
        print(f"claims {sc['status']}")
        print(f"replacement {sc['replacement']}")
        print(f"voided runs {[(x['seq'], x['client'], x['arm']) for x in sc['voided_runs']]}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
