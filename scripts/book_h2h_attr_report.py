#!/usr/bin/env python3
"""The book head-to-head's attribution (bench/predictions/2026-12-30-book-h2h-attribution-plan.md).

  book_h2h_attr_report.py build OUT.json COMMIT FORWARD_DIR REVERSE_DIR
  book_h2h_attr_report.py check OUT.json FORWARD_DIR REVERSE_DIR

Each DIR is one offload job of scripts/book_h2h_attr_job.sh (--stage forward, --stage reverse):
offload.log plus one attr-<stage>-<pos>-<arm>.json per process. Diagnostic only: no figure
here is a claim. The method is the plan's, frozen before the first timed dispatch:

  t      a process's ns/op for a class: the median over its latency passes of the class's
         summed time less the two stamps' cost, over its op count (the scored run's per-class
         figure); "blended" is the median over its wall passes of ns over ops
  base   the mean of the job's two base processes (first and last)
  D_k    base - t(arm k)              G   base - t(liquibook)
  share  D_k / G                      residual    G - sum of D_k over A1..A5
                                      interaction D_Aall - sum of D_k over A1..A5
  floor  per class, the larger over both jobs of |t(base, first) - t(base, last)|
  resolved   |D_k| > floor in both jobs, with the same sign
  dominant   resolved, G > floor in both jobs, and share >= DOMINANT in both jobs

An arm is void in a job when its file is missing, its run failed, it is not the mask the
plan names, or its fills hash or book hash differ from the job's first base process (the
parity gate); a void arm has no D_k there, and a figure that needs it is None with a reason.
Judged unrounded; printed figures round toward explaining less (README, the plan).
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

ARMS = (  # forward order; the reverse job runs it backwards
    ("base", 0),
    ("A1", 1),
    ("A2", 2),
    ("A3", 4),
    ("A4", 8),
    ("A5", 16),
    ("A6", 32),
    ("A7", 64),
    ("A8", 128),
    ("Aall", 31),
    ("liquibook", 0),
    ("base", 0),
)
STAGES = ("forward", "reverse")
SUM_ARMS = ("A1", "A2", "A3", "A4", "A5")  # the additive components; Aall is their union
SIDE_ARMS = ("A6", "A7", "A8")  # explain where a component's cost comes from; not summed
CLASSES = ("add", "match", "cancel", "blended")
PRIMARY = ("add", "match")
DOMINANT = 0.5
PASSES = 5
LAT_PASSES = 3


def order(stage: str) -> list[tuple[str, int]]:
    return list(ARMS) if stage == "forward" else list(reversed(ARMS))


def load(d: Path, stage: str) -> dict:
    files = {}
    for i, (name, _) in enumerate(order(stage)):
        p = d / f"attr-{stage}-{i:02d}-{name}.json"
        try:
            files[i] = json.loads(p.read_text()) if p.exists() else None
        except ValueError:
            files[i] = None
    log = d / "offload.log"
    return {
        "dir": str(d),
        "stage": stage,
        "files": files,
        "log": log.read_text(errors="replace") if log.exists() else "",
    }


def proc_t(t: dict, c: str) -> float | None:
    if c == "blended":
        v = [w["ns"] / w["ops"] for w in t.get("wall", []) if w.get("ops") and w.get("ns")]
        return statistics.median(v) if v else None
    tpn = t.get("tsc", {}).get("ticks_per_ns")
    over = t.get("stamp_overhead_ticks")
    if not tpn or over is None:
        return None
    v = []
    for lp in t.get("latency", []):
        q = lp["classes"].get(c, {})
        if q.get("n") and q.get("sum_ns"):
            net = q["sum_ns"] - q["n"] * over / tpn
            if net > 0:
                v.append(net / q["n"])
    return statistics.median(v) if v else None


def arm_void(D: dict, i: int, commit: str) -> str | None:
    name, mask = order(D["stage"])[i]
    t = D["files"][i]
    if t is None:
        return "missing"
    if t.get("blind"):
        return "blind"
    if t.get("build", {}).get("ablate") != mask:
        return "not the plan's mask"
    if t.get("arm") != ("liquibook" if name == "liquibook" else "ours"):
        return "not the plan's arm"
    if t.get("stream", {}).get("name") != "bx":
        return "not the BX stream"
    if len(t.get("wall", [])) != PASSES or len(t.get("latency", [])) != LAT_PASSES:
        return "pass count"
    if commit and f"commit {commit}" not in D["log"]:
        return "not this commit"
    base = D["files"][0]  # the job's first process, a base in both orders (files go by run order)
    if i != 0:
        if base is None:
            return "no base to gate against"
        for k in ("fills", "book"):
            if t.get("hash", {}).get(k) != base.get("hash", {}).get(k):
                return f"parity gate: {k} hash differs from base"
    return None


def job(D: dict, commit: str) -> dict:
    """Per-job figures: t per arm, the A/A floor, D_k, G, shares, residual, interaction."""
    arms = order(D["stage"])
    voids, t = {}, {}
    for i, (name, _) in enumerate(arms):
        why = arm_void(D, i, commit)
        key = name if name != "base" else ("base_first" if i == 0 else "base_last")
        if why:
            voids[key] = why
            continue
        t[key] = {c: proc_t(D["files"][i], c) for c in CLASSES}
    models = {D["files"][i].get("host", {}).get("cpu_model") for i in D["files"] if D["files"][i]}
    want = f"RESULT book_h2h_attr_job stage={D['stage']} "
    finished = any(
        ln.startswith(want) and f" processes={len(arms)}" in ln for ln in D["log"].splitlines()
    )
    out = {
        "dir": D["dir"],
        "stage": D["stage"],
        "finished": finished,
        "void": voids,
        "cpu_models": sorted(m or "" for m in models),
        "t_ns": t,
    }
    per = {}
    for c in CLASSES:
        b1, b2 = t.get("base_first", {}).get(c), t.get("base_last", {}).get(c)
        r = {
            "floor": None,
            "base": None,
            "G": None,
            "D": {},
            "share": {},
            "residual": None,
            "interaction": None,
        }
        if b1 is not None and b2 is not None:
            r["floor"] = abs(b1 - b2)
            base = (b1 + b2) / 2
            r["base"] = base
            lb = t.get("liquibook", {}).get(c)
            r["G"] = base - lb if lb is not None else None
            for name in SUM_ARMS + SIDE_ARMS + ("Aall",):
                x = t.get(name, {}).get(c)
                if x is None:
                    continue
                r["D"][name] = base - x
                if r["G"]:
                    r["share"][name] = (base - x) / r["G"]
            if all(n in r["D"] for n in SUM_ARMS):
                s = sum(r["D"][n] for n in SUM_ARMS)
                if r["G"] is not None:
                    r["residual"] = r["G"] - s
                if "Aall" in r["D"]:
                    r["interaction"] = r["D"]["Aall"] - s
        per[c] = r
    out["classes"] = per
    return out


def combine(jobs: list[dict]) -> dict:
    """Across the two jobs: the floor, and per arm and class resolved and dominant."""
    out = {}
    for c in CLASSES:
        floors = [j["classes"][c]["floor"] for j in jobs]
        floor = max(floors) if all(f is not None for f in floors) and len(jobs) == 2 else None
        gs = [j["classes"][c]["G"] for j in jobs]
        g_resolved = floor is not None and all(g is not None and g > floor for g in gs)
        arms = {}
        for name in SUM_ARMS + SIDE_ARMS + ("Aall",):
            ds = [j["classes"][c]["D"].get(name) for j in jobs]
            ss = [j["classes"][c]["share"].get(name) for j in jobs]
            a = {"D": ds, "share": ss, "resolved": False, "dominant": False, "why": None}
            if floor is None:
                a["why"] = "no floor (a base arm is void)"
            elif any(d is None for d in ds):
                a["why"] = "void in a job"
            else:
                same = (ds[0] > 0 and ds[1] > 0) or (ds[0] < 0 and ds[1] < 0)
                a["resolved"] = same and all(abs(d) > floor for d in ds)
                if not a["resolved"]:
                    a["why"] = "inside the floor or the sign differs"
                a["dominant"] = (
                    a["resolved"]
                    and g_resolved
                    and all(s is not None and s >= DOMINANT for s in ss)
                )
            arms[name] = a
        out[c] = {
            "floor": floor,
            "G": gs,
            "G_resolved": g_resolved,
            "residual": [j["classes"][c]["residual"] for j in jobs],
            "interaction": [j["classes"][c]["interaction"] for j in jobs],
            "arms": arms,
        }
    return out


def job_failed(j: dict) -> str | None:
    """Addendum 1: a whole timed job failed (it did not run to its end, or a base or the
    liquibook process is void). Then nothing is attributed."""
    if not j.get("finished"):
        return f"{j['stage']} job did not run to its end"
    for key in ("base_first", "base_last", "liquibook"):
        if key in j["void"]:
            return f"{j['stage']} job: {key} void"
    return None


def report(commit: str, dirs: list[Path]) -> dict:
    if len(dirs) != 2:
        raise SystemExit("two directories: the forward job, then the reverse job")
    jobs = [job(load(d, s), commit) for d, s in zip(dirs, STAGES, strict=True)]
    models = sorted({m for j in jobs for m in j["cpu_models"]})
    combined = combine(jobs)
    failed = [w for w in (job_failed(j) for j in jobs) if w]
    if failed:
        for c in CLASSES:
            combined[c]["G_resolved"] = False
            for a in combined[c]["arms"].values():
                a["resolved"] = a["dominant"] = False
                a["why"] = "nothing attributed: " + "; ".join(failed)
    return {
        "commit": commit,
        "jobs": jobs,
        "cpu_models": models,
        "attributed": not failed,
        "not_attributed_why": failed,
        "combined": combined,
    }


def text(doc: dict) -> list[str]:
    lines = [f"cpu models: {', '.join(doc['cpu_models'])}"]
    if not doc["attributed"]:
        lines.append(f"NOTHING ATTRIBUTED: {'; '.join(doc['not_attributed_why'])}")
    for j in doc["jobs"]:
        if j["void"]:
            lines.append(f"{j['stage']}: void arms {j['void']}")
    for c in CLASSES:
        r = doc["combined"][c]
        res = [n for n, a in r["arms"].items() if a["resolved"]]
        dom = [n for n, a in r["arms"].items() if a["dominant"]]
        lines.append(f"{c}: floor {r['floor']}, G {r['G']}, resolved {res}, dominant {dom}")
    return lines


def main(argv: list[str]) -> int:
    if len(argv) == 6 and argv[1] == "build":
        doc = report(argv[3], [Path(argv[4]), Path(argv[5])])
        Path(argv[2]).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
        for line in text(doc):
            print(line)
        return 0
    if len(argv) == 5 and argv[1] == "check":
        doc = json.loads(Path(argv[2]).read_text())
        again = json.loads(
            json.dumps(report(doc["commit"], [Path(argv[3]), Path(argv[4])]), sort_keys=True)
        )
        if again != doc:
            print("check: DIFFERENT")
            return 1
        print("check: same")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
