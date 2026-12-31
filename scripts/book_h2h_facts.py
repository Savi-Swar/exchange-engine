#!/usr/bin/env python3
"""Run facts for a scored book head-to-head dispatch, aggregates only.

  book_h2h_facts.py DIR OUT.json
  book_h2h_facts.py rematch OUT.json --bx DIR... --nq DIR...

DIR is the offload directory the scorer read (offload.log plus the job's OUT files). The
record says which machine and build the dispatch ran on, how many passes each stream
timed, the timed operations per pass by class, the switch-rate hits per arm and the
smallest whole-pass window: the facts the README states beside the scorer's figures. The
rematch form writes one record per dispatch, BX directories over the four BX streams and
Nasdaq directories over the one stream nq. It reads no per-order or per-stock data, and
the scorer (scripts/book_h2h_score.py) stays the only source of a claim's figure.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "book_h2h_score", Path(__file__).resolve().parent / "book_h2h_score.py"
)
sc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sc)


def facts(d: Path, streams: tuple[str, ...] = sc.STREAMS) -> dict:
    D = sc.load(d)
    log = D["log"]
    first = log.splitlines()[0] if log else ""
    rc = re.search(r"^--- rc=(\d+) seconds=(\d+)", log, re.M)
    result = re.search(r"^(RESULT book_h2h_job .*)$", log, re.M)
    commit = re.search(r"\bcommit ([0-9a-f]{40})\b", first)
    run = re.search(r"offload-(\d+)-", d.name)
    out: dict = {
        "offload_run": run.group(1) if run else None,
        "commit": commit.group(1) if commit else None,
        "rc": int(rc.group(1)) if rc else None,
        "seconds": int(rc.group(2)) if rc else None,
        "result_line": result.group(1) if result else None,
        "streams": {},
    }
    machines, builds, windows = set(), set(), []
    for s in streams:
        st = {
            "processes": 0,
            "wall_passes": 0,
            "latency_passes": 0,
            "ops_per_pass": set(),
        }
        hits = {a: 0 for a in sc.ARMS}
        win, res, counts = [], [], set()
        for i, arm in enumerate(sc.ORDER):
            t = sc.time_file(D, s, i)
            if t is None:
                continue
            st["processes"] += 1
            h = t.get("host", {})
            machines.add(
                json.dumps(
                    {k: h.get(k) for k in ("cpu_model", "kernel", "os", "nproc", "clocksource")},
                    sort_keys=True,
                )
            )
            builds.add(json.dumps(t.get("build", {}), sort_keys=True))
            res.append(t.get("tsc", {}).get("residual"))
            counts.add(json.dumps(t.get("classes"), sort_keys=True))
            for w in t.get("wall", []):
                st["wall_passes"] += 1
                st["ops_per_pass"].add(w.get("ops"))
                if w.get("window_ns"):
                    win.append(w["window_ns"])
                    rate = w.get("rusage", {}).get("nivcsw", 0) * 1e9 / w["window_ns"]
                    if rate > sc.NIVCSW_RATE_CAP:
                        hits[arm] += 1
            for p in t.get("latency", []):
                st["latency_passes"] += 1
                st["ops_per_pass"].add(p.get("ops"))
        st["ops_per_pass"] = sorted(x for x in st["ops_per_pass"] if x is not None)
        # timed ops per pass by class, from the harness's untimed hash pass; recorded only
        # when every process of the stream reports the same counts
        st["class_counts"] = json.loads(counts.pop()) if len(counts) == 1 else None
        st["nivcsw_hit_passes"] = hits
        st["window_ns_min"] = min(win) if win else None
        st["tsc_residual_max"] = max((r for r in res if r is not None), default=None)
        windows += win
        out["streams"][s] = st
    out["machine"] = json.loads(machines.pop()) if len(machines) == 1 else None
    out["build"] = json.loads(builds.pop()) if len(builds) == 1 else None
    out["window_ns_passes"] = len(windows)
    out["window_ns_min"] = min(windows) if windows else None
    out["window_ns_zero_or_missing"] = sum(out["streams"][s]["wall_passes"] for s in streams) - len(
        windows
    )
    return out


def rematch(bx: list[Path], nq: list[Path]) -> dict:
    return {"bx": [facts(d) for d in bx], "nq": [facts(d, ("nq",)) for d in nq]}


def main(argv: list[str]) -> int:
    if len(argv) > 3 and argv[1] == "rematch":
        out, rest = Path(argv[2]), argv[3:]
        if "--bx" not in rest or "--nq" not in rest or rest.index("--bx") > rest.index("--nq"):
            print(__doc__)
            return 2
        i = rest.index("--nq")
        doc = rematch([Path(x) for x in rest[1:i]], [Path(x) for x in rest[i + 1 :]])
        out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
        print(json.dumps({k: [f["offload_run"] for f in v] for k, v in doc.items()}))
        return 0
    if len(argv) != 3:
        print(__doc__)
        return 2
    doc = facts(Path(argv[1]))
    Path(argv[2]).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    print(json.dumps({k: doc[k] for k in ("offload_run", "rc", "window_ns_passes")}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
