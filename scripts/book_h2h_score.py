#!/usr/bin/env python3
"""Score the book head-to-head (bench/predictions/2026-12-30-book-h2h.md).

  book_h2h_score.py build OUT.json COMMIT DIR [DIR [DIR]]   each scored dispatch's offload
                                                            directory (offload.log plus the
                                                            job's OUT files), dispatch order
  book_h2h_score.py check OUT.json DIR [DIR [DIR]]          recompute from the same DIRs

One dispatch is scored: the first that is not void. A void dispatch counts against the
3 allowed; offload exit 75 (not dispatched) is not a dispatch. A directory after the scored
one is void ("after the scored dispatch"): the stopping rule allows no further dispatch.
Every figure is a ratio of two arms measured in the same job, on the same runner, in
alternating processes.

Printed figures round against this repo (Control's rule, 2026-12-30): a ratio ours/theirs
rounds down, our latency and allocation counts round up, their throughput rounds up and
their latency rounds down. Claims are judged on the unrounded values.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

# ---------------------------------------------------------------- pre-registered constants

MAX_ATTEMPTS = 3
LB_COMMIT = "c2bc8e6541e49c598a66f4b24fb740e8193816b8"
LB_MANIFEST = REPO / "bench" / "h2h" / "liquibook-c2bc8e6.sha256"
STREAMS = ("bx", "flow", "phases", "ptlike")
ARMS = ("ours", "liquibook")
ORDER = (
    "ours",
    "liquibook",
    "liquibook",
    "ours",
    "ours",
    "liquibook",
    "liquibook",
    "ours",
)
# Order groups: pairs (ours process, liquibook process) by which ran first in the pair.
GROUPS = {"ours_first": ((0, 1), (4, 5)), "liquibook_first": ((3, 2), (7, 6))}
PASSES = 5  # wall-clock passes per process
LAT_PASSES = 3  # per-op latency passes per process
CLASSES = ("add", "match", "cancel", "replace", "reject")
PHASE_SEGMENTS = {
    "add": 0,
    "cancel": 1,
    "match": 3,
}  # make_phases(): seed (2) is untimed
TSC_RESIDUAL_MAX = 0.002
# A wall pass is "hit" when it was preempted more than NIVCSW_RATE_CAP times per second of
# its own wall time (a rate: a long pass collects switches from its length alone; the blind
# dry run's Liquibook flow passes had about 124 each). The time is window_ns, the whole pass
# that the rusage counters bracket (resets and phases' untimed seed included), not ns.
NIVCSW_RATE_CAP = 200.0
NIVCSW_HIT_MAX = 4  # hit passes allowed per stream per arm (of 4 processes x 5 passes)
EXPECTED_OPS = {  # ops per timed pass, from the blind dry run (stream shape, not timing)
    "bx": 4_839_295,
    "flow": 1_012_310,
    "phases": 450_000,
    "ptlike": 1_000_000,
}

# Claims. Each is a ratio ours / Liquibook from one job. "lo": one-sided, held when the
# ratio and each order group's ratio are >= lo. "two_sided": held when the ratio and each
# group's ratio lie in [lo, hi]. "band" on a one-sided claim is a second, narrower range,
# reported as in_band and never part of "held". Probabilities are the prediction's.
CLAIMS = {
    # BX day blended: a near-tie expected (shallow books, Liquibook's find walks 1.9 orders).
    "1_bx_blended": {"stream": "bx", "fig": "blended", "kind": "two_sided", "lo": 0.6, "hi": 1.6},
    # Synthetic flow, a deep-book stress case (about 20k orders a side, the walk 879 orders).
    "2_flow_blended": {
        "stream": "flow",
        "fig": "blended",
        "kind": "lo",
        "lo": 10.0,
        "band": (30.0, 300.0),
    },
    "3a_phase_cancel": {
        "stream": "phases",
        "fig": "phase_cancel",
        "kind": "lo",
        "lo": 5.0,
        "band": (8.0, 60.0),
    },
    "3b_phase_add": {"stream": "phases", "fig": "phase_add", "kind": "lo", "lo": 1.5},
    "3c_phase_match": {"stream": "phases", "fig": "phase_match", "kind": "lo", "lo": 1.0},
    # BX ops/s per op type, from the per-op passes (stamp cost taken out): two-sided each.
    "4a_bx_add": {
        "stream": "bx",
        "fig": ("class_rate", "add"),
        "kind": "two_sided",
        "lo": 0.5,
        "hi": 2.0,
    },
    "4b_bx_cancel": {
        "stream": "bx",
        "fig": ("class_rate", "cancel"),
        "kind": "two_sided",
        "lo": 0.5,
        "hi": 2.0,
    },
    "4c_bx_match": {
        "stream": "bx",
        "fig": ("class_rate", "match"),
        "kind": "two_sided",
        "lo": 0.5,
        "hi": 2.0,
    },
}
PRIMARY = "1_bx_blended"  # the real day, two-sided (Control, 2026-12-30)


# ---------------------------------------------------------------- rounding against us


def floor_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.floor(x * m + 1e-9) / m


def ceil_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.ceil(x * m - 1e-9) / m


def against_us(x: float | None, kind: str, digits: int = 2) -> str:
    """Text for a figure, rounded in the direction unfavourable to this repo.

    kind: "ratio" (ours over theirs, higher favours us: down), "ours_cost" (our latency,
    allocations: up), "ours_rate" (our throughput: down), "their_rate" (up), "their_cost"
    (down)."""
    if x is None:
        return "n/a"
    up = kind in ("ours_cost", "their_rate")
    v = ceil_to(x, digits) if up else floor_to(x, digits)
    return f"{v:.{digits}f}"


# ---------------------------------------------------------------- reading a dispatch


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def ratio(a, b):
    return None if a is None or b is None or b == 0 else a / b


def load(d: Path) -> dict:
    out = {"dir": str(d), "files": {}}
    for p in sorted(d.glob("*.json")):
        if p.name == "offload.json":
            continue
        try:
            out["files"][p.stem] = json.loads(p.read_text())
        except ValueError:
            out["files"][p.stem] = None
    log = d / "offload.log"
    out["log"] = log.read_text(errors="replace") if log.exists() else ""
    sha = d / "liquibook.sha256"
    out["manifest"] = sha.read_bytes() if sha.exists() else None
    return out


def time_file(D: dict, s: str, i: int) -> dict | None:
    return D["files"].get(f"time-{s}-{i}-{ORDER[i]}")


def void_reasons(D: dict, commit: str) -> list[str]:
    r = []
    log = D["log"]
    first = log.splitlines()[0] if log else ""
    if commit not in first:
        r.append("log does not name the commit")
    if not re.search(r"^--- rc=0 ", log, re.M):
        r.append("rc not 0")
    if not re.search(r"^RESULT book_h2h_job stage=scored ok=1 ", log, re.M):
        r.append("no ok RESULT line for the scored stage")
    if D["manifest"] is None or D["manifest"] != LB_MANIFEST.read_bytes():
        r.append("liquibook sha256 manifest differs")
    builds, models = set(), set()
    for s in STREAMS:
        p = D["files"].get(f"parity-{s}")
        if not p or not p.get("parity", {}).get("equal"):
            r.append(f"parity not equal: {s}")
        hashes = set()
        for i in range(len(ORDER)):
            t = time_file(D, s, i)
            if t is None:
                r.append(f"missing time file {s} {i}")
                continue
            if t.get("blind") is not False:
                r.append(f"blind run {s} {i}")
            b = t.get("build", {})
            builds.add(json.dumps(b, sort_keys=True))
            if not b.get("liquibook") or b.get("liquibook_commit") != LB_COMMIT:
                r.append(f"not built against Liquibook {LB_COMMIT[:7]}: {s} {i}")
            h = t.get("host", {})
            models.add(h.get("cpu_model"))
            if not (h.get("constant_tsc") and h.get("nonstop_tsc")):
                r.append(f"no invariant TSC: {s} {i}")
            res = t.get("tsc", {}).get("residual")
            if res is None or res > TSC_RESIDUAL_MAX:
                r.append(f"tsc residual over {TSC_RESIDUAL_MAX}: {s} {i}")
            if not t.get("pinned"):
                r.append(f"not pinned: {s} {i}")
            if len(t.get("wall", [])) != PASSES or len(t.get("latency", [])) != LAT_PASSES:
                r.append(f"pass count: {s} {i}")
            timed = [*t.get("wall", []), *t.get("latency", [])]  # every timed pass
            if any(p.get("ops") != EXPECTED_OPS[s] for p in timed):
                r.append(f"ops per pass not {EXPECTED_OPS[s]}: {s} {i}")
            if any(not w.get("window_ns") for w in t.get("wall", [])):
                r.append(f"wall pass without window_ns: {s} {i}")
            hashes.add(json.dumps([t.get("hash"), t.get("classes")], sort_keys=True))
        if len(hashes) > 1:
            r.append(f"arms or processes did different work: {s}")
        for arm in ARMS:
            hit = sum(
                1
                for i, a in enumerate(ORDER)
                if a == arm
                for w in (time_file(D, s, i) or {}).get("wall", [])
                if w.get("window_ns")
                and w.get("rusage", {}).get("nivcsw", 0) * 1e9 / w["window_ns"] > NIVCSW_RATE_CAP
            )
            if hit > NIVCSW_HIT_MAX:
                r.append(
                    f"{hit} wall passes over {NIVCSW_RATE_CAP:g} involuntary switches/s: {s} {arm}"
                )
    if len(builds) > 1:
        r.append("compiler flags differ between processes")
    if len(models) > 1:
        r.append("more than one CPU model")
    return sorted(set(r))


# ---------------------------------------------------------------- figures


def proc_rate(t: dict) -> float | None:
    return med([w.get("ops_per_s") for w in t.get("wall", [])])


def proc_phase_rate(t: dict, seg: str) -> float | None:
    k = PHASE_SEGMENTS[seg]
    ops = t["stream"]["segments"][k]["ops"]
    return med([ops * 1e9 / w["segment_ns"][k] for w in t.get("wall", []) if w["segment_ns"][k]])


def proc_class_rate(t: dict, c: str) -> float | None:
    """Ops/s of one class from the per-op passes: n over the class's summed time, less the
    two stamps' own cost per op (the median of 1M empty stamp pairs, stamp_overhead_ticks)."""
    tpn = t.get("tsc", {}).get("ticks_per_ns")
    over = t.get("stamp_overhead_ticks")
    if not tpn or over is None:
        return None
    vals = []
    for lp in t.get("latency", []):
        q = lp["classes"].get(c, {})
        if q.get("n") and q.get("sum_ns"):
            net = q["sum_ns"] - q["n"] * over / tpn
            if net > 0:
                vals.append(q["n"] * 1e9 / net)
    return med(vals)


def proc_quantile(t: dict, c: str, key: str) -> float | None:
    return med([lp["classes"].get(c, {}).get(key) for lp in t.get("latency", [])])


def figures(D: dict) -> dict:
    F = {}
    for s in STREAMS:
        procs = {i: time_file(D, s, i) for i in range(len(ORDER))}
        f = {}

        def arm_fig(fn, procs=procs):
            per = {a: [fn(procs[i]) for i in range(len(ORDER)) if ORDER[i] == a] for a in ARMS}
            return {a: med(per[a]) for a in ARMS}

        def group_ratios(fn, procs=procs):
            g = {}
            for name, pairs in GROUPS.items():
                o = med([fn(procs[i]) for i, _ in pairs])
                lq = med([fn(procs[j]) for _, j in pairs])
                g[name] = ratio(o, lq)
            return g

        def entry(fn):
            a = arm_fig(fn)
            return {
                "ours": a["ours"],
                "liquibook": a["liquibook"],
                "ratio": ratio(a["ours"], a["liquibook"]),
                "groups": group_ratios(fn),
            }

        f["blended"] = entry(proc_rate)
        f["class_rate"] = {c: entry(lambda t, c=c: proc_class_rate(t, c)) for c in CLASSES}
        f["latency"] = {}
        for c in CLASSES:
            f["latency"][c] = {}
            for key in ("p50_ns", "p99_ns"):
                a = arm_fig(lambda t, c=c, key=key: proc_quantile(t, c, key))
                f["latency"][c][key] = {
                    "ours": a["ours"],
                    "liquibook": a["liquibook"],
                    "theirs_over_ours": ratio(a["liquibook"], a["ours"]),
                }
        if s == "phases":
            for seg in PHASE_SEGMENTS:
                f[f"phase_{seg}"] = entry(lambda t, seg=seg: proc_phase_rate(t, seg))
        al = {}
        for a in ARMS:
            j = D["files"].get(f"alloc-{s}-{a}", {}) or {}
            x = j.get("alloc", {})
            al[a] = ratio(x.get("allocations"), x.get("ops"))
        f["alloc_per_op"] = al
        c = (D["files"].get(f"counters-{s}") or {}).get("liquibook_counters", {})
        f["liquibook_cancel_walked"] = c.get("cancel_walked")
        F[s] = f
    return F


def claims(F: dict) -> dict:
    out = {}
    for name, c in CLAIMS.items():
        e = F[c["stream"]]
        for k in c["fig"] if isinstance(c["fig"], tuple) else (c["fig"],):
            e = e[k]
        vals = [e["ratio"], *e["groups"].values()]
        if any(v is None for v in vals):
            held = False
        elif c["kind"] == "two_sided":
            held = all(c["lo"] <= v <= c["hi"] for v in vals)
        else:
            held = all(v >= c["lo"] for v in vals)
        band = c.get("band")
        in_band = None if band is None or e["ratio"] is None else band[0] <= e["ratio"] <= band[1]
        out[name] = {
            "ratio": e["ratio"],
            "groups": e["groups"],
            "kind": c["kind"],
            "lo": c["lo"],
            "hi": c.get("hi"),
            "held": held,
            "band": band,
            "in_band": in_band,
        }
    return out


# Frozen README wording for the primary, by where the BX ratio (ours / Liquibook, unrounded)
# lands against the band; the figure printed in it rounds against this repo.
WORDING = {
    "below": "Liquibook is faster than this repo's book on a real day (BX, 2019-12-30): "
    "ours/Liquibook {r}",
    "inside": "about as fast as Liquibook on a real day (BX, 2019-12-30): ours/Liquibook {r}",
    "above": "faster than Liquibook on a real day (BX, 2019-12-30): ours/Liquibook {r}",
}
FLOW_LABEL = "deep-book stress case (synthetic flow, about 20,000 orders a side)"
CLASS_BELOW = "Liquibook is faster on {op} on the real day"
PREDICTION = REPO / "bench" / "predictions" / "2026-12-30-book-h2h.md"


def wording(claim: dict) -> str | None:
    r = claim["ratio"]
    if r is None:
        return None
    case = "below" if r < claim["lo"] else "above" if r > claim["hi"] else "inside"
    text = WORDING[case].format(r=against_us(r, "ratio"))
    if not claim["held"] and case == "inside":
        text += " (not inside the band in every order group)"
    return text


def score(D: dict, commit: str) -> dict:
    v = void_reasons(D, commit)
    res = {"dir": Path(D["dir"]).name, "void": v}
    if v:
        return res
    F = figures(D)
    res["figures"] = F
    res["claims"] = claims(F)
    res["primary_held"] = res["claims"][PRIMARY]["held"]
    res["primary_wording"] = wording(res["claims"][PRIMARY])
    res["class_wording"] = {}
    for op, claim in (("add", "4a_bx_add"), ("cancel", "4b_bx_cancel"), ("match", "4c_bx_match")):
        r = res["claims"][claim]["ratio"]
        if r is not None and r < 1:
            res["class_wording"][op] = CLASS_BELOW.format(op=op)
    return res


def text(res: dict) -> list[str]:
    if res.get("void"):
        return [f"void: {'; '.join(res['void'])}"]
    lines = []
    for name, c in res["claims"].items():
        g = ", ".join(f"{k} {against_us(x, 'ratio')}" for k, x in c["groups"].items())
        need = f"in [{c['lo']}, {c['hi']}]" if c["kind"] == "two_sided" else f">= {c['lo']}"
        lines.append(
            f"{name}: ours/Liquibook {against_us(c['ratio'], 'ratio')} ({g}); "
            f"needs {need}: {'held' if c['held'] else 'NOT held'}"
        )
    for s in STREAMS:
        f = res["figures"][s]
        b = f["blended"]
        lines.append(
            f"{s}: ours {against_us(b['ours'] / 1e6, 'ours_rate')} M ops/s, Liquibook "
            f"{against_us(b['liquibook'] / 1e6, 'their_rate')} M ops/s"
        )
        for c in ("add", "match", "cancel"):
            q = f["latency"][c]["p99_ns"]
            if q["ours"] is None:
                continue
            lines.append(
                f"  {c} p99: ours {against_us(q['ours'], 'ours_cost', 0)} ns, Liquibook "
                f"{against_us(q['liquibook'], 'their_cost', 0)} ns"
            )
    return lines


AFTER_SCORED = "after the scored dispatch"


def score_all(commit: str, dirs: list[Path]) -> tuple[list[dict], dict | None]:
    """Every attempt in dispatch order, and the scored one: the first that is not void.
    Any directory after it is void (the stopping rule), whatever its own figures say."""
    if len(dirs) > MAX_ATTEMPTS:
        raise SystemExit(f"at most {MAX_ATTEMPTS} dispatches")
    attempts, scored = [], None
    for d in dirs:
        a = score(load(d), commit)
        if scored is not None:
            a = {"dir": a["dir"], "void": sorted(set(a["void"]) | {AFTER_SCORED})}
        elif not a["void"]:
            scored = a
        attempts.append(a)
    return attempts, scored


def manifest_sha256() -> str:
    return hashlib.sha256(LB_MANIFEST.read_bytes()).hexdigest()


def build(out: Path, commit: str, dirs: list[Path]) -> dict:
    attempts, scored = score_all(commit, dirs)
    doc = {
        "commit": commit,
        "attempts": attempts,
        "scored": scored,
        "manifest_sha256": manifest_sha256(),
    }
    out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    return json.loads(json.dumps(doc, sort_keys=True))


def main(argv: list[str]) -> int:
    if len(argv) >= 4 and argv[1] == "build":
        doc = build(Path(argv[2]), argv[3], [Path(d) for d in argv[4:]])
        for a in doc["attempts"]:
            print(a["dir"])
            for line in text(a):
                print("  " + line)
        return 0
    if len(argv) >= 4 and argv[1] == "check":
        doc = json.loads(Path(argv[2]).read_text())
        attempts, scored = score_all(doc["commit"], [Path(d) for d in argv[3:]])
        again = json.loads(json.dumps({"attempts": attempts, "scored": scored}, sort_keys=True))
        if (
            again["attempts"] != doc["attempts"]
            or again["scored"] != doc["scored"]
            or doc["manifest_sha256"] != manifest_sha256()
        ):
            print("check: DIFFERENT")
            return 1
        print("check: same")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
