#!/usr/bin/env python3
"""Score the ITCH head-to-head (bench/predictions/2026-12-30-itch-h2h.md).

  itch_h2h_score.py build OUT.json COMMIT --bx DIR [DIR ...] [--nasdaq DIR [DIR]]
  itch_h2h_score.py check OUT.json --bx DIR [DIR ...] [--nasdaq DIR [DIR]]

Each DIR is one scored dispatch's offload directory (offload.log plus the job's OUT files),
in dispatch order. Offload exit 75 (not dispatched) is not a dispatch.

BX day: every dispatch that is not void is scored, until the scored ones cover two CPU
models; a directory after that is void ("after the stop"). At most 4 BX dispatches.
Nasdaq day: the first dispatch that is not void is scored; at most 2. At most 5 in all.

Every figure is ns per ITCH message for one whole pass of the day, and every ratio is
baseline over ours from one block: 8 processes (4 on the Nasdaq day) of one binary on one
runner, ours, base, base, ours. A ratio above 1 means this repo's handler is faster.

Printed figures round against this repo: a ratio rounds down, our ns per message rounds
up, a baseline's rounds down. Claims are judged on the unrounded values.

A void is for the rig (the runner, the download, a mixed CPU model, a harness fault, a
parity difference that cannot be laid at this repo's handler). A defect of this repo's
handler that a run exposes is a result: it is scored as a defect, printed, ends the
dispatching for that day, and no claim on that day is held.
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

MAX_BX = 4
MAX_NASDAQ = 2
MAX_ALL = 5
MODELS_WANTED = 2
CT_COMMIT = "d9625c83e4d592eff65281b00e3e79348d413eeb"
MANIFEST = REPO / "bench" / "h2h" / "cpptrader-d9625c8.sha256"

# Arms: the job's block name -> what its base processes must say they are.
L3_ARMS = ("mm", "mm_warm", "mm_lto", "mm_lto_warm")
L2_ARMS = ("opt", "agg")
ARM = {
    "mm": {"base": "cpptrader_market_manager", "view": "l3", "ipo": False, "reuse": False},
    "mm_warm": {"base": "cpptrader_market_manager", "view": "l3", "ipo": False, "reuse": True},
    "mm_lto": {"base": "cpptrader_market_manager", "view": "l3", "ipo": True, "reuse": False},
    "mm_lto_warm": {"base": "cpptrader_market_manager", "view": "l3", "ipo": True, "reuse": True},
    "opt": {"base": "cpptrader_optimized", "view": "l2_counted", "ipo": False, "reuse": False},
    "agg": {
        "base": "cpptrader_optimized_aggressive",
        "view": "l2",
        "ipo": False,
        "reuse": False,
    },
}
# This repo's handler with small initial sizes, against itself as built: recorded only.
SMALL = "small"
SMALL_ORDER = ("ours", "small", "small", "ours")
SMALL_CONFIG = {"order_cap": 2048, "level_cap": 2048, "ref_log2": 14}
OURS_CONFIG = {"order_cap": 131072, "level_cap": 65536, "ref_log2": 18}

DAYS = {
    "bx": {
        "stage": "scored",
        "day": "20191230.BX_ITCH_50.gz",
        "messages": 29_156_757,
        "every": 1_000_000,
        "checkpoints": 30,
        "passes": 5,
        "order": ("ours", "base", "base", "ours", "ours", "base", "base", "ours"),
        # Pairs (ours process, base process) by which ran first in the pair.
        "groups": {"ours_first": ((0, 1), (4, 5)), "base_first": ((3, 2), (7, 6))},
        "l3": L3_ARMS,
        "l2": L2_ARMS,
        "small": True,
    },
    "nasdaq": {
        "stage": "nasdaq-scored",
        "day": "12302019.NASDAQ_ITCH50.gz",
        "messages": 268_744_780,
        "every": 10_000_000,
        "checkpoints": 27,
        "passes": 3,
        "order": ("ours", "base", "base", "ours"),
        "groups": {"ours_first": ((0, 1),), "base_first": ((3, 2),)},
        "l3": L3_ARMS,
        "l2": (),
        "small": False,
    },
}
WARMUP = 1
CPU = 2
# A timed pass is "hit" when it was preempted more than NIVCSW_RATE_CAP times per second of
# its own time, or took a major page fault. More than HIT_FRACTION of an arm's timed passes
# in one block hit voids the dispatch.
NIVCSW_RATE_CAP = 200.0
HIT_FRACTION = 0.2

# Claims. Ratios are baseline / ours.
C1_MIN = 2.0  # BX, against every build of CppTrader's L3 order book, each order group
C2 = {"opt": (0.5, 2.0), "agg": (0.4, 1.8)}  # BX, two-sided, printed whichever way
C3_NS = (30.0, 90.0)  # this repo's ns per message on BX, each scored job
C4_MIN = 2.0  # the Nasdaq day, against every build of the L3 order book
REREAD_ABOVE = 8.0  # a ratio above this, or below 1, gets the adapter re-read by the verifier
REREAD_BELOW = 1.0

NAMES = {
    "l3": "CppTrader's L3 order book (MarketManager)",
    "opt": "CppTrader's optimized L2 variant",
    "agg": "CppTrader's aggressive L2 variant",
}
BUILD_NAMES = {
    "mm": "its documented Release build",
    "mm_warm": "its Release build on a reused manager",
    "mm_lto": "built with link-time optimization",
    "mm_lto_warm": "built with link-time optimization, on a reused manager",
}

# ---------------------------------------------------------------- rounding against us


def floor_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.floor(x * m + 1e-9) / m


def ceil_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.ceil(x * m - 1e-9) / m


def against_us(x: float | None, kind: str, digits: int = 2) -> str:
    """Text for a figure, rounded in the direction unfavourable to this repo.

    kind: "ratio" (baseline over ours, higher favours us: down), "ours_cost" (our ns per
    message: up), "their_cost" (a baseline's ns per message: down), "times_slower" (how many
    times the baseline's time ours takes, when ours is slower: up)."""
    if x is None:
        return "n/a"
    up = kind in ("ours_cost", "times_slower")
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
    sha = d / "cpptrader.sha256"
    out["manifest"] = sha.read_bytes() if sha.exists() else None
    return out


def who(arm: str, day: dict, i: int) -> str:
    return SMALL_ORDER[i] if arm == SMALL else day["order"][i]


def time_file(D: dict, arm: str, day: dict, i: int) -> dict | None:
    return D["files"].get(f"time-{arm}-{i}-{who(arm, day, i)}")


def timed_passes(t: dict) -> list[dict]:
    return [p for p in t.get("passes", []) if p.get("timed")]


def is_hit(p: dict) -> bool:
    ru = p.get("rusage", {})
    ns = p.get("ns") or 0
    return ru.get("majflt", 0) > 0 or (ns > 0 and ru.get("nivcsw", 0) * 1e9 / ns > NIVCSW_RATE_CAP)


def dropped_arms(D: dict, day: dict) -> list[str]:
    """L2 arms the job did not time: their books differed, or the day did not fit their
    arrays. Such an arm loses its own row; the dispatch is not void for it."""
    out = []
    for arm in day["l2"]:
        p = D["files"].get(f"parity-{arm}")
        if p is not None and (p.get("parity") is not True or p.get("within_limits") is False):
            out.append(arm)
    return out


PARITY_FIELDS = (
    "checkpoints",
    "mismatched",
    "first_mismatch",
    "order_mismatches",
    "nonempty",
    "ours_messages",
    "base_messages",
    "base_errors",
    "recycled",
    "recycle_ok",
    "ours_at_first_mismatch",
    "base_at_first_mismatch",
)


def parity_counts(D: dict, day: dict) -> dict:
    """The counts of every parity gate that did not pass, for printing: totals only."""
    out = {}
    for arm in (*day["l3"], *day["l2"]):
        p = D["files"].get(f"parity-{arm}")
        if p is None or p.get("parity") is True:
            continue
        out[arm] = {
            "within_limits": p.get("within_limits"),
            "input_unchanged": p.get("input_unchanged"),
            "rounds": [
                {k: rd.get(k) for k in PARITY_FIELDS if k in rd} for rd in p.get("rounds", [])
            ],
        }
    if out:
        out["attribution"] = (D["files"].get("job") or {}).get("attribution")
    return out


def trusted(D: dict, commit: str, day: dict) -> bool:
    """The dispatch is this stage on this day, at the pinned commit and sources."""
    log = D["log"]
    job = D["files"].get("job") or {}
    return (
        commit in (log.splitlines()[0] if log else "")
        and D["manifest"] is not None
        and MANIFEST.exists()
        and D["manifest"] == MANIFEST.read_bytes()
        and job.get("stage") == day["stage"]
        and job.get("day") == day["day"]
        and job.get("pinned") == 1
    )


def defect_of(D: dict, commit: str, day: dict) -> dict | None:
    """A defect of this repo's handler that the run exposed, or None.

    process: one of this repo's own timed processes exited 2 (it did not parse every
    message of the day) or died on a signal. A baseline process failing is not this.
    book: an L3 parity gate failed and the repo's own reference book (the Python
    converter's, run by the job on the same day at the same checkpoints) differs from this
    repo's handler. Where the reference agrees with the handler, the difference cannot be
    laid at the handler and the dispatch is void, with the counts printed."""
    if not trusted(D, commit, day):
        return None
    job = D["files"].get("job") or {}
    for f in job.get("failed") or []:
        name, rc = str(f.get("name", "")), f.get("rc")
        ours = name.startswith("time-") and name.endswith(("-ours", "-" + SMALL))
        if ours and isinstance(rc, int) and (rc == 2 or rc >= 128):
            return {"kind": "process", "name": name, "rc": rc}
    arm = job.get("parity_failed")
    x = D["files"].get("attribution-crosscheck") or {}
    if (
        arm in day["l3"]
        and (D["files"].get(f"parity-{arm}") or {}).get("parity") is False
        and x.get("equal") is False
        and x.get("messages") == day["messages"]
        and x.get("every") == day["every"]
        and x.get("checkpoints") == day["checkpoints"]
        and isinstance(x.get("checkpoints_differing"), int)
        and x["checkpoints_differing"] >= 1
    ):
        return {
            "kind": "book",
            "arm": arm,
            "checkpoints_differing": x["checkpoints_differing"],
            "checkpoints": x["checkpoints"],
            "stocks": x.get("stocks"),
            "parity_counts": parity_counts(D, day),
        }
    return None


def check_parity(D: dict, arm: str, day: dict, r: list[str]) -> None:
    p = D["files"].get(f"parity-{arm}")
    if not p or p.get("parity") is not True or p.get("ok") is not True:
        r.append(f"parity not true: {arm}")
        return
    spec = ARM[arm]
    b = p.get("build", {})
    if b.get("base") != spec["base"] or b.get("view") != spec["view"]:
        r.append(f"parity file is not this arm's: {arm}")
    if p.get("input", {}).get("messages") != day["messages"] or p.get("every") != day["every"]:
        r.append(f"parity on other input or spacing: {arm}")
    if p.get("reuse") is not spec["reuse"] or p.get("input_unchanged") is not True:
        r.append(f"parity reuse or input flag: {arm}")
    rounds = p.get("rounds", [])
    if len(rounds) != (2 if spec["reuse"] else 1):
        r.append(f"parity rounds: {arm}")
    for k, rd in enumerate(rounds):
        if (
            rd.get("checkpoints") != day["checkpoints"]
            or rd.get("mismatched") != 0
            or rd.get("order_mismatches") != 0
            or rd.get("nonempty", 0) < day["checkpoints"] - 1
            or rd.get("ours_messages") != day["messages"]
            or rd.get("base_messages", 0) + rd.get("base_errors", 0) != day["messages"]
            or rd.get("recycled") is not (k == 1)
            or rd.get("recycle_ok") is not True
        ):
            r.append(f"parity round {k} does not show the gate passing: {arm}")


def check_block(D: dict, arm: str, day: dict, r: list[str], builds: set, models: set) -> None:
    n = len(SMALL_ORDER) if arm == SMALL else len(day["order"])
    ends, block_builds = set(), set()
    hits = {}
    for i in range(n):
        t = time_file(D, arm, day, i)
        w = who(arm, day, i)
        tag = f"{arm} {i}"
        if t is None:
            r.append(f"missing time file {tag}")
            continue
        if t.get("ok") is not True or t.get("mode") != "time":
            r.append(f"not an ok time file: {tag}")
        if t.get("blind") is not False:
            r.append(f"blind run {tag}")
        b = t.get("build", {})
        block_builds.add(json.dumps(b, sort_keys=True))
        spec = ARM["mm" if arm == SMALL else arm]
        if (
            b.get("standin") is not False
            or b.get("cpptrader_commit") != CT_COMMIT
            or b.get("type") != "Release"
            or b.get("base") != spec["base"]
            or b.get("ipo") is not spec["ipo"]
        ):
            r.append(f"not this arm's build against CppTrader {CT_COMMIT[:7]}: {tag}")
        models.add(t.get("host", {}).get("cpu_model"))
        if not t.get("pinned") or t.get("cpu") != CPU or t.get("warmup") != WARMUP:
            r.append(f"pin or warm-up: {tag}")
        if t.get("input", {}).get("messages") != day["messages"]:
            r.append(f"other input: {tag}")
        is_base = w == "base"
        if t.get("arm") != ("base" if is_base else "ours"):
            r.append(f"wrong arm in file: {tag}")
        if is_base:
            if t.get("reuse") is not spec["reuse"] or t.get("recycle_ok") is not True:
                r.append(f"reuse flag: {tag}")
            # A reused build's timed passes each ran on a recycled manager, and no other's.
            if any(p.get("recycled") is not spec["reuse"] for p in timed_passes(t)):
                r.append(f"reuse flag: {tag}")
        elif t.get("config") != (SMALL_CONFIG if w == SMALL else OURS_CONFIG) or t.get("reuse"):
            r.append(f"handler sizes: {tag}")
        ps = timed_passes(t)
        if len(ps) != day["passes"] or len(t.get("passes", [])) != day["passes"] + WARMUP:
            r.append(f"pass count: {tag}")
        if any(p.get("messages") != day["messages"] or not p.get("ns") for p in ps):
            r.append(f"a timed pass without the whole day or without a time: {tag}")
        for p in t.get("passes", []):
            ends.add(json.dumps(p.get("end"), sort_keys=True))
        hits.setdefault(w, []).extend(is_hit(p) for p in ps)
    if len(ends) > 1:
        r.append(f"arms or passes ended with different books: {arm}")
    if len(block_builds) > 1:
        r.append(f"compiler flags differ inside a block: {arm}")
    builds.update(block_builds)
    for w, hs in hits.items():
        if hs and sum(hs) > HIT_FRACTION * len(hs):
            r.append(f"{sum(hs)} of {len(hs)} timed passes preempted or page-faulted: {arm} {w}")


def void_reasons(D: dict, commit: str, day: dict) -> list[str]:
    r = []
    log = D["log"]
    first = log.splitlines()[0] if log else ""
    if commit not in first:
        r.append("log does not name the commit")
    if not re.search(r"^--- rc=0 ", log, re.M):
        r.append("rc not 0")
    if not re.search(rf"^RESULT itch_h2h_job stage={day['stage']} ok=1 ", log, re.M):
        r.append(f"no ok RESULT line for the {day['stage']} stage")
    if D["manifest"] is None or not MANIFEST.exists() or D["manifest"] != MANIFEST.read_bytes():
        r.append("cpptrader sha256 manifest differs")
    job = D["files"].get("job") or {}
    if job.get("stage") != day["stage"] or job.get("day") != day["day"] or job.get("pinned") != 1:
        r.append("job file is not this stage on this day at the pinned sources")
    builds, models = set(), set()
    dropped = dropped_arms(D, day)
    for arm in (*day["l3"], *day["l2"]):
        if arm in dropped:
            continue
        check_parity(D, arm, day, r)
        check_block(D, arm, day, r, builds, models)
    if day["small"]:
        check_block(D, SMALL, day, r, builds, models)
    if len(models) != 1 or None in models:
        r.append("not exactly one CPU model")
    return sorted(set(r))


# ---------------------------------------------------------------- figures


def proc_ns(t: dict | None) -> float | None:
    """One process: the median over its timed passes of ns per message."""
    if t is None:
        return None
    return med([p["ns"] / p["messages"] for p in timed_passes(t)])


def block_figures(D: dict, arm: str, day: dict) -> dict:
    order = SMALL_ORDER if arm == SMALL else day["order"]
    other = SMALL if arm == SMALL else "base"
    ns = [proc_ns(time_file(D, arm, day, i)) for i in range(len(order))]
    ours = med([x for x, w in zip(ns, order, strict=True) if w == "ours"])
    base = med([x for x, w in zip(ns, order, strict=True) if w == other])
    groups = {}
    if arm != SMALL:
        for g, pairs in day["groups"].items():
            groups[g] = ratio(med([ns[b] for _, b in pairs]), med([ns[o] for o, _ in pairs]))
    return {"ours_ns": ours, "base_ns": base, "ratio": ratio(base, ours), "groups": groups}


def figures(D: dict, day: dict) -> dict:
    dropped = dropped_arms(D, day)
    F = {"blocks": {}, "dropped": dropped}
    for arm in (*day["l3"], *day["l2"]):
        if arm not in dropped:
            F["blocks"][arm] = block_figures(D, arm, day)
    if day["small"]:
        F["small"] = block_figures(D, SMALL, day)
    # This repo's figure for the job: every process of ours from the plain build's blocks.
    plain = [a for a in F["blocks"] if not ARM[a]["ipo"]]
    ours = []
    for arm in plain:
        for i, w in enumerate(day["order"]):
            if w == "ours":
                ours.append(proc_ns(time_file(D, arm, day, i)))
    F["ours_ns"] = med(ours)
    t0 = time_file(D, day["l3"][0], day, 0) or {}
    F["cpu_model"] = t0.get("host", {}).get("cpu_model")
    F["compiler"] = t0.get("build", {}).get("compiler")
    return F


def l3_claim(F: dict, need: float) -> dict:
    """Against the fastest build of the L3 order book: the smallest ratio of the four, and
    held only when every build's ratio and each of its order groups reach `need`."""
    rows = {a: F["blocks"][a] for a in L3_ARMS}
    worst = min(rows, key=lambda a: rows[a]["ratio"])
    every = [x for b in rows.values() for x in (b["ratio"], *b["groups"].values())]
    return {
        "need": need,
        "fastest_build": worst,
        "ratio": rows[worst]["ratio"],
        "groups": rows[worst]["groups"],
        "smallest_of_all": min(every),
        "held": all(x >= need for x in every),
    }


def l2_claim(F: dict, arm: str) -> dict:
    lo, hi = C2[arm]
    if arm in F["dropped"]:
        return {"lo": lo, "hi": hi, "measured": False, "ratio": None, "groups": {}, "held": False}
    b = F["blocks"][arm]
    every = [b["ratio"], *b["groups"].values()]
    return {
        "lo": lo,
        "hi": hi,
        "measured": True,
        "ratio": b["ratio"],
        "groups": b["groups"],
        "held": all(lo <= x <= hi for x in every),
    }


def needs_reread(F: dict) -> list[str]:
    return sorted(
        a
        for a, b in F["blocks"].items()
        if b["ratio"] is not None and (b["ratio"] > REREAD_ABOVE or b["ratio"] < REREAD_BELOW)
    )


def score(D: dict, commit: str, which: str) -> dict:
    day = DAYS[which]
    defect = defect_of(D, commit, day)
    if defect is not None:
        return {"dir": Path(D["dir"]).name, "void": [], "defect": defect}
    v = void_reasons(D, commit, day)
    res = {"dir": Path(D["dir"]).name, "void": v}
    if v:
        counts = parity_counts(D, day)
        if counts:
            res["parity_counts"] = counts
        return res
    F = figures(D, day)
    res["figures"] = F
    res["l3"] = l3_claim(F, C1_MIN if which == "bx" else C4_MIN)
    if which == "bx":
        res["l2"] = {a: l2_claim(F, a) for a in L2_ARMS}
        res["ours_ns_in_band"] = C3_NS[0] <= F["ours_ns"] <= C3_NS[1]
    res["reread"] = needs_reread(F)
    return res


# ---------------------------------------------------------------- dispatches and claims

AFTER_STOP = "after the stop"


def score_bx(commit: str, dirs: list[Path]) -> tuple[list[dict], list[dict]]:
    """Every BX attempt in dispatch order, and the scored ones: each that is not void, until
    they cover two CPU models or one of them is a defect of this repo's handler. Any
    directory after that is void, whatever its figures say."""
    attempts, scored, models, stopped = [], [], set(), False
    for d in dirs:
        a = score(load(d), commit, "bx")
        if stopped:
            a = {"dir": a["dir"], "void": sorted(set(a["void"]) | {AFTER_STOP})}
        elif not a["void"]:
            scored.append(a)
            if "defect" in a:
                stopped = True
            else:
                models.add(a["figures"]["cpu_model"])
                stopped = len(models) >= MODELS_WANTED
        attempts.append(a)
    return attempts, scored


def score_nasdaq(commit: str, dirs: list[Path]) -> tuple[list[dict], dict | None]:
    attempts, scored = [], None
    for d in dirs:
        a = score(load(d), commit, "nasdaq")
        if scored is not None:
            a = {"dir": a["dir"], "void": sorted(set(a["void"]) | {AFTER_STOP})}
        elif not a["void"]:
            scored = a
        attempts.append(a)
    return attempts, scored


# Frozen README wording. {r} is the smallest ratio over the scored jobs and the four builds
# (the fastest build on the job where it does best), rounded down; {t} is 1/r rounded up.
BX_DAY = "one day of Nasdaq BX ITCH (2019-12-30, 29.2M messages)"
C1_WORDING = {
    "held": "{r}x faster than "
    + NAMES["l3"]
    + " at building every stock's order book from "
    + BX_DAY
    + ", against its fastest build, on {n} CPU models",
    "one_model": "{r}x faster than "
    + NAMES["l3"]
    + " at building every stock's order book from "
    + BX_DAY
    + ", against its fastest build, on one CPU model (the two-model claim was not "
    "measured)",
    "faster": "{r}x faster than "
    + NAMES["l3"]
    + " at building every stock's order book from "
    + BX_DAY
    + ", against its fastest build (the 2x target was not met)",
    "slower": NAMES["l3"] + " is faster than this repo's handler at building every stock's "
    "order book from " + BX_DAY + ": ours takes {t}x its time",
    "none": "not measured: no scored BX job",
}
C2_WORDING = {
    "faster": "{r}x faster than {name}, which keeps price levels only",
    "slower": "{name}, which keeps price levels only, is faster: ours takes {t}x its time",
    "unmeasured": "{name}: not measured (its books differed, or the day did not fit its arrays)",
}
C4_WORDING = {
    "held": "{r}x faster than " + NAMES["l3"] + " on a full Nasdaq day (2019-12-30, 268.7M "
    "messages), against its fastest build",
    "faster": "{r}x faster than " + NAMES["l3"] + " on a full Nasdaq day (2019-12-30, 268.7M "
    "messages), against its fastest build (the 2x target was not met)",
    "slower": NAMES["l3"] + " is faster on a full Nasdaq day (2019-12-30, 268.7M messages): "
    "ours takes {t}x its time",
    "none": "the Nasdaq day was not measured",
}


# A defect of this repo's handler: printed in place of the claim's sentence.
DEFECT_WORDING = {
    "book": "no speed is claimed: on {day} this repo's ITCH handler built books that differ "
    "from the repo's own reference book ({n} of {m} checkpoints, the {stocks} stocks with the "
    "most add orders)",
    "process": "no speed is claimed: on {day} this repo's ITCH handler failed under the "
    "head-to-head's load (a process of its own exited {rc})",
}
DAY_NAMES = {"bx": "the Nasdaq BX day (2019-12-30)", "nasdaq": "the full Nasdaq day (2019-12-30)"}


def defect_wording(d: dict, which: str) -> str:
    if d["kind"] == "book":
        return DEFECT_WORDING["book"].format(
            day=DAY_NAMES[which],
            n=d["checkpoints_differing"],
            m=d["checkpoints"],
            stocks=d["stocks"],
        )
    return DEFECT_WORDING["process"].format(day=DAY_NAMES[which], rc=d["rc"])


def fmt(template: str, r: float | None, **kw) -> str:
    return template.format(
        r=against_us(r, "ratio"),
        t=against_us(None if not r else 1 / r, "times_slower"),
        **kw,
    )


def claims(scored_bx: list[dict], nq: dict | None) -> dict:
    out = {}
    bx = [a for a in scored_bx if "defect" not in a]
    defect = next((a["defect"] for a in scored_bx if "defect" in a), None)
    models = sorted({a["figures"]["cpu_model"] for a in bx})
    # C1: every scored BX job, every L3 build, each order group; two CPU models.
    r = min((a["l3"]["ratio"] for a in bx), default=None)
    every_job = bool(bx) and all(a["l3"]["held"] for a in bx)
    if defect is not None:
        case, sentence = "defect", defect_wording(defect, "bx")
    else:
        if not bx:
            case = "none"
        elif every_job and len(models) >= MODELS_WANTED:
            case = "held"
        elif every_job:
            case = "one_model"
        elif r > 1:
            case = "faster"
        else:
            case = "slower"
        sentence = fmt(C1_WORDING[case], r, n=len(models))
    out["c1"] = {
        "need": C1_MIN,
        "ratio": r,
        "held_in_every_job": every_job,
        "models": models,
        "held": case == "held",
        "case": case,
        "wording": sentence,
    }
    # C2: each L2 variant, two-sided; printed whichever way it falls. The figure is the job
    # where this repo does worst.
    for arm in L2_ARMS:
        rows = [a["l2"][arm] for a in bx]
        got = [x for x in rows if x["measured"]]
        r2 = min((x["ratio"] for x in got), default=None)
        case2 = "unmeasured" if r2 is None else "faster" if r2 > 1 else "slower"
        out[f"c2_{arm}"] = {
            "lo": C2[arm][0],
            "hi": C2[arm][1],
            "ratio": r2,
            "held": defect is None
            and bool(rows)
            and len(got) == len(rows)
            and all(x["held"] for x in got),
            "case": case2,
            "wording": fmt(C2_WORDING[case2], r2, name=NAMES[arm]),
        }
    # C3: this repo's own ns per message, per scored job.
    out["c3"] = {
        "lo": C3_NS[0],
        "hi": C3_NS[1],
        "per_job": [
            {"cpu_model": a["figures"]["cpu_model"], "ours_ns": a["figures"]["ours_ns"]} for a in bx
        ],
        "held": defect is None and bool(bx) and all(a["ours_ns_in_band"] for a in bx),
    }
    # C4: the Nasdaq day, one job.
    r4 = None
    if nq is None:
        case4, sentence4 = "none", C4_WORDING["none"]
    elif "defect" in nq:
        case4, sentence4 = "defect", defect_wording(nq["defect"], "nasdaq")
    else:
        r4 = nq["l3"]["ratio"]
        case4 = "held" if nq["l3"]["held"] else "faster" if r4 > 1 else "slower"
        sentence4 = fmt(C4_WORDING[case4], r4)
    out["c4"] = {
        "need": C4_MIN,
        "ratio": r4,
        "held": case4 == "held",
        "case": case4,
        "wording": sentence4,
    }
    measured = [*bx, *([nq] if nq and "defect" not in nq else [])]
    out["reread"] = sorted({x for a in measured for x in a["reread"]})
    out["defect"] = defect is not None or bool(nq and "defect" in nq)
    return out


def score_all(commit: str, bx_dirs: list[Path], nq_dirs: list[Path]) -> dict:
    if len(bx_dirs) > MAX_BX or len(nq_dirs) > MAX_NASDAQ or len(bx_dirs) + len(nq_dirs) > MAX_ALL:
        raise SystemExit(
            f"at most {MAX_BX} BX and {MAX_NASDAQ} Nasdaq dispatches, {MAX_ALL} in all"
        )
    bx_attempts, bx = score_bx(commit, bx_dirs)
    nq_attempts, nq = score_nasdaq(commit, nq_dirs)
    return {
        "bx": {"attempts": bx_attempts, "scored": [a["dir"] for a in bx]},
        "nasdaq": {"attempts": nq_attempts, "scored": nq["dir"] if nq else None},
        "claims": claims(bx, nq),
    }


def text(doc: dict) -> list[str]:
    lines = []
    for which in ("bx", "nasdaq"):
        for a in doc[which]["attempts"]:
            if a.get("void"):
                lines.append(f"{which} {a['dir']}: void: {'; '.join(a['void'])}")
                if "parity_counts" in a:
                    lines.append(
                        f"  parity counts: {json.dumps(a['parity_counts'], sort_keys=True)}"
                    )
                continue
            if "defect" in a:
                lines.append(
                    f"{which} {a['dir']}: DEFECT of this repo's handler (a result, not a void): "
                    f"{json.dumps(a['defect'], sort_keys=True)}"
                )
                continue
            F = a["figures"]
            lines.append(
                f"{which} {a['dir']}: {F['cpu_model']}, ours "
                f"{against_us(F['ours_ns'], 'ours_cost', 1)} ns/message"
            )
            for arm, b in F["blocks"].items():
                g = ", ".join(f"{k} {against_us(x, 'ratio')}" for k, x in b["groups"].items())
                lines.append(
                    f"  {arm}: base {against_us(b['base_ns'], 'their_cost', 1)} ns, ours "
                    f"{against_us(b['ours_ns'], 'ours_cost', 1)} ns, base/ours "
                    f"{against_us(b['ratio'], 'ratio')} ({g})"
                )
            if "small" in F:
                s = F["small"]
                lines.append(
                    f"  ours with small initial sizes: {against_us(s['base_ns'], 'ours_cost', 1)}"
                    f" ns against {against_us(s['ours_ns'], 'ours_cost', 1)} ns as built"
                )
    c = doc["claims"]
    for k in ("c1", "c2_opt", "c2_agg", "c4"):
        lines.append(f"{k}: {'held' if c[k]['held'] else 'NOT held'}: {c[k]['wording']}")
    lines.append(f"c3: {'held' if c['c3']['held'] else 'NOT held'}")
    if c["reread"]:
        lines.append(f"adapter re-read by the verifier before any README line: {c['reread']}")
    return lines


def manifest_sha256() -> str:
    return hashlib.sha256(MANIFEST.read_bytes()).hexdigest() if MANIFEST.exists() else ""


def split_dirs(args: list[str]) -> tuple[list[Path], list[Path]]:
    bx, nq, cur = [], [], None
    for a in args:
        if a == "--bx":
            cur = bx
        elif a == "--nasdaq":
            cur = nq
        elif cur is None:
            raise SystemExit("name the directories with --bx and --nasdaq")
        else:
            cur.append(Path(a))
    return bx, nq


def build(out: Path, commit: str, bx: list[Path], nq: list[Path]) -> dict:
    doc = {"commit": commit, "manifest_sha256": manifest_sha256(), **score_all(commit, bx, nq)}
    out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    return json.loads(json.dumps(doc, sort_keys=True))


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[1] == "build":
        bx, nq = split_dirs(argv[4:])
        for line in text(build(Path(argv[2]), argv[3], bx, nq)):
            print(line)
        return 0
    if len(argv) >= 4 and argv[1] == "check":
        doc = json.loads(Path(argv[2]).read_text())
        bx, nq = split_dirs(argv[3:])
        again = json.loads(json.dumps(score_all(doc["commit"], bx, nq), sort_keys=True))
        same = all(again[k] == doc.get(k) for k in again)
        if not same or doc.get("manifest_sha256") != manifest_sha256():
            print("check: DIFFERENT")
            return 1
        print("check: same")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
