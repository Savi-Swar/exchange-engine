#!/usr/bin/env python3
"""Score the failover A/B (bench/predictions/2026-12-24-failover-fsync-loop-ab.md).

  failover_ab_score.py build OUT.json --run RUN --commit SHA DIR
  failover_ab_score.py check OUT.json

The run is `soaks.yml` dispatched once on main with suites=kills_ab and kills_runs=3:
three jobs, one runner each, each running four blocks of 500 leader kills under the
chaos harness (scripts/kills_ab_block.sh), arms in ABBA order on matrix runs 0 and 2
and BAAB on run 1. Arm `sync` is --raft-fsync (fsync on the Raft loop: main's
behaviour, the baseline); arm `async` is --raft-fsync-async (the fsync of appended
entries on the store's LogSyncer thread, acknowledgements only for what a disk holds).
Both arms run --raft-files v2 and --slow-pass-ms 20, with scripts/kills_disk_probe.py
timing the disk beside the replicas.

DIR holds every artifact of the run as downloaded, unchanged: `kills-ab-R-B-ARM.json`
(12 blocks) and `kills-ab-probe-R.jsonl` (3 probes); it is committed as
bench/results/failover-ab-RUN/. `check` recomputes the score from DIR and compares.
Every claim is decided here; nothing is judged by hand. The rules changed by the
prediction's 2026-12-24 addendum (before the pin) are marked "addendum" below.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PREDICTION = "bench/predictions/2026-12-24-failover-fsync-loop-ab.md"
ARMS = ("sync", "async")
RUNNERS = 3
BLOCKS = 4
KILLS = 500  # per block; 2 blocks per arm per runner = 1,000 kills per arm per runner
ORDER = {0: ("sync", "async", "async", "sync"), 1: ("async", "sync", "sync", "async")}
FSYNC = {"sync": True, "async": "async"}  # the chaos result's "fsync" field per arm
BOUND_MS = 100.0  # the row: every failover strictly under this
SURVIVORS = 2  # 3 replicas, one killed: the traces a kill needs to be classified

# The instruments (both arms, the same thresholds).
STALL_US = 20_000  # a slow pass, and a probe sync or late wake-up, of 20 ms or more
WINDOW_BEFORE_MS = 500.0  # the chaos tool's slow-pass window starts 500 ms before the kill
PROBE_GAP_MAX_NS = 10_000_000_000  # the probe must not go silent 10 s inside a block
TOP_TICKS = (15, 17)  # a drawn election timeout in the top three ticks of 10..17
TOP_DROPPED_MAX = 3  # a top-of-range kill has no stall the instruments see: under 4 ticks
DISK_PARTS = ("meta_us", "snapshot_us", "rewrite_us", "append_us", "extend_us")
CLASSES = ("disk", "cpu", "top", "unexplained", "unclassified")

# The false-election baseline: run 50984031518 at 3d87352 (fsync on the loop, v1 files),
# three runs of 1,000 kills: extra elections between kills 0 / 12 / 26, inside a failover
# 0 / 4 / 1, terms per kill 1.000 / 1.016 / 1.027 (pooled 1 + 43 / 3,000).
BASELINE = {
    "run": 50984031518,
    "commit": "3d87352b40a3788c6455d8c0552b9ccc8bda1ce6",
    "between_kills": [0, 12, 26],
    "within_failovers": [0, 4, 1],
    "terms_per_kill": [1.0, 1.016, 1.027],
    "kills": 3000,
}
# No worse = pooled over the arm's 3,000 kills, at most 1.5 x the baseline's pooled count + 5.
E_BETWEEN_MAX = 62  # 1.5 x 38 + 5
E_WITHIN_MAX = 12  # floor(1.5 x 5 + 5)
E_TERMS_PER_KILL_MAX = round(1 + (E_BETWEEN_MAX + E_WITHIN_MAX) / 3000, 4)  # 1.0247
PAIR_SLACK = 2  # async may exceed sync by at most this many extra elections in each order

# Predicted bands for the count of kills of 100 ms or more, per arm, pooled over 3,000.
BAND_OVER = {"sync": (3, 45), "async": (2, 35)}
RATIO_BAND = (
    0.3,
    1.0,
)  # async / sync count, scored only when sync has at least RATIO_MIN
RATIO_MIN = 5
SPECIFIC_X = 3  # M3: slow kills carry disk evidence at least 3x as often as the others
SPECIFIC_MIN = 4  # M3 is scored only with at least this many slow kills in the arm
FLOOR_MIN = 4  # M2 is scored only with at least this many async kills over 100 ms not 'top'


def other_allowed(n_over: int) -> int:
    """M1: kills over 100 ms that are neither a disk wait nor a top-of-range timeout
    (cpu, unexplained, unclassified). The text, "at most max(2, 10% of them)", read
    strictly (addendum): at most 10% once that is over 2, so floor(n / 10)."""
    return max(2, n_over // 10)


# -- reading -------------------------------------------------------------------------


def block_name(run: int, block: int) -> str:
    return f"kills-ab-{run}-{block}-{ORDER[run % 2][block]}.json"


def probe_name(run: int) -> str:
    return f"kills-ab-probe-{run}.jsonl"


def load_dir(d: Path) -> tuple[dict, dict]:
    blocks, probes = {}, {}
    for run in range(RUNNERS):
        for b in range(BLOCKS):
            p = d / block_name(run, b)
            blocks[(run, b)] = json.loads(p.read_text()) if p.exists() else None
        p = d / probe_name(run)
        probes[run] = (
            [json.loads(line) for line in p.read_text().splitlines() if line.strip()]
            if p.exists()
            else None
        )
    return blocks, probes


# -- one block -----------------------------------------------------------------------


def block_problems(d: dict | None, run: int, block: int, commit: str) -> list[str]:
    """Why a block is not a complete run of its arm (empty when it is)."""
    if d is None:
        return ["missing"]
    arm = ORDER[run % 2][block]
    want = {
        "partial": None,
        "commit": commit,
        "fsync": FSYNC[arm],
        "raft_files": "v2",
        "raft_transport": "tcp",
        "client": "grpc",
        "faults": "kill",
        "replicas": 3,
        "tick_ms": 5,
        "slow_pass_ms": 20,
    }
    out = [f"{k}={d.get(k)!r}" for k, v in want.items() if d.get(k) != v]
    ab = d.get("ab") or {}
    if (ab.get("run"), ab.get("block"), ab.get("arm")) != (run, block, arm):
        out.append(f"ab={ab}")
    if not ab.get("host") or not ab.get("gh_run_id"):
        out.append("ab stamp names no host or run id")
    fos = d.get("failovers") or []
    kd = d.get("kill_detail") or []
    if len(d.get("kills") or []) != KILLS or len(fos) != KILLS or len(kd) != KILLS:
        out.append(f"kills={len(d.get('kills') or [])} failovers={len(fos)} detail={len(kd)}")
    bad = [
        f.get("kill")
        for f in fos
        if f.get("error")
        or f.get("failover_ms") is None
        or f.get("term_before") is None
        or f.get("term_after") is None
        or f.get("t_kill_ns") is None
    ]
    if bad:
        out.append(f"kills without a timed failover: {bad[:5]}")
    return out


def runner_problems(blocks: dict, probes: dict, run: int) -> dict[int, list[str]]:
    """Addendum: the runner's blocks name one CPU model, and its probe file (when there
    is one) is this runner's: start line stamped with this matrix run, the blocks' host
    and run id, and their CPU model. Problems per block of the runner."""
    ds = {b: blocks.get((run, b)) for b in range(BLOCKS)}
    present = {b: d for b, d in ds.items() if d is not None}
    models = {d.get("cpu_model") for d in present.values()}
    out: dict[int, list[str]] = {b: [] for b in present}
    if len(models) != 1 or None in models:
        for b in present:
            out[b].append(f"runner {run}: blocks name CPU models {sorted(map(str, models))}")
    lines = probes.get(run)
    if lines is None:
        return out
    start = lines[0] if lines and lines[0].get("type") == "start" else None
    for b, d in present.items():
        ab = d.get("ab") or {}
        if start is None:
            out[b].append(f"runner {run}: probe has no start line")
        elif (
            start.get("matrix_run") != run
            or start.get("host") != ab.get("host")
            or start.get("gh_run_id") != ab.get("gh_run_id")
            or start.get("cpu_model") != d.get("cpu_model")
        ):
            out[b].append(
                f"runner {run}: probe is not this runner's"
                f" ({start.get('matrix_run')}, {start.get('host')}, {start.get('gh_run_id')},"
                f" {start.get('cpu_model')})"
            )
    return out


def logs_ok(c: dict) -> bool:
    return bool(
        c.get("inputs_identical_across_replicas")
        and c.get("events_identical_across_replicas")
        and c.get("logs_replay_identically") is True
        and not (c.get("history_gaps") or {}).get("inputs")
        and not (c.get("history_gaps") or {}).get("events")
    )


def elections(fos: list[dict]) -> dict:
    """As exchange_sdk.chaos.extra_elections, inside one block (each block is a fresh
    group, so nothing is counted across blocks), and the block's term span."""
    fos = [f for f in fos if f.get("term_after") is not None and f.get("term_before") is not None]
    between = sum(
        max(0, b["term_before"] - a["term_after"]) for a, b in zip(fos, fos[1:], strict=False)
    )
    within = sum(max(0, f["term_after"] - f["term_before"] - 1) for f in fos)
    span = fos[-1]["term_after"] - fos[0]["term_before"] if fos else 0
    return {"between_kills": between, "within_failovers": within, "term_span": span}


# -- the probe -----------------------------------------------------------------------


def probe_intervals(lines: list[dict], kind: str) -> list[tuple[int, int]]:
    """(start, end) of probe syncs (kind 'sync') or late wake-ups (kind 'late') of
    STALL_US or more."""
    key = "d_ns" if kind == "sync" else "late_ns"
    return [
        (x["t_ns"], x["t_ns"] + x[key])
        for x in lines
        if x.get("type") == kind and x.get(key, 0) >= STALL_US * 1000
    ]


def probe_covers(lines: list[dict] | None, lo_ns: int, hi_ns: int) -> bool:
    """The probe ran over [lo, hi]: started before lo, still writing after hi, and never
    silent for PROBE_GAP_MAX_NS in between (a sync or late line covers its own span)."""
    if not lines or lines[0].get("type") != "start" or lines[0]["t_ns"] > lo_ns:
        return False
    spans = []
    for x in lines:
        t = x.get("t_ns")
        if t is None:
            continue
        end = t + (x.get("d_ns") or x.get("late_ns") or 0)
        spans.append((t, end))
    spans.sort()
    reach = spans[0][1]
    for a, b in spans[1:]:
        # a silent stretch [reach, a] that reaches into [lo, hi]
        if a - reach > PROBE_GAP_MAX_NS and a > lo_ns and reach < hi_ns:
            return False
        reach = max(reach, b)
    return reach >= hi_ns


def overlaps(iv: list[tuple[int, int]], lo: int, hi: int) -> bool:
    return any(a < hi and b > lo for a, b in iv)


# -- one slow kill -------------------------------------------------------------------


def disk_pass(p: dict) -> bool:
    disk = sum(p.get(k, 0) for k in DISK_PARTS)
    return p["pass_us"] >= STALL_US and 2 * disk >= p["pass_us"] and 2 * p["cpu_us"] < disk


def cpu_pass(p: dict) -> bool:
    return p["pass_us"] >= STALL_US and 2 * p["cpu_us"] >= p["pass_us"]


def overlaps_ms(p: dict, lo_ms: float, hi_ms: float) -> bool:
    """The pass (t_ms from the kill, pass_us long) overlaps [lo_ms, hi_ms]."""
    return p["t_ms"] + p["pass_us"] / 1000 >= lo_ms and p["t_ms"] <= hi_ms


def classify(f: dict, kd: dict, syncs: list, lates: list) -> dict:
    """One kill's evidence and class. The window is the failover itself, [kill, kill +
    failover]: a stall there delays it, a stall elsewhere mostly does not.

    disk: (a) a surviving replica logged a disk-bound slow pass (20 ms or more, disk parts
    at least half of it, thread CPU under half of them) overlapping the window; or (b) a
    probe sync of 20 ms or more overlaps the window; or (c) a survivor's election timeout
    at the kill was stretched (over 17 ticks) and that survivor logged a disk-bound pass
    in the 500 ms before the kill (the adaptive rule stretches after a wide pass).
    cpu: no disk evidence, and a survivor pass of 20 ms or more at least half on CPU, or
    a probe wake-up 20 ms or more late, overlapping the window.
    top: neither, and every survivor that started a pre-vote round started exactly one,
    fired at a drawn timeout of 15 to 17 ticks, with no refusal, no stretched timeout at
    the kill and at most 3 dropped ticks (15 ms: under the 20 ms threshold, so no stall
    the instruments see). Otherwise unexplained.
    unclassified (addendum): a surviving replica's trace is missing (the chaos tool records
    None when a replica's Info does not answer in 0.2 s). Such a kill is never disk or
    top evidence; it counts against M1's allowance with cpu and unexplained."""
    fo = f["failover_ms"]
    lo = f["t_kill_ns"]
    hi = f["t_kill_ns"] + int(fo * 1e6)
    killed = str(kd.get("killed", f.get("killed")))
    survivors = kd.get("survivors") or {}
    traces = [t for r, t in survivors.items() if r != killed]
    if len(traces) != SURVIVORS or any(t is None for t in traces):
        return {
            "kill": f["kill"],
            "failover_ms": fo,
            "election_ms": f.get("election_ms"),
            "class": "unclassified",
            "disk_by_pass": False,
            "disk_by_probe": False,
            "probe_stall_past_90ms": False,
            "survivors": kd.get("survivors"),
        }
    by_survivor = {r: ps for r, ps in (kd.get("slow_passes") or {}).items() if r != killed}
    during = [p for ps in by_survivor.values() for p in ps if overlaps_ms(p, 0.0, fo)]
    stretched_after_disk = any(
        (survivors.get(r) or {}).get("timeout_ticks_at_kill", 0) > TOP_TICKS[1]
        and any(disk_pass(p) and overlaps_ms(p, -WINDOW_BEFORE_MS, 0.0) for p in ps)
        for r, ps in by_survivor.items()
    )
    disk_by_pass = any(disk_pass(p) for p in during) or stretched_after_disk
    disk_by_probe = overlaps(syncs, lo, hi)
    past_90 = overlaps(syncs, f["t_kill_ns"] + 90_000_000, hi)
    sv = traces
    fired = [s["fired_timeout_ticks"] for s in sv if s.get("pre_vote_rounds", 0) > 0]
    top = (
        bool(fired)
        and all(s.get("pre_vote_rounds", 0) <= 1 and not s.get("refused_leader_alive") for s in sv)
        and all(s.get("timeout_ticks_at_kill", 0) <= TOP_TICKS[1] for s in sv)
        and all(s.get("dropped_ticks", 0) <= TOP_DROPPED_MAX for s in sv)
        and TOP_TICKS[0] <= min(fired)
        and max(fired) <= TOP_TICKS[1]
    )
    if disk_by_pass or disk_by_probe:
        cls = "disk"
    elif any(cpu_pass(p) for p in during) or overlaps(lates, lo, hi):
        cls = "cpu"
    elif top:
        cls = "top"
    else:
        cls = "unexplained"
    return {
        "kill": f["kill"],
        "failover_ms": fo,
        "election_ms": f.get("election_ms"),
        "class": cls,
        "disk_by_pass": disk_by_pass,
        "disk_by_probe": disk_by_probe,
        "probe_stall_past_90ms": past_90,
        "survivors": kd.get("survivors"),
    }


# -- the score -----------------------------------------------------------------------


def score(blocks: dict, probes: dict, files: list[str], run: str, commit: str) -> dict:
    per_block = {}
    of_runner = {r: runner_problems(blocks, probes, r) for r in range(RUNNERS)}
    for (r, b), d in sorted(blocks.items()):
        arm = ORDER[r % 2][b]
        probs = block_problems(d, r, b, commit) + of_runner.get(r, {}).get(b, [])
        if d is not None and str((d.get("ab") or {}).get("gh_run_id")) != str(run):
            probs.append(f"ab run id is not the scored run {run}")  # addendum 2
        fos = (d or {}).get("failovers") or []
        kds = (d or {}).get("kill_detail") or []
        c = (d or {}).get("check") or {}
        timed = [f["failover_ms"] for f in fos if f.get("failover_ms") is not None]
        lines = probes.get(r)
        t_kills = [f["t_kill_ns"] for f in fos if f.get("t_kill_ns") is not None]
        covered = bool(t_kills) and probe_covers(
            lines,
            min(t_kills) - int(WINDOW_BEFORE_MS * 1e6),
            max(t_kills) + int(max(timed or [0]) * 1e6),
        )
        syncs = probe_intervals(lines or [], "sync")
        lates = probe_intervals(lines or [], "late")
        kd_by_kill = {k.get("kill"): k for k in kds}
        judged = [
            classify(f, kd_by_kill.get(f["kill"], {}), syncs, lates)
            for f in fos
            if f.get("failover_ms") is not None and f.get("t_kill_ns") is not None
        ]
        slow = [k for k in judged if k["failover_ms"] >= BOUND_MS]
        fast = [k for k in judged if k["failover_ms"] < BOUND_MS]
        per_block[f"{r}-{b}"] = {
            "run": r,
            "block": b,
            "arm": arm,
            "pair": b // 2,
            "pair_order": f"{ORDER[r % 2][2 * (b // 2)]}_first",
            "problems": probs,
            "cpu_model": (d or {}).get("cpu_model"),
            "kills": len(timed),
            "failover_median_ms": round(statistics.median(timed), 1) if timed else None,
            "failover_p99_ms": round(statistics.quantiles(timed, n=100)[98], 1)
            if len(timed) > 1
            else None,
            "failover_max_ms": max(timed) if timed else None,
            "over_100ms": sum(x >= BOUND_MS for x in timed),
            "acknowledged": c.get("acknowledged"),
            "lost_acknowledged": c.get("lost_acknowledged"),
            "duplicate_accepts": c.get("duplicate_accepts"),
            "reordered_acknowledged": c.get("reordered_acknowledged"),
            "logs_ok": logs_ok(c),
            "rc": ((d or {}).get("ab") or {}).get("rc"),
            "probe_covers_block": covered,
            "fast_kills_judged": len(fast),
            "fast_kills_with_disk_evidence": sum(k["class"] == "disk" for k in fast),
            **elections(fos),
            "slow_kills": slow,
        }

    runners = {}
    for r in range(RUNNERS):
        lines = probes.get(r) or []
        start = lines[0] if lines and lines[0].get("type") == "start" else {}
        stop = [x for x in lines if x.get("type") == "stop"]
        runners[str(r)] = {
            "order": list(ORDER[r % 2]),
            "cpu_model": start.get("cpu_model"),
            "nproc": start.get("nproc"),
            "mount": start.get("mount"),
            "disk_model": start.get("disk_model"),
            "probe_syncs": (stop[-1] if stop else {}).get("syncs"),
            "probe_syncs_over_20ms": len(probe_intervals(lines, "sync")),
            "probe_wakeups_over_20ms_late": len(probe_intervals(lines, "late")),
        }

    arms = {}
    for arm in ARMS:
        bs = [x for x in per_block.values() if x["arm"] == arm]
        slow = [k for x in bs for k in x["slow_kills"]]
        n_over = sum(x["over_100ms"] for x in bs)
        kills = sum(x["kills"] for x in bs)
        between = sum(x["between_kills"] for x in bs)
        within = sum(x["within_failovers"] for x in bs)
        span = sum(x["term_span"] for x in bs)
        timed = [
            f["failover_ms"]
            for (r, b), d in blocks.items()
            if d and ORDER[r % 2][b] == arm
            for f in d.get("failovers") or []
            if f.get("failover_ms") is not None
        ]
        classes = {c: sum(k["class"] == c for k in slow) for c in CLASSES}
        complete = len(bs) == RUNNERS * 2 and all(not x["problems"] for x in bs)
        by_order = {}
        for o in ("sync_first", "async_first"):
            ob = [x for x in bs if x["pair_order"] == o]
            by_order[o] = {
                "over_100ms": sum(x["over_100ms"] for x in ob),
                "extra_elections": sum(x["between_kills"] + x["within_failovers"] for x in ob),
                "kills": sum(x["kills"] for x in ob),
            }
        not_top = [k for k in slow if k["class"] != "top"]
        arms[arm] = {
            "complete": complete,
            "kills": kills,
            "over_100ms": n_over,
            "under_100ms": kills - n_over,
            "failover_median_ms": round(statistics.median(timed), 1) if timed else None,
            "failover_p99_ms": round(statistics.quantiles(timed, n=100)[98], 1)
            if len(timed) > 1
            else None,
            "failover_max_ms": max(timed) if timed else None,
            "acknowledged": sum(x["acknowledged"] or 0 for x in bs),
            "between_kills": between,
            "within_failovers": within,
            "terms_per_kill": round(span / kills, 4) if kills else None,
            "slow_classes": classes,
            "slow_not_top": len(not_top),
            "slow_not_top_with_probe_stall": sum(k["disk_by_probe"] for k in not_top),
            "probe_stall_past_90ms": sum(k["probe_stall_past_90ms"] for k in slow),
            "probe_covers_every_block": all(x["probe_covers_block"] for x in bs),
            "fast_kills_judged": sum(x["fast_kills_judged"] for x in bs),
            "fast_kills_with_disk_evidence": sum(x["fast_kills_with_disk_evidence"] for x in bs),
            "by_order": by_order,
            "by_runner": {
                str(r): {
                    "over_100ms": sum(x["over_100ms"] for x in bs if x["run"] == r),
                    "between_kills": sum(x["between_kills"] for x in bs if x["run"] == r),
                    "within_failovers": sum(x["within_failovers"] for x in bs if x["run"] == r),
                }
                for r in range(RUNNERS)
            },
        }

    claims: dict[str, dict] = {}

    def claim(name: str, held: bool | None, figure, **extra) -> None:
        claims[name] = {"held": held, "figure": figure, **extra}

    for arm in ARMS:
        a = arms[arm]
        bs = [x for x in per_block.values() if x["arm"] == arm]
        n = len(bs) == RUNNERS * 2
        claim(f"{arm}_R1_three_runners_1000_kills_complete", a["complete"], a["kills"])
        claim(
            f"{arm}_R2_every_failover_under_100ms",
            a["complete"] and a["over_100ms"] == 0,
            a["under_100ms"],
        )
        claim(
            f"{arm}_R3_none_lost_or_accepted_twice",
            n and all(x["lost_acknowledged"] == 0 and x["duplicate_accepts"] == 0 for x in bs),
            [x["lost_acknowledged"] for x in bs] + [x["duplicate_accepts"] for x in bs],
        )
        claim(
            f"{arm}_R4_none_reordered",
            n and all(x["reordered_acknowledged"] == 0 for x in bs),
            [x["reordered_acknowledged"] for x in bs],
        )
        claim(
            f"{arm}_R5_logs_identical_and_replayed",
            n and all(x["logs_ok"] for x in bs),
            None,
        )
        claim(
            f"{arm}_E1_between_kill_elections_no_worse",
            a["complete"] and a["between_kills"] <= E_BETWEEN_MAX,
            a["between_kills"],
        )
        claim(
            f"{arm}_E2_within_failover_elections_no_worse",
            a["complete"] and a["within_failovers"] <= E_WITHIN_MAX,
            a["within_failovers"],
        )
        claim(
            f"{arm}_E3_terms_per_kill_no_worse",
            a["complete"]
            and a["terms_per_kill"] is not None
            and a["terms_per_kill"] <= E_TERMS_PER_KILL_MAX,
            a["terms_per_kill"],
        )
        lo, hi = BAND_OVER[arm]
        claim(
            f"{arm}_B_over_100ms_in_band",
            a["complete"] and lo <= a["over_100ms"] <= hi,
            a["over_100ms"],
        )
        other = (
            a["slow_classes"]["cpu"]
            + a["slow_classes"]["unexplained"]
            + a["slow_classes"]["unclassified"]
        )
        claim(
            f"{arm}_M1_slow_kills_are_disk_or_top",
            a["complete"]
            and a["probe_covers_every_block"]
            and other <= other_allowed(a["over_100ms"]),
            {"other": other, "allowed": other_allowed(a["over_100ms"])},
        )
        # M3: the disk evidence is specific to slow kills, not there by chance: the share
        # of slow kills with it is at least SPECIFIC_X times the share of the others,
        # compared in integers (slow_disk / slow >= X * fast_disk / fast). Addendum: with
        # no disk evidence in either group it holds vacuously, flagged `vacuous`.
        sd, sn = a["slow_classes"]["disk"], a["over_100ms"]
        fd, fn = a["fast_kills_with_disk_evidence"], a["fast_kills_judged"]
        fig = {
            "slow_share": round(sd / max(1, sn), 3),
            "fast_share": round(fd / max(1, fn), 4),
            "slow": [sd, sn],
            "fast": [fd, fn],
        }
        if a["complete"] and sn >= SPECIFIC_MIN:
            claim(
                f"{arm}_M3_disk_evidence_is_specific",
                a["probe_covers_every_block"] and sd * fn >= SPECIFIC_X * fd * sn,
                fig,
                vacuous=sd == 0 and fd == 0,
            )
        else:
            claim(f"{arm}_M3_disk_evidence_is_specific", None, fig, vacuous=False)

    s, y = arms["sync"], arms["async"]
    both = s["complete"] and y["complete"]
    ex = {
        o: (y["by_order"][o]["extra_elections"], s["by_order"][o]["extra_elections"])
        for o in y["by_order"]
    }
    claim(
        "E4_async_elects_no_more_than_sync",
        both
        and y["between_kills"] + y["within_failovers"] <= s["between_kills"] + s["within_failovers"]
        and all(a <= b + PAIR_SLACK for a, b in ex.values()),
        ex,
    )
    ov = {
        o: (y["by_order"][o]["over_100ms"], s["by_order"][o]["over_100ms"]) for o in y["by_order"]
    }
    claim(
        "P1_async_fewer_slow_kills_in_each_order",
        both and y["over_100ms"] < s["over_100ms"] and all(a <= b for a, b in ov.values()),
        ov,
    )
    if both and s["over_100ms"] >= RATIO_MIN:
        ratio = round(y["over_100ms"] / s["over_100ms"], 3)
        claim(
            "B3_async_to_sync_ratio_in_band",
            RATIO_BAND[0] <= ratio <= RATIO_BAND[1],
            ratio,
        )
    else:
        claim("B3_async_to_sync_ratio_in_band", None, "void: sync under the minimum")
    if both and y["slow_not_top"] >= FLOOR_MIN:
        claim(
            "M2_async_floor_is_the_disk",
            y["probe_covers_every_block"]
            and 2 * y["slow_not_top_with_probe_stall"] >= y["slow_not_top"],
            [y["slow_not_top_with_probe_stall"], y["slow_not_top"]],
        )
    else:
        claim("M2_async_floor_is_the_disk", None, "void: too few async slow kills")

    row = {arm: all(claims[f"{arm}_R{i}_{n}"]["held"] for i, n in ROW_CLAIMS) for arm in ARMS}
    res = {
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "files": files,
        "baseline": BASELINE,
        "bounds": {
            "between_kills": E_BETWEEN_MAX,
            "within_failovers": E_WITHIN_MAX,
            "terms_per_kill": E_TERMS_PER_KILL_MAX,
            "pair_slack": PAIR_SLACK,
            "band_over_100ms": BAND_OVER,
            "ratio_band": RATIO_BAND,
        },
        "runners": runners,
        "arms": arms,
        "claims": claims,
        "row_met": row,
        "blocks": per_block,
    }
    return _plain(res)


def _plain(x):
    """As JSON would give it back (tuples become lists), so check compares like with like."""
    return json.loads(json.dumps(x))


ROW_CLAIMS = [
    (1, "three_runners_1000_kills_complete"),
    (2, "every_failover_under_100ms"),
    (3, "none_lost_or_accepted_twice"),
    (4, "none_reordered"),
    (5, "logs_identical_and_replayed"),
]


def files_of(d: Path) -> list[str]:
    return sorted(p.name for p in d.iterdir() if p.name.startswith("kills-ab-"))


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] == "check":
        out = json.loads(Path(argv[1]).read_text())
        d = REPO / out["dir"]
        blocks, probes = load_dir(d)
        again = score(blocks, probes, files_of(d), out["run"], out["commit"])
        again["dir"] = out["dir"]
        if again != out:
            print("MISMATCH: the score does not recompute from its run files")
            return 1
        print("ok")
        return 0
    if len(argv) == 7 and argv[0] == "build" and argv[2] == "--run" and argv[4] == "--commit":
        out_path, run, commit, d = argv[1], argv[3], argv[5], Path(argv[6]).resolve()
        blocks, probes = load_dir(d)
        res = score(blocks, probes, files_of(d), run, commit)
        try:
            res["dir"] = str(d.relative_to(REPO))
        except ValueError:
            res["dir"] = str(d)
        Path(out_path).write_text(json.dumps(res, indent=1) + "\n")
        print(json.dumps({"row_met": res["row_met"], "claims": res["claims"]}, indent=1))
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
