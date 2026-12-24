#!/usr/bin/env python3
"""Scores the v2-vs-v1 Raft files A/B (bench/predictions/2026-12-23-raft-files-ab.md).

  raft_files_ab_score.py build OUT.json --commit SHA DIR [DIR ...]
  raft_files_ab_score.py check OUT.json

Each DIR is one offload dispatch at SHA, in dispatch order: the artifact directory
`offload wait` downloads (offload.json, offload.log, and gate.json or
raft-files-ab.json), plus run.json, `gh api repos/Savi-Swar/offload/actions/runs/ID`
saved there after the run ended. `build` keeps what the claims read (per dispatch: its
class, the API record, gate.json, offload.json, the log's gate/harness/rc lines; for a
scored dispatch the raw result whole), adds the summaries and verdicts, and writes OUT.
`check` recomputes every class, summary and verdict from what OUT keeps and exits 1 if
any differs.

Dispatch classes, from the log: "gated_out" (the job's NVMe gate refused the runner:
gate.json says skipped, no "harness: start"), "infra" (no gate.json and no "harness:
start": a failure before the harness, replaceable; a cancelled or never-started run
may have no offload.json or offload.log) and "scored" (the log has "harness: start",
whatever came after). A gate.json beside a raw file is "malformed", whatever the log
says. The scored runners are the first RUNNERS scored dispatches; there must be exactly
RUNNERS of them, within MAX_DISPATCHES dispatches.
`by_cpu` repeats the figures for each CPU model's runners: description, never scored.
`slow_per_1000_orders` is each counted slow pass per 1,000 acknowledged orders of its phase,
per arm order and arm (also in `by_cpu`): description, never scored. The count rules use the
fixed-time counts; this shows how much of a count is load (more orders, more appends).

The gate: every dispatch's run.json is a readable object with id = the run, run_attempt
1, path and head_branch the offload workflow's, and a display title naming
Savi-Swar/exchange-engine@SHA; the ids rise strictly in the order given; offload.json's
commit is SHA (an infra dispatch may have none). Every scored runner's log ends
"--- rc=0" and its raw result is complete (partial false), at SHA, with the run's id,
the scored arguments, the ABBA order, a CPU model recorded (any CPU: the gate is the
disk) and a work disk model naming NVME_MODEL, and every block summarizes. Anything
else makes every claim false. A missing, truncated or mistyped field never crashes the
scorer: it fails the gate (a runner's structure) or its claim (a figure). Standard
library only; tested by tools/tests/test_raft_files_ab_score.py.
"""

from __future__ import annotations

import json
import math
import re
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-23-raft-files-ab.md"
RUNNERS = 3
MAX_DISPATCHES = 12
NVME_MODEL = "MSFT NVMe Accelerator"
SCORED_ARGS = {
    "cycles": 2,
    "steady_s": 30.0,
    "rewrite_s": 15.0,
    "kills": 50,
    "slow_pass_ms": 20.0,
    "seed": 20261223,
}
ORDER = ["v1", "v2", "v2", "v1", "v1", "v2", "v2", "v1"]
# Pairs of blocks by which arm ran first: (v1 block, v2 block).
PAIRS = {"v1_first": [(0, 1), (4, 5)], "v2_first": [(3, 2), (7, 6)]}
RUN_META = {
    "run_attempt": 1,
    "path": ".github/workflows/run.yml",
    "head_branch": "main",
}
SHA40 = re.compile(r"[0-9a-f]{40}")
RC_ZERO = re.compile(r"--- rc=0(\s|$)")

SLOW_US = 20_000  # a slow pass: pass_us at least this (the harness logs from 20 ms)
FAILOVER_SLOW_MS = 100.0  # at or over it: not "under 100 ms" (the failover row's bound)
APPEND_PARTS = ("append_us", "extend_us")
NOT_PARTS = ("late_us", "pass_us", "cpu_us", "other_us")

# ---- bounds (the prediction states each one; the tests pin them) ------------------
# Ratios are v2 / v1: the geometric mean of the pair ratios of one order over every
# runner (RUNNERS x 2 pairs), and each order must meet the bound.
# Each band: the 5th to 95th percentile of the simulated per-order statistic, both orders
# together, from band runs B1 to B3 at the fixed code (raft_files_ab_power.py), rounded
# outward to 0.05.
STEADY_APPEND_MEAN = (0.35, 0.60)  # claim A1
REWRITE_APPEND_MEAN = (0.35, 0.85)  # claim A3
STEADY_ORDERS = (1.35, 1.70)  # claim T1
REWRITE_ORDERS = (1.10, 1.75)  # claim T2
REWRITE_MEAN = (0.30, 0.60)  # claim R1
FAILOVER_MEDIAN = (0.95, 1.05)  # claim F1
# Net-win margins (the decision rule), in each order and in both load phases: append
# mean at most NW_APPEND_MEAN_MAX, orders acknowledged at least NW_ORDERS_MIN (one call
# in flight: the inverse of the mean order latency), failover median at most
# NW_FAILOVER_MEDIAN_MAX, and the tail counts no worse.
NW_APPEND_MEAN_MAX = 1.10
NW_ORDERS_MIN = 0.91  # 1 / 1.10, rounded down
NW_FAILOVER_MEDIAN_MAX = 1.05
NW_COUNT_SLACK = 3  # a tail count may rise by max(this, half of v1's) per order
# A gain, on whole-loop or client totals only (never one stage, whose time could have
# moved into another): orders at least GAIN_ORDERS, a failover-median ratio at most
# GAIN_RATIO, or a tail count of every slow pass or of failovers halved from GAIN_MIN.
GAIN_ORDERS = 1.25
GAIN_RATIO = 0.80
GAIN_MIN = 4
ANY_PART = None  # slow_count: a pass of any largest part

CLAIMS = (
    "S_safety",
    "A1_steady_append_mean_ratio_in_band",
    "A2_steady_append_slow_passes_no_worse",
    "A3_rewrite_phase_append_mean_ratio_in_band",
    "T1_steady_orders_ratio_in_band",
    "T2_rewrite_phase_orders_ratio_in_band",
    "R1_rewrite_mean_ratio_in_band",
    "R2_rewrite_slow_passes_no_worse",
    "F1_failover_median_ratio_in_band",
    "F2_failover_over_100ms_no_worse",
    "NW_net_win",
)


class Bad(Exception):
    """A malformed input: the caller turns it into a false gate or claim."""


# ---- reading ------------------------------------------------------------------------


def read_json(p: Path) -> dict | None:
    """A JSON object, or None for a missing, empty, truncated or non-object file."""
    try:
        x = json.loads(p.read_text())
    except (OSError, ValueError):
        return None
    return x if isinstance(x, dict) else None


def log_lines(p: Path) -> list[str]:
    """The log lines the class reads: the gate's, the harness start and the rc."""
    try:
        text = p.read_text(errors="replace")
    except OSError:
        return []
    keep = ("gate: ", "harness: start", "--- rc=")
    return [ln for ln in text.splitlines() if ln.startswith(keep)]


def dispatch_class(lines: list[str], gate: dict | None, raw: dict | None) -> str:
    if gate is not None and raw is not None:
        return "malformed"  # the job writes gate.json only when it exits before the harness
    if any(ln.startswith("harness: start") for ln in lines):
        return "scored"
    if gate is not None and gate.get("gate") == "skipped":
        return "gated_out"
    if gate is None and raw is None:
        return "infra"
    return "malformed"


def collect(dirs: list[Path]) -> list[dict]:
    out = []
    for d in dirs:
        gate = read_json(d / "gate.json")
        raw = read_json(d / "raft-files-ab.json")
        lines = log_lines(d / "offload.log")
        out.append(
            {
                "dir": d.name,
                "run_meta": read_json(d / "run.json"),
                "offload": read_json(d / "offload.json"),
                "gate": gate,
                "log_lines": lines,
                "raw": raw,
            }
        )
    return out


# ---- per-block figures ----------------------------------------------------------------


def num(x, kind=(int, float)) -> float:
    if isinstance(x, bool) or not isinstance(x, kind):
        raise Bad(f"not a number: {x!r}")
    return x


def stage(rep: dict, name: str) -> dict:
    s = rep.get("stages")
    if not isinstance(s, dict):
        raise Bad("no stages")
    x = s.get(name)
    if not isinstance(x, dict):
        raise Bad(f"no stage {name}")
    h = x.get("hist")
    if not isinstance(h, list) or not h:
        raise Bad(f"stage {name}: no hist")
    for c in h:
        num(c, int)
    num(x.get("count"), int)
    num(x.get("sum_ns"), int)
    if sum(h) != x["count"]:
        raise Bad(f"stage {name}: hist sums to {sum(h)}, count {x['count']}")
    return x


def pooled(reps: list[dict], name: str) -> dict:
    """One stage over every replica of a phase: count, sum and histogram added."""
    ss = [stage(r, name) for r in reps]
    n = len(ss[0]["hist"])
    if any(len(s["hist"]) != n for s in ss):
        raise Bad(f"stage {name}: histograms of different lengths")
    return {
        "count": sum(s["count"] for s in ss),
        "sum_ns": sum(s["sum_ns"] for s in ss),
        "hist": [sum(s["hist"][b] for s in ss) for b in range(n)],
    }


def quantile_us(hist: list[int], q: float) -> int | None:
    """The upper edge (us) of the bucket that holds the q-quantile (bucket 0 is under
    1 us, bucket b is [2^(b-1), 2^b) us: raft/stage_stats.h)."""
    n = sum(hist)
    if n == 0:
        return None
    need, seen = math.ceil(q * n), 0
    for b, c in enumerate(hist):
        seen += c
        if seen >= need:
            return 1 << b
    raise AssertionError("unreachable")


def stage_figures(st: dict) -> dict:
    n = st["count"]
    return {
        "n": n,
        "mean_us": round(st["sum_ns"] / n / 1000, 3) if n else None,
        "p50_us": quantile_us(st["hist"], 0.5),
        "p99_us": quantile_us(st["hist"], 0.99),
    }


def dominant(p: dict) -> str:
    """The largest named part of a slow pass (ties: the first name in sorted order)."""
    parts = sorted((k, num(v)) for k, v in p.items() if k.endswith("_us") and k not in NOT_PARTS)
    if not parts:
        raise Bad("a slow pass with no parts")
    best = parts[0]
    for k, v in parts[1:]:
        if v > best[1]:
            best = (k, v)
    return best[0]


def slow_count(passes, parts: tuple[str, ...] | None, t_from: int | None) -> int:
    """Passes of SLOW_US or more whose largest part is one of `parts` (ANY_PART: any),
    woken at or after t_from (None: every pass)."""
    if not isinstance(passes, list):
        raise Bad("slow passes not a list")
    n = 0
    for p in passes:
        if not isinstance(p, dict):
            raise Bad("a slow pass not an object")
        if num(p.get("pass_us"), int) < SLOW_US:
            continue
        if t_from is not None and num(p.get("t_ns"), int) < t_from:
            continue
        largest = dominant(p)  # raises Bad on a pass with no parts, whatever `parts` is
        if parts is ANY_PART or largest in parts:
            n += 1
    return n


def load_phase(ph) -> dict:
    if not isinstance(ph, dict) or "error" in ph:
        raise Bad("load phase missing or failed")
    reps = ph.get("replicas")
    if not isinstance(reps, list) or len(reps) != 3 or not all(isinstance(r, dict) for r in reps):
        raise Bad("load phase: not 3 replicas")
    if num(ph.get("acked"), int) <= 0:
        raise Bad("load phase: nothing acknowledged")
    t0 = num(ph.get("t_load_ns"), int)
    return {
        "acked": ph["acked"],
        "append": stage_figures(pooled(reps, "append")),
        "rewrite": stage_figures(pooled(reps, "rewrite")),
        "append_slow": sum(slow_count(r.get("slow_passes"), APPEND_PARTS, t0) for r in reps),
        "rewrite_slow": sum(slow_count(r.get("slow_passes"), ("rewrite_us",), t0) for r in reps),
        "slow_all": sum(slow_count(r.get("slow_passes"), ANY_PART, t0) for r in reps),
        "dropped_ticks": sum(num(r.get("dropped_ticks"), int) for r in reps),
    }


def median(xs: list[float]) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    m = len(s) // 2
    return s[m] if len(s) % 2 else (s[m - 1] + s[m]) / 2


SAFE_ZERO = ("lost_acknowledged", "duplicate_accepts", "reordered_acknowledged")
SAFE_TRUE = (
    "inputs_identical_across_replicas",
    "events_identical_across_replicas",
    "logs_replay_identically",
)


def failover_phase(ph, kills: int) -> dict:
    """chaos.run's result as the harness keeps it: `kills` is its fault log (one entry
    per kill), `kill_detail` one record per kill with its failover and election ms and
    each survivor's slow passes, `client_ok` the acknowledged calls, `check` the
    verification (failover_ms/election_ms at the top are summaries, not read)."""
    if not isinstance(ph, dict):
        raise Bad("failover phase missing")
    det, chk, log = ph.get("kill_detail"), ph.get("check"), ph.get("kills")
    if not isinstance(det, list) or not isinstance(log, list):
        raise Bad("failover phase: kill_detail or kills missing")
    if not isinstance(chk, dict):
        raise Bad("failover phase: no check")
    fos, els, stall, untimed = [], [], 0, 0
    for k in det:
        if not isinstance(k, dict) or not isinstance(k.get("slow_passes"), dict):
            raise Bad("kill_detail without slow passes")
        if k.get("failover_ms") is None:
            untimed += 1  # a kill with no failover: unsafe, below
        else:
            fos.append(num(k["failover_ms"]))
        if k.get("election_ms") is not None:
            els.append(num(k["election_ms"]))
        if any(slow_count(ps, APPEND_PARTS, None) for ps in k["slow_passes"].values()):
            stall += 1
    gaps = chk.get("history_gaps")
    ok = num(ph.get("client_ok"), int) > 0
    safe = (
        len(log) == kills
        and len(det) == kills
        and untimed == 0
        and ok
        and all(chk.get(k) == 0 for k in SAFE_ZERO)
        and all(chk.get(k) is True for k in SAFE_TRUE)
        and isinstance(gaps, dict)
        and gaps.get("inputs") == []
        and gaps.get("events") == []
    )
    return {
        "kills": len(det),
        "failover_median_ms": median(fos),
        "failover_over_100": sum(1 for x in fos if x >= FAILOVER_SLOW_MS),
        "election_median_ms": median(els),
        "append_stall_kills": stall,
        "safe": safe,
    }


def block_summary(b, i: int) -> dict:
    if not isinstance(b, dict) or b.get("block") != i or b.get("arm") != ORDER[i]:
        raise Bad(f"block {i}: wrong place or arm")
    st = load_phase(b.get("steady"))
    rw = load_phase(b.get("rewrite"))
    fo = failover_phase(b.get("failover"), SCORED_ARGS["kills"])
    return {
        "arm": b["arm"],
        "steady": st,
        "rewrite": rw,
        "failover": fo,
        "safe": fo["safe"],
    }


# ---- the gate -------------------------------------------------------------------------


def run_meta_ok(m, sha: str) -> bool:
    if not isinstance(m, dict) or not isinstance(m.get("id"), int):
        return False
    if any(m.get(k) != v for k, v in RUN_META.items()):
        return False
    t = m.get("display_title")
    return isinstance(t, str) and t.endswith(f"Savi-Swar/exchange-engine@{sha}")


def exited_zero(lines: list[str]) -> bool:
    """The log's offload exit line says rc=0 (no line: the run was cancelled or hung)."""
    rcs = [ln for ln in lines if ln.startswith("--- rc=")]
    return bool(rcs) and all(RC_ZERO.match(ln) for ln in rcs)


def runner_ok(d: dict, sha: str) -> bool:
    raw, m = d["raw"], d["run_meta"]
    if not exited_zero(d["log_lines"]):
        return False
    if not isinstance(raw, dict) or raw.get("partial") is not False:
        return False
    if raw.get("schema") != 1 or raw.get("commit") != sha:
        return False
    if str(raw.get("run_id")) != str(m["id"]) or str(raw.get("run_attempt")) != "1":
        return False
    if raw.get("args") != SCORED_ARGS or raw.get("order") != ORDER:
        return False
    cpu, disk = raw.get("cpu_model"), raw.get("disk_model")
    if not isinstance(cpu, str) or not cpu.strip():
        return False
    if not isinstance(disk, str) or NVME_MODEL not in disk:
        return False
    blocks = raw.get("blocks")
    return isinstance(blocks, list) and len(blocks) == len(ORDER)


def gate(dispatches: list[dict], sha: str) -> tuple[bool, list[str], list[int]]:
    """(ok, every dispatch's class, the indexes of the scored runners)."""
    classes = [dispatch_class(d["log_lines"], d["gate"], d["raw"]) for d in dispatches]
    scored = [i for i, c in enumerate(classes) if c == "scored"]
    ok = bool(SHA40.fullmatch(sha)) and 0 < len(dispatches) <= MAX_DISPATCHES
    ok = ok and "malformed" not in classes and len(scored) == RUNNERS
    for d, c in zip(dispatches, classes, strict=True):
        ok = ok and run_meta_ok(d["run_meta"], sha)
        off = d["offload"]
        if c == "infra" and off is None:
            continue  # a cancelled or never-started run uploads none: run.json's title binds it
        ok = ok and isinstance(off, dict) and off.get("commit") == sha
    ids = [d["run_meta"].get("id") if isinstance(d["run_meta"], dict) else None for d in dispatches]
    ok = ok and all(isinstance(x, int) for x in ids)
    ok = ok and all(a < b for a, b in zip(ids, ids[1:]))  # dispatch order, none listed twice
    ok = ok and all(runner_ok(dispatches[i], sha) for i in scored)
    return ok, classes, scored


# ---- ratios and claims ----------------------------------------------------------------


def geomean(xs: list[float]) -> float | None:
    if not xs or any(x is None or x <= 0 for x in xs):
        return None
    return math.exp(sum(math.log(x) for x in xs) / len(xs))


def get(s: dict, path: str):
    for k in path.split("."):
        s = s[k]
    return s


def ratios(runs: list[list[dict]], path: str) -> dict:
    """Per order: the geometric mean over every runner's pairs of v2 / v1 at `path`."""
    out = {}
    for o, pairs in PAIRS.items():
        xs = []
        for blocks in runs:
            for a, b in pairs:
                v1, v2 = get(blocks[a], path), get(blocks[b], path)
                xs.append(v2 / v1 if v1 and v2 is not None and v1 > 0 else None)
        g = geomean(xs)
        out[o] = round(g, 4) if g is not None else None
    return out


def counts(runs: list[list[dict]], path: str) -> dict:
    """Per order: the count at `path` summed over every runner's v1 and v2 blocks."""
    out = {}
    for o, pairs in PAIRS.items():
        out[o] = {
            "v1": sum(get(blocks[a], path) for blocks in runs for a, _ in pairs),
            "v2": sum(get(blocks[b], path) for blocks in runs for _, b in pairs),
        }
    return out


def in_band(r: dict, band: tuple) -> bool:
    lo, hi = band
    if lo is None or hi is None:
        return False
    return all(v is not None and lo <= v <= hi for v in r.values())


def at_most(r: dict, hi: float) -> bool:
    return all(v is not None and v <= hi for v in r.values())


def at_least(r: dict, lo: float) -> bool:
    return all(v is not None and v >= lo for v in r.values())


def no_worse(c: dict) -> bool:
    return all(x["v2"] <= x["v1"] + max(NW_COUNT_SLACK, x["v1"] / 2) for x in c.values())


def halved(c: dict) -> bool:
    return all(x["v1"] >= GAIN_MIN and x["v2"] <= x["v1"] / 2 for x in c.values())


def figures(runs: list[list[dict]]) -> dict:
    return {
        "steady_append_mean": ratios(runs, "steady.append.mean_us"),
        "steady_append_slow": counts(runs, "steady.append_slow"),
        "steady_orders": ratios(runs, "steady.acked"),
        "steady_slow_all": counts(runs, "steady.slow_all"),
        "rewrite_append_mean": ratios(runs, "rewrite.append.mean_us"),
        "rewrite_append_slow": counts(runs, "rewrite.append_slow"),
        "rewrite_orders": ratios(runs, "rewrite.acked"),
        "rewrite_slow_all": counts(runs, "rewrite.slow_all"),
        "rewrite_mean": ratios(runs, "rewrite.rewrite.mean_us"),
        "rewrite_slow": counts(runs, "rewrite.rewrite_slow"),
        "failover_median": ratios(runs, "failover.failover_median_ms"),
        "failover_over_100": counts(runs, "failover.failover_over_100"),
        "append_stall_kills": counts(runs, "failover.append_stall_kills"),
    }


def slow_per_1000_orders(runs: list[list[dict]]) -> dict:
    """Description only: each counted slow pass per 1,000 acknowledged orders of its phase,
    per order and arm (summed over the runners, as the counts are)."""
    out = {}
    for name, path, phase in (
        ("steady_append_slow", "steady.append_slow", "steady"),
        ("rewrite_append_slow", "rewrite.append_slow", "rewrite"),
        ("rewrite_slow", "rewrite.rewrite_slow", "rewrite"),
    ):
        c, a = counts(runs, path), counts(runs, phase + ".acked")
        out[name] = {
            o: {
                arm: round(1000 * c[o][arm] / a[o][arm], 3) if a[o][arm] else None
                for arm in ("v1", "v2")
            }
            for o in c
        }
    return out


def verdicts(f: dict, safe: bool) -> dict:
    v = {
        "S_safety": safe,
        "A1_steady_append_mean_ratio_in_band": in_band(f["steady_append_mean"], STEADY_APPEND_MEAN),
        "A2_steady_append_slow_passes_no_worse": no_worse(f["steady_append_slow"]),
        "A3_rewrite_phase_append_mean_ratio_in_band": in_band(
            f["rewrite_append_mean"], REWRITE_APPEND_MEAN
        ),
        "T1_steady_orders_ratio_in_band": in_band(f["steady_orders"], STEADY_ORDERS),
        "T2_rewrite_phase_orders_ratio_in_band": in_band(f["rewrite_orders"], REWRITE_ORDERS),
        "R1_rewrite_mean_ratio_in_band": in_band(f["rewrite_mean"], REWRITE_MEAN),
        "R2_rewrite_slow_passes_no_worse": no_worse(f["rewrite_slow"]),
        "F1_failover_median_ratio_in_band": in_band(f["failover_median"], FAILOVER_MEDIAN),
        "F2_failover_over_100ms_no_worse": no_worse(f["failover_over_100"]),
    }
    phases_ok = all(
        at_most(f[f"{ph}_append_mean"], NW_APPEND_MEAN_MAX)
        and at_least(f[f"{ph}_orders"], NW_ORDERS_MIN)
        and no_worse(f[f"{ph}_append_slow"])
        for ph in ("steady", "rewrite")
    )
    failover_ok = (
        at_most(f["failover_median"], NW_FAILOVER_MEDIAN_MAX)
        and no_worse(f["failover_over_100"])
        and no_worse(f["append_stall_kills"])
    )
    gain = (
        at_least(f["steady_orders"], GAIN_ORDERS)
        or at_least(f["rewrite_orders"], GAIN_ORDERS)
        or halved(f["steady_slow_all"])
        or halved(f["rewrite_slow_all"])
        or at_most(f["failover_median"], GAIN_RATIO)
        or halved(f["failover_over_100"])
    )
    v["NW_net_win"] = safe and phases_ok and failover_ok and gain
    return v


def score(dispatches: list[dict], sha: str) -> dict:
    ok, classes, scored = gate(dispatches, sha)
    runs, summaries, why = [], None, None
    if ok:
        try:
            for i in scored:
                blocks = dispatches[i]["raw"]["blocks"]
                runs.append([block_summary(b, j) for j, b in enumerate(blocks)])
            summaries = runs
        except (Bad, KeyError, TypeError, ZeroDivisionError) as e:
            ok, why = False, f"a block does not summarize: {e}"
    figs, by_cpu, per_k, v = None, None, None, dict.fromkeys(CLAIMS, False)
    if ok:
        try:
            figs = figures(runs)
            per_k = slow_per_1000_orders(runs)
            cpus = [dispatches[i]["raw"]["cpu_model"] for i in scored]
            by_cpu = {}
            for c in sorted(set(cpus)):
                mine = [r for r, x in zip(runs, cpus, strict=True) if x == c]
                by_cpu[c] = {
                    "runners": cpus.count(c),
                    "figures": figures(mine),
                    "slow_per_1000_orders": slow_per_1000_orders(mine),
                }
            safe = all(b["safe"] for blocks in runs for b in blocks)
            v = verdicts(figs, safe)
        except (KeyError, TypeError, ZeroDivisionError) as e:
            figs, by_cpu, per_k, why = None, None, None, f"figures failed: {e}"
            v = dict.fromkeys(CLAIMS, False)
    return {
        "gate_ok": ok,
        "gate_why": why,
        "classes": classes,
        "scored": scored,
        "summaries": summaries,
        "figures": figs,
        "by_cpu": by_cpu,
        "slow_per_1000_orders": per_k,
        "verdicts": v,
    }


# ---- CLI ------------------------------------------------------------------------------


def write_atomic(path: Path, obj: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True) + "\n")
    tmp.replace(path)


def build(out: Path, sha: str, dirs: list[Path]) -> int:
    dispatches = collect(dirs)
    res = score(dispatches, sha)
    doc = {"prediction": PREDICTION, "commit": sha, "dispatches": dispatches, **res}
    write_atomic(out, doc)
    print(json.dumps({"gate_ok": res["gate_ok"], "verdicts": res["verdicts"]}, indent=1))
    return 0


def check(path: Path) -> int:
    doc = read_json(path)
    if doc is None or not isinstance(doc.get("dispatches"), list):
        print(f"{path}: not a scored file")
        return 1
    res = score(doc["dispatches"], doc.get("commit") or "")
    bad = [k for k, v in res.items() if doc.get(k) != v]
    if doc.get("prediction") != PREDICTION:
        bad.append("prediction")
    if bad:
        print(f"{path}: differs in {', '.join(bad)}")
        return 1
    print(f"{path}: ok")
    return 0


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "check":
        return check(Path(argv[1]))
    if len(argv) >= 5 and argv[0] == "build" and argv[2] == "--commit":
        return build(Path(argv[1]), argv[3], [Path(d) for d in argv[4:]])
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
