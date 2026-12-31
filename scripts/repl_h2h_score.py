#!/usr/bin/env python3
"""Score the replication head-to-head against etcd (bench/predictions/2026-12-30-repl-h2h-etcd.md).

  repl_h2h_score.py build OUT.json COMMIT DIR [DIR ...]   each scored dispatch's offload folder
                                                          (offload.log and repl-h2h-scored.json),
                                                          in dispatch order
  repl_h2h_score.py check OUT.json [DIR ...]              recompute from the raw records OUT keeps
                                                          (and compare them with the DIRs' files)

Every dispatch at the pin is listed. A dispatch is void for a stated reason about the rig (it
did not finish, its durability check failed, a per-rung check failed on etcd's side, an etcd
member died during a rung, it did not follow the procedure, it was not the pinned etcd or the
frozen flags) and counts against the 8 allowed; every other dispatch is scored, whichever way
it falls. A per-rung correctness check that fails on OUR side, on an attempt that met the
timing rule at any bound, is not a void: the job is scored, and every claim on that arm reads
"not held: ours failed a correctness check". There is no replacement job for it. The series
ends at the first dispatch after which the scored jobs cover 3 CPU models, or at 8
dispatches; a folder after that is refused.

One job gives two ratios per claim, one per run order (the job is a mirror: X Y B | B Y X).
A claim holds when the scored jobs cover 3 CPU models and every run order of every scored job
has a ratio of at least 1.5; it is not held when any run order is under 1.5, has no ratio
(etcd passed the highest rate offered, or every rate it failed was client-limited, so its
capacity is not bounded), or the arm failed a correctness check; otherwise it is not decided
on 3 models.

Everything that has to lean, leans against this repo (scripts/repl_h2h_rules.py): our p99 at
its bucket's upper edge and etcd's at the lower; ours credited what it acknowledged at its
highest passing rate, etcd the larger of the lowest rate it failed above its highest pass
and its own benchmark tool's figure; a client-limited attempt (the client's own send lag
p99 over a tenth of the bound) never passes for ours and never bounds etcd, unless ours
passed a rate at least as high through the same client in the same job. Printed: our rates
round down, etcd's up, ratios down, our latencies up, etcd's down. Claims are judged on the
unrounded values.
"""

from __future__ import annotations

import json
import math
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repl_h2h_rules as R  # noqa: E402

# ---------------------------------------------------------------- pre-registered constants

PREDICTION = "bench/predictions/2026-12-30-repl-h2h-etcd.md"
THRESHOLD = 1.5
MODELS_NEEDED = 3
MAX_DISPATCHES = 8
RUNNER_CPUS = 4
RESULT_NAME = "repl-h2h-scored.json"
OURS_FLAGS = ["--raft-tick-ms", "50", "--symbols", "8", "--raft-fsync-async"]
ETCD_FLAGS = ["--quota-backend-bytes", "8589934592"]
# claim: (our arm, p99 bound in ms). C1 is the primary; the others are secondary claims read
# from the same rungs (the ladder is steered by the 300 ms bound only).
CLAIMS = {
    "C1": (R.OURS_GRPC, 300),
    "S100": (R.OURS_GRPC, 100),
    "S20": (R.OURS_GRPC, 20),
    "C2": (R.OURS_BINARY, 300),
}
PRIMARY = "C1"
HELD, NOT_HELD, NOT_DECIDED = "held", "not held", "not decided on 3 models"
WHERE = "a single 4-vCPU runner, one shared virtual disk, loopback"
LIMITS = "one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines"
SYNC = "fsync on both: an answer waits for a majority of disks"
ARM_WORDS = {
    R.OURS_GRPC: "through the same gRPC client as etcd",
    R.OURS_BINARY: "through its binary order entry, a different client protocol from etcd's gRPC",
}


class Refused(Exception):
    """The inputs are not a series this scorer may score (exit 2)."""


# ---------------------------------------------------------------- rounding against us


def floor_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.floor(x * m + 1e-9) / m


def ceil_to(x: float, digits: int) -> float:
    m = 10**digits
    return math.ceil(x * m - 1e-9) / m


def ratio_text(x: float) -> str:
    return f"{floor_to(x, 2):.2f}"


def ms_up(ns: int) -> str:
    return f"{ceil_to(ns / 1e6, 1):.1f}"


def ms_down(ns: int) -> str:
    return f"{floor_to(ns / 1e6, 1):.1f}"


# ---------------------------------------------------------------- reading a dispatch


def load(d: Path) -> dict:
    """One dispatch's offload folder: the job's raw record (None when it left none) and the
    exit status offload logged for the job's command."""
    found = sorted(d.rglob(RESULT_NAME))
    raw = None
    if len(found) == 1:
        try:
            raw = json.loads(found[0].read_text())
        except ValueError:
            raw = None
    log = d / "offload.log"
    m = (
        re.findall(r"^--- rc=(-?\d+)", log.read_text(errors="replace"), re.M)
        if log.exists()
        else []
    )
    return {"id": d.name, "raw": raw, "rc": int(m[-1]) if m else None, "files": len(found)}


def blocks_of(raw: dict) -> dict[int, list[tuple[int, list[dict]]]]:
    """Each block's rates in the order they were run, with each rate's attempts."""
    out: dict[int, list[tuple[int, list[dict]]]] = {}
    for r in raw["records"]:
        if r.get("kind") != "ladder":
            continue
        rates = out.setdefault(int(r["block"]), [])
        if rates and rates[-1][0] == r["named_rate"]:
            rates[-1][1].append(r)
        else:
            rates.append((r["named_rate"], [r]))
    return out


def attempt_fault(r: dict, system: str, window_s: int) -> str | None:
    """Why one timed attempt is not a record this scorer reads, or None."""
    if "error" in r:
        return "an attempt could not be run"
    c = r.get("client")
    if not isinstance(c, dict) or r.get("system") != system:
        return "an attempt without its client record"
    conns = R.BINARY_CONNS if system == R.OURS_BINARY else R.GRPC_CONNS
    want = {
        "mode": "open",
        "rate": r["named_rate"],
        "warm_s": R.WARM_S,
        "window_s": window_s,
        "drain_s": R.DRAIN_S,
        "cap": r["named_rate"],
        "conns": conns,
        "pacers": R.PACERS,
        "seed": R.SEED,
        "first": 0,
        "offered": r["named_rate"] * window_s,
    }
    if r.get("rate") != r["named_rate"] or any(c.get(k) != v for k, v in want.items()):
        return "an attempt not run as the plan says"
    if sum(n for _, n in c["response_hist"]) != c["acked"]:
        return "a histogram that does not hold its acknowledged requests"
    if c["acked"] + c["errors"] + c["shed"] + c["unanswered"] != c["offered"]:
        return "counts that do not add up"
    if sum(n for _, n in c["send_lag_hist"]) != c["offered"] - c["shed"]:
        return "a send-lag histogram that does not hold its sent requests"
    if "check" not in r or "leader_stable" not in r or "members_alive" not in r:
        return "an attempt without its check"
    return None


def rate_fault(system: str, attempts: list[dict], window_s: int) -> str | None:
    for a in attempts:
        if why := attempt_fault(a, system, window_s):
            return why
    if [a.get("attempt") for a in attempts] != list(range(1, len(attempts) + 1)) or len(
        attempts
    ) > 2:
        return "attempts out of order"
    if (len(attempts) == 2) != R.needs_second(attempts[0], system):
        return "the second-attempt rule was not followed"
    return None


def void_reason(job: dict, dispatch: int, commit: str) -> str | None:
    """Why this dispatch is void, or None: it is scored. Raises Refused for a file that is
    not a scored job of this series at all."""
    raw = job["raw"]
    if raw is None:
        return "no result file"
    if raw.get("stage") != "scored" or raw.get("blind") is not False:
        raise Refused(f"{job['id']}: not a scored job")
    if raw.get("commit") != commit:
        raise Refused(f"{job['id']}: ran commit {raw.get('commit')}, not {commit}")
    if raw.get("dispatch") != dispatch:
        raise Refused(f"{job['id']}: dispatch {raw.get('dispatch')} given as number {dispatch}")
    if raw.get("complete") is not True or job["rc"] != 0:
        return "the job did not finish"
    pins = raw.get("pins", {})
    reported = pins.get("etcd_reported", "")
    if (
        (pins.get("etcd_version"), pins.get("etcd_commit"), pins.get("etcd_sha256"))
        != (R.ETCD_VERSION, R.ETCD_COMMIT, R.ETCD_SHA256)
        or f"etcd Version: {R.ETCD_VERSION[1:]};" not in reported
        or f"Git SHA: {R.ETCD_COMMIT[:7]}" not in reported
    ):
        return "not the pinned etcd"
    if raw.get("flags") != {"ours": OURS_FLAGS, "etcd": ETCD_FLAGS}:
        return "not the frozen flags"
    host = raw.get("host", {})
    if len(host.get("cpu_models") or []) != 1:
        return "no single CPU model"
    if host.get("cpus") != RUNNER_CPUS:
        return "not a 4-vCPU runner"
    order = list(R.block_order(dispatch))
    if raw.get("order") != order:
        return "procedure: block order"
    recs = raw["records"]
    # The durability check, once per system, before anything is timed.
    serial = [r for r in recs if r.get("kind") == "serial"]
    if [(r.get("system"), r.get("durable")) for r in serial] != [
        (R.OURS_GRPC, True),
        (R.ETCD, True),
    ]:
        return "durability check missing"
    for r in serial:
        if "error" in r or r.get("writes") != R.SERIAL_WRITES:
            return "durability check did not run"
        if not R.serial_ok(r["acked"], sum(r["counter_syncs"]), sum(r["strace_syncs"])):
            return f"durability check failed on {'etcd' if r['system'] == R.ETCD else 'ours'}"
    # etcd's own tool, once per half.
    tools = [r for r in recs if r.get("kind") == "tool"]
    if [r.get("pair") for r in tools] != [0, 1]:
        return "etcd's own tool did not run in each half"
    for r in tools:
        v = r.get("requests_per_s")
        if "error" in r or r.get("ok") is not True or not (isinstance(v, (int, float)) and v > 0):
            return "etcd's own tool did not run in each half"
        plan = (r.get("total"), r.get("conns"), r.get("clients"), r.get("key_space"))
        if plan != (R.TOOL_TOTAL, R.TOOL_CONNS, R.TOOL_CLIENTS, R.TOOL_TOTAL):
            return "etcd's own tool not run as the plan says"
    # Every block is the ladder the rule produces from its own attempts.
    blocks = blocks_of(raw)
    if sorted(blocks) != list(range(6)):
        return "procedure: a block is missing"
    passing: dict[str, list[int]] = {s: [] for s in R.ARMS}
    timed: list[tuple[str, dict]] = []
    for b, rates in sorted(blocks.items()):
        system = order[b]
        done: list[tuple[int, bool]] = []
        for rate, attempts in rates:
            if any(a.get("pair") != R.pair_of(b) for a in attempts):
                return "procedure: a block in the wrong half"
            if why := rate_fault(system, attempts, R.WINDOW_S):
                return f"procedure: {why}"
            try:
                expected = R.next_rate(system, done)
            except ValueError:
                return "procedure: not the ladder"
            if expected != rate:
                return "procedure: not the ladder"
            ok = R.rate_passes(attempts, system, R.PRIMARY_MS)
            done.append((rate, ok))
            if ok:
                passing[system].append(rate)
            timed += [(system, a) for a in attempts]
        if R.next_rate(system, done) is not None:
            return "procedure: a ladder stopped early"
    # One sustain rate per gRPC system, at its highest passing rate.
    sustain = [r for r in recs if r.get("kind") == "sustain"]
    for system in order[:2]:
        mine = [r for r in sustain if r.get("system") == system]
        if not passing[system]:
            if len(mine) != 1 or mine[0].get("named_rate") is not None:
                return "procedure: sustain"
            continue
        if not mine or any(r.get("named_rate") != max(passing[system]) for r in mine):
            return "procedure: sustain"
        if why := rate_fault(system, mine, R.SUSTAIN_WINDOW_S):
            return f"procedure: sustain: {why}"
        timed += [(system, a) for a in mine]
    if len(sustain) != sum(len([r for r in sustain if r.get("system") == s]) for s in order[:2]):
        return "procedure: sustain"
    # An etcd member that died during a rung (ladder or sustain): a failure on the baseline's
    # side, which this job cannot tell from a fault of its own. Counted as etcd failing that
    # rate it would lower etcd's upper bound, in this repo's favour, so the job is void
    # instead, whatever the attempt's timing was. A leader change with every member alive
    # stays a failed attempt, on etcd's side as on ours; so does a member of OURS that dies.
    for system, a in timed:
        if system == R.ETCD and a["members_alive"] is not True:
            return "an etcd member died during a rung"
    # The per-rung check on etcd's side: a failure there more likely means this harness is
    # wrong than etcd, and no credit is taken from either, so the job is void. (On our side
    # it is a finding and the job is scored: findings().)
    for system, a in timed:
        if system == R.ETCD and a["check"] is not None and met_timing(a, system):
            return f"check failed on etcd: {a['check']}"
    return None


def met_timing(attempt: dict, system: str) -> bool:
    """The attempt met the timing rule at some bound: it would have counted but for the check."""
    return any(R.timing_passes(attempt, system, b) for b in R.BOUNDS_MS)


# ---------------------------------------------------------------- one job's figures


def p99_at(system: str, attempts: list[dict], bound_ms: int) -> int | None:
    """The p99 edge, in ns, this system is read at for a rate's passing attempt(s): ours the
    upper edge (the larger of two), etcd the lower (the smaller of two)."""
    edges = [
        R.p99_edges_ns(a["client"]["response_hist"], a["client"]["offered"])
        for a in attempts
        if R.passes(a, system, bound_ms)
    ]
    if not edges:
        return None
    return min(e[0] for e in edges) if system == R.ETCD else max(e[1] for e in edges)


def lag_p99_upper_ns(attempts: list[dict]) -> int | None:
    """The client's own lateness at a rate: the p99 of hand-over minus due time over the
    requests it sent, at the bucket's upper edge, the worst attempt."""
    out = []
    for a in attempts:
        h = a["client"]["send_lag_hist"]
        n = sum(c for _, c in h)
        e = R.p99_edges_ns(h, n) if n else None
        if e:
            out.append(e[1])
    return max(out) if out else None


def side(
    system: str, rates: list[tuple[int, list[dict]]], bound_ms: int, proven: int | None
) -> dict:
    """One block read at one bound: its bracket, and what is printed about its scored rate.
    `proven`: the highest rate ours passed at this bound through the gRPC client in this job;
    only etcd's bracket reads it."""
    br = R.bracket(system, rates, bound_ms, proven if system == R.ETCD else None)
    by = dict(rates)
    at = br["top_pass"] if system == R.ETCD else br["floor"]
    out = dict(br)
    out["scored_rate"] = at
    out["scored_retried"] = br["top_retried"] if system == R.ETCD else br["floor_retried"]
    out["p99_edge_ns"] = p99_at(system, by[at], bound_ms) if at is not None else None
    edge = br["ceiling"] if system == R.ETCD else at
    out["client_lag_p99_upper_ns"] = lag_p99_upper_ns(by[edge]) if edge is not None else None
    return out


def findings(raw: dict) -> list[dict]:
    """Every timed attempt whose per-rung check failed, on either side. `met_timing`: the
    attempt met the timing rule at some bound. On our side that is a finding against the
    arm's claims; on etcd's side such a job is void before it gets here. The others failed
    every bound as well (overload), and are listed as data."""
    out = []
    for r in raw["records"]:
        if r.get("kind") not in ("ladder", "sustain") or r.get("named_rate") is None:
            continue
        if r["check"] is None:
            continue
        out.append(
            {
                "arm": r["system"],
                "kind": r["kind"],
                "pair": r.get("pair"),
                "rate": r["named_rate"],
                "attempt": r["attempt"],
                "check": r["check"],
                "met_timing": met_timing(r, r["system"]),
            }
        )
    return out


def score_job(raw: dict) -> dict:
    """The figures of one job that is not void."""
    order = raw["order"]
    blocks = blocks_of(raw)
    tools = {
        r["pair"]: float(r["requests_per_s"]) for r in raw["records"] if r.get("kind") == "tool"
    }
    # What the shared gRPC client was shown to drive: the highest rate ours passed through it
    # at each bound, anywhere in this job.
    proven = {}
    for bound in R.BOUNDS_MS:
        tops = [
            R.bracket(R.OURS_GRPC, rates, bound)["top_pass"]
            for b, rates in blocks.items()
            if order[b] == R.OURS_GRPC
        ]
        proven[bound] = max((t for t in tops if t is not None), default=None)
    pairs = []
    limited: dict[str, list[int]] = {}
    for p in (0, 1):
        mine = {order[b]: rates for b, rates in blocks.items() if R.pair_of(b) == p}
        sides = {f"{s}@{b}": side(s, mine[s], b, proven[b]) for s in R.ARMS for b in R.BOUNDS_MS}
        for k, v in sides.items():
            limited[k] = sorted(set(limited.get(k, [])) | set(v["limited"]))
        ratios = {}
        for claim, (arm, bound) in CLAIMS.items():
            ratios[claim] = R.ratio(sides[f"{arm}@{bound}"], sides[f"{R.ETCD}@{bound}"], tools[p])
            ratios[claim]["ours_unbounded"] = sides[f"{arm}@{bound}"]["unbounded"]
        first = order[3 * p]
        pairs.append(
            {
                "pair": p,
                "first": first if first != R.OURS_BINARY else order[3 * p + 1],
                "tool_per_s": tools[p],
                "sides": sides,
                "ratios": ratios,
            }
        )
    sustain = {}
    for system in order[:2]:
        mine = [
            r for r in raw["records"] if r.get("kind") == "sustain" and r.get("system") == system
        ]
        if mine[0].get("named_rate") is None:
            sustain[system] = {"rate": None, "passes": None, "limited": None, "attempts": 0}
            continue
        sustain[system] = {
            "rate": mine[0]["named_rate"],
            "attempts": len(mine),
            "passes": {str(b): R.rate_passes(mine, system, b) for b in R.BOUNDS_MS},
            "limited": {str(b): R.rate_limited(mine, b) for b in R.BOUNDS_MS},
        }
    return {
        "cpu_model": raw["host"]["cpu_models"][0],
        "pairs": pairs,
        "sustain": sustain,
        "client_proven": {str(b): v for b, v in proven.items()},
        "client_limited": limited,
        "findings": findings(raw),
    }


# ---------------------------------------------------------------- the series


def score_series(commit: str, jobs: list[dict]) -> dict:
    if not jobs:
        raise Refused("no dispatch given")
    if len(jobs) > MAX_DISPATCHES:
        raise Refused(f"at most {MAX_DISPATCHES} dispatches")
    listed, models = [], []
    for i, job in enumerate(jobs, start=1):
        if len(models) >= MODELS_NEEDED:
            raise Refused(f"{job['id']}: a dispatch after the series ended (3 CPU models covered)")
        why = void_reason(job, i, commit)
        entry = {"id": job["id"], "dispatch": i, "void": why}
        if why is None:
            entry["scored"] = score_job(job["raw"])
            m = entry["scored"]["cpu_model"]
            if m not in models:
                models.append(m)
        listed.append(entry)
    ended = len(models) >= MODELS_NEEDED or len(jobs) == MAX_DISPATCHES
    scored = [e for e in listed if e["void"] is None]
    claims = {}
    for claim, (arm, bound) in CLAIMS.items():
        rows = [p["ratios"][claim] for e in scored for p in e["scored"]["pairs"]]
        ratios = [r["ratio"] for r in rows]  # None: etcd is not bounded in that run order
        bounded = [x for x in ratios if x is not None]
        under = sum(1 for x in bounded if x < THRESHOLD)
        found = [
            f | {"dispatch": e["dispatch"]}
            for e in scored
            for f in e["scored"]["findings"]
            if f["arm"] == arm and f["met_timing"]
        ]
        miss = bool(under or len(bounded) < len(ratios) or found)
        if not ended:
            outcome = None  # the series is still open
        elif miss:
            outcome = NOT_HELD
        elif len(models) >= MODELS_NEEDED:
            outcome = HELD
        else:
            outcome = NOT_DECIDED
        claims[claim] = {
            "arm": arm,
            "bound_ms": bound,
            "threshold": THRESHOLD,
            "ratios": ratios,
            "min": min(bounded) if bounded else None,
            "max": max(bounded) if bounded else None,
            "under_threshold": under,
            "etcd_passed_top": sum(1 for r in rows if r["unbounded"] == "top"),
            "etcd_only_client_limited": sum(1 for r in rows if r["unbounded"] == "client"),
            "correctness_findings": found,
            "missed": miss,
            "outcome": outcome,
        }
    return {
        "dispatches": len(jobs),
        "scored_jobs": len(scored),
        "void_jobs": [
            {"id": e["id"], "dispatch": e["dispatch"], "why": e["void"]}
            for e in listed
            if e["void"]
        ],
        "cpu_models": models,
        "ended": ended,
        "jobs": listed,
        "claims": claims,
    }


# ---------------------------------------------------------------- wording, frozen


def rate_text(x: float) -> str:
    return f"{x:,.0f}/s"


def ours_span(rows: list[dict]) -> str:
    """What ours acknowledged over some run orders, rounded down."""
    lo = math.floor(min(r["ours_per_s"] for r in rows))
    hi = math.floor(max(r["ours_per_s"] for r in rows))
    return rate_text(lo) if lo == hi else f"{lo:,} to {rate_text(hi)}"


def rows_of(series: dict, claim: str) -> list[tuple[dict, dict]]:
    """(our side, the ratio) for every run order of every scored job."""
    arm, bound = CLAIMS[claim]
    return [
        (p["sides"][f"{arm}@{bound}"], p["ratios"][claim])
        for e in series["jobs"]
        if e["void"] is None
        for p in e["scored"]["pairs"]
    ]


def misses(series: dict, claim: str) -> list[str]:
    """Why a claim is not held, each reason in its frozen words."""
    c = series["claims"][claim]
    rows = rows_of(series, claim)
    n, out = len(rows), []
    if found := c["correctness_findings"]:
        f = found[0]
        more = f" and {len(found) - 1} more" if len(found) > 1 else ""
        jobs = len({x["dispatch"] for x in found})
        out.append(
            f"ours failed a correctness check at {rate_text(f['rate'])} offered ({f['check']}; "
            f"dispatch {f['dispatch']}){more}, in {jobs} of {series['scored_jobs']} scored jobs"
        )
    if c["under_threshold"]:
        out.append(f"under 1.5x etcd's in {c['under_threshold']} of {n} run orders")
    top = [(o, r) for o, r in rows if r["unbounded"] == "top"]
    if top:
        rate = rate_text(R.COARSE[-1])
        both = [r for o, r in top if r["ours_unbounded"] == "top"]
        only = [r for o, r in top if r["ours_unbounded"] != "top"]
        if only:
            out.append(
                f"etcd passed the highest rate offered ({rate}) in {len(only)} of {n} run orders, "
                f"so its capacity is not bounded; ours acknowledged {ours_span(only)}"
            )
        if both:
            out.append(
                f"both passed the highest rate offered ({rate}) in {len(both)} of {n} run orders: "
                f"the ladder ran out, etcd's capacity is not bounded; ours acknowledged "
                f"{ours_span(both)}"
            )
    lim = [r for o, r in rows if r["unbounded"] == "client"]
    if lim:
        out.append(
            f"every rate etcd failed was client-limited in {len(lim)} of {n} run orders, so its "
            f"capacity is not bounded; ours acknowledged {ours_span(lim)}"
        )
    return out


def notes(series: dict, claim: str) -> list[str]:
    """What has to stand beside a claim's ratio: retries on one side only at a scored rate,
    a ratio whose etcd figure is its own tool's, client-limited rates, a sustain rung that
    failed (either gRPC system's, beside every claim), a correctness finding on our other arm."""
    arm, bound = CLAIMS[claim]
    out = []
    scored = [e for e in series["jobs"] if e["void"] is None]
    pairs = [p for e in scored for p in e["scored"]["pairs"]]
    n = len(pairs)
    ours_retry = sum(p["sides"][f"{arm}@{bound}"]["scored_retried"] for p in pairs)
    etcd_retry = sum(p["sides"][f"{R.ETCD}@{bound}"]["scored_retried"] for p in pairs)
    if bool(ours_retry) != bool(etcd_retry):
        who, k = ("ours", ours_retry) if ours_retry else ("etcd's", etcd_retry)
        out.append(
            f"{who} scored rate passed only on its second attempt in {k} of {n} run orders; "
            "the other side's never"
        )
    tool = sum(p["ratios"][claim]["etcd_from"] == "own tool" for p in pairs)
    if tool:
        out.append(f"etcd is credited its own benchmark tool's figure in {tool} of {n} run orders")
    ours_lim = sum(1 for p in pairs if p["sides"][f"{arm}@{bound}"]["limited"])
    etcd_lim = sum(1 for p in pairs if p["sides"][f"{R.ETCD}@{bound}"]["limited"])
    if ours_lim or etcd_lim:
        out.append(
            f"client-limited rates at this bound: ours in {ours_lim}, etcd in {etcd_lim} of {n} "
            "run orders"
        )
    moved = sum(1 for p in pairs if p["sides"][f"{R.ETCD}@{bound}"]["skipped"])
    if moved:
        out.append(
            f"etcd's upper bound was moved past client-limited rates in {moved} of {n} run orders"
        )
    # The sustain rungs are the two gRPC systems'. Beside the binary arm's claim they are
    # printed too, at that claim's bound, and ours is named as the other client path's: the
    # binary arm has no sustain rung of its own.
    ours_who = "ours" if arm == R.OURS_GRPC else "ours through the gRPC client"
    for system, who in ((R.OURS_GRPC, ours_who), (R.ETCD, "etcd")):
        runs = [e["scored"]["sustain"][system] for e in scored]
        fails = sum(1 for s in runs if s["passes"] is not None and not s["passes"][str(bound)])
        if fails:
            out.append(
                f"{who} did not hold its highest passing rate for 60 s in {fails} of "
                f"{len(runs)} jobs"
            )
    other = [
        f
        for e in scored
        for f in e["scored"]["findings"]
        if f["met_timing"] and f["arm"] in R.OURS and f["arm"] != arm
    ]
    if other:
        f = other[0]
        out.append(
            f"ours failed a correctness check through its other client path "
            f"({f['check']} at {rate_text(f['rate'])} offered)"
        )
    return out


def sentence(series: dict, claim: str) -> str | None:
    """The outcome sentence of one claim, or None while the series is open."""
    c = series["claims"][claim]
    arm, bound = CLAIMS[claim]
    if c["outcome"] is None:
        return None
    n, m = series["scored_jobs"], len(series["cpu_models"])
    what = (
        f"this repo's replicated order entry (New limit orders, {ARM_WORDS[arm]}) against etcd "
        f"{R.ETCD_VERSION} on {WHERE} ({SYNC}), highest acknowledged writes per second with p99 "
        f"under {bound} ms"
    )
    if not c["ratios"]:
        return (
            f"Not decided on 3 models: {what}: no dispatch of {series['dispatches']} could be "
            f"scored. Limits: {LIMITS}."
        )
    runs = (
        f"{2 * n} run orders of {n} job{'s' if n != 1 else ''} on {m} CPU "
        f"model{'s' if m != 1 else ''}"
    )
    if c["min"] is None:
        span = "no run order has a ratio"
    else:
        span = f"{ratio_text(c['min'])}x to {ratio_text(c['max'])}x etcd's"
        with_ratio = sum(1 for x in c["ratios"] if x is not None)
        if with_ratio < len(c["ratios"]):
            span += f" in the {with_ratio} run orders with a ratio"
    if c["outcome"] == HELD:
        head = (
            f"Held: {what}: at least {ratio_text(c['min'])}x etcd's in every run order "
            f"({span}, {runs})"
        )
    elif c["outcome"] == NOT_HELD:
        head = f"Not held: {what}: {'; '.join(misses(series, claim))} ({span}, {runs})"
    else:
        head = (
            f"Not decided on 3 models: {what}: {span} over {runs}, "
            f"{series['dispatches']} dispatches, {len(series['void_jobs'])} void"
        )
    extra = notes(series, claim)
    tail = f" Beside it: {'; '.join(extra)}." if extra else ""
    return f"{head}.{tail} Limits: {LIMITS}."


UNBOUNDED_WORDS = {
    "top": "not bounded (passed the highest rate offered)",
    "client": "not bounded (every rate it failed was client-limited)",
}


def text(series: dict) -> list[str]:
    out = [
        f"dispatches {series['dispatches']}, scored {series['scored_jobs']}, "
        f"void {len(series['void_jobs'])}, CPU models {len(series['cpu_models'])}, "
        f"series {'ended' if series['ended'] else 'OPEN'}"
    ]
    for e in series["jobs"]:
        if e["void"]:
            out.append(f"  dispatch {e['dispatch']} ({e['id']}): VOID, {e['void']}")
            continue
        s = e["scored"]
        out.append(f"  dispatch {e['dispatch']} ({e['id']}): {s['cpu_model']}")
        for p in s["pairs"]:
            for claim, (arm, bound) in CLAIMS.items():
                r = p["ratios"][claim]
                o, t = p["sides"][f"{arm}@{bound}"], p["sides"][f"{R.ETCD}@{bound}"]
                if o["floor"] is None:
                    ours = "passed no rate"
                else:
                    ours = f"{math.floor(r['ours_per_s'])}/s at p99 <= {ms_up(o['p99_edge_ns'])} ms"
                if r["ratio"] is None:
                    etcd, ratio = UNBOUNDED_WORDS[r["unbounded"]], "none"
                else:
                    etcd = (
                        f"{math.ceil(r['etcd_per_s'])}/s ({r['etcd_from']}; passed "
                        f"{t['top_pass']}, tool {math.ceil(r['tool_per_s'])})"
                    )
                    ratio = ratio_text(r["ratio"])
                out.append(
                    f"    {claim} pair {p['pair']} ({p['first']} first), p99 under {bound} ms: "
                    f"ours {ours}; etcd {etcd}; ratio {ratio}"
                )
        for system, su in s["sustain"].items():
            if su["rate"] is None:
                out.append(f"    sustain {system}: no passing rate")
            else:
                held = ", ".join(
                    f"{b} ms {'held' if ok else 'FAILED'}" for b, ok in su["passes"].items()
                )
                out.append(f"    sustain {system} at {su['rate']}/s for 60 s: {held}")
        for bound in R.BOUNDS_MS:
            per = [f"{a} {s['client_limited'][f'{a}@{bound}'] or 'none'}" for a in R.ARMS]
            out.append(f"    client-limited rates at {bound} ms: {'; '.join(per)}")
        for f in s["findings"]:
            kind = "FINDING" if f["met_timing"] else "check failed on an attempt over every bound"
            out.append(
                f"    {kind}: {f['arm']} {f['kind']} at {f['rate']}/s, attempt {f['attempt']}: "
                f"{f['check']}"
            )
    for claim in CLAIMS:
        c = series["claims"][claim]
        out.append(f"{claim}: {c['outcome'] or 'open'}")
        if s := sentence(series, claim):
            out.append(f"  {s}")
    return out


# ---------------------------------------------------------------- build | check


def document(commit: str, jobs: list[dict]) -> dict:
    series = score_series(commit, jobs)
    doc = {
        "prediction": PREDICTION,
        "commit": commit,
        "raw": [{"id": j["id"], "rc": j["rc"], "raw": j["raw"]} for j in jobs],
        "series": series,
        "sentences": {claim: sentence(series, claim) for claim in CLAIMS},
    }
    return json.loads(json.dumps(doc, sort_keys=True))


def main(argv: list[str]) -> int:
    try:
        if len(argv) >= 5 and argv[1] == "build":
            doc = document(argv[3], [load(Path(d)) for d in argv[4:]])
            Path(argv[2]).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
            print("\n".join(text(doc["series"])))
            return 0
        if len(argv) >= 3 and argv[1] == "check":
            doc = json.loads(Path(argv[2]).read_text())
            jobs = [{"id": j["id"], "rc": j["rc"], "raw": j["raw"]} for j in doc["raw"]]
            again = document(doc["commit"], jobs)
            same = again == doc
            if argv[3:]:
                files = [load(Path(d)) for d in argv[3:]]
                same = same and [{k: f[k] for k in ("id", "rc", "raw")} for f in files] == jobs
            print("check: same" if same else "check: DIFFERENT")
            return 0 if same else 1
    except Refused as e:
        print(f"REFUSED: {e}")
        return 2
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
