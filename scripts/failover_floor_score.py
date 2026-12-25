#!/usr/bin/env python3
"""Score the shared-disk floor run (bench/predictions/2026-12-25-failover-shared-disk-floor.md).

  failover_floor_score.py build OUT.json --commit SHA DIR
  failover_floor_score.py check OUT.json

DIR holds one subdirectory per dispatch of `soaks.yml` with suites=kills_floor, named by its
workflow run id, each with every artifact of that dispatch as downloaded, unchanged:
`kills-floor-R-gate.json`, `kills-floor-R-gate-result.json`,
`kills-floor-R-killfree-K-ARM.json`, `kills-floor-R-B-ARM.json` (B = 0..5, gate passed only)
and `kills-floor-probe-R.jsonl`, found by name anywhere under the dispatch directory (flat, or
one subdirectory per artifact as `gh run download` writes them). A job is one (dispatch, R).
`check` recomputes the score from DIR and compares. Every scored claim is decided here; nothing
is judged by hand. The output's "description" holds what the prediction reports without a rule
(addendum 3: F per job with its CPU and disk, the short arm's E1 to E4 counts, the unexcluded
reading per arm, SIGKILLs after the stop wait); nothing in it feeds the verdict or a claim.
The `--commit` given to `build` is checked against the PR's squash commit by hand (runbook).

Three arms on one shared disk, fsync on: sync (--raft-fsync), async (--raft-fsync-async),
short (--raft-fsync-async --raft-tick-ms SHORT_TICK). A Latin square of six blocks of 540
kills per job (scripts/kills_floor_order.py).
"""

from __future__ import annotations

import bisect
import hashlib
import json
import math
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kills_floor_gate  # noqa: E402  (the gate's own judge, recomputed here)

REPO = Path(__file__).resolve().parents[1]
PREDICTION = "bench/predictions/2026-12-25-failover-shared-disk-floor.md"
PRED_PATH = REPO / PREDICTION  # the pushed prediction; addenda only append to it
ARMS = ("sync", "async", "short")
SQUARE = (
    ("sync", "async", "short", "short", "async", "sync"),
    ("async", "short", "sync", "sync", "short", "async"),
    ("short", "sync", "async", "async", "sync", "short"),
)
JOBS_PER_DISPATCH = 3
MAX_DISPATCHES = 4
BLOCKS = 6
KILLS = 540  # per block
SHORT_TICK = 2  # the short arm's --raft-tick-ms
TICK = {"sync": 5, "async": 5, "short": SHORT_TICK}
FSYNC = {"sync": True, "async": "async", "short": "async"}
BOUND_MS = 100.0  # the row: every failover strictly under this
SETTLE_NS = 60_000_000_000  # a kill counts from its group's start + 60 s
MIN_SCORED = 1000  # scored kills per arm per job
TOUCH_NS = 10_000_000  # a probe sync of 10 ms or more (the probe records nothing shorter)
STALL_NS = 20_000_000  # the informative rate and the gate count syncs of 20 ms or more
INFORMATIVE_PER_H = 100.0
RATE_BAND = (0.5, 2.0)  # an arm's probe rate against sync's, else sync alone decides
RATE_DIFF_MIN = 20  # ... and only when the counts differ by this many stalls or more
PROBE_GAP_MAX_NS = 10_000_000_000
INSTRUMENT_MS = 10.0  # the probe sleeps 10 ms between syncs: a stall is d to d + 10 ms long
G_HI_MS = 30.0  # the top of the floor's range: a second exposure 30 ms after the first
MODEL_ERROR = 1.5  # F's lower edge is the Poisson 5% quantile of mu_lo / 1.5
F_TESTABLE = 3.0  # F can be refuted only when mu_lo / 1.5 is at least this
ALPHA = 0.05
MIN_EXCESS = 3  # P and the election rule: at least 3 more AND a one-sided split under 5%
MIN_INFORMATIVE = 3
KILLFREE_S = 300.0
# For reference beside the short arm's E1 to E4 counts (description, addendum 3): the 12-24
# prediction's baseline (run 50984031518, 3,000 kills) and its "no worse" bounds, per kill.
E_REF_12_24 = {
    "kills": 3000,
    "baseline_between_kills": 38,
    "baseline_within_failovers": 5,
    "baseline_terms_per_kill": 1.0143,
    "bound_between_kills": 62,
    "bound_within_failovers": 12,
    "bound_terms_per_kill": 1.0247,
}
RUN_RE = re.compile(r"kills-floor-(?:probe-)?(\d+)[-.]")


# -- files ---------------------------------------------------------------------------


def read_json(p: Path):
    return json.loads(p.read_text()) if p.exists() else None


def read_probe(p: Path) -> list[dict] | None:
    if not p.exists():
        return None
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()]


def load_dir(d: Path) -> dict:
    """{(dispatch, run): job files} for every dispatch subdirectory and every run that left a
    kills-floor file in it. Files are found by name anywhere under the dispatch directory, so a
    flat directory and the one-subdirectory-per-artifact layout `gh run download` writes load
    alike. Each job lists the files it read ("read", relative to d); score() makes every
    kills-floor file no job read a run problem (a second file of one name is never read)."""
    jobs = {}
    for sub in sorted(p for p in d.iterdir() if p.is_dir()):
        by_name: dict[str, Path] = {}
        for p in sorted(sub.rglob("kills-floor-*")):
            if p.is_file() and p.name not in by_name:
                by_name[p.name] = p
        runs = sorted({int(m.group(1)) for m in map(RUN_RE.match, by_name) if m})
        for r in runs:
            pre = f"kills-floor-{r}"
            read: list[str] = []

            def get(name: str, probe: bool = False, read=read, by_name=by_name):
                p = by_name.get(name)
                if p is None:
                    return None
                read.append(str(p.relative_to(d)))
                return read_probe(p) if probe else read_json(p)

            jobs[(sub.name, r)] = {
                "gate": get(f"{pre}-gate.json"),
                "gate_result": get(f"{pre}-gate-result.json"),
                "killfree": {
                    k: get(f"{pre}-killfree-{k}-{SQUARE[r % 3][k]}.json") for k in range(3)
                },
                "blocks": {b: get(f"{pre}-{b}-{SQUARE[r % 3][b]}.json") for b in range(BLOCKS)},
                "probe": get(f"kills-floor-probe-{r}.jsonl", probe=True),
                "read": read,
            }
    return jobs


def files_of(d: Path) -> list[str]:
    return sorted(str(p.relative_to(d)) for p in d.rglob("kills-floor-*") if p.is_file())


# -- helpers -------------------------------------------------------------------------


def group_start_ns(fos: list[dict]) -> int | None:
    for f in fos:
        if f.get("t_kill_ns") is not None and f.get("t_kill_s") is not None:
            return int(f["t_kill_ns"] - round(f["t_kill_s"] * 1e9))
    return None


def syncs(lines: list[dict], min_ns: int) -> list[tuple[int, int]]:
    return [
        (x["t_ns"], x["d_ns"])
        for x in lines
        if x.get("type") == "sync" and x.get("d_ns", 0) >= min_ns
    ]


def probe_covers(lines: list[dict] | None, lo_ns: int, hi_ns: int) -> bool:
    """As failover_ab_score.probe_covers: started before lo, still writing after hi, never
    silent for PROBE_GAP_MAX_NS in between."""
    if not lines or lines[0].get("type") != "start" or lines[0]["t_ns"] > lo_ns:
        return False
    spans = sorted(
        (x["t_ns"], x["t_ns"] + (x.get("d_ns") or x.get("late_ns") or 0))
        for x in lines
        if x.get("t_ns") is not None
    )
    reach = spans[0][1]
    for a, b in spans[1:]:
        if a - reach > PROBE_GAP_MAX_NS and a > lo_ns and reach < hi_ns:
            return False
        reach = max(reach, b)
    return reach >= hi_ns


def logs_ok(c: dict) -> bool:
    return bool(
        c.get("inputs_identical_across_replicas")
        and c.get("events_identical_across_replicas")
        and c.get("logs_replay_identically") is True
        and not (c.get("history_gaps") or {}).get("inputs")
        and not (c.get("history_gaps") or {}).get("events")
    )


def binom_upper(n: int, k: int) -> float:
    """P(Binomial(n, 1/2) >= k)."""
    if k <= 0:
        return 1.0
    return sum(math.comb(n, i) for i in range(k, n + 1)) / 2**n


def poisson_cdf(k: int, mu: float) -> float:
    if mu <= 0:
        return 1.0
    return sum(math.exp(-mu + i * math.log(mu) - math.lgamma(i + 1)) for i in range(k + 1))


def more_than(hi: int, lo: int) -> dict:
    """The paired rule: hi has at least MIN_EXCESS more AND
    P(Binomial(hi + lo, 1/2) >= hi) < ALPHA."""
    p = binom_upper(hi + lo, hi)
    return {
        "hi": hi,
        "lo": lo,
        "split_p": round(p, 6),
        "fires": hi - lo >= MIN_EXCESS and p < ALPHA,
    }


def exposure_ms(L: float, h: float, gap: float | None) -> float:
    """The kill times (ms) at which a stall of length L makes a kill with headroom h slow: one
    exposure, (L - h)+; with a second exposure `gap` ms after the first, the union of two such
    windows, (L - h)+ + min((L - h)+, gap)."""
    over = max(0.0, L - h)
    return over if gap is None else over + min(over, gap)


def floor_expected(
    stalls_ms: list[float],
    f0s: list[float],
    window_ms: float,
    kills: int,
    add_ms: float,
    gap: float | None,
) -> float | None:
    """Expected slow kills among `kills`: kills x sum over stalls of mean over F0 of the
    exposure, over the load time. None without an F0."""
    if not f0s or window_ms <= 0:
        return None
    hs = [BOUND_MS - f for f in f0s]
    tot = sum(statistics.fmean(exposure_ms(L + add_ms, h, gap) for h in hs) for L in stalls_ms)
    return kills * tot / window_ms


def prediction_ok(stamp: dict | None) -> bool:
    """The job ran with a prediction file that is a byte prefix of the one in this checkout:
    stamp = {"sha256": of the file at the job's commit, "bytes": its length}."""
    if (
        not isinstance(stamp, dict)
        or not isinstance(stamp.get("bytes"), int)
        or stamp["bytes"] <= 0
    ):
        return False
    try:
        data = PRED_PATH.read_bytes()
    except OSError:
        return False
    n = stamp["bytes"]
    return len(data) >= n and hashlib.sha256(data[:n]).hexdigest() == stamp.get("sha256")


# -- one block -----------------------------------------------------------------------


def block_problems(d: dict | None, run: int, block: int, commit: str, gh_run: str) -> list[str]:
    if d is None:
        return ["missing"]
    arm = SQUARE[run % 3][block]
    want = {
        "partial": None,
        "commit": commit,
        "fsync": FSYNC[arm],
        "raft_files": "v2",
        "raft_transport": "tcp",
        "client": "grpc",
        "faults": "kill",
        "replicas": 3,
        "tick_ms": TICK[arm],
        "slow_pass_ms": 20,
    }
    out = [f"{k}={d.get(k)!r}" for k, v in want.items() if d.get(k) != v]
    fl = d.get("floor") or {}
    if (fl.get("run"), fl.get("block"), fl.get("arm"), fl.get("short_tick_ms")) != (
        run,
        block,
        arm,
        SHORT_TICK,
    ):
        out.append(f"floor stamp={fl}")
    if str(fl.get("gh_run_id")) != str(gh_run) or not fl.get("host"):
        out.append("floor stamp names another run or no host")
    if not prediction_ok(fl.get("prediction")):
        out.append("the job's prediction is not a prefix of the pushed one")
    fos = d.get("failovers") or []
    if len(d.get("kills") or []) != KILLS or len(fos) != KILLS:
        out.append(f"kills={len(d.get('kills') or [])} failovers={len(fos)}")
    bad = [
        f.get("kill")
        for f in fos
        if f.get("error") or f.get("failover_ms") is None or f.get("t_kill_ns") is None
    ]
    if bad:
        out.append(f"kills without a timed failover: {bad[:5]}")
    if group_start_ns(fos) is None:
        out.append("no group start")
    return out


def block_window(d: dict) -> tuple[int, int] | None:
    """The block's scored load time: group start + 60 s to its last kill + 1 s."""
    fos = [f for f in d.get("failovers") or [] if f.get("t_kill_ns") is not None]
    t0 = group_start_ns(fos)
    if t0 is None:
        return None
    lo, hi = t0 + SETTLE_NS, max(f["t_kill_ns"] for f in fos) + 1_000_000_000
    return (lo, hi) if hi > lo else None


class Stalls:
    """Probe syncs sorted by start, to find those that meet a span quickly."""

    def __init__(self, syncs_: list[tuple[int, int]]):
        self.iv = sorted(syncs_)
        self.starts = [t for t, _ in self.iv]
        self.max_d = max((d for _, d in self.iv), default=0)

    def meets(self, a: int, b: int) -> bool:
        """Some sync [t, t + d) meets [a, b): t < b and t + d > a."""
        lo = bisect.bisect_left(self.starts, a - self.max_d)
        hi = bisect.bisect_left(self.starts, b)
        return any(t + d > a for t, d in self.iv[lo:hi])


def elections(fos: list[dict]) -> dict:
    """As failover_ab_score.elections (exchange_sdk.chaos.extra_elections) inside one block, a
    fresh group: terms no kill explains between kills, extra terms inside a failover, the block's
    term span, and the kills that carry both terms. Description only (addendum 3)."""
    fos = [f for f in fos if f.get("term_after") is not None and f.get("term_before") is not None]
    between = sum(
        max(0, b["term_before"] - a["term_after"]) for a, b in zip(fos, fos[1:], strict=False)
    )
    within = sum(max(0, f["term_after"] - f["term_before"] - 1) for f in fos)
    span = fos[-1]["term_after"] - fos[0]["term_before"] if fos else 0
    return {
        "between_kills": between,
        "within_failovers": within,
        "term_span": span,
        "kills": len(fos),
    }


def touched(f: dict, probe10: Stalls) -> bool:
    """A probe sync of 10 ms or more meets [t_kill, t_kill + failover]."""
    return probe10.meets(f["t_kill_ns"], f["t_kill_ns"] + int(f["failover_ms"] * 1e6))


# -- one job -------------------------------------------------------------------------


def gate_check(job: dict) -> tuple[dict | None, str | None]:
    """The gate recomputed with kills_floor_gate.judge from the gate block and the probe, and a
    problem when a file is missing, the stored result is not the recomputed one, or blocks ran
    behind a failed gate. A job is "gated out" only when none of these holds."""
    gate, gr, lines = job.get("gate"), job.get("gate_result"), job.get("probe")
    missing = [
        n for n, v in (("gate block", gate), ("gate result", gr), ("probe", lines)) if v is None
    ]
    if missing:
        return None, "missing " + ", ".join(missing)
    again = kills_floor_gate.judge(gate, lines)
    if (gr.get("pass"), gr.get("stalls20")) != (again["pass"], again.get("stalls20")):
        return again, (
            f"the stored gate result (pass {gr.get('pass')}, {gr.get('stalls20')} stalls) is not "
            f"the recomputed one (pass {again['pass']}, {again.get('stalls20')} stalls)"
        )
    if not again["pass"] and any(v is not None for v in (job.get("blocks") or {}).values()):
        return again, "scored blocks behind a failed gate"
    return again, None


def job_score(job: dict, dispatch: str, run: int, commit: str) -> dict:
    gate, gate_problem = gate_check(job)
    gate = gate or {}
    lines = job.get("probe") or []
    start = lines[0] if lines and lines[0].get("type") == "start" else {}
    out: dict = {
        "dispatch": dispatch,
        "run": run,
        "order": list(SQUARE[run % 3]),
        "cpu_model": start.get("cpu_model"),
        "disk_model": start.get("disk_model"),
        "mount": start.get("mount"),
        "host": start.get("host"),
        "gate": {
            "pass": gate.get("pass") is True,
            "stalls20": gate.get("stalls20"),
            "reason": gate.get("reason"),
            "problem": gate_problem,
        },
        "killfree": {},
    }
    for k in range(3):
        kf = (job.get("killfree") or {}).get(k) or {}
        arm = SQUARE[run % 3][k]
        ok = (
            kf.get("arm") == arm
            and kf.get("tick_ms") == TICK[arm]
            and kf.get("commit") == commit
            and str(kf.get("gh_run_id")) == str(dispatch)
            and not kf.get("error")
            and kf.get("elections") is not None
            and kf.get("seconds") == KILLFREE_S
            and prediction_ok(kf.get("prediction"))
        )
        out["killfree"][arm] = {
            "usable": ok,
            "elections": kf.get("elections"),
            "leaderless_samples": kf.get("leaderless_samples"),
            "samples": len(kf.get("samples") or []),
            "minutes": (kf.get("seconds") or 0) / 60,
        }
    if gate_problem:
        out["status"] = f"failed: gate ({gate_problem})"
        return out
    if not out["gate"]["pass"]:
        out["status"] = "gated out"
        return out
    probe10 = Stalls(syncs(lines, TOUCH_NS))
    problems = []
    if (start.get("matrix_run"), str(start.get("gh_run_id"))) != (run, str(dispatch)):
        problems.append("the probe is not this job's")
    arms = {a: {"kills": [], "windows": [], "blocks": []} for a in ARMS}
    for b in range(BLOCKS):
        d = (job.get("blocks") or {}).get(b)
        arm = SQUARE[run % 3][b]
        pr = block_problems(d, run, b, commit, dispatch)
        if d is not None and d.get("cpu_model") != start.get("cpu_model"):
            pr.append("block CPU model is not the probe's")
        if d is not None and (d.get("floor") or {}).get("host") != start.get("host"):
            pr.append("block host is not the probe's")
        c = (d or {}).get("check") or {}
        if d is not None and (
            c.get("lost_acknowledged")
            or c.get("duplicate_accepts")
            or c.get("reordered_acknowledged")
        ):
            pr.append("lost, duplicated or reordered acknowledged orders")
        if d is not None and not logs_ok(c):
            pr.append("logs not identical or not replayed")
        win = block_window(d) if d else None
        if win is None:
            pr.append("no scored window")
        elif not probe_covers(lines, win[0], win[1]):
            pr.append("the probe does not cover the block")
        if pr:
            problems.append(f"block {b}: " + "; ".join(pr))
            continue
        scored = [f for f in d["failovers"] if f["t_kill_ns"] >= win[0]]
        arms[arm]["kills"] += scored
        arms[arm]["windows"].append(win)
        arms[arm]["blocks"].append(
            {
                "block": b,
                "scored": len(scored),
                "slow": sum(f["failover_ms"] >= BOUND_MS for f in scored),
                "unexcluded_slow": sum(f["failover_ms"] >= BOUND_MS for f in d["failovers"]),
                "elections": elections(d["failovers"]),
                "stop_sigkill": d.get("stop_sigkill") or [],
            }
        )
    out["problems"] = problems
    if problems and problems[0] == "the probe is not this job's":
        out["status"] = "failed: the probe is not this job's"
        return out
    per_arm = {}
    for arm, a in arms.items():
        wins = a["windows"]
        win_ms = sum(hi - lo for lo, hi in wins) / 1e6
        st = [(t, dd) for t, dd in probe10.iv if any(lo <= t < hi for lo, hi in wins)]
        n20 = sum(dd >= STALL_NS for _, dd in st)
        f0 = [f["failover_ms"] for f in a["kills"] if not touched(f, probe10)]
        Ls = [dd / 1e6 for _, dd in st]
        slow = [f for f in a["kills"] if f["failover_ms"] >= BOUND_MS]
        mu_lo = floor_expected(Ls, f0, win_ms, len(a["kills"]), 0.0, None)
        mu_hi = floor_expected(Ls, f0, win_ms, len(a["kills"]), INSTRUMENT_MS, G_HI_MS)
        per_arm[arm] = {
            "scored_kills": len(a["kills"]),
            "slow_kills": len(slow),
            "slow_failover_ms": sorted(f["failover_ms"] for f in slow),
            "slow_untouched": sum(not touched(f, probe10) for f in slow),
            "untouched_kills": len(f0),
            "f0_median_ms": round(statistics.median(f0), 2) if f0 else None,
            "load_hours": round(win_ms / 3.6e6, 4),
            "probe_stalls_20ms": n20,
            "probe_rate_per_h": round(n20 / (win_ms / 3.6e6), 1) if win_ms > 0 else None,
            "mu_lo": None if mu_lo is None else round(mu_lo, 4),
            "mu_hi": None if mu_hi is None else round(mu_hi, 4),
            "unexcluded_slow": sum(x["unexcluded_slow"] for x in a["blocks"]),
            "blocks": a["blocks"],
        }
    out["arms"] = per_arm
    short_of = [a for a in ARMS if per_arm[a]["scored_kills"] < MIN_SCORED]
    if short_of:
        out["status"] = f"failed: under {MIN_SCORED} scored kills in {short_of}"
        return out
    rs = per_arm["sync"]
    tot_n = sum(per_arm[a]["probe_stalls_20ms"] for a in ARMS)
    tot_h = sum(per_arm[a]["load_hours"] for a in ARMS)
    sync_only = any(
        rs["probe_rate_per_h"]
        and not (
            RATE_BAND[0] <= per_arm[a]["probe_rate_per_h"] / rs["probe_rate_per_h"] <= RATE_BAND[1]
        )
        and abs(per_arm[a]["probe_stalls_20ms"] - rs["probe_stalls_20ms"]) >= RATE_DIFF_MIN
        for a in ("async", "short")
    ) or (
        not rs["probe_rate_per_h"]
        and any(per_arm[a]["probe_stalls_20ms"] >= RATE_DIFF_MIN for a in ARMS)
    )
    rate = rs["probe_rate_per_h"] if sync_only else (tot_n / tot_h if tot_h else 0.0)
    out["informative_rate_per_h"] = round(rate or 0.0, 1)
    out["informative_on"] = "sync blocks" if sync_only else "all scored blocks"
    out["status"] = informative_status(rate)
    return out


def informative_status(rate: float | None) -> str:
    """At least INFORMATIVE_PER_H probe stalls of 20 ms or more per hour: informative."""
    return "informative" if (rate or 0.0) >= INFORMATIVE_PER_H else "not informative (probe rate)"


def f_is_testable(mu: float | None) -> bool:
    """F can be refuted only when the pooled async mu_lo / 1.5 is at least 3."""
    return mu is not None and mu / MODEL_ERROR >= F_TESTABLE


# -- the run -------------------------------------------------------------------------


def score(jobs: dict, files: list[str], commit: str) -> dict:
    dispatches = sorted({d for d, _ in jobs})
    per_job = {f"{d}-{r}": job_score(j, d, r, commit) for (d, r), j in sorted(jobs.items())}
    inf = [j for j in per_job.values() if j["status"] == "informative"]
    problems = []
    if len(dispatches) > MAX_DISPATCHES:
        problems.append(f"{len(dispatches)} dispatches, over the limit of {MAX_DISPATCHES}")
    for d in dispatches:
        runs = sorted(r for dd, r in jobs if dd == d)
        if runs != list(range(JOBS_PER_DISPATCH)):
            problems.append(f"dispatch {d}: jobs {runs}")
    for name, j in per_job.items():
        if j["gate"]["problem"]:
            problems.append(f"job {name}: gate: {j['gate']['problem']}")
    read = {p for j in jobs.values() for p in j.get("read") or []}
    unread = sorted(set(files) - read)
    if unread:
        problems.append(f"{len(unread)} kills-floor files the loader did not read: {unread[:5]}")

    def pooled(arm: str, key: str):
        vals = [j["arms"][arm][key] for j in inf]
        return None if any(v is None for v in vals) else sum(vals)

    arms = {
        a: {k: pooled(a, k) for k in ("scored_kills", "slow_kills", "mu_lo", "mu_hi")} for a in ARMS
    }
    # The election rule compares equal minutes: only jobs whose three kill-free blocks are all
    # usable are pooled (addendum 3).
    kf_jobs = [j for j in inf if all(j["killfree"][a]["usable"] for a in ARMS)]
    for a in ARMS:
        kf = [j["killfree"][a] for j in kf_jobs]
        arms[a]["killfree_jobs"] = len(kf_jobs)
        arms[a]["killfree_minutes"] = sum(x["minutes"] for x in kf)
        arms[a]["killfree_elections"] = sum(x["elections"] for x in kf)
        arms[a]["spurious_elections_per_h"] = (
            round(60 * arms[a]["killfree_elections"] / arms[a]["killfree_minutes"], 1)
            if kf
            else None
        )
    mu = arms["async"]["mu_lo"]
    run_ok = len(inf) >= MIN_INFORMATIVE and not problems
    f_testable = f_is_testable(mu)
    claims: dict = {}
    if not run_ok:
        verdict = "not informative" if not problems else "run problems: " + "; ".join(problems)
    elif not f_testable:
        verdict = "F not testable on this draw"
    else:
        verdict = "informative"
    if run_ok:
        if f_testable:
            m = mu / MODEL_ERROR
            obs = arms["async"]["slow_kills"]
            p = poisson_cdf(obs, m)
            claims["F"] = {
                "mu_lo": mu,
                "mu_hi": arms["async"]["mu_hi"],
                "mu_lo_over_model_error": round(m, 4),
                "observed": obs,
                "p_at_or_below": round(p, 6),
                "verdict": "refuted (below the lower edge)" if p < ALPHA else "held",
                "above_mu_hi": obs > (arms["async"]["mu_hi"] or 0),
            }
        else:
            claims["F"] = {"verdict": "not testable on this draw", "mu_lo": mu}
        ps = more_than(arms["sync"]["slow_kills"], arms["async"]["slow_kills"])
        pa = more_than(arms["async"]["slow_kills"], arms["short"]["slow_kills"])
        claims["P_sync_over_async"] = {
            **ps,
            "verdict": "async removed slow kills" if ps["fires"] else "no difference shown",
        }
        claims["P_async_over_short"] = {
            **pa,
            "verdict": "short removed slow kills" if pa["fires"] else "no difference shown",
        }
        e = more_than(arms["short"]["killfree_elections"], arms["async"]["killfree_elections"])
        claims["short_elections"] = {
            **e,
            "verdict": "unusable (spurious elections)" if e["fires"] else "not shown unusable",
        }
        claims["rows"] = {
            a: {
                "met": arms[a]["slow_kills"] == 0,
                "line": (
                    "this run met the row"
                    if arms[a]["slow_kills"] == 0
                    else "this run did not meet the row"
                )
                + (" (short arm: separate, dated line)" if a == "short" else ""),
                "spurious_elections_per_h": arms[a]["spurious_elections_per_h"],
                "async_spurious_elections_per_h": arms["async"]["spurious_elections_per_h"],
            }
            for a in ARMS
        }
        if claims["short_elections"]["fires"]:
            claims["rows"]["short"]["met"] = False
            claims["rows"]["short"]["line"] = "short arm unusable: spurious elections"
    return {
        "prediction": PREDICTION,
        "commit": commit,
        "files": files,
        "description": description(inf, arms),
        "dispatches": dispatches,
        "problems": problems,
        "jobs": per_job,
        "informative_jobs": [f"{j['dispatch']}-{j['run']}" for j in inf],
        "arms": arms,
        "verdict": verdict,
        "claims": claims,
    }


def description(inf: list[dict], arms: dict) -> dict:
    """What the prediction reports without a rule (addendum 3): read from the informative jobs
    only after every claim is decided, and never fed back into the verdict or a claim."""

    def e_counts(arm: str) -> dict:
        bs = [x["elections"] for j in inf for x in j["arms"][arm]["blocks"]]
        kills = sum(x["kills"] for x in bs)
        out = {k: sum(x[k] for x in bs) for k in ("between_kills", "within_failovers", "term_span")}
        out["kills"] = kills
        out["extra_elections"] = out["between_kills"] + out["within_failovers"]
        out["between_per_kill"] = round(out["between_kills"] / kills, 5) if kills else None
        out["within_per_kill"] = round(out["within_failovers"] / kills, 5) if kills else None
        out["terms_per_kill"] = round(out["term_span"] / kills, 4) if kills else None
        return out

    ref = E_REF_12_24
    n = ref["kills"]
    return {
        "note": (
            "description: reported, not scored, never on the verdict line (addendum 3); "
            "the text never defined a per-class F rule or how E1 to E4 scale to the short arm"
        ),
        "F_per_job": {
            f"{j['dispatch']}-{j['run']}": {
                "cpu_model": j["cpu_model"],
                "disk_model": j["disk_model"],
                "async_mu_lo": j["arms"]["async"]["mu_lo"],
                "async_mu_hi": j["arms"]["async"]["mu_hi"],
                "async_slow_kills": j["arms"]["async"]["slow_kills"],
            }
            for j in inf
        },
        "short_E1_to_E4": {
            "short": e_counts("short"),
            "async": e_counts("async"),
            "reference_12_24_per_kill": {
                "baseline_between": round(ref["baseline_between_kills"] / n, 5),
                "baseline_within": round(ref["baseline_within_failovers"] / n, 5),
                "baseline_terms_per_kill": ref["baseline_terms_per_kill"],
                "bound_between": round(ref["bound_between_kills"] / n, 5),
                "bound_within": round(ref["bound_within_failovers"] / n, 5),
                "bound_terms_per_kill": ref["bound_terms_per_kill"],
            },
        },
        "unexcluded_slow_per_arm": {
            a: sum(j["arms"][a]["unexcluded_slow"] for j in inf) for a in ARMS
        },
        "stop_sigkill": {
            f"{j['dispatch']}-{j['run']}": {
                f"block {x['block']}": x["stop_sigkill"]
                for a in ARMS
                for x in j["arms"][a]["blocks"]
                if x["stop_sigkill"]
            }
            for j in inf
        },
    }


def _plain(x):
    return json.loads(json.dumps(x))


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] == "check":
        out = json.loads(Path(argv[1]).read_text())
        d = REPO / out["dir"]
        again = score(load_dir(d), files_of(d), out["commit"])
        again["dir"] = out["dir"]
        if _plain(again) != out:
            print("MISMATCH: the score does not recompute from its run files")
            return 1
        print("ok")
        return 0
    if len(argv) == 5 and argv[0] == "build" and argv[2] == "--commit":
        out_path, commit, d = argv[1], argv[3], Path(argv[4]).resolve()
        res = score(load_dir(d), files_of(d), commit)
        try:
            res["dir"] = str(d.relative_to(REPO))
        except ValueError:
            res["dir"] = str(d)
        Path(out_path).write_text(json.dumps(res, indent=1) + "\n")
        secondary = {"unexcluded_slow_per_arm": res["description"]["unexcluded_slow_per_arm"]}
        print(
            json.dumps(
                {"verdict": res["verdict"], "claims": res["claims"], "secondary": secondary},
                indent=1,
            )
        )
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
