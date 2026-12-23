#!/usr/bin/env python3
"""Scores the 100M-New-order competition week
(bench/predictions/2026-12-23-compete-100m-orders.md).

  compete_week_score.py build OUT.json --commit SHA --run RUN_ID --run-meta RUN.json ARTIFACTS_DIR
  compete_week_score.py check OUT.json

ARTIFACTS_DIR is `gh run download RUN_ID` of the scored compete-week run: one directory
per artifact (day-N and day-N-part1 with their result JSON and dbg/, timings-day-N and
timings-day2-N, compete-week with the merged week). `build` keeps every input the claims
read (the 14 part results whole, each part's barrier file list with mtimes, the 14 job
timings and the merged week), adds a summary per part and the claims' verdicts, and
writes OUT. `check` recomputes every summary and verdict from what OUT keeps and exits 1
if any differs. RUN.json is `gh api repos/Savi-Swar/exchange-engine/actions/runs/RUN_ID`,
saved outside ARTIFACTS_DIR after the run ends; OUT keeps it whole.

The gate: the scored week is 7 days x 2 parts at SCORED_PART_CONFIG, every part's result
and the merged week present, every result from RUN_ID at SHA. Anything else (another
config, commit, run, part count, a missing or extra result) makes every claim false. A
missing figure makes its claim false. SHA must be the full 40-hex commit; each part, each
of the week's jobs and the week's `commits` must record a prefix of it (7 or more hex digits;
the week's list must be exactly [SHA[:7]]), and every part and week job must record RUN_ID.
A missing, empty, truncated or non-object result, or a field of the wrong type, never
crashes the scorer: a malformed part or week fails the gate, a malformed figure its claim.
Added after the prediction was pushed (its Addendum 1), before any scored run, and only
stricter: RUN.json must be a readable object whose id is RUN_ID, run_attempt 1 (no job
re-run), head_sha SHA, path the compete-week workflow and head_branch the scored branch;
every part's population must be the frozen 200 bots per kind and its host_impl "cpp".
Standard library only; tested by
tools/tests/test_compete_week_score.py.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-23-compete-100m-orders.md"
DAYS, PARTS = 7, 2
TARGET = 100_000_000
DAY_ORDERS = 14_285_715  # ceil(TARGET / DAYS): 7 x this = 100,000,005, 5 orders of headroom

# Bounds (the prediction states each one; the tests pin them).
ENDED_BY = "new-order target"  # claim 2: every part, never the 18,000 s cap
RECONCILED_PART0 = 184  # claim 5: every trading account (200 bots less the 16 badfix/slowws)
RECONCILED_PART1_MIN = 176  # claim 5: 184 less the 8 vanishers at most
ADOPT_ACCOUNTS = 148  # claim 6: every gRPC trading account (mm, noise, momo, meanrev, arb, flood)
RESUME_S_MAX = 60.0  # claim 8: part 1's shards replay part 0's logs before serving
NEW_PER_S = (500.0, 680.0)  # claim 9: day-line New orders over the part's trading wall
CPU_MEDIAN = (1.3, 3.4)  # claim 10: busy-CPU median of 4 cores, and never over_limit
JOB_S_MAX = 17_850  # claim 12: 0.85 x the 21,000 s job timeout

# Every part's `config`, as compete-week writes it under the workflow's defaults with
# days=7 parts=2 unit=new_orders target=100000000, less `part`, `day_index` (checked
# against the part's place) and `think_ms_reason` (prose).
SCORED_PART_CONFIG = {
    "shards": 3,
    "symbols": 8,
    "days": 1,
    "day_seconds": 18000.0,
    "seed": 1,
    "rate_limit": 1000,
    "tick_ms": 50,
    "think_ms": {"mm": 150, "noise": 150, "vanish": 150, "fix": 225, "flood": 300},
    "flood_burst": 5,
    "badfix_delay_s": 300.0,
    "fix_gateway_limits": {"max_msg_rate": 1000, "msg_burst": 200},
    "day_messages": DAY_ORDERS,
    "parts": 2,
    "day_orders": DAY_ORDERS,
    "max_open_orders": 500,
    "mix": {
        "mm": 0.2,
        "noise": 0.2,
        "momo": 0.1,
        "meanrev": 0.12,
        "arb": 0.1,
        "fix": 0.14,
        "flood": 0.02,
        "vanish": 0.04,
        "badfix": 0.04,
        "slowws": 0.04,
    },
}
UNGATED_CONFIG_KEYS = ("part", "day_index", "think_ms_reason")
# Every part's `population` (bots per kind: the mix of 200) and `sizing.host_impl`.
POPULATION = {
    "mm": 40,
    "noise": 40,
    "momo": 20,
    "meanrev": 24,
    "arb": 20,
    "fix": 28,
    "flood": 4,
    "vanish": 8,
    "badfix": 8,
    "slowws": 8,
}
HOST_IMPL = "cpp"
# The scored run's API record (`gh api .../actions/runs/RUN_ID`): these fields, and the id.
RUN_META = {
    "run_attempt": 1,
    "path": ".github/workflows/compete-week.yml",
    "head_branch": "profile/try-compete-100m-week",
}
SHA40 = re.compile(r"[0-9a-f]{40}")
HEX7 = re.compile(r"[0-9a-f]{7,40}")
RUN_ID = re.compile(r"[0-9]+")
RESUMED = re.compile(r"resumed (\d+) messages, (\d+) events from \S*shard(\d+)")
CLAIMS = (
    "1_target_met",
    "2_every_part_ended_by_its_new_order_target",
    "3_incident_free",
    "4_logs_replay_identically",
    "5_every_account_reconciled",
    "6_part_end_and_adopt_mismatches_zero",
    "7_barrier_files_complete_and_ordered",
    "8_part_1_resumes_exactly_part_0",
    "9_new_orders_per_s_in_band",
    "10_busy_cpu_median_in_band",
    "11_badfix_answered",
    "12_job_time_under_0_85_of_timeout",
)


def key(day: int, part: int) -> str:
    return f"{day}-{part}"


def name(day: int, part: int) -> str:
    return f"day-{day}" + ("-part1" if part else "")


def read_json(p: Path) -> dict | None:
    """A JSON object, or None for a missing, empty, truncated or non-object file."""
    try:
        x = json.loads(p.read_text())
    except (OSError, ValueError):
        return None
    return x if isinstance(x, dict) else None


def collect(art: Path, run_meta: Path) -> dict:
    """Everything the claims read, from the downloaded artifacts and the run's API record.
    Results the scored week should not have (another day or part) are kept under `extra`
    and fail the gate."""
    parts, sync, timings = {}, {}, {}
    for d in range(DAYS):
        for k in range(PARTS):
            n = name(d, k)
            parts[key(d, k)] = read_json(art / n / f"{n}.json")
            m = art / n / "dbg" / f"sync-part{k}.mtimes"
            sync[key(d, k)] = m.read_text() if m.is_file() else None
            job = "day2" if k else "day"
            # strategy.job-index: the plan lists each matrix's jobs in day order
            t = art / f"timings-{job}-{d}" / f"timings-{job}-{d}.json"
            timings[key(d, k)] = read_json(t)
    weeks = sorted(art.glob("compete-week/compete-week-*.json"))
    expected = {name(d, k) for d in range(DAYS) for k in range(PARTS)}
    extra = sorted(p.name for p in art.glob("day-*") if p.is_dir() and p.name not in expected)
    return {
        "parts": parts,
        "sync": sync,
        "timings": timings,
        "week": read_json(weeks[0]) if len(weeks) == 1 else None,
        "weeks_found": len(weeks),
        "extra": extra,
        "run_meta": read_json(run_meta),
    }


def sync_summary(text: str | None) -> dict | None:
    """`find -printf '%f %T@'` of a part's sync directory: each file's mtime."""
    if text is None:
        return None
    mt: dict[str, float] = {}
    for line in text.splitlines():
        f = line.split()
        if len(f) == 2:
            mt[f[0]] = float(f[1])
    ready = {n: t for n, t in mt.items() if n.startswith("ready.")}
    stopped = {n: t for n, t in mt.items() if n.startswith("stopped.")}
    go, drain = mt.get("go"), mt.get("drain")
    return {
        "ready": len(ready),
        "stopped": len(stopped),
        "go": go is not None,
        "drain": drain is not None,
        "ready_after_go": None if go is None else sum(t > go for t in ready.values()),
        "stopped_after_drain": None if drain is None else sum(t > drain for t in stopped.values()),
    }


def part_summary(r: dict | None, sync: str | None, timing: dict | None) -> dict | None:
    if r is None:
        return None
    day = (r.get("days") or [{}])[0]
    chk = r.get("check") or {}
    cpu = day.get("cpu_busy") or {}
    resumed = day.get("resumed") or {}
    lines = [RESUMED.search(s) for s in resumed.get("shards") or []]
    wall, new_day = day.get("wall_s"), day.get("new_orders")
    return {
        "commit": r.get("commit"),
        "run_id": (r.get("runner") or {}).get("GITHUB_RUN_ID"),
        "config": {
            k: v for k, v in (r.get("config") or {}).items() if k not in UNGATED_CONFIG_KEYS
        },
        "config_part": (r.get("config") or {}).get("part"),
        "population": r.get("population"),
        "host_impl": (r.get("sizing") or {}).get("host_impl"),
        "config_day": (r.get("config") or {}).get("day_index"),
        "day": day.get("day"),
        "part": day.get("part"),
        "ended_by": day.get("ended_by"),
        "wall_s": wall,
        "new_orders_day_line": new_day,
        "new_orders": r.get("new_orders"),
        "messages": r.get("messages"),
        "new_per_s": round(new_day / wall, 3) if new_day is not None and wall else None,
        "cpu_median": cpu.get("median"),
        "cpu_over_limit": cpu.get("over_limit"),
        "incidents": r.get("incidents"),
        "replay": chk.get("logs_replay_identically"),
        "mismatches": chk.get("mismatches"),
        "harness_failures": chk.get("harness_failures"),
        "reconciled": chk.get("reconciled_accounts"),
        "part_end_mismatches": chk.get("part_end_mismatches"),
        "adopt_mismatches": chk.get("adopt_mismatches"),
        "adopt_checked_accounts": chk.get("adopt_checked_accounts"),
        "badfix_unanswered": chk.get("badfix_unanswered"),
        "adopted_orders": day.get("adopted_orders"),
        "carry_open_orders": (r.get("carry") or {}).get("open_orders"),
        "resume_s": resumed.get("seconds"),
        "resumed_shards": sorted(int(m.group(3)) for m in lines if m),
        "resumed_messages": sum(int(m.group(1)) for m in lines if m) if lines else None,
        "resume_lines_parsed": all(lines) and len(lines) > 0,
        "barrier": day.get("barrier"),
        "sync": sync_summary(sync),
        "job_total_s": (timing or {}).get("total_s"),
    }


def commit_ok(recorded, commit: str) -> bool:
    """A recorded commit names the scored one: at least 7 hex digits and a prefix of it."""
    return (
        isinstance(recorded, str)
        and HEX7.fullmatch(recorded) is not None
        and (commit.startswith(recorded))
    )


def gate(raw: dict, s: dict, commit: str, run: str) -> list[str]:
    """Why this is not the scored week ([] if it is)."""
    why = []
    short = commit[:7]
    if not SHA40.fullmatch(commit):
        why.append(f"--commit {commit!r}: want a full 40-hex sha")
    if not RUN_ID.fullmatch(run):
        why.append(f"--run {run!r}: want a run id")
    why += [f"{k}: malformed result" for k in s.get("malformed", [])]
    if raw.get("extra"):
        why.append(f"results the week should not have: {raw['extra']}")
    if raw.get("weeks_found") != 1:
        why.append(f"{raw.get('weeks_found')} merged week files, want 1")
    elif raw.get("week") is None:
        why.append("the merged week file is not a readable JSON object")
    m = raw.get("run_meta")
    if not isinstance(m, dict):
        why.append("no readable run record (--run-meta)")
    else:
        if type(m.get("id")) is not int or str(m.get("id")) != run:
            why.append(f"run record id {m.get('id')!r}, want {run!r}")
        if m.get("head_sha") != commit:
            why.append(f"run record head_sha {m.get('head_sha')!r}, want {commit!r}")
        for k, v in RUN_META.items():
            if type(m.get(k)) is not type(v) or m.get(k) != v:
                why.append(f"run record {k} {m.get(k)!r}, want {v!r}")
    for d in range(DAYS):
        for k in range(PARTS):
            p = s["parts"].get(key(d, k))
            if p is None:
                why.append(f"day {d} part {k}: no result")
                continue
            if not commit_ok(p["commit"], commit):
                why.append(f"day {d} part {k}: commit {p['commit']!r}, want {short!r}")
            if not isinstance(p["run_id"], str) or p["run_id"] != run:
                why.append(f"day {d} part {k}: run {p['run_id']!r}, want {run!r}")
            if p["config"] != SCORED_PART_CONFIG:
                why.append(f"day {d} part {k}: config differs from the scored one")
            if p["population"] != POPULATION:
                why.append(f"day {d} part {k}: population {p['population']!r}")
            if p["host_impl"] != HOST_IMPL:
                why.append(f"day {d} part {k}: host_impl {p['host_impl']!r}, want {HOST_IMPL!r}")
            if (p["config_day"], p["config_part"], p["day"], p["part"]) != (d, k, d, k):
                why.append(f"day {d} part {k}: the result names another day or part")
    w = raw.get("week")
    if w is not None:
        if w.get("commits") != [short]:
            why.append(f"week commits {w.get('commits')!r}, want [{short!r}]")
        jobs = w.get("jobs")
        if not isinstance(jobs, list) or len(jobs) != DAYS * PARTS:
            why.append(f"week jobs: want {DAYS * PARTS}")
        else:
            for j in jobs:
                j = j if isinstance(j, dict) else {}
                rid = (
                    (j.get("runner") or {}).get("GITHUB_RUN_ID")
                    if isinstance(j.get("runner"), dict)
                    else None
                )
                if not commit_ok(j.get("commit"), commit) or rid != run:
                    why.append(f"week job {j.get('day')}-{j.get('part')}: another commit or run")
        want = {
            "target": TARGET,
            "target_unit": "new_orders",
            "days_expected": DAYS,
            "missing_days": [],
            "parts_per_day": {str(d): PARTS for d in range(DAYS)},
        }
        for k, v in want.items():
            if w.get(k) != v:
                why.append(f"week {k} {w.get(k)!r}, want {v!r}")
    return why


def in_band(x, band) -> bool:
    return isinstance(x, (int, float)) and band[0] <= x <= band[1]


def claims_for(raw: dict, s: dict) -> dict:
    if s["gate"]:
        return dict.fromkeys(CLAIMS, False)
    w, P = raw["week"], s["parts"]
    allp = [P[key(d, k)] for d in range(DAYS) for k in range(PARTS)]
    p0 = [P[key(d, 0)] for d in range(DAYS)]
    p1 = [P[key(d, 1)] for d in range(DAYS)]
    tops = [p["new_orders"] for p in allp]
    c: dict = {}
    c["1_target_met"] = lambda: (
        all(isinstance(x, int) for x in tops)
        and w.get("new_orders") == sum(tops)
        and sum(tops) >= TARGET
        and w.get("target_met") is True
    )
    c["2_every_part_ended_by_its_new_order_target"] = lambda: all(
        p["ended_by"] == ENDED_BY for p in allp
    )
    c["3_incident_free"] = lambda: (
        w.get("incidents") == []
        and w.get("incident_free") is True
        and all(p["incidents"] == [] for p in allp)
    )
    c["4_logs_replay_identically"] = lambda: (
        (w.get("check") or {}).get("logs_replay_identically") is True
        and all(p["replay"] is True for p in allp)
    )
    c["5_every_account_reconciled"] = lambda: (
        all(p["mismatches"] == [] and p["harness_failures"] == [] for p in allp)
        and all(p["reconciled"] == RECONCILED_PART0 for p in p0)
        and all(
            isinstance(p["reconciled"], int) and p["reconciled"] >= RECONCILED_PART1_MIN for p in p1
        )
        and (w.get("check") or {}).get("reconciled_account_days")
        == sum(p["reconciled"] for p in allp)
    )
    c["6_part_end_and_adopt_mismatches_zero"] = lambda: (
        all(p["part_end_mismatches"] == [] for p in allp)
        and all(p["adopt_mismatches"] == [] for p in p1)
        and all(p["adopt_checked_accounts"] == ADOPT_ACCOUNTS for p in p1)
        and all(p["adopted_orders"] == 0 for p in p0)
    )
    c["7_barrier_files_complete_and_ordered"] = lambda: all(
        p["sync"] is not None
        and p["barrier"] is not None
        and p["sync"]["go"]
        and p["sync"]["drain"]
        and p["sync"]["ready"] == p["barrier"].get("processes")
        and p["sync"]["stopped"] == p["barrier"].get("signalled")
        and p["sync"]["ready_after_go"] == 0
        and p["sync"]["stopped_after_drain"] == 0
        for p in allp
    )
    c["8_part_1_resumes_exactly_part_0"] = lambda: all(
        b["resume_lines_parsed"]
        and b["resumed_shards"] == [0, 1, 2]
        and b["resumed_messages"] == a["messages"]
        and isinstance(b["resume_s"], (int, float))
        and b["resume_s"] <= RESUME_S_MAX
        and isinstance(a["carry_open_orders"], int)
        and b["adopted_orders"] == a["carry_open_orders"]
        for a, b in zip(p0, p1, strict=True)
    )
    c["9_new_orders_per_s_in_band"] = lambda: all(in_band(p["new_per_s"], NEW_PER_S) for p in allp)
    c["10_busy_cpu_median_in_band"] = lambda: all(
        in_band(p["cpu_median"], CPU_MEDIAN) and p["cpu_over_limit"] is False for p in allp
    )
    c["11_badfix_answered"] = lambda: all(p["badfix_unanswered"] == 0 for p in allp)
    c["12_job_time_under_0_85_of_timeout"] = lambda: all(
        isinstance(p["job_total_s"], (int, float)) and p["job_total_s"] <= JOB_S_MAX for p in allp
    )
    out = {}
    for k in CLAIMS:
        try:
            out[k] = c[k]() is True
        except (AttributeError, TypeError, ValueError, KeyError, IndexError):
            out[k] = False  # a figure of the wrong type: the claim does not hold
    return out


def score(raw: dict, commit: str, run: str) -> dict:
    parts, malformed = {}, []
    for k in raw["parts"]:
        try:
            parts[k] = part_summary(raw["parts"].get(k), raw["sync"].get(k), raw["timings"].get(k))
        except (AttributeError, TypeError, ValueError, KeyError, IndexError, ZeroDivisionError):
            parts[k] = None  # a field of the wrong type: the part is malformed
            malformed.append(k)
    s = {"parts": parts, "malformed": malformed}
    s["gate"] = gate(raw, s, commit, run)
    w = raw.get("week") or {}
    s["week"] = {
        "new_orders": w.get("new_orders"),
        "messages": w.get("messages"),
        "trades": w.get("trades"),
        "new_orders_sum_of_parts": sum(
            p["new_orders"] for p in parts.values() if p and isinstance(p["new_orders"], int)
        ),
        "probe_orders": sum(
            p["new_orders"] - p["new_orders_day_line"]
            for p in parts.values()
            if p and isinstance(p["new_orders"], int) and isinstance(p["new_orders_day_line"], int)
        ),
    }
    return {
        "prediction": PREDICTION,
        "commit": commit,
        "run": str(run),
        "summary": s,
        "claims": claims_for(raw, s),
    }


def build(out: Path, commit: str, run: str, run_meta: Path, art: Path) -> int:
    raw = collect(art, run_meta)
    res = score(raw, commit, run) | {"raw": raw}
    out.write_text(json.dumps(res, indent=1, sort_keys=True))
    held = sum(res["claims"].values())
    print(f"{held} of {len(CLAIMS)} claims hold; gate: {res['summary']['gate'] or 'ok'}")
    return 0


def check(out: Path) -> int:
    kept = json.loads(out.read_text())
    again = score(kept["raw"], kept["commit"], kept["run"])
    bad = [k for k in ("summary", "claims") if again[k] != kept[k]]
    if bad or kept.get("prediction") != PREDICTION:
        print(f"check: {', '.join(bad) or 'prediction'} differ from a recomputation")
        return 1
    print(f"check: ok ({sum(kept['claims'].values())} of {len(CLAIMS)} claims hold)")
    return 0


def main(argv: list[str]) -> int:
    if (
        len(argv) == 9
        and argv[0] == "build"
        and (argv[2], argv[4], argv[6]) == ("--commit", "--run", "--run-meta")
    ):
        return build(Path(argv[1]), argv[3], argv[5], Path(argv[7]), Path(argv[8]))
    if len(argv) == 2 and argv[0] == "check":
        return check(Path(argv[1]))
    print(__doc__.split("\n\n")[1], file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
