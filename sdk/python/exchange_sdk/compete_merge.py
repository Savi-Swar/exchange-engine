"""Merge one-day competition jobs into one week.

The competition week runs on GitHub Actions as a matrix, one job per simulated
day (``compete-week --days 1 --day-index d``). Each job is its own trading day on a
fresh venue: books start empty, the same population of bots (same accounts,
strategies and seeds) trades again, and the job checks its own day (logs replay
identically, every bot's own count of accepted orders and fills matches the log).
This module adds the days up: totals, a weekly leaderboard that sums each
account's P&L over the days, each day's winner, every incident, and the machine
each day ran on.

    compete-merge --days 7 --target 100000000 --out week.json day-*.json

A day too long for one job runs in parts (`compete-week --parts P --part K`, one job
each, chained through the shard logs; exchange_sdk.compete_carry). Each part's result
counts its own segment of the day and reconciles it; the last part carries the day's
leaderboard. Every part of every day must be there: a missing part is a missing day.
`--score new_orders` measures the target in New orders instead of messages.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path

ROW_SUMS = ("pnl", "orders", "accepted", "rejected", "fills", "volume")


def _on_day(d: int, line: str) -> str:
    """A day's line in the merged week, named by its day once. compete-week already
    starts its lines with "day N: " (run 48212054141 merged "day 5: day 5: ...")."""
    prefix = f"day {d}: "
    return line if line.startswith(prefix) else prefix + line


def _day(job: dict) -> int:
    return int(job["config"]["day_index"])


def _part(job: dict) -> tuple[int, int]:
    """(part, parts) of a job's day; a job from before parts is part 0 of 1."""
    c = job["config"]
    return int(c.get("part", 0)), int(c.get("parts", 1))


def _rank(rows: list[dict]) -> list[dict]:
    rows = sorted(rows, key=lambda r: (-r["pnl"], r["account"]))
    return [{"rank": i + 1, **r} for i, r in enumerate(rows)]


def merge(
    jobs: list[dict],
    target: int,
    days: int | None = None,
    parts: int | None = None,
    score: str = "messages",
) -> dict:
    """`parts`: the parts every day must have (default: the most any job of the day
    names). `score`: what the target counts, messages or new_orders."""
    jobs = sorted(jobs, key=lambda j: (_day(j), _part(j)[0]))
    got = [_day(j) for j in jobs]
    want = range(days) if days is not None else range(min(got), max(got) + 1)
    keys = [(_day(j), _part(j)[0]) for j in jobs]
    per_day = {
        d: parts or max((_part(j)[1] for j in jobs if _day(j) == d), default=1) for d in want
    }
    no_part = [(d, k) for d in want if d in got for k in range(per_day[d]) if (d, k) not in keys]
    missing = sorted({d for d in want if d not in got} | {d for d, _ in no_part})
    dupes = sorted({k for k in keys if keys.count(k) > 1})

    incidents: list[str] = [f"day {d}: no result" for d in want if d not in got]
    incidents += [f"day {d}: part {k} of {per_day[d]}: no result" for d, k in no_part]
    # Incidents that mean the harness did not finish properly (each also in `incidents`).
    harness: list[str] = [
        f"day {d}: more than one result" + (f" for part {k}" if per_day.get(d, 1) > 1 else "")
        for d, k in dupes
    ]
    incidents += harness
    counted_twice: list[str] = []
    totals: dict[int, dict] = defaultdict(lambda: {k: 0 for k in ROW_SUMS} | {"days": 0})
    winners, mismatches, adversarial = [], [], defaultdict(list)
    replay_ok, drop_copy, rpc_errors, reconciled, unanswered = True, 0, 0, 0, 0
    for j in jobs:
        d = _day(j)
        incidents += [_on_day(d, i) for i in j.get("incidents", [])]
        counted_twice += [_on_day(d, i) for i in j.get("counted_twice_before", [])]
        chk = j.get("check", {})
        harness += [_on_day(d, h) for h in chk.get("harness_failures", [])]
        if not chk.get("logs_replay_identically", False):
            replay_ok = False
            if not any("replay" in i for i in j.get("incidents", [])):
                incidents.append(f"day {d}: logs did not replay identically")
        for m in chk.get("mismatches", []):
            mismatches.append({"day": d, **m})
        if chk.get("mismatches") and not j.get("incidents"):
            incidents.append(f"day {d}: {len(chk['mismatches'])} accounts did not reconcile")
        reconciled += chk.get("reconciled_accounts", 0)
        unanswered += chk.get("badfix_unanswered", 0)
        gw = chk.get("fix_gateway", {}) or {}
        drop_copy += gw.get("drop_copy_fills", 0)
        rpc_errors += gw.get("rpc_errors", 0)
        for kind, items in j.get("adversarial", {}).items():
            adversarial[kind] += [{"day": d, **i} if "day" not in i else i for i in items]
        board = j.get("leaderboard", [])
        if board:
            best = min(board, key=lambda r: (-r["pnl"], r["account"]))
            winners.append({"day": d, **{k: best[k] for k in ("account", "kind", "pnl")}})
        for r in board:
            t = totals[r["account"]]
            for k in ROW_SUMS:
                t[k] += r.get(k, 0)
            t["days"] += 1
            t["kind"] = r.get("kind")

    messages = sum(j.get("messages", 0) for j in jobs)
    new_orders = sum(j.get("new_orders", 0) for j in jobs)
    if score not in ("messages", "new_orders"):
        raise ValueError(f"score {score!r}: messages or new_orders")
    scored = new_orders if score == "new_orders" else messages
    pops = {json.dumps(j.get("population"), sort_keys=True) for j in jobs}
    if len(pops) > 1:
        incidents.append("days ran different populations")
        harness.append("days ran different populations")
    commits = sorted({j.get("commit") for j in jobs if j.get("commit")})
    return {
        "days_expected": len(want),
        "missing_days": missing,
        "commits": commits,
        "population": jobs[0].get("population") if jobs else {},
        "config": jobs[0].get("config", {}) | {"days": len(want)} if jobs else {},
        "messages": messages,
        "new_orders": new_orders,
        "trades": sum(j.get("trades", 0) for j in jobs),
        "target_unit": score,
        "target": target,
        "target_messages": target if score == "messages" else None,
        "target_met": scored >= target,
        "parts_per_day": {str(d): per_day[d] for d in want},
        "days": [
            dd | {"job_wall_s": j.get("week_wall_s")} for j in jobs for dd in j.get("days", [])
        ],
        "jobs": [
            {
                "day": _day(j),
                "part": _part(j)[0],
                **{
                    k: j.get(k)
                    for k in (
                        "utc",
                        "platform",
                        "cpus",
                        "commit",
                        "sizing",
                        "machine_before",
                        "machine_after",
                        "load_avg_1m_before",
                        "load_avg_1m_after",
                        "load_over_limit_days",
                        "cpu_over_limit_days",
                        "week_wall_s",
                        "runner",
                    )
                },
            }
            for j in jobs
        ],
        "check": {
            "logs_replay_identically": replay_ok,
            "reconciled_account_days": reconciled,
            "mismatches": mismatches,
            "drop_copy_fills": drop_copy,
            "fix_gateway_rpc_errors": rpc_errors,
            "harness_failures": harness,
            # a day recorded before 2026-12-08 has no count: it adds 0
            "badfix_unanswered": unanswered,
        },
        "adversarial": dict(adversarial),
        "incidents": incidents,
        # days run with median busy cores above the stated share of the CPU count
        # (days[].cpu_busy); a day recorded before the CPU gate has no cpu_busy block
        "cpu_over_limit_days": sorted(
            {d for j in jobs for d in j.get("cpu_over_limit_days") or []}
        ),
        # days a job recorded before 2026-12-08 flagged by 1-min load median (2 x the
        # CPU count); kept apart because that load did not measure CPU
        "load_over_limit_days": sorted(
            {d for j in jobs for d in j.get("load_over_limit_days") or []}
        ),
        "counted_twice_before": counted_twice,
        "incidents_old_counting": len(incidents) + len(counted_twice),
        "incident_free": not incidents and replay_ok and not mismatches and not missing,
        "daily_winners": winners,
        "leaderboard": _rank([{"account": a, **t} for a, t in totals.items()]),
    }


def hard_failures(res: dict) -> list[str]:
    """What --incidents-ok never covers, in a day's result or a merged week's: a day
    with no result, a log that did not replay identically, an account that did not
    reconcile, and harness failures (`check.harness_failures`: a shard or gateway that
    crashed or did not stop, a participant that hung or exited without a result, a day
    with more than one result, days that ran different populations). A missing day or
    a harness failure means the harness or the venue did not finish properly, a replay
    or reconcile difference that the venue is wrong, and no diagnostic run asks about
    those. A participant that raised stays an incident a diagnostic may measure: an
    overloaded venue makes bots raise."""
    chk = res.get("check", {})
    out = []
    if res.get("missing_days"):
        out.append(f"{len(res['missing_days'])} days without a result")
    if not chk.get("logs_replay_identically", False):
        out.append("logs did not replay identically")
    if chk.get("mismatches"):
        out.append(f"{len(chk['mismatches'])} accounts did not reconcile")
    harness = chk.get("harness_failures", [])
    if harness:
        out.append(f"{len(harness)} harness failures (first: {harness[0]})")
    return out


def exit_status(res: dict, incidents_ok: bool) -> int:
    """0 for an incident-free result (a day's or a week's), else 1. With
    --incidents-ok the incidents themselves exit 0 after a GitHub warning line, so a
    diagnostic run is read from its result. A hard failure (see above) exits 1 with
    or without the flag, and whatever `incident_free` says: the harness lines reach
    `incidents` only because each call site adds them to both lists, and a result
    that lost that pairing must not pass."""
    hard = hard_failures(res)
    if hard:
        covers = "--incidents-ok does not cover: " if incidents_ok else "hard failures: "
        print("::error::" + covers + "; ".join(hard))
        return 1
    if res["incident_free"]:
        return 0
    if not incidents_ok:
        return 1
    print(f"::warning::{len(res['incidents'])} incidents; --incidents-ok keeps the run green")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("jobs", nargs="+", type=Path, help="one-day results from compete-week")
    ap.add_argument("--days", type=int, default=None, help="days expected (default: the range)")
    ap.add_argument("--target", type=int, default=100_000_000)
    ap.add_argument("--parts", type=int, default=None, help="parts every day has (default: seen)")
    ap.add_argument("--score", choices=("messages", "new_orders"), default="messages")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument(
        "--incidents-ok",
        action="store_true",
        help="exit 0 with incidents (a diagnostic run: they are what it measures, and they "
        "are in the result and in a warning line); a missing day, a replay difference, an "
        "account that does not reconcile or a harness failure (a process that crashed, hung "
        "or did not stop, a duplicate day, days with different populations) still exits 1",
    )
    a = ap.parse_args(argv)
    week = merge([json.loads(p.read_text()) for p in a.jobs], a.target, a.days, a.parts, a.score)
    a.out.write_text(json.dumps(week, indent=1))
    print(
        json.dumps(
            {
                k: week[k]
                for k in (
                    "messages",
                    "new_orders",
                    "trades",
                    "target_met",
                    "incident_free",
                    "missing_days",
                )
            }
            | {"incidents": week["incidents"][:20]},
            indent=1,
        )
    )
    return exit_status(week, a.incidents_ok)


if __name__ == "__main__":
    raise SystemExit(main())
