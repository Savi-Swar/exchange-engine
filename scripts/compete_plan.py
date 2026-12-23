"""The compete-week workflow's plan step: its inputs (environment) to job outputs.

    python3 scripts/compete_plan.py >> "$GITHUB_OUTPUT"

Every input is checked here, so a bad dispatch fails before a runner builds anything.
Standard library only: the plan job has no uv environment. Tested by
tools/tests/test_compete_plan.py.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping

# A day's wall-time cap plus setup (apt, build ~10 min) and the after-day checks
# (replay, reconcile, daily boards; ~35 min allowed) must fit the job.
MARGIN_S, JOB_S = 45 * 60, 350 * 60


def plan(env: Mapping[str, str]) -> list[str]:
    """The step's output lines (key=value); SystemExit naming the first bad input."""
    out = []
    d = int(env["DAYS"])
    t = int(env["TARGET"])
    out.append("days=" + json.dumps(list(range(d))))
    # one matrix entry per job: the week is one job per day at BOTS; the diag
    # ladder is day 0 at 50, 100 and 200 bots (capacity vs gateway, same commit)
    diag = env["DIAG"] == "1"
    ab = env["AB"] == "1"
    if diag:
        jobs = [
            {"day": 0, "bots": b, "name": f"day-0-{b}bots", "ab": 0}
            for b in (50, 100, 200)
        ]
    elif ab:
        jobs = [{"day": 0, "bots": 200, "name": "ab-200bots", "ab": 1}]
    else:
        bots = int(env["BOTS"])
        jobs = [{"day": i, "bots": bots, "name": f"day-{i}", "ab": 0} for i in range(d)]
    out.append("jobs=" + json.dumps(jobs))
    out.append(f"diag={int(diag or ab)}")
    out.append(f"n={d}")
    out.append(f"per_day={-(-t // d)}")
    for k in ("BOTS", "TARGET", "DAY_SECONDS", "TICK_MS", "SEED"):
        out.append(f"{k.lower()}={int(env[k])}")
    out.append("commit=" + env["HEAD"][:7])
    if env["HOST_IMPL"] not in ("cpp", "python"):
        raise SystemExit(f"host_impl {env['HOST_IMPL']!r}: cpp or python")
    out.append("host_impl=" + env["HOST_IMPL"])
    if not re.fullmatch(r"[a-z]+=[0-9]+(,[a-z]+=[0-9]+)*", env["THINK_MS"]):
        raise SystemExit(f"think_ms {env['THINK_MS']!r}: want kind=ms,kind=ms,...")
    out.append("think_ms=" + env["THINK_MS"])
    out.append(f"flood_burst={int(env['FLOOD_BURST'])}")
    delay = float(env["BADFIX_DELAY_S"])
    if not 0 <= delay < float("inf"):  # false for nan too
        raise SystemExit(
            f"badfix_delay_s {env['BADFIX_DELAY_S']!r}: seconds, 0 or more"
        )
    out.append(f"badfix_delay_s={delay}")
    if env["INCIDENTS_FAIL"] not in ("true", "false"):
        raise SystemExit(f"incidents_fail {env['INCIDENTS_FAIL']!r}: true or false")
    out.append(
        "incidents_ok=" + ("" if env["INCIDENTS_FAIL"] == "true" else "--incidents-ok")
    )
    # A day in parts: one more job per day, chained (part 1 resumes part 0's logs).
    parts = int(env.get("PARTS", "1"))
    if parts not in (1, 2):
        raise SystemExit(f"parts {env['PARTS']!r}: 1 or 2")
    if parts == 2 and (diag or ab):
        raise SystemExit("parts 2: a full week only (not compete-diag or compete-ab)")
    if parts == 2 and env["HOST_IMPL"] != "cpp":
        raise SystemExit("parts 2: host_impl cpp (the bots adopt their orders in sdk_bot_host)")
    out.append(f"parts={parts}")
    jobs2 = [j | {"name": f"{j['name']}-part1"} for j in jobs] if parts == 2 else []
    out.append("jobs2=" + json.dumps(jobs2))
    unit = env.get("UNIT", "messages")
    if unit not in ("messages", "new_orders"):
        raise SystemExit(f"unit {unit!r}: messages or new_orders")
    out.append("unit=" + unit)
    # the day closes on New orders (counted in the shard logs) instead of messages
    out.append("day_orders=" + (f"--day-orders {-(-t // d)}" if unit == "new_orders" else ""))
    if int(env["DAY_SECONDS"]) + MARGIN_S > JOB_S:
        raise SystemExit(
            f"day_seconds {env['DAY_SECONDS']} + {MARGIN_S} s margin > {JOB_S} s job timeout"
        )
    return out


if __name__ == "__main__":
    print("\n".join(plan(os.environ)))
