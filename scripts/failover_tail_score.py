"""Score bench/predictions/2026-12-13-binary-client-redirect.md: the binary client's
failover tail after the one-redirect-per-batch fix.

  uv run python ../scripts/failover_tail_score.py <campaign.json>

<campaign.json> is a binrepl_score.py campaign-build file (four runners, seeds 1-20,
50 failures each). Percentiles are nearest-rank: sorted(v)[min(n - 1, int(p * n))].
"""

from __future__ import annotations

import importlib.util
import itertools
import json
import statistics
import sys
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "binrepl_score", Path(__file__).with_name("binrepl_score.py")
)
br = importlib.util.module_from_spec(spec)
spec.loader.exec_module(br)

# The 2026-12-13 campaign before the fix (offload 49056414081, 49056424002,
# 49056435668, 49056446408; bench/results/binrepl-campaign-gha-49056414081-20261213.json).
BASELINE = {
    "n": 1000,
    "over_300": 300,
    "median": 90.1,
    "p90": 553.8,
    "p99": 610.7,
    "max": 657.7,
}
GAP_MS = 100.0  # a stall after a leader-unknown answer


def pct(v: list[float], p: float) -> float:
    s = sorted(v)
    return s[min(len(s) - 1, int(p * len(s)))]


def stalls_after_leader_unknown(timeline: list) -> int:
    """Gaps over GAP_MS from a NotLeader(-1) answer to the client's next event."""
    n = 0
    for a, b in itertools.pairwise(timeline):
        if a[0] == "..." or b[0] == "...":
            continue
        if a[1] == "not_leader" and a[2].endswith("-> -1") and b[0] - a[0] > GAP_MS:
            n += 1
    return n


def score(d: dict) -> dict:
    fos = [f for x in d["runners"] for r in x["runs"] for f in r["failovers"]]
    ms = [f["failover_ms"] for f in fos if f.get("failover_ms") is not None]
    camp = br.score_campaign(d["runners"])
    stalls = sum(stalls_after_leader_unknown(f.get("client_timeline", [])) for f in fos)
    with_timeline = sum(1 for f in fos if f.get("client_timeline"))
    got = {
        "n": len(ms),
        "over_300": sum(v > 300 for v in ms),
        "median": round(statistics.median(ms), 1),
        "p90": pct(ms, 0.90),
        "p99": pct(ms, 0.99),
        "max": max(ms),
        "stalls_after_leader_unknown": stalls,
        "failovers_with_timeline": with_timeline,
        "campaign_held_count": camp["held_count"],
    }
    held = {
        "R1_campaign_safety_7_of_7": camp["held_count"] == 7,
        "R2_at_most_10_of_1000_over_300ms": got["n"] == 1000 and got["over_300"] <= 10,
        "R3_p90_at_most_200ms_and_p99_at_most_350ms": got["p90"] <= 200
        and got["p99"] <= 350,
        "R4_max_at_most_450ms": got["max"] <= 450,
        "R5_median_at_most_85ms": got["median"] <= 85,
        "R6_no_stall_after_a_leader_unknown_answer": with_timeline == got["n"]
        and stalls == 0,
    }
    return {
        "got": got,
        "baseline": BASELINE,
        "held": held,
        "held_count": sum(held.values()),
    }


def main(argv: list[str]) -> int:
    """<file>: print the score. write <file>: store it in the file as "tail" (the README
    cites it there). check <file>: the stored "tail" matches a fresh score."""
    if len(argv) == 2 and argv[0] in ("write", "check"):
        p = Path(argv[1])
        d = json.loads(p.read_text())
        s = score(d)
        if argv[0] == "check":
            ok = d.get("tail") == s
            print("tail block matches" if ok else "tail block MISMATCH")
            return 0 if ok else 1
        d["tail"] = s
        p.write_text(json.dumps(d, indent=1) + "\n")
        return 0
    if len(argv) != 1:
        print(__doc__)
        return 2
    print(json.dumps(score(json.loads(Path(argv[0]).read_text())), indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
