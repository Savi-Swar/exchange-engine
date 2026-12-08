#!/usr/bin/env python3
"""Recompute a committed soak summary from the run files committed beside it.

    scripts/summarize_soaks.py kills RUN_ID [--write]
        bench/results/soaks-kills1000-RUN_ID-0.json, -1, ... (the kills1000
        artifacts of one `soaks` run) -> soaks-kills1000-RUN_ID.json

    cd sdk/python && uv run python ../../scripts/summarize_soaks.py ab RUN_ID [--write]
        bench/results/soaks-chaos-ab-RUN_ID/chaos-soak-<segment>-<sync|async>.json
        (the halves of a `chaos_fsync=ab` run) -> soaks-chaos-ab-RUN_ID.json.
        Needs exchange_sdk for chaos-soak-ab's own summary, hence the uv run.
        The quiet-period counts are sums of each half's own `quiet` block: this
        checks the sums, not how the run classified each period.

Without --write the result is compared with the committed summary: exit 0 when
every computed key is equal, 1 with the differing keys otherwise. The keys a
person wrote (`_source`, `change`, and `commit` where the run files do not hold
one) are never computed; --write keeps them from the existing file.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parents[1] / "bench" / "results"
WRITTEN_BY_HAND = ("_source", "change")


def kills(run_id: int) -> dict:
    files = sorted(RESULTS.glob(f"soaks-kills1000-{run_id}-*.json"))
    runs = [json.loads(f.read_text()) for f in files]
    if not runs:
        raise SystemExit(f"no soaks-kills1000-{run_id}-*.json in {RESULTS}")
    failovers = [[k["failover_ms"] for k in r["kill_detail"]] for r in runs]
    # A kill belongs to the group of the later of its two survivors' loops.
    by_late: dict[str, list[float]] = {"none": [], "1_to_5": [], "6_or_more": []}
    refused: list[float] = []
    for r in runs:
        for k in r["kill_detail"]:
            late = max(s["dropped_ticks"] for s in k["survivors"].values())
            group = "none" if late == 0 else "1_to_5" if late <= 5 else "6_or_more"
            by_late[group].append(k["failover_ms"])
            if any(s["refused_leader_alive"] > 0 for s in k["survivors"].values()):
                refused.append(k["failover_ms"])

    def group_summary(v: list[float]) -> dict:
        if not v:
            return {"kills": 0}
        return {
            "kills": len(v),
            "failover_median_ms": round(statistics.median(v), 1),
            "failover_max_ms": max(v),
            "over_100ms": sum(x > 100 for x in v),
        }

    commits = {r["commit"] for r in runs}
    if len(commits) != 1:
        raise SystemExit(f"the runs are of different commits: {commits}")
    return {
        "run_id": run_id,
        "commit": commits.pop(),
        "runs": len(runs),
        "kills_per_run": [r["failover_ms"]["n"] for r in runs],
        "fsync": [r["fsync"] for r in runs],
        "acknowledged": [r["check"]["acknowledged"] for r in runs],
        "lost_acknowledged_total": sum(r["check"]["lost_acknowledged"] for r in runs),
        "duplicate_accepts_total": sum(r["check"]["duplicate_accepts"] for r in runs),
        "failover_median_ms_per_run": [r["failover_ms"]["median"] for r in runs],
        "failover_p90_ms_per_run": [r["failover_ms"]["p90"] for r in runs],
        "failover_p99_ms_per_run": [
            round(statistics.quantiles(v, n=100)[98], 1) for v in failovers
        ],
        "failover_max_ms_per_run": [r["failover_ms"]["max"] for r in runs],
        "under_100ms_per_run": [sum(x < 100 for x in v) for v in failovers],
        "under_100ms_total": sum(sum(x < 100 for x in v) for v in failovers),
        "over_100ms_total": sum(sum(x > 100 for x in v) for v in failovers),
        "extra_elections_within_failovers": [
            r["extra_elections"]["within_failovers"] for r in runs
        ],
        "extra_elections_between_kills": [r["extra_elections"]["between_kills"] for r in runs],
        "kills_traced": sum(len(r["kill_detail"]) for r in runs),
        "by_late_ticks": {g: group_summary(v) for g, v in by_late.items()},
        "with_a_refusal_because_the_leader_counted_alive": group_summary(refused),
    }


MODES = ("sync", "async")
QUIET_KEYS = ("periods", "seconds", "elections", "periods_with_election")


def ab(run_id: int) -> dict:
    from exchange_sdk.chaos_soak import ab_summary

    d = RESULTS / f"soaks-chaos-ab-{run_id}"
    files = sorted(d.glob("chaos-soak-*-*.json"))
    if not files:
        raise SystemExit(f"no halves in {d}")
    loaded = [json.loads(f.read_text()) for f in files]
    half = {
        (h["config"]["segment"], "async" if "-async" in f.name else "sync"): h
        for f, h in zip(files, loaded, strict=True)
    }
    segments = sorted({seg for seg, _ in half})
    if len(half) != 2 * len(segments):
        raise SystemExit("a segment lacks one of its halves")

    def pooled(mode: str) -> dict:
        tot: dict = {k: 0 for k in QUIET_KEYS}
        late = {"loop_late": 0, "leader_loop_late": 0, "slow_fsync": 0}
        tot["with_election"] = {**late, "neither": 0}
        tot["without_election"] = {"periods": 0, **late}
        for seg in segments:
            q = half[seg, mode]["quiet"]
            for k in QUIET_KEYS:
                tot[k] += q[k]
            for part in ("with_election", "without_election"):
                for k in tot[part]:
                    tot[part][k] += q[part][k]
        tot["seconds"] = round(tot["seconds"], 1)
        return tot

    ack = []
    for seg in segments:
        a = {m: half[seg, m]["check"]["acknowledged"] for m in MODES}
        ack.append({"segment": seg, **a, "async_over_sync": round(a["async"] / a["sync"], 4)})
    cfg = half[segments[0], "sync"]["config"]
    return {
        "run_id": run_id,
        **ab_summary(loaded),
        "hours_per_half": cfg["hours"],
        "election_timeout_ms": cfg["election_timeout_ms"],
        "faults_wanted": cfg["faults_wanted"],
        "half_run_first": [min(MODES, key=lambda m, s=seg: half[s, m]["utc"]) for seg in segments],
        "halves": len(half),
        "halves_incident_free": sum(1 for h in half.values() if h["incident_free"]),
        "faults_injected": {m: sum(half[seg, m]["fault_count"] for seg in segments) for m in MODES},
        "lost_acknowledged_total": sum(h["check"]["lost_acknowledged"] for h in half.values()),
        "duplicate_accepts_total": sum(h["check"]["duplicate_accepts"] for h in half.values()),
        "acknowledged_by_runner": ack,
        "acknowledged_largest_difference_pct": round(
            max(abs(a["async_over_sync"] - 1) for a in ack) * 100, 2
        ),
        "quiet_periods_definition": half[segments[0], "sync"]["quiet"]["definition"],
        "quiet_periods": {m: pooled(m) for m in MODES},
        "quiet_periods_by_runner": [
            {
                "segment": seg,
                **{
                    m: {
                        k: half[seg, m]["quiet"][k]
                        for k in (*QUIET_KEYS, "with_election", "without_election")
                    }
                    for m in MODES
                },
            }
            for seg in segments
        ],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("kind", choices=("kills", "ab"))
    ap.add_argument("run_id", type=int)
    ap.add_argument("--write", action="store_true", help="write the summary file")
    a = ap.parse_args(argv)
    name = "soaks-kills1000" if a.kind == "kills" else "soaks-chaos-ab"
    path = RESULTS / f"{name}-{a.run_id}.json"
    computed = (kills if a.kind == "kills" else ab)(a.run_id)
    committed = json.loads(path.read_text()) if path.exists() else {}
    if a.write:
        kept = {k: v for k, v in committed.items() if k not in computed}
        first = {k: kept.pop(k) for k in ("_source",) if k in kept}
        run = {"run_id": computed.pop("run_id")}
        if "commit" in computed:
            run["commit"] = computed.pop("commit")
        path.write_text(json.dumps(first | run | kept | computed, indent=1) + "\n")
        print(f"wrote {path}")
        return 0
    differing = [k for k in computed if committed.get(k) != computed[k]]
    extra = [k for k in committed if k not in computed and k not in (*WRITTEN_BY_HAND, "commit")]
    for k in differing:
        print(f"{k}: computed {computed[k]!r}, committed {committed.get(k)!r}")
    for k in extra:
        print(f"{k}: in the committed summary and not computed")
    print(f"{path.name}: {len(computed)} keys computed, {len(differing) + len(extra)} differ")
    return 1 if differing or extra else 0


if __name__ == "__main__":
    sys.exit(main())
