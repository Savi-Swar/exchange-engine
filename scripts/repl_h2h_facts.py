#!/usr/bin/env python3
"""What the etcd head-to-head's record says beside the scored claims, read after the series.

  repl_h2h_facts.py build RECORD.json OUT.json   derive the facts from the scorer's record
  repl_h2h_facts.py check RECORD.json OUT.json   recompute them and compare (exit 1: different)
  repl_h2h_facts.py build-more|check-more RECORD.json OUT.json   the same for the second file
  repl_h2h_facts.py build-leader|check-leader RECORD.json OUT.json   and for the third

None of this is part of a claim: it was written after the series had ended and the scorer
(scripts/repl_h2h_score.py) had printed its outcome. Every figure comes from the raw rung
records that outcome keeps. Derived here:

- the 60 s rungs (`sustain`): what each side acknowledged per second, attempt by attempt,
  each side at its own highest passing rate of the job (so the two sides were offered
  different rates), and each system's worse and better attempt beside the other's;
- leader changes: timed attempts (ladder and 60 s rungs) whose record says the leader did not
  stay (another leader, or a member's term or leader-change count moved), with every member
  alive, by arm, by CPU model and by offered rate (a split is a pattern, not a cause), and
  how many per-rung correctness checks failed;
- what the scorer credited each side with at each claim, and the run orders under 1x;
- the durability check's sync counts, summed over the members (least and most of the jobs);
- where the members' files were: the work disk's file system and mount options;
- which CPU models the jobs ran on, and the run orders at or over the threshold on each.

The second file (`more_facts`) was added after the first had been pushed, which stays as it is:

- the machine under each job (kernel, the work disk's device, memory) beside the run orders in
  which a gRPC claim's ratio reached the threshold;
- how far each side's 60 s attempts were from passing: failed requests as a share of what was
  offered, and the client's send lag as the client-limited rule reads it.

The third file (`leader_facts`) splits the attempts that failed the rule's leader check, which
the first calls leader changes: an election, or one follower that lost the leader and found the
same one again at the same term.

It states no cause for any of them. Acknowledged rates are kept unrounded.
"""

from __future__ import annotations

import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repl_h2h_rules as R
import repl_h2h_score as S

GRPC = (R.OURS_GRPC, R.ETCD)


def timed(raw: dict, kind: str | None = None) -> list[dict]:
    """The ladder and sustain attempts of one job (those of one kind, if named)."""
    return [
        r
        for r in raw["records"]
        if r.get("kind") in ((kind,) if kind else ("ladder", "sustain"))
        and r.get("named_rate") is not None
    ]


def sustain_of(raw: dict, system: str) -> dict:
    rs = [r for r in timed(raw, "sustain") if r["system"] == system]
    acked = [R.acked_per_s(r) for r in rs]
    return {
        "offered_per_s": rs[0]["named_rate"],
        "acked_per_s": acked,
        "worse_per_s": min(acked),
        "better_per_s": max(acked),
        "acked_pct_of_offered": [100 * r["client"]["acked"] / r["client"]["offered"] for r in rs],
        "why_failed_300_ms": [R.why_fails(r, system, 300) for r in rs],
        "client_limited_300_ms": [R.client_limited(r, 300) for r in rs],
        "leader_changed": [r["leader_stable"] is not True for r in rs],
    }


def sync_sums(raw: dict, system: str, field: str) -> int:
    """The durability check's syncs over the three members (a system's own counter, or the
    calls strace saw), for its 2,000 serial writes before anything was timed."""
    (r,) = (r for r in raw["records"] if r["kind"] == "serial" and r["system"] == system)
    return sum(r[field])


def leader_split(rows: list[tuple[str, int, bool]]) -> dict:
    """One arm's attempts, each (CPU model, offered rate, leader changed): by model, and on
    either side of the lowest offered rate at which the leader changed."""
    by_model: dict[str, dict] = {}
    for model, _, moved in rows:
        m = by_model.setdefault(model, {"attempts": 0, "leader_changed": 0})
        m["attempts"] += 1
        m["leader_changed"] += moved
    out: dict = {"by_model": by_model}
    at = [rate for _, rate, moved in rows if moved]
    if at:
        below = [rate for _, rate, _ in rows if rate < min(at)]
        out["by_rate"] = {
            "lowest_changed_per_s": min(at),
            "attempts_from_there_up": len(rows) - len(below),
            "highest_rate_below_per_s": max(below, default=None),
            "attempts_below": len(below),
        }
    top = [moved for _, rate, moved in rows if rate == R.COARSE[-1]]
    return out | {"at_ladder_top": {"attempts": len(top), "leader_changed": sum(top)}}


def credited(doc: dict, claim: str) -> dict:
    """What the scorer credited each side with over the run orders that have a ratio, and in
    how many of them ours came out under etcd."""
    cells = [
        p["ratios"][claim]
        for e in doc["series"]["jobs"]
        if e["void"] is None
        for p in e["scored"]["pairs"]
    ]
    with_ratio = [c for c in cells if c["ratio"] is not None]
    span = {
        k: {"min": min(c[k] for c in with_ratio), "max": max(c[k] for c in with_ratio)}
        for k in ("ours_per_s", "etcd_per_s")
    }
    return {
        **span,
        "run_orders": len(cells),
        "with_ratio": len(with_ratio),
        "ratio_under_1": sum(c["ratio"] < 1 for c in with_ratio),
    }


def facts(doc: dict) -> dict:
    if not doc["series"]["ended"]:
        raise SystemExit("the series is still open: nothing is read from it")
    jobs, attempts = [], {s: {"attempts": 0, "leader_changed": 0} for s in R.ARMS}
    syncs: dict[str, dict[str, list[int]]] = {
        s: {f: [] for f in ("counter_syncs", "strace_syncs")} for s in GRPC
    }
    split: dict[str, list[tuple[str, int, bool]]] = {s: [] for s in R.ARMS}
    died = failed_checks = 0
    for entry, j in zip(doc["series"]["jobs"], doc["raw"], strict=True):
        if entry["void"] is not None:
            continue
        raw = j["raw"]
        for r in timed(raw):
            a = attempts[r["system"]]
            a["attempts"] += 1
            a["leader_changed"] += r["leader_stable"] is not True
            split[r["system"]].append(
                (raw["host"]["cpu_models"][0], r["named_rate"], r["leader_stable"] is not True)
            )
            died += r["members_alive"] is not True
            failed_checks += r["check"] is not None
        for system, fields in syncs.items():
            for field, sums in fields.items():
                sums.append(sync_sums(raw, system, field))
        mount = raw["host"]["work_mount"]
        opts = mount["options"].split(",")
        jobs.append(
            {
                "dispatch": entry["dispatch"],
                "offload_run": j["id"].split("-")[1],
                "cpu_model": raw["host"]["cpu_models"][0],
                "fs": mount["fs"],
                "mount_options": [o for o in opts if o in ("nobarrier", "data=writeback")],
                "sustain": {s: sustain_of(raw, s) for s in GRPC},
            }
        )
    ours, etcd = ([j["sustain"][s] for j in jobs] for s in GRPC)
    by_side = list(zip(GRPC, (ours, etcd), strict=True))
    models: dict[str, dict] = {}
    for entry in (e for e in doc["series"]["jobs"] if e["void"] is None):
        m = models.setdefault(entry["scored"]["cpu_model"], {"jobs": 0, "run_orders": 0})
        m["jobs"] += 1
        m["run_orders"] += len(entry["scored"]["pairs"])
        for claim in S.CLAIMS:
            at = [p["ratios"][claim]["ratio"] for p in entry["scored"]["pairs"]]
            m[f"{claim}_at_threshold"] = m.get(f"{claim}_at_threshold", 0) + sum(
                x is not None and x >= S.THRESHOLD for x in at
            )
    return {
        "what": "read from the record after the series ended; part of no claim",
        "record_commit": doc["commit"],
        "sustain_window_s": R.SUSTAIN_WINDOW_S,
        "ladder_window_s": R.WINDOW_S,
        "ladder_top_per_s": R.COARSE[-1],
        "jobs": jobs,
        "sustain": {
            "jobs": len(jobs),
            "jobs_failed_300_ms": {
                s: sum(None not in j["sustain"][s]["why_failed_300_ms"] for j in jobs) for s in GRPC
            },
            "attempts": {s: sum(len(x["acked_per_s"]) for x in rows) for s, rows in by_side},
            "why_failed_300_ms": {
                s: dict(Counter(w for x in rows for w in x["why_failed_300_ms"]))
                for s, rows in by_side
            },
            "client_limited_300_ms": {
                s: sum(sum(x["client_limited_300_ms"]) for x in rows) for s, rows in by_side
            },
            "acked_pct_of_offered": {
                s: {
                    "min": min(min(x["acked_pct_of_offered"]) for x in rows),
                    "max": max(max(x["acked_pct_of_offered"]) for x in rows),
                }
                for s, rows in by_side
            },
            "acked_per_s": {
                s: {
                    "min": min(x["worse_per_s"] for x in rows),
                    "max": max(x["better_per_s"] for x in rows),
                }
                for s, rows in by_side
            },
            "offered_per_s": {
                s: {
                    "min": min(x["offered_per_s"] for x in rows),
                    "max": max(x["offered_per_s"] for x in rows),
                }
                for s, rows in by_side
            },
            "ours_worse_under_etcd_worse": sum(
                a["worse_per_s"] < b["worse_per_s"] for a, b in zip(ours, etcd, strict=True)
            ),
            "ours_better_under_etcd_better": sum(
                a["better_per_s"] < b["better_per_s"] for a, b in zip(ours, etcd, strict=True)
            ),
        },
        "leader": {s: a | leader_split(split[s]) for s, a in attempts.items()},
        "serial_syncs": {
            s: {f: {"min": min(v), "max": max(v)} for f, v in by.items()} for s, by in syncs.items()
        },
        "credited": {c: credited(doc, c) for c in S.CLAIMS},
        "members_died": died,
        "checks_failed": failed_checks,
        "models": models,
    }


def more_facts(doc: dict) -> dict:
    if not doc["series"]["ended"]:
        raise SystemExit("the series is still open: nothing is read from it")
    jobs, rungs = [], {s: [] for s in GRPC}
    for entry, j in zip(doc["series"]["jobs"], doc["raw"], strict=True):
        if entry["void"] is not None:
            continue
        host, pairs = j["raw"]["host"], entry["scored"]["pairs"]
        for r in timed(j["raw"], "sustain"):
            rungs[r["system"]].append(r)
        ratios = [p["ratios"][c]["ratio"] for c in S.CLAIMS if c != "C2" for p in pairs]
        jobs.append(
            {
                "dispatch": entry["dispatch"],
                "cpu_model": host["cpu_models"][0],
                "kernel": host["kernel"],
                "work_device": host["work_mount"]["device_kind"],
                "mem_total_kb": host["mem_total_kb"],
                "grpc_ratios_at_threshold": sum(x is not None and x >= S.THRESHOLD for x in ratios),
            }
        )
    sustain = {}
    for system, rs in rungs.items():
        failed = [100 * r["client"]["errors"] / r["client"]["offered"] for r in rs]
        # the p99's bucket, upper edge: what the client-limited rule compares with its limit
        lag = [R.send_lag_p99_upper_ns(r) / 1e6 for r in rs]
        sustain[system] = {
            "attempts": len(rs),
            "failed_pct_of_offered": {"min": min(failed), "max": max(failed)},
            "attempts_failed_under_1_pct": sum(x < 1 for x in failed),
            "send_lag_rule_reading_ms": {"min": min(lag), "max": max(lag)},
        }
    return {
        "what": "read from the record after the first facts file was pushed; part of no claim",
        "record_commit": doc["commit"],
        "late_over_ms": 300 / R.LAG_BOUND_DIVISOR,
        "jobs": jobs,
        "sustain": sustain,
    }


def leader_facts(doc: dict) -> dict:
    """The attempts that failed the rule's leader check (same leader, same term on every member,
    no member saw a change), by what the members' own counters say happened."""
    if not doc["series"]["ended"]:
        raise SystemExit("the series is still open: nothing is read from it")
    rows: dict[str, list[tuple[str, bool, list[dict]]]] = {s: [] for s in R.ARMS}
    for entry, j in zip(doc["series"]["jobs"], doc["raw"], strict=True):
        if entry["void"] is not None:
            continue
        model = j["raw"]["host"]["cpu_models"][0]
        for r in timed(j["raw"]):
            rows[r["system"]].append((model, r["leader_stable"] is True, r["after"]))
    out = {}
    for system, attempts in rows.items():
        # Every attempt is a fresh cluster, so those that passed end at its first leader's term.
        (first,) = {m["term"] for _, stable, ms in attempts if stable for m in ms}
        split: dict[str, Counter] = {"election": Counter(), "follower_refound_leader": Counter()}
        for model, stable, members in attempts:
            if stable:
                continue
            terms = {m["term"] for m in members}
            seen = sorted((m["leader_changes"], m["role"]) for m in members)
            if min(terms) > first and seen[0][0] > 1:
                split["election"][model] += 1
            elif terms == {first} and [n for n, _ in seen] == [1, 1, 2] and seen[2][1] != "leader":
                split["follower_refound_leader"][model] += 1
            else:
                raise SystemExit(f"{system}: neither an election nor a refound leader: {members}")
        out[system] = {
            "attempts": len(attempts),
            "first_term": first,
            "failed_leader_check": sum(not stable for _, stable, _ in attempts),
            **{k: {"attempts": v.total(), "by_model": dict(v)} for k, v in split.items()},
        }
    return {
        "what": "read from the record after the second facts file was pushed; part of no claim",
        "record_commit": doc["commit"],
        "leader_check": out,
    }


COMMANDS = {
    "build": facts,
    "check": facts,
    "build-more": more_facts,
    "check-more": more_facts,
    "build-leader": leader_facts,
    "check-leader": leader_facts,
}


def main(argv: list[str]) -> int:
    if len(argv) != 4 or argv[1] not in COMMANDS:
        print(__doc__, file=sys.stderr)
        return 2
    again = json.loads(json.dumps(COMMANDS[argv[1]](json.loads(Path(argv[2]).read_text()))))
    if argv[1].startswith("build"):
        Path(argv[3]).write_text(json.dumps(again, indent=1, sort_keys=True) + "\n")
        return 0
    same = again == json.loads(Path(argv[3]).read_text())
    print(f"check: {'same' if same else 'DIFFERENT'}")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
