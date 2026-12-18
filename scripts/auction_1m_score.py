#!/usr/bin/env python3
"""Scores the 1M auctions/s cell (bench/predictions/2026-12-17-auction-1m.md).

  auction_1m_score.py build OUT.json RUN=RAW.json [RUN=RAW.json ...]
  auction_1m_score.py check OUT.json

`build` takes each runner's raw scripts/auction_1m.py result (RUN is its offload
run id), keeps it whole, and adds a summary per runner and the claims' verdicts.
`check` recomputes every summary and verdict from the raw results kept in OUT and
exits 1 if any differs. A claim holds only if it holds on every runner; a figure
that is missing (a row not run, a value not recorded) makes its claim false.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-17-auction-1m.md"
ANCHOR = "bench/results/ceiling-auction-gha-49431811810-20261215.json"
BLOCKS = 3
TARGET_RATE = 1_050_000
TARGET_AGGREGATE = 1_000_000
HEADROOM_RATE = 1_500_000
KEEP_UP = 0.98  # a round keeps up when its aggregate is at least this share of offered
SERVER_US_MAX = 2.5
LOADGEN_US_MAX = 1.5
BUSY_CORES_MAX = 3.6
GRPC_RATIO_MAX = 0.1
LOG_US_MAX = 0.3
SHARD_RATIO_MAX = 0.75
P99_NS_MAX = 2_000_000
ANCHOR_SLOW = 0.85
# Every binary row the prediction runs: claim 2 covers each round of each.
BIN_ROWS = [f"bin-s2@{r}" for r in (500_000, 1_050_000, 1_500_000, 2_000_000)] + [
    f"bin-s1@{r}" for r in (750_000, 1_050_000, 1_500_000)
]  # a runner's core rate under this share of the anchor's is flagged


def rounds_of(raw: dict, row: str) -> list[dict]:
    return [r for r in raw.get("rounds", []) if r.get("row") == row]


def bin_rows(raw: dict, cell: str) -> list[str]:
    return sorted(
        {r["row"] for r in raw.get("rounds", []) if r.get("cell") == cell},
        key=lambda name: int(name.split("@")[1]),
    )


def exactly_once(r: dict) -> list[str]:
    """Claim 2 for one binary round: the reasons it fails (empty when it holds)."""
    why = []
    lg = r.get("loadgen") or {}
    shards = r.get("per_shard") or []
    if r.get("rc") != 0:
        why.append(f"loadgen rc {r.get('rc')}")
    count = r.get("count")
    answered = lg.get("answered")
    if not count or answered != count:
        why.append(f"answered {answered} of {count}")
    for k in ("errors", "order_errors", "malformed"):
        if lg.get(k) != 0:
            why.append(f"{k} {lg.get(k)}")
    per = lg.get("per_target_answered")
    if not isinstance(per, list) or len(per) != len(shards) or len(shards) != r.get("shards"):
        why.append("per-shard answers missing")
        return why
    if sum(per) != count:
        why.append(f"per-shard answers sum {sum(per)} != {count}")
    for s, n in zip(shards, per, strict=True):
        c = s.get("counters") or {}
        v = s.get("verify") or {}
        tag = f"shard {s.get('shard')}"
        if s.get("rc") != 0:
            why.append(f"{tag} rc {s.get('rc')}")
        figs = {
            "answered": n,
            "auctions": c.get("auctions"),
            "binary_requests": c.get("binary_requests"),
            "binary_settled": c.get("binary_settled"),
            "binary_responses": c.get("binary_responses"),
            "log_auctions": v.get("log_auctions"),
            "answers_checked": v.get("answers_checked"),
        }
        if len(set(figs.values())) != 1 or None in figs.values():
            why.append(f"{tag} counts differ {figs}")
        if v.get("rc") != 0 or not v.get("replay_identical") or not v.get("answers_identical"):
            why.append(f"{tag} verify rc {v.get('rc')}")
        if v.get("replay_mismatches") != 0 or v.get("answers_differ") != 0:
            why.append(f"{tag} mismatches {v.get('replay_mismatches')}/{v.get('answers_differ')}")
    return why


def keeps_up(r: dict) -> bool:
    agg, off = r.get("aggregate_per_s"), r.get("offered_per_s")
    return not exactly_once(r) and agg is not None and bool(off) and agg >= KEEP_UP * off


def ceiling(raw: dict, cell: str) -> dict:
    """The highest offered rate at which every round of the cell keeps up (all BLOCKS
    present), and the worst of those rounds' aggregate rates; 0 when none does."""
    best = {"offered_per_s": 0, "aggregate_per_s": 0.0}
    for row in bin_rows(raw, cell):
        rs = rounds_of(raw, row)
        if len(rs) == BLOCKS and all(keeps_up(r) for r in rs):
            best = {
                "offered_per_s": rs[0]["offered_per_s"],
                "aggregate_per_s": min(r["aggregate_per_s"] for r in rs),
            }
    return best


def spread(vals: list) -> float | None:
    v = [x for x in vals if x is not None]
    return round(max(v) - min(v), 4) if len(v) == len(vals) and v else None


def summarize(raw: dict, anchor: dict | None) -> dict:
    rows = raw.get("rows", [])
    per_row = {}
    for row in rows:
        rs = rounds_of(raw, row)
        cell = rs[0].get("cell") if rs else None
        if cell in ("core", "core-log"):
            vals = {
                "auctions_per_s": [r.get("auctions_per_s") for r in rs],
                "cpu_us_per_auction": [r.get("cpu_us_per_auction") for r in rs],
            }
        elif cell == "grpc":
            vals = {
                "achieved_per_s": [r.get("achieved_per_s") for r in rs],
                "server_cpu_us_per_auction": [r.get("server_cpu_us_per_auction") for r in rs],
            }
        else:
            vals = {
                "aggregate_per_s": [r.get("aggregate_per_s") for r in rs],
                "server_cpu_us_per_auction": [r.get("server_cpu_us_per_auction") for r in rs],
                "loadgen_cpu_us_per_auction": [r.get("loadgen_cpu_us_per_auction") for r in rs],
                "machine_busy_cores": [r.get("machine_busy_cores") for r in rs],
                "response_p99_ns": [
                    (r.get("loadgen") or {}).get("response_ns", {}).get("p99") for r in rs
                ],
                "max_behind_schedule_ns": [
                    (r.get("loadgen") or {}).get("max_behind_schedule_ns") for r in rs
                ],
                "dirty_peak_kb": [r.get("dirty_peak_kb") for r in rs],
                "exactly_once_failures": [exactly_once(r) for r in rs],
            }
        per_row[row] = {
            "rounds": len(rs),
            "blocks": [r.get("block") for r in rs],
            **vals,
            "aa_spread": {
                k: spread(v)
                for k, v in vals.items()
                if k != "exactly_once_failures"
                and all(isinstance(x, int | float) for x in v if x is not None)
            },
        }
    core = rounds_of(raw, "core")
    core_rate = min((r.get("auctions_per_s") or 0) for r in core) if core else None
    anchor_rate = None
    if anchor:
        same = [
            r["summary"]["inproc"]["one_process_per_s"]
            for r in anchor.get("runners", [])
            if (r.get("summary") or {}).get("cpu_model") == raw.get("cpu_model")
            and (r.get("summary") or {}).get("inproc")
        ]
        anchor_rate = max(same) if same else None
    return {
        "cpu_model": raw.get("cpu_model"),
        "commit": raw.get("commit"),
        "partial": raw.get("partial"),
        "rows": per_row,
        "ceiling": {c: ceiling(raw, c) for c in ("bin-s2", "bin-s1")},
        "speed_anchor": {
            "core_per_s_min": core_rate,
            "anchor_one_process_per_s": anchor_rate,
            "ratio": round(core_rate / anchor_rate, 4) if core_rate and anchor_rate else None,
            "slow_flag": bool(core_rate and anchor_rate and core_rate < ANCHOR_SLOW * anchor_rate),
        },
    }


def claims_for(raw: dict) -> dict:
    """Each claim's verdict on one runner, with the figures it was judged on."""
    target = rounds_of(raw, f"bin-s2@{TARGET_RATE}")
    full = len(target) == BLOCKS
    c = {}

    aggs = [r.get("aggregate_per_s") for r in target]
    c["1"] = {
        "aggregates": aggs,
        "holds": full
        and all(a is not None and a >= TARGET_AGGREGATE for a in aggs)
        and all(not exactly_once(r) for r in target),
    }

    bins = [r for r in raw.get("rounds", []) if r.get("cell") in ("bin-s1", "bin-s2")]
    fails = {f"{r['row']}#{r['block']}": exactly_once(r) for r in bins if exactly_once(r)}
    short = [row for row in BIN_ROWS if len(rounds_of(raw, row)) != BLOCKS]
    c["2"] = {
        "rounds": len(bins),
        "failures": fails,
        "rows_short": short,
        "holds": not fails and not short,
    }

    grpc = [
        r.get("server_cpu_us_per_auction") for r in raw.get("rounds", []) if r.get("cell") == "grpc"
    ]
    srv = [r.get("server_cpu_us_per_auction") for r in target]
    lgc = [r.get("loadgen_cpu_us_per_auction") for r in target]
    busy = [r.get("machine_busy_cores") for r in target]
    grpc_min = min(grpc) if grpc and None not in grpc else None
    ratio = max(srv) / grpc_min if grpc_min and srv and None not in srv else None
    c["3"] = {
        "server_us": srv,
        "loadgen_us": lgc,
        "busy_cores": busy,
        "grpc_server_us_min": grpc_min,
        "ratio_to_grpc": None if ratio is None else round(ratio, 4),
        "holds": full
        and None not in srv + lgc + busy
        and max(srv) <= SERVER_US_MAX
        and max(lgc) <= LOADGEN_US_MAX
        and max(busy) <= BUSY_CORES_MAX
        and ratio is not None
        and ratio <= GRPC_RATIO_MAX,
    }

    head = rounds_of(raw, f"bin-s2@{HEADROOM_RATE}")
    c["4"] = {
        "aggregates": [r.get("aggregate_per_s") for r in head],
        "holds": len(head) == BLOCKS and all(keeps_up(r) for r in head),
    }

    diffs = []
    for b in range(BLOCKS):
        core = [r for r in rounds_of(raw, "core") if r.get("block") == b]
        log = [r for r in rounds_of(raw, "core-log") if r.get("block") == b]
        if len(core) != 1 or len(log) != 1:
            diffs.append(None)
            continue
        x, y = core[0].get("cpu_us_per_auction"), log[0].get("cpu_us_per_auction")
        ok = x is not None and y is not None and core[0].get("rc") == 0 and log[0].get("rc") == 0
        diffs.append(round(y - x, 4) if ok else None)
    c["5"] = {
        "log_us_by_block": diffs,
        "holds": None not in diffs and len(diffs) == BLOCKS and max(diffs) <= LOG_US_MAX,
    }

    s1, s2 = ceiling(raw, "bin-s1"), ceiling(raw, "bin-s2")
    c["6"] = {
        "bin_s1": s1,
        "bin_s2": s2,
        "ratio": round(s1["aggregate_per_s"] / s2["aggregate_per_s"], 4)
        if s2["aggregate_per_s"]
        else None,
        "holds": s2["aggregate_per_s"] > 0
        and s1["aggregate_per_s"] <= SHARD_RATIO_MAX * s2["aggregate_per_s"],
    }

    p99 = [(r.get("loadgen") or {}).get("response_ns", {}).get("p99") for r in target]
    c["7"] = {
        "response_p99_ns": p99,
        "holds": full and None not in p99 and max(p99) <= P99_NS_MAX,
    }
    return c


def score(runners: list[dict], anchor: dict | None) -> dict:
    out_runners = []
    for r in runners:
        raw = r["result"]
        out_runners.append(
            {
                "run": r["run"],
                "cpu_model": raw.get("cpu_model"),
                "result": raw,
                "summary": summarize(raw, anchor),
                "claims": claims_for(raw),
            }
        )
    names = sorted({k for r in out_runners for k in r["claims"]}, key=int)
    claims = {
        k: all(r["claims"][k]["holds"] for r in out_runners) and len(out_runners) >= 3
        for k in names
    }
    return {
        "_doc": "1M auctions/s over binary auction entry, scored by scripts/auction_1m_score.py",
        "prediction": PREDICTION,
        "anchor": ANCHOR,
        "runners": out_runners,
        "claims": claims,
        "claims_held": f"{sum(claims.values())} of {len(claims)}",
    }


def load_anchor(repo: Path) -> dict | None:
    p = repo / ANCHOR
    return json.loads(p.read_text()) if p.exists() else None


def main(argv: list[str]) -> int:
    repo = Path(__file__).resolve().parents[1]
    if len(argv) >= 3 and argv[0] == "build":
        runners = []
        for spec in argv[2:]:
            run, _, path = spec.partition("=")
            runners.append({"run": run, "result": json.loads(Path(path).read_text())})
        doc = score(runners, load_anchor(repo))
        Path(argv[1]).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps(doc["claims"]), doc["claims_held"])
        return 0
    if len(argv) == 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        again = score(
            [{"run": r["run"], "result": r["result"]} for r in doc["runners"]],
            load_anchor(repo),
        )
        bad = [k for k in again if again[k] != doc.get(k)]
        if bad:
            print(f"check: {', '.join(bad)} differ from a fresh score", file=sys.stderr)
            return 1
        print(f"check: {doc['claims_held']} claims, every verdict and summary recomputes")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
