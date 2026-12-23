#!/usr/bin/env python3
"""Scores the faulty-week cell (bench/predictions/2026-12-23-auction-faults.md).

  auction_faults_score.py build OUT.json --commit SHA RUN=RAW.json [RUN=RAW.json ...]
  auction_faults_score.py check OUT.json
  auction_faults_score.py logtable LOG --day D [--anchor SEQ ...]   (on the runner)

`logtable` reads the exchange's own log (`auctions.bin`, auction/auction_log.h) and
prints, as JSON, each advertiser's daily budget (its 'R' record), its spend in each day
(the clearing prices of the auctions it won; day = (seq - 1) // D, as the server rolls
over), the auctions per day, the log's sha256, and for each anchor seq the auctions from
it to the first that saw a bid from each advertiser. scripts/auction_faults.py calls it on
the runner, where the log is (a few hundred MB; it is not kept), and stores the table in
its raw result.

`build` takes each runner's raw result (RUN is its offload run id), keeps it whole, and
adds a summary per runner and the claims' verdicts. SHA is the scored commit: a runner
whose raw `commit` differs fails every claim. `check` recomputes every summary and
verdict from the raw results and commit kept in OUT and exits 1 if any differs. A claim
holds only if it holds on exactly 3 runners with distinct ids; a missing figure makes its
claim false.
"""

from __future__ import annotations

import hashlib
import json
import struct
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-23-auction-faults.md"
LOCAL = 4  # advertisers 0..3 are the in-process bidders; B0..B3 are 4..7
B0, B1, B2, B3 = 4, 5, 6, 7

# Bounds (set from exploration; the prediction states each with its resolution).
RTT_P999_US_MAX = 54_525  # claim 2: even phases' RTT p99.9, a bucket lower bound (< 56.62 ms)
RTT_MAX_US_MAX = 70_000  # claim 3: even phases' largest RTT (exact)
FAULT_FACTOR = 1.5  # claims 4, 5: x R x (tmax + 5 ms), plus one probe a breaker window, plus:
FAULT_SLACK = 10
STALL_SKIP_MIN = 0.9  # claims 4, 5: skipped share of the fault's expected auctions
RECOVERY_S = 2.5  # claim 6: first B2 bid within R x this many auctions of the phase start
HEALTHY_FAIL_MAX = 0.001  # claim 7: B0 timeouts + errors over requests, even phases
FLAKY_BAND = (0.045, 0.055)  # claim 8: B1 timeouts over requests, even phases
FLAKY_SKIP_MAX = 0.05  # claim 8: B1 skipped over auctions, even phases
BURST_SKIP_MIN = 0.05  # claim 9: B1 skipped over auctions on the burst day (the limit shows)
PACING_DEV_MAX = 0.01  # claim 10: |spend / budget - 1| on every advertiser-day but B3's
PACING_DEV_PCT = 1  # the same bound, compared in integers: 100 x |spend - budget| <= 1 x budget
KEEP_UP = 0.98  # claim 11: achieved over the config's R, every phase

RUNNERS = 3  # a claim holds only if it holds on exactly 3 runners with distinct run ids

# The scored run's configuration: the harness's whole args dict as `--mode week` with its
# defaults writes it (offload checks the repo out under /home/runner/work/offload/offload).
# A raw result whose args differ in any key, value or type is not the scored run: every
# claim is false for it. The bounds above that depend on the config (claims 4 to 6, 11)
# are computed from these args, not typed in.
SCORED_CONFIG = {
    "build": "/home/runner/work/offload/offload/build",
    "mode": "week",
    "rate": 2000,
    "day": 400_000,
    "days": 7,
    "calib": 100_000,
    "fractions": "0.5,0.4,0.4,0.5",
    "local_fraction": 0.5,
    "faults": True,
    "fault_at": 0.4,
    "fault_end": 0.6,
    "flaky_drop": 0.05,
    "slow_ms": 80,
    "tmax_ms": 50,
    "pacing_interval": 1000,
    "breaker_failures": 5,
    "breaker_ms": 1000,
    "threads": 512,
    "schedule": "even",
    "burst_day": 5,
    "burst_threads": 64,
    "rates": [2000, 5000, 10000, 20000],
    "seconds": 5.0,
    "repeat": 1,
    "keep_log": False,
    "timeout": 1800.0,
}
# The week's phases in order, with their load schedule ("even phases" = every even one).
PHASES = [
    ("d0", "even"),
    ("d1-before", "even"),
    ("d1-after", "even"),
    ("d2", "even"),
    ("d3-before", "even"),
    ("d3-after", "even"),
    ("d4", "even"),
    ("d5", "burst"),
    ("d6", "even"),
]


# ---------------------------------------------------------------- the log
def read_log(path: Path) -> tuple[dict[int, int], list[tuple], str]:
    """(budgets by advertiser, auctions as (seq, bidders, sold, winner, clearing), sha256)."""
    data = path.read_bytes()
    budgets: dict[int, int] = {}
    auctions: list[tuple] = []
    i, n = 0, len(data)
    while i < n:
        t = data[i]
        i += 1
        if t == ord("R"):
            adv, budget = struct.unpack_from("<Iq", data, i)
            budgets[adv] = budget
            i += 12
        elif t == ord("A"):
            seq, _reserve, k = struct.unpack_from("<QqI", data, i)
            i += 20
            advs = tuple(struct.unpack_from("<I", data, i + 12 * j)[0] for j in range(k))
            i += 12 * k
            sold, winner, clearing = struct.unpack_from("<BIq", data, i)
            i += 13
            auctions.append((seq, advs, sold, winner, clearing))
        else:
            raise ValueError(f"bad record type {t} at byte {i - 1}")
    return budgets, auctions, hashlib.sha256(data).hexdigest()


def log_table(path: Path, day: int, anchors: list[int]) -> dict:
    budgets, auctions, sha = read_log(path)
    days = (auctions[-1][0] - 1) // day + 1 if auctions else 0
    advs = sorted(budgets)
    spend = [[0] * len(advs) for _ in range(days)]
    per_day = [0] * days
    col = {a: k for k, a in enumerate(advs)}
    seqs_in_order = True
    last = 0
    for seq, _bidders, sold, winner, clearing in auctions:
        seqs_in_order &= seq == last + 1
        last = seq
        d = (seq - 1) // day
        per_day[d] += 1
        if sold:
            spend[d][col[winner]] += clearing
    first = {}
    for s0 in anchors:
        got: dict[str, int | None] = {str(a): None for a in advs}
        left = set(advs)
        for seq, bidders, *_ in auctions:
            if seq <= s0:
                continue
            for a in left.intersection(bidders):
                got[str(a)] = seq - s0
            left -= set(bidders)
            if not left:
                break
        first[str(s0)] = got
    return {
        "sha256": sha,
        "bytes": path.stat().st_size,
        "auctions": len(auctions),
        "seqs_in_order": seqs_in_order,
        "day": day,
        "advertisers": advs,
        "budgets": [budgets[a] for a in advs],
        "auctions_per_day": per_day,
        "spend": spend,
        "first_bid_after": first,
    }


# ---------------------------------------------------------------- summary
def phases(raw: dict) -> list[dict]:
    rounds = raw.get("rounds") if isinstance(raw.get("rounds"), list) else []
    return [r for r in rounds if isinstance(r, dict) and str(r.get("phase", "")).startswith("d")]


def phase(raw: dict, name: str) -> dict | None:
    return next((r for r in phases(raw) if r["phase"] == name), None)


def delta(r: dict | None, adv: int) -> dict:
    return ((r or {}).get("delta") or {}).get(str(adv)) or {}


def ratio(a: float | None, b: float | None) -> float | None:
    return None if a is None or not b else a / b


def canonical(x) -> str:
    return json.dumps(x, sort_keys=True)


def summarize(raw: dict, commit: str | None = None) -> dict:
    args = raw.get("args") if isinstance(raw.get("args"), dict) else {}
    rate, tmax = args.get("rate"), args.get("tmax_ms")
    window_s = (args.get("breaker_ms") or 0) / 1000
    day = args.get("day")
    even = [r for r in phases(raw) if r.get("schedule") == "even"]
    burst = [r for r in phases(raw) if r.get("schedule") == "burst"]

    def tot(rows, adv, key):
        return sum(delta(r, adv).get(key, 0) for r in rows)

    def auctions(rows):
        return sum((r.get("loadgen") or {}).get("ok", 0) for r in rows)

    stall = phase(raw, "d1-before")
    kill = phase(raw, "d3-before")
    fault_s = None
    if day and rate and args.get("fault_at") is not None and args.get("fault_end") is not None:
        fault_s = (args["fault_end"] - args["fault_at"]) * day / rate
    bound = None
    if rate and tmax is not None and fault_s is not None and window_s:
        bound = FAULT_FACTOR * rate * (tmax + 5) / 1000 + fault_s / window_s + FAULT_SLACK
    lt = raw.get("log_table") or {}
    pace = []
    if lt:
        for d, row in enumerate(lt.get("spend", [])):
            for a, s, b in zip(lt["advertisers"], row, lt["budgets"], strict=True):
                pace.append(
                    {
                        "day": d,
                        "advertiser": a,
                        "spend": s,
                        "budget": b,
                        "ratio": s / b if b else None,
                    }
                )
    rec = {}
    for r in raw.get("recovery") or []:
        got = (lt.get("first_bid_after") or {}).get(str(r.get("seq_start")), {})
        rec[r["phase"]] = got.get(str(B2))
    return {
        "cpu_model": raw.get("cpu_model"),
        "commit": raw.get("commit"),
        "commit_ok": commit is not None and raw.get("commit") == commit,
        "disks": raw.get("disks"),
        "work_device": raw.get("work_device"),
        "config_ok": canonical(args) == canonical(SCORED_CONFIG),
        "phases_ok": [(r.get("phase"), r.get("schedule")) for r in phases(raw)] == PHASES,
        "complete": raw.get("partial") is False,
        "rate": rate,
        "tmax_ms": tmax,
        "phases": len(phases(raw)),
        "loadgen_rc": [r.get("rc") for r in phases(raw)],
        "errors": sum((r.get("loadgen") or {}).get("errors", 1) for r in phases(raw)),
        "answered": auctions(phases(raw)),
        "expected": (args.get("days") or 0) * (day or 0),
        "log_auctions": lt.get("auctions"),
        "log_seqs_in_order": lt.get("seqs_in_order"),
        "log_replay_identical": (raw.get("log_replay") or {}).get("identical"),
        "rtt_p999_us_even": [(r.get("loadgen") or {}).get("rtt_us", {}).get("p999") for r in even],
        "rtt_max_us_even": [(r.get("loadgen") or {}).get("rtt_us", {}).get("max") for r in even],
        "keep_up": [
            ratio((r.get("loadgen") or {}).get("auctions_per_s"), rate) for r in phases(raw)
        ],
        "stall_seconds": fault_s,
        "stall_b2_timeouts": delta(stall, B2).get("timeouts"),
        "stall_b2_skipped": delta(stall, B2).get("skipped"),
        "fault_bound": bound,
        "fault_expected_auctions": None if fault_s is None or not rate else fault_s * rate,
        "kill_b2_errors": delta(kill, B2).get("errors"),
        "kill_b2_skipped": delta(kill, B2).get("skipped"),
        "recovery_auctions": rec,
        "recovery_bound": None if not rate else rate * RECOVERY_S,
        "b0_fail_share_even": ratio(
            tot(even, B0, "timeouts") + tot(even, B0, "errors"), tot(even, B0, "req")
        ),
        "b1_timeout_share_even": ratio(tot(even, B1, "timeouts"), tot(even, B1, "req")),
        "b1_skipped_share_even": ratio(tot(even, B1, "skipped"), auctions(even)),
        "b1_skipped_share_burst": ratio(tot(burst, B1, "skipped"), auctions(burst)),
        "pacing": pace,
        "pacing_worst_dev": max(
            (abs(p["ratio"] - 1) for p in pace if p["advertiser"] != B3 and p["ratio"] is not None),
            default=None,
        ),
        "overspent": sum(
            1
            for p in pace
            if isinstance(p["spend"], int)
            and isinstance(p["budget"], int)
            and p["spend"] > p["budget"]
        ),
    }


def claims_for(s: dict) -> dict:
    def le(x, b):
        return x is not None and b is not None and x <= b

    def all_le(xs, b):
        return bool(xs) and all(le(x, b) for x in xs)

    def contained(failures, skipped):
        exp = s["fault_expected_auctions"]
        return (
            le(failures, s["fault_bound"])
            and skipped is not None
            and exp is not None
            and skipped >= STALL_SKIP_MIN * exp
        )

    pace = [p for p in s["pacing"] if p["advertiser"] != B3]
    rec = s["recovery_auctions"]
    burst = s["b1_skipped_share_burst"]
    claims = {
        "1": s["complete"]
        and s["phases_ok"]
        and bool(s["loadgen_rc"])
        and all(rc == 0 for rc in s["loadgen_rc"])
        and s["errors"] == 0
        and s["answered"] == s["expected"]
        and s["log_auctions"] == s["expected"]
        and s["log_seqs_in_order"] is True
        and s["log_replay_identical"] is True,
        "2": all_le(s["rtt_p999_us_even"], RTT_P999_US_MAX),
        "3": all_le(s["rtt_max_us_even"], RTT_MAX_US_MAX),
        "4": contained(s["stall_b2_timeouts"], s["stall_b2_skipped"]),
        "5": contained(s["kill_b2_errors"], s["kill_b2_skipped"]),
        "6": len(rec) == 2 and all(le(v, s["recovery_bound"]) for v in rec.values()),
        "7": le(s["b0_fail_share_even"], HEALTHY_FAIL_MAX),
        "8": s["b1_timeout_share_even"] is not None
        and FLAKY_BAND[0] <= s["b1_timeout_share_even"] <= FLAKY_BAND[1]
        and le(s["b1_skipped_share_even"], FLAKY_SKIP_MAX),
        "9": burst is not None and burst >= BURST_SKIP_MIN,
        "10": len(pace) == 7 * (LOCAL + 3)
        and all(
            isinstance(p["spend"], int)
            and isinstance(p["budget"], int)
            and p["budget"] > 0
            and 100 * abs(p["spend"] - p["budget"]) <= PACING_DEV_PCT * p["budget"]
            for p in pace
        )
        and s["overspent"] == 0,
        "11": bool(s["keep_up"]) and all(k is not None and k >= KEEP_UP for k in s["keep_up"]),
    }
    # Not the scored run (other args, another commit), or not a whole run (partial, a phase
    # missing or out of order): every claim is false, as the prediction says.
    if not (s["config_ok"] and s["commit_ok"] and s["phases_ok"] and s["complete"]):
        return {k: False for k in claims}
    return {k: bool(v) for k, v in claims.items()}


def as_raw(x) -> dict:
    return x if isinstance(x, dict) else {}


def score(runners: list[dict], commit: str | None) -> dict:
    per = []
    for r in runners:
        s = summarize(as_raw(r.get("raw")), commit)
        per.append({"run": r.get("run"), "summary": s, "claims": claims_for(s)})
    names = [str(k) for k in range(1, 12)]
    # Exactly RUNNERS runners with distinct run ids; fewer (a missing runner), more, or a
    # repeated id fails every claim.
    count_ok = len(per) == RUNNERS and len({p["run"] for p in per}) == RUNNERS
    return {
        "commit": commit,
        "runners_ok": count_ok,
        "runners": per,
        "claims": {k: count_ok and all(p["claims"].get(k) for p in per) for k in names},
    }


def read_raw(path: Path) -> dict:
    """A runner's raw result; missing, empty, truncated or not a JSON object -> {} (all false)."""
    try:
        return as_raw(json.loads(path.read_text()))
    except (OSError, ValueError, UnicodeDecodeError):
        return {}


def build(out: Path, commit: str, specs: list[str]) -> int:
    runners = []
    for spec in specs:
        run, _, path = spec.partition("=")
        # A runner with no usable raw result (the harness died before writing one) is
        # scored, as an empty result: every claim false for it.
        runners.append({"run": run, "raw": read_raw(Path(path))})
    doc = {
        "_doc": f"scripts/auction_faults_score.py build: {PREDICTION}",
        "raw": runners,
    }
    doc.update(score(runners, commit))
    out.write_text(json.dumps(doc, indent=1) + "\n")
    print(json.dumps(doc["claims"]))
    return 0


def check(out: Path) -> int:
    doc = json.loads(out.read_text())
    want = score(doc.get("raw") or [], doc.get("commit"))
    keys = ("commit", "runners_ok", "runners", "claims")
    bad = [k for k in keys if json.dumps(want[k]) != json.dumps(doc.get(k))]
    if bad:
        print(f"check: {', '.join(bad)} differ from a recomputation")
        return 1
    print("check: ok", json.dumps(doc["claims"]))
    return 0


def main(argv: list[str]) -> int:
    if len(argv) >= 4 and argv[0] == "build" and argv[2] == "--commit":
        return build(Path(argv[1]), argv[3], argv[4:])
    if len(argv) == 2 and argv[0] == "check":
        return check(Path(argv[1]))
    if len(argv) >= 3 and argv[0] == "logtable" and "--day" in argv:
        day = int(argv[argv.index("--day") + 1])
        anchors = [int(argv[i + 1]) for i, x in enumerate(argv) if x == "--anchor"]
        print(json.dumps(log_table(Path(argv[1]), day, anchors)))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
