# ruff: noqa: E501  (README contexts and reasons are quoted whole)
"""The README headline table: every number maps to a committed result or is listed here.

The first step of a README-literals test in the pattern of nanoserve's
tests/test_rl_report.py. Each number token in the headline table (found the way
readme-check finds them) is either covered by a readme-numbers.json `measured` entry,
whose JSON file and path readme-check compares to the printed value (or by a
`computed` or `quoted` entry, checked the same way), or listed in
HEADLINE below under a context that contains it, with each of its meanings:

- ("expr", python over committed results): computed here and compared to the token;
- ("DATE" | "MODEL" | "LABEL" | "TARGET" | "CONFIG", reason): not a measurement (a
  date, part of a CPU model or protocol name, a claim or prediction number, a bound
  set before the run, a setup value), and why.

A count or figure derived from the record is a `computed` entry in readme-numbers.json
(readme-check evaluates it over the committed files), never a reasoned listing here.

The test fails on an unmapped number, an expression that does not give the printed
token, or an entry the table no longer uses. Scope: the headline table only.
"""

from __future__ import annotations

import json
import re
import statistics
from functools import cache
from pathlib import Path

import pytest

from exchange_tools.histogram_edges import edges
from exchange_tools.readme_check import NUM, prose
from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
R = "bench/results/"
T2T2 = R + "itch-t2t-bx-2-20261224.json"
ITCH = R + "itch-handler-bx-20261224.json"
WEEK = R + "week100m-score-gha-51413915693.json"
EBA = R + "eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json"
FAULTS = R + "faults-week-auction-score-gha-51284793698-51289663917-51294615086.json"
RAFT = R + "raft-files-ab-score-gha-51518343797-51521586800-51524956481.json"
CB = R + "callback-auction-ab-gha-49619212732-20261215.json"
CEIL = R + "ceiling-auction-gha-49431811810-20261215.json"
TEN = R + "ten-shards-gha-50549981570.json"
RESERVE = R + "tenshard-reserve-gha-51776372289.json"
MH17 = R + "multihost-cell-gha-50137987544-20261217.json"
MH24 = R + "multihost-trace-gha-51688010696-20261224.json"
MH25 = R + "multihost-connect-gha-51816551771-20261225.json"
SLEEP = R + "m4-3shard-grpc-sleep-20261227.json"
H2H = R + "book-h2h-bx-20261230.json"
CATEGORIES = {"DATE", "MODEL", "LABEL", "TARGET", "CONFIG"}


@cache
def j(path: str):
    return json.loads((REPO / path).read_text())


def remote(path: str, arm: str | None = None) -> list[dict]:
    """The cross-host rows of a multihost cell result, optionally one arm's."""
    return [r for r in j(path)["rows"] if r["where"] == "remote" and arm in (None, r["arm"])]


def over5(path: str, arm: str | None = None) -> int:
    """Remote rows whose added p99 over the tunnel's (a lower bound) is over 5 ms."""
    rows = j(path)["scored"]["summary"]["rows"]
    return sum(
        1
        for r in rows
        if r["where"] == "remote" and arm in (None, r["arm"]) and r["added_p99_ms"] > 5
    )


def arms(path: str, arm: str) -> int:
    return sum(1 for r in j(path)["scored"]["rows"] if r["arm"] == arm)


def b1_over5(path: str, arm: str | None = None) -> int:
    rows = j(path)["scored"]["rows"]
    return sum(1 for r in rows if arm in (None, r["arm"]) and r["added_ms"]["b1_idle100"] > 5)


def evaluate(expr: str):
    env = {"j": j, "remote": remote, "over5": over5, "arms": arms, "b1_over5": b1_over5}
    env |= {k: v for k, v in globals().items() if k.isupper() and isinstance(v, str)}
    builtins = {"len": len, "sum": sum, "max": max, "min": min}
    return eval(expr, {"__builtins__": builtins, **env})  # noqa: S307 (committed paths)


# (number, a context in the table that contains it, [meanings])
HEADLINE: list[tuple[str, str, list[tuple[str, str]]]] = [
    ("5.0", "Tick to trade, ITCH 5.0 over", [("MODEL", "the ITCH protocol version")]),
    ("2019", "the Nasdaq BX day of 2019-12-30 as", [("DATE", "date of the BX day")]),
    (
        "2019",
        "the primary stream is the Nasdaq BX day of 2019-12-30, the 24 stocks",
        [("DATE", "date of the BX day")],
    ),
    (
        "20",
        "packets, one every 20 µs, into",
        [("CONFIG", "the harness's gap_us (config.gap_us = 20)")],
    ),
    ("7763", "an AMD EPYC 7763 GitHub-hosted VM", [("MODEL", "part of the CPU model name")]),
    (
        "4",
        "and a toy strategy; one pre-registered run on an AMD EPYC 7763 GitHub-hosted VM (4 vCPUs), 27 lossless passes",
        [("CONFIG", "vCPUs of the GitHub-hosted runner (ubuntu-latest, 4 vCPUs)")],
    ),
    (
        "27",
        "and a toy strategy; one pre-registered run on an AMD EPYC 7763 GitHub-hosted VM (4 vCPUs), 27 lossless passes",
        [("expr", "len(j(T2T2)['attempts'][0]['result']['passes'])")],
    ),
    (
        "7763",
        "inline loopback p99 5.43 ms (5.23 to 6.86 ms over all three EPYC 7763 runs, two of them unscored; the one EPYC 9V45 attempt, void for packets lost in its unscored warm-up pass, read 0.19 to 0.25 ms",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "3",
        "start to encoded p99 72.1 to 72.2 µs, so **claim 3 of 4 missed**",
        [("TARGET", "claim number in bench/predictions/2026-12-24-itch-t2t-2.md")],
    ),
    (
        "4",
        "start to encoded p99 72.1 to 72.2 µs, so **claim 3 of 4 missed**",
        [("TARGET", "claim count in bench/predictions/2026-12-24-itch-t2t-2.md")],
    ),
    (
        "3",
        "prediction 3: a changed ring arm",
        [
            (
                "LABEL",
                "prediction number (bench/predictions/2026-12-29-itch-t2t-3.md is prediction 3; 2026-12-24-itch-t2t-2.md is prediction 2)",
            )
        ],
    ),
    (
        "4",
        "GitHub-hosted VM (4 vCPUs), dated 2026-12-29",
        [
            (
                "CONFIG",
                "vCPUs on the runner; the prediction requires exactly 4 (2 cores x 2 SMT threads)",
            )
        ],
    ),
    (
        "2026",
        "GitHub-hosted VM (4 vCPUs), dated 2026-12-29",
        [("DATE", "date of the prediction and the result names")],
    ),
    (
        "5",
        "**Primary not held: claim 5 missed**, over its edge",
        [("TARGET", "claim number in bench/predictions/2026-12-29-itch-t2t-3.md")],
    ),
    (
        "20",
        "the send queue's p99 2.34 and 2.25 ms against a band of 20 to 300 µs",
        [
            (
                "TARGET",
                "claim 5's lower edge, 20 us, frozen in bench/predictions/2026-12-29-itch-t2t-3.md",
            )
        ],
    ),
    (
        "300",
        "the send queue's p99 2.34 and 2.25 ms against a band of 20 to 300 µs",
        [
            (
                "TARGET",
                "claim 5's upper edge, 300 us, set by the prediction's 2026-12-29 addendum before the pin",
            )
        ],
    ),
    (
        "6",
        "Claim 6 held: the changed arm's loopback",
        [("TARGET", "claim number in bench/predictions/2026-12-29-itch-t2t-3.md")],
    ),
    (
        "3",
        "same run. Claim 3's band on the changed arm held",
        [("TARGET", "claim number in bench/predictions/2026-12-29-itch-t2t-3.md")],
    ),
    (
        "2",
        "Prediction 2's claim 3 stays missed (row above)",
        [
            (
                "LABEL",
                "prediction number (bench/predictions/2026-12-29-itch-t2t-3.md is prediction 3; 2026-12-24-itch-t2t-2.md is prediction 2)",
            )
        ],
    ),
    (
        "3",
        "Prediction 2's claim 3 stays missed (row above)",
        [("TARGET", "claim number in bench/predictions/2026-12-24-itch-t2t-2.md")],
    ),
    (
        "3",
        "See [prediction 3]",
        [
            (
                "LABEL",
                "prediction number (bench/predictions/2026-12-29-itch-t2t-3.md is prediction 3; 2026-12-24-itch-t2t-2.md is prediction 2)",
            )
        ],
    ),
    ("5.0", "ITCH 5.0 handler, in process", [("MODEL", "the ITCH protocol version")]),
    (
        "2019",
        "the whole BX day of 2019-12-30, 29,156,757 messages",
        [("DATE", "date of the BX day")],
    ),
    (
        "4",
        "process medians 22.5 to 24.1 ns), so **43.1 million messages/s** on one thread; 4 of the 12 processes",
        [
            (
                "expr",
                "sum(1 for p in j(ITCH)['processes'] if p['arm'] == 'vector' and p['contended'])",
            )
        ],
    ),
    (
        "2019",
        "Real order flow: Nasdaq BX's day of 2019-12-30 for 24 stocks (4,811,565 records), 3 shards at 150,000 orders/s",
        [("DATE", "the date of Nasdaq's BX ITCH file (20191230.BX_ITCH_50.gz)")],
    ),
    (
        "24",
        "Real order flow: Nasdaq BX's day of 2019-12-30 for 24 stocks (4,811,565 records), 3 shards at 150,000 orders/s",
        [("CONFIG", "the stocks the converter keeps (exchange_tools.itch --top 24)")],
    ),
    (
        "3",
        "Real order flow: Nasdaq BX's day of 2019-12-30 for 24 stocks (4,811,565 records), 3 shards at 150,000 orders/s",
        [("CONFIG", "the shards of the cell (scripts/m4_3shard.py)")],
    ),
    (
        "3",
        "Replicated order entry, 3 Raft replicas",
        [("CONFIG", "the number of replicas in the configuration measured")],
    ),
    (
        "4",
        "on one 4 vCPU Actions runner, binary protocol",
        [("CONFIG", "the runner size (vCPUs), a configuration")],
    ),
    (
        "25,000",
        "binary protocol, 25,000 orders/s",
        [("CONFIG", "the offered rate of the scored cell, a configuration")],
    ),
    (
        "6975",
        "0.263 to 0.345 ms on four Xeon 6975P-C, 0.689 to 2.360 ms on an EPYC 9V45 and 0.787 to 1.049 ms on a Xeon Platinum 8370C; 0.185 to 0.313 of the previous",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "8370",
        "0.263 to 0.345 ms on four Xeon 6975P-C, 0.689 to 2.360 ms on an EPYC 9V45 and 0.787 to 1.049 ms on a Xeon Platinum 8370C; 0.185 to 0.313 of the previous",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "6975",
        "The worst of the 24 pairs on the four Xeon 6975P-C runners was 4.2x (runner 0, run 49334040036, pair 6;",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "0,",
        "The worst of the 24 pairs on the four Xeon 6975P-C runners was 4.2x (runner 0, run 49334040036, pair 6;",
        [
            (
                "LABEL",
                "the worst pair's place in the result file (runners.0, its run id, pair 6); the 4.2x beside it is computed over all 24 pairs",
            )
        ],
    ),
    (
        "49334040036,",
        "The worst of the 24 pairs on the four Xeon 6975P-C runners was 4.2x (runner 0, run 49334040036, pair 6;",
        [
            (
                "LABEL",
                "the worst pair's place in the result file (runners.0, its run id, pair 6); the 4.2x beside it is computed over all 24 pairs",
            )
        ],
    ),
    (
        "6",
        "The worst of the 24 pairs on the four Xeon 6975P-C runners was 4.2x (runner 0, run 49334040036, pair 6;",
        [
            (
                "LABEL",
                "the worst pair's place in the result file (runners.0, its run id, pair 6); the 4.2x beside it is computed over all 24 pairs",
            )
        ],
    ),
    (
        "6",
        "none accepted twice within the 6 s retry window",
        [
            (
                "CONFIG",
                "contract constant kRetryWindowMs in src/exchange/types.h (DESIGN.md 14.2), not a measurement",
            )
        ],
    ),
    (
        "1",
        "Under 1 ms for binary on a single host only",
        [("TARGET", "the roadmap target, RTT p99 under 1 ms (claim 2 of the prediction)")],
    ),
    (
        "2026",
        "client measured 184.5 to 209.7 ms in the same run (bucket lower edges, as for any comparator), which suggests most of the 130.1 ms (a bucket upper edge) recorded on 2026-12-04 was",
        [("DATE", "date of the earlier gRPC run (e2e-2026-12-04T025610+0000.json)")],
    ),
    (
        "1",
        "The roadmap's 1 ms is narrowly not met",
        [("TARGET", "the roadmap's target (p99 < 1 ms), not a measurement")],
    ),
    (
        "2026",
        "Rerun on 2026-12-24 with the M4 otherwise quiet",
        [("DATE", "date of the rerun (its prediction and result names)")],
    ),
    (
        "0.25",
        "with a system indexing process at 0.30 cores, over the 0.25 limit), so the miss",
        [
            (
                "TARGET",
                "the prediction's indexing-process bound, claim 2 (bench/predictions/2026-12-24-m4-grpc-quiet.md)",
            )
        ],
    ),
    (
        "10",
        "the cell itself uses 8.4 to 8.5 of the 10 cores",
        [
            (
                "CONFIG",
                "the M4's cores: the result records cores.performance 4 and cores.efficiency 6",
            )
        ],
    ),
    (
        "2026",
        "single host, 2026-12-27: a separate row",
        [("DATE", "date of the scored run (its result file name)")],
    ),
    (
        "1",
        "Not decided: the Mac was not quiet in 1 of 12 runs (a system indexing process over its 0.25-core limit)",
        [("expr", "len(j(SLEEP)['scored']['unquiet_runs'])")],
    ),
    (
        "12",
        "Not decided: the Mac was not quiet in 1 of 12 runs (a system indexing process over its 0.25-core limit)",
        [("expr", "len(j(SLEEP)['rows'])")],
    ),
    (
        "0.25",
        "Not decided: the Mac was not quiet in 1 of 12 runs (a system indexing process over its 0.25-core limit)",
        [
            (
                "TARGET",
                "the prediction's claim 2 bound for the indexing category (bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md)",
            )
        ],
    ),
    (
        "950,272",
        "each under the 950,272 ns bound",
        [
            (
                "TARGET",
                "the prediction's claim 4 bound, the histogram bucket under 1 ms (bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md)",
            )
        ],
    ),
    (
        "3",
        "over the bound in 3 of 3 (1.77, 1.91 and 1.64 ms) and RTT p99 over, over and undecided (1.12, 1.12 and 1.02 ms; the bucket from 983,040 ns straddles 1 ms) (see",
        [
            (
                "TARGET",
                "cb1conn engine runs in the prediction's run set (3 blocks), each over the bound by the scorers' reading function",
            )
        ],
    ),
    (
        "1",
        "over the bound in 3 of 3 (1.77, 1.91 and 1.64 ms) and RTT p99 over, over and undecided (1.12, 1.12 and 1.02 ms; the bucket from 983,040 ns straddles 1 ms) (see",
        [
            (
                "TARGET",
                "the roadmap's 1 ms target; the prediction's reading rule says 983,040 ns straddles it",
            )
        ],
    ),
    (
        "2026",
        "single host, 2026-12-29: a new pre-registered attempt",
        [("DATE", "year of the run's date")],
    ),
    (
        "1",
        "RTT p99 688.1 to 917.5 µs is under 1 ms, but response p99 from the intended send is 0.85 to 1.11 ms",
        [("TARGET", "the roadmap's 1 ms target")],
    ),
    (
        "950,272",
        "(under, undecided and over the 950,272 ns bound in its 3 runs; the bucket from 983,040 ns straddles 1 ms)",
        [
            (
                "TARGET",
                "the prediction's bound (bench/predictions/2026-12-29-m4-grpc-submsec.md), a lower bucket edge of the latency histogram",
            )
        ],
    ),
    (
        "1",
        "(under, undecided and over the 950,272 ns bound in its 3 runs; the bucket from 983,040 ns straddles 1 ms)",
        [("TARGET", "the roadmap's 1 ms target; the reading rule says 983,040 ns straddles it")],
    ),
    (
        "1",
        "every kept RTT bucket ends under 1 ms",
        [
            (
                "TARGET",
                "the roadmap's 1 ms target; the highest kept RTT bucket's upper edge is 950,272 ns",
            )
        ],
    ),
    (
        "1,",
        "engine run in block 1, response p99 2.36 ms and RTT p99 1.32 ms, both over the bound",
        [("LABEL", "block index in the harness's rotated ABBA order")],
    ),
    (
        "1",
        "The roadmap's gRPC row (p99 under 1 ms at 50k orders/s per shard, 3 shards)",
        [("TARGET", "the roadmap's target, RTT p99 under 1 ms (roadmap section 2, Dec to Feb)")],
    ),
    (
        "50",
        "The roadmap's gRPC row (p99 under 1 ms at 50k orders/s per shard, 3 shards)",
        [
            (
                "TARGET",
                "the roadmap's target, 50k orders/s per shard (roadmap section 2, Dec to Feb)",
            )
        ],
    ),
    (
        "3",
        "The roadmap's gRPC row (p99 under 1 ms at 50k orders/s per shard, 3 shards)",
        [("TARGET", "the roadmap's target, 3 shards (roadmap section 2, Dec to Feb)")],
    ),
    (
        "3",
        "3 shards on one 4 vCPU Actions runner (AMD EPYC 7763)",
        [
            (
                "CONFIG",
                "shards per run in the multi-host cell (bench/predictions/2026-12-17-multihost-cell.md); the result's shards field",
            )
        ],
    ),
    (
        "4",
        "3 shards on one 4 vCPU Actions runner (AMD EPYC 7763)",
        [("CONFIG", "vCPUs of the hosted runner; shard_machine.cpus in the multihost result")],
    ),
    (
        "7763",
        "3 shards on one 4 vCPU Actions runner (AMD EPYC 7763)",
        [("MODEL", "CPU model name (shard_machine.cpu_model in the multihost result)")],
    ),
    (
        "3",
        "**148,787 to 148,794 orders/s** in the 3 engine runs",
        [("expr", "len(remote(MH17, 'engine'))")],
    ),
    ("6", "orders/s in all 6 cross-host runs; an echo run", [("expr", "len(remote(MH17))")]),
    (
        "0",
        "an echo run gives the low end), 0 errors",
        [
            (
                "expr",
                "max([r['loadgen']['errors'] for r in remote(MH17)] + [r['loadgen']['errors'] for r in j(MH24)['rows'] if r['where'] == 'remote'] + [r['loadgen']['errors'] for r in j(MH25)['rows']])",
            )
        ],
    ),
    (
        "3",
        "RTT p99 46.14 to 48.24 ms in the 3 engine runs, 8.67 to 10.00 ms above the tunnel's p99",
        [("expr", "len(remote(MH17, 'engine'))")],
    ),
    (
        "3",
        "with the 3 echo runs, which give both ends, 44.05 to 54.53 ms and 6.63 to 16.97 ms",
        [("expr", "len(remote(MH17, 'echo'))")],
    ),
    (
        "2.10",
        "loadgen's latency buckets are 2.10 ms wide at these round trips",
        [
            (
                "CONFIG",
                "src/exchange/histogram.h: 16 sub-buckets per power of two, so between 2^25 and 2^26 ns a bucket is 2^21 ns = 2.097 ms",
            )
        ],
    ),
    (
        "5",
        "the predicted at most 5 ms was not met in at least 3 of 6 runs",
        [("TARGET", "claim 4's bound in bench/predictions/2026-12-17-multihost-cell.md")],
    ),
    (
        "5",
        "at upper edges every run is over 5 ms",
        [("TARGET", "claim 4's bound in bench/predictions/2026-12-17-multihost-cell.md")],
    ),
    (
        "3",
        "the predicted at most 5 ms was not met in at least 3 of 6 runs",
        [("expr", "over5(MH17)")],
    ),
    (
        "6",
        "the predicted at most 5 ms was not met in at least 3 of 6 runs",
        [("expr", "len(remote(MH17))")],
    ),
    (
        "1",
        "not met in at least 3 of 6 runs, 1 of them an engine run",
        [("expr", "over5(MH17, 'engine')")],
    ),
    ("2026", "Rerun on 2026-12-24 on another pair of runners", [("DATE", "date of the run")]),
    ("8573", "Xeon 8573C shards, tunnel p50 53.7 ms", [("MODEL", "part of the CPU model name")]),
    (
        "6",
        "not met in 6 of 6; after the first 2 s,",
        [("TARGET", "rows over the bound of 6 (scored.rows added_ms.b1_idle100 all over 5)")],
    ),
    (
        "5",
        "so the predicted at most 5 ms is not met there either",
        [
            (
                "TARGET",
                "the prediction's bound (bench/predictions/2026-12-24-multihost-trace.md, claims 2 to 4)",
            )
        ],
    ),
    (
        "24",
        "The client starts 1.01 to 1.02 s behind schedule (24 connects in a row)",
        [("CONFIG", "loadgen's connections, one per symbol (24 symbols)")],
    ),
    (
        "2026",
        "Third run on 2026-12-25, with all connections",
        [("DATE", "date of the run (its prediction and result names)")],
    ),
    (
        "3",
        "RTT p99 6.04 to 7.67 ms over the tunnel's own p99 in the 3 engine runs and 4.62 to 6.71 ms in the 3 echo runs, over 5 ms in 5 of 6 runs, all 3 engine runs among them",
        [
            ("expr", "arms(MH25, 'engine')"),
            ("expr", "arms(MH25, 'echo')"),
            ("expr", "b1_over5(MH25, 'engine')"),
        ],
    ),
    (
        "5",
        "RTT p99 6.04 to 7.67 ms over the tunnel's own p99 in the 3 engine runs and 4.62 to 6.71 ms in the 3 echo runs, over 5 ms in 5 of 6 runs, all 3 engine runs among them",
        [
            (
                "TARGET",
                "claim 2's bound, 5 ms (bench/predictions/2026-12-25-multihost-connect-first.md)",
            ),
            ("expr", "b1_over5(MH25)"),
        ],
    ),
    (
        "6",
        "RTT p99 6.04 to 7.67 ms over the tunnel's own p99 in the 3 engine runs and 4.62 to 6.71 ms in the 3 echo runs, over 5 ms in 5 of 6 runs, all 3 engine runs among them",
        [("expr", "len(j(MH25)['scored']['rows'])")],
    ),
    (
        "50",
        "against at most 50 ms",
        [
            (
                "TARGET",
                "claim 5a's bound on max_behind_schedule (bench/predictions/2026-12-25-multihost-connect-first.md)",
            )
        ],
    ),
    (
        "100",
        "target: 100M new orders, **met**",
        [("TARGET", "the roadmap's target of 100M new orders in competition week, a threshold")],
    ),
    (
        "12",
        "pre-registered, 12 of 12 claims held",
        [("expr", "sum(j(WEEK)['claims'].values())"), ("expr", "len(j(WEEK)['claims'])")],
    ),
    (
        "14",
        "identically, 2,520 account-days reconciled. The 14 parts",
        [("expr", "len(j(WEEK)['summary']['parts'])")],
    ),
    (
        "100",
        "target: every one under 100 ms, **not met**",
        [("TARGET", "the roadmap's failover target in ms, a threshold")],
    ),
    ("2026", "the code of 2026-12-22 ( , pre-registered", [("DATE", "date of the scored rerun")]),
    (
        "100",
        "median 65.8 to 68.3 ms, p99 93.4 to 99.8 ms; **2,986 of 3,000** under 100 ms, 12 of the 14 slower ones",
        [("TARGET", "the failover target in ms, a threshold")],
    ),
    (
        "2026",
        "the server's default since 2026-12-24; , 2026-12-24, pre-registered A/B",
        [
            (
                "DATE",
                "date of the run (2026-12-24 failover A/B; the Raft files A/B, predicted 2026-12-23, run 2026-12-24; 2026-12-22 rerun)",
            )
        ],
    ),
    (
        "100",
        "this run met the row, **3,000 of 3,000** under 100 ms, median 63.6 ms, p99 90.6 ms, max 96.8 ms.",
        [("TARGET", "the failover target in ms, a threshold")],
    ),
    (
        "6975",
        "Its runners were two AWS Xeon 6975P-C (root on device-mapper over Amazon EBS and EC2 instance-store NVMe)",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "7763",
        "and one Azure EPYC 7763 (Virtual Disk), none with the MSFT NVMe Accelerator disk that all three scored runners of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded); the fsync probe saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each.",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "2026",
        "of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded)",
        [
            (
                "DATE",
                "date of the run (2026-12-24 failover A/B; the Raft files A/B, predicted 2026-12-23, run 2026-12-24; 2026-12-22 rerun)",
            )
        ],
    ),
    (
        "20",
        "and one Azure EPYC 7763 (Virtual Disk), none with the MSFT NVMe Accelerator disk that all three scored runners of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded); the fsync probe saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each.",
        [("TARGET", "the probe's stall bound in ms (syncs of 20 ms or more), a threshold")],
    ),
    (
        "100",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [("TARGET", "the failover target in ms, a threshold")],
    ),
    (
        "2026",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [
            (
                "DATE",
                "date of the run (2026-12-24 failover A/B; the Raft files A/B, predicted 2026-12-23, run 2026-12-24; 2026-12-22 rerun)",
            )
        ],
    ),
    (
        "8573",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [("MODEL", "part of the CPU model name (Intel Xeon Platinum 8573C)")],
    ),
    (
        "200",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [
            (
                "CONFIG",
                "v2 kills per runner in the Raft files A/B; Raft files A/B outcome (bench/results/raft-files-ab-gha-3e55b61/0{3,4,6}-*/raft-files-ab.json): v2 kills of 100 ms or more 13, 0, 0 of 200 each; CPU 9V74, 9V74, 8573C; disk_model MSFT NVMe Accelerator v1.0 in all three",
            )
        ],
    ),
    (
        "50",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [
            (
                "CONFIG",
                "kills per failover group in the Raft files A/B, predicted 2026-12-23, run 2026-12-24 (scripts/raft_files_ab.py --kills 50)",
            )
        ],
    ),
    (
        "500",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [("CONFIG", "kills per block in the 2026-12-24 A/B (kills_ab, KILLS 500)")],
    ),
    (
        "2026",
        "Shared-disk floor run ( , 2026-12-25, pre-registered; three runners whose disk probe saw at least 100 stalls of 20 ms or more an hour, out of nine drawn; [outcome]): this run did not meet the row, fsync on the loop 1 of 3,055 scored kills at 100 ms or more and 8 of 3,058, with 28.0 and 0.0 spurious elections an hour in kill-free time.",
        [
            (
                "DATE",
                "date of the shared-disk floor run (bench/predictions/2026-12-25-failover-shared-disk-floor.md)",
            )
        ],
    ),
    (
        "100",
        "Shared-disk floor run ( , 2026-12-25, pre-registered; three runners whose disk probe saw at least 100 stalls of 20 ms or more an hour, out of nine drawn; [outcome]): this run did not meet the row, fsync on the loop 1 of 3,055 scored kills at 100 ms or more and 8 of 3,058, with 28.0 and 0.0 spurious elections an hour in kill-free time.",
        [
            (
                "TARGET",
                "the prediction's informative threshold (100 probe syncs of 20 ms or more per hour) and the row's 100 ms bound",
            )
        ],
    ),
    (
        "20",
        "Shared-disk floor run ( , 2026-12-25, pre-registered; three runners whose disk probe saw at least 100 stalls of 20 ms or more an hour, out of nine drawn; [outcome]): this run did not meet the row, fsync on the loop 1 of 3,055 scored kills at 100 ms or more and 8 of 3,058, with 28.0 and 0.0 spurious elections an hour in kill-free time.",
        [
            (
                "TARGET",
                "the prediction's informative threshold: at least 100 probe syncs of 20 ms or more per hour",
            )
        ],
    ),
    (
        "2026",
        "On a separate, dated line (2026-12-25), the non-default : this run did not meet the row, 6 of 3,054, with 16.0 spurious elections an hour against async's 0.0.",
        [
            (
                "DATE",
                "date of the shared-disk floor run (bench/predictions/2026-12-25-failover-shared-disk-floor.md)",
            )
        ],
    ),
    ("2026", "Fsync off ( , 2026-12-07)", [("DATE", "date of the fsync-off runs")]),
    (
        "100",
        "2,994 of 3,000 under 100 ms, including",
        [("TARGET", "the roadmap's failover target, not a measurement")],
    ),
    (
        "5",
        "10 GitHub runners (4 vCPUs each, 10 runners of 5 CPU models)",
        [("expr", "len(j(TEN)['cpu_models'])")],
    ),
    (
        "1",
        "answered together at 1M/s per shard",
        [
            (
                "CONFIG",
                "the per-shard offered rate of rounds 0 to 3, 1,000,000/s (bench/predictions/2026-12-18-ten-shards.md)",
            )
        ],
    ),
    (
        "2",
        "RTT p99 65.1 to 226.5 ms at that rate (bucket upper edges), against a predicted 2 ms",
        [("TARGET", "claim 3's bound in bench/predictions/2026-12-18-ten-shards.md")],
    ),
    (
        "2026",
        "A scored rerun (2026-12-25) with every book reserved",
        [("DATE", "the run's date (2026-12-25 UTC)")],
    ),
    (
        "2",
        "RTT p99 **MISSED** again, 117.5 ms on one runner against 0.28 to 1.45 ms on the other nine (bucket upper edges), where the claim needed every runner under 2 ms",
        [
            (
                "CONFIG",
                "the claim's 2 ms (bench/predictions/2026-12-25-tenshard-reserve.md, claim 1)",
            )
        ],
    ),
    (
        "2",
        "**p99 under 2 ms on all 8 runners**: 0.70 to 1.66 ms at 100 orders/s, every update delivered. On loopback the shard makes all 1,000 copies",
        [
            (
                "TARGET",
                "the roadmap target in the pre-registered rule, bench/predictions/2026-12-21-udp-target.md",
            )
        ],
    ),
    (
        "2",
        "2 of 12 unscored probes the same day missed (see the fan-out section)",
        [
            (
                "TARGET",
                "the unscored exploration probes disclosed in bench/predictions/2026-12-21-udp-target.md (offload logs, not committed JSON)",
            )
        ],
    ),
    (
        "12",
        "2 of 12 unscored probes the same day missed (see the fan-out section)",
        [
            (
                "TARGET",
                "the unscored exploration probes disclosed in bench/predictions/2026-12-21-udp-target.md (offload logs, not committed JSON)",
            )
        ],
    ),
    (
        "2",
        "**MISSED**: the claim that every runner is under 2 ms was not held (forecast 0.02); under 2 ms on 0 of 8 runners. Runner p99 (worst of 3) 2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763, at 100 orders/s, every update delivered",
        [
            (
                "TARGET",
                "the roadmap target in the pre-registered rule, bench/predictions/2026-12-25-ws-target.md",
            )
        ],
    ),
    (
        "0.02",
        "**MISSED**: the claim that every runner is under 2 ms was not held (forecast 0.02); under 2 ms on 0 of 8 runners. Runner p99 (worst of 3) 2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763, at 100 orders/s, every update delivered",
        [
            (
                "TARGET",
                "the claim's forecast probability, written before the run in bench/predictions/2026-12-25-ws-target.md",
            )
        ],
    ),
    (
        "6973",
        "**MISSED**: the claim that every runner is under 2 ms was not held (forecast 0.02); under 2 ms on 0 of 8 runners. Runner p99 (worst of 3) 2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763, at 100 orders/s, every update delivered",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "7763,",
        "**MISSED**: the claim that every runner is under 2 ms was not held (forecast 0.02); under 2 ms on 0 of 8 runners. Runner p99 (worst of 3) 2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763, at 100 orders/s, every update delivered",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "1",
        "the roadmap's target of 1M auctions/s through the service",
        [
            (
                "TARGET",
                "roadmap target (~/Projects/career/roadmap-2027.md section 2), not a measurement",
            )
        ],
    ),
    ("3", "On the 3 A/B runners the gRPC callback server", [("expr", "len(j(CB)['runners'])")]),
    ("1", "as 1M/s per core in process", [("TARGET", "the restated target, not a measurement")]),
    (
        "4",
        "on one CPU on 4 runners",
        [("expr", "sum(1 for r in j(CEIL)['runners'] if r['summary'].get('inproc'))")],
    ),
    ("3", "24 to 35 µs at the ceiling on the 3 A/B runners", [("expr", "len(j(CB)['runners'])")]),
    (
        "2",
        "the same target, 2 shards and the load generator on one 4-vCPU runner",
        [("CONFIG", "shards in the bin-s2 cell (bench/predictions/2026-12-17-auction-1m.md)")],
    ),
    (
        "4",
        "the same target, 2 shards and the load generator on one 4-vCPU runner",
        [("CONFIG", "vCPUs of a GitHub-hosted ubuntu-24.04 runner (nproc 4 in each job log)")],
    ),
    ("3", "**Met** on 3 runners: 1,049,960", [("expr", "len(j(EBA)['runners'])")]),
    (
        "1.05",
        "auctions/s answered at 1.05M/s offered",
        [("CONFIG", "the offered rate of the bin-s2@1050000 row, set by the prediction")],
    ),
    (
        "7",
        "7 of 7 claims held; see Auction service",
        [("expr", "sum(j(EBA)['claims'].values())"), ("expr", "len(j(EBA)['claims'])")],
    ),
    (
        "4",
        "(4 vCPUs each, loopback)",
        [("CONFIG", "the size of a free GitHub runner (4 vCPUs), not a measurement")],
    ),
    (
        "11",
        "**11 of 11 claims held on all 3 runners**",
        [("expr", "sum(j(FAULTS)['claims'].values())"), ("expr", "len(j(FAULTS)['claims'])")],
    ),
    ("3", "claims held on all 3 runners**", [("expr", "len(j(FAULTS)['runners'])")]),
    (
        "1",
        "budget pacing within 1% of each day's target",
        [("TARGET", "the roadmap's and the prediction's bound (claim 10)")],
    ),
    (
        "49",
        "on 49 of 49 advertiser-days per runner",
        [
            (
                "CONFIG",
                "advertiser-days within 1% per runner: 7 days x 7 advertisers, all within; tests/test_auction_faults_result.py checks it against the committed score",
            )
        ],
    ),
    (
        "24",
        "A day here is 400,000 auctions, not 24 hours",
        [("CONFIG", "hours in a calendar day, for contrast with the count-based day")],
    ),
    (
        "0.50",
        "st the roadmap's under $0.50 | **$0.",
        [("TARGET", "the roadmap's target: under $0.50 per million orders on GKE")],
    ),
    (
        "50,000",
        "0142** for one shard at 50,000 message",
        [
            (
                "CONFIG",
                "the offered rate of the priced shard runs (cell sleep-engine-50000 of bench/results/binclient-gha-49017094821-20261212.json)",
            )
        ],
    ),
    (
        "3",
        "0.0182 to $0.0208** for 3 Raft re",
        [("CONFIG", "a Raft group of 3 replicas, the replicated runs' setup")],
    ),
    (
        "25,000",
        "for 3 Raft replicas at 25,000/s, **$0",
        [
            (
                "CONFIG",
                "the offered rate of the priced replicated runs (cell sleep-engine-25000 of bench/results/rafttcp-ab-gha-49711686121-20261216.json)",
            )
        ],
    ),
    (
        "1",
        "CPU requested at 1x the CPU used (Pods",
        [
            (
                "CONFIG",
                "the two sizings' definitions in scripts/cost_model.py SIZINGS: CPU requested = 1x or 2x the CPU used (Pods 100% or 50% busy)",
            )
        ],
    ),
    (
        "100",
        "used (Pods 100% busy, its low end)",
        [
            (
                "CONFIG",
                "the two sizings' definitions in scripts/cost_model.py SIZINGS: CPU requested = 1x or 2x the CPU used (Pods 100% or 50% busy)",
            )
        ],
    ),
    (
        "2",
        "its low end) to 2x (Pods at 50% CPU, its high",
        [
            (
                "CONFIG",
                "the two sizings' definitions in scripts/cost_model.py SIZINGS: CPU requested = 1x or 2x the CPU used (Pods 100% or 50% busy)",
            )
        ],
    ),
    (
        "50",
        "to 2x (Pods at 50% CPU, its high end)",
        [
            (
                "CONFIG",
                "the two sizings' definitions in scripts/cost_model.py SIZINGS: CPU requested = 1x or 2x the CPU used (Pods 100% or 50% busy)",
            )
        ],
    ),
    (
        "2",
        "the cost table below shows the 2x end",
        [
            (
                "CONFIG",
                "the two sizings' definitions in scripts/cost_model.py SIZINGS: CPU requested = 1x or 2x the CPU used (Pods 100% or 50% busy)",
            )
        ],
    ),
    (
        "2026",
        "; list prices retrieved 2026-12-16;",
        [("DATE", "part of the date the prices were retrieved")],
    ),
    (
        "3",
        "a pre-registered A/B on 3 runners of two CPU models",
        [("expr", "len(j(RAFT)['scored'])")],
    ),
    ("8573", "Intel Xeon Platinum 8573C", [("MODEL", "part of the CPU model name")]),
    (
        "3",
        "one Intel Xeon Platinum 8573C), 3 Raft replicas with fsync",
        [
            (
                "CONFIG",
                "replicas per phase, a config value of the harness (scripts/raft_files_ab.py, chaos.Group(server, 3, ...))",
            )
        ],
    ),
    (
        "10",
        "10 of 11 claims held: the failover-median band missed low",
        [("expr", "sum(j(RAFT)['verdicts'].values())")],
    ),
    (
        "11",
        "10 of 11 claims held: the failover-median band missed low",
        [("expr", "len(j(RAFT)['verdicts'])")],
    ),
    (
        "2019",
        "(BX, 2019-12-30): ours/Liquibook 0.78",
        [
            (
                "DATE",
                "date of the BX day, inside the frozen primary wording (WORDING in book_h2h_score.py)",
            )
        ],
    ),
    (
        "2026",
        "9V74 GitHub-hosted VM (4 vCPUs), dated 2026-12-30",
        [("DATE", "date of the book head-to-head's scored run (its prediction's date)")],
    ),
    (
        "0.6",
        "inside its band of 0.6 to 1.6",
        [
            (
                "TARGET",
                "the primary's lower edge, frozen in bench/predictions/2026-12-30-book-h2h.md",
            )
        ],
    ),
    (
        "1.6",
        "inside its band of 0.6 to 1.6",
        [
            (
                "TARGET",
                "the primary's upper edge, frozen in bench/predictions/2026-12-30-book-h2h.md",
            )
        ],
    ),
    (
        "0.5",
        "below their band of 0.5 to 2.0",
        [
            (
                "TARGET",
                "the per-class lower edge, frozen in bench/predictions/2026-12-30-book-h2h.md",
            )
        ],
    ),
    (
        "2.0",
        "below their band of 0.5 to 2.0",
        [
            (
                "TARGET",
                "the per-class upper edge, frozen in bench/predictions/2026-12-30-book-h2h.md",
            )
        ],
    ),
    (
        "20,000",
        "deep-book stress case (synthetic flow, about 20,000 orders a side)",
        [("LABEL", "part of the frozen flow label, FLOW_LABEL in scripts/book_h2h_score.py")],
    ),
    (
        "6",
        "75.69. 6 of the 8 claims held",
        [("expr", "sum(c['held'] for c in j(H2H)['attempts'][0]['claims'].values())")],
    ),
    (
        "8",
        "75.69. 6 of the 8 claims held",
        [("expr", "len(j(H2H)['attempts'][0]['claims'])")],
    ),
    (
        "2026",
        "The id map started small by default** (2026-12-30;",
        [("DATE", "date of the change and its A/B")],
    ),
    (
        "6975",
        "Costs, on an Intel Xeon 6975P-C:",
        [("MODEL", "part of the CPU model name (Intel Xeon 6975P-C)")],
    ),
    (
        "6975",
        "the BX day on an Intel Xeon 6975P-C",
        [("MODEL", "part of the CPU model name (Intel Xeon 6975P-C)")],
    ),
    (
        "24",
        "an AMD EPYC 9V74 (the original's model), and the 24 most active stocks of the",
        [
            (
                "CONFIG",
                "the Nasdaq stage's stocks: the 24 tickers with the most add orders, the prediction's frozen rule",
            )
        ],
    ),
    (
        "2019",
        "the 24 most active stocks of the Nasdaq day of 2019-12-30 on an AMD EPYC 9V45",
        [("DATE", "date of the BX and Nasdaq ITCH files (2019-12-30)")],
    ),
    (
        "6975",
        "of 2019-12-30 on an AMD EPYC 9V45 and the Xeon 6975P-C; one thread, in process;",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "2026",
        "four GitHub-hosted VMs (4 vCPUs), dated 2026-12-31 | **The Nasdaq match",
        [("DATE", "date of the rematch's scored runs (its prediction and result names)")],
    ),
    (
        "6975",
        'on match (ours/Liquibook 0.91)" (yes on the Xeon 6975P-C, 1.05). On the BX day',
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "2019",
        'thread: "Against Liquibook on a real day (BX, 2019-12-30), on AMD EPYC 9V74',
        [("DATE", "date of the BX and Nasdaq ITCH files (2019-12-30)")],
    ),
    (
        "80",
        "on a real day (BX, 2019-12-30), on AMD EPYC 9V74 80-Core Processor and Intel(R)",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "6975",
        "EPYC 9V74 80-Core Processor and Intel(R) Xeon(R) 6975P-C: faster than Liquibook on",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "6975",
        "and 1.47, cancel 2.65 and 2.63 (EPYC 9V45, Xeon 6975P-C). The change's costs",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "2019",
        "Nasdaq BX day of 2019-12-30, 29,156,757 messages, every stock's",
        [("DATE", "date of the BX day (2019-12-30)")],
    ),
    (
        "4",
        "on two GitHub-hosted VMs (4 vCPUs), an AMD EPYC",
        [("CONFIG", "vCPUs of the GitHub-hosted runner (ubuntu-latest, 4 vCPUs)")],
    ),
    (
        "7763,",
        "and an AMD EPYC 7763, each job scored alone,",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "2026",
        "job scored alone, dated 2026-12-31 | **Both L2 claims",
        [("DATE", "date of the scored dispatches (their result names)")],
    ),
    (
        "7763,",
        "2.05 on the EPYC 7763, band 0.5 to 2.0;",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "7763,",
        "1.15 on the EPYC 7763, inside it. In the",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "4",
        "client on one 4-vCPU GitHub-hosted VM,",
        [("CONFIG", "vCPUs of the GitHub-hosted runner (ubuntu-latest, 4 vCPUs)")],
    ),
    (
        "7763,",
        "an AMD EPYC 7763, 1 on",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "6975",
        "an Intel Xeon 6975P-C), every ratio",
        [("MODEL", "part of the CPU model name (Intel Xeon 6975P-C)")],
    ),
    (
        "2026",
        "one job, dated 2026-12-31 | **The",
        [("DATE", "date the six scored dispatches were sent")],
    ),
    (
        "1",
        "offered, and under 1% in 6",
        [("LABEL", "the share the sentence counts attempts under (attempts_failed_under_1_pct)")],
    ),
    (
        "7763,",
        "on the EPYC 7763, 1 on",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "7763,",
        "on the EPYC 7763, one follower",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "7763",
        "CPU model (EPYC 7763), and through",
        [("MODEL", "part of the CPU model name (AMD EPYC 7763)")],
    ),
    (
        "6975",
        "only the Xeon 6975P-C reached 1.5x.",
        [("MODEL", "part of the CPU model name (Intel Xeon 6975P-C)")],
    ),
]


def _table() -> tuple[str, tuple[int, int]]:
    """README prose and the span of the headline table in it."""
    text = (REPO / "README.md").read_text()
    lines = text.splitlines()
    i = lines.index("## Headline results")
    start = next(k for k in range(i, len(lines)) if lines[k].startswith("| |"))
    end = next(k for k in range(start, len(lines)) if not lines[k].startswith("|"))
    body = prose(text)
    table = prose("\n".join(lines[start:end])).strip()
    off = body.find(table)
    assert off >= 0
    return body, (off, off + len(table))


def _covered(body: str, span: tuple[int, int], number: str, context: str) -> set[int]:
    """Positions in the table of `number` inside each occurrence of `context`."""
    ctx = re.sub(r"\s+", " ", context)
    out = set()
    for m in re.finditer(re.escape(ctx), body):
        if span[0] <= m.start() < span[1]:
            out |= {m.start() + n.start() for n in NUM.finditer(ctx) if n.group(0) == number}
    return out


def _measured_positions(body: str, span: tuple[int, int]) -> set[int]:
    manifest = json.loads((REPO / "readme-numbers.json").read_text())
    out: set[int] = set()
    for kind in ("measured", "computed", "quoted"):  # each has a committed source
        for e in manifest.get(kind, []):
            out |= _covered(body, span, e["number"], e["context"])
    return out


def test_every_headline_number_is_measured_or_listed():
    body, span = _table()
    measured = _measured_positions(body, span)
    listed: set[int] = set()
    unused = []
    for number, context, _ in HEADLINE:
        pos = _covered(body, span, number, context)
        if not pos:
            unused.append((number, context))
        listed |= pos
    tokens = {m.start(): m.group(0) for m in NUM.finditer(body) if span[0] <= m.start() < span[1]}
    unmapped = [
        (tok, body[max(0, p - 40) : p + 20])
        for p, tok in sorted(tokens.items())
        if p not in measured and p not in listed
    ]
    assert not unmapped, f"unmapped headline numbers: {unmapped}"
    assert not unused, f"HEADLINE entries the table no longer uses: {unused}"


@pytest.mark.parametrize(("number", "context", "meanings"), HEADLINE, ids=lambda x: str(x)[:40])
def test_each_listed_meaning_holds(number, context, meanings):
    assert NUM.search(context) and number in [m.group(0) for m in NUM.finditer(context)]
    for kind, what in meanings:
        if kind == "expr":
            value = evaluate(what)
            shown = number.rstrip(",")
            assert f"{value:,}" == shown or str(value) == shown, (
                f"{what} = {value}, printed {number}"
            )
        else:
            assert kind in CATEGORIES, kind
            assert len(what) > 10, "a listed number says why it is not a measurement"


def test_listed_expressions_cover_the_cross_host_engine_and_echo_split():
    """The row-38 split (Verifier 4 audit): both ends of the 12-17 p99 range and the
    12-25 low end are echo runs; the engine-only ranges stated beside them are the
    engine runs' own min and max."""
    eng = [r["loadgen"]["rtt"]["p99_ns"] for r in remote(MH17, "engine")]
    echo = [r["loadgen"]["rtt"]["p99_ns"] for r in remote(MH17, "echo")]
    assert min(echo) < min(eng) and max(echo) > max(eng)
    body, _ = _table()
    lo, hi = (fmt(edges(x)[1] / 1e6, 2, "low") for x in (min(eng), max(eng)))  # upper edges
    assert f"RTT p99 {lo} to {hi} ms in the 3 engine runs" in body
    b1 = {
        a: [r["added_ms"]["b1_idle100"] for r in j(MH25)["scored"]["rows"] if r["arm"] == a]
        for a in ("engine", "echo")
    }
    assert min(b1["echo"]) < min(b1["engine"])
    lo, hi = (fmt(x, 2, "low") for x in (min(b1["engine"]), max(b1["engine"])))
    assert f"RTT p99 {lo} to {hi} ms over" in body


def test_the_replicated_row_spans_every_scored_runner():
    """A stated range covers every scored run of its configuration (Verifier 4 audit,
    row 31: the headline gave the best 4 of 6 runners). The row prints each change p99
    at its histogram bucket's upper edge, and each ratio as change at its upper edge
    over base at its lower edge, so no figure can sit below the true value."""
    runs = _pipe_runs()
    assert len(runs) == 6
    p99 = [
        edges(x["loadgen"]["rtt"]["p99_ns"])[1]
        for rows in runs
        for x in rows
        if x["arm"] == "change"
    ]
    lo, hi = (fmt(v / 1e6, 3, "low") for v in (min(p99), max(p99)))  # latencies round up
    body, _ = _table()
    assert f"RTT p99 **{lo} to {hi} ms** on all six scored runners" in body
    medians, _ = _edge_ratios()
    lo, hi = (fmt(v, 3, "low") for v in (min(medians), max(medians)))
    assert f"{lo} to {hi} of the previous replication path's" in body


def _pipe_runs() -> list[list[dict]]:
    """Each scored runner's rows of the scored cell."""
    return [
        [x for x in r["result"]["rows"] if x["cell"] == "sleep-engine-25000" and not x["perf"]]
        for r in j(R + PIPE)["runners"]
        if r.get("scored")
    ]


def _edge_ratios() -> tuple[list[float], list[float]]:
    """Per runner and first arm: median change p99 at its upper edge over median base p99
    at its lower edge (the scorer's median rule, from edges); and every single pair's
    ratio on the same edges."""
    medians, pairs = [], []
    for rows in _pipe_runs():
        for a in ("base", "change"):
            c = [
                edges(x["loadgen"]["rtt"]["p99_ns"])[1]
                for x in rows
                if (x["arm"], x["first"]) == ("change", a)
            ]
            b = [
                edges(x["loadgen"]["rtt"]["p99_ns"])[0]
                for x in rows
                if (x["arm"], x["first"]) == ("base", a)
            ]
            medians.append(statistics.median(c) / statistics.median(b))
        by: dict[int, dict] = {}
        for x in rows:
            by.setdefault(x["pair"], {})[x["arm"]] = x["loadgen"]["rtt"]["p99_ns"]
        pairs += [edges(v["change"])[1] / edges(v["base"])[0] for v in by.values() if len(v) == 2]
    return medians, pairs


def _arm_range(rows: list[dict], arm: str, key) -> tuple[float, float]:
    vals = [key(r) for r in rows if arm in ("all", r["arm"])]
    return min(vals), max(vals)


def test_row38_names_the_echo_runs_behind_its_extremes():
    """Each multi-host run's orders/s and the 12-17 RTT p50 give the engine runs' own range;
    an extreme set by an echo run is labelled as one (verifier4 audit, coordinator 12-29)."""
    whole, span = _table()
    body = whole[span[0] : span[1]]
    rate = lambda r: r["loadgen"]["achieved_rate"]  # noqa: E731
    cases = [
        (
            remote(MH17),
            rate,
            "**148,787 to 148,794 orders/s** in the 3 engine runs (148,776 to 148,794 orders/s in all 6 cross-host runs; an echo run gives the low end)",
        ),
        (
            [r for r in j(MH24)["rows"] if r["where"] == "remote"],
            rate,
            "148,609 to 148,611 orders/s in the engine runs (148,596 to 148,611 orders/s with the echo runs; an echo run gives the low end)",
        ),
        (
            j(MH25)["scored"]["rows"],
            lambda r: r["achieved_rate"],
            "149,020 orders/s in each engine run (149,014 to 149,020 orders/s with the echo runs; an echo run gives the low end)",
        ),
        (
            remote(MH17),
            lambda r: edges(r["loadgen"]["rtt"]["p50_ns"])[1] / 1e6,  # upper edges
            "RTT p50 37.75 ms in each engine run (37.75 to 39.85 ms with the echo runs; an echo run gives the top end)",
        ),
    ]
    for rows, key, text in cases:
        assert text in body, text
        nums = [m.group(0).replace(",", "") for m in NUM.finditer(text.replace("**", ""))]
        nums = [n for n in nums if n not in ("3", "6")]
        way = "low" if "RTT" in text else "high"  # latencies round up, rates down
        dp = len(nums[0].split(".")[1]) if "." in nums[0] else 0
        e_lo, e_hi = _arm_range(rows, "engine", key)
        a_lo, a_hi = _arm_range(rows, "all", key)
        engine = nums[:-2]  # one figure when every engine run reads the same
        printed = [fmt(x, dp, way) for x in (e_lo, e_hi)]
        assert (engine * 2)[:2] == printed, (text, e_lo, e_hi)
        assert nums[-2:] == [fmt(x, dp, way) for x in (a_lo, a_hi)], (text, a_lo, a_hi)
        end = "low" if "low end" in text else "top"
        extreme = min(rows, key=key) if end == "low" else max(rows, key=key)
        assert extreme["arm"] == "echo", text
        other = max(rows, key=key) if end == "low" else min(rows, key=key)
        assert key(other) == (e_hi if end == "low" else e_lo), text


WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}
# Rows whose result cell says "missed" but that the intro does not count, and why.
NOT_A_CLAIM_MISS = {
    "over the shard's UDP multicast": "only 2 of 12 unscored probes missed; the row's scored claims held",
}
# The intro's names for the claim-missed rows, and the phrase that finds each row's label.
CLAIM_MISSED_NAMES = {
    "tick to trade twice": ("**Tick to trade", 2),
    # one row, two missed claims (both L2 variants): counted once, as a row
    "both L2 bands against CppTrader (one row)": ("**The ITCH handler against CppTrader's", 1),
    # one row, three missed claims (C1, S100 and S20): counted once, as a row
    "all three gRPC claims against etcd (one row)": ("**Replicated order entry against etcd**", 1),
    "Raft log files": ("Raft log files, v2 against v1", 1),
    "websocket fan-out": ("over the **websocket gateway", 1),
    "ten shards": ("**Ten shards, one per machine**", 1),
    "the book against Liquibook": ("**The matching core against Liquibook**", 1),
    # a pre-registered target reading (Control's, with a stated P), not a band claim
    "the Liquibook rematch's Nasdaq match reading": (
        "**The matching core against Liquibook, the rematch",
        1,
    ),
}


def _headline_rows() -> list[tuple[str, str]]:
    lines = (REPO / "README.md").read_text().splitlines()
    i = lines.index("## Headline results")
    start = next(k for k in range(i, len(lines)) if lines[k].startswith("| |")) + 2
    end = next(k for k in range(start, len(lines)) if not lines[k].startswith("|"))
    rows = []
    for line in lines[start:end]:
        label, result = line.strip("|").split(" | ", 1)
        rows.append((label.strip(), result))
    return rows


def _intro() -> str:
    text = (REPO / "README.md").read_text()
    i = text.index("## Headline results")
    return text[i : text.index("\n| |", i)]


def test_the_intro_counts_match_the_table_rows():
    """The intro's 'N rows say not met, ... nine report a pre-registered claim or reading
    missed, ...' must count the table's own verdicts (Verifier 4's surviving mutant set 'five'
    to 'four')."""
    m = re.search(
        r"(\w+) rows say \*\*not met\*\*, (\w+) says \*\*not reachable\*\*, (\w+) report a "
        r"pre-registered claim or reading missed \((.*?)\), and (\w+) says \*\*not decided\*\*",
        " ".join(_intro().split()),
    )
    assert m, "the intro's verdict sentence changed shape: update this test with it"
    n = [int(x) if x.isdigit() else WORDS[x] for x in m.group(1, 2, 3, 5)]
    rows = _headline_rows()
    not_met = [lab for lab, res in rows if re.search(r"\bnot met\b", res, re.I)]
    reachable = [lab for lab, res in rows if re.search(r"\bnot reachable\b", res, re.I)]
    decided = [lab for lab, res in rows if re.search(r"\bnot decided\b", res, re.I)]
    missed = [
        lab
        for lab, res in rows
        if re.search(r"\bmissed\b", res, re.I)
        and lab not in not_met
        and not any(k in lab for k in NOT_A_CLAIM_MISS)
    ]
    assert n[0] == len(not_met), not_met
    assert n[1] == len(reachable), reachable
    assert n[2] == len(missed), missed
    assert n[3] == len(decided), decided
    named = m.group(4)
    for name, (phrase, count) in CLAIM_MISSED_NAMES.items():
        assert name in named
        assert sum(phrase in lab for lab in missed) == count, (name, missed)
    assert sum(c for _, c in CLAIM_MISSED_NAMES.values()) == len(missed)


def test_the_rows_the_intro_does_not_count_say_why():
    rows = _headline_rows()
    for key, why in NOT_A_CLAIM_MISS.items():
        hits = [res for lab, res in rows if key in lab]
        assert len(hits) == 1 and "unscored probes" in hits[0] and "missed" in hits[0], why


PIPE = "pipeline-ab-gha-49334040036-20261214.json"


def _pipe_ratios() -> tuple[list[float], dict[str, list[float]]]:
    """Each scored runner's two RTT p99 medians (by first arm), and every single pair's
    change / base RTT p99 by CPU model, both from the result file."""
    medians, pairs = [], {}
    for r in j(R + PIPE)["runners"]:
        if not r.get("scored"):
            continue
        medians += [r["scored"]["ratios_by_first_arm"][a]["rtt_p99_25"] for a in ("base", "change")]
        by: dict[int, dict] = {}
        for x in r["result"]["rows"]:
            if x["cell"] == "sleep-engine-25000":
                by.setdefault(x["pair"], {})[x["arm"]] = x["loadgen"]["rtt"]["p99_ns"]
        pairs.setdefault(r["cpu_model"], []).extend(
            v["change"] / v["base"] for v in by.values() if len(v) == 2
        )
    return medians, pairs


def test_the_pipeline_ratio_is_labelled_as_medians():
    """Row 31's 0.185 to 0.313 is a range of per-runner medians (from bucket edges), while
    the RTT range beside it spans single runs, and single pairs reach 0.333 on the same
    edges: the README must say medians wherever it gives that ratio (Control via the
    resume session, 12-30)."""
    medians, pairs = _edge_ratios()
    lo, hi = (fmt(v, 3, "low") for v in (min(medians), max(medians)))
    assert (lo, hi) == ("0.185", "0.313") and max(pairs) > max(medians)  # the label matters
    flat = " ".join((REPO / "README.md").read_text().split())
    assert (
        f"{lo} to {hi} of the previous replication path's in the same runs (change at its "
        "bucket's upper edge over the previous path at its lower edge), as medians: "
        "each runner's median over its pairs that ran the same arm first" in flat
    )
    assert (
        "Each ratio here is a median within one runner, over its pairs that ran the same arm "
        "first; the ranges are over the six runners" in flat
    )
    design = " ".join((REPO / "DESIGN.md").read_text().split())
    assert "medians over the runner's pairs that ran the same arm first, not single pairs" in design


def test_no_single_6975p_c_pipeline_gain_above_the_worst_pair():
    """The resume's 4.4x is the worst single Xeon 6975P-C pair (change at 0.2237 of base,
    4.47x). The README's pipelined section gives the 6975P-C's single runs only as RTT
    ranges, labelled as runs, and states no speedup above that."""
    _, pairs = _pipe_ratios()
    xeon = [p for m, ps in pairs.items() if "6975P-C" in m for p in ps]
    assert len(xeon) == 24 and f"{1 / max(xeon):.2f}" == "4.47"
    text = (REPO / "README.md").read_text()
    sec = text[text.index("**Pipelined replication") : text.index("**Raft over plain TCP")]
    assert sec.startswith("**Pipelined replication (each range is one runner's 6 runs).**")
    flat = " ".join(sec.split())
    for m in re.finditer(r"(\d+(?:\.\d+)?)(?:x| times)\b", flat):
        assert float(m.group(1)) <= 1 / max(xeon), m.group(0)


def test_headline_histogram_figures_are_printed_from_bucket_edges():
    """B3b: every headline figure read from a histogram field is printed from its
    bucket's edge, so the table needs no resolution sentence: lower_edge / upper_edge
    for histograms kept in ns, tick_lower_edge / tick_upper_edge for the tick-to-trade
    handler's per-message percentiles, which the record keeps in ns converted from
    TSC ticks (readme-check refuses the wrong family of edge op for a field)."""
    from exchange_tools.readme_check import (
        PERCENTILE,
        RESOLUTION,
        EdgeRead,
        TickEdgeRead,
        entry_reads,
        instrument_of,
    )

    manifest = json.loads((REPO / "readme-numbers.json").read_text())
    decls = manifest["instruments"]
    body, span = _table()
    table = body[span[0] : span[1]]
    cache: dict = {}
    bare, ticks = [], []
    for e in manifest["measured"] + manifest["computed"]:
        if prose(e["context"]) not in table:
            continue
        for r in entry_reads(e, REPO, cache):
            d = instrument_of(decls, r[0], r[1])
            if d is None or not PERCENTILE.search(r[1]):
                continue
            if d["instrument"] in ("histogram", "histogram-ticks") and not isinstance(r, EdgeRead):
                bare.append((e["number"], e["context"][:50], r[1]))
            if isinstance(r, TickEdgeRead):
                ticks.append(e["number"])
    assert not bare, bare
    assert sorted(set(ticks)) == ["158", "445"]
    assert RESOLUTION not in table
    assert "Handler **158 ns p50, 445 ns p99 per message** (bucket upper edges" in table


# Headline figures printed from a bucket's lower edge alone: each is a comparator,
# baseline or bound, never our own latency (coordinator ruling 12-30: our latencies
# print the bucket's upper edge everywhere, misses included).
LOWER_EDGE_ONLY = {
    "184.5": "the earlier thread-per-symbol client, a comparator",
    "209.7": "the earlier thread-per-symbol client, a comparator",
    "983,040": "the straddling bucket's own lower edge, stated as the bucket",
}


def test_our_headline_latencies_print_the_upper_edge():
    """Every headline figure that reads a bucket edge reads the upper edge, rounded up
    (tag low), unless it is listed above as a comparator or a bucket statement; a ratio
    puts our latency's upper edge over a baseline's lower edge."""
    manifest = json.loads((REPO / "readme-numbers.json").read_text())
    body, span = _table()
    table = body[span[0] : span[1]]
    seen = set()
    for e in manifest["computed"]:
        if prose(e["context"]) not in table:
            continue
        ops = re.findall(r'"op": "((?:tick_)?(?:lower|upper)_edge)"', json.dumps(e["compute"]))
        if not ops:
            continue
        if any(o.endswith("upper_edge") for o in ops):
            if '"op": "div"' not in json.dumps(e["compute"]):  # a ratio's tag is its own
                assert e["favourable"] == "low", (e["number"], e["context"][:60])
            continue
        assert e["number"] in LOWER_EDGE_ONLY, (e["number"], e["context"][:60])
        assert e["favourable"] in ("high", "none"), (e["number"], e["favourable"])
        seen.add(e["number"])
    assert seen == set(LOWER_EDGE_ONLY)


def test_the_bx_day_in_process_tail_is_the_upper_edge_of_one_runs_bucket():
    """Row 32 prints the BX day's in-process p99 and p99.9 per message as the upper edge
    of the 9-run median. With 9 runs the median is one run's own value, so it is a
    bucket lower edge, and since upper_edge is monotone, the median of the runs' upper
    edges is the upper edge of the median: 216 and 464 ns, against 208 and 448."""
    score = j(R + "bx-replay-score-20261217.json")
    src = j(score["inproc"])
    runs = [
        run
        for r in src["rows"]
        if r["input"] == "bx" and r["kind"] == "latency"
        for run in r["replay"]["runs"]
    ]
    assert len(runs) == score["inproc_summary"]["latency_runs"]["bx"] == 9
    body, span = _table()
    table = body[span[0] : span[1]]
    shown = []
    for k in ("p99_ns", "p999_ns"):
        vals = [run[k] for run in runs]
        med = statistics.median(vals)
        assert med in vals and med == score["inproc_summary"]["latency_median_ns"]["bx"][k]
        up = edges(med)[1]
        assert statistics.median(edges(v)[1] for v in vals) == up
        shown.append(up)
    assert shown == [216, 464]
    assert (
        "in process the day runs at 11.6 million messages/s, p99 216 ns and p99.9 464 ns "
        "per message (bucket upper edges, medians of 9 runs)" in table
    )


def test_our_matching_latency_reads_the_same_everywhere_in_the_readme():
    """One quantity, one figure (resume session, 12-30): the synthetic 1M p99 and the BX
    day's in-process p99 and p99.9 print at bucket upper edges wherever they appear (the
    headline rows, the results bullet and the generated bench table); 208 ns is left only
    in the map baseline's row, a lower edge."""
    text = (REPO / "README.md").read_text()
    lines = text.splitlines()
    assert (
        "| Matching, one shard in process (Apple M4, 1M synthetic messages) | **20,363,675 messages/s**, p99 216 ns per message (a bucket upper edge) |"
        in lines
    )
    assert "p99 216 ns and p99.9 464 ns per message (bucket upper edges, medians of 9 runs)" in text
    flat = " ".join(text.split())
    assert (
        "Per message, p99 216 ns and p99.9 464 ns (bucket upper edges of the medians of 9 runs), against 432 and 736 ns for synthetic flow."
        in flat
    )
    fast = next(ln for ln in lines if ln.startswith("| fast | 20,363,675 |"))
    assert "| 44 ns | 216 ns | 304 ns |" in fast
    with_208 = [ln for ln in lines if re.search(r"\b208 ns\b", ln)]
    assert len(with_208) == 1 and with_208[0].startswith("| map |"), with_208
    assert not re.search(r"\b448 ns\b", text)


# A body figure may read a lower edge where the headline reads the same record's upper
# edge only when it is one of these, and its paragraph says it is a lower edge.
BODY_LOWER_EDGE_READINGS = {
    ("| 150 / 150 | 419 / 419 |", "150"): "the 12-24 tick-to-trade claim table, as scored",
    ("| 150 / 150 | 419 / 419 |", "419"): "the 12-24 tick-to-trade claim table, as scored",
    ("983.1 µs (undecided", "983.1"): "the 12-29 verdict's per-run readings",
}


def _record_key(f: str, p: str, v: float) -> tuple:
    """One histogram percentile of one record, however a figure reaches it: the file,
    whether it is a response time, which percentile, the arm a path names (echo or sync,
    the controls) and the bucket its value falls in (ns, µs and ms fields alike)."""
    from exchange_tools.histogram_edges import bucket, lower_bound

    pct = re.findall(r"p(50|90|99|999|9999)(?![0-9])", p)
    arm = next((a for a in ("echo", "sync") if re.search(rf"\b{a}\b|[._]{a}[._]", p)), "")
    unit = re.search(r"_(ns|us|ms)(?:\.\d+)?$", p)
    ns = round(v * {"ns": 1, "us": 1e3, "ms": 1e6}[unit.group(1)] if unit else v)
    return (
        f,
        "response" in p,
        pct[-1] if pct else None,
        arm,
        lower_bound(bucket(ns)) if ns > 0 else ns,
    )


def test_our_headline_latencies_read_the_same_edge_in_the_body():
    """Every headline figure of ours that the body prints again, for the same record and
    percentile, is printed from the same edge and rounded the same way: a headline upper
    edge is an upper edge in the body too, by the same compute or one equal to it. Only
    the scorer's own readings listed above may stay lower edges, labelled as such."""
    from exchange_tools import readme_check as rc

    text = (REPO / "README.md").read_text()
    man = json.loads((REPO / "readme-numbers.json").read_text())
    flat = prose(text)
    h0 = flat.index("## Headline results")
    h1 = flat.index(" ## ", h0 + 5)
    cache: dict = {}
    decls = man["instruments"]

    def hist_reads(e):
        return [
            r
            for r in rc.entry_reads(e, REPO, cache)
            if rc.PERCENTILE.search(r[1])
            and (rc.instrument_of(decls, *r) or {}).get("instrument", "").startswith("histogram")
        ]

    def value(f, p):
        return rc.lookup(cache.setdefault(f, rc.load(REPO / f)), p)

    head: dict = {}
    body = []
    for e in man["measured"] + man["computed"]:
        i = flat.find(prose(e["context"]))
        if i < 0:
            continue
        side = rc.edge_side(e) or "lower"
        if side == "mixed":
            continue
        reads = hist_reads(e)
        if h0 <= i < h1:
            for f, p in reads:
                v = value(f, p)
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    head.setdefault(_record_key(f, p, v), set()).add(
                        (side, e.get("favourable"), e["number"])
                    )
        else:  # a range or median over runs is checked against each run it reads
            body += [(e, side, r) for r in reads]
    checked, wrong = 0, []
    for e, side, (f, p) in body:
        v = value(f, p)
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            continue  # a row a `where` filter reads, not a percentile
        prints = head.get(_record_key(f, p, v))
        if not prints:
            continue
        checked += 1
        want = {(s, t) for s, t, _ in prints if s == "upper"} or {(s, t) for s, t, _ in prints}
        # a bucket's own edge stated as such ("the bucket from 983,040 ns", favourable none)
        # is not a reading of the percentile, so the headline's same statement matches it
        want |= {(s, t) for s, t, _ in prints if t == "none"}
        if (side, e.get("favourable")) in want:
            continue
        key = next(
            (k for k in BODY_LOWER_EDGE_READINGS if k[0] in e["context"] and k[1] == e["number"]),
            None,
        )
        ctx = prose(e["context"])
        unit = next(u for u, _, _ in rc.label_units(text) if ctx in u)
        section = next(x for x in rc.sections(text) if ctx in x)
        if key and side == "lower" and ("lower edge" in unit or rc.RESOLUTION in section):
            continue
        wrong.append((e["number"], side, sorted(prints), e["context"][:70]))
    assert wrong == [], wrong
    assert checked >= 45, checked  # the BX day, gRPC, ten-shard, cross-host and sleep figures
