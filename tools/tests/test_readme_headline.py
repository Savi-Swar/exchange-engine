# ruff: noqa: E501  (README contexts and reasons are quoted whole)
"""The README headline table: every number maps to a committed result or is listed here.

The first step of a README-literals test in the pattern of nanoserve's
tests/test_rl_report.py. Each number token in the headline table (found the way
readme-check finds them) is either covered by a readme-numbers.json `measured` entry,
whose JSON file and path readme-check compares to the printed value, or listed in
HEADLINE below under a context that contains it, with each of its meanings:

- ("expr", python over committed results): computed here and compared to the token;
- ("DATE" | "MODEL" | "LABEL" | "TARGET" | "CONFIG", reason): not a measurement (a
  date, part of a CPU model or protocol name, a claim or prediction number, a bound
  set before the run, a setup value), and why;
- ("DERIVED", reason): a count or figure the record supports, checked by hand and
  not yet an expression. These are the remaining work.

The test fails on an unmapped number, an expression that does not give the printed
token, or an entry the table no longer uses. Scope: the headline table only.
"""

from __future__ import annotations

import json
import re
from functools import cache
from pathlib import Path

import pytest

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
CATEGORIES = {"DATE", "MODEL", "LABEL", "TARGET", "CONFIG", "DERIVED"}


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
        "623,271",
        "as 623,271 MoldUDP64 packets",
        [
            (
                "DERIVED",
                "INPUT_PACKETS in scripts/itch_t2t_score_2.py (itch_t2t --count on the Mac copy)",
            )
        ],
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
        "With every run started after a cool-down reading of at most 0.5 busy cores (the BX runs read 0.2 to 0.3 just before launch): RTT p99 **69.7 to 73.8 µs**, p99.9 155.7 to 229.4 µs in 3 runs",
        [("DERIVED", "runs: one per rotated block of the cell")],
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
        "0.254 to 0.328 ms on four Xeon 6975P-C, 0.655 to 2.228 ms on an EPYC 9V45 and 0.754 to 1.016 ms on a Xeon Platinum 8370C; 0.174 to 0.302 of the previous",
        [("MODEL", "part of the CPU model name")],
    ),
    (
        "8370",
        "0.254 to 0.328 ms on four Xeon 6975P-C, 0.655 to 2.228 ms on an EPYC 9V45 and 0.754 to 1.016 ms on a Xeon Platinum 8370C; 0.174 to 0.302 of the previous",
        [("MODEL", "part of the CPU model name")],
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
        "3",
        "RTT p99 **131.1 to 155.6 µs** in all 3 runs, every shard log replayed identically",
        [("DERIVED", "the prediction ran 3 engine runs; claim 2 held in each (scored.claims)")],
    ),
    (
        "1",
        "Under 1 ms for binary on a single host only",
        [("TARGET", "the roadmap target, RTT p99 under 1 ms (claim 2 of the prediction)")],
    ),
    (
        "3",
        "RTT p99 **1.05 to 1.25 ms** in 3 runs, every shard log replayed identically; the earlier",
        [
            (
                "DERIVED",
                "the run has 3 blocks and each client runs once per arm in each (scored.blocks lists 0, 1, 2; the scorer refuses a missing or doubled cell)",
            )
        ],
    ),
    (
        "2026",
        "client measured 184.6 to 209.8 ms in the same run, which suggests most of the 125.9 ms recorded on 2026-12-04 was",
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
        "3",
        "engine RTT p99 1.05 to 1.18 ms in 3 runs (one of them",
        [
            (
                "DERIVED",
                "the prediction's run set: 3 blocks x 2 clients x 2 arms, 12 runs (the scorer refuses any other); 3 cb1conn engine runs",
            )
        ],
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
        "3",
        "engine response p99 819.2, 852.0 and 819.2 µs and RTT p99 688.2, 688.2 and 655.4 µs in 3 runs",
        [("DERIVED", "engine runs per client in the prediction's run set (3 blocks)")],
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
        "over the bound in 3 of 3 (1.71, 1.84 and 1.58 ms) and RTT p99 over, over and undecided (1.05, 1.05 and 0.99 ms; 983,040 ns straddles 1 ms)",
        [
            (
                "TARGET",
                "cb1conn engine runs in the prediction's run set (3 blocks), each over the bound by the scorers' reading function",
            )
        ],
    ),
    (
        "1",
        "over the bound in 3 of 3 (1.71, 1.84 and 1.58 ms) and RTT p99 over, over and undecided (1.05, 1.05 and 0.99 ms; 983,040 ns straddles 1 ms)",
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
        "(under, undecided and over the 950,272 ns bound in its 3 runs; 983,040 ns straddles 1 ms)",
        [
            (
                "TARGET",
                "the prediction's bound (bench/predictions/2026-12-29-m4-grpc-submsec.md), a lower bucket edge of the latency histogram",
            )
        ],
    ),
    (
        "3",
        "(under, undecided and over the 950,272 ns bound in its 3 runs; 983,040 ns straddles 1 ms)",
        [("DERIVED", "the prediction's 3 engine runs per client (ABBA over 3 blocks)")],
    ),
    (
        "1",
        "(under, undecided and over the 950,272 ns bound in its 3 runs; 983,040 ns straddles 1 ms)",
        [("TARGET", "the roadmap's 1 ms target; the reading rule says 983,040 ns straddles it")],
    ),
    (
        "1,",
        "engine run in block 1, response p99 2.23 ms and RTT p99 1.25 ms, both over the bound",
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
        "RTT p99 44.05 to 46.14 ms in the 3 engine runs, 3.41 to 7.12 ms above the tunnel's p99",
        [("expr", "len(remote(MH17, 'engine'))")],
    ),
    (
        "3",
        "with the 3 echo runs, which give both ends, 41.95 to 52.43 ms and 3.28 to 12.64 ms",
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
        "3",
        "Failover, kill to the next accepted order (3 x 1,000 kills on Actions); target",
        [
            (
                "DERIVED",
                "run count of each set the row gives: kills_runs=3 in both the scored fsync-on run and the fsync-off run (the score file lists the three run files)",
            )
        ],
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
        "12",
        "median 65.8 to 68.3 ms, p99 93.4 to 99.8 ms; **2,986 of 3,000** under 100 ms, 12 of the 14 slower ones",
        [
            (
                "DERIVED",
                "12 of the 14: the kills over 100 ms with a survivor's dropped ticks, 0 + 9 + 3 over the three runs (over_100ms_dropped_ticks in bench/results/failover-prevote-50984031518.json; tools/tests/test_failover_rerun_result.py pins it)",
            )
        ],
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
        "66",
        "and one Azure EPYC 7763 (Virtual Disk), none with the MSFT NVMe Accelerator disk that all three scored runners of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded); the fsync probe saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each.",
        [
            (
                "DERIVED",
                "probe spans by the probe files' own first and last records: 66.3, 66.0 and 68.1 minutes (bench/results/failover-ab-51657856929/kills-ab-probe-{0,1,2}.jsonl, t_ns of the start and stop lines)",
            )
        ],
    ),
    (
        "68",
        "and one Azure EPYC 7763 (Virtual Disk), none with the MSFT NVMe Accelerator disk that all three scored runners of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded); the fsync probe saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each.",
        [
            (
                "DERIVED",
                "probe spans by the probe files' own first and last records: 66.3, 66.0 and 68.1 minutes (bench/results/failover-ab-51657856929/kills-ab-probe-{0,1,2}.jsonl, t_ns of the start and stop lines)",
            )
        ],
    ),
    (
        "13",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [
            (
                "DERIVED",
                "kills of 100 ms or more in the v2 arm of the Raft files A/B (predicted 2026-12-23, run 2026-12-24): F2's 3 + 10 (bench/predictions/2026-12-23-raft-files-ab.md, Outcome), all 13 in dispatch 3's raw file (bench/results/raft-files-ab-gha-3e55b61/03-51518343797/raft-files-ab.json)",
            )
        ],
    ),
    (
        "600",
        "had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups",
        [("DERIVED", "kills in that A/B's v2 arm: 3 scored runners x 4 v2 blocks x 50 kills")],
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
        "one 10.036 s window at 1M/s per shard",
        [
            (
                "CONFIG",
                "the per-shard offered rate of rounds 0 to 3, 1,000,000/s (bench/predictions/2026-12-18-ten-shards.md)",
            )
        ],
    ),
    (
        "2",
        "RTT p99 63.0 to 218.2 ms at that rate, against a predicted 2 ms",
        [("TARGET", "claim 3's bound in bench/predictions/2026-12-18-ten-shards.md")],
    ),
    (
        "2026",
        "A scored rerun (2026-12-25) with every book reserved at 524,288 orders, on 10 runners of six CPU models",
        [("DATE", "the run's date (2026-12-25 UTC)")],
    ),
    (
        "524,288",
        "A scored rerun (2026-12-25) with every book reserved at 524,288 orders, on 10 runners of six CPU models",
        [
            (
                "CONFIG",
                "the reserve the plan sets for every book (--initial-orders 524288; bench/predictions/2026-12-25-tenshard-reserve.md)",
            )
        ],
    ),
    (
        "10",
        "A scored rerun (2026-12-25) with every book reserved at 524,288 orders, on 10 runners of six CPU models",
        [("expr", "len(j(RESERVE)['cells_reported'])")],
    ),
    (
        "2",
        "RTT p99 **MISSED** again, 113.3 ms on one runner against 0.27 to 1.38 ms on the other nine, where the claim needed every runner under 2 ms",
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
    (
        "100,000",
        "at most about 100,000/s by the cheapest measured CPU cost",
        [
            (
                "DERIVED",
                "4 CPUs / 38.9 µs (the cheapest server plus load-generator CPU per auction measured on the callback server, run 49620531214) = 102,8xx, rounded down; pinned by tools/tests/test_auction_callback_result.py",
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
    lo, hi = (fmt(x / 1e6, 2, "low") for x in (min(eng), max(eng)))  # latencies round up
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
    row 31: the headline gave the best 4 of 6 runners)."""
    d = j(R + "pipeline-ab-gha-49334040036-20261214.json")
    runs = [r for r in d["runners"] if r.get("scored")]
    p99 = [
        v
        for r in runs
        for v in r["scored"]["cells"]["sleep-engine-25000"]["change"]["rtt_ms"]["p99"]
    ]
    ratio = [
        r["scored"]["ratios_by_first_arm"][a]["rtt_p99_25"]
        for r in runs
        for a in ("base", "change")
    ]
    body, _ = _table()
    assert f"RTT p99 **{min(p99)} to {max(p99)} ms** on all six scored runners" in body
    assert len(runs) == 6
    assert f"{min(ratio)} to {max(ratio)} of the previous replication path's" in body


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
            lambda r: r["loadgen"]["rtt"]["p50_ns"] / 1e6,
            "RTT p50 35.66 ms in each engine run (35.66 to 37.75 ms with the echo runs; an echo run gives the top end)",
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


WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8}
# Rows whose result cell says "missed" but that the intro does not count, and why.
NOT_A_CLAIM_MISS = {
    "over the shard's UDP multicast": "only 2 of 12 unscored probes missed; the row's scored claims held",
}
# The intro's names for the claim-missed rows, and the phrase that finds each row's label.
CLAIM_MISSED_NAMES = {
    "tick to trade twice": ("**Tick to trade", 2),
    "Raft log files": ("Raft log files, v2 against v1", 1),
    "websocket fan-out": ("over the **websocket gateway", 1),
    "ten shards": ("**Ten shards, one per machine**", 1),
    "the book against Liquibook": ("**The matching core against Liquibook**", 1),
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
    """The intro's 'N rows say not met, ... five report a pre-registered claim missed, ...'
    must count the table's own verdicts (Verifier 4's surviving mutant set 'five' to 'four')."""
    m = re.search(
        r"(\w+) rows say \*\*not met\*\*, (\w+) says \*\*not reachable\*\*, (\w+) report a "
        r"pre-registered claim missed \((.*?)\), and (\w+) says \*\*not decided\*\*",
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
    """Row 31's 0.174 to 0.302 is a range of per-runner medians, while the RTT range
    beside it spans single runs, and single pairs reach 0.3148 (an EPYC 9V45): the
    README must say medians wherever it gives that ratio (Control via the resume
    session, 12-30)."""
    medians, pairs = _pipe_ratios()
    lo, hi = f"{min(medians):.3f}", f"{max(medians):.3f}"
    worst = max(p for ps in pairs.values() for p in ps)
    assert (lo, hi) == ("0.174", "0.302") and worst > max(medians)  # the label matters
    flat = " ".join((REPO / "README.md").read_text().split())
    assert (
        f"{lo} to {hi} of the previous replication path's in the same runs, as medians: "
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
