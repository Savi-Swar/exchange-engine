#!/usr/bin/env python3
"""The replication head-to-head's frozen rules (bench/predictions/2026-12-30-repl-h2h-etcd.md).

Constants and pure functions shared by the runner-side driver (scripts/repl_h2h.py) and the
scorer (scripts/repl_h2h_score.py): the ladder, the pass rule, which attempts a rate gets,
and each system's capacity bracket at a p99 bound. Nothing here reads a clock, a file or a
process, so the scorer can replay a block from its raw rung records and refuse one that did
not follow the procedure.

Every direction that has to be chosen is chosen against this repo: our p99 is read at its
histogram bucket's upper edge and etcd's at the lower edge; our capacity is the rate we
acknowledged at our highest passing rate (a lower bound), etcd's is the offered rate of its
lowest failing rate (an upper bound).
"""

from __future__ import annotations

import math

# ---------------------------------------------------------------- the baseline, pinned

ETCD_VERSION = "v3.7.5"
ETCD_COMMIT = "fa584c3d18508839a18415675572391aeacd0646"
ETCD_ASSET = "etcd-v3.7.5-linux-amd64.tar.gz"
ETCD_BYTES = 23_996_548
ETCD_SHA256 = "c94423a71b2fd7ce4f291968ae7d7bc76194ee16b99d2d8a83001f25f64712b4"
# The one server flag that is not a default or cluster wiring: etcd's own suggested maximum
# (server/storage/quota.go MaxQuotaBytes), so no rung can end in a space alarm.
ETCD_QUOTA_BYTES = 8 * 1024 * 1024 * 1024

# ---------------------------------------------------------------- arms and the job's order

OURS_GRPC = "ours_grpc"  # this repo, gRPC Submit: the primary arm
ETCD = "etcd"  # etcd KV.Put through the same client path
OURS_BINARY = "ours_binary"  # this repo, binary order entry: a different client protocol
ARMS = (OURS_GRPC, ETCD, OURS_BINARY)
OURS = (OURS_GRPC, OURS_BINARY)


def block_order(dispatch: int) -> tuple[str, ...]:
    """The six blocks of dispatch number `dispatch` (1-based), a mirror: X Y B | B Y X. X is
    ours-gRPC on odd dispatches and etcd on even ones. Blocks 0-2 are pair 1, 3-5 pair 2."""
    if dispatch < 1:
        raise ValueError("dispatch numbers start at 1")
    x, y = (OURS_GRPC, ETCD) if dispatch % 2 == 1 else (ETCD, OURS_GRPC)
    return (x, y, OURS_BINARY, OURS_BINARY, y, x)


def pair_of(block: int) -> int:
    """0 for the first half's blocks, 1 for the second half's."""
    if not 0 <= block < 6:
        raise ValueError(f"block {block}")
    return 0 if block < 3 else 1


# ---------------------------------------------------------------- the ladder

COARSE = tuple(2000 * 2**k for k in range(7))  # 2,000 .. 128,000 writes/s offered
BISECTIONS = {OURS_GRPC: 4, ETCD: 4, OURS_BINARY: 0}  # the binary arm: coarse ladder only
WARM_S = 3
WINDOW_S = 15
SUSTAIN_WINDOW_S = 60
DRAIN_S = 5  # after the last intended send, how long an answer may still arrive
ACK_MIN_PCT = 99
GRPC_CONNS = 100  # the etcd docs' benchmark setting, for both gRPC arms
BINARY_CONNS = 8  # one per symbol, as this repo's binary rows ran
SYMBOLS = 8
KEY_BYTES = 16
VALUE_BYTES = 32

# p99 bounds, ns. The primary is etcd's default for a slow unary request
# (--warning-unary-request-duration, 300 ms); the ladder navigates on it. The others are
# read from the same rungs.
PRIMARY_MS = 300
BOUNDS_MS = (300, 100, 20)
TIGHTEST_MS = min(BOUNDS_MS)

PACERS = 2  # client pacing threads
SEED = 1  # the flow's seed (src/h2h/repl_client.h)

_M64 = (1 << 64) - 1


def splitmix64(x: int) -> int:
    """src/h2h/repl_client.h splitmix64."""
    x = (x + 0x9E3779B97F4A7C15) & _M64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _M64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _M64
    return x ^ (x >> 31)


def put_key(i: int) -> str:
    """The key of etcd write i (repl_client.h put_key)."""
    return f"k{i % 10**15:015d}"


def put_value(i: int, seed: int = SEED) -> str:
    """The value of etcd write i (repl_client.h put_value)."""
    h = splitmix64(splitmix64(seed) ^ i)
    return f"{h:016x}{splitmix64(h):016x}"


# The durability check's serial phase: writes with one in flight, and the syncs a majority
# must then have made (two members' own sync for every write).
SERIAL_WRITES = 2000
SERIAL_SYNCS_MIN = 2 * SERIAL_WRITES


def serial_ok(acked: int, counter_sum: int, strace_sum: int) -> bool:
    """The durability check: every serial write acknowledged, and both the system's own sync
    counters and the fsync + fdatasync calls strace saw, summed over the three members,
    reach two per write."""
    return (
        acked == SERIAL_WRITES
        and counter_sum >= SERIAL_SYNCS_MIN
        and strace_sum >= SERIAL_SYNCS_MIN
    )


# etcd's own benchmark tool, once per half of a job, at the etcd documentation's benchmark
# setting (100 connections, 1,000 clients), against the leader of a fresh cluster.
TOOL_TOTAL = 200_000
TOOL_CONNS = 100
TOOL_CLIENTS = 1000

# The memory check (its own stage, nothing timed): as many writes as the longest rung can
# offer at the top rate, loaded closed-loop, in a phase of fixed length whatever the speed.
FILL_WRITES = COARSE[-1] * (WARM_S + SUSTAIN_WINDOW_S)
FILL_INFLIGHT = 1000
FILL_BUDGET_S = 1200
MEM_MIN_PCT = 20  # MemAvailable must stay at or above this share of MemTotal

# ---------------------------------------------------------------- the histogram's edges
# src/exchange/histogram.h, as tools/exchange_tools/histogram_edges.py mirrors it.

SUB = 16
BUCKETS = 16 + (64 - 4) * SUB


def lower_bound(b: int) -> int:
    if b < 16:
        return b
    e = (b - 16) // SUB + 4
    sub = (b - 16) % SUB
    return (16 + sub) << (e - 4)


def p99_bucket(hist: list[list[int]], offered: int) -> int | None:
    """The bucket that holds the p99 response time of `offered` requests, nearest rank
    (the smallest value with at least 99% of the requests at or below it). `hist` is the
    client's [[bucket, count], ...] of the requests that were acknowledged; a request that
    was not counts as slower than every bucket. None: the p99 is such a request."""
    if offered <= 0:
        return None
    rank = (99 * offered + 99) // 100  # ceil(0.99 x offered)
    acc = 0
    for b, c in sorted((int(b), int(c)) for b, c in hist):
        if not 0 <= b < BUCKETS or c < 0:
            raise ValueError(f"bad histogram entry {b}, {c}")
        acc += c
        if acc >= rank:
            return b
    return None


def p99_edges_ns(hist: list[list[int]], offered: int) -> tuple[int, int] | None:
    """(lower edge, upper edge) in ns of the p99's bucket; the true p99 is at least the
    lower and below the upper. None when the p99 is an unacknowledged request."""
    b = p99_bucket(hist, offered)
    return None if b is None else (lower_bound(b), lower_bound(b + 1))


# ---------------------------------------------------------------- the pass rule


# The client's own lateness. A rung the client could not offer on time says nothing about
# the server, so an attempt is CLIENT-LIMITED at a bound when the p99 of the client's send
# lag (hand-over to the transport minus the request's due time, over the window's requests
# it sent), read at its bucket's upper edge, is over a tenth of that bound. A tenth: the
# response time is measured from the due time, so it contains the send lag; with the lag's
# p99 within a tenth of the bound the client alone cannot move a p99 verdict by more than a
# tenth of the bound, which is the order of the instrument (a histogram bucket is 6.25% wide,
# a bisected bracket 4.4%). Both uses of the rule lean against this repo: a client-limited
# attempt never passes for ours, and a client-limited failure does not bound etcd.
LAG_QUANTILE_PCT = 99  # p99_bucket's quantile
LAG_BOUND_DIVISOR = 10


def send_lag_p99_upper_ns(attempt: dict) -> int | None:
    """The upper edge of the bucket holding the p99 of the client's send lag; None when it
    sent nothing in the window (every request shed: the server's doing, not the client's)."""
    h = attempt["client"]["send_lag_hist"]
    n = sum(int(c) for _, c in h)
    e = p99_edges_ns(h, n) if n > 0 else None
    return None if e is None else e[1]


def client_limited(attempt: dict, bound_ms: int) -> bool:
    if bound_ms not in BOUNDS_MS:
        raise ValueError(f"bound {bound_ms} ms is not one of {BOUNDS_MS}")
    lag = send_lag_p99_upper_ns(attempt)
    return lag is not None and lag * LAG_BOUND_DIVISOR > bound_ms * 1_000_000


def timing_fails(attempt: dict, system: str, bound_ms: int) -> str | None:
    """None when this attempt meets the timing rule at the bound, otherwise the first reason
    it does not. An attempt is one rung's raw record: `client` (the client's JSON) and
    `leader_stable`.

    Timing rule: no request failed, at least 99% of the offered requests were acknowledged,
    the leader did not change, and the p99 response time over the OFFERED requests is within
    the bound (a request that was shed or never answered is slower than any bucket)."""
    if system not in ARMS:
        raise ValueError(f"system {system!r}")
    if bound_ms not in BOUNDS_MS:
        raise ValueError(f"bound {bound_ms} ms is not one of {BOUNDS_MS}")
    c = attempt["client"]
    offered = int(c["offered"])
    if offered <= 0:
        return "nothing offered"
    if int(c["errors"]) != 0 or int(c["warm_errors"]) != 0:
        return "errors"
    if int(c["acked"]) * 100 < ACK_MIN_PCT * offered:
        return "acknowledged under 99% of offered"
    if attempt["leader_stable"] is not True:
        return "leader changed"
    e = p99_edges_ns(c["response_hist"], offered)
    if e is None:
        return "p99 unacknowledged"
    lower, upper = e
    # Against this repo: ours must fit under the bound with its bucket's upper edge, etcd
    # is let through on its lower edge.
    at = lower if system == ETCD else upper
    return None if at <= bound_ms * 1_000_000 else "p99 over the bound"


def timing_passes(attempt: dict, system: str, bound_ms: int) -> bool:
    return timing_fails(attempt, system, bound_ms) is None


CHECK_FAILED = "correctness check failed"
CLIENT_LIMITED = "client-limited"


def why_fails(attempt: dict, system: str, bound_ms: int) -> str | None:
    """None when this attempt PASSES at the bound, otherwise the first reason it fails.

    etcd passes on the timing rule alone. Ours must also have passed its per-rung
    correctness check (`check` is None: replicas applied the same count, no Rejected event,
    identical logs) and must not be client-limited at the bound. Both extra conditions are
    against this repo only: a failed check on etcd's side voids the job (the scorer cannot
    tell a harness fault from an etcd fault and takes no credit from either), and a
    client-limited attempt that meets the timing rule still counts as a pass for etcd."""
    why = timing_fails(attempt, system, bound_ms)
    if why is not None or system == ETCD:
        return why
    if attempt["check"] is not None:
        return CHECK_FAILED
    if client_limited(attempt, bound_ms):
        return CLIENT_LIMITED
    return None


def passes(attempt: dict, system: str, bound_ms: int) -> bool:
    return why_fails(attempt, system, bound_ms) is None


def needs_second(first: dict, system: str) -> bool:
    """A rate gets a second attempt when its first fails at the tightest bound, so at every
    bound a rate fails only when two attempts in a row fail at it."""
    return not passes(first, system, TIGHTEST_MS)


def rate_passes(attempts: list[dict], system: str, bound_ms: int) -> bool:
    """A rate passes at a bound when any of its (one or two) attempts does."""
    if not 1 <= len(attempts) <= 2:
        raise ValueError(f"{len(attempts)} attempts at one rate")
    return any(passes(a, system, bound_ms) for a in attempts)


def acked_per_s(attempt: dict) -> float:
    c = attempt["client"]
    return int(c["acked"]) / int(c["window_s"])


# ---------------------------------------------------------------- navigation


def midpoint(lo: int, hi: int) -> int:
    """The geometric middle of two rates, to a whole write per second."""
    return int(round(math.sqrt(lo * hi)))


def next_rate(system: str, done: list[tuple[int, bool]]) -> int | None:
    """The next rate of a block, from the rates done so far and whether each passed at the
    primary bound (after its attempts). None: the block's ladder is finished.

    Ascending the coarse ladder to the first failing rate, then BISECTIONS geometric
    bisections between the highest passing rate and that failing one. Raises when `done`
    is not a sequence this rule produces (the scorer replays every block through it)."""
    n = len(done)
    k = 0
    while k < n and k < len(COARSE):
        if done[k][0] != COARSE[k]:
            raise ValueError(f"rate {done[k][0]} is not coarse rate {k} ({COARSE[k]})")
        if not done[k][1]:
            break
        k += 1
    if k == n:  # every rate so far is a coarse pass
        return COARSE[k] if k < len(COARSE) else None  # None: passed the top rate
    if k == len(COARSE):
        raise ValueError("rates after a passed top rate")
    # done[k] is the first coarse failure.
    if k == 0:
        if n > 1:
            raise ValueError("rates after a failed lowest rate")
        return None  # failed the lowest rate: nothing to bisect
    lo, hi = COARSE[k - 1], COARSE[k]
    steps = done[k + 1 :]
    if len(steps) > BISECTIONS[system]:
        raise ValueError("more bisection steps than the rule allows")
    for r, ok in steps:
        if r != midpoint(lo, hi):
            raise ValueError(f"rate {r} is not the middle of {lo} and {hi}")
        if ok:
            lo = r
        else:
            hi = r
    if len(steps) == BISECTIONS[system]:
        return None
    return midpoint(lo, hi)


# Blind dry runs: every timed rung is offered the LOWEST rate whatever rate the ladder names,
# and the ladder is steered by this made-up capacity instead of by what was measured, so the
# fail, retry and bisection paths all run and nothing printed depends on how fast a system is.
BLIND_CAPACITY = {OURS_GRPC: 9000, ETCD: 5000, OURS_BINARY: 20000}
BLIND_RATE = COARSE[0]


def blind_verdict(system: str, named_rate: int) -> bool:
    return named_rate < BLIND_CAPACITY[system]


# ---------------------------------------------------------------- brackets and the ratio


def rate_limited(attempts: list[dict], bound_ms: int) -> bool:
    """A rate is client-limited at a bound when any of its attempts is."""
    return any(client_limited(a, bound_ms) for a in attempts)


def bracket(
    system: str,
    rates: list[tuple[int, list[dict]]],
    bound_ms: int,
    client_proven: int | None = None,
) -> dict:
    """A block's capacity bracket at a bound, from every rate it visited (in any order) with
    that rate's attempts. The ladder is steered by the primary bound only, so at another
    bound the visited rates need not pass and fail in order; both ends are then read at
    their conservative side:

    floor: the highest rate that passes with every lower visited rate passing too (None:
      the lowest visited rate fails). A lower bound on capacity; ours is credited
      floor_acked_per_s, what was acknowledged there (the lower of two passing attempts).
    ceiling: the lowest visited rate above the HIGHEST passing rate, wherever that is, whose
      failure counts. An upper bound; etcd is credited it. A failing rate that is
      client-limited does not count, unless it is at or below `client_proven`: the highest
      rate ours passed at this bound through the same client in the same job (so the client
      was shown to drive at least that rate). None: no failure counts, and `unbounded` says
      why: "top" (the highest visited rate passes) or "client" (every failing rate above the
      highest pass was client-limited).
    ceiling_raw: the same without the client rule; skipped: the failing rates the rule set
      aside below the ceiling; limited: every visited rate that was client-limited.
    retried: rates that passed only on their second attempt. floor_retried / top_retried:
      whether the floor rate, or the highest passing rate, was one of them."""
    by_rate = sorted(rates, key=lambda x: x[0])
    if not by_rate:
        raise ValueError("a block with no rates")
    if len({r for r, _ in by_rate}) != len(by_rate):
        raise ValueError("a rate appears twice")
    ok = {r: rate_passes(a, system, bound_ms) for r, a in by_rate}
    second = {r for r, a in by_rate if ok[r] and not passes(a[0], system, bound_ms)}
    limited = [r for r, a in by_rate if rate_limited(a, bound_ms)]
    floor = None
    for r, _ in by_rate:
        if not ok[r]:
            break
        floor = r
    passing = [r for r, _ in by_rate if ok[r]]
    top = max(passing) if passing else None
    above = [r for r, _ in by_rate if top is None or r > top]
    counts = [
        r for r in above if r not in limited or (client_proven is not None and r <= client_proven)
    ]
    ceiling = min(counts) if counts else None
    acked = None
    if floor is not None:
        acked = min(acked_per_s(a) for a in dict(by_rate)[floor] if passes(a, system, bound_ms))
    return {
        "bound_ms": bound_ms,
        "floor": floor,
        "floor_acked_per_s": acked,
        "top_pass": top,
        "ceiling": ceiling,
        "ceiling_raw": min(above) if above else None,
        "unbounded": None if ceiling is not None else ("client" if above else "top"),
        "skipped": [r for r in above if ceiling is None or r < ceiling],
        "limited": limited,
        "highest_visited": by_rate[-1][0],
        "retried": len(second),
        "floor_retried": floor in second,
        "top_retried": top in second,
    }


def ratio(ours: dict, etcd: dict, tool_per_s: float) -> dict:
    """One pair's conservative ratio at a bound, from our bracket and etcd's.

    Ours is credited the rate it acknowledged at its floor. etcd is credited the larger of
    its ceiling (the offered rate of a rate it failed) and its own benchmark tool's requests
    per second in the same half of the job. That tool figure carries no p99 bound and a
    clock that starts after its rate limiter's wait, so it can only be too high. An etcd
    with no ceiling (it passed the highest rate it was offered, or every rate it failed was
    client-limited) is not bounded here: there is no ratio (None), and `unbounded` says
    which. Ours with no floor passed nothing: the ratio is 0."""
    if ours["bound_ms"] != etcd["bound_ms"]:
        raise ValueError("brackets at different bounds")
    if not (isinstance(tool_per_s, (int, float)) and tool_per_s > 0):
        raise ValueError("etcd's own tool figure is missing")
    num = float(ours["floor_acked_per_s"]) if ours["floor"] is not None else 0.0
    out = {"bound_ms": ours["bound_ms"], "ours_per_s": num, "tool_per_s": float(tool_per_s)}
    out["unbounded"] = etcd["unbounded"]
    if etcd["ceiling"] is None:
        return out | {"ratio": None, "etcd_per_s": None, "etcd_from": None}
    den = max(float(etcd["ceiling"]), float(tool_per_s))
    return out | {
        "ratio": num / den,
        "etcd_per_s": den,
        "etcd_from": "own tool" if float(tool_per_s) > float(etcd["ceiling"]) else "ceiling",
    }


# ---------------------------------------------------------------- the per-rung checks
# After each rung, once the members agree on what is committed. On our side a failed check
# fails the attempt (why_fails) and, where the attempt met the timing rule at any bound, is a
# finding the scorer prints as "not held": a defect under this load, never a void. On etcd's
# side such an attempt voids the job.


def check_ours(
    client: dict, messages: list[int], rejected: int, logs_equal: bool | None
) -> str | None:
    """None when our rung's state is consistent with what the client saw, else why not.
    messages: each replica's applied message count; rejected: Rejected events in the
    leader's event log; logs_equal: the three replicas' input and event logs are
    byte-identical (None: not compared, a replica restored an image)."""
    sent, acked = _sent(client), _acked(client)
    if len(set(messages)) != 1:
        return "replicas applied different counts"
    if not acked <= messages[0] <= sent:
        return "applied count outside [acknowledged, sent]"
    if rejected != 0:
        return "rejected orders"
    if logs_equal is not True:
        return "logs not compared" if logs_equal is None else "replica logs differ"
    return None


def check_etcd(client: dict, keys: list[int], hashes: list[int]) -> str | None:
    """The same for etcd: each member's key count, and each member's KV hash."""
    sent, acked = _sent(client), _acked(client)
    if len(set(keys)) != 1:
        return "members hold different key counts"
    if not acked <= keys[0] <= sent:
        return "key count outside [acknowledged, sent]"
    if len(set(hashes)) != 1:
        return "member hashes differ"
    return None


def _sent(client: dict) -> int:
    """Requests the client handed to the server over warm-up and window: the most the
    server can have applied (a call that ended in an error may still have been applied)."""
    rate, warm_s, window_s = int(client["rate"]), int(client["warm_s"]), int(client["window_s"])
    return rate * (warm_s + window_s) - int(client["shed"]) - int(client["warm_shed"])


def _acked(client: dict) -> int:
    """Requests acknowledged over warm-up and window: the least the server must hold."""
    return int(client["acked"]) + int(client["warm_acked"])
