#!/usr/bin/env python3
"""Why this repo's gRPC arm drops orders under load in the replication head-to-head: an
exploratory diagnosis, part of no claim.

    cd tools && uv run python ../scripts/repl_drop_diag.py --build ../build --work DIR --out DIR

Runs the scored series' own rung (repl_h2h.Driver.rung: the same cluster, flags, client and
checks) and looks at each second of it from outside the servers: how the Raft loop's time was
spent (/proc schedstat), whether a store thread sat in a disk wait (/proc stat), idle CPU, and
the loop's slow passes split by step (EXCHANGE_RAFT_SLOW_PASS_MS). Orders applied per second are
the length of input.bin, which each attempt ends by comparing with the servers' own count. None
of it asks the server anything. Info is polled too, in half of
the attempts, and no rule below reads it: it goes through the gRPC server under test.

The limits below were written before the first dispatch. `second_class`, `split`, `rows` and
`verdict` are the whole of the rules.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from collections import Counter
from operator import itemgetter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repl_h2h as H  # noqa: E402
import repl_h2h_rules as R  # noqa: E402

SLOW_PASS_MS = 5  # a pass is logged from here (EXCHANGE_RAFT_SLOW_PASS_MS)
SMOKE_PASS_MS = 0.05  # in the smoke run, so that its light load logs some passes
SAMPLE_S, GAP_S = 0.05, 0.25  # /proc every 50 ms; a second that a longer gap touches has a gap
POLL_S, POLL_TIMEOUT_S = 0.2, 1.0

CLEAN, DROPPED = 0.95, 0.70  # of the offered rate, applied by the leader in that second
MIN_DROPPED_S = 3  # an attempt dropped when it has this many dropped seconds
LONG_PASS_US = 50_000
WAIT_SMALL, WAIT_LARGE = 0.10, 0.30  # the loop's run-queue wait, share of the second
IDLE_NONE, IDLE_SPARE = 0.25, 1.00  # cores idle, of the runner's 4
STEAL = 0.25  # cores the host kept from the runner: from here a wait "came with steal"
ON_CPU, LONG_SHARE, LONG_SMALL = 0.50, 0.50, 0.10
BLOCKED, ASLEEP = 0.30, 0.50
DISK_LARGE, DISK_SMALL = 0.50, 0.10  # samples with a store thread in a disk wait
GAP_SHARE = 0.20  # above this share of dropped seconds with a gap, candidate 3 is not settled
COVER = 0.80  # the logged passes' share of the loop's busy time, for a batch size to be stated
JOB_SHARE, MIN_ATTEMPTS = 0.75, 3

# In this order: the first that is true names the next step, any other true one also stands.
ROWS = ("waits_for_cpu", "own_work", "blocked_in_pass", "syncs", "before_the_loop")
PARTS = (
    *("step", "meta", "snapshot", "rewrite", "append"),
    *("send", "restore", "apply", "image", "extend"),
)

RATES = (  # CPU model, the 60 s rate and the higher 15 s rate; fixed before the dispatch
    ("EPYC 9V45", 38_055, 45_255),
    ("6975P-C", 45_255, 53_817),
    ("", 23_629, 32_000),  # the EPYC 7763, and any model the series did not draw
)
CONTROL_RATE = 16_000


def plan(model: str) -> list[dict]:
    """The attempts in order. Info is polled in every second attempt of each kind."""
    low, high = next((a, b) for name, a, b in RATES if name in model)
    g, b = R.OURS_GRPC, R.OURS_BINARY
    kinds = [
        *[(g, low, 60), (g, high, 15), (g, high, 15), (g, low, 60)] * 3,
        *[(g, CONTROL_RATE, 60), (b, low, 60)] * 2,
    ]
    seen: dict[tuple, int] = {}
    out = []
    for k in kinds:
        seen[k] = seen.get(k, 0) + 1
        out.append({"system": k[0], "rate": k[1], "window_s": k[2], "attempt": seen[k]})
        out[-1]["info"] = seen[k] % 2 == 0
    return out


SMOKE = [
    {"system": s, "rate": R.BLIND_RATE, "window_s": 5, "attempt": 1, "info": on}
    for s, on in ((R.OURS_GRPC, True), (R.OURS_BINARY, False))
]


# ---------------------------------------------------------------- reading from outside


def _read(path: str) -> str:
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def thread_names(pid: int) -> dict[int, str]:
    try:
        tids = [int(t) for t in os.listdir(f"/proc/{pid}/task")]
    except OSError:
        return {}
    return {t: _read(f"/proc/{pid}/task/{t}/comm").strip() for t in tids}


def store_threads(names: dict[int, str], pid: int, server: str) -> list[int]:
    """The threads that carry the process's own name, less the main one: the store's syncer and
    extender are among them (neither names itself), gRPC's and the named ones are not."""
    return sorted(t for t, n in names.items() if n == server[:15] and t != pid)


def cpu_ticks(pid: int) -> int:
    f = _read(f"/proc/{pid}/stat").rsplit(")", 1)[-1].split()
    return int(f[11]) + int(f[12]) if len(f) > 12 else 0


def machine_ticks(stat: str) -> dict:
    """The runner's idle (with iowait) and steal ticks since boot, all CPUs together."""
    f = stat.split("\n", 1)[0].split()
    return {"idle": int(f[4]) + int(f[5]), "steal": int(f[8])}


class Sampler(threading.Thread):
    """Every SAMPLE_S, for each replica: input.bin's length, its loop's (on-CPU ns, run-queue
    wait ns), whether a store thread is in state D, its CPU ticks; and the runner's idle ticks.
    Started before the client connects, so the thread lists hold no per-connection thread."""

    def __init__(self, pids: list[int], inputs: list[Path], server: str = "exchange_server"):
        super().__init__(daemon=True)
        self.pids, self.inputs = pids, inputs
        self.loops: list[int] = []
        self.stores: list[list[int]] = []
        for pid in pids:
            names = thread_names(pid)
            loop = [t for t, n in names.items() if n == "raft-loop"]
            if len(loop) != 1:
                raise H.Harness("no single raft-loop thread")
            self.loops += loop
            self.stores.append(store_threads(names, pid, server))
            if not self.stores[-1]:
                raise H.Harness("no store thread found")
        self.samples: list[dict] = []
        self.done = threading.Event()
        self.names = [dict(Counter(thread_names(p).values())) for p in pids]
        self.switches = self.store_switches()

    def store_switches(self) -> list[list[int]]:
        """Each store thread's voluntary switches so far: the syncer's move with its syncs."""
        out = []
        for pid, store in zip(self.pids, self.stores, strict=True):
            texts = [_read(f"/proc/{pid}/task/{t}/status") for t in store]
            out.append([int(t.split("\nvoluntary_ctxt_switches:")[-1].split()[0]) for t in texts])
        return out

    def sample(self) -> dict:
        s: dict = {"t": time.monotonic_ns(), "r": []}
        for pid, path, loop, store in zip(
            self.pids, self.inputs, self.loops, self.stores, strict=True
        ):
            sched = _read(f"/proc/{pid}/task/{loop}/schedstat").split()
            states = [_read(f"/proc/{pid}/task/{t}/stat").rsplit(")", 1)[-1][1:2] for t in store]
            s["r"].append(
                {
                    "bytes": path.stat().st_size if path.exists() else 0,
                    "run": int(sched[0]) if len(sched) > 1 else 0,
                    "wait": int(sched[1]) if len(sched) > 1 else 0,
                    "disk": "D" in states,
                    "cpu": cpu_ticks(pid),
                }
            )
        return s | machine_ticks(_read("/proc/stat"))

    def run(self) -> None:
        while not self.done.is_set():
            self.samples.append(self.sample())
            self.done.wait(SAMPLE_S)

    def stop(self) -> list[dict]:
        self.done.set()
        self.join(timeout=5)
        return self.samples


class InfoPoller(threading.Thread):
    """One replica's Info every POLL_S: each poll's own latency and every one that got no answer
    in POLL_TIMEOUT_S. Context only; no rule reads it."""

    def __init__(self, cluster: H.OursCluster, i: int):
        super().__init__(daemon=True)
        self.cluster, self.i = cluster, i
        self.polls: list[dict] = []
        self.done = threading.Event()

    def run(self) -> None:
        while not self.done.is_set():
            t = time.monotonic_ns()
            x = self.cluster.info(self.i, timeout=POLL_TIMEOUT_S)
            p: dict = {"t": t, "us": (time.monotonic_ns() - t) // 1000, "ok": x is not None}
            if x is not None:
                p |= {"role": x.role, "term": x.term, "leader_changes": x.leader_changes}
                p |= {"pre_vote_rounds": x.pre_vote_rounds, "applied": x.messages}
            self.polls.append(p)
            self.done.wait(max(0.0, POLL_S - (time.monotonic_ns() - t) / 1e9))

    def stop(self) -> list[dict]:
        self.done.set()
        self.join(timeout=5)
        return self.polls


def slow_passes(text: str) -> list[dict]:
    """The raft-slow-pass lines of one replica's stderr (src/raft/slow_pass.h)."""
    out = []
    for line in text.splitlines():
        if line.startswith("raft-slow-pass "):
            kv = dict(tok.split("=", 1) for tok in line.split()[1:])
            out.append({k: v if k == "role" else int(v) for k, v in kv.items()})
    return out


def whole_attempt(x) -> dict:
    """Info's totals once the load has stopped, when a slow answer costs nothing."""
    st = {s.name: {"n": s.count, "sum_us": s.sum_ns // 1000} for s in x.raft_stages}
    keys = ("append_gap_max_us", "append_delay_max_us", "pre_vote_rounds", "dropped_ticks")
    return {
        "stages": {k: st[k] for k in ("pass", "apply", "append", "fdatasyncs") if k in st},
        "fdatasync_hist": [list(s.hist) for s in x.raft_stages if s.name == "fdatasyncs"][:1],
        "appends_built": x.appends_built,
        "entries_built": x.entries_built,
        **{k: getattr(x, k) for k in keys},
    }


# ---------------------------------------------------------------- the rules


def second_class(applied_per_s: float, rate: int) -> str:
    share = applied_per_s / rate
    return "C" if share >= CLEAN else "D" if share < DROPPED else "m"


def split(run: float, wait: float, passes: float, passes_cpu: float) -> dict:
    """The loop's second in four parts that add up to 1. Blocked: inside a logged pass, neither
    on a CPU nor waiting for one. Asleep: the rest, which also holds what passes under
    SLOW_PASS_MS spent blocked."""
    blocked = min(max(0.0, passes - passes_cpu - wait), max(0.0, 1 - run - wait))
    return {
        "run": run,
        "wait": wait,
        "blocked": blocked,
        "asleep": max(0.0, 1 - run - wait - blocked),
    }


def rows(leader: dict, followers: list[dict]) -> list[str]:
    """Which rows of the table are true, in ROWS' order, for one attempt's dropped seconds
    (each argument: mean shares over them)."""
    hit = []
    if leader["wait"] >= WAIT_LARGE and leader["idle_cores"] < IDLE_NONE:
        hit.append("waits_for_cpu")
    if leader["run"] >= ON_CPU and leader["long"] >= LONG_SHARE:
        hit.append("own_work")
    if leader["blocked"] >= BLOCKED:
        hit.append("blocked_in_pass")
    disk = leader["disk"]  # None: not settled, the samples have too many gaps
    if leader["asleep"] >= ASLEEP and disk is not None and disk >= DISK_LARGE:
        hit.append("syncs")
    if not hit and followers and leader["asleep"] >= ASLEEP:
        # A commit needs one follower, so the leader waits only if both are held up.
        both = [r for r in rows(followers[0], []) if r in rows(followers[1], [])]
        hit += [f"followers_{r}" for r in both if r != "before_the_loop"]
    if (
        not hit
        and leader["asleep"] >= ASLEEP
        and disk is not None
        and disk < DISK_SMALL
        and leader["long"] < LONG_SMALL
    ):
        hit.append("before_the_loop")
    return hit


def ruled_out(leader: dict) -> list[str]:
    out = []
    if leader["wait"] < WAIT_SMALL or leader["idle_cores"] >= IDLE_SPARE:
        out.append("waits_for_cpu")
    if leader["long"] < LONG_SMALL:
        out.append("own_work")
    if leader["disk"] is not None and leader["disk"] < DISK_SMALL:
        out.append("syncs")
    return out


def wait_with(leader: dict, reported: bool) -> str:
    """Whose work a large run-queue wait came with. A host that has never shown this runner any
    steal may not report it, and then nothing is said."""
    if leader["steal_cores"] >= STEAL:
        return "steal"
    return "own_threads" if reported else "steal_not_reported"


def verdict(attempts: list[dict]) -> dict:
    """The job's reading. `attempts`: the gRPC ones at the two test rates, analysed. One whose
    input.bin did not end at the servers' own count is left out."""
    left_out = sum(not a["applied_ok"] for a in attempts)
    attempts = [a for a in attempts if a["applied_ok"]]
    dropped = [a for a in attempts if a["dropped_s"] >= MIN_DROPPED_S]
    n = len(dropped)
    out: dict = {"attempts": len(attempts), "dropped_attempts": n, "left_out": left_out}
    for on in (False, True):
        mine = [a for a in attempts if a["info"] is on]
        out[f"dropped_info_{'on' if on else 'off'}"] = [
            sum(a["dropped_s"] >= MIN_DROPPED_S for a in mine),
            len(mine),
        ]
    if n < MIN_ATTEMPTS:
        return out | {"row": "too_few_dropped", "also": [], "out": []}
    names = [*ROWS, *(f"followers_{r}" for r in ROWS)]
    stands = [r for r in names if sum(r in a["rows"] for a in dropped) >= JOB_SHARE * n]
    gone = [r for r in ROWS if all(r in a["out"] for a in dropped)]
    gaps = sum(a["gap_s"]["dropped"] for a in dropped) / sum(a["dropped_s"] for a in dropped)
    out |= {"dropped_s_with_gap": gaps, "not_settled": []}
    if gaps > GAP_SHARE:  # every row that reads the disk wait goes, for and against
        out["not_settled"] = ["syncs"]
        needs = ("syncs", "followers_syncs", "before_the_loop")
        stands = [r for r in stands if r not in needs]
        gone = [r for r in gone if r != "syncs"]
    if "waits_for_cpu" in stands:
        out["wait_with"] = dict(
            Counter(a["wait_with"] for a in dropped if "waits_for_cpu" in a["rows"])
        )
    return out | {
        "row": stands[0] if stands else "no_single_row",
        "also": stands[1:],
        "out": gone,
        "by_row": {r: k for r in names if (k := sum(r in a["rows"] for a in dropped))},
    }


# ---------------------------------------------------------------- one attempt, by the second


def at(samples: list[dict], t: int, get) -> float:
    """A counter's value at t, on the line between the samples on either side."""
    for a, b in zip(samples, samples[1:], strict=False):
        if a["t"] <= t <= b["t"]:
            return get(a) + (get(b) - get(a)) * (t - a["t"]) / max(1, b["t"] - a["t"])
    raise ValueError("time outside the samples")


def overlap(p: dict, t0: int, t1: int) -> float:
    """The share of a pass that lies in [t0, t1)."""
    a, b = p["t_ns"], p["t_ns"] + 1000 * p["pass_us"]
    return max(0, min(b, t1) - max(a, t0)) / max(1, b - a)


def election_at(passes: list[list[dict]], terms: tuple[int, int] | None) -> int | None:
    """When the term first stood above the first one, by the logged passes (ns), for an attempt
    whose `terms` (before, after) differ. None: no election. 0: one that no pass dates, so no
    second of the attempt is known to come before it."""
    if terms is None or terms[0] == terms[1]:
        return None
    return min((p["t_ns"] for ps in passes for p in ps if p["term"] > terms[0]), default=0)


def seconds(samples: list[dict], passes: list[list[dict]], leader: int, spec: dict) -> list[dict]:
    """Each whole second of the load after the first, for every replica. The load begins at the
    sample before the leader's input.bin first grows. All but the disk wait are running totals,
    so they are read across a gap in the samples."""
    size = [s["r"][leader]["bytes"] for s in samples]
    first = next((i for i, b in enumerate(size) if b > size[0]), None)
    if first is None:
        return []
    start = samples[max(0, first - 1)]["t"]
    hz = os.sysconf("SC_CLK_TCK")
    out = []
    for k in range(1, R.WARM_S + spec["window_s"] - 1):
        t0, t1 = start + k * 10**9, start + (k + 1) * 10**9
        if t1 > samples[-1]["t"]:
            break
        gap = max(
            b["t"] - a["t"]
            for a, b in zip(samples, samples[1:], strict=False)
            if b["t"] > t0 and a["t"] < t1
        )
        inside = [s for s in samples if t0 <= s["t"] < t1]
        sec: dict = {"k": k, "t": t0, "gap": gap > GAP_S * 1e9 or not inside, "r": []}
        idle, steal = (
            (at(samples, t1, itemgetter(q)) - at(samples, t0, itemgetter(q))) / hz
            for q in ("idle", "steal")
        )

        def moved(i: int, key: str, t0=t0, t1=t1) -> float:
            def get(x: dict) -> float:
                return x["r"][i][key]

            return at(samples, t1, get) - at(samples, t0, get)

        for i in range(len(passes)):
            mine = [(p, w) for p in passes[i] if (w := overlap(p, t0, t1)) > 0]
            sec["r"].append(
                {
                    "applied": moved(i, "bytes") / 48,
                    "idle_cores": idle,
                    "steal_cores": steal,
                    "server_cores": moved(i, "cpu") / hz,
                    "long": sum(w * p["pass_us"] for p, w in mine if p["pass_us"] >= LONG_PASS_US)
                    / 1e6,
                    "disk": sum(s["r"][i]["disk"] for s in inside) / max(1, len(inside)),
                    "passes": sum(w for _, w in mine),
                    "pass_s": sum(w * p["pass_us"] for p, w in mine) / 1e6,
                    "part_us": {q: sum(w * p[f"{q}_us"] for p, w in mine) for q in PARTS},
                    **split(
                        moved(i, "run") / 1e9,
                        moved(i, "wait") / 1e9,
                        sum(w * p["pass_us"] for p, w in mine) / 1e6,
                        sum(w * p["cpu_us"] for p, w in mine) / 1e6,
                    ),
                }
            )
        sec["class"] = second_class(sec["r"][leader]["applied"], spec["rate"])
        out.append(sec)
    return out


MEANS = (
    *("applied", "idle_cores", "steal_cores", "server_cores", "long"),
    *("run", "wait", "blocked", "asleep"),
)


def mean(secs: list[dict], i: int) -> dict:
    """One replica's means over some seconds, with its time per applied entry in each step and,
    where the logged passes cover enough of its busy time, the entries per pass."""
    rs = [s["r"][i] for s in secs]
    n = len(rs)
    out: dict = {k: sum(r[k] for r in rs) / n for k in MEANS}
    seen = [s["r"][i]["disk"] for s in secs if not s["gap"]]
    out["disk"] = sum(seen) / len(seen) if (n - len(seen)) / n <= GAP_SHARE else None
    entries = sum(r["applied"] for r in rs)
    busy = sum(r["run"] + r["wait"] + r["blocked"] for r in rs)
    passes = sum(r["passes"] for r in rs)
    cover = sum(r["pass_s"] for r in rs) / busy if busy else 0.0
    out["logged_cover"] = cover
    if entries:
        out["loop_cpu_us_per_entry"] = 1e6 * sum(r["run"] for r in rs) / entries
        out["part_us_per_entry"] = {q: sum(r["part_us"][q] for r in rs) / entries for q in PARTS}
    out["entries_per_pass"] = entries / passes if passes and cover >= COVER else None
    return out


def analyse(
    samples: list[dict],
    passes: list[list[dict]],
    leader: int,
    terms: tuple[int, int] | None,
    spec: dict,
) -> dict:
    secs = seconds(samples, passes, leader, spec)
    moved = election_at(passes, terms)
    for s in secs:
        if moved is not None and s["t"] + 10**9 > moved:
            s["class"] = "E"  # from the election on, the client still calls the old leader
    followers = [i for i in range(len(passes)) if i != leader]
    word = "".join(s["class"] for s in secs)
    out: dict = {"seconds": word, "dropped_s": word.count("D"), "election_at_s": None}
    out["gap_s"] = {
        name: sum(s["gap"] for s in secs if s["class"] == c)
        for name, c in (("clean", "C"), ("between", "m"), ("dropped", "D"))
    }
    if moved and secs:
        out["election_at_s"] = (moved - secs[0]["t"]) / 1e9 + 1
    for name, c in (("clean", "C"), ("dropped", "D")):
        mine = [s for s in secs if s["class"] == c]
        if mine:
            out[name] = {
                "leader": mean(mine, leader),
                "followers": [mean(mine, i) for i in followers],
            }
    # Described, read by no rule: the second before the first dropped one.
    k = word.find("D")
    if k > 0 and secs[k - 1]["class"] in "Cm":
        out["before_first_drop"] = {"k": secs[k - 1]["k"], "leader": mean([secs[k - 1]], leader)}
    out["rows"], out["out"], out["wait_with"] = [], [], None
    if out["dropped_s"] >= MIN_DROPPED_S:
        d = out["dropped"]
        out["rows"], out["out"] = rows(d["leader"], d["followers"]), ruled_out(d["leader"])
        out["wait_with"] = wait_with(d["leader"], samples[-1]["steal"] > 0)
    return out


def file_behind(samples: list[dict], polls: list[dict], i: int) -> dict:
    """How far input.bin stood behind Info's own count while the load ran, at most: orders
    applied while a poll was under way count too, so only polls answered in 20 ms are read."""
    lag = sorted(
        max(0.0, p["applied"] - at(samples, p["t"], lambda s: s["r"][i]["bytes"]) / 48)
        for p in polls
        if p["ok"] and p["us"] < 20_000 and samples[0]["t"] <= p["t"] <= samples[-1]["t"]
    )
    return {"n": len(lag), "median": lag[len(lag) // 2], "max": lag[-1]} if lag else {"n": 0}


def intervals(samples: list[dict]) -> dict:
    d = sorted((b["t"] - a["t"]) / 1e6 for a, b in zip(samples, samples[1:], strict=False))
    over = sum(x > GAP_S * 1000 for x in d)
    return {"n": len(samples), "median_ms": d[len(d) // 2], "max_ms": d[-1], "gaps": over}


def rounded(x):
    if isinstance(x, float):
        return round(x, 4)
    if isinstance(x, dict):
        return {k: rounded(v) for k, v in x.items()}
    return [rounded(v) for v in x] if isinstance(x, list) else x


# ---------------------------------------------------------------- the driver


class Diag(H.Driver):
    """The scored driver with a look at the cluster while the client runs."""

    spec: dict
    seen: H.OursCluster

    def cluster(self, system: str, root: Path, **kw):
        self.seen = super().cluster(system, root, **kw)
        return self.seen

    def client(self, system: str, target: str, mode: list[str], timeout: float) -> dict:
        c = self.seen
        ports = [c.target(system, i) for i in range(3)]
        leader = ports.index(target)
        before = c.info(leader, timeout=5.0)
        sampler = Sampler(self.procs.pids(), [d / "input.bin" for d in c.dirs])
        pollers = [InfoPoller(c, i) for i in range(3)] if self.spec["info"] else []
        for t in (sampler, *pollers):
            t.start()
        try:
            out = super().client(system, target, mode, timeout)
        finally:
            samples = sampler.stop()
            polls = [p.stop() for p in pollers]
        after = [c.info(i, timeout=5.0) for i in range(3)]
        switched = [
            [b - a for a, b in zip(x, y, strict=True)]
            for x, y in zip(sampler.switches, sampler.store_switches(), strict=True)
        ]
        applied = self.applied(c, [x.messages if x is not None else None for x in after])
        logs = [(c.root / f"r{i}.err").read_text("utf-8", "replace") for i in range(3)]
        passes = [slow_passes(text) for text in logs]
        known = [x.term for x in after if x is not None]
        terms = (before.term, max(known)) if before is not None and known else None
        self.diag = analyse(samples, passes, leader, terms, self.spec)
        self.diag |= {
            "applied": applied | {"client_acked": out["acked"] + out["warm_acked"]},
            "applied_ok": applied["file"] == applied["info"],
            "samples": intervals(samples),
            "steal_ticks_since_boot": samples[-1]["steal"],
            "thread_names": sampler.names[leader],
            "store_switches": switched,
            "file_behind": [file_behind(samples, ps, i) for i, ps in enumerate(polls)],
            "slow_passes": [len(p) for p in passes],
            "store_threads": [len(s) for s in sampler.stores],
            "whole_attempt": [whole_attempt(x) if x is not None else None for x in after],
            "polls": [
                {
                    "n": len(ps),
                    "missed": sum(not p["ok"] for p in ps),
                    "max_us": max((p["us"] for p in ps), default=0),
                    "median_us": sorted(p["us"] for p in ps)[len(ps) // 2] if ps else 0,
                }
                for ps in polls
            ],
        }
        return out

    def applied(self, c: H.OursCluster, last: list) -> dict:
        """Each replica's input.bin in orders beside its own count, once the count stands still.
        The file holds back at most one 4 KiB stdio buffer (85 orders) while orders come, and is
        flushed every 200 ms (server_main.cpp); so after a still second it should be level."""
        end = time.monotonic() + 30
        while time.monotonic() < end:
            time.sleep(1.0)
            xs = [c.info(i, timeout=5.0) for i in range(3)]
            now = [x.messages if x is not None else None for x in xs]
            if now == last and None not in now:
                break
            last = now
        return {"file": [(d / "input.bin").stat().st_size / 48 for d in c.dirs], "info": last}

    def emit(self, rec: dict) -> dict:
        rec |= {"info": self.spec["info"], "window_s": self.spec["window_s"], "kind": "diag"}
        rec["diag"] = rounded(getattr(self, "diag", None))
        self.diag = None
        c = rec.get("client")
        if c:  # aggregates only, and no response times: this is not another scored series
            rec["client"] = {k: c[k] for k in ("offered", "acked", "errors", "quiet") if k in c}
        rec.pop("state", None)
        return super().emit(rec)

    def write(self) -> None:
        self.full["verdict"] = verdict(
            [
                r["diag"] | {"info": r["info"]}
                for r in self.full["records"]
                if r["system"] == R.OURS_GRPC and r["rate"] != CONTROL_RATE and r.get("diag")
            ]
        )
        super().write()

    def run(self) -> int:
        models = self.full["host"]["cpu_models"]
        self.full["plan"] = SMOKE if self.a.smoke else plan(models[0] if models else "")
        self.full["order"] = []
        ok = True
        for p in self.full["plan"]:
            self.spec = p
            rec = self.rung(p["system"], p["rate"], p["attempt"], p["window_s"])
            ok = ok and "error" not in rec and rec.get("check") is None
        self.full["complete"] = True
        self.write()
        print("VERDICT_JSON " + json.dumps(self.full["verdict"]), flush=True)
        return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", required=True)
    ap.add_argument("--work", required=True, help="scratch on the disk under test, not uploaded")
    ap.add_argument("--out", required=True, help="the folder that is uploaded")
    ap.add_argument("--commit", default="")
    ap.add_argument(
        "--smoke", action="store_true", help="two short attempts at the lowest rate: no reading"
    )
    a = ap.parse_args(argv)
    work, out = Path(a.work).resolve(), Path(a.out).resolve()
    if work == out or out in work.parents:
        raise SystemExit("--work must not be inside --out")
    work.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    slow_ms = SMOKE_PASS_MS if a.smoke else SLOW_PASS_MS
    os.environ["EXCHANGE_RAFT_SLOW_PASS_MS"] = str(slow_ms)
    a.etcd_dir, a.tool, a.dispatch, a.etcd_reported = None, None, 1, ""
    # "scored" is the driver's word for whole records at the named rates; the file says what
    # this is.
    a.stage = "scored"
    d = Diag(a)
    a.stage = "drop-diag"  # the name of the file in --out
    d.full |= {"stage": "drop-diag", "exploratory": True, "pins": {}, "slow_pass_ms": slow_ms}
    return d.run()


if __name__ == "__main__":
    sys.exit(main())
