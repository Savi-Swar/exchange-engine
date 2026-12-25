"""Chaos soak: a replicated shard under steady client load and continuous faults for
hours, with availability measured from the client.

    sudo .venv/bin/chaos-soak --build /opt/xbuild --hours 5.3 --seed 3 \
        --faults kill_leader,kill_follower,pause,partition,disk --out soak.json

One fault at a time, back to back: pick a fault and a replica (seeded), inject it,
hold it, heal it, wait until every replica's commit index has caught up with the
leader's, wait 1 to 5 s, repeat. The faults:

- kill_leader / kill_follower: SIGKILL, restart after `--restart-after` s.
- pause: SIGSTOP for 0.5 to 8 s, then SIGCONT (a process that is alive but not
  running: a long GC pause, a VM steal, a partition that heals with stale state).
- partition: the replica is cut off from every other process for 0.5 to 8 s by
  the kernel (iptables: drop packets to both its ports, gRPC and Raft TCP, and
  every packet its own OS user sends). Linux, root; each replica runs as its own
  user (`--users`). Its Info stays readable on 127.0.0.2 (every peer and client
  uses 127.0.0.1), and the partition is checked: from 0.5 s in to its end, the
  cut-off replica's commit index must not move while the others' does (a leak is
  an incident). `--partition-rules` picks the rules: `full` (the default, above);
  `legacy`, the rules before Raft went over TCP by default (no Raft TCP port rule;
  TCP still cannot carry anything, since every packet the replica sends, ACKs
  and SYN-ACKs included, is dropped); `leaky`, the negative control, which drops
  only packets to the gRPC port, so Raft over TCP goes both ways and the check
  must report a leak.
- disk: the replica's log filesystem is frozen (`fsfreeze`) for 0.5 to 8 s, so its
  writes block where they are. Linux, root; each replica's log dir must be its own
  mount (the workflow makes a loop-device ext4 per replica).

Availability is what the client saw: the run is cut into 1 s windows, and a window
is up if a call that started in it succeeded within 1 s. Also: the share of calls
that succeeded, and every outage (time between successful completions above 1 s).
At the end the logs are checked exactly as in `chaos`: no acknowledged order lost,
none accepted twice, identical logs across replicas, the stitched history replays
to identical events.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import platform
import random
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import grpc

from exchange_sdk import machine
from exchange_sdk.chaos import (
    CANCEL_LAG,
    CLIENT_TIMEOUT_S,
    ELECTION_TIMEOUT_TICKS,
    Group,
    Submitter,
    check_retry_contract,
    describe_anomalies,
    disk_mb,
    election_counters,
    failover_ms,
    load_avg,
    snapshot_stats,
    summary,
    verify,
)
from exchange_sdk.client import ExchangeClient, channel
from exchange_sdk.machine import machine_state
from exchange_sdk.pb import exchange_pb2 as pb
from exchange_sdk.pb import exchange_pb2_grpc as rpc

ALL_FAULTS = ("kill_leader", "kill_follower", "pause", "partition", "disk")
# A partitioned replica's Info is read on this address; peers and clients use 127.0.0.1.
OBSERVER = "127.0.0.2"
# What was already in the cut-off replica's sockets is read within this; the check
# starts after it.
PARTITION_SETTLE_S = 0.5
PARTITION_RULES = {
    "full": "gRPC and Raft TCP ports, and every packet the replica sends",
    "legacy": "gRPC port and every packet the replica sends (before 2026-12-16)",
    "leaky": "gRPC port only (negative control: Raft over TCP goes through)",
}
ROOT_FAULTS = {"partition", "disk"}


def availability(
    starts: list[float],
    ends: list[float],
    oks: list[bool],
    t0: float,
    t1: float,
    window: float = 1.0,
    slo: float = 1.0,
) -> dict:
    """Client-side availability over [t0, t1): a `window`-second window is up if a call
    that started in it succeeded within `slo` seconds. Outages are the gaps between
    consecutive successful completions longer than `slo` (plus the start and end of
    the run)."""
    n = max(1, int((t1 - t0) // window))
    up = [False] * n
    done = []
    for s, e, k in zip(starts, ends, oks, strict=True):
        if not k:
            continue
        done.append(e)
        if t0 <= s < t0 + n * window and e - s <= slo:
            up[int((s - t0) // window)] = True
    done.sort()
    marks = [t0, *[d for d in done if t0 <= d <= t1], t1]
    gaps = [(a, b - a) for a, b in zip(marks, marks[1:], strict=False) if b - a > slo]
    calls = len(oks)
    return {
        "window_s": window,
        "slo_s": slo,
        "windows": n,
        "windows_down": n - sum(up),
        "availability": round(sum(up) / n, 6),
        "calls": calls,
        "calls_ok": sum(oks),
        "call_success_ratio": round(sum(oks) / calls, 6) if calls else None,
        "outages": len(gaps),
        "outage_s_total": round(sum(g for _a, g in gaps), 3),
        "outage_s_longest": round(max((g for _a, g in gaps), default=0.0), 3),
        "outages_longest_10": [
            {"at_s": round(a - t0, 1), "s": round(g, 3)}
            for a, g in sorted(gaps, key=lambda x: -x[1])[:10]
        ],
        "gaps": [(a - t0, g) for a, g in gaps],
    }


def latency_summary(ms: list[float]) -> dict:
    """Nearest-rank summary of latencies in ms, with counts over 10 ms and over 50 ms
    (50 ms is the shortest election timeout at the default 5 ms tick)."""
    v = sorted(ms)
    n = len(v)
    if not v:
        return {"n": 0}
    return {
        "n": n,
        "p50_ms": round(v[n // 2], 3),
        "p99_ms": round(v[min(n - 1, int(0.99 * n))], 3),
        "max_ms": round(v[-1], 3),
        "over_10ms": sum(x > 10 for x in v),
        "over_50ms": sum(x > 50 for x in v),
    }


def fsync_latencies(d: Path, n: int = 200, size: int = 4096) -> list[float]:
    """Milliseconds each of n writes of `size` bytes plus fsync took on a file in d."""
    f = d / ".fsync-probe"
    buf = b"\0" * size
    out = []
    fd = os.open(f, os.O_WRONLY | os.O_CREAT, 0o600)
    try:
        for _ in range(n):
            t = time.perf_counter()
            os.pwrite(fd, buf, 0)
            os.fsync(fd)
            out.append((time.perf_counter() - t) * 1000)
    finally:
        os.close(fd)
        with contextlib.suppress(OSError):
            f.unlink()
    return out


class DiskProbe(threading.Thread):
    """Times one 4 KB write plus fsync on a file in `d` every `interval` s for the whole
    run: what an fsync costs on this machine's disk while the replicas run. `d` should
    be on the disk the replicas' logs end up on but outside any filesystem a disk fault
    freezes. Samples are (seconds since t0, ms)."""

    def __init__(self, d: Path, t0: float, interval: float = 0.1):
        super().__init__(daemon=True)
        self.d, self.t0, self.interval = d, t0, interval
        self.samples: list[tuple[float, float]] = []
        self.halt = threading.Event()

    def run(self) -> None:
        f = self.d / f".fsync-probe-{os.getpid()}"
        buf = b"\0" * 4096
        fd = os.open(f, os.O_WRONLY | os.O_CREAT, 0o600)
        try:
            while not self.halt.is_set():
                t = time.monotonic()
                os.pwrite(fd, buf, 0)
                os.fsync(fd)
                self.samples.append((t - self.t0, (time.monotonic() - t) * 1000))
                self.halt.wait(self.interval)
        finally:
            os.close(fd)
            with contextlib.suppress(OSError):
                f.unlink()

    def result(self) -> dict:
        ms = [m for _t, m in self.samples]
        slow = [(t, m) for t, m in self.samples if m > 50]
        return {
            "dir": str(self.d),
            "interval_s": self.interval,
            **latency_summary(ms),
            "over_50ms_samples": [{"at_s": round(t, 2), "ms": round(m, 1)} for t, m in slow[:2000]],
        }


def counter_delta(
    before: list[dict | None], after: list[dict | None], key: str
) -> list[int | None]:
    """Per replica, how much a since-start counter grew between two Info samples. A
    replica that restarted in between starts again from 0, so its new value is the
    growth; None where either sample is missing. A replica that restarted and then
    counted past its old value cannot be told from one that never restarted, and its
    growth comes out too small by the old value: Info carries nothing that marks a
    restart. The quiet periods this is used for inject none."""
    out: list[int | None] = []
    for b, a in zip(before, after, strict=True):
        if b is None or a is None:
            out.append(None)
        else:
            out.append(a[key] - b[key] if a[key] >= b[key] else a[key])
    return out


LOOP_LATE_TICKS = 6  # a loop 6 ticks behind (30 ms at the default tick) counts as stalled


def quiet_summary(events: list[dict], slow_fsync_at: list[float]) -> dict:
    """What happened between faults (after one fault's replicas caught up, before the
    next was injected), where nothing was injected: how many of those periods had an
    election (the term moved), and how they line up with a replica's loop running
    late and with slow fsyncs on the probe."""
    qs = [e["quiet_before"] for e in events if e.get("quiet_before")]

    def late(q: dict) -> bool:
        return any(x is not None and x >= LOOP_LATE_TICKS for x in q["dropped_ticks"])

    def leader_late(q: dict) -> bool:
        i = q.get("leader")
        x = q["dropped_ticks"][i] if i is not None else None
        return x is not None and x >= LOOP_LATE_TICKS

    def slow(q: dict) -> bool:
        return any(q["from_s"] <= t <= q["to_s"] for t in slow_fsync_at)

    el = [q for q in qs if (q.get("term_delta") or 0) > 0]
    no = [q for q in qs if q.get("term_delta") == 0]
    return {
        "definition": (
            "quiet period = from a fault's replicas having caught up to the next fault's "
            f"injection; loop late = a replica's loop fed {LOOP_LATE_TICKS} or more ticks "
            "late in total over the period; slow fsync = a probe sample over 50 ms inside it"
        ),
        "periods": len(qs),
        "seconds": round(sum(q["to_s"] - q["from_s"] for q in qs), 1),
        "elections": sum(q.get("term_delta") or 0 for q in qs),
        "periods_with_election": len(el),
        "with_election": {
            "loop_late": sum(late(q) for q in el),
            "leader_loop_late": sum(leader_late(q) for q in el),
            "slow_fsync": sum(slow(q) for q in el),
            "neither": sum(not late(q) and not slow(q) for q in el),
        },
        "without_election": {
            "periods": len(no),
            "loop_late": sum(late(q) for q in no),
            "leader_loop_late": sum(leader_late(q) for q in no),
            "slow_fsync": sum(slow(q) for q in no),
        },
        "dropped_ticks_by_replica": [
            sum(q["dropped_ticks"][i] or 0 for q in qs)
            for i in range(len(qs[0]["dropped_ticks"]) if qs else 0)
        ],
    }


def attribute_outages(gaps: list[tuple[float, float]], events: list[dict]) -> list[dict]:
    """Each outage (start in seconds since t0, length) with the fault it began in: the
    fault whose injection-to-caught-up span contains its start, else 'quiet' and the
    last fault before it."""
    spans = [e for e in events if "at_s" in e and "end_s" in e]
    out = []
    for a, g in gaps:
        inside = [e for e in spans if e["at_s"] <= a <= e["end_s"]]
        before = [e for e in spans if e["end_s"] < a]
        e = inside[0] if inside else (before[-1] if before else None)
        out.append(
            {
                "at_s": round(a, 2),
                "s": round(g, 3),
                "during": e["fault"] if inside else "quiet",
                "fault_n": e["n"] if e else None,
                "last_fault": e["fault"] if e else None,
                "target_was_leader": e.get("target_was_leader") if e else None,
                "s_after_fault_start": round(a - e["at_s"], 2) if e else None,
            }
        )
    return out


def plan(faults: list[str], seed: int, n: int, replicas: int) -> list[tuple[str, int, float]]:
    """The first n (fault, replica index or -1 for 'the current leader/a follower',
    hold seconds) choices for a seed, so a run's fault sequence is reproducible."""
    rng = random.Random(seed)
    out = []
    for _ in range(n):
        f = rng.choice(faults)
        who = -1 if f.startswith("kill_") else rng.randrange(replicas)
        out.append((f, who, round(rng.uniform(0.5, 8.0), 2)))
    return out


class Nemesis:
    """Injects and heals faults on a Group. Everything it changes it undoes in heal_all."""

    def __init__(self, g: Group, root: Path, rules: str = "full"):
        self.g, self.root = g, root
        if rules not in PARTITION_RULES:
            raise ValueError(f"partition rules {rules!r}")
        self.rules_kind = rules
        self.observers = [rpc.ExchangeStub(channel(f"{OBSERVER}:{p}")) for p in g.ports]
        self.rules: list[list[str]] = []
        self.frozen: set[int] = set()
        self.stopped: set[int] = set()

    def _ipt(self, op: str, rule: list[str]) -> None:
        subprocess.run(["iptables", "-w", op, *rule], check=True, capture_output=True)

    def partition(self, i: int) -> None:
        # full: both of replica i's ports, gRPC (Raft.Pipe, Step, clients) and Raft
        # TCP, and everything its user sends. legacy: no Raft TCP port rule. leaky:
        # the gRPC port only. Inserted with -I, so the observer's ACCEPTs (last)
        # come first.
        port, tport, user = str(self.g.ports[i]), str(self.g.tcp_ports[i]), self.g.users[i]
        k = self.rules_kind
        rules = [
            ["INPUT", "-p", "tcp", "--dport", port, "-j", "DROP"],
            *([["INPUT", "-p", "tcp", "--dport", tport, "-j", "DROP"]] if k == "full" else []),
            *(
                []
                if k == "leaky"
                else [["OUTPUT", "-m", "owner", "--uid-owner", user, "-j", "DROP"]]
            ),
            ["INPUT", "-d", OBSERVER, "-p", "tcp", "--dport", port, "-j", "ACCEPT"],
            ["OUTPUT", "-s", OBSERVER, "-m", "owner", "--uid-owner", user, "-j", "ACCEPT"],
        ]
        for r in rules:
            self._ipt("-I", r)
            self.rules.append(r)

    def observe(self, i: int):
        """Replica i's Info on the observer address, None if it does not answer."""
        try:
            return self.observers[i].Info(pb.InfoRequest(), timeout=0.5)
        except grpc.RpcError:
            return None

    def heal_partition(self) -> None:
        while self.rules:
            with contextlib.suppress(subprocess.CalledProcessError):
                self._ipt("-D", self.rules.pop())

    def freeze(self, i: int) -> None:
        subprocess.run(["fsfreeze", "-f", str(self.root / f"r{i}")], check=True)
        self.frozen.add(i)

    def thaw(self, i: int) -> None:
        subprocess.run(["fsfreeze", "-u", str(self.root / f"r{i}")], check=False)
        self.frozen.discard(i)

    def pause(self, i: int) -> None:
        p = self.g.procs[i]
        if p is not None:
            os.kill(p.pid, signal.SIGSTOP)
            self.stopped.add(i)

    def resume(self, i: int) -> None:
        p = self.g.procs[i]
        if p is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(p.pid, signal.SIGCONT)
        self.stopped.discard(i)

    def heal_all(self) -> None:
        self.heal_partition()
        for i in list(self.frozen):
            self.thaw(i)
        for i in list(self.stopped):
            self.resume(i)


CONVERGENCE_DEFINITION = (
    "after each fault heals: seconds until every replica's commit index reaches the highest "
    "commit index reported by any replica up to the first poll that every replica answered "
    "(caught up to where the cluster was when the fault healed, not 'live now'; the client "
    "keeps writing meanwhile); after the run, with no load: seconds until all commit indexes "
    "are equal"
)


def isolation(cut_before, cut_after, rest_before: list, rest_after: list) -> dict:
    """What a partition let through, from Info read at its start (after
    PARTITION_SETTLE_S) and at its end: the cut-off replica's (on the observer
    address) and the others'. A leak: its commit index moved, which takes a message
    from a peer. Only a check if it was observed both times and the others'
    commit index moved (else nothing was there to leak)."""
    observed = cut_before is not None and cut_after is not None
    before = [x.commit_index for x in rest_before if x is not None]
    after = [x.commit_index for x in rest_after if x is not None]
    others = bool(before and after and max(after) > max(before))
    d = cut_after.commit_index - cut_before.commit_index if observed else None
    t = cut_after.term - cut_before.term if observed else None
    return {
        "observed": observed,
        "others_advanced": others,
        "commit_delta": d,
        "term_delta": t,
        "leaked": bool(observed and d),
    }


def isolation_summary(events: list[dict], rules: str = "full") -> dict:
    xs = [e["isolation"] for e in events if "isolation" in e]
    return {
        "rules": rules,
        "dropped": PARTITION_RULES[rules],
        "partitions": len(xs),
        "observed": sum(x["observed"] for x in xs),
        "checked": sum(x["observed"] and x["others_advanced"] for x in xs),
        "leaked": sum(x["leaked"] for x in xs),
        "term_moved": sum(bool(x["term_delta"]) for x in xs),
    }


def converge(g: Group, timeout: float, equal: bool = False) -> float | None:
    """Seconds until every replica has caught up (None: not in time).

    Under load (the soak keeps writing during and after each fault) a follower learns
    each commit index one append later, so all replicas report the same index at one
    instant only by luck: run 47389302140 counted 38-69% of faults as "no convergence"
    on some runners while every log matched and nothing acknowledged was lost. So the
    target is fixed once: the highest commit index any replica reported up to and
    including the first poll that every replica answered (a restarted or resumed leader
    may answer late, and it is the one that knows the real index), and every replica
    must reach it. With `equal` (the end of the run, no load), the indexes must be the
    same.
    """
    t0 = time.monotonic()
    target = -1
    fixed = False
    while time.monotonic() - t0 < timeout:
        infos = [g.info(i) for i in range(g.n)]
        seen = [x.commit_index for x in infos if x is not None]
        if not fixed and seen:
            target = max(target, *seen)
        if len(seen) == g.n:
            fixed = True
            if equal and len(set(seen)) == 1:
                return round(time.monotonic() - t0, 3)
            if not equal and min(seen) >= target:
                return round(time.monotonic() - t0, 3)
        time.sleep(0.05)
    return None


def available_faults(wanted: list[str], users: list[str] | None, root: Path, n: int) -> dict:
    """Which of the wanted faults this host can inject, and why not for the rest."""
    why: dict[str, str] = {}
    is_root = hasattr(os, "geteuid") and os.geteuid() == 0
    for f in wanted:
        if f not in ROOT_FAULTS:
            continue
        if platform.system() != "Linux" or not is_root:
            why[f] = "needs Linux and root"
        elif f == "partition" and (not users or not shutil.which("iptables")):
            why[f] = "needs --users and iptables"
        elif f == "disk" and not shutil.which("fsfreeze"):
            why[f] = "needs fsfreeze"
        elif f == "disk" and not all(os.path.ismount(root / f"r{i}") for i in range(n)):
            why[f] = "each replica log dir must be its own mount"
    return {"used": [f for f in wanted if f not in why], "skipped": why}


def run(a: argparse.Namespace) -> dict:
    check_retry_contract(CLIENT_TIMEOUT_S)
    build = Path(a.build).resolve()
    server = build / "src" / "server" / "exchange_server"
    if not server.is_file():
        raise SystemExit(f"missing {server}")
    root = Path(a.logs) if a.logs else Path(tempfile.mkdtemp(prefix="chaos-soak-"))
    users = a.users.split(",") if a.users else None
    wanted = [f for f in a.faults.split(",") if f]
    for f in wanted:
        if f not in ALL_FAULTS:
            raise SystemExit(f"unknown fault {f}; choose from {ALL_FAULTS}")
    avail = available_faults(wanted, users, root, a.replicas)
    if a.require_all and avail["skipped"]:
        raise SystemExit(f"faults not available here: {avail['skipped']}")
    faults = avail["used"]
    if not faults:
        raise SystemExit("no fault can run here")

    fsync = "async" if a.fsync_async else a.fsync
    g = Group(
        server,
        a.replicas,
        a.symbols,
        root,
        a.tick_ms,
        fsync,
        a.snapshot_every,
        users,
        raft_transport=a.raft_transport,
        raft_files=a.raft_files,
    )
    nem = Nemesis(g, root, a.partition_rules)
    # What an fsync costs in each replica's log directory before anything runs.
    fsync_before = []
    for i in range(a.replicas):
        (root / f"r{i}").mkdir(parents=True, exist_ok=True)
        fsync_before.append(latency_summary(fsync_latencies(root / f"r{i}")))
    g.start_all()
    if g.leader(timeout=10) is None:
        g.stop_all()
        raise SystemExit("no leader elected")
    client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=CLIENT_TIMEOUT_S)
    sub = Submitter(client, a.symbols, rate=a.rate)
    machine_before, load_before = machine_state(), load_avg()
    t0 = time.monotonic()
    probe = DiskProbe(Path(a.probe_dir), t0) if a.probe_dir else None
    if probe:
        probe.start()
    sub.start()
    time.sleep(2.0)
    deadline = t0 + a.hours * 3600

    def sample() -> tuple[float, list[dict | None], int | None]:
        infos = [g.info(i) for i in range(a.replicas)]
        terms = [x.term for x in infos if x is not None]
        return (
            time.monotonic() - t0,
            [election_counters(x) for x in infos],
            max(terms) if terms else None,
        )

    after_prev: tuple[float, list[dict | None], int | None] | None = None
    leader_prev: int | None = None
    rng = random.Random(a.seed)
    events: list[dict] = []
    incidents: list[str] = []
    sched = plan(faults, a.seed, 1_000_000, a.replicas)
    k = 0
    try:
        while time.monotonic() < deadline:
            fault, who, hold = sched[k]
            k += 1
            leader = g.leader(timeout=15)
            if leader is None:
                incidents.append(f"fault {k}: no leader for 15 s before injecting")
                events.append({"n": k, "fault": "none", "error": "no leader"})
                time.sleep(1.0)
                continue
            term_before = g.info(leader).term if g.info(leader) else None
            quiet = None
            if after_prev is not None:
                now_s, counters, term_now = sample()
                was_s, was, term_was = after_prev
                quiet = {
                    "from_s": round(was_s, 2),
                    "to_s": round(now_s, 2),
                    "leader": leader_prev,
                    "term_delta": term_now - term_was
                    if term_now is not None and term_was is not None
                    else None,
                    "dropped_ticks": counter_delta(was, counters, "dropped_ticks"),
                    "pre_vote_rounds": counter_delta(was, counters, "pre_vote_rounds"),
                }
            if fault == "kill_follower":
                target = rng.choice([i for i in range(a.replicas) if i != leader])
            elif fault == "kill_leader":
                target = leader
            else:
                target = who
            ev = {
                "n": k,
                "fault": fault,
                "target": target,
                "target_was_leader": target == leader,
                "at_s": round(time.monotonic() - t0, 2),
                "term_before": term_before,
                "quiet_before": quiet,
            }
            n_before = len(sub.ends)
            t_f = time.monotonic()
            if fault.startswith("kill_"):
                g.kill(target)
                time.sleep(a.restart_after)
                ev["hold_s"] = a.restart_after
                g.start(target)
            else:
                ev["hold_s"] = hold
                if fault == "pause":
                    nem.pause(target)
                elif fault == "partition":
                    nem.partition(target)
                else:
                    nem.freeze(target)
                if fault == "partition":
                    settle = min(PARTITION_SETTLE_S, hold)
                    time.sleep(settle)
                    rest = [j for j in range(a.replicas) if j != target]
                    cut0, rest0 = nem.observe(target), [g.info(j) for j in rest]
                    time.sleep(max(0.0, hold - settle - 0.1))
                    cut1, rest1 = nem.observe(target), [g.info(j) for j in rest]
                    ev["isolation"] = isolation(cut0, cut1, rest0, rest1)
                else:
                    time.sleep(hold)
                nem.heal_all()
            n = len(sub.ends)
            if target == leader:
                # first success of a call that started after the fault (None: none during the hold)
                ev["first_success_ms"] = failover_ms(
                    sub.starts[n_before:n], sub.ends[n_before:n], sub.oks[n_before:n], t_f
                )
            ev["catchup_s"] = converge(g, a.converge_timeout)
            if ev["catchup_s"] is None:
                incidents.append(f"fault {k} ({fault} on r{target}): no convergence in time")
            nl = g.leader(timeout=5)
            ev["leader_after"] = nl
            ev["term_after"] = g.info(nl).term if nl is not None and g.info(nl) else None
            after_prev, leader_prev = sample(), nl
            ev["end_s"] = round(after_prev[0], 2)
            events.append(ev)
            for i, p in enumerate(g.procs):
                if p is not None and p.poll() is not None:
                    incidents.append(f"fault {k}: replica {i} exited {p.returncode}")
                    g.procs[i] = None
                    g.start(i)
            time.sleep(rng.uniform(1.0, 5.0))
    finally:
        nem.heal_all()
    t_end = time.monotonic()
    if probe:
        probe.halt.set()
        probe.join(timeout=30)
    time.sleep(1.0)
    sub.stop.set()
    sub.join(timeout=15)
    conv = converge(g, 60, equal=True)
    snapshots = [snapshot_stats(g.info(i)) for i in range(a.replicas)]
    rss_end = g.rss_mb()
    time.sleep(0.3)
    g.stop_all()
    machine_after, load_after = machine_state(), load_avg()
    check = verify(root, a.replicas, sub.acked, build / "src" / "replay" / "replay", a.symbols)
    for an in check["anomalies"]:
        an["client_attempts"] = [
            [kind, round(s0 - t0, 3), round(s1 - t0, 3), r, out]
            for kind, s0, s1, r, out in sub.attempts.get(an["order_id"], [])
        ]
    timeline = [
        (e["at_s"], f"fault {e['n']}: {e['fault']} on r{e['target']} (held {e.get('hold_s')} s)")
        for e in events
        if "at_s" in e
    ]
    for line in describe_anomalies(check, sub.attempts, timeline, t0):
        print(line, flush=True)
    avail_client = availability(sub.starts, sub.ends, sub.oks, t0, t_end)
    avail_client["outages_attributed"] = attribute_outages(avail_client.pop("gaps"), events)
    probe_res = probe.result() if probe else None
    # every slow sample, not only the 2,000 the result lists
    quiet_res = quiet_summary(events, [t for t, m in probe.samples if m > 50] if probe else [])
    fsync_after = [latency_summary(fsync_latencies(root / f"r{i}")) for i in range(a.replicas)]
    if check["lost_acknowledged"] or check["duplicate_accepts"]:
        incidents.append("acknowledged order lost or accepted twice")
    if not check["events_identical_across_replicas"] or check["logs_replay_identically"] is False:
        incidents.append("replica logs differ or do not replay")
    if check["history_gaps"]["inputs"] or check["history_gaps"]["events"]:
        incidents.append("history gap")
    if conv is None:
        incidents.append("replicas did not converge after the run")
    iso = isolation_summary(events, a.partition_rules)
    if iso["leaked"]:
        incidents.append(f"partition leaked: {iso['leaked']} of {iso['partitions']}")
    if iso["observed"] < iso["partitions"]:
        incidents.append(
            f"partition not observed: {iso['partitions'] - iso['observed']} of {iso['partitions']}"
        )
    by_fault: dict[str, dict] = {}
    for f in faults:
        es = [e for e in events if e.get("fault") == f]
        fs = [e["first_success_ms"] for e in es if e.get("first_success_ms") is not None]
        by_fault[f] = {
            "count": len(es),
            "on_leader": sum(1 for e in es if e.get("target_was_leader")),
            "catchup_s": summary([e.get("catchup_s") for e in es]),
            "first_success_ms_when_on_leader": summary(fs) if fs else {"n": 0},
        }
    return {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "cpu_model": machine.cpu_model(),  # runners differ; readme-check compares by it
        "cpus": os.cpu_count(),
        "commit": os.environ.get("EXCHANGE_COMMIT") or os.environ.get("GITHUB_SHA", "")[:7] or None,
        "runner": {k: os.environ.get(k) for k in ("RUNNER_NAME", "ImageOS", "ImageVersion")}
        if os.environ.get("GITHUB_ACTIONS")
        else None,
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": load_after,
        "stop_sigkill": g.stop_sigkill,
        "machine_before": machine_before,
        "machine_after": machine_after,
        "config": {
            "hours": a.hours,
            "seed": a.seed,
            "segment": a.segment,
            "replicas": a.replicas,
            "symbols": a.symbols,
            "tick_ms": a.tick_ms,
            "election_timeout_ms": [a.tick_ms * t for t in ELECTION_TIMEOUT_TICKS],
            "fsync": fsync,
            "raft_transport": a.raft_transport,
            "raft_files": a.raft_files,
            "partition_rules": a.partition_rules,
            "rate": a.rate,
            "restart_after": a.restart_after,
            "snapshot_every": a.snapshot_every,
            "faults_wanted": wanted,
            "flow": (
                f"limit orders of qty 1 at 96..104 on both sides of {a.symbols} symbols; "
                f"each acknowledged order cancelled {CANCEL_LAG} acknowledgements later"
            ),
        },
        "faults": avail,
        "wall_s": round(t_end - t0, 1),
        "fault_count": len(events),
        "by_fault": by_fault,
        "client": {
            "acknowledged": len(sub.acked),
            "cancels": sub.cancels,
            "failed_calls": sub.failed,
            "sdk_retries": client.retries,
            "sdk_redirects": client.redirects,
            "ids_with_retried_or_failed_calls": len(sub.attempts),
            "attempts_not_kept": sub.attempts_dropped,
        },
        "availability": avail_client,
        "partition_isolation": iso,
        "quiet": quiet_res,
        "fsync_probe": {
            "what": "200 writes of 4 KB plus fsync in each replica's log directory, "
            "before the replicas start and after they stop; during the run, one every "
            "0.1 s in --probe-dir",
            "replica_dirs_before": fsync_before,
            "replica_dirs_after": fsync_after,
            "during": probe_res,
        },
        "convergence_definition": CONVERGENCE_DEFINITION,
        "converged_after_run_s": conv,
        "snapshots": snapshots,
        "replica_rss_mb_at_end": rss_end,
        "replica_disk_mb": disk_mb(root, a.replicas),
        "check": check,
        "incidents": incidents,
        "incident_free": not incidents,
        "events": events,
    }


def merge_segments(segs: list[dict]) -> dict:
    """Combine segments of one long soak run as parallel jobs (each its own replica
    group): hours and faults add up, availability is pooled over all windows, any
    segment's incident is the soak's."""
    segs = sorted(segs, key=lambda d: d["config"]["segment"])
    av = [d["availability"] for d in segs]
    windows = sum(x["windows"] for x in av)
    down = sum(x["windows_down"] for x in av)
    calls = sum(x["calls"] for x in av)
    by: dict[str, dict] = {}
    for d in segs:
        for f, v in d["by_fault"].items():
            b = by.setdefault(f, {"count": 0, "on_leader": 0})
            b["count"] += v["count"]
            b["on_leader"] += v["on_leader"]
    chk = [d["check"] for d in segs]
    causes: dict[str, dict] = {}
    for d in segs:
        for o in d["availability"].get("outages_attributed", []):
            c = causes.setdefault(o["during"], {"outages": 0, "s_total": 0.0, "s_longest": 0.0})
            c["outages"] += 1
            c["s_total"] = round(c["s_total"] + o["s"], 3)
            c["s_longest"] = max(c["s_longest"], o["s"])
    return {
        "segments": len(segs),
        "hours": round(sum(d["wall_s"] for d in segs) / 3600, 2),
        "seeds": [d["config"]["seed"] for d in segs],
        "faults": sorted({f for d in segs for f in d["faults"]["used"]}),
        "faults_skipped": {k: v for d in segs for k, v in d["faults"]["skipped"].items()},
        "fault_count": sum(d["fault_count"] for d in segs),
        "by_fault": by,
        "availability": {
            "windows": windows,
            "windows_down": down,
            "availability": round(1 - down / windows, 6) if windows else None,
            "calls": calls,
            "calls_ok": sum(x["calls_ok"] for x in av),
            "call_success_ratio": round(sum(x["calls_ok"] for x in av) / calls, 6)
            if calls
            else None,
            "outages": sum(x["outages"] for x in av),
            "outage_s_total": round(sum(x["outage_s_total"] for x in av), 3),
            "outage_s_longest": max((x["outage_s_longest"] for x in av), default=0.0),
        },
        # where the downtime is: per segment (each its own runner), and by what the
        # outage began in (a fault, or a quiet period between faults)
        "outages_by_cause": causes,
        "by_segment": [
            {
                "segment": d["config"]["segment"],
                **{
                    k: d["availability"][k]
                    for k in ("windows", "windows_down", "outages", "outage_s_longest")
                },
                "quiet": {k: v for k, v in (d.get("quiet") or {}).items() if k != "definition"},
                "fsync_during": {
                    k: v
                    for k, v in ((d.get("fsync_probe") or {}).get("during") or {}).items()
                    if k not in ("over_50ms_samples", "dir")
                },
                "fsync_replica_dirs_before": (d.get("fsync_probe") or {}).get(
                    "replica_dirs_before"
                ),
            }
            for d in segs
        ],
        # segments from before 2026-12-16 have no partition check (or transport)
        "raft_transport": sorted({d["config"].get("raft_transport", "grpc") for d in segs}),
        "partition_isolation": {
            k: sum((d.get("partition_isolation") or {}).get(k, 0) for d in segs)
            for k in ("partitions", "observed", "checked", "leaked", "term_moved")
        },
        "acknowledged": sum(c["acknowledged"] for c in chk),
        "lost_acknowledged": sum(c["lost_acknowledged"] for c in chk),
        "duplicate_accepts": sum(c["duplicate_accepts"] for c in chk),
        # each segment's traced ids (chaos.verify), labelled with the segment
        "anomalies": [
            {"segment": d["config"]["segment"], **an}
            for d in segs
            for an in d["check"].get("anomalies", [])
        ],
        "logs_identical_and_replay": all(
            c["events_identical_across_replicas"] and c["logs_replay_identically"] for c in chk
        ),
        "incidents": [
            f"segment {d['config']['segment']}: {i}" for d in segs for i in d["incidents"]
        ],
        "incident_free": all(d["incident_free"] for d in segs),
        "commits": sorted({d.get("commit") for d in segs if d.get("commit")}),
        "jobs": [
            {
                "segment": d["config"]["segment"],
                **{k: d.get(k) for k in ("utc", "platform", "cpus", "runner", "wall_s")},
                "machine_before": d.get("machine_before"),
            }
            for d in segs
        ],
    }


def ab_summary(segs: list[dict]) -> dict:
    """fsync on the Raft loop ("sync") against off it ("async"), from the two halves
    each runner ran (soaks.yml, chaos_fsync: ab): per runner and mode, the client's
    availability, the elections nobody injected, and what an fsync cost on that
    runner's disk meanwhile; then the totals per mode and on how many runners async
    had fewer of those elections. Runners differ far more than the modes can, so only
    the two halves of one runner are compared. A half that ran without fsync is
    neither mode: its runner is left out and listed."""

    def mode(d: dict) -> str:
        f = d["config"]["fsync"]  # True: on the loop; "async": off it; False: no fsync at all
        return "async" if f == "async" else "sync" if f is True else "none"

    def row(d: dict) -> dict:
        av, q = d["availability"], d.get("quiet") or {}
        pr = (d.get("fsync_probe") or {}).get("during") or {}
        hours = (q.get("seconds") or 0) / 3600
        return {
            "commit": d.get("commit"),
            "windows": av["windows"],
            "windows_down": av["windows_down"],
            "outages": av["outages"],
            "outage_s_longest": av["outage_s_longest"],
            "quiet_hours": round(hours, 3),
            "quiet_elections": q.get("elections"),
            "quiet_elections_per_hour": round(q["elections"] / hours, 1) if hours else None,
            "dropped_ticks": sum(q.get("dropped_ticks_by_replica") or []),
            "fsync_probe": {k: pr.get(k) for k in ("n", "p50_ms", "p99_ms", "max_ms", "over_50ms")},
            "incidents": len(d.get("incidents") or []),
        }

    runners: dict[int, dict[str, dict]] = {}
    for d in segs:
        runners.setdefault(d["config"]["segment"], {})[mode(d)] = row(d)
    pairs = {k: v for k, v in sorted(runners.items()) if set(v) == {"sync", "async"}}

    def total(m: str) -> dict:
        rows = [v[m] for v in pairs.values()]
        w, down = sum(r["windows"] for r in rows), sum(r["windows_down"] for r in rows)
        return {
            "windows": w,
            "windows_down": down,
            "availability": round(1 - down / w, 6) if w else None,
            "outages": sum(r["outages"] for r in rows),
            "outage_s_longest": max((r["outage_s_longest"] for r in rows), default=0.0),
            "quiet_hours": round(sum(r["quiet_hours"] for r in rows), 3),
            "quiet_elections": sum(r["quiet_elections"] or 0 for r in rows),
            "runners_with_a_quiet_election": sum(1 for r in rows if r["quiet_elections"]),
            "runners_with_a_down_window": sum(1 for r in rows if r["windows_down"]),
        }

    diff = [
        (v["sync"]["quiet_elections"] or 0) - (v["async"]["quiet_elections"] or 0)
        for v in pairs.values()
    ]
    return {
        "runners": len(pairs),
        "unpaired_segments": sorted(set(runners) - set(pairs)),
        "segments_with_a_half_without_fsync": sorted(k for k, v in runners.items() if "none" in v),
        "sync": total("sync"),
        "async": total("async"),
        "quiet_elections_by_runner": {
            "async_fewer": sum(d > 0 for d in diff),
            "equal": sum(d == 0 for d in diff),
            "async_more": sum(d < 0 for d in diff),
        },
        "by_runner": [{"segment": k, **v} for k, v in pairs.items()],
    }


def ab_main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="compare the sync and async halves of a chaos A/B")
    ap.add_argument("segments", nargs="+", type=Path)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    m = ab_summary([json.loads(p.read_text()) for p in a.segments])
    a.out.write_text(json.dumps(m, indent=1))
    print(json.dumps({k: v for k, v in m.items() if k != "by_runner"}, indent=1))
    return 0


def merge_main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="merge chaos-soak segments")
    ap.add_argument("segments", nargs="+", type=Path)
    ap.add_argument("--expect", type=int, default=None, help="segments expected")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    m = merge_segments([json.loads(p.read_text()) for p in a.segments])
    if a.expect is not None and m["segments"] != a.expect:
        m["incidents"].append(f"{m['segments']} of {a.expect} segments reported")
        m["incident_free"] = False
    a.out.write_text(json.dumps(m, indent=1))
    print(json.dumps({k: v for k, v in m.items() if k != "jobs"}, indent=1))
    return 0 if m["incident_free"] else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", default="../../build")
    ap.add_argument("--hours", type=float, default=1.0)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--segment", type=int, default=0, help="which part of a longer soak this is")
    ap.add_argument("--faults", default="kill_leader,kill_follower,pause")
    ap.add_argument("--require-all", action="store_true", help="fail if any fault is unavailable")
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--symbols", type=int, default=2)
    ap.add_argument("--tick-ms", type=int, default=5)
    ap.add_argument("--fsync", action="store_true")
    ap.add_argument(
        "--fsync-async", action="store_true", help="fsync off the Raft loop (--raft-fsync-async)"
    )
    ap.add_argument(
        "--raft-transport",
        choices=("tcp", "grpc"),
        default="tcp",
        help="how replicas send Raft messages (exchange_server --raft-transport)",
    )
    ap.add_argument(
        "--raft-files",
        choices=("v1", "v2"),
        default="v1",
        help="which raft.log / raft.meta files (exchange_server --raft-files). Default v1, "
        "the arm of every chaos result committed before 2026-12-24; v2 is the server's "
        "own default since then",
    )
    ap.add_argument(
        "--partition-rules",
        choices=sorted(PARTITION_RULES),
        default="full",
        help="what a partition drops: full; legacy (before 2026-12-16); leaky (negative control)",
    )
    ap.add_argument("--rate", type=float, default=200.0, help="client calls per second at most")
    ap.add_argument("--restart-after", type=float, default=0.5)
    ap.add_argument("--snapshot-every", type=int, default=None)
    ap.add_argument("--converge-timeout", type=float, default=60.0)
    ap.add_argument("--users", default=None, help="one OS user per replica (partition fault)")
    ap.add_argument("--logs", default=None, help="log root; r0, r1, ... under it")
    ap.add_argument(
        "--probe-dir",
        default=None,
        help="time an fsync here every 0.1 s during the run (the logs' disk, outside "
        "any filesystem the disk fault freezes)",
    )
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    res = run(a)
    a.out.write_text(json.dumps(res, indent=1))
    print(
        json.dumps(
            {k: res[k] for k in ("wall_s", "fault_count", "faults", "availability", "incidents")}
            | {"check": {k: res["check"][k] for k in ("lost_acknowledged", "duplicate_accepts")}},
            indent=1,
        )
    )
    return 0 if res["incident_free"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
