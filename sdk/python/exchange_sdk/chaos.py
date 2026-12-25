"""Chaos harness for the replicated sequencer: kill the leader repeatedly while a
client keeps submitting, then prove nothing acknowledged was lost, nothing was
applied twice, and every replica's log is byte-identical.

    uv run chaos --build ../../build --replicas 3 --kills 20 --seconds-between 1.0 \
        --out ../../bench/results/chaos-<ts>.json

Per failure the harness records the client-observed failover time: from SIGKILL
of the leader to the first successful Submit on the new leader, and the election
as Info shows it. The killed replica is restarted after `--restart-after` seconds
and must catch up; the harness times when it answers a new channel and when it
answers the client's own channel to it, which failed while it was down (the
difference is the client's reconnect backoff). At the
end the acknowledged order ids (what the client was told succeeded) are checked
against the input log of every replica: all present (no lost acknowledged
orders), each exactly once (no duplicate application), identical order and
identical event logs across replicas (deterministic replication).
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import platform
import random
import signal
import statistics
import struct
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

import grpc

from exchange_sdk import client as sdk_client
from exchange_sdk import machine
from exchange_sdk.client import BUY, SELL, ExchangeClient, channel
from exchange_sdk.machine import machine_state
from exchange_sdk.pb import exchange_pb2 as pb
from exchange_sdk.pb import exchange_pb2_grpc as rpc
from exchange_sdk.ports import free_port
from exchange_sdk.wire import ACCEPTED, NEW, R_DUPLICATE, REJECTED, iter_events, iter_messages


def load_avg() -> float | None:
    with contextlib.suppress(OSError):
        return round(os.getloadavg()[0], 1)
    return None


STOP_GRACE_S = 10.0  # Group.stop_all: SIGTERM, this long for every replica, then SIGKILL


class Group:
    """N replica processes of shard 0 with per-replica log dirs."""

    def __init__(
        self,
        server: Path,
        n: int,
        symbols: int,
        root: Path,
        tick_ms: int,
        fsync: bool | str,  # True: --raft-fsync; "async": --raft-fsync-async
        snapshot_every: int | None = None,
        users: list[str] | None = None,
        binary: bool = False,
        binary_commit_timeout_ms: int | None = None,
        raft_transport: str = "tcp",
        env: dict[str, str] | None = None,
        raft_files: str = "v1",
    ):
        self.server, self.n, self.symbols, self.root = server, n, symbols, root
        self.env = env  # the replicas' environment (None: this process's)
        # chaos-soak runs each replica as its own OS user so a firewall rule can
        # match everything one replica sends (iptables owner match); needs root
        self.users = users
        self.tick_ms, self.fsync, self.snapshot_every = tick_ms, fsync, snapshot_every
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        # Raft over TCP (exchange_server --raft-tcp): replica i listens on
        # tcp_ports[i] whichever way it sends; "grpc" sends on the Raft.Pipe stream.
        self.raft_transport = raft_transport
        # Which raft.log / raft.meta files (exchange_server --raft-files). Always
        # passed, so a run never depends on the server's default (v2 since
        # 2026-12-24). The harness default stays v1, the arm of every chaos and soak
        # result committed before then, so their reproduce commands keep their arm;
        # "v2" runs the server's default store.
        self.raft_files = raft_files
        self.tcp_ports = [free_port() for _ in range(n)]
        # Binary order entry on every replica (--client binary): replica i's port.
        self.bports = [free_port() for _ in range(n)] if binary else []
        self.binary_commit_timeout_ms = binary_commit_timeout_ms
        self.procs: list[subprocess.Popen | None] = [None] * n
        # Replicas still alive STOP_GRACE_S after stop_all's SIGTERM, then SIGKILLed: one record
        # each (replica, pid, signal, exit status), kept for the run's result JSON.
        self.stop_sigkill: list[dict] = []
        self.stubs = [rpc.ExchangeStub(channel(a)) for a in self.addrs]

    def start(self, i: int) -> None:
        d = self.root / f"r{i}"
        d.mkdir(parents=True, exist_ok=True)
        cmd = [
            str(self.server),
            "--port",
            str(self.ports[i]),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            str(self.symbols),
            "--log-dir",
            str(d),
            "--replicas",
            ",".join(self.addrs),
            "--replica-id",
            str(i),
            "--raft-tick-ms",
            str(self.tick_ms),
            "--raft-tcp",
            ",".join(f"127.0.0.1:{p}" for p in self.tcp_ports),
            "--raft-transport",
            self.raft_transport,
            "--raft-files",
            self.raft_files,
        ]
        if self.fsync:
            cmd.append("--raft-fsync-async" if self.fsync == "async" else "--raft-fsync")
        # The checker needs every replica's whole history, including the segment a
        # snapshot install replaces (off by default in the server).
        cmd.append("--keep-history")
        if self.snapshot_every is not None:
            cmd += ["--snapshot-every", str(self.snapshot_every)]
        if self.bports:
            cmd += ["--binary-port", str(self.bports[i])]
            if self.binary_commit_timeout_ms is not None:
                cmd += ["--binary-commit-timeout-ms", str(self.binary_commit_timeout_ms)]
        user = self.users[i] if self.users else None
        with open(d / "stderr.log", "ab") as err:
            self.procs[i] = subprocess.Popen(cmd, stderr=err, user=user, env=self.env)

    def rss_mb(self) -> list[float | None]:
        """Resident memory of each live replica (ps), None for a stopped one."""
        out: list[float | None] = []
        for p in self.procs:
            if p is None or p.poll() is not None:
                out.append(None)
                continue
            r = subprocess.run(
                ["ps", "-o", "rss=", "-p", str(p.pid)], capture_output=True, text=True
            )
            try:
                out.append(round(int(r.stdout.strip()) / 1024, 1))
            except ValueError:
                out.append(None)
        return out

    def start_all(self) -> None:
        for i in range(self.n):
            self.start(i)

    def kill(self, i: int) -> None:
        p = self.procs[i]
        if p is not None:
            p.send_signal(signal.SIGKILL)
            p.wait()
            self.procs[i] = None

    def pause(self, i: int) -> None:
        p = self.procs[i]
        if p is not None:
            p.send_signal(signal.SIGSTOP)

    def resume(self, i: int) -> None:
        p = self.procs[i]
        if p is not None:
            p.send_signal(signal.SIGCONT)

    def stop_all(self, grace_s: float = STOP_GRACE_S) -> list[dict]:
        """SIGTERM every live replica, wait up to grace_s for them all, then SIGKILL any still
        alive and wait for it, so no replica outlives the call (one that ignored SIGTERM used to
        raise TimeoutExpired here and keep running into the next block on the same disk).
        Returns the SIGKILLed ones, also appended to self.stop_sigkill."""
        live = [(i, p) for i, p in enumerate(self.procs) if p is not None]
        for _, p in live:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + grace_s
        killed = []
        for i, p in live:
            try:
                p.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                p.kill()
                rc = p.wait()
                killed.append(
                    {"replica": i, "pid": p.pid, "signal": "SIGKILL", "after_s": grace_s, "rc": rc}
                )
            self.procs[i] = None
        self.stop_sigkill += killed
        return killed

    def info(self, i: int, timeout: float = 0.3):
        try:
            return self.stubs[i].Info(pb.InfoRequest(), timeout=timeout)
        except grpc.RpcError:
            return None

    def leader(self, timeout: float = 5.0) -> int | None:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            infos = [self.info(i) for i in range(self.n)]
            leaders = [i for i, x in enumerate(infos) if x is not None and x.role == "leader"]
            if len(leaders) == 1:
                return leaders[0]
            time.sleep(0.01)
        return None


def failover_ms(
    starts: list[float], ends: list[float], ok: list[bool], t_kill: float
) -> float | None:
    """Client-observed failover: from the kill to the completion of the first successful
    call that STARTED after the kill. A call started before the kill can be acknowledged
    by the old leader just after the signal is sent (it was already committed), which is
    not a failover; the first version of this harness counted those as ~0.1 ms."""
    done = [e for s, e, k in zip(starts, ends, ok, strict=True) if k and s > t_kill]
    return round((min(done) - t_kill) * 1000, 1) if done else None


def client_timeline(sub, t_kill: float, fo_ms: float | None, cap: int = 40) -> list:
    """The binary client's events (connects, failed connects, NotLeader targets,
    drops) from the kill to its first success after it, in ms since the kill: the
    first and last cap/2 when there are more than cap, with ["...", n] between for
    the n left out."""
    events = getattr(sub, "events", None)
    if events is None:
        return []
    end = t_kill + ((fo_ms or 10_000) + 50) / 1000
    snap: list = []
    for _ in range(10):  # the client thread appends while this copies
        try:
            snap = list(events)
            break
        except RuntimeError:
            continue
    out = [[round((t - t_kill) * 1000, 1), w, d] for t, w, d in snap if t_kill <= t <= end]
    if len(out) <= cap:
        return out
    half = cap // 2
    return out[:half] + [["...", len(out) - 2 * half]] + out[-half:]


def summary(xs: list[float | None]) -> dict:
    v = sorted(x for x in xs if x is not None)
    if not v:
        return {"n": 0}
    return {
        "n": len(v),
        "missing": len(xs) - len(v),
        "median": round(statistics.median(v), 1),
        "p90": round(v[int(0.9 * (len(v) - 1))], 1),
        "max": round(v[-1], 1),
        "first": next((x for x in xs if x is not None), None),
        "last": next((x for x in reversed(xs) if x is not None), None),
    }


def election_counters(x) -> dict | None:
    """A replica's election diagnostics from its Info (raft::Node::ElectionCounters,
    the timeout in force, and the ticks its loop fed late), or None if it did not
    answer."""
    if x is None:
        return None
    return {
        "pre_vote_rounds": x.pre_vote_rounds,
        "refused_leader_alive": x.pre_votes_refused_leader_alive,
        "dropped_ticks": x.dropped_ticks,
        "effective_timeout_ticks": x.effective_timeout_ticks,
        "last_fired_timeout_ticks": x.last_fired_timeout_ticks,
    }


SLOW_PASS_ENV = "EXCHANGE_RAFT_SLOW_PASS_MS"
# A survivor's slow passes are kept for a kill when they woke from this long before
# the kill to its failover (or SLOW_PASS_WINDOW_AFTER_S if it had none).
SLOW_PASS_BEFORE_MS = 500
SLOW_PASS_WINDOW_AFTER_S = 10


def replica_env(slow_pass_ms: float | None) -> dict[str, str] | None:
    """The replicas' environment for run(): this process's plus SLOW_PASS_ENV when
    --slow-pass-ms is given, else None (Popen then passes this process's own)."""
    return {**os.environ, SLOW_PASS_ENV: str(slow_pass_ms)} if slow_pass_ms else None


def steady_ns() -> int:
    """The clock the server's std::chrono::steady_clock reads (raft/slow_pass.h's
    t_ns): CLOCK_MONOTONIC on Linux (time.monotonic_ns), CLOCK_MONOTONIC_RAW in
    libc++ on macOS, where time.monotonic reads another clock (CLOCK_UPTIME_RAW)."""
    if sys.platform == "darwin":
        return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
    return time.monotonic_ns()


def slow_passes(stderr_log: Path) -> list[dict]:
    """The raft-slow-pass lines of one replica's stderr (every start of it), as dicts
    of ints (role a letter); other lines are skipped."""
    out = []
    if not stderr_log.is_file():
        return out
    for line in stderr_log.read_text(errors="replace").splitlines():
        if not line.startswith("raft-slow-pass "):
            continue
        d: dict = {}
        for tok in line.split()[1:]:
            k, _, v = tok.partition("=")
            d[k] = v if k == "role" else int(v)
        parts = sum(
            v
            for k, v in d.items()
            if k.endswith("_us") and k not in ("late_us", "pass_us", "cpu_us")
        )
        d["other_us"] = d["pass_us"] - parts  # the pass's time outside the named parts
        out.append(d)
    return out


def passes_for_kill(
    passes: dict[str, list[dict]], killed: int, t_kill_ns: int, failover_ms: float | None
) -> dict[str, list[dict]]:
    """Each survivor's slow passes that woke from SLOW_PASS_BEFORE_MS before the kill
    to its failover; t_ms is the wake time relative to the kill."""
    hi = t_kill_ns + int(
        (failover_ms if failover_ms is not None else 1000 * SLOW_PASS_WINDOW_AFTER_S) * 1e6
    )
    lo = t_kill_ns - SLOW_PASS_BEFORE_MS * 1_000_000
    out = {}
    for r, ps in passes.items():
        if int(r) == killed:
            continue
        out[r] = [
            {
                "t_ms": round((p["t_ns"] - t_kill_ns) / 1e6, 1),
                **{k: v for k, v in p.items() if k != "t_ns"},
            }
            for p in ps
            if lo <= p["t_ns"] <= hi
        ]
    return out


def election_trace(before: dict | None, after: dict | None) -> dict | None:
    """What one survivor did between just before a kill and just after the new
    leader appeared: pre-vote rounds it started, pre-votes it refused because the
    old leader still counted alive, ticks its loop fed late (a stall), the
    timeout in force at the kill, and the timeout in force when its timer last
    fired (the adaptive rule stretches both after a stall)."""
    if before is None or after is None:
        return None
    return {
        "pre_vote_rounds": after["pre_vote_rounds"] - before["pre_vote_rounds"],
        "refused_leader_alive": after["refused_leader_alive"] - before["refused_leader_alive"],
        "dropped_ticks": after["dropped_ticks"] - before["dropped_ticks"],
        "timeout_ticks_at_kill": before["effective_timeout_ticks"],
        "fired_timeout_ticks": after["last_fired_timeout_ticks"],
    }


def extra_elections(failovers: list[dict]) -> dict:
    """Terms that a kill does not explain. One kill should cost exactly one election
    (term + 1). Growth between kills comes from restarted replicas campaigning (what
    pre-vote prevents); extra growth inside a failover is a split vote."""
    fos = [f for f in failovers if f.get("term_after") is not None]
    between = sum(
        max(0, b["term_before"] - a["term_after"]) for a, b in zip(fos, fos[1:], strict=False)
    )
    within = sum(max(0, f["term_after"] - f["term_before"] - 1) for f in fos)
    return {"between_kills": between, "within_failovers": within}


# Each submitter cancels its own order from this many acknowledged orders back,
# so at most this many of its orders rest at once: the book, and with it each
# replica's memory and state image, stays bounded however long the run.
CANCEL_LAG = 64


def order_for(k: int, symbols: int) -> tuple[int, int, int]:
    """(symbol, side, price) of the k-th new order. Both sides reach every symbol
    and prices cycle over 96..104 (an odd cycle against alternating sides), so
    orders cross and trade. Before 2026-12-04 the side was k % 2 like the symbol:
    with 2 symbols one symbol only got buys and the other only sells, nothing
    traded and the book grew by every order."""
    sym = k % symbols
    j = k // symbols
    side = BUY if j % 2 else SELL
    price = 100 + (j % 9) - 4
    return sym, side, price


# The engine's retry window (kRetryWindowMs in src/exchange/types.h; a test keeps
# the two equal). A New is deduplicated only while its id is remembered, which the
# id history guarantees for this long at the declared peak rate. The harness's
# client retries a call for CLIENT_TIMEOUT_S, so every retry must land inside the
# window, or a duplicate accept would be the harness breaking the contract rather
# than the engine.
# raft::Config's election timeout in ticks (src/raft/raft.h), recorded with each
# run; a test checks the two agree.
ELECTION_TIMEOUT_TICKS = (10, 17)
ISOLATE_MS = (100.0, 300.0)  # --faults mixed: followers paused this long before the kill
RETRY_WINDOW_S = 6.0
CLIENT_TIMEOUT_S = 5.0


def check_retry_contract(timeout_s: float) -> None:
    if not timeout_s < RETRY_WINDOW_S:
        raise SystemExit(
            f"client timeout {timeout_s} s is not inside the engine's {RETRY_WINDOW_S} s "
            "retry window: a late retry could be accepted as a new order"
        )


# Calls that retried inside the SDK or failed, kept per order id for the anomaly
# report; past this many ids the rest are counted, not kept.
ATTEMPT_CAP = 100_000


class Submitter(threading.Thread):
    """Keeps submitting orders through the SDK, cancelling its own order from
    CANCEL_LAG acknowledgements back; records acknowledged ids and failures. Every
    call (new or cancel) counts for failover timing: either one succeeding means
    the group has a leader again. It allocates each order id itself, so a call
    that retried inside the SDK or failed is recorded under its id in `attempts`
    (kind, start, end, SDK retries, outcome): what the anomaly report prints for
    an id the logs show lost or accepted twice."""

    def __init__(self, client: ExchangeClient, symbols: int, rate: float | None = None):
        super().__init__(daemon=True)
        self.client, self.symbols = client, symbols
        self.rate = rate  # calls per second at most (None: as fast as calls return)
        self.acked: list[int] = []
        self.failed = 0
        self.cancels = 0
        self.ok_times: list[float] = []  # monotonic time of each success
        # Every call, successful or not: start, end, success (for failover_ms).
        self.starts: list[float] = []
        self.ends: list[float] = []
        self.oks: list[bool] = []
        self.stop = threading.Event()
        self.attempts: dict[int, list[tuple[str, float, float, int, str]]] = {}
        self.attempts_dropped = 0
        self._last_error = ""
        self._k = 0
        self._resting: deque[tuple[int, int]] = deque()  # (symbol, id), oldest first

    def run(self) -> None:
        next_t = time.monotonic()
        while not self.stop.is_set():
            if self.rate:
                next_t += 1.0 / self.rate
                delay = next_t - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_t = time.monotonic()  # behind (an outage): do not burst to catch up
            if len(self._resting) > CANCEL_LAG:
                sym, oid = self._resting[0]
                if self._tracked("cancel", oid, lambda s=sym, o=oid: self.client.cancel(s, o)):
                    self._resting.popleft()  # cancelled, or already filled (rejected)
                    self.cancels += 1
                continue
            self._k += 1
            sym, side, price = order_for(self._k, self.symbols)
            oid = self.client.next_id()
            evs = self._tracked(
                "new",
                oid,
                lambda s=sym, sd=side, p=price, o=oid: self.client.new(s, sd, 1, p, order_id=o),
            )
            if evs:
                self.acked.append(evs[0].id1)
                self._resting.append((sym, evs[0].id1))

    def _tracked(self, kind: str, oid: int, fn) -> list | None:
        """_call, and if the SDK retried it or it failed, a record under oid."""
        r0, t0 = self.client.retries, time.monotonic()
        evs = self._call(fn)
        retries = self.client.retries - r0
        if retries or evs is None:
            if oid in self.attempts or len(self.attempts) < ATTEMPT_CAP:
                if evs is None:
                    outcome = self._last_error or "no events"
                else:
                    outcome = ",".join(f"{EVENT_NAMES.get(e.type, e.type)}/{e.aux}" for e in evs)
                rec = (kind, t0, time.monotonic(), retries, outcome)
                self.attempts.setdefault(oid, []).append(rec)
            else:
                self.attempts_dropped += 1
        return evs

    def _call(self, fn) -> list | None:
        """One SDK call; its events, or None if it failed."""
        t0 = time.monotonic()
        try:
            evs = fn()
        except grpc.RpcError as e:
            self._last_error = e.code().name
            self.failed += 1
            self._record(t0, False)
            return None
        if evs:
            self.ok_times.append(time.monotonic())
        self._record(t0, bool(evs))
        return evs if evs else None

    def _record(self, t0: float, ok: bool) -> None:
        # Appended in this order so a reader that sees n ends also sees n starts.
        self.starts.append(t0)
        self.oks.append(ok)
        self.ends.append(time.monotonic())


BATCH = 50  # kills per saved batch


def save_batch(
    failovers: list[dict], start: int, out: Path | None, fsync: bool | str, transport: str
) -> None:
    """After each batch of kills: one CHAOS_BATCH line on stdout with each kill's failover
    (a job log survives a runner that dies before its artifact upload), and, with `out`,
    every kill so far rewritten there as a run marked partial. The finished run replaces
    that file; a run that stops early leaves at most one batch unrecorded."""
    rows = [[f.get("kill"), f.get("failover_ms"), f.get("error")] for f in failovers[start:]]
    print("CHAOS_BATCH " + json.dumps({"from": start, "kills": rows}), flush=True)
    if out is not None:
        tmp = out.with_name(out.name + ".tmp")
        tmp.write_text(
            json.dumps(
                {
                    "partial": True,
                    "kills_saved": len(failovers),
                    "fsync": fsync,
                    "raft_transport": transport,
                    "cpu_model": machine.cpu_model(),
                    "failovers": failovers,
                }
            )
        )
        tmp.replace(out)


def due_batch(n_done: int, saved: int, batch: int, final: bool) -> int | None:
    """Where the next save starts (the first unsaved kill) once n_done kills are recorded
    and `saved` of them saved, or None if no save is due. During the run, a save is due
    once a full batch is unsaved; at the end (final), whatever is still unsaved. So every
    kill is saved exactly once, also when the run stops early on a multiple of `batch`."""
    if n_done - saved >= (1 if final else batch):
        return saved
    return None


def save_due(
    failovers: list[dict],
    saved: int,
    batch: int,
    out: Path | None,
    fsync: bool | str,
    transport: str,
    final: bool,
) -> int:
    """run() calls this after each kill (final=False) and once after the loop (final=True);
    it returns how many kills are saved now."""
    start = due_batch(len(failovers), saved, batch, final)
    if start is None:
        return saved
    save_batch(failovers, start, out, fsync, transport)
    return len(failovers)


def snapshot_stats(info) -> dict | None:
    """The server's snapshot counters from Info (None if the replica did not answer)."""
    if info is None:
        return None
    return {
        "snapshot_index": info.snapshot_index,
        "taken": info.snapshots_taken,
        "installed": info.snapshots_installed,
        "max_us": info.snapshot_max_us,
        "bytes": info.snapshot_bytes,
    }


def log_base(d: Path) -> tuple[int, int]:
    """(messages, events) before the first record of a replica's logs: nonzero only
    after it installed a snapshot from the leader and started a new log segment."""
    p = d / "logs.base"
    if not p.is_file():
        return (0, 0)
    m, e = struct.unpack("<QQ", p.read_bytes()[:16])
    return (m, e)


REC = 48  # bytes per input message and per event (wire.MSG / wire.EVT)
EVENT_NAMES = {0: "ACCEPTED", 1: "REJECTED", 2: "TRADE", 3: "CANCELLED", 4: "REPLACED", 5: "STATUS"}
MSG_NAMES = {0: "NEW", 1: "CANCEL", 2: "REPLACE", 3: "STATUS"}
ANOMALY_CAP = 20  # ids described in full per run; the counts cover the rest
TRACE_CAP = 12  # input records and events listed per id


def segments(d: Path) -> list[tuple[int, int, bytes, bytes]]:
    """Every log segment a replica holds, as (message base, event base, input bytes,
    event bytes): the segments it kept when it installed a leader's snapshot
    (input.<base>.bin / events.<base>.bin, paired in base order) and the current
    one (input.bin / events.bin, based at logs.base)."""
    ins = sorted((int(p.name.split(".")[1]), p) for p in d.glob("input.*.bin"))
    evs = sorted((int(p.name.split(".")[1]), p) for p in d.glob("events.*.bin"))
    if len(ins) != len(evs):
        raise SystemExit(f"{d}: {len(ins)} kept input segments but {len(evs)} event segments")
    out = [
        (bm, be, pi.read_bytes(), pe.read_bytes())
        for (bm, pi), (be, pe) in zip(ins, evs, strict=True)
    ]
    bm, be = log_base(d)
    out.append((bm, be, (d / "input.bin").read_bytes(), (d / "events.bin").read_bytes()))
    return out


def stitch(pieces: list[tuple[int, bytes]]) -> tuple[bytes, list[tuple[int, int]]]:
    """Join segments (base in records, bytes) into one history from record 0, always
    continuing with the piece that reaches furthest. Stops at the first record no
    piece holds; returns the history and that gap (start, next base) if any."""
    hist = bytearray()
    pos = 0
    while True:
        cover = [(b, x) for b, x in pieces if b <= pos < b + len(x) // REC]
        if not cover:
            later = [b for b, x in pieces if b > pos and x]
            return bytes(hist), ([(pos, min(later))] if later else [])
        b, x = max(cover, key=lambda bx: bx[0] + len(bx[1]) // REC)
        hist += x[(pos - b) * REC :]
        pos = b + len(x) // REC


def disk_mb(root: Path, n: int) -> dict:
    """On-disk size per replica at the end, split into what the server keeps
    anyway (Raft log and snapshot, current log segment) and the older segments
    kept only because of --keep-history."""

    def mb(paths) -> float:
        return round(sum(p.stat().st_size for p in paths if p.is_file()) / 1e6, 1)

    per, kept = [], []
    for i in range(n):
        d = root / f"r{i}"
        old = [*d.glob("input.*.bin"), *d.glob("events.*.bin")]
        kept.append(mb(old))
        per.append(round(mb(d.iterdir()) - kept[-1], 1))
    return {
        "per_replica_without_kept_history": per,
        "kept_history_per_replica": kept,
        "total": round(sum(per) + sum(kept), 1),
    }


def reordered(history: bytes, acked: list[int]) -> list[int]:
    """Acknowledged orders the log puts before an order acknowledged earlier. `acked`
    must be in acknowledgement order from a client with one call in flight, which sends
    each order only after the one before it was acknowledged: the log must then hold
    their New messages in that order. A New's place is its first New in the history
    (a retry's duplicate comes later); an order with no New there is lost, not counted."""
    first: dict[int, int] = {}
    for pos, m in enumerate(iter_messages(history)):
        if m.kind == NEW and m.order_id not in first:
            first[m.order_id] = pos
    out, high = [], -1
    for oid in acked:
        pos = first.get(oid)
        if pos is None:
            continue
        if pos < high:
            out.append(oid)
        high = max(high, pos)
    return out


def verify(
    root: Path,
    n: int,
    acked: list[int],
    replay: Path | None,
    symbols: int,
    ack_order: bool = False,
) -> dict:
    """Check the logs. The reference history is stitched from every segment every
    replica holds (a replica that installed a leader's snapshot keeps its older
    segment), and every segment must match it where it lies. A replica stopped
    while still catching up is reported as lagging, not as divergence. A record no
    replica holds is a history gap, which fails the run: acknowledged orders there
    cannot be checked. With ack_order (acked comes from a client with one call in
    flight, in acknowledgement order), also count orders the log reorders against it;
    otherwise, or when the history has a gap, `reordered_acknowledged` is None."""
    segs = [segments(root / f"r{i}") for i in range(n)]
    ref, in_gaps = stitch([(bm, x) for s in segs for bm, _be, x, _y in s])
    ref_events, ev_gaps = stitch([(be, y) for s in segs for _bm, be, _x, y in s])

    def matches(hist: bytes, base: int, x: bytes) -> bool:
        return hist[base * REC : base * REC + len(x)] == x

    inputs_ok = all(matches(ref, bm, x) for s in segs for bm, _be, x, _y in s)
    events_ok = all(matches(ref_events, be, y) for s in segs for _bm, be, _x, y in s)
    ends = [s[-1][0] + len(s[-1][2]) // REC for s in segs]
    ev_ends = [s[-1][1] + len(s[-1][3]) // REC for s in segs]
    applied = len(ref) // REC
    lagging = [i for i in range(n) if ends[i] < applied]
    seen = {m.order_id for m in iter_messages(ref)}
    lost = [a for a in acked if a not in seen]
    # Duplicate *acceptance* is the real anomaly; a retried New that the engine
    # rejects as DuplicateOrder is at-least-once delivery doing its job.
    accepted: dict[int, int] = {}
    dup_rejects = 0
    for etype, aux, _res, _sym, _seq, id1, _id2, _px, _qty in iter_events(ref_events):
        if etype == ACCEPTED:
            accepted[id1] = accepted.get(id1, 0) + 1
        elif etype == REJECTED and aux == R_DUPLICATE:
            dup_rejects += 1
    dup_ids = [k for k, v in accepted.items() if v > 1]
    dup_accepts = len(dup_ids)
    reord = reordered(ref, acked) if ack_order and not in_gaps else None
    anomalies = (
        [("duplicate_accept", k) for k in dup_ids]
        + [("lost_acknowledged", k) for k in lost]
        + [("reordered_acknowledged", k) for k in reord or []]
    )
    replayed = None
    if replay is not None and replay.is_file() and not in_gaps:
        # The stitched history from message 0 must reproduce the stitched events.
        (root / "stitched_input.bin").write_bytes(ref)
        subprocess.run(
            [
                str(replay),
                str(root / "stitched_input.bin"),
                "--symbols",
                str(symbols),
                "--out",
                str(root / "stitched_re.bin"),
            ],
            check=True,
            capture_output=True,
        )
        replayed = (root / "stitched_re.bin").read_bytes() == ref_events
    return {
        "applied_messages": applied,
        "acknowledged": len(acked),
        "lost_acknowledged": len(lost),
        "retried_duplicate_rejects": dup_rejects,
        "duplicate_accepts": dup_accepts,
        "reordered_acknowledged": None if reord is None else len(reord),
        "inputs_prefix_consistent": inputs_ok,
        "inputs_identical_across_replicas": inputs_ok and not lagging,
        "lagging_replicas": lagging,
        "events_identical_across_replicas": events_ok
        and all(e == len(ref_events) // REC for e in ev_ends),
        "history_gaps": {"inputs": in_gaps, "events": ev_gaps},
        "segments_per_replica": [len(s) for s in segs],
        "partial_history_replicas": [i for i in range(n) if log_base(root / f"r{i}") != (0, 0)],
        "logs_replay_identically": replayed,
        "anomalies": trace_ids(ref, ref_events, anomalies[:ANOMALY_CAP]),
        "anomalies_not_traced": max(0, len(anomalies) - ANOMALY_CAP),
    }


def trace_ids(ref: bytes, ref_events: bytes, which: list[tuple[str, int]]) -> list[dict]:
    """For each (anomaly, order id): the stitched history's input records that name
    the id (order_id or orig_order_id; index = position in the history) and the
    events that name it (id1 or id2), each list capped at TRACE_CAP."""
    if not which:
        return []
    ids = {k for _, k in which}
    ins: dict[int, list[dict]] = {k: [] for k in ids}
    evs: dict[int, list[dict]] = {k: [] for k in ids}
    for i, m in enumerate(iter_messages(ref)):
        for k in {m.order_id, m.orig_order_id} & ids:
            ins[k].append(
                {
                    "index": i,
                    "kind": MSG_NAMES.get(m.kind, m.kind),
                    "symbol": m.symbol,
                    "account": m.account,
                }
            )
    for etype, aux, _res, sym, seq, id1, id2, _px, _qty in iter_events(ref_events):
        for k in {id1, id2} & ids:
            evs[k].append(
                {"seq": seq, "type": EVENT_NAMES.get(etype, etype), "aux": aux, "symbol": sym}
            )
    out = []
    for what, k in which:
        accepted = [e["seq"] for e in evs[k] if e["type"] == "ACCEPTED"]
        symbol = ins[k][0]["symbol"] if ins[k] else None
        out.append(
            {
                "anomaly": what,
                "order_id": k,
                "symbol": symbol,
                "accepted_seqs": accepted,
                "inputs": ins[k][:TRACE_CAP],
                "inputs_total": len(ins[k]),
                "events": evs[k][:TRACE_CAP],
                "events_total": len(evs[k]),
            }
        )
    return out


def describe_anomalies(
    check: dict, attempts: dict, faults: list[tuple[float, str]], t_start: float
) -> list[str]:
    """Lines for the job log: per traced id, what the logs hold and what the client
    did with it (times in seconds from the run's start), with the two faults
    (seconds from the start, label) nearest the start of its first recorded call.
    Only calls that retried or failed are recorded, so for an id whose New went
    through cleanly that call is a later cancel, and the printout names it."""
    lines = []
    for a in check.get("anomalies", []):
        k = a["order_id"]
        lines.append(
            f"ANOMALY {a['anomaly']} order {k} (account {k >> 48}, n {k & ((1 << 48) - 1)}) "
            f"symbol {a['symbol']} ACCEPTED at seq {a['accepted_seqs']}"
        )
        for m in a["inputs"]:
            lines.append(
                f"  input #{m['index']}: {m['kind']} symbol {m['symbol']} account {m['account']}"
            )
        if a["inputs_total"] > len(a["inputs"]):
            lines.append(f"  ... {a['inputs_total'] - len(a['inputs'])} more input records")
        for e in a["events"]:
            lines.append(f"  event seq {e['seq']}: {e['type']} aux {e['aux']}")
        if a["events_total"] > len(a["events"]):
            lines.append(f"  ... {a['events_total'] - len(a['events'])} more events")
        tries = attempts.get(k, [])
        if not tries:
            lines.append("  client: no SDK retry or failure recorded for this id")
        for kind, t0, t1, retries, outcome in tries:
            lines.append(
                f"  client {kind}: {t0 - t_start:.3f}-{t1 - t_start:.3f} s, "
                f"{retries} SDK retries, {outcome}"
            )
        if tries:
            first = tries[0][1] - t_start
            near = sorted(faults, key=lambda f: abs(f[0] - first))[:2]
            anchor = f"nearest the first recorded call, {tries[0][0]}"
            for t, label in near:
                lines.append(f"  {label} at {t:.3f} s ({anchor})")
    if check.get("anomalies_not_traced"):
        lines.append(f"ANOMALY {check['anomalies_not_traced']} more ids not traced")
    return lines


def reachable_ms(
    g: Group, client: ExchangeClient, i: int, t0: float, timeout: float = 60.0
) -> tuple[float | None, float | None]:
    """After restarting replica i at t0: when a new channel first gets an Info answer
    (the process is up and serving), and when the client's own channel to it does.
    The client's channel is the one that failed while the replica was down, so the
    gap between the two is the client's reconnect backoff: what a recovered replica
    costs a client before it can be used, beyond the restart itself."""
    fresh = up = None
    client_stub = client._shard_stubs[0][i]
    req = pb.InfoRequest()
    while time.monotonic() - t0 < timeout and (fresh is None or up is None):
        if fresh is None:
            # A local subchannel pool: no backoff state shared with any other channel.
            opts = [("grpc.use_local_subchannel_pool", 1)]
            with (
                grpc.insecure_channel(g.addrs[i], opts) as ch,
                contextlib.suppress(grpc.RpcError),
            ):
                rpc.ExchangeStub(ch).Info(req, timeout=0.2)
                fresh = round(1000 * (time.monotonic() - t0), 1)
        if up is None:
            with contextlib.suppress(grpc.RpcError):
                client_stub.Info(req, timeout=0.2)
                up = round(1000 * (time.monotonic() - t0), 1)
        time.sleep(0.005)
    return fresh, up


def rejoin_ms(g: Group, i: int, leader: int | None, timeout: float = 120.0) -> float | None:
    """Time from restarting replica i until its commit index reaches the leader's
    commit index at the moment of the restart. The next kill waits for this, so a
    failover never depends on a replica that is still replaying its log (with no
    snapshots in the server, that replay grows with the log)."""
    t0 = time.monotonic()
    target = None
    while time.monotonic() - t0 < timeout:
        if target is None and leader is not None:
            li = g.info(leader)
            target = li.commit_index if li is not None else None
        x = g.info(i)
        if target is not None and x is not None and x.commit_index >= target:
            return round(1000 * (time.monotonic() - t0), 1)
        time.sleep(0.01)
    return None


def run(
    build: Path,
    replicas: int,
    kills: int,
    gap: float,
    restart_after: float,
    symbols: int,
    root: Path,
    tick_ms: int,
    fsync: bool,
    wait_rejoin: bool = True,
    snapshot_every: int | None = None,
    client_kind: str = "grpc",
    binary_rate: float = 2000.0,
    binary_window: int = 64,
    binary_commit_timeout_ms: int | None = None,
    seed: int | None = None,
    faults: str = "kill",
    raft_transport: str = "tcp",
    partial_out: Path | None = None,
    batch: int = BATCH,
    slow_pass_ms: float | None = None,
    raft_files: str = "v1",
) -> dict:
    server = build / "src" / "server" / "exchange_server"
    if not server.is_file():
        raise SystemExit(f"missing {server}; build with -DEXCHANGE_BUILD_GRPC=ON")
    check_retry_contract(CLIENT_TIMEOUT_S)
    if client_kind == "binary":
        from exchange_sdk.chaos_binary import RESEND_LIMIT_S, BinarySubmitter

        check_retry_contract(RESEND_LIMIT_S)
    # --seed: each gap before a kill and each restart delay is drawn from 0.5x..1.5x
    # of its flag, so kills land at different points of the commit pipeline.
    rng = random.Random(seed) if seed is not None else None
    # --faults mixed: each failure is, with equal odds (seeded), a plain SIGKILL of the
    # leader or isolate-then-kill: SIGSTOP every follower, let the leader take orders
    # it cannot commit for ISOLATE_MS (drawn), SIGKILL it, SIGCONT the followers. A
    # leader that acknowledged before commit loses those acks; a plain kill on
    # loopback almost never lands between an early ack and replication.
    if faults not in ("kill", "mixed"):
        raise SystemExit(f"unknown --faults {faults}")
    if faults == "mixed" and rng is None:
        rng = random.Random(0)
    t_start = time.monotonic()
    g = Group(
        server,
        replicas,
        symbols,
        root,
        tick_ms,
        fsync,
        snapshot_every,
        binary=client_kind == "binary",
        binary_commit_timeout_ms=binary_commit_timeout_ms,
        raft_transport=raft_transport,
        env=replica_env(slow_pass_ms),
        raft_files=raft_files,
    )
    g.start_all()
    first = g.leader()
    if first is None:
        g.stop_all()
        raise SystemExit("no leader elected")
    client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=CLIENT_TIMEOUT_S)
    if client_kind == "binary":
        sub = BinarySubmitter(
            g.bports, symbols, order_for, CANCEL_LAG, rate=binary_rate, window=binary_window
        )
        sub.target = first
    else:
        sub = Submitter(client, symbols)
    load_before = load_avg()
    machine_before = machine_state()
    sub.start()
    time.sleep(gap * rng.uniform(0.5, 1.5) if rng else gap)
    failovers = []
    saved = 0  # kills already saved by save_due
    for k in range(kills):
        leader = g.leader()
        if leader is None:
            failovers.append({"kill": k, "error": "no leader before kill"})
            break
        term_before = g.info(leader).term
        n_before = len(sub.ends)
        live = [i for i in range(replicas) if i != leader]
        counters_before = {i: election_counters(g.info(i, timeout=0.2)) for i in live}
        # Where each replica's log stood just before the fault (commit index, applied
        # messages): a survivor far behind must catch up before the new leader commits.
        pos_before = {}
        for i in range(replicas):
            x = g.info(i, timeout=0.2)
            pos_before[str(i)] = None if x is None else [x.commit_index, x.messages]
        commit_before = max((p[0] for p in pos_before.values() if p), default=0)
        isolate_ms = None
        if faults == "mixed" and rng.random() < 0.5:
            isolate_ms = round(rng.uniform(*ISOLATE_MS), 1)
            for i in live:
                g.pause(i)
            time.sleep(isolate_ms / 1000)
        t_kill = time.monotonic()
        t_kill_ns = steady_ns()
        g.kill(leader)
        if isolate_ms is not None:
            for i in live:
                g.resume(i)
        # Wait for the first success of a call that started after the kill (the client
        # has recovered), and for a live replica to report itself leader of a newer
        # term (the election, as Info shows it: an upper bound by one Info round trip).
        fo_ms = election_ms = None
        elected = None  # the new leader, once Info shows it
        commit_ms = None  # its commit index first past every replica's before the kill
        while (fo_ms is None or election_ms is None) and time.monotonic() - t_kill <= 10:
            n = len(sub.ends)
            if fo_ms is None:
                fo_ms = failover_ms(
                    sub.starts[n_before:n], sub.ends[n_before:n], sub.oks[n_before:n], t_kill
                )
            if election_ms is None:
                for i in live:
                    x = g.info(i, timeout=0.2)
                    if x is not None and x.role == "leader" and x.term > term_before:
                        election_ms = round(1000 * (time.monotonic() - t_kill), 1)
                        elected = i
                        break
            if elected is not None and commit_ms is None:
                x = g.info(elected, timeout=0.2)
                if x is not None and x.commit_index > commit_before:
                    commit_ms = round(1000 * (time.monotonic() - t_kill), 1)
            if fo_ms is None or election_ms is None:
                time.sleep(0.001)
        traces = {
            str(i): election_trace(counters_before[i], election_counters(g.info(i, timeout=0.2)))
            for i in live
        }
        new_leader = g.leader()
        failovers.append(
            {
                "kill": k,
                "fault": "kill" if isolate_ms is None else "isolate-kill",
                "isolate_ms": isolate_ms,
                "killed": leader,
                "new_leader": new_leader,
                "t_kill_s": round(t_kill - t_start, 3),
                "t_kill_ns": t_kill_ns,
                "term_before": term_before,
                "term_after": g.info(new_leader).term if new_leader is not None else None,
                "failover_ms": fo_ms,
                "election_ms": election_ms,
                "new_leader_commit_ms": commit_ms,
                "positions_before": pos_before,
                "client_timeline": client_timeline(sub, t_kill, fo_ms),
                "survivors": traces,
                "rss_mb": g.rss_mb(),
            }
        )
        restart_s = restart_after * rng.uniform(0.5, 1.5) if rng else restart_after
        failovers[-1]["restart_after_s"] = round(restart_s, 3)
        time.sleep(restart_s)
        t_restart = time.monotonic()
        g.start(leader)
        ready, reach = reachable_ms(g, client, leader, t_restart)
        failovers[-1]["restart_ready_ms"] = ready
        failovers[-1]["client_reachable_ms"] = reach
        failovers[-1]["rejoin_ms"] = rejoin_ms(g, leader, new_leader) if wait_rejoin else None
        gap_s = gap * rng.uniform(0.5, 1.5) if rng else gap
        failovers[-1]["gap_after_s"] = round(gap_s, 3)
        saved = save_due(failovers, saved, batch, partial_out, fsync, raft_transport, final=False)
        time.sleep(gap_s)
    save_due(failovers, saved, batch, partial_out, fsync, raft_transport, final=True)
    time.sleep(1.0)
    sub.stop.set()
    sub.join(timeout=10)
    # Wait for every replica to converge on the leader's commit index (catch-up).
    t_conv = time.monotonic()
    converged = False
    while time.monotonic() - t_conv < 30:
        infos = [g.info(i) for i in range(replicas)]
        if all(x is not None for x in infos) and len({x.commit_index for x in infos}) == 1:
            converged = True
            break
        time.sleep(0.02)
    catchup_s = round(time.monotonic() - t_conv, 3)
    snapshots = [snapshot_stats(g.info(i)) for i in range(replicas)]
    rss_end = g.rss_mb()
    time.sleep(0.3)  # applied entries reach the log files (flushed every 200 ms)
    g.stop_all()
    load_after = load_avg()
    machine_after = machine_state()
    check = verify(
        root,
        replicas,
        sub.acked,
        build / "src" / "replay" / "replay",
        symbols,
        ack_order=client_kind != "binary",  # Submitter: one call in flight
    )
    for a in check["anomalies"]:
        a["client_attempts"] = [
            [kind, round(t0 - t_start, 3), round(t1 - t_start, 3), r, out]
            for kind, t0, t1, r, out in sub.attempts.get(a["order_id"], [])
        ]
    kills = [
        (
            f["t_kill_s"],
            f"kill {f['kill']} of replica {f['killed']} (failover {f['failover_ms']} ms)",
        )
        for f in failovers
        if "t_kill_s" in f
    ]
    for line in describe_anomalies(check, sub.attempts, kills, t_start):
        print(line, flush=True)
    passes = (
        {str(i): slow_passes(root / f"r{i}" / "stderr.log") for i in range(replicas)}
        if slow_pass_ms
        else None
    )
    if passes is not None:
        for f in failovers:
            if "t_kill_ns" in f:
                f["slow_passes"] = passes_for_kill(
                    passes, f["killed"], f["t_kill_ns"], f.get("failover_ms")
                )
    disk = disk_mb(root, replicas)
    fos = [f["failover_ms"] for f in failovers if f.get("failover_ms") is not None]
    return {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "cpu_model": machine.cpu_model(),  # runners differ; readme-check compares by it
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": load_after,
        "machine_before": machine_before,
        "machine_after": machine_after,
        "wall_s": round(time.monotonic() - t_start, 1),
        "replicas": replicas,
        "kills": kills,
        "client": client_kind,
        "raft_transport": raft_transport,
        "raft_files": raft_files,
        "seed": seed,
        "faults": faults,
        "isolate_ms_range": list(ISOLATE_MS) if faults == "mixed" else None,
        "binary_client": (
            {
                "definition": (
                    "acks are New answers with events (Accepted, or Rejected DuplicateOrder for "
                    "a resent id); Timeout, NotLeader and requests in flight on a dropped "
                    "connection are counted apart and resent with the same id; ids unanswered "
                    "5 s after their first send are abandoned (outcome unknown)"
                ),
                "rate": binary_rate,
                "window": binary_window,
                "commit_timeout_ms": binary_commit_timeout_ms or 2000,
                **sub.counts,
                "abandoned_ids_first": sub.abandoned_ids[:20],
            }
            if client_kind == "binary"
            else None
        ),
        "kill_detail_definition": (
            "per kill: failover and election ms, and per survivor what it did from just "
            "before the kill to just after the election (chaos.election_trace)"
        ),
        "kill_detail": [
            {
                k: f.get(k)
                for k in (
                    "kill",
                    "fault",
                    "isolate_ms",
                    "killed",
                    "new_leader",
                    "failover_ms",
                    "election_ms",
                    "survivors",
                    *(("slow_passes",) if passes is not None else ()),
                )
            }
            for f in failovers
            if "t_kill_s" in f
        ],
        "tick_ms": tick_ms,
        "fsync": fsync,
        "slow_pass_ms": slow_pass_ms,
        "slow_pass_definition": (
            f"{SLOW_PASS_ENV} (raft/slow_pass.h): a replica logs a Raft loop pass when its "
            "wake past the due tick (late_us) plus the pass (pass_us) reach the threshold, "
            "split into its parts (other_us: the pass outside them), with thread CPU and "
            f"context switches; kill_detail keeps each survivor's that woke from "
            f"{SLOW_PASS_BEFORE_MS} ms before the kill to its failover (t_ms from the kill)"
        )
        if slow_pass_ms
        else None,
        "slow_pass_counts": {r: len(ps) for r, ps in passes.items()}
        if passes is not None
        else None,
        "election_timeout_ms": [tick_ms * t for t in ELECTION_TIMEOUT_TICKS],
        "failover_definition": "kill to first success of a call started after the kill",
        "election_definition": (
            "kill to the first Info in which a live replica reports itself leader of a newer term"
        ),
        "election_ms": summary([f.get("election_ms") for f in failovers]),
        "client_reachable_definition": (
            "restart of the killed replica to the first Info answered over the client's own "
            "channel to it (the channel that failed while it was down); restart_ready_ms is "
            "the same over a new channel, so the difference is the client's reconnect backoff"
        ),
        "restart_ready_ms": summary([f.get("restart_ready_ms") for f in failovers]),
        "client_reachable_ms": summary([f.get("client_reachable_ms") for f in failovers]),
        "client_backoff_ms": summary(
            [
                f["client_reachable_ms"] - f["restart_ready_ms"]
                for f in failovers
                if f.get("client_reachable_ms") is not None
                and f.get("restart_ready_ms") is not None
            ]
        ),
        "client_channel_options": dict(sdk_client.CHANNEL_OPTIONS),
        "next_kill_waits_for_rejoin": wait_rejoin,
        "rejoin_ms": summary([f.get("rejoin_ms") for f in failovers]),
        "extra_elections": extra_elections(failovers),
        "stop_sigkill": g.stop_sigkill,
        "flow": (
            f"limit orders of qty 1 at 96..104 on both sides of {symbols} symbols (order_for); "
            f"each acknowledged order cancelled {CANCEL_LAG} acknowledgements later"
        ),
        "client_ok": len(sub.acked),
        "client_cancels": sub.cancels,
        "client_failed_calls": sub.failed,
        "sdk_retries": client.retries,
        "sdk_redirects": client.redirects,
        "ids_with_retried_or_failed_calls": len(sub.attempts),
        "attempts_not_kept": sub.attempts_dropped,
        "failover_ms": {
            "n": len(fos),
            "min": round(min(fos), 1) if fos else None,
            "median": round(statistics.median(fos), 1) if fos else None,
            "p90": round(sorted(fos)[int(0.9 * (len(fos) - 1))], 1) if fos else None,
            "max": round(max(fos), 1) if fos else None,
        },
        "converged_after_run": converged,
        "catchup_s": catchup_s,
        "snapshot_every": snapshot_every,
        "snapshots": snapshots,
        "replica_rss_mb": {
            "max_at_any_kill": max(
                (
                    max(x for x in f["rss_mb"] if x is not None)
                    for f in failovers
                    if f.get("rss_mb")
                ),
                default=None,
            ),
            "peak_per_replica": [
                max(
                    (
                        f["rss_mb"][i]
                        for f in failovers
                        if f.get("rss_mb") and f["rss_mb"][i] is not None
                    ),
                    default=None,
                )
                for i in range(replicas)
            ],
            "at_end": rss_end,
        },
        "replica_disk_mb": disk,
        "failovers": failovers,
        "check": check,
    }


def failed(c: dict) -> bool:
    """The run's exit status: True (exit 1) when any check failed."""
    return bool(
        c["lost_acknowledged"]
        or c["duplicate_accepts"]
        or c.get("reordered_acknowledged")
        or not c["inputs_identical_across_replicas"]
        or not c["events_identical_across_replicas"]
        or c["logs_replay_identically"] is False
        or c["history_gaps"]["inputs"]
        or c["history_gaps"]["events"]
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", default="../../build")
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--kills", type=int, default=20)
    ap.add_argument("--seconds-between", type=float, default=1.0)
    ap.add_argument("--restart-after", type=float, default=0.5)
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
        "--snapshot-every",
        type=int,
        default=None,
        help="replica flag: snapshot and compact every N applied entries (server default if unset)",
    )
    ap.add_argument(
        "--client",
        choices=("grpc", "binary"),
        default="grpc",
        help="grpc: SDK Submit, one call at a time; binary: pipelined EBO1 on --binary-port",
    )
    ap.add_argument("--binary-rate", type=float, default=2000.0, help="binary: new calls/s")
    ap.add_argument("--binary-window", type=int, default=64, help="binary: requests in flight")
    ap.add_argument(
        "--binary-commit-timeout-ms",
        type=int,
        default=None,
        help="binary: the replicas' --binary-commit-timeout-ms (server default 2000)",
    )
    ap.add_argument(
        "--seed",
        type=int,
        default=None,
        help="draw each gap and restart delay from 0.5x..1.5x of its flag with this seed",
    )
    ap.add_argument(
        "--faults",
        choices=("kill", "mixed"),
        default="kill",
        help="mixed: half the failures (seeded) pause every follower 100..300 ms first",
    )
    ap.add_argument("--logs", default=None)
    ap.add_argument(
        "--slow-pass-ms",
        type=float,
        default=None,
        help=f"set {SLOW_PASS_ENV} on the replicas; kill_detail gets each survivor's slow passes",
    )
    ap.add_argument("--out", default=None)
    ap.add_argument(
        "--batch",
        type=int,
        default=BATCH,
        help="kills per saved batch (CHAOS_BATCH line, partial --out file)",
    )
    ap.add_argument(
        "--no-wait-rejoin",
        action="store_true",
        help="kill again after --seconds-between even if the restarted replica is catching up",
    )
    a = ap.parse_args(argv)
    import tempfile

    root = Path(a.logs) if a.logs else Path(tempfile.mkdtemp(prefix="chaos-"))
    res = run(
        Path(a.build).resolve(),
        a.replicas,
        a.kills,
        a.seconds_between,
        a.restart_after,
        a.symbols,
        root,
        a.tick_ms,
        "async" if a.fsync_async else a.fsync,
        not a.no_wait_rejoin,
        a.snapshot_every,
        a.client,
        a.binary_rate,
        a.binary_window,
        a.binary_commit_timeout_ms,
        a.seed,
        a.faults,
        a.raft_transport,
        partial_out=Path(a.out) if a.out else None,
        batch=a.batch,
        slow_pass_ms=a.slow_pass_ms,
        raft_files=a.raft_files,
    )
    print(json.dumps({k: v for k, v in res.items() if k != "failovers"}, indent=1))
    if a.out:
        Path(a.out).write_text(json.dumps(res, indent=1))
    return 1 if failed(res["check"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
