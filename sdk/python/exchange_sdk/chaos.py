"""Chaos harness for the replicated sequencer: kill the leader repeatedly while a
client keeps submitting, then prove nothing acknowledged was lost, nothing was
applied twice, and every replica's log is byte-identical.

    uv run chaos --build ../../build --replicas 3 --kills 20 --seconds-between 1.0 \
        --out ../../bench/results/chaos-<ts>.json

Per failure the harness records the client-observed failover time: from SIGKILL
of the leader to the first successful Submit on the new leader. The killed
replica is restarted after `--restart-after` seconds and must catch up. At the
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
import signal
import socket
import statistics
import struct
import subprocess
import threading
import time
from pathlib import Path

import grpc

from exchange_sdk.client import BUY, SELL, ExchangeClient
from exchange_sdk.machine import machine_state
from exchange_sdk.pb import exchange_pb2 as pb
from exchange_sdk.pb import exchange_pb2_grpc as rpc
from exchange_sdk.wire import ACCEPTED, EVT, R_DUPLICATE, REJECTED, iter_events, iter_messages


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def load_avg() -> float | None:
    with contextlib.suppress(OSError):
        return round(os.getloadavg()[0], 1)
    return None


class Group:
    """N replica processes of shard 0 with per-replica log dirs."""

    def __init__(
        self,
        server: Path,
        n: int,
        symbols: int,
        root: Path,
        tick_ms: int,
        fsync: bool,
        snapshot_every: int | None = None,
    ):
        self.server, self.n, self.symbols, self.root = server, n, symbols, root
        self.tick_ms, self.fsync, self.snapshot_every = tick_ms, fsync, snapshot_every
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.procs: list[subprocess.Popen | None] = [None] * n
        self.stubs = [rpc.ExchangeStub(grpc.insecure_channel(a)) for a in self.addrs]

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
        ]
        if self.fsync:
            cmd.append("--raft-fsync")
        if self.snapshot_every is not None:
            cmd += ["--snapshot-every", str(self.snapshot_every)]
        with open(d / "stderr.log", "ab") as err:
            self.procs[i] = subprocess.Popen(cmd, stderr=err)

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

    def stop_all(self) -> None:
        for p in self.procs:
            if p is not None:
                p.send_signal(signal.SIGTERM)
        for i, p in enumerate(self.procs):
            if p is not None:
                p.wait(timeout=10)
                self.procs[i] = None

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


class Submitter(threading.Thread):
    """Keeps submitting orders through the SDK; records acknowledged ids and failures."""

    def __init__(self, client: ExchangeClient, symbols: int):
        super().__init__(daemon=True)
        self.client, self.symbols = client, symbols
        self.acked: list[int] = []
        self.failed = 0
        self.ok_times: list[float] = []  # monotonic time of each success
        # Every call, successful or not: start, end, success (for failover_ms).
        self.starts: list[float] = []
        self.ends: list[float] = []
        self.oks: list[bool] = []
        self.stop = threading.Event()
        self._k = 0

    def run(self) -> None:
        while not self.stop.is_set():
            self._k += 1
            sym = self._k % self.symbols
            side = BUY if self._k % 2 else SELL
            price = 100 + (self._k % 9) - 4
            t0 = time.monotonic()
            try:
                evs = self.client.new(sym, side, 1, price)
            except grpc.RpcError:
                self.failed += 1
                self._record(t0, False)
                continue
            if evs:
                self.acked.append(evs[0].id1)
                self.ok_times.append(time.monotonic())
            self._record(t0, bool(evs))

    def _record(self, t0: float, ok: bool) -> None:
        # Appended in this order so a reader that sees n ends also sees n starts.
        self.starts.append(t0)
        self.oks.append(ok)
        self.ends.append(time.monotonic())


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


def verify(root: Path, n: int, acked: list[int], replay: Path | None, symbols: int) -> dict:
    """Check the logs. The reference is the longest full-history input log; a replica
    stopped while still catching up is reported as lagging, not as divergence, if its
    log is a prefix. A replica that installed a snapshot holds a segment of the
    history starting at its logs.base; that segment must match the reference there."""
    bases = [log_base(root / f"r{i}") for i in range(n)]
    inputs, events = [], []
    for i in range(n):
        d = root / f"r{i}"
        inputs.append([m.order_id for m in iter_messages((d / "input.bin").read_bytes())])
        events.append((d / "events.bin").read_bytes())
    full = [i for i in range(n) if bases[i] == (0, 0)]
    if not full:
        raise SystemExit("no replica holds the full history (all installed snapshots)")
    ref_i = max(full, key=lambda i: len(inputs[i]))
    ref, ref_events = inputs[ref_i], events[ref_i]

    def inside(i: int) -> bool:
        bm, be = bases[i]
        return (
            ref[bm : bm + len(inputs[i])] == inputs[i]
            and ref_events[be * EVT.size : be * EVT.size + len(events[i])] == events[i]
        )

    def complete(i: int) -> bool:
        return inside(i) and bases[i][0] + len(inputs[i]) == len(ref)

    lagging = [i for i in range(n) if bases[i][0] + len(inputs[i]) < len(ref)]
    seen = set(ref)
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
    dup_accepts = sum(1 for v in accepted.values() if v > 1)
    replayed = None
    for i in full:  # a segment cannot be replayed without the state before it
        d = root / f"r{i}"
        if replay is not None and replay.is_file():
            subprocess.run(
                [
                    str(replay),
                    str(d / "input.bin"),
                    "--symbols",
                    str(symbols),
                    "--out",
                    str(d / "re.bin"),
                ],
                check=True,
                capture_output=True,
            )
            ok = (d / "re.bin").read_bytes() == events[i]
            replayed = ok if replayed is None else (replayed and ok)
    return {
        "applied_messages": len(ref),
        "acknowledged": len(acked),
        "lost_acknowledged": len(lost),
        "retried_duplicate_rejects": dup_rejects,
        "duplicate_accepts": dup_accepts,
        "inputs_prefix_consistent": all(inside(i) for i in range(n)),
        "inputs_identical_across_replicas": all(complete(i) for i in range(n)),
        "lagging_replicas": lagging,
        "events_identical_across_replicas": all(complete(i) for i in range(n)),
        "partial_history_replicas": [i for i in range(n) if i not in full],
        "logs_replay_identically": replayed,
    }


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
) -> dict:
    server = build / "src" / "server" / "exchange_server"
    if not server.is_file():
        raise SystemExit(f"missing {server}; build with -DEXCHANGE_BUILD_GRPC=ON")
    t_start = time.monotonic()
    g = Group(server, replicas, symbols, root, tick_ms, fsync, snapshot_every)
    g.start_all()
    first = g.leader()
    if first is None:
        g.stop_all()
        raise SystemExit("no leader elected")
    client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=5.0)
    sub = Submitter(client, symbols)
    load_before = load_avg()
    machine_before = machine_state()
    sub.start()
    time.sleep(gap)
    failovers = []
    for k in range(kills):
        leader = g.leader()
        if leader is None:
            failovers.append({"kill": k, "error": "no leader before kill"})
            break
        term_before = g.info(leader).term
        n_before = len(sub.ends)
        t_kill = time.monotonic()
        g.kill(leader)
        # Wait for the first success of a call that started after the kill.
        fo_ms = None
        while fo_ms is None and time.monotonic() - t_kill <= 10:
            n = len(sub.ends)
            fo_ms = failover_ms(
                sub.starts[n_before:n], sub.ends[n_before:n], sub.oks[n_before:n], t_kill
            )
            if fo_ms is None:
                time.sleep(0.001)
        new_leader = g.leader()
        failovers.append(
            {
                "kill": k,
                "killed": leader,
                "new_leader": new_leader,
                "term_before": term_before,
                "term_after": g.info(new_leader).term if new_leader is not None else None,
                "failover_ms": fo_ms,
                "rss_mb": g.rss_mb(),
            }
        )
        time.sleep(restart_after)
        g.start(leader)
        failovers[-1]["rejoin_ms"] = rejoin_ms(g, leader, new_leader) if wait_rejoin else None
        time.sleep(gap)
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
    check = verify(root, replicas, sub.acked, build / "src" / "replay" / "replay", symbols)
    fos = [f["failover_ms"] for f in failovers if f.get("failover_ms") is not None]
    return {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": load_after,
        "machine_before": machine_before,
        "machine_after": machine_after,
        "wall_s": round(time.monotonic() - t_start, 1),
        "replicas": replicas,
        "kills": kills,
        "tick_ms": tick_ms,
        "fsync": fsync,
        "election_timeout_ms": [tick_ms * 10, tick_ms * 20],
        "failover_definition": "kill to first success of a call started after the kill",
        "next_kill_waits_for_rejoin": wait_rejoin,
        "rejoin_ms": summary([f.get("rejoin_ms") for f in failovers]),
        "extra_elections": extra_elections(failovers),
        "client_ok": len(sub.acked),
        "client_failed_calls": sub.failed,
        "sdk_retries": client.retries,
        "sdk_redirects": client.redirects,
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
            "at_end": rss_end,
        },
        "failovers": failovers,
        "check": check,
    }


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
        "--snapshot-every",
        type=int,
        default=None,
        help="replica flag: snapshot and compact every N applied entries (server default if unset)",
    )
    ap.add_argument("--logs", default=None)
    ap.add_argument("--out", default=None)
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
        a.fsync,
        not a.no_wait_rejoin,
        a.snapshot_every,
    )
    print(json.dumps({k: v for k, v in res.items() if k != "failovers"}, indent=1))
    if a.out:
        Path(a.out).write_text(json.dumps(res, indent=1))
    c = res["check"]
    bad = (
        c["lost_acknowledged"]
        or c["duplicate_accepts"]
        or not c["inputs_identical_across_replicas"]
        or not c["events_identical_across_replicas"]
        or c["logs_replay_identically"] is False
    )
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
