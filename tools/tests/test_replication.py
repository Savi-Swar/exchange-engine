"""Replicated shard (3 replicas, Raft): leader election, follower redirect, identical logs,
leader kill with no lost acknowledged order, restarted replica catches up.

Skipped unless the gRPC build exists. The long-running chaos harness is `uv run chaos`
in sdk/python; this is its CI-sized cousin.
"""

from __future__ import annotations

import os
import signal
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path

import grpc
import pytest

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
REPLAY = BUILD / "src" / "replay" / "replay"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# A channel whose connects failed while its replica was down waits out gRPC's
# reconnect backoff (1 s, x1.6 per attempt, to 120 s) before it tries again: after
# 25 s down it answered 13.7 s after the restarted replica was listening, past
# wait_converged's 15 s under a loaded machine. A client that follows failovers
# caps the backoff; so do the tests.
RECONNECT = [("grpc.initial_reconnect_backoff_ms", 100), ("grpc.max_reconnect_backoff_ms", 1000)]
RECORD = 48  # bytes per input message and per event in input.bin / events.bin
FRESH = [("grpc.use_local_subchannel_pool", 1)]


class Cluster:
    def __init__(self, root: Path, n: int = 3, extra: list[str] | None = None):
        self.root, self.n, self.extra = root, n, extra or []
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.procs: list[subprocess.Popen | None] = [None] * n
        self.stubs = [rpc.ExchangeStub(grpc.insecure_channel(a, RECONNECT)) for a in self.addrs]

    def start(self, i: int) -> None:
        d = self.root / f"r{i}"
        d.mkdir(exist_ok=True)
        self.procs[i] = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.ports[i]),
                "--shard",
                "0",
                "--shards",
                "1",
                "--symbols",
                "2",
                "--log-dir",
                str(d),
                "--replicas",
                ",".join(self.addrs),
                "--replica-id",
                str(i),
                *self.extra,
            ],
            stderr=(d / "stderr.log").open("ab"),  # kept for failure messages (tail)
        )

    def info(self, i: int):
        try:
            return self.stubs[i].Info(pb.InfoRequest(), timeout=0.3)
        except grpc.RpcError:
            return None

    def leader(self, timeout: float = 5.0) -> int:
        end = time.time() + timeout
        while time.time() < end:
            infos = [self.info(i) for i in range(self.n)]
            ls = [i for i, x in enumerate(infos) if x is not None and x.role == "leader"]
            if len(ls) == 1:
                return ls[0]
            time.sleep(0.01)
        raise AssertionError(f"no single leader\n{self.diagnose()}")

    def kill(self, i: int) -> None:
        self.procs[i].send_signal(signal.SIGKILL)
        self.procs[i].wait()
        self.procs[i] = None

    def stop(self) -> None:
        for p in self.procs:
            if p is not None:
                p.send_signal(signal.SIGTERM)
        for p in self.procs:
            if p is not None:
                p.wait(timeout=10)

    def wait_converged(self, timeout: float = 10.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            infos = [self.info(i) for i in range(self.n)]
            if all(x is not None for x in infos) and len({x.commit_index for x in infos}) == 1:
                time.sleep(0.3)  # log flush interval
                return
            time.sleep(0.02)
        infos = [self.info(i) for i in range(self.n)]
        state = [None if x is None else (x.role, x.commit_index, x.snapshot_index) for x in infos]
        raise AssertionError(
            f"replicas did not converge: (role, commit, snapshot) {state}\n{self.diagnose()}"
        )

    def diagnose(self) -> str:
        """Each replica's exit status (None = running) and the end of its stderr."""
        out = []
        for i in range(self.n):
            p = self.procs[i]
            rc = "stopped by the test" if p is None else p.poll()
            f = self.root / f"r{i}" / "stderr.log"
            tail = f.read_text(errors="replace").splitlines()[-4:] if f.exists() else []
            out.append(f"r{i}: exit {rc}; stderr tail {tail}")
            # The same Info over a new channel: answers here and not above means the
            # test's own channel is the one not reconnecting (backoff), not the replica.
            # Its own subchannel pool: by default gRPC shares subchannels between
            # channels with the same target and arguments, backoff state included.
            try:
                with grpc.insecure_channel(self.addrs[i], FRESH) as ch:
                    x = rpc.ExchangeStub(ch).Info(pb.InfoRequest(), timeout=2.0)
                out.append(f"r{i}: new channel: {x.role} commit {x.commit_index}")
            except grpc.RpcError as e:
                out.append(f"r{i}: new channel: {e.code().name}")
        return "\n".join(out)

    def logs(self, name: str) -> list[bytes]:
        return [(self.root / f"r{i}" / name).read_bytes() for i in range(self.n)]

    def committed_logs_agree(self, timeout: float = 10.0) -> None:
        """Live replicas agree byte for byte on every log record all of them applied.

        Once commit indexes agree, the records every replica has applied (the least
        Info.messages and Info.events among them) must be on disk in each replica's
        input.bin and events.bin, identical across replicas. A replica that applied
        more may hold more. A server flushes its logs every 200 ms from a sleeping
        loop, so a file may trail what its replica applied: that is waited for, up to
        `timeout`, and a stuck flush fails as such, never as a divergence. Any
        difference inside the common applied range is a divergence of the replicated
        log and fails naming the first differing record."""
        end = time.time() + timeout
        while True:
            infos = [self.info(i) for i in range(self.n)]
            if all(x is not None for x in infos) and len({x.commit_index for x in infos}) == 1:
                break
            if time.time() > end:
                st = [None if x is None else x.commit_index for x in infos]
                raise AssertionError(f"commit indexes never agreed: {st}\n{self.explain()}")
            time.sleep(0.02)
        for name, field in (("input.bin", "messages"), ("events.bin", "events")):
            applied = [getattr(x, field) for x in infos]
            common = min(applied)
            n = common * RECORD
            paths = [self.root / f"r{i}" / name for i in range(self.n)]
            while True:
                on_disk = [p.stat().st_size // RECORD if p.exists() else 0 for p in paths]
                if min(on_disk) >= common:
                    break
                if time.time() > end:
                    st = [
                        f"r{i}: {d} on disk of {a} applied"
                        for i, (d, a) in enumerate(zip(on_disk, applied, strict=True))
                    ]
                    raise AssertionError(f"{name} flush stuck: {st}\n{self.explain()}")
                time.sleep(0.02)
            heads = [b[:n] for b in self.logs(name)]
            if len(set(heads)) == 1:
                continue
            off = next(
                o for o in range(0, n, RECORD) if len({h[o : o + RECORD] for h in heads}) != 1
            )
            recs = [f"r{i}: {h[off : off + RECORD].hex()}" for i, h in enumerate(heads)]
            raise AssertionError(
                f"{name} DIVERGES at record {off // RECORD} of {common} applied by all "
                f"(applied {applied}, on disk {on_disk}):\n"
                + "\n".join(recs)
                + "\n"
                + self.explain()
            )

    def explain(self, commits: list[int] | None = None, n: int = 6) -> str:
        """What a log-compare failure needs to be read from CI output alone: each
        replica's commit index (`commits`, read before a stop, else asked live), its
        input/event record counts and the last `n` raft.log entries (index, term,
        payload head), then raft.log classified against the least commit index:
        identical, a tail only some replicas hold, a CONFLICT past it (legal: an
        uncommitted entry a later leader replaced) or a CONFLICT at or below it
        (UNSAFE), and input.bin/events.bin as same, prefix or diverging."""
        if commits is None:
            infos = [self.info(i) for i in range(self.n)]
            commits = [None if x is None else x.commit_index for x in infos]
        out = [f"commit indexes {commits}"]
        logs = []
        for i in range(self.n):
            d = self.root / f"r{i}"
            sizes = [
                (d / f).stat().st_size // RECORD if (d / f).exists() else None
                for f in ("input.bin", "events.bin")
            ]
            base, e = raft_entries(d / "raft.log") if (d / "raft.log").exists() else (0, [])
            logs.append((base, e))
            last = [
                f"({base + j + 1}, t{t}, {pl[:24].hex() or 'no-op'})"
                for j, (t, pl) in list(enumerate(e))[-n:]
            ]
            out.append(
                f"r{i}: input {sizes[0]} events {sizes[1]} records; raft.log base {base} "
                f"last {base + len(e)}: " + " ".join(last)
            )
        lo = max(b for b, _ in logs) + 1
        hi = min(b + len(e) for b, e in logs)
        top = max(b + len(e) for b, e in logs)
        idx = lo  # first index where the replicas holding it disagree
        while idx <= top and len({e[idx - b - 1] for b, e in logs if idx - b <= len(e)}) <= 1:
            idx += 1
        known = [x for x in commits if x is not None]
        m = min(known) if known else None
        if idx <= top and m is not None and idx <= m:
            kind = f"CONFLICT at index {idx}, at or below commit {m}: UNSAFE"
        elif idx <= top:
            kind = f"CONFLICT at index {idx}, past commit {m}: uncommitted, legal"
        elif m is not None and hi < m:
            kind = f"a replica ends at {hi}, below commit {m}: UNSAFE (committed entries lost)"
        elif hi == top:
            kind = "identical"
        else:
            kind = f"tail only some hold (past index {hi})"
        out.append(f"raft.log from index {lo}: {kind}")
        for i in range(self.n):
            err = self.root / f"r{i}" / "stderr.log"
            lines = err.read_text(errors="replace").splitlines()[-5:] if err.exists() else []
            out += [f"r{i} stderr: {x}" for x in lines]
        for name in ("input.bin", "events.bin"):
            blobs = [
                (self.root / f"r{i}" / name).read_bytes()
                if (self.root / f"r{i}" / name).exists()
                else b""
                for i in range(self.n)
            ]
            longest = max(blobs, key=len)
            if all(b == longest for b in blobs):
                out.append(f"{name}: same")
                continue
            if all(longest.startswith(b) for b in blobs):
                out.append(f"{name}: prefixes of the longest {[len(b) // RECORD for b in blobs]}")
                continue
            off = next(
                o
                for o in range(0, len(longest), RECORD)
                if len({b[o : o + RECORD] for b in blobs if len(b) > o}) > 1
            )
            out.append(f"{name}: DIVERGES at record {off // RECORD}")
        return "\n".join(out)

    def committed_raft_logs_agree(self, commits: list[int]) -> None:
        """Every raft.log holds the same entries up to the least of `commits` (commit
        indexes read from the replicas before they were stopped). Past that, logs may
        differ: an entry only some replicas hold, or a deposed leader's uncommitted
        entry where a later leader wrote another, is legal Raft until it is truncated."""
        upto = min(commits)
        logs = [raft_entries(self.root / f"r{i}" / "raft.log") for i in range(self.n)]

        def tails(at: int) -> str:
            out = []
            for i, (base, e) in enumerate(logs):
                lo = max(at - 2, base + 1)
                rows = [
                    f"({x}, term {e[x - base - 1][0]}, {e[x - base - 1][1][:24].hex()})"
                    for x in range(lo, min(base + len(e), at + 3) + 1)
                ]
                out.append(f"r{i} (base {base}, last {base + len(e)}): " + " ".join(rows))
            return "\n".join(out)

        for idx in range(max(base for base, _ in logs) + 1, upto + 1):
            got = []
            for i, (base, e) in enumerate(logs):
                if idx - base > len(e):
                    raise AssertionError(
                        f"raft.log r{i} lacks committed entry {idx} (commits {commits}):\n"
                        + tails(idx)
                        + "\n"
                        + self.explain(commits)
                    )
                got.append(e[idx - base - 1])
            if len(set(got)) != 1:
                raise AssertionError(
                    f"raft.log DIVERGES at committed index {idx} (commits {commits}):\n"
                    + tails(idx)
                    + "\n"
                    + self.explain(commits)
                )


def raft_entries(path: Path) -> tuple[int, list[tuple[int, bytes]]]:
    """raft.log as (base index, [(term, payload)]): records are term u64, len u32,
    crc u32, payload; a first record of term 0 and 16 bytes is the base header
    (index, term of the last entry a snapshot covers). Entry j has index base + j + 1.
    A torn tail is ignored."""
    b = path.read_bytes()
    out, o = [], 0
    while o + 16 <= len(b):
        term, n, _ = struct.unpack_from("<QII", b, o)
        if o + 16 + n > len(b):
            break
        out.append((term, b[o + 16 : o + 16 + n]))
        o += 16 + n
    base = 0
    if out and out[0][0] == 0 and len(out[0][1]) == 16:
        base = struct.unpack_from("<Q", out[0][1])[0]
        out = out[1:]
    return base, out


def submit(stub, k: int):
    return stub.Submit(
        pb.OrderRequest(kind=0, side=k % 2, symbol=k % 2, order_id=k, account=1, price=100, qty=1),
        timeout=1.0,
    ).events


ACCEPTED, REJECTED, CANCELLED = 0, 1, 3  # EventType
UNKNOWN_ORDER, DUPLICATE_ORDER = 1, 2  # RejectReason


def not_leader_hint(e: grpc.RpcError) -> str | None:
    """The leader hint of a follower's not-leader answer ("" if it knows none), or
    None if the error is not one. The server attaches `leader` to every not-leader
    UNAVAILABLE, so a request answered that way was almost always not entered. An
    UNAVAILABLE without it is the transport: refused before sending (safe), or
    dropped mid-request, when the request may have been applied. A client cannot
    tell those two apart, so it must treat both as maybe applied.

    Residual, not handled: a former leader that proposed the request, fell far
    behind and then installed a snapshot past the proposal's index answers
    not-leader with a hint (replica.h, the pending proposals at or below the
    image), though a new leader may have committed and applied the entry. A
    retry would then see DuplicateOrder or UnknownOrder and fail the test. It
    needs a leader to lose its seat and a whole snapshot interval while one
    request waits, so it is not modelled. (An entry a new leader commits that
    reaches the old leader as a log entry answers applied, so that path is
    fine.)"""
    if e.code() != grpc.StatusCode.UNAVAILABLE:
        return None
    md = dict(e.trailing_metadata() or ())
    return md.get("leader")


def submit_following_leader(c: Cluster, k: int, timeout: float = 5.0, trace: list | None = None):
    """What a client does: try replicas, follow the leader hint, until one answers.

    A Submit that timed out, or whose connection failed, may still have been
    applied. The retry reuses the id, so if the first attempt landed the retry is
    Rejected(DuplicateOrder): these orders never cross, so the first attempt's order
    is resting and its Accepted stands. The retry is then reported as accepted
    (events None), and the input log holds the id twice: count Accepted events, not
    input records, when checking for doubles.
    `trace` collects (replica, status, seconds) per failed attempt for the assertion
    message."""
    end = time.time() + timeout
    i, maybe_applied = 0, False
    while time.time() < end:
        t = time.time()
        try:
            ev = submit(c.stubs[i], k)
        except grpc.RpcError as e:
            if trace is not None:
                trace.append((i, e.code().name, round(time.time() - t, 3)))
            hint = not_leader_hint(e)
            if hint is None:  # timed out, or the connection failed: it may have landed
                maybe_applied = True
            i = (
                c.addrs.index(hint)
                if hint in c.addrs and c.addrs.index(hint) != i
                else (i + 1) % c.n
            )
            time.sleep(0.005)
            continue
        if maybe_applied and ev[0].type == REJECTED and ev[0].aux == DUPLICATE_ORDER:
            return i, None
        return i, ev
    raise AssertionError(f"no replica accepted order {k} within {timeout}s: {trace}")


def accepted_counts(events: bytes, event_type: int = ACCEPTED) -> dict[int, int]:
    """Events of one type (Accepted by default) per order id in an events.bin
    (48-byte Event records)."""
    n: dict[int, int] = {}
    for o in range(0, len(events), 48):
        if events[o] == event_type:
            k = int.from_bytes(events[o + 16 : o + 24], "little")
            n[k] = n.get(k, 0) + 1
    return n


def call_following_leader(c: Cluster, req, timeout: float = 5.0):
    """A cancel sent to whichever replica leads, retried only on UNAVAILABLE.

    A not-leader answer means the cancel was not entered, so the retry is safe. A
    connection failure may have applied it; the retry is then Rejected(UnknownOrder)
    and this returns None, and the caller checks the event log for exactly one
    Cancelled. DEADLINE_EXCEEDED is raised, not retried: a cancel that timed out may
    have applied, and the test would rather fail on a failover slower than the 1 s
    deadline than guess. Waiting out the first election (c.leader()) before the
    cancels keeps that to a real stall."""
    end = time.time() + timeout
    i, maybe_applied = c.leader(), False
    while True:
        try:
            ev = c.stubs[i].Submit(req, timeout=1.0).events
        except grpc.RpcError as e:
            hint = not_leader_hint(e)
            if e.code() != grpc.StatusCode.UNAVAILABLE or time.time() > end:
                raise
            if hint is None:
                maybe_applied = True
            i = c.addrs.index(hint) if hint in c.addrs else (i + 1) % c.n
            time.sleep(0.005)
            continue
        if maybe_applied and ev[0].type == REJECTED and ev[0].aux == UNKNOWN_ORDER:
            return None
        return ev


def test_the_committed_log_check_finds_a_divergence(tmp_path):
    """committed_logs_agree is the safety check on live replicas: one byte changed in
    one replica's applied range must fail it, naming the record."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        c.committed_logs_agree()
        f = tmp_path / "r1" / "input.bin"
        with f.open("r+b") as fh:  # flip a byte of record 3
            fh.seek(3 * RECORD + 9)
            b = fh.read(1)
            fh.seek(3 * RECORD + 9)
            fh.write(bytes([b[0] ^ 0xFF]))
        with pytest.raises(AssertionError, match="input.bin DIVERGES at record 3") as ei:
            c.committed_logs_agree()
        assert "input.bin: DIVERGES at record 3" in str(ei.value)  # the explain() part
        assert "raft.log from index 1: identical" in str(ei.value)
    finally:
        c.stop()


def test_the_committed_log_check_waits_for_a_trailing_file(tmp_path):
    """A replica's log file that trails what it applied (not yet flushed) is waited
    for, not reported: here one file is cut back two records and restored 0.5 s later."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        c.committed_logs_agree()
        f = tmp_path / "r2" / "input.bin"
        full = f.read_bytes()
        f.write_bytes(full[: len(full) - 2 * RECORD])
        # left trailing, it fails as a stuck flush naming the counts, not as a divergence
        with pytest.raises(AssertionError, match=r"input\.bin flush stuck: .*r2: \d+ on disk"):
            c.committed_logs_agree(timeout=0.3)

        def restore() -> None:
            time.sleep(0.5)
            f.write_bytes(full)

        t = threading.Thread(target=restore)
        t.start()
        t0 = time.time()
        c.committed_logs_agree()
        t.join()
        assert time.time() - t0 >= 0.4  # it did wait
    finally:
        c.stop()


def test_the_committed_raft_log_check_allows_only_an_uncommitted_tail(tmp_path):
    """An entry past the commit index on one replica passes; one byte changed in a
    committed entry fails, naming its index."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.info(i).commit_index for i in range(3)]
        c.stop()
        c.committed_raft_logs_agree(commits)
        assert ": identical\n" in c.explain(commits)
        f = tmp_path / "r1" / "raft.log"
        with f.open("ab") as out:  # an uncommitted no-op of a later term
            out.write(struct.pack("<QII", 99, 0, 0))
        c.committed_raft_logs_agree(commits)
        assert ": tail only some hold" in c.explain(commits)
        with (tmp_path / "r0" / "raft.log").open("ab") as out:  # another, same index
            out.write(struct.pack("<QII", 98, 0, 0))
        c.committed_raft_logs_agree(commits)
        assert f"past commit {min(commits)}: uncommitted, legal" in c.explain(commits)
        b = bytearray(f.read_bytes())
        base, e = raft_entries(f)
        at = sum(16 + len(p) for _, p in e[:3]) + (32 if base else 0) + 16 + 5
        b[at] ^= 0x01  # a payload byte of index base + 4
        f.write_bytes(bytes(b))
        with pytest.raises(
            AssertionError, match=f"raft.log DIVERGES at committed index {base + 4} "
        ) as ei:
            c.committed_raft_logs_agree(commits)
        assert f"CONFLICT at index {base + 4}, at or below commit" in str(ei.value)
        assert "UNSAFE" in str(ei.value)
    finally:
        c.stop()


def test_replicated_shard_survives_leader_kill(tmp_path):
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        follower = (leader + 1) % 3
        # A follower redirects. (A transport-level UNAVAILABLE while the channel is
        # still connecting carries no metadata; retry briefly until the venue answers.)
        hint = None
        end = time.time() + 3
        while hint is None and time.time() < end:
            with pytest.raises(grpc.RpcError) as ei:
                submit(c.stubs[follower], 1)
            assert ei.value.code() == grpc.StatusCode.UNAVAILABLE
            # '' = the follower has not heard from a leader yet: same as no hint
            hint = dict(ei.value.trailing_metadata()).get("leader") or None
            if hint is None:
                time.sleep(0.05)
        assert hint == c.addrs[leader]

        # Leadership can move on a loaded machine (CI); follow it, as a client would.
        acked = []
        for k in range(1, 201):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
            acked.append(k)
        c.wait_converged()
        c.committed_logs_agree()  # live replicas: compare what all have applied
        leader = c.leader()  # the replica to kill is whichever leads now

        c.kill(leader)
        t0 = time.time()
        trace: list = []
        new_leader, _ = submit_following_leader(c, 1001, trace=trace)
        first_ok = time.time() - t0
        acked.append(1001)
        assert new_leader != leader
        assert first_ok < 2.0, f"failover took {first_ok:.3f}s; failed attempts {trace}"
        for k in range(1002, 1200):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
            acked.append(k)

        c.start(leader)  # restart the killed replica: must catch up from its Raft log + leader
        for k2 in range(5000, 5100):
            submit_following_leader(c, k2)
            acked.append(k2)
        c.wait_converged()
        commits = [c.info(i).commit_index for i in range(3)]
        c.stop()
        inputs = c.logs("input.bin")
        events = c.logs("events.bin")
        assert len(set(inputs)) == 1, "input logs differ across replicas\n" + c.explain(commits)
        assert len(set(events)) == 1, "event logs differ across replicas\n" + c.explain(commits)
        ids = [
            int.from_bytes(inputs[0][o + 8 : o + 16], "little")
            for o in range(0, len(inputs[0]), 48)
        ]
        assert set(acked) <= set(ids), "an acknowledged order is missing from the log"
        accepted = accepted_counts(events[0])
        assert all(accepted.get(k) == 1 for k in acked), "an order missing or applied twice"
        assert max(accepted.values()) == 1
        if REPLAY.is_file():
            out = tmp_path / "re.bin"
            subprocess.run(
                [
                    str(REPLAY),
                    str(tmp_path / "r0" / "input.bin"),
                    "--symbols",
                    "2",
                    "--out",
                    str(out),
                ],
                check=True,
                capture_output=True,
            )
            assert out.read_bytes() == events[0]
    finally:
        c.stop()


def test_restarted_follower_does_not_bump_the_term(tmp_path):
    """Pre-vote: a follower that comes back after a crash times out before it hears
    the leader (its gRPC channels are still connecting), but it may only campaign
    after a quorum grants it a pre-vote, which the leader's live followers refuse.
    So the leader keeps its term and its seat."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 51):
            submit(c.stubs[leader], k)
        c.wait_converged()
        term = c.info(leader).term
        for round_ in range(3):
            follower = (leader + 1 + round_ % 2) % 3
            c.kill(follower)
            time.sleep(0.3)  # 60 ticks: the follower would have timed out several times
            c.start(follower)
            for k in range(100 * (round_ + 1), 100 * (round_ + 1) + 20):
                _, ev = submit_following_leader(c, k)
                assert ev is None or ev[0].type == ACCEPTED, ev
            c.wait_converged()
            infos = [c.info(i) for i in range(3)]
            assert all(x is not None for x in infos)
            seen = [(x.role, x.term) for x in infos]
            assert c.leader() == leader, f"restart {round_} moved the leader from {leader}: {seen}"
            assert {x.term for x in infos} == {term}, (
                f"restart {round_} bumped the term: {[x.term for x in infos]} vs {term}"
            )
    finally:
        c.stop()


def test_torn_raft_log_tail_survives_two_restarts(tmp_path):
    """A crash mid-append leaves a torn last record in raft.log. Recovery must drop it
    and cut it off the file; appending behind it loses everything written after the
    first restart when the replica restarts again."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 41):
            submit_following_leader(c, k)
        c.wait_converged()
        follower = (c.leader() + 1) % 3
        c.kill(follower)
        log = tmp_path / f"r{follower}" / "raft.log"
        with log.open("ab") as f:  # a record header promising 64 bytes, then 5
            f.write((99).to_bytes(8, "little") + (64).to_bytes(4, "little") + b"torn!")
        c.start(follower)  # restart 1: drops and truncates the torn tail
        for k in range(100, 140):
            submit_following_leader(c, k)
        c.wait_converged()
        c.kill(follower)
        c.start(follower)  # restart 2: must read back everything appended after restart 1
        for k in range(200, 220):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.info(i).commit_index for i in range(3)]
        c.stop()
        assert len(set(c.logs("input.bin"))) == 1, "input logs differ\n" + c.explain(commits)
        assert len(set(c.logs("events.bin"))) == 1, "event logs differ\n" + c.explain(commits)
        # Not the whole files: an election while the replicas shut down can leave an
        # entry (a new leader's no-op) on some of them only. Committed entries must match.
        c.committed_raft_logs_agree(commits)
    finally:
        c.stop()


def test_corrupt_raft_log_refuses_to_start(tmp_path):
    """A record failing its checksum with good records after it is corruption, not a torn
    write: the replica exits (code 3) instead of dropping entries a quorum may have
    counted, and the other two keep serving."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 31):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        follower = (leader + 1) % 3
        c.kill(follower)
        log = tmp_path / f"r{follower}" / "raft.log"
        data = bytearray(log.read_bytes())
        data[16 + 1] ^= 0x01  # first record's payload (or its first byte if empty)
        data[2] ^= 0x01  # and its term, so even an empty no-op record fails
        log.write_bytes(bytes(data))
        c.start(follower)
        assert c.procs[follower].wait(timeout=10) == 3
        c.procs[follower] = None
        for k in range(100, 120):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
    finally:
        c.stop()


def log_base(d: Path) -> tuple[int, int]:
    p = d / "logs.base"
    return struct.unpack("<QQ", p.read_bytes()[:16]) if p.is_file() else (0, 0)


def test_snapshots_compact_install_and_restore(tmp_path):
    """--snapshot-every 40: every replica compacts its Raft log into a state image.
    A follower that is down while the leader compacts past it gets the image
    (InstallSnapshot), restores the books from it, and from then on applies the
    same entries with the same results: its log segment (starting at logs.base)
    matches the leader's logs at that offset. A full restart then restores every
    replica from its own image and replays only the entries after it, keeping the
    log files byte for byte."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "40", "--keep-history"])
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        # symbol k % 2 with side k % 2: buys rest on symbol 0, sells on symbol 1,
        # so the books (and the image) grow; cancels below exercise the restored ids.
        # Leadership can move on a loaded machine (CI run 47419423000 failed here
        # with "not leader"); follow it, as a client would.
        for k in range(1, 201):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        infos = [c.info(i) for i in range(3)]
        assert all(x.snapshots_taken >= 1 and x.snapshot_index > 0 for x in infos), infos
        follower = (leader + 1) % 3
        behind = c.info(follower).commit_index
        c.kill(follower)
        for k in range(201, 401):
            submit_following_leader(c, k)
        leader = c.leader()
        assert c.info(leader).snapshot_index > behind  # the follower's next entry is gone
        c.start(follower)
        c.wait_converged(timeout=15)
        assert c.info(follower).snapshots_installed >= 1
        # Cancels of orders placed before the image: the restored books know them.
        for k in range(1, 41):
            cancel = pb.OrderRequest(kind=1, symbol=k % 2, order_id=k, account=1)
            ev = call_following_leader(c, cancel)
            assert ev is None or ev[0].type == CANCELLED, f"cancel {k}: {ev}"
        for k in range(401, 451):
            submit_following_leader(c, k)
        c.wait_converged()
        follower_info = c.info(follower)
        assert follower_info.snapshots_installed >= 1
    finally:
        c.stop()
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    bases = [log_base(tmp_path / f"r{i}") for i in range(3)]
    assert bases[follower] != (0, 0)
    full = [i for i in range(3) if bases[i] == (0, 0)]
    assert len(full) == 2 and inputs[full[0]] == inputs[full[1]], c.explain()
    assert events[full[0]] == events[full[1]], c.explain()
    ref_in, ref_ev = inputs[full[0]], events[full[0]]
    cancelled = accepted_counts(ref_ev, CANCELLED)
    assert all(cancelled.get(k) == 1 for k in range(1, 41)), cancelled
    bm, be = bases[follower]
    assert ref_in[bm * 48 :] == inputs[follower], c.explain()
    assert ref_ev[be * 48 :] == events[follower], c.explain()
    # With --keep-history the history it had before the install is kept, not
    # truncated: the segment from 0 (its first) sits under its own base and
    # matches the others there.
    fd = tmp_path / f"r{follower}"
    kept_in, kept_ev = (fd / "input.0.bin").read_bytes(), (fd / "events.0.bin").read_bytes()
    assert 0 < len(kept_in) <= bm * 48 and ref_in[: len(kept_in)] == kept_in
    assert 0 < len(kept_ev) <= be * 48 and ref_ev[: len(kept_ev)] == kept_ev
    out = tmp_path / "re.bin"
    subprocess.run(
        [
            str(REPLAY),
            str(tmp_path / f"r{full[0]}" / "input.bin"),
            "--symbols",
            "2",
            "--out",
            str(out),
        ],
        check=True,
        capture_output=True,
    )
    assert out.read_bytes() == ref_ev
    # Restart everyone: each restores its own image and replays only the tail.
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        c.wait_converged()
        assert all(c.info(i).snapshot_index > 0 for i in range(3))
    finally:
        c.stop()
    assert c.logs("input.bin") == inputs, c.explain()
    assert c.logs("events.bin") == events, c.explain()


def test_snapshot_install_drops_the_replaced_log_segment_by_default(tmp_path):
    """Without --keep-history a follower that installs the leader's image keeps
    only the segment after it, so disk stays bounded the way memory does; that
    segment still matches the full-history replicas at its base."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "40"])
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 121):
            submit_following_leader(c, k)
        c.wait_converged()
        follower = (c.leader() + 1) % 3
        c.kill(follower)
        for k in range(121, 241):
            submit_following_leader(c, k)
        c.start(follower)
        c.wait_converged(timeout=15)
        assert c.info(follower).snapshots_installed >= 1
    finally:
        c.stop()
    fd = tmp_path / f"r{follower}"
    assert not list(fd.glob("input.*.bin")) and not list(fd.glob("events.*.bin"))
    bm, be = log_base(fd)
    assert bm > 0
    full = next(i for i in range(3) if log_base(tmp_path / f"r{i}") == (0, 0))
    ref_in = (tmp_path / f"r{full}" / "input.bin").read_bytes()
    ref_ev = (tmp_path / f"r{full}" / "events.bin").read_bytes()
    assert ref_in[bm * 48 :] == (fd / "input.bin").read_bytes()
    assert ref_ev[be * 48 :] == (fd / "events.bin").read_bytes()
