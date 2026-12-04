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


class Cluster:
    def __init__(self, root: Path, n: int = 3, extra: list[str] | None = None):
        self.root, self.n, self.extra = root, n, extra or []
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.procs: list[subprocess.Popen | None] = [None] * n
        self.stubs = [rpc.ExchangeStub(grpc.insecure_channel(a)) for a in self.addrs]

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
            stderr=subprocess.DEVNULL,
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
        raise AssertionError("no single leader")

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
        raise AssertionError("replicas did not converge")

    def logs(self, name: str) -> list[bytes]:
        return [(self.root / f"r{i}" / name).read_bytes() for i in range(self.n)]


def submit(stub, k: int):
    return stub.Submit(
        pb.OrderRequest(kind=0, side=k % 2, symbol=k % 2, order_id=k, account=1, price=100, qty=1),
        timeout=1.0,
    ).events


def submit_following_leader(c: Cluster, k: int, timeout: float = 3.0):
    """What a client does: try replicas, follow the leader hint, until one accepts."""
    end = time.time() + timeout
    i = 0
    while time.time() < end:
        try:
            return i, submit(c.stubs[i], k)
        except grpc.RpcError as e:
            hint = ""
            if e.code() == grpc.StatusCode.UNAVAILABLE:
                hint = dict(e.trailing_metadata()).get("leader", "")
            i = (
                c.addrs.index(hint)
                if hint in c.addrs and c.addrs.index(hint) != i
                else (i + 1) % c.n
            )
            time.sleep(0.005)
    raise AssertionError("no replica accepted the order within the timeout")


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
            hint = dict(ei.value.trailing_metadata()).get("leader")
            if hint is None:
                time.sleep(0.05)
        assert hint == c.addrs[leader]

        acked = []
        for k in range(1, 201):
            ev = submit(c.stubs[leader], k)
            assert ev[0].type == 0
            acked.append(k)
        c.wait_converged()
        assert len(set(c.logs("input.bin"))) == 1 and len(set(c.logs("events.bin"))) == 1

        c.kill(leader)
        t0 = time.time()
        new_leader, _ = submit_following_leader(c, 1001)
        first_ok = time.time() - t0
        acked.append(1001)
        assert new_leader != leader
        assert first_ok < 2.0, f"failover took {first_ok:.3f}s"
        for k in range(1002, 1200):
            _, ev = submit_following_leader(c, k)
            assert ev[0].type == 0
            acked.append(k)

        c.start(leader)  # restart the killed replica: must catch up from its Raft log + leader
        for k2 in range(5000, 5100):
            submit_following_leader(c, k2)
            acked.append(k2)
        c.wait_converged()
        c.stop()
        inputs = c.logs("input.bin")
        events = c.logs("events.bin")
        assert len(set(inputs)) == 1, "input logs differ across replicas"
        assert len(set(events)) == 1, "event logs differ across replicas"
        ids = [
            int.from_bytes(inputs[0][o + 8 : o + 16], "little")
            for o in range(0, len(inputs[0]), 48)
        ]
        assert set(acked) <= set(ids), "an acknowledged order is missing from the log"
        assert len(ids) == len(set(ids))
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
                assert ev[0].type == 0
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
        leader = c.leader()
        follower = (leader + 1) % 3
        for k in range(1, 41):
            submit(c.stubs[leader], k)
        c.wait_converged()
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
        c.stop()
        assert len(set(c.logs("input.bin"))) == 1, "input logs differ across replicas"
        assert len(set(c.logs("events.bin"))) == 1, "event logs differ across replicas"
        assert len(set(c.logs("raft.log"))) == 1, "raft logs differ across replicas"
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
        leader = c.leader()
        follower = (leader + 1) % 3
        for k in range(1, 31):
            submit(c.stubs[leader], k)
        c.wait_converged()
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
            assert ev[0].type == 0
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
        leader = c.leader()
        # symbol k % 2 with side k % 2: buys rest on symbol 0, sells on symbol 1,
        # so the books (and the image) grow; cancels below exercise the restored ids.
        for k in range(1, 201):
            submit(c.stubs[leader], k)
        c.wait_converged()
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
            ev = (
                c.stubs[c.leader()]
                .Submit(pb.OrderRequest(kind=1, symbol=k % 2, order_id=k, account=1), timeout=1.0)
                .events
            )
            assert ev[0].type == 3, f"cancel {k}: {ev}"  # Cancelled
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
    assert len(full) == 2 and inputs[full[0]] == inputs[full[1]]
    assert events[full[0]] == events[full[1]]
    ref_in, ref_ev = inputs[full[0]], events[full[0]]
    bm, be = bases[follower]
    assert ref_in[bm * 48 :] == inputs[follower]
    assert ref_ev[be * 48 :] == events[follower]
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
    assert c.logs("input.bin") == inputs
    assert c.logs("events.bin") == events


def test_snapshot_install_drops_the_replaced_log_segment_by_default(tmp_path):
    """Without --keep-history a follower that installs the leader's image keeps
    only the segment after it, so disk stays bounded the way memory does; that
    segment still matches the full-history replicas at its base."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "40"])
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 121):
            submit(c.stubs[leader], k)
        c.wait_converged()
        follower = (leader + 1) % 3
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
