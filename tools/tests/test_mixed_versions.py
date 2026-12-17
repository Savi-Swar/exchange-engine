"""A replica set with builds on both sides of the state-image change
(DESIGN.md 16): images flow between them through InstallSnapshot.

- An old leader's v2 image installs on a new follower (the checked migration),
  which then applies the same entries with the same results and serves the
  same market-data snapshot as the leader.
- A new leader's v3 image stops an old follower with exit 3 and its message;
  the other two keep serving.
- A new leader run with `--image-version 2` (the rolling-upgrade writer) is
  installed by an old follower.

Needs two gRPC builds: EXCHANGE_BUILD (new, default build/) and
EXCHANGE_OLD_BUILD (a build that writes EEXIMAG2: 5bafb78 or baa3a0f). Skipped
without the old one, so ordinary CI skips it; the fold's runner A/B
(scripts/fold_ab.py's offload job) runs it with both builds, and so can a
local checkout with the old build beside it.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import pytest
from test_replication import (
    GRPC,
    SERVER,
    Cluster,
    accepted_counts,
    call_following_leader,
    log_base,
    submit_following_leader,
)

from exchange_tools.pb import exchange_pb2 as pb

OLD = os.environ.get("EXCHANGE_OLD_BUILD", "")
OLD_SERVER = Path(OLD) / "src" / "server" / "exchange_server" if OLD else None

pytestmark = pytest.mark.skipif(
    not SERVER.is_file() or OLD_SERVER is None or not OLD_SERVER.is_file(),
    reason="needs EXCHANGE_OLD_BUILD and the gRPC build",
)

CANCELLED, SNAPSHOT = 3, 2


class MixedCluster(Cluster):
    """Cluster whose replica i runs binaries[i] with extra flags per replica."""

    def __init__(self, root: Path, binaries: list[Path], flags: list[list[str]]):
        super().__init__(root, extra=["--snapshot-every", "40", "--keep-history"])
        self.binaries, self.flags = binaries, flags

    def start(self, i: int) -> None:
        d = self.root / f"r{i}"
        d.mkdir(exist_ok=True)
        self.procs[i] = subprocess.Popen(
            [
                str(self.binaries[i]),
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
                *self.flags[i],
                # A build from before 2026-12-16 has no Raft TCP listener: the new
                # one must send on the gRPC stream (DESIGN.md 17.7, upgrading). The
                # new one still listens for Raft TCP, so it gets free ports for it
                # (each port + 1000, the default, can be taken); the old one has no
                # --raft-tcp flag at all.
                *(
                    [*GRPC, "--raft-tcp", ",".join(f"127.0.0.1:{p}" for p in self.tcp_ports)]
                    if self.binaries[i] == SERVER
                    else []
                ),
            ],
            stderr=(d / "stderr.log").open("ab"),
        )

    def stderr(self, i: int) -> str:
        return (self.root / f"r{i}" / "stderr.log").read_text(errors="replace")


def md_snapshot(stub) -> list[tuple]:
    """The first batch of a market-data stream: the snapshot levels with their seq."""
    call = stub.SubscribeMarketData(pb.MarketDataRequest(depth=100), timeout=5)
    try:
        first = next(iter(call))
    finally:
        call.cancel()
    return sorted(
        (u.symbol, u.side, u.price, u.qty, u.seq) for u in first.updates if u.type == SNAPSHOT
    )


def fill_and_compact(c: MixedCluster, first: int, last: int, start: int = 0) -> None:
    for k in range(first, last + 1):
        submit_following_leader(c, k, start=start)


def started_follower_installs(c: MixedCluster, follower: int) -> None:
    """Two replicas up and compacted past order 200; then the third starts and
    must take the leader's image."""
    for i in range(3):
        if i != follower:
            c.start(i)
    c.leader(timeout=10)
    fill_and_compact(c, 1, 200, start=c.leader())
    c.start(follower)


def test_an_old_leaders_v2_image_installs_on_a_new_follower(tmp_path):
    c = MixedCluster(tmp_path, [OLD_SERVER, OLD_SERVER, SERVER], [[], [], []])
    try:
        started_follower_installs(c, 2)
        c.wait_converged(timeout=20)
        assert c.answer(2).snapshots_installed >= 1, c.diagnose()
        leader = c.leader()
        assert leader != 2
        # Cancels of orders the image carried: the migrated books know them.
        for k in range(1, 41):
            cancel = pb.OrderRequest(kind=1, symbol=k % 2, order_id=k, account=1)
            ev = call_following_leader(c, cancel)
            assert ev is None or ev[0].type == CANCELLED, f"cancel {k}: {ev}"
        fill_and_compact(c, 201, 260, start=leader)
        c.wait_converged()
        assert md_snapshot(c.stubs[2]) == md_snapshot(c.stubs[leader])
    finally:
        killed = c.stop()
    assert not killed, killed
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    bm, be = log_base(tmp_path / "r2")
    assert (bm, be) != (0, 0)
    ref = 0 if log_base(tmp_path / "r0") == (0, 0) else 1
    assert inputs[ref][bm * 48 :] == inputs[2]
    assert events[ref][be * 48 :] == events[2]
    assert all(accepted_counts(events[ref], CANCELLED).get(k) == 1 for k in range(1, 41))


def test_a_new_leaders_v3_image_stops_an_old_follower_visibly(tmp_path):
    c = MixedCluster(tmp_path, [SERVER, SERVER, OLD_SERVER], [[], [], []])
    try:
        started_follower_installs(c, 2)
        end = time.time() + 20
        while c.procs[2].poll() is None and time.time() < end:
            time.sleep(0.05)
        assert c.procs[2].poll() == 3, c.diagnose()
        assert "cannot load the state image" in c.stderr(2), c.stderr(2)
        c.procs[2] = None
        # The new pair keeps a quorum and keeps serving.
        fill_and_compact(c, 201, 220, start=c.leader())
    finally:
        killed = c.stop()
    assert not killed, killed


def test_a_new_leader_writing_v2_is_installed_by_an_old_follower(tmp_path):
    v2 = ["--image-version", "2"]
    c = MixedCluster(tmp_path, [SERVER, SERVER, OLD_SERVER], [v2, v2, []])
    try:
        started_follower_installs(c, 2)
        c.wait_converged(timeout=20)
        assert c.answer(2).snapshots_installed >= 1, c.diagnose()
        leader = c.leader()
        fill_and_compact(c, 201, 260, start=leader)
        c.wait_converged()
        assert md_snapshot(c.stubs[2]) == md_snapshot(c.stubs[leader])
    finally:
        killed = c.stop()
    assert not killed, killed
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    bm, be = log_base(tmp_path / "r2")
    assert (bm, be) != (0, 0)
    ref = 0 if log_base(tmp_path / "r0") == (0, 0) else 1
    assert inputs[ref][bm * 48 :] == inputs[2]
    assert events[ref][be * 48 :] == events[2]


def test_the_server_refuses_an_unknown_image_version(tmp_path):
    d = tmp_path / "s"
    d.mkdir()
    r = subprocess.run(
        [
            str(SERVER),
            "--port",
            "0",
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "2",
            "--log-dir",
            str(d),
            "--image-version",
            "4",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert r.returncode != 0
