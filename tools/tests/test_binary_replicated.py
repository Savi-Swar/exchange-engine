"""Binary order entry on a replicated shard (exchange_server --binary-port with
--replicas): each request is a Raft proposal answered when it commits.

The leader's answers are the committed events, byte for byte the event log every
replica writes; a follower answers every pipelined request with NotLeader and the
leader's replica index, in request order, and applies nothing; a request not
committed before --binary-commit-timeout-ms is answered Timeout (never an ack),
may still commit, and a resend of the same order id is then deduplicated; loadgen
--mode binary against the leader gets every answer with no status frame. Skipped
unless the gRPC build exists.
"""

from __future__ import annotations

import json
import signal
import subprocess
import time

import pytest
from exchange_sdk.ports import free_port
from exchange_sdk.wire import ACCEPTED, R_DUPLICATE, REJECTED, iter_events, iter_messages
from test_replication import BUILD, REPLAY, REPO, SERVER, TRANSPORTS, Cluster, over_tcp, wait_for

from exchange_tools import binentry as be
from exchange_tools import procstop

LOADGEN = BUILD / "src" / "server" / "loadgen"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


class BinCluster(Cluster):
    """Three replicas, each with its own binary port (bports[i])."""

    def __init__(self, root, extra: list[str] | None = None):
        super().__init__(root, 3, extra)
        self.base_extra = list(self.extra)
        self.bports = [free_port() for _ in range(3)]
        for i in range(3):
            self.start(i)

    def start(self, i: int) -> None:
        self.extra = [*self.base_extra, "--binary-port", str(self.bports[i])]
        super().start(i)

    def client(self, i: int) -> be.Client:
        end = time.time() + 10
        while True:
            try:
                return be.Client("127.0.0.1", self.bports[i])
            except OSError:
                assert time.time() < end, self.diagnose()
                time.sleep(0.02)


def order(k: int, tag: int, oid: int | None = None) -> bytes:
    # Two accounts so orders trade (one account against itself would self-cancel).
    return be.request(
        be.NEW,
        k % 2,
        oid if oid is not None else 1_000 + k,
        side=be.BUY if k % 4 < 2 else be.SELL,
        price=100,
        qty=1,
        account=1 + k % 2,
        tag=tag,
    )


def test_leader_answers_committed_events_and_followers_redirect(tmp_path):
    c = BinCluster(tmp_path)
    try:
        lead = c.leader()
        cl = c.client(lead)
        cl.send(b"".join(order(k, 500 + k) for k in range(60)))  # pipelined
        got = cl.read(60)
        assert [t for t, _, _ in got] == [500 + k for k in range(60)]
        assert all(isinstance(evs, list) and evs for _, evs, _ in got)
        assert all(
            evs[0].type == ACCEPTED and evs[0].id1 == 1_000 + k for k, (_, evs, _) in enumerate(got)
        )
        # A follower names the leader once a message from it arrived. One that
        # started listening after the election has none yet for as long as the
        # leader's channel to it is in reconnect backoff (up to a few hundred ms;
        # it answers -1 meanwhile), however many orders the other one committed.
        others = [i for i in range(3) if i != lead]
        wait_for(lambda: all(c.answer(f).leader == c.addrs[lead] for f in others), "no leader", c)
        for f in others:
            fc = c.client(f)
            fc.send(b"".join(order(100 + k, 900 + k) for k in range(7)))
            red = fc.read(7)
            assert [t for t, _, _ in red] == [900 + k for k in range(7)]
            assert all(s == be.Status(be.NOT_LEADER, lead) for _, s, _ in red), red
            fc.close()
        cl.close()
        c.wait_converged()
        # Every replica applied exactly the leader's 60 orders, and its event log is
        # the leader's answers, byte for byte.
        answers = b"".join(raw for _, _, raw in got)
        for i in range(3):
            assert (tmp_path / f"r{i}" / "events.bin").read_bytes() == answers, i
            ids = [
                m.order_id for m in iter_messages((tmp_path / f"r{i}" / "input.bin").read_bytes())
            ]
            assert ids == [1_000 + k for k in range(60)], i
    finally:
        killed = c.stop()
    assert not killed, killed


def test_timeout_is_not_an_ack_and_a_resend_is_deduplicated(tmp_path):
    c = BinCluster(tmp_path, ["--binary-commit-timeout-ms", "300"])
    stopped: list[int] = []
    try:
        lead = c.leader()
        cl = c.client(lead)
        cl.send(order(0, 1))
        assert isinstance(cl.read(1)[0][1], list)  # a normal commit first
        stopped = [i for i in range(3) if i != lead]
        for i in stopped:
            # No quorum: nothing can commit, once both have stopped (kill() returns
            # before that; one still running could take and ack the order).
            procstop.sigstop(c.procs[i])
        t0 = time.monotonic()
        cl.send(order(1, 2, oid=7_777))
        ((tag, st, _),) = cl.read(1)
        waited = time.monotonic() - t0
        assert tag == 2 and st == be.Status(be.TIMEOUT, -1), st
        assert 0.25 <= waited < 5.0, waited
        for i in stopped:
            c.procs[i].send_signal(signal.SIGCONT)
        stopped = []
        c.wait_converged(timeout=20)
        # The timed-out order may commit after its timeout (here it does: the leader
        # kept it in its log); a resend of the same id is answered as a duplicate.
        lead2 = c.leader()
        cl.close()
        cl = c.client(lead2)
        cl.send(order(1, 3, oid=7_777))
        ((tag, evs, _),) = cl.read(1)
        assert tag == 3 and isinstance(evs, list)
        assert [(e.type, e.aux) for e in evs] == [(REJECTED, R_DUPLICATE)], evs
        cl.close()
        c.wait_converged()
        accepted = [
            id1
            for etype, _aux, _res, _sym, _seq, id1, *_ in iter_events(
                (tmp_path / f"r{lead2}" / "events.bin").read_bytes()
            )
            if etype == ACCEPTED
        ]
        assert accepted.count(7_777) == 1
    finally:
        for i in stopped:
            c.procs[i].send_signal(signal.SIGCONT)
        killed = c.stop()
    assert not killed, killed


@TRANSPORTS
def test_loadgen_binary_against_the_leader(tmp_path, transport):
    c = BinCluster(tmp_path, transport)
    try:
        lead = c.leader()
        out = tmp_path / "lg.json"
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{c.bports[lead]}",
                "--input",
                str(REPO / "fixtures" / "flow_20k.bin"),
                "--count",
                "4000",
                "--mode",
                "binary",
                "--rate",
                "4000",
                "--json",
                str(out),
            ],
            capture_output=True,
            timeout=120,
        )
        lg = json.loads(out.read_text()) if out.exists() else {}
        assert r.returncode == 0, (r.stderr.decode()[-2000:], lg)
        assert lg["errors"] == 0 and lg["status_frames"] == 0, lg
        assert lg["binary_client"] == "shared"
        c.wait_converged(timeout=20)
        logs = [(tmp_path / f"r{i}" / "events.bin").read_bytes() for i in range(3)]
        assert logs[0] == logs[1] == logs[2]
        re = tmp_path / "re.bin"
        subprocess.run(
            [str(REPLAY), str(tmp_path / f"r{lead}" / "input.bin"), "--out", str(re)],
            check=True,
            capture_output=True,
        )
        assert re.read_bytes() == logs[lead]
        if over_tcp(transport):  # no stream opened, each replica connected to its peers
            xs = [c.answer(i) for i in range(3)]
            assert all(x.pipe_opens == 0 and x.raft_tcp_connects >= 1 for x in xs), xs
    finally:
        killed = c.stop()
    assert not killed, killed


@pytest.mark.parametrize("mode", ["binary", "stream"])
def test_loadgen_counts_a_follower_refusal_without_hiding_unanswered_orders(tmp_path, mode):
    """Against a follower nothing commits. Binary: every request is a status frame
    (counted, not an error). Stream: the server ends each stream with UNAVAILABLE and
    the leader's address after the first order, and every order is unanswered: all
    are errors, not one per stream (the replicated smoke at f396c48 showed 8 errors
    for about 200,000 unanswered orders)."""
    c = BinCluster(tmp_path)
    try:
        lead = c.leader()
        f = (lead + 1) % 3
        target = c.bports[f] if mode == "binary" else c.ports[f]
        out = tmp_path / "lg.json"
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{target}",
                "--input",
                str(REPO / "fixtures" / "flow_20k.bin"),
                "--count",
                "2000",
                "--mode",
                mode,
                "--rate",
                "4000",
                "--json",
                str(out),
            ],
            capture_output=True,
            timeout=120,
        )
        lg = json.loads(out.read_text())
        assert r.returncode == 1, lg
        if mode == "binary":
            assert lg["messages"] == 2000, lg
            assert lg["status_frames"] == 2000 and lg["errors"] == 0, lg
            assert lg["streams_failed"] == 0, lg
        else:
            # Writes fail once a stream is known dead, so few are sent; every
            # order, sent or not, is unanswered.
            assert lg["errors"] == 2000 and lg["status_frames"] == 0, lg
            assert lg["streams_failed"] == lg["workers"] > 0, lg
    finally:
        killed = c.stop()
    assert not killed, killed
