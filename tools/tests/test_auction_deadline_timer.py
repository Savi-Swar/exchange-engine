"""Auction service: the deadline timer settles an auction while a bidder call is
still in flight.

auction_server gives each bidder RPC the auction's deadline, so normally gRPC
fails a late call at tmax and its callback settles the auction before the timer
(tmax + 5 ms) fires. Here AUCTION_TEST_RPC_DEADLINE_EXTRA_MS moves the RPC
deadlines 2 s later, so only the timer can settle an auction on time: it must
time the slow bidder out, cancel its call, answer within about tmax, open the
breaker after 5 misses, keep answering, and log what replays identically. The
slow bidder_sim notices the cancel and counts it. Skipped unless the gRPC build
exists. (Verifier, PR 116: no test reached this path.)
"""

from __future__ import annotations

import os
import re
import subprocess
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools.pb import auction_pb2 as pb
from exchange_tools.pb import auction_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
BIN = BUILD / "src" / "server"
SERVER, BIDDER, LOADGEN = BIN / "auction_server", BIN / "bidder_sim", BIN / "auction_loadgen"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

TMAX_MS = 30
SLOW_MS = 600  # the slow bidder's delay: well past tmax, well before the RPC deadline
STEADY_MS = 5  # the steady bidder's delay: well inside tmax
EXTRA_MS = 2000
AUCTIONS = 24


class Venue:
    def __init__(self, log_dir: Path):
        self.log_dir = log_dir
        self.ports = [free_port(), free_port(), free_port()]
        self.errs = [log_dir / "fast.err", log_dir / "slow.err", log_dir / "steady.err"]
        specs = [
            ["--mean-micros", "1000000", "--participation", "1", "--seed", "1"],
            ["--mean-micros", "1500000", "--delay-ms", str(SLOW_MS), "--seed", "2"],
            # Answers in time after a short wait: it must count no cancel, which
            # pins bidder_sim's counter (a counter that counted every wait fails).
            ["--mean-micros", "800000", "--delay-ms", str(STEADY_MS), "--seed", "3"],
        ]
        # Each child gets its own copy of the descriptor; ours closes at once.
        self.procs = []
        for p, s, e in zip(self.ports, specs, self.errs, strict=True):
            with open(e, "w") as f:
                self.procs.append(subprocess.Popen([str(BIDDER), "--port", str(p), *s], stderr=f))
        for p in self.ports:
            grpc.channel_ready_future(grpc.insecure_channel(f"127.0.0.1:{p}")).result(timeout=10)
        self.port = free_port()
        env = {**os.environ, "AUCTION_TEST_RPC_DEADLINE_EXTRA_MS": str(EXTRA_MS)}
        cmd = [
            str(SERVER), "--port", str(self.port),
            "--bidders", ",".join(f"127.0.0.1:{p}" for p in self.ports),
            "--tmax-ms", str(TMAX_MS), "--breaker-failures", "5", "--breaker-ms", "300",
            "--log-dir", str(log_dir), "--seed", "7",
        ]  # fmt: skip
        with open(log_dir / "server.err", "w") as err:
            self.server = subprocess.Popen(cmd, stderr=err, env=env)
        self.chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(self.chan).result(timeout=10)
        self.stub = rpc.AuctionStub(self.chan)

    def run(self, i: int) -> tuple[pb.AuctionResponse, float]:
        req = pb.AuctionRequest(
            id=f"d-{i}",
            imp=pb.Imp(tagid="slot-1", bidfloor_micros=200_000, w=300, h=250),
            site_domain="example.test",
            user_id=str(i),
        )
        t0 = time.monotonic()
        r = self.stub.RunAuction(req, timeout=5)
        return r, (time.monotonic() - t0) * 1000

    def stop_bidders(self) -> list[str]:
        killed = stop([(e.stem, p) for e, p in zip(self.errs, self.procs, strict=True)], 10)
        assert not killed, killed
        return [e.read_text() for e in self.errs]


@pytest.fixture(scope="module")
def venue(tmp_path_factory):
    v = Venue(tmp_path_factory.mktemp("deadline"))
    yield v
    named = [("auction_server", v.server)]
    named += [(e.stem, p) for e, p in zip(v.errs, v.procs, strict=True)]
    killed = stop(named, 10)
    assert not killed, killed


@pytest.fixture(scope="module")
def runs(venue):
    return [venue.run(i) for i in range(AUCTIONS)]


def test_every_auction_answers_near_tmax_not_at_the_slow_bidder(runs):
    """The timer settles at tmax + 5 ms. A missing or late timer would leave the
    auction to the slow bidder's answer at 600 ms."""
    ms = sorted(t for _, t in runs)
    assert ms[-1] < TMAX_MS + 250, ms


def test_the_slow_call_in_flight_is_timed_out_then_the_breaker_opens(venue, runs):
    first = [r for r, _ in runs[:5]]
    assert [r.bids_timed_out for r in first] == [1] * 5, [r.bids_timed_out for r in first]
    st = venue.stub.Stats(pb.StatsRequest(), timeout=5)
    slow = next(b for b in st.bidders if b.address.endswith(f":{venue.ports[1]}"))
    fast = next(b for b in st.bidders if b.address.endswith(f":{venue.ports[0]}"))
    assert slow.bids == 0 and slow.timeouts >= 5 and slow.errors == 0
    assert slow.skipped_open > 0 and slow.requests < AUCTIONS
    assert fast.requests == AUCTIONS and fast.timeouts == 0
    # Later auctions still answer and the fast bidder keeps winning.
    assert all(r.bids_received >= 1 for r, _ in runs[5:])


def test_cancels_reach_the_slow_bidder_and_the_log_replays(venue, runs):
    st = venue.stub.Stats(pb.StatsRequest(), timeout=5)
    slow = next(b for b in st.bidders if b.address.endswith(f":{venue.ports[1]}"))
    # Outlast the slow bidder's 600 ms answers before stopping the server: its
    # exit would cancel any call still open, so only a cancel at the timer counts.
    # Every slow call started under 2 s ago, so none has reached its RPC deadline.
    time.sleep((SLOW_MS + 400) / 1000)
    killed = stop([("auction_server", venue.server)], 10)
    assert not killed, killed
    server_err = (venue.log_dir / "server.err").read_text()
    assert "TEST bidder RPC deadlines are 2000 ms" in server_err
    # The timer, not a call's own deadline, settled each auction that asked the
    # slow bidder (a server that ignored the test hook would settle none of them).
    t = re.search(r"auction_server: (\d+) settled by the deadline timer", server_err)
    assert t and int(t.group(1)) == slow.requests, server_err
    fast_err, slow_err, steady_err = venue.stop_bidders()
    s = re.search(r"(\d+) requests, \d+ bids, \d+ dropped, (\d+) cancelled", steady_err)
    assert s and int(s.group(1)) == st.auctions and int(s.group(2)) == 0, steady_err
    m = re.search(r"(\d+) requests, \d+ bids, \d+ dropped, (\d+) cancelled", slow_err)
    assert m, slow_err
    # Every call the exchange made to the slow bidder was cancelled at the
    # timer, long before its 600 ms answer or the 2 s RPC deadline.
    assert int(m.group(1)) == slow.requests and int(m.group(2)) == slow.requests, slow_err
    out = subprocess.run(
        [str(LOADGEN), "--verify-log", str(venue.log_dir / "auctions.bin"), "--seed", "7"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert out.returncode == 0, out.stdout + out.stderr
    assert f"{st.auctions} auctions replayed, 0 mismatches: identical" in out.stdout
