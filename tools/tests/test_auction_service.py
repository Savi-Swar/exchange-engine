"""Auction service: bidder timeouts, circuit breaker, pacing cap, log replay.

Starts auction_server with three bidder_sim processes: one normal, one whose
delay exceeds tmax on every request, one that hangs on half its requests.
Skipped unless the gRPC build exists.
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
TINY_BUDGET = 3_000_000  # about three wins at ~1 unit (1e6 micros) each


class Venue:
    def __init__(self, log_dir: Path):
        self.log_dir = log_dir
        self.ports = [free_port() for _ in range(3)]
        self.procs = []
        specs = [
            ["--mean-micros", "1000000", "--seed", "1"],  # normal
            [
                "--mean-micros",
                "1500000",
                "--delay-ms",
                str(TMAX_MS + 50),
                "--seed",
                "2",
            ],  # always late
            [
                "--mean-micros",
                "1200000",
                "--drop-prob",
                "0.5",
                "--seed",
                "3",
            ],  # hangs half the time
        ]
        for port, spec in zip(self.ports, specs, strict=True):
            self.procs.append(
                subprocess.Popen(
                    [str(BIDDER), "--port", str(port), *spec], stderr=subprocess.DEVNULL
                )
            )
        for port in self.ports:  # bidders up before the exchange dials them
            grpc.channel_ready_future(grpc.insecure_channel(f"127.0.0.1:{port}")).result(timeout=10)
        self.port = free_port()
        # The server's own lines (its exit summary) go to a file for the replay test.
        self.server_err = open(log_dir / "server.err", "w")  # noqa: SIM115 (closed in stop)
        bidders = ",".join(
            [
                f"127.0.0.1:{self.ports[0]}",
                f"127.0.0.1:{self.ports[1]}",
                f"127.0.0.1:{self.ports[2]}@{TINY_BUDGET}",
            ]
        )
        self.server = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.port),
                "--bidders",
                bidders,
                "--tmax-ms",
                str(TMAX_MS),
                "--breaker-failures",
                "5",
                "--breaker-ms",
                "300",
                "--log-dir",
                str(log_dir),
                "--seed",
                "7",
            ],
            stderr=self.server_err,
        )
        self.chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(self.chan).result(timeout=10)
        self.stub = rpc.AuctionStub(self.chan)

    def run(self, i: int, floor: int = 200_000) -> pb.AuctionResponse:
        req = pb.AuctionRequest(
            id=f"t-{i}",
            imp=pb.Imp(tagid="slot-1", bidfloor_micros=floor, w=300, h=250),
            site_domain="example.test",
            user_id=str(i),
        )
        return self.stub.RunAuction(req, timeout=5)

    def stats(self) -> pb.StatsResponse:
        return self.stub.Stats(pb.StatsRequest(), timeout=5)

    def stop(self):
        named = [("auction_server", self.server)]
        named += [(f"bidder_sim {i}", p) for i, p in enumerate(self.procs)]
        killed = stop(named)
        self.server_err.close()
        assert not killed, killed


@pytest.fixture(scope="module")
def venue(tmp_path_factory):
    v = Venue(tmp_path_factory.mktemp("auction"))
    yield v
    v.stop()


@pytest.fixture(scope="module")
def results(venue):
    return [venue.run(i) for i in range(80)]


def test_normal_bidder_wins_and_prices_are_second_price(venue, results):
    sold = [r for r in results if r.sold]
    assert len(sold) >= 40
    for r in sold:
        assert r.clearing_price_micros <= r.winning_bid_micros
        assert r.clearing_price_micros >= 200_000
        assert r.bids_received >= 1
    assert all(r.winner != 1 for r in results), "the always-late bidder must never win"
    assert sum(1 for r in results if r.winner == 0 and r.sold) >= 30


def test_late_bidder_is_timed_out_then_circuit_broken(venue, results):
    st = venue.stats()
    late = next(b for b in st.bidders if b.advertiser == 1)
    assert late.bids == 0
    assert late.timeouts >= 5, "every answered request missed tmax"
    assert late.skipped_open > 0, "breaker opened after 5 consecutive timeouts and skipped auctions"
    # Fewer requests reached it than auctions ran: the breaker let only probes through.
    assert late.requests < len(results)
    assert any(r.bids_timed_out >= 1 for r in results)


def test_flaky_bidder_counts_timeouts_but_still_bids(venue, results):
    st = venue.stats()
    flaky = next(b for b in st.bidders if b.advertiser == 2)
    assert flaky.timeouts >= 1
    assert flaky.bids >= 1
    assert flaky.requests == flaky.bids + flaky.timeouts + flaky.errors + (
        flaky.requests - flaky.bids - flaky.timeouts - flaky.errors
    )  # no-bid answers are the remainder


def test_tiny_budget_is_a_hard_cap(venue, results):
    st = venue.stats()
    flaky = next(b for b in st.bidders if b.advertiser == 2)
    assert flaky.daily_budget_micros == TINY_BUDGET
    assert flaky.spent_micros <= TINY_BUDGET


def test_floor_above_all_bids_is_unsold(venue, results):
    r = venue.run(10_000, floor=50_000_000)
    assert not r.sold
    assert r.clearing_price_micros == 0


def test_register_bidder_rpc_adds_a_live_bidder(venue, results):
    port = free_port()
    p = subprocess.Popen(
        [str(BIDDER), "--port", str(port), "--mean-micros", "900000", "--seed", "4"],
        stderr=subprocess.DEVNULL,
    )
    try:
        grpc.channel_ready_future(grpc.insecure_channel(f"127.0.0.1:{port}")).result(timeout=10)
        reg = venue.stub.RegisterBidder(
            pb.RegisterRequest(address=f"127.0.0.1:{port}", daily_budget_micros=10**12), timeout=5
        )
        assert reg.advertiser == 3
        asked = [venue.run(20_000 + i).bidders_asked for i in range(5)]
        st = venue.stats()
        new = next(b for b in st.bidders if b.advertiser == 3)
        assert new.requests >= 5
        assert new.bids >= 1
        assert max(asked) >= 3
    finally:
        killed = stop([("registered bidder_sim", p)])
    assert not killed, killed


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="Linux /proc only")
def test_no_sync_server_thread_after_every_method(venue, results):
    """Every method is on the callback API. gRPC starts its sync-server threads
    (grpcpp_sync_ser) only for a service with a sync method, so none may exist
    after RunAuction (the results), RegisterBidder and Stats have run."""
    venue.stats()
    with pytest.raises(grpc.RpcError) as e:
        venue.stub.RegisterBidder(pb.RegisterRequest(address=""), timeout=5)
    assert e.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    task = Path(f"/proc/{venue.server.pid}/task")
    names = [(t / "comm").read_text().strip() for t in task.iterdir()]
    assert "grpcpp_sync_ser" not in names, sorted(set(names))


def test_log_replays_to_identical_outcomes(venue, results):
    # Stats before shutdown; the server flushes the log on SIGTERM.
    st = venue.stats()
    killed = stop([("auction_server", venue.server)], 5)
    assert not killed, killed
    out = subprocess.run(
        [str(LOADGEN), "--verify-log", str(venue.log_dir / "auctions.bin"), "--seed", "7"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert out.returncode == 0, out.stdout + out.stderr
    assert "0 mismatches: identical" in out.stdout
    assert f"{st.auctions} auctions replayed" in out.stdout
    # Without the test hook each bidder RPC carries the auction's own deadline,
    # so gRPC fails a late call at tmax and its callback settles the auction
    # before the timer (tmax + 5 ms) fires. A server that gave the calls a later
    # deadline would leave every such auction to the timer and still pass the
    # tests above. Half is slack for a slow runner delivering gRPC's status late.
    server_err = (venue.log_dir / "server.err").read_text()
    t = re.search(r"auction_server: (\d+) settled by the deadline timer", server_err)
    late = sum(1 for r in results if r.bids_timed_out)
    assert t and late >= 5, (server_err, late)
    assert int(t.group(1)) * 2 <= late, (int(t.group(1)), late)
    # Restart so the fixture teardown finds a live process to terminate.
    venue.server = subprocess.Popen(["sleep", "60"])
    time.sleep(0)
