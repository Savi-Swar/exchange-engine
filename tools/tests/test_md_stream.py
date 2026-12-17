"""SubscribeMarketData when a stream falls behind: it catches up, or it is dropped.

Each stream thread reads the shared MdLog from its own cursor and writes
everything it missed as one coalesced batch; a stream more than
`--md-queue-max` entries behind ends with the dropped flag (flags = 1). Neither
happens on a quiet localhost run, so the server is started with
EXCHANGE_TEST_MD_STALL_FILE: while that file exists every stream waits before
its next read of the log (test only, server_main.cpp). Skipped unless the gRPC
build exists.
"""

from __future__ import annotations

import os
import subprocess
import threading
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

QUEUE_MAX = 16  # entries (one per message with updates, any symbol) a stream may lag
LEVEL, TRADE, SNAPSHOT, HEARTBEAT = 0, 1, 2, 3


@pytest.fixture(scope="module")
def venue(tmp_path_factory):
    root = tmp_path_factory.mktemp("mdstall")
    stall = root / "stall"
    (root / "s0").mkdir()  # the server does not create its log dir
    port = free_port()
    p = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(port),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "2",
            "--md-queue-max",
            str(QUEUE_MAX),
            "--log-dir",
            str(root / "s0"),
        ],
        env={**os.environ, "EXCHANGE_TEST_MD_STALL_FILE": str(stall)},
        stderr=(root / "stderr.log").open("wb"),
    )
    chan = grpc.insecure_channel(f"127.0.0.1:{port}")
    try:
        grpc.channel_ready_future(chan).result(timeout=10)
    except grpc.FutureTimeoutError:
        p.kill()
        log = (root / "stderr.log").read_text()[-2000:]
        raise AssertionError(f"server did not start: {log}") from None
    yield rpc.ExchangeStub(chan), stall
    stall.unlink(missing_ok=True)
    killed = stop([("exchange_server", p)], 10)
    assert not killed, killed


class Stream:
    """Reads one SubscribeMarketData stream on a thread; keeps every batch with its receipt time."""

    def __init__(self, stub, symbols: list[int]):
        self.batches: list[tuple[float, int, list]] = []  # (received, flags, updates)
        self.ended = threading.Event()
        self.lock = threading.Lock()
        self.call = stub.SubscribeMarketData(pb.MarketDataRequest(symbols=symbols, depth=100))
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def _run(self) -> None:
        try:
            for b in self.call:
                with self.lock:
                    self.batches.append((time.monotonic(), b.flags, list(b.updates)))
        except grpc.RpcError:
            pass
        finally:
            self.ended.set()

    def snapshot(self) -> list[tuple[float, int, list]]:
        with self.lock:
            return list(self.batches)

    def wait(self, pred, timeout: float = 5.0) -> list[tuple[float, int, list]]:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            got = self.snapshot()
            if pred(got):
                return got
            time.sleep(0.01)
        raise AssertionError(f"timed out; batches so far: {self.snapshot()}")

    def wait_stalled(self) -> int:
        """Waits until nothing has arrived for 0.6 s (three heartbeat periods) and
        returns the number of batches so far. An idle stream writes a heartbeat every
        200 ms, so the silence means its thread is held by the stall file and will
        read the log only after the file is removed."""
        end = time.monotonic() + 10.0
        while time.monotonic() < end:
            got = self.snapshot()
            if got and time.monotonic() - got[-1][0] > 0.6:
                return len(got)
            time.sleep(0.05)
        raise AssertionError("the stream kept writing with the stall file present")

    def close(self) -> None:
        self.call.cancel()


def live(batch_updates: list) -> list[tuple[int, int, int, int]]:
    """(symbol, seq, price, qty) of the level and trade updates in a batch."""
    return [(u.symbol, u.seq, u.price, u.qty) for u in batch_updates if u.type in (LEVEL, TRADE)]


def rest(stub, symbol: int, oid: int, price: int, qty: int) -> tuple[int, int, int, int]:
    """A buy resting alone at a new price: one level update, (symbol, seq, price, qty)."""
    r = stub.Submit(
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW,
            side=pb.OrderRequest.BUY,
            symbol=symbol,
            order_id=oid,
            account=1,
            price=price,
            qty=qty,
        ),
        timeout=5,
    )
    assert len(r.events) == 1, r
    return (symbol, r.events[0].seq, price, qty)


def test_a_stalled_stream_catches_up_with_every_update_once_in_order(venue):
    stub, stall = venue
    s = Stream(stub, [0])
    try:
        s.wait(lambda b: len(b) >= 1)  # the snapshot
        stall.touch()
        before = s.wait_stalled()
        # 13 messages with updates, inside the 16-entry window: 10 on symbol 0 (wanted)
        # and 3 on symbol 1 (counted against the window, filtered out of the stream).
        want = []
        for k in range(10):
            want.append(rest(stub, 0, 100 + k, 1000 + k, k + 1))
            if k % 3 == 0:
                rest(stub, 1, 100 + k, 2000 + k, 1)
        time.sleep(0.3)
        assert len(s.snapshot()) == before, "a stalled stream wrote"
        stall.unlink()
        got = s.wait(lambda b: sum(len(live(u)) for _, _, u in b[before:]) >= len(want))
        after = [(f, live(u)) for _, f, u in got[before:]]
        assert all(f == 0 for f, _ in after), after
        # Everything it missed comes as one batch: every entry of it, not only the first.
        assert after[0][1] == want, after[0]
        assert [x for _, u in after for x in u] == want
        # Caught up and still live.
        more = rest(stub, 0, 200, 1100, 7)
        got = s.wait(lambda b: any(more in live(u) for _, _, u in b))
        assert [x for _, _, u in got[before:] for x in live(u)] == [*want, more]
        assert not s.ended.is_set()
    finally:
        stall.unlink(missing_ok=True)
        s.close()


def test_a_stream_further_behind_than_the_window_is_dropped_then_resubscribes(venue):
    stub, stall = venue
    s = Stream(stub, [])  # every symbol
    try:
        s.wait(lambda b: len(b) >= 1)
        stall.touch()
        before = s.wait_stalled()
        want = [rest(stub, k % 2, 300 + k, 3000 + k, 1) for k in range(QUEUE_MAX + 1)]
        stall.unlink()
        assert s.ended.wait(5.0), "an overrun stream was not ended"
        tail = s.snapshot()[before:]
        # One batch, the dropped flag, none of the entries it fell behind on.
        assert [(f, live(u)) for _, f, u in tail] == [(1, [])], tail
    finally:
        stall.unlink(missing_ok=True)
        s.close()
    # Resubscribing gives a snapshot that already holds every level it missed.
    again = Stream(stub, [])
    try:
        got = again.wait(lambda b: len(b) >= 1)
        snap = {(u.symbol, u.price, u.qty) for u in got[0][2] if u.type == SNAPSHOT}
        assert {(sym, px, q) for sym, _, px, q in want} <= snap
    finally:
        again.close()


def test_a_stream_exactly_one_window_behind_loses_nothing(venue):
    stub, stall = venue
    s = Stream(stub, [])
    try:
        s.wait(lambda b: len(b) >= 1)
        stall.touch()
        before = s.wait_stalled()
        want = [rest(stub, k % 2, 500 + k, 5000 + k, 2) for k in range(QUEUE_MAX)]
        stall.unlink()
        got = s.wait(lambda b: sum(len(live(u)) for _, _, u in b[before:]) >= len(want))
        assert [x for _, f, u in got[before:] for x in live(u)] == want
        assert all(f == 0 for _, f, _ in got[before:])
    finally:
        stall.unlink(missing_ok=True)
        s.close()


def test_an_idle_stream_gets_a_heartbeat_every_200_ms(venue):
    stub, _ = venue
    s = Stream(stub, [1])
    try:
        got = s.wait(lambda b: sum(1 for _, _, u in b if any(x.type == HEARTBEAT for x in u)) >= 4)
    finally:
        s.close()
    beats = [t for t, _, u in got if any(x.type == HEARTBEAT for x in u)]
    snap = got[0][0]
    assert beats[0] - snap < 0.4, beats[0] - snap
    gaps = [b - a for a, b in zip(beats, beats[1:], strict=False)]
    assert all(0.15 < g < 0.4 for g in gaps), gaps


def test_streams_on_every_sender_get_every_update_once_in_order(venue):
    # More streams than senders (2 by default): the first goes to the sender that
    # reads and encodes, the rest are spread over the others, which wait on it.
    stub, _ = venue
    streams = [Stream(stub, [0]) for _ in range(5)]
    try:
        for s in streams:
            s.wait(lambda b: len(b) >= 1)
        want = [rest(stub, 0, 970_000 + i, 50 + i, 1) for i in range(6)]
        for s in streams:
            got = s.wait(lambda b: sum(len(live(u)) for _, _, u in b) >= len(want))
            seen = [x for _, _, u in got for x in live(u)]
            assert seen == want, seen
    finally:
        for s in streams:
            s.close()


@pytest.mark.parametrize("idle_entries", [QUEUE_MAX // 2, 3 * QUEUE_MAX])
def test_a_first_stream_after_an_idle_spell_gets_every_later_update(venue, idle_entries):
    # With no stream anywhere the reader stops reading the log. A subscription wakes
    # it; it reads the backlog (or, past the window, restarts at the oldest entry the
    # log holds), and the new stream gets its snapshot, then every later update once.
    stub, _ = venue
    base = 800_000 + 1_000 * idle_entries
    time.sleep(0.5)  # earlier tests' streams are reaped, so the reader is idle
    missed = [rest(stub, k % 2, base + k, base // 100 + k, 3) for k in range(idle_entries)]
    s = Stream(stub, [])
    try:
        got = s.wait(lambda b: len(b) >= 1)
        snap = {(u.symbol, u.price, u.qty) for u in got[0][2] if u.type == SNAPSHOT}
        assert {(sym, px, q) for sym, _, px, q in missed} <= snap
        want = [rest(stub, k % 2, base + 500 + k, base // 100 + 500 + k, 4) for k in range(6)]
        got = s.wait(lambda b: sum(len(live(u)) for _, _, u in b[1:]) >= len(want))
        assert [x for _, f, u in got[1:] for x in live(u)] == want
        assert all(f == 0 for _, f, _ in got)
    finally:
        s.close()


def _thread_switches(pid: int, comm: str) -> int:
    for t in Path(f"/proc/{pid}/task").iterdir():
        if (t / "comm").read_text().strip() == comm:
            st = (t / "status").read_text()
            return int(st.split("voluntary_ctxt_switches:")[1].split()[0])
    raise AssertionError(f"no thread {comm} in {pid}")


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="needs Linux /proc")
def test_no_subscriber_means_no_sender_wake_per_order(tmp_path):
    # The reader (md-send-0) used to wake on every MdLog entry with nobody
    # subscribed: about 14,000 times a second at 50,000 orders/s (PR 96).
    (tmp_path / "s0").mkdir()
    port = free_port()
    p = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(port),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "2",
            "--log-dir",
            str(tmp_path / "s0"),
        ],
        stderr=subprocess.DEVNULL,
    )
    try:
        chan = grpc.insecure_channel(f"127.0.0.1:{port}")
        grpc.channel_ready_future(chan).result(timeout=10)
        stub = rpc.ExchangeStub(chan)
        before = _thread_switches(p.pid, "md-send-0")
        t0 = time.monotonic()
        for k in range(400):
            rest(stub, k % 2, 10 + k, 100 + k, 1)
        secs = time.monotonic() - t0
        woke = _thread_switches(p.pid, "md-send-0") - before
        # Idle, it wakes every 200 ms to check; allow that and some slack, far
        # below one wake per order.
        assert woke <= 10 + 10 * secs, (woke, secs)
        # A subscriber then gets the book and live updates.
        s = Stream(stub, [0])
        try:
            s.wait(lambda b: len(b) >= 1)
            more = rest(stub, 0, 9_000, 50, 2)
            s.wait(lambda b: any(more in live(u) for _, _, u in b))
        finally:
            s.close()
    finally:
        killed = stop([("exchange_server", p)], 10)
    assert not killed, killed


def test_a_first_stream_whose_reader_overruns_gets_its_updates(venue):
    # The reader resumes past the window: MdLog has dropped part of its backlog, so
    # Overrun restarts the ring at the oldest entry the log still holds. That entry
    # must not be after the new stream's cursor (restarting at the tail would be,
    # once anything is appended between the subscription and the reader's read).
    stub, stall = venue
    time.sleep(0.5)  # earlier tests' streams are reaped, so the reader is idle
    for k in range(3 * QUEUE_MAX):
        rest(stub, k % 2, 900_000 + k, 9_000 + k, 5)
    stall.touch()
    # Past one 200 ms idle wait, so the reader is held at the stall check and does
    # not read the moment the subscription wakes it.
    time.sleep(0.5)
    s = Stream(stub, [])
    try:
        time.sleep(0.3)  # registered; the stalled reader has not read since its idle spell
        want = [rest(stub, k % 2, 901_000 + k, 9_500 + k, 6) for k in range(3)]
        stall.unlink()
        got = s.wait(lambda b: sum(len(live(u)) for _, _, u in b[1:]) >= len(want))
        assert [x for _, _, u in got[1:] for x in live(u)] == want
        assert all(f == 0 for _, f, _ in got), [f for _, f, _ in got]
    finally:
        stall.unlink(missing_ok=True)
        s.close()
