"""The server registers no sync gRPC method, and an order client with no subscriber
does not stall.

With SubscribeMarketData on the callback API and the other methods sync (main from
PR 84 to this change), gRPC 1.51 left a sync reply waiting ~90 ms about once a
second whenever no callback stream was active: 9 of 1,000 Submits at 100/s, from
the Python SDK and the C++ client alike, on an unreplicated shard; 14 to 18 Submits
over 20 ms on a replicated one (bench/predictions/2026-12-11-no-sync-grpc.md).
Every method now runs on the callback API; serve() refuses a service with a sync
method, and on Linux the server has no sync-server thread at all.

Each kind of shard runs: the Python SDK at 100 orders/s for 5 s with no market-data
or drop-copy subscriber, and no Submit may take more than 20 ms in at least one of up
to 4 such rounds. The stall came about once a second, so it puts Submits over 20 ms in
every round. A loaded Mac's scheduling delay also puts them in some rounds, and at a
high enough load in all four:
- single round (main a90685c), verifier 2026-12-16, 1-minute load 3.2 to 5.5: 10 of 20
  runs failed; 13 of 40 shard-rounds had 1 to 87 Submits over 20 ms, 249 in all. Of the
  53 values the verifier's log kept (of 249), 52 were 20.0 to 33.8 ms, plus one first
  Submit of 1,614 ms.
- four rounds (head cd8f408), verifier, load 8.1 to 17.2: 5 of 9 runs of this file
  failed with a Submit over 20 ms in all four rounds (1 to 73 a round).
(tools/tests/evidence/flakes.md, tools/tests/evidence/nosync_stall_rounds.json.)

Where it runs (load_skip_reason): with CI or GITHUB_ACTIONS set, always, whatever the
load. Otherwise the test reads the 1-minute load average once, when it starts, and
skips with the load and the limit in its reason when the load is above half the core
count (above 5.0 on a 10-core Mac); at or below that it runs. A variable counts as set
unless it is empty, "0" or "false" in any case (GitHub Actions sets both to "true").
When it runs it prints `paced stall test ran: N rounds (<kind of shard>)` past pytest's
capture, so a CI log shows by name that it ran; CI's pytest step has -rs, so a skip
shows there with its reason. Only this test skips on load: the injected-stall tests
below and the Linux sync-thread check run wherever the gRPC build exists.

Detection limits: the test catches a stall present in every round, as the gRPC 1.51
stall was (about once a second for as long as the server ran). It misses a stall that
clears in any one of the 4 rounds: a 90 ms stall once a second in the first round only
passed. And a local run on a loaded machine does not judge at all: it skips, and only
CI or a quiet machine says anything about a stall. The old single-round test failed on
the first Submit over 20 ms.
test_a_90_ms_stall_in_every_round_fails_the_check runs the check itself against a
90 ms stall once a second (the server's EXCHANGE_TEST_SUBMIT_DELAY_* hook on every
100th order); test_a_round_detects_an_injected_stall runs one round with a 30 ms one.
The retry rule and the skip decision are pinned with scripted rounds (no server).
Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import contextlib
import io
import os
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace

import grpc
import pytest
from exchange_sdk import ExchangeClient
from exchange_sdk.client import BUY, SELL
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

RATE = 100  # orders/s
ORDERS = 500  # 5 s; the stall came about once a second
LIMIT_US = 20_000
ROUNDS = 4  # the test passes at the first round with no Submit over LIMIT_US


class Shard:
    """One unreplicated shard, or three replicas of one; `target` is the SDK's."""

    def __init__(self, root: Path, replicated: bool):
        n = 3 if replicated else 1
        self.kind = "replicated" if replicated else "unreplicated"
        self.ports = [free_port() for _ in range(n)]
        addrs = [f"127.0.0.1:{p}" for p in self.ports]
        # Raft over TCP on free ports too: the default (each port + 1000) can be taken
        # (grpc-build run 49968481606: "--raft-tcp 127.0.0.1:29392: Address already in use")
        raft = ",".join(f"127.0.0.1:{free_port()}" for _ in range(n))
        self.target = "|".join(addrs)
        self.procs = []
        for i, port in enumerate(self.ports):
            d = root / f"r{i}"
            d.mkdir(parents=True)
            extra = (
                ["--replicas", ",".join(addrs), "--replica-id", str(i), "--raft-tcp", raft]
                if replicated
                else []
            )
            self.procs.append(
                subprocess.Popen(
                    [str(SERVER), "--port", str(port), "--symbols", "2", "--log-dir", str(d)]
                    + extra,
                    stderr=(d / "stderr.log").open("wb"),
                )
            )
        self.root = root

    def stderr(self) -> str:
        return "\n".join(
            (self.root / f"r{i}" / "stderr.log").read_text(errors="replace")[-1500:]
            for i in range(len(self.procs))
        )

    def close(self) -> list[str]:
        """Stops every process; a line for each that needed the kill (procstop.stop)."""
        return stop([(f"exchange_server r{i}", p) for i, p in enumerate(self.procs)], 15)


@pytest.fixture(params=["unreplicated", "replicated"])
def shard(request, tmp_path):
    s = Shard(tmp_path, request.param == "replicated")
    yield s
    killed = s.close()
    assert not killed, killed
    for p in s.procs:
        assert p.returncode in (0, -15), s.stderr()


def ready_client(shard: Shard) -> ExchangeClient:
    """An SDK client whose first order was accepted (the replicas elected a leader)."""
    c = ExchangeClient([shard.target], account=7, timeout=5.0)
    end = time.monotonic() + 15
    while True:
        try:
            c.new(symbol=0, side=BUY, qty=1, price=90)
            return c
        except Exception:
            assert time.monotonic() < end, f"no order accepted\n{shard.stderr()}"
            time.sleep(0.1)


def paced_round(c: ExchangeClient, slow_qty: int = 0) -> list[tuple[int, int]]:
    """ORDERS Submits at RATE; returns (index, us) of each one over LIMIT_US. With
    slow_qty, every 100th order (one a second) has that qty, for the delay hook."""
    took = []
    t0 = time.perf_counter()
    for i in range(ORDERS):
        due = t0 + i / RATE
        while (now := time.perf_counter()) < due:
            time.sleep(due - now)
        a = time.perf_counter()
        qty = slow_qty if slow_qty and i % 100 == 50 else 1
        c.new(symbol=0, side=BUY if i % 2 else SELL, qty=qty, price=100)
        took.append((time.perf_counter() - a) * 1e6)
    return [(i, round(us)) for i, us in enumerate(took) if us > LIMIT_US]


def rounds_until_clean(c: ExchangeClient, slow_qty: int = 0) -> list[list[tuple[int, int]]]:
    """Paced rounds until one has no Submit over LIMIT_US, at most ROUNDS."""
    rounds = []
    while len(rounds) < ROUNDS and (not rounds or rounds[-1]):
        rounds.append(paced_round(c, slow_qty))
    return rounds


def check_no_stall(rounds: list[list[tuple[int, int]]]) -> None:
    assert not rounds[-1], f"every one of {ROUNDS} rounds of {ORDERS} had a Submit over " + (
        f"{LIMIT_US} us: " + "; ".join(f"{len(r)} slow, first {r[:5]}" for r in rounds)
    )


def on_ci(env: Mapping[str, str]) -> bool:
    """CI or GITHUB_ACTIONS is set: anything but empty, "0" or "false" (any case).
    GitHub Actions sets both to "true"."""
    return any(
        env.get(name, "").strip().lower() not in ("", "0", "false")
        for name in ("CI", "GITHUB_ACTIONS")
    )


def load_skip_reason(load_1m: float, cores: int, env: Mapping[str, str]) -> str | None:
    """Why the paced test does not run here, or None when it runs: on CI always;
    elsewhere only while the 1-minute load is at or below half the core count."""
    limit = cores / 2
    if on_ci(env) or load_1m <= limit:
        return None
    return (
        f"1-minute load {load_1m:.2f} is above {limit:.1f} (half of {cores} cores): "
        f"a {LIMIT_US // 1000} ms bound cannot be judged; CI runs this test"
    )


def test_paced_submits_do_not_stall_with_no_subscriber(shard, capsys):
    reason = load_skip_reason(os.getloadavg()[0], os.cpu_count() or 1, os.environ)
    if reason:
        pytest.skip(reason)
    c = ready_client(shard)
    rounds = rounds_until_clean(c)
    c.close()
    with capsys.disabled():  # past the capture: a passing test's line reaches the log
        print(f"\npaced stall test ran: {len(rounds)} rounds ({shard.kind})")
    check_no_stall(rounds)


SLOW = [(3, 25_000)]  # a scripted round with one Submit over LIMIT_US


def test_rounds_stop_at_the_first_clean_one_and_never_exceed_four(monkeypatch):
    """The retry rule itself, with scripted rounds (no server, no pacing). The
    verifier's test for PR 127."""

    def script(seq):
        it = iter(seq)
        monkeypatch.setattr(sys.modules[__name__], "paced_round", lambda c, slow_qty=0: next(it))

    script([SLOW, [], SLOW, SLOW, SLOW, SLOW, SLOW, SLOW])
    rounds = rounds_until_clean(None)
    assert rounds == [SLOW, []]  # stops at the first clean round
    check_no_stall(rounds)  # and that passes
    script([[], SLOW, SLOW, SLOW, SLOW, SLOW, SLOW, SLOW])
    assert rounds_until_clean(None) == [[]]
    script([SLOW] * 8)
    rounds = rounds_until_clean(None)
    assert rounds == [SLOW] * 4  # never more than four
    with pytest.raises(AssertionError, match="every one of 4 rounds"):
        check_no_stall(rounds)


def test_load_skip_decision():
    """Off CI: just above half the cores skips, at or below runs. On CI: always runs."""
    assert load_skip_reason(5.0, 10, {}) is None
    assert load_skip_reason(0.3, 10, {}) is None
    assert load_skip_reason(4.0, 8, {}) is None
    assert load_skip_reason(5.01, 10, {}) == (
        "1-minute load 5.01 is above 5.0 (half of 10 cores): "
        "a 20 ms bound cannot be judged; CI runs this test"
    )
    assert "load 4.01 is above 4.0 (half of 8 cores)" in load_skip_reason(4.01, 8, {})
    assert "load 17.20 is above 5.0 (half of 10 cores)" in load_skip_reason(17.2, 10, {})
    # an odd count: the limit is half of it, not half rounded down
    assert load_skip_reason(4.5, 9, {}) is None
    assert "load 4.60 is above 4.5 (half of 9 cores)" in load_skip_reason(4.6, 9, {})
    for name in ("CI", "GITHUB_ACTIONS"):
        for value in ("true", "TRUE", "1", "yes", "no"):  # anything else counts as set
            assert load_skip_reason(99.0, 10, {name: value}) is None, (name, value)
        for value in ("", " ", "0", "false", "False"):  # these do not count as set
            assert load_skip_reason(99.0, 10, {name: value}) is not None, (name, value)
            assert load_skip_reason(5.0, 10, {name: value}) is None, (name, value)
    assert load_skip_reason(99.0, 10, {"CI": "false", "GITHUB_ACTIONS": "true"}) is None
    assert load_skip_reason(99.0, 10, {"CI": "true", "GITHUB_ACTIONS": ""}) is None


class _PastCapture:
    """Stands in for capsys when the paced test is called directly: what the test
    prints inside disabled() lands in `shown`, as it would on the terminal."""

    def __init__(self):
        self.shown = io.StringIO()

    def disabled(self):
        return contextlib.redirect_stdout(self.shown)


def test_the_paced_test_skips_on_load_runs_on_ci_and_says_it_ran(monkeypatch, capsys):
    """The paced test's own wiring, with scripted rounds and no server: it reads the
    machine's load, core count and environment, skips before any round, and prints
    the "ran" line (rounds used, kind of shard) past the capture."""
    me = sys.modules[__name__]
    clients = []

    def ready(shard):
        clients.append(shard)
        return SimpleNamespace(close=lambda: None)

    def run(seq, load, env, raises=None, cores=10):
        """(skip reason or None, what the paced test showed past the capture)."""
        it = iter(seq)
        clients.clear()
        monkeypatch.setattr(me, "paced_round", lambda c, slow_qty=0: next(it))
        monkeypatch.setattr(me, "ready_client", ready)
        monkeypatch.setattr(os, "getloadavg", lambda: (load, 0.0, 0.0))
        monkeypatch.setattr(os, "cpu_count", lambda: cores)
        for name in ("CI", "GITHUB_ACTIONS"):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        out = _PastCapture()
        reason = None
        try:
            with pytest.raises(raises) if raises else contextlib.nullcontext():
                test_paced_submits_do_not_stall_with_no_subscriber(
                    SimpleNamespace(kind="unreplicated"), out
                )
        except pytest.skip.Exception as e:  # a skip here must not skip this test
            reason = str(e)
        return reason, out.shown.getvalue()

    reason, shown = run([SLOW] * 8, 9.3, {})
    assert "1-minute load 9.30 is above 5.0 (half of 10 cores)" in reason
    assert not clients and shown == ""  # skipped before any round
    # the machine's own core count: 4.5 runs on 10 cores and skips on 8
    reason, shown = run([[]], 4.5, {}, cores=8)
    assert "1-minute load 4.50 is above 4.0 (half of 8 cores)" in reason
    assert not clients and shown == ""
    ran = "\npaced stall test ran: {} rounds (unreplicated)\n"
    assert run([SLOW, []], 9.3, {"CI": "true"}) == (None, ran.format(2))
    assert run([[]], 9.3, {"GITHUB_ACTIONS": "true"}) == (None, ran.format(1))
    assert run([SLOW, SLOW, []], 5.0, {}) == (None, ran.format(3))  # a quiet machine runs it
    assert len(clients) == 1
    # four slow rounds fail, and the line comes before the verdict: a failing run shows it too
    assert run([SLOW] * 8, 5.0, {}, raises=AssertionError) == (None, ran.format(4))
    assert capsys.readouterr().out == ""  # nothing was left inside the capture


def stalled_shard(tmp_path, monkeypatch, ms: int) -> Shard:
    """An unreplicated shard whose qty-7 orders are applied `ms` late (test hook)."""
    monkeypatch.setenv("EXCHANGE_TEST_SUBMIT_DELAY_MS", str(ms))
    monkeypatch.setenv("EXCHANGE_TEST_SUBMIT_DELAY_QTY", "7")
    return Shard(tmp_path, replicated=False)


def test_a_90_ms_stall_in_every_round_fails_the_check(tmp_path, monkeypatch):
    """The stall the test guards against, once a second in every round: all ROUNDS
    rounds see it and check_no_stall fails (about 20 s)."""
    s = stalled_shard(tmp_path, monkeypatch, 90)
    try:
        c = ready_client(s)
        rounds = rounds_until_clean(c, slow_qty=7)
        c.close()
    finally:
        s.close()
    assert len(rounds) == ROUNDS, rounds
    for r in rounds:
        assert [i for i, _ in r if i % 100 == 50] == [50, 150, 250, 350, 450], r
    with pytest.raises(AssertionError, match=f"every one of {ROUNDS} rounds"):
        check_no_stall(rounds)


def test_a_round_detects_an_injected_stall(tmp_path, monkeypatch):
    """One round on an unreplicated shard with a 30 ms stall once a second (the
    server's EXCHANGE_TEST_SUBMIT_DELAY_* hook): every stalled Submit is over LIMIT_US."""
    s = stalled_shard(tmp_path, monkeypatch, 30)
    try:
        c = ready_client(s)
        slow = paced_round(c, slow_qty=7)
        c.close()
    finally:
        s.close()
    assert [i for i, _ in slow if i % 100 == 50] == [50, 150, 250, 350, 450], slow


def _stub(shard: Shard, i: int = 0):
    return rpc.ExchangeStub(grpc.insecure_channel(f"127.0.0.1:{shard.ports[i]}"))


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="Linux /proc only")
def test_no_sync_server_thread_after_every_method(shard):
    """gRPC starts its sync-server threads (grpcpp_sync_ser) only for a service with a
    sync method, so none may exist after every method (and Raft's Step) has run."""
    c = ready_client(shard)
    feed = _stub(shard).SubscribeMarketData(pb.MarketDataRequest(symbols=[0, 1]), timeout=5)
    next(feed)  # the snapshot batch
    for i in range(20):
        c.new(symbol=1, side=BUY if i % 2 else SELL, qty=1, price=200)
    for i in range(len(shard.procs)):
        _stub(shard, i).Info(pb.InfoRequest(), timeout=5)
    ex = _stub(shard).SubscribeExecutions(pb.ExecutionRequest(), timeout=1)
    with pytest.raises(grpc.RpcError):
        for _ in ex:  # runs until the 1 s deadline (heartbeats on a callback stream)
            pass
    reqs = [
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW,
            side=pb.OrderRequest.BUY,
            symbol=0,
            order_id=9_000 + k,
            account=3,
            price=80,
            qty=1,
            client_tag=k,
        )
        for k in range(5)
    ]
    leader = next(
        i
        for i in range(len(shard.procs))
        if _stub(shard, i).Info(pb.InfoRequest(), timeout=5).role in ("leader", "standalone")
    )
    got = [r.client_tag for r in _stub(shard, leader).SubmitStream(iter(reqs), timeout=10)]
    assert got == list(range(5))
    feed.cancel()
    c.close()
    for p in shard.procs:
        names = [(t / "comm").read_text().strip() for t in Path(f"/proc/{p.pid}/task").iterdir()]
        assert "grpcpp_sync_ser" not in names, sorted(set(names))
