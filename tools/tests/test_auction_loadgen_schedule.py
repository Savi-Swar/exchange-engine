"""auction_loadgen --schedule: when the gRPC load mode's calls are due.

A stub Auction service (Python, answers at once) stamps each call's arrival. With
`--schedule even` the calls arrive one every 1/R overall; with `burst` (the default,
the schedule of every result before 2026-12-23) the T threads send together, so calls
arrive in groups of T every T/R. Skipped unless the gRPC build exists.

The tolerances are loose on purpose: arrivals are stamped by a Python handler after
gRPC has delivered the call, on a shared CI runner, so a stamp can be a few ms late.
At R = 100 and T = 4 the two schedules differ by 10 ms between calls (even) against
0 within a group and 40 ms between groups (burst).
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from concurrent import futures
from pathlib import Path

import grpc
import pytest

from exchange_tools.pb import auction_pb2 as pb
from exchange_tools.pb import auction_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
LOADGEN = BUILD / "src" / "server" / "auction_loadgen"

pytestmark = pytest.mark.skipif(not LOADGEN.is_file(), reason="gRPC build not found")

RATE, THREADS, COUNT = 100, 4, 200  # 2 s of calls


class Stub(rpc.AuctionServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.arrivals: list[int] = []

    def RunAuction(self, request, context):  # noqa: N802 (gRPC method name)
        t = time.monotonic_ns()
        with self.lock:
            self.arrivals.append(t)
        return pb.AuctionResponse(id=request.id, client_tag=request.client_tag)

    def Stats(self, request, context):  # noqa: N802
        return pb.StatsResponse()


def run(tmp_path: Path, schedule: str | None) -> tuple[list[float], dict]:
    stub = Stub()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2 * THREADS))
    rpc.add_AuctionServicer_to_server(stub, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    try:
        out = tmp_path / f"lg-{schedule}.json"
        cmd = [str(LOADGEN), "--target", f"127.0.0.1:{port}", "--rate", str(RATE)]
        cmd += ["--count", str(COUNT), "--threads", str(THREADS), "--json", str(out)]
        if schedule:
            cmd += ["--schedule", schedule]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        assert r.returncode == 0, r.stdout + r.stderr
    finally:
        server.stop(grace=None)
    arr = sorted(stub.arrivals)
    assert len(arr) == COUNT
    gaps_ms = [(b - a) / 1e6 for a, b in zip(arr, arr[1:], strict=False)]
    return gaps_ms, json.loads(out.read_text())


def overall_rate(gaps_ms: list[float]) -> float:
    return len(gaps_ms) / (sum(gaps_ms) / 1e3)


def test_even_schedule_spaces_calls_one_per_interval(tmp_path):
    gaps, j = run(tmp_path, "even")
    assert j["schedule"] == "even"
    interval = 1e3 / RATE  # 10 ms
    assert 0.9 * RATE <= overall_rate(gaps) <= 1.1 * RATE
    gaps.sort()
    median = gaps[len(gaps) // 2]
    assert 0.6 * interval <= median <= 1.4 * interval, median
    # Burst would put 3 of every 4 gaps near 0; even leaves few under a fifth of the interval.
    near_zero = sum(1 for g in gaps if g < 0.2 * interval) / len(gaps)
    assert near_zero <= 0.2, near_zero


@pytest.mark.parametrize("schedule", [None, "burst"])
def test_burst_schedule_is_the_default_and_sends_groups_of_threads(tmp_path, schedule):
    gaps, j = run(tmp_path, schedule)
    assert j["schedule"] == "burst"
    group_gap = 1e3 * THREADS / RATE  # 40 ms between groups of THREADS calls
    assert 0.9 * RATE <= overall_rate(gaps) <= 1.1 * RATE
    # Inside a group of THREADS calls the gaps are near 0 (3 of every 4 gaps); between
    # groups, near 40 ms.
    near_zero = sum(1 for g in gaps if g < 0.1 * group_gap) / len(gaps)
    assert near_zero >= 0.6, near_zero
    wide = sum(1 for g in gaps if g > 0.5 * group_gap) / len(gaps)
    assert 0.15 <= wide <= 0.35, wide


def printed_schedule(rate: float, threads: int, k: int, schedule: str | None) -> dict:
    cmd = [
        str(LOADGEN),
        "--rate",
        repr(rate),
        "--threads",
        str(threads),
        "--print-schedule",
        str(k),
    ]
    if schedule:
        cmd += ["--schedule", schedule]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=True).stdout
    return {(int(t), int(i)): int(ns) for t, i, ns in (ln.split() for ln in out.splitlines())}


# Rates where a rounding change shows: R / T is not exact in binary at 10000/64, 20000/64
# and 1000/4 is, 2000/512 is the faulty-week cell's.
CASES = [(10000.0, 64), (20000.0, 64), (1000.0, 4), (2000.0, 512), (5000.0, 512)]


@pytest.mark.parametrize(("rate", "threads"), CASES)
@pytest.mark.parametrize("schedule", [None, "burst"])
def test_burst_due_times_are_bit_equal_to_the_old_schedule(rate, threads, schedule):
    # The expression every committed gRPC result ran with, in IEEE doubles as C++ does it:
    # static_cast<int64_t>(1e9 * static_cast<double>(i) / (rate / threads)).
    k = 400
    got = printed_schedule(rate, threads, k, schedule)
    per_thread_rate = rate / threads
    want = {(t, i): int(1e9 * float(i) / per_thread_rate) for t in range(threads) for i in range(k)}
    assert got == want


@pytest.mark.parametrize(("rate", "threads"), CASES)
def test_even_due_times_are_global_call_over_rate(rate, threads):
    k = 400
    got = printed_schedule(rate, threads, k, "even")
    want = {
        (t, i): int(1e9 * float(i * threads + t) / rate) for t in range(threads) for i in range(k)
    }
    assert got == want


@pytest.mark.parametrize("value", ["evn", "Even", "", "bursts"])
def test_a_bad_schedule_value_is_refused(value):
    r = subprocess.run(
        [str(LOADGEN), "--rate", "100", "--threads", "4", "--print-schedule", "1"]
        + ["--schedule", value],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 2 and "usage:" in r.stderr and r.stdout == ""
