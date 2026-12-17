"""The gateway, not the client, enforces a per-session message rate and reply buffer.

Follow-up to the fairness fix (test_fix_gateway_fairness.py): bounding each read
stops one session from holding the poll thread, but every message still costs a
synchronous Submit, so a few flooding sessions slow everyone. Real venues throttle
at the gateway. Each session gets a token bucket (--max-msg-rate per second, at most
--msg-burst); an order, cancel or replace that finds it empty is answered with a
BusinessMessageReject (35=j, 380=0, 58="throttle limit exceeded") and never reaches a
shard. A session whose unread replies pass --max-out-bytes is disconnected.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import time

import pytest
from test_fix_gateway_shutdown import GATEWAY, SERVER, free_port, shard, wait_port

from exchange_tools import procstop
from exchange_tools.fixclient import FixClient, FixTimeout

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

RATE, BURST = 200, 50  # per session
# Evidence runs: FIX_THROTTLE_JSON=<dir> writes every per-order latency and the
# flooder/gateway counts there; FIX_THROTTLE_OFF=1 starts the gateway with the
# throttle off (the test then fails, as it should). See evidence/fix_gateway_throttle.md.
EVIDENCE_DIR = os.environ.get("FIX_THROTTLE_JSON")
THROTTLE_OFF = os.environ.get("FIX_THROTTLE_OFF") == "1"
FLOODERS, FLOOD = 4, 5000  # sessions that send as fast as the socket takes it, orders each
QUIET_ORDERS, QUIET_GAP_S = 40, 0.02  # the well-behaved session: 50 msgs/s, under RATE


def gateway(sp: int, gp: int, *flags: str) -> subprocess.Popen:
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2", *flags],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    wait_port(gp)
    return gw


def stop(gw: subprocess.Popen) -> dict:
    killed = procstop.stop([("fix_gateway", gw)], 10)
    out, _ = gw.communicate()
    assert not killed, killed
    return json.loads(out.strip().splitlines()[-1])


def quiet_latencies_ms(c: FixClient, tag: str) -> list[float]:
    """Send QUIET_ORDERS resting sells, one every QUIET_GAP_S; time each to its ER."""
    out = []
    for i in range(QUIET_ORDERS):
        cl = f"{tag}{i}"
        t0 = time.perf_counter()
        c.new_order(cl, "SYM1", "2", qty=1, price=10_000 + i)
        c.expect("8", timeout=5, **{"11": cl})
        out.append((time.perf_counter() - t0) * 1000)
        time.sleep(QUIET_GAP_S)
    assert not [m for m in c.inbox if m.get(35) == b"j"], "the quiet session was throttled"
    return out


# Each flooder is its own process: as threads they would share the quiet client's GIL
# and the test would measure Python, not the gateway.
FLOOD_SCRIPT = """
import json, sys, time
from exchange_tools.fixclient import FixClient
port, n, count = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
c = FixClient("127.0.0.1", port, sender=f"FLOOD{n}", timeout=30)
c.logon(reset=True)
print("ready", flush=True)
t0 = time.monotonic()
for i in range(count):
    c.new_order(f"f{n}-{i}", "SYM0", "1", qty=1, price=1 + i % 50)
ers = rejects = 0
bad = []
while ers + rejects < count:
    m = c.recv(30)
    if m.get(35) == b"8":
        ers += 1
    elif m.get(35) == b"j":
        rejects += 1
        if m.get(380) != b"0" or m.get(58) != b"throttle limit exceeded" or m.get(372) != b"D":
            bad.append(str(m))
took = time.monotonic() - t0
print(json.dumps({"ers": ers, "rejects": rejects, "seconds": took, "bad": bad[:3]}))
"""


def flooders(port: int) -> list[subprocess.Popen]:
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", FLOOD_SCRIPT, str(port), str(n), str(FLOOD)],
            stdout=subprocess.PIPE,
            text=True,
        )
        for n in range(FLOODERS)
    ]
    for p in procs:
        assert p.stdout.readline().strip() == "ready"
    return procs


def test_flooding_sessions_are_rejected_and_a_quiet_one_keeps_its_latency(tmp_path):
    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "s")
    limits = ["--max-msg-rate", "0"] if THROTTLE_OFF else ["--max-msg-rate", str(RATE)]
    gw = gateway(sp, gp, *limits, "--msg-burst", str(BURST))
    try:
        q = FixClient("127.0.0.1", gp, sender="QUIET", timeout=5)
        q.logon(reset=True)
        alone = quiet_latencies_ms(q, "a")
        procs = flooders(gp)
        time.sleep(0.2)  # flooders are sending
        busy = quiet_latencies_ms(q, "b")
        results = [json.loads(p.communicate(timeout=60)[0].strip().splitlines()[-1]) for p in procs]
        stats = stop(gw)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    med_alone, med_busy = statistics.median(alone), statistics.median(busy)
    if EVIDENCE_DIR:
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        out = os.path.join(EVIDENCE_DIR, f"throttle-{'off' if THROTTLE_OFF else 'on'}-{stamp}.json")
        with open(out, "w") as f:
            json.dump(
                {
                    "utc": stamp,
                    "throttle": "off" if THROTTLE_OFF else "on",
                    "rate_per_s": 0 if THROTTLE_OFF else RATE,
                    "burst": BURST,
                    "flooders": FLOODERS,
                    "orders_per_flooder": FLOOD,
                    "quiet_gap_s": QUIET_GAP_S,
                    "load_avg_after": os.getloadavg(),
                    "quiet_median_ms": {"alone": med_alone, "beside_flooders": med_busy},
                    "quiet_latency_ms": {"alone": alone, "beside_flooders": busy},
                    "flooder_results": results,
                    "gateway_stats": stats,
                },
                f,
                indent=1,
            )
    print(
        f"quiet session median {med_alone:.2f} ms alone, {med_busy:.2f} ms beside "
        f"{FLOODERS} flooders (max {max(busy):.2f} ms); flooders {results}; "
        f"throttle_rejects {stats['throttle_rejects']}"
    )
    assert len(results) == FLOODERS
    for r in results:
        assert not r["bad"], r["bad"]
        # The bucket admits the burst plus RATE per second, plus slack for timing.
        assert r["ers"] <= BURST + RATE * r["seconds"] + 20, r
        assert r["rejects"] >= FLOOD // 2, r
    assert stats["throttle_rejects"] == sum(r["rejects"] for r in results)
    # Throttle off, this median was 14-23 ms in 3 runs (evidence/throttle/*.json).
    assert med_busy < med_alone + 10.0, (med_alone, med_busy)


def test_a_session_that_never_reads_is_disconnected(tmp_path):
    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "s")
    gw = gateway(sp, gp, "--max-msg-rate", "0", "--max-out-bytes", "65536")
    try:
        c = FixClient("127.0.0.1", gp, sender="NOREAD", timeout=5)
        c.logon(reset=True)
        closed = False
        try:
            for i in range(50_000):  # ~12 MB of ExecutionReports, never read while sending
                c.new_order(f"n{i}", "SYM0", "1", qty=1, price=1 + i % 50)
        except OSError:
            closed = True  # the gateway closed the socket under us
        if not closed:
            try:
                while True:
                    c.recv(10)  # whatever was in flight, then EOF
            except (ConnectionError, OSError):
                closed = True
            except FixTimeout:
                pass
        assert closed, "the gateway kept a session that never read its replies"
        # Others are still served.
        o = FixClient("127.0.0.1", gp, sender="OTHER", timeout=5)
        o.logon(reset=True)
        o.new_order("o1", "SYM1", "2", qty=1, price=10_000)
        o.expect("8", **{"11": "o1"})
        stats = stop(gw)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    assert stats["slow_consumer_closes"] == 1, stats


@pytest.mark.parametrize(
    "flag,value",
    [
        ("--max-msg-rate", "abc"),
        ("--max-msg-rate", "1000x"),
        ("--max-msg-rate", ""),
        ("--max-msg-rate", "-1"),
        ("--max-msg-rate", "nan"),
        ("--max-cancel-rate", "inf"),
        ("--msg-burst", "0"),
        ("--max-out-bytes", "16M"),
    ],
)
def test_a_bad_limit_refuses_to_start(flag, value):
    """A typo must stop the gateway, never silently turn a limit off."""
    p = subprocess.run(
        [str(GATEWAY), "--port", str(free_port()), "--targets", "127.0.0.1:1", "--symbols", "2"]
        + [flag, value],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert p.returncode == 2, (p.returncode, p.stderr)
    assert flag in p.stderr, p.stderr


def test_a_throttled_session_can_still_cancel(tmp_path):
    """Cancels have their own bucket: a session out of order tokens can pull its orders."""
    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "s")
    gw = gateway(
        sp, gp, "--max-msg-rate", "1", "--msg-burst", "5", "--max-cancel-rate", "1",
        "--cancel-burst", "3",
    )  # fmt: skip
    try:
        c = FixClient("127.0.0.1", gp, sender="CANCELS", timeout=5)
        c.logon(reset=True)
        for i in range(5):  # the whole order burst: five resting sells
            c.new_order(f"r{i}", "SYM1", "2", qty=1, price=10_000 + i)
            c.expect("8", **{"11": f"r{i}", "150": "0"})
        for i in range(10):  # the order bucket is empty now
            c.new_order(f"x{i}", "SYM1", "2", qty=1, price=20_000 + i)
            c.expect("j", **{"379": f"x{i}", "372": "D"})
        for i in range(3):  # cancels still go through, up to their own burst
            c.cancel(f"c{i}", f"r{i}", "SYM1", "2")
            c.expect("8", **{"11": f"c{i}", "150": "4"})
        c.cancel("c3", "r3", "SYM1", "2")  # and their bucket has a limit too
        c.expect("j", **{"379": "c3", "372": "F"})
        stats = stop(gw)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    assert stats["throttle_rejects"] == 11, stats
