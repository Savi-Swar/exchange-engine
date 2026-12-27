"""The second cross-host attempt's harness: connect-first loadgen, the unreplicated shard's
Batch trace and its summary, the path sampler, and the trace-cost A/B's summary.

The loadgen and shard tests need the gRPC build (they skip without it; CI and offload
run them); the rest are pure Python.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import select
import signal
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
LOADGEN = BUILD / "src" / "server" / "loadgen"
needs_build = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sts = load("serve_trace_summary")
ps = load("path_sampler")


# --- loadgen: connect, then stamp the start --------------------------------------------


def test_the_shared_client_connects_before_the_start_is_stamped():
    """Source order in loadgen_main.cpp: the shared/tick connect loop, then `start`."""
    src = (REPO / "src" / "server" / "loadgen_main.cpp").read_text()
    body = src[src.index("int main(") :]
    connect = body.index("c.fd = connect_tcp(c.target);")
    stamp = body.index("auto start = Clock::now() + std::chrono::milliseconds(300);")
    launch = body.index("threads.emplace_back(run_binary_shared")
    assert connect < stamp < launch
    assert body.count("auto start = Clock::now()") == 1


def shard(port: int, bport: int, logs: Path, extra: list[str] | None = None):
    logs.mkdir(parents=True, exist_ok=True)
    return subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shard", "0", "--shards", "1", "--symbols", "2",
         "--log-dir", str(logs), "--binary-port", str(bport), *(extra or [])],
        stdout=subprocess.DEVNULL, stderr=(logs.parent / f"{logs.name}.err").open("wb"),
    )  # fmt: skip


def wait_port(port: int, timeout: float = 15) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


def stop(p: subprocess.Popen) -> None:
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=15)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
        raise AssertionError("shard ignored SIGTERM") from None


@needs_build
@pytest.mark.timing
def read_through_line(p: subprocess.Popen, pattern: bytes, timeout: float) -> bytes:
    """p's stderr up to and including its first line matching pattern (re.match); fails if
    p exits or the line does not come within timeout."""
    got, deadline = b"", time.monotonic() + timeout
    fd = p.stderr.fileno()
    while time.monotonic() < deadline:
        if select.select([fd], [], [], 0.1)[0]:
            chunk = os.read(fd, 4096)
            if not chunk:
                break  # EOF: p exited
            got += chunk
            if any(re.match(pattern, ln) for ln in got.split(b"\n")[:-1]):
                return got
    raise AssertionError(f"no {pattern!r} line (rc {p.poll()}): {got.decode()[-2000:]}")


def test_a_slow_connect_is_not_a_backlog(tmp_path):
    """The shard starts listening 1 s after loadgen begins connecting: loadgen's first
    connect is refused and retried every 100 ms (connect_tcp), as 24 connects in a row are
    slow across hosts. Connecting first, the start comes after that time, so the run is not
    behind schedule by it (stamped first, it was about 1 s - 300 ms behind). The approved
    test delayed accept() by 50 ms per connection instead, but the kernel completes the
    handshake before accept(), so a slow accept() never slows connect(); a listener that
    refuses and then comes up late does, through connect_tcp's own retry.

    The 1 s counts from loadgen's "loadgen: N messages ..." line, which it prints after
    loading its input and just before it stamps connect_begin (loadgen_main.cpp). Counted
    from loadgen's launch, as before issue 229, its own startup came out of the window:
    connect_ns 656876000 once on a Mac."""
    port, bport = free_port(), free_port()
    out = tmp_path / "lg.json"
    t_launch = time.time_ns()
    lg = subprocess.Popen(
        [str(LOADGEN), "--targets", f"127.0.0.1:{bport}", "--input",
         str(REPO / "fixtures" / "flow_20k.bin"), "--count", "2000", "--mode", "binary",
         "--binary-client", "shared", "--rate", "10000", "--warmup", "0", "--json", str(out)],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )  # fmt: skip
    try:
        head = read_through_line(lg, rb"loadgen: \d+ messages, ", 30)
    except AssertionError:
        lg.kill()
        lg.wait()
        raise
    time.sleep(1.0)
    t_listen = time.time_ns()
    s = shard(port, bport, tmp_path / "s0")
    try:
        _, rest = lg.communicate(timeout=60)
    finally:
        stop(s)
    err = head + rest
    assert lg.returncode == 0, err.decode()[-2000:]
    r = json.loads(out.read_text())
    assert r["errors"] == 0 and r["messages"] == 2000
    assert r["connect_ns"] >= 0.8e9, r["connect_ns"]  # the refused connects counted
    assert r["start_unix_ns"] >= t_listen + 0.25e9, (r["start_unix_ns"] - t_launch) / 1e9
    assert r["max_behind_schedule_ns"] < 0.2e9, r["max_behind_schedule_ns"]


@needs_build
def test_connect_ns_is_zero_for_clients_that_connect_in_their_threads(tmp_path):
    port, bport = free_port(), free_port()
    s = shard(port, bport, tmp_path / "s0")
    try:
        wait_port(bport)
        out = tmp_path / "lg.json"
        r = subprocess.run(
            [str(LOADGEN), "--targets", f"127.0.0.1:{bport}", "--input",
             str(REPO / "fixtures" / "flow_20k.bin"), "--count", "500", "--mode", "binary",
             "--binary-client", "per-symbol", "--rate", "5000", "--warmup", "0",
             "--json", str(out)],
            capture_output=True, timeout=60,
        )  # fmt: skip
    finally:
        stop(s)
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    assert json.loads(out.read_text())["connect_ns"] == 0


# --- the unreplicated shard's Batch trace -----------------------------------------------


@needs_build
def test_an_unreplicated_shard_traces_every_request_it_answers(tmp_path):
    """--order-trace without --replicas: one Batch record per read; their request counts
    add up to every request loadgen sent, recv <= handled <= sent in each, the handler's
    stamp is taken before the send (a send() call lies between it and the last stamp),
    and the clock sidecar puts them on the wall clock inside the run."""
    port, bport = free_port(), free_port()
    logs = tmp_path / "s0"
    s = shard(port, bport, logs, ["--order-trace"])
    t0 = time.time_ns()
    try:
        wait_port(bport)
        out = tmp_path / "lg.json"
        r = subprocess.run(
            [str(LOADGEN), "--targets", f"127.0.0.1:{bport}", "--input",
             str(REPO / "fixtures" / "flow_20k.bin"), "--count", "3000", "--mode", "binary",
             "--rate", "20000", "--warmup", "0", "--json", str(out)],
            capture_output=True, timeout=60,
        )  # fmt: skip
    finally:
        stop(s)
    t1 = time.time_ns()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    sent = lg["messages"]
    assert lg["binary_client"] == "shared" and lg["connect_ns"] > 0  # connected, and timed
    recs, counts = sts.read_serve(logs / "order-trace.bin")
    assert counts["dropped"] == 0
    # the other records an unreplicated trace holds: LogWrite (7) and LogFlush (8), PR 186
    raw = (logs / "order-trace.bin").read_bytes()
    kinds = {r[0] for r in sts.REC.iter_unpack(raw[sts.HEAD.size :])}
    assert sts.BATCH in kinds and kinds <= {sts.BATCH, 7, 8}, kinds
    # the server's own Batch records, read field by field: requests from idx, then
    # recv returned, applied and send returned from t[1..3] (t[0] is the pass start)
    batch = [r for r in sts.REC.iter_unpack(raw[sts.HEAD.size :]) if r[0] == sts.BATCH]
    assert recs == [(r[7], r[8], r[9], r[4]) for r in batch]
    assert all(r[6] <= r[7] for r in batch)  # the pass began before its recv returned
    # and strictly before in some read: each read spends a recv() syscall between the two
    # stamps and the run has thousands of reads, so `any` cannot flake. A recv stamp filled
    # with the pass start would make every residence grow by the poll-to-recv time.
    assert any(r[6] < r[7] for r in batch)
    assert sum(n for *_, n in recs) == sent == 3000
    assert all(a <= b <= c for a, b, c, _ in recs)
    # handled -> sent spans a send() syscall; stamped after the send (S5), the handler
    # time sits one clock read before the last stamp. Medians of this gap, per run
    # (pre-merge figures, measured on Serve's handled -> sent gap; Batch stamps the same
    # two points, applied -> send returned):
    #   hosted Linux runner (offload 51716039794): 5.4 to 6.3 us, smallest gap 2.9 us
    #   (10 runs); with S5, 27 to 31 ns (5 runs, so the assert fails there);
    #   Mac: about 1.2 to 4.5 us, smallest 666 ns; with S5, 0 (41.67 ns clock ticks).
    # 300 ns sits about 10x under Linux's smallest gap and 10x over S5's median.
    gaps = sorted(c - b for _, b, c, _ in recs)
    assert gaps[len(gaps) // 2] >= 300, gaps[len(gaps) // 2]
    summ = sts.summarize([logs])
    assert summ["residence"]["requests"] == 3000
    secs = [x["unix_s"] for x in summ["per_second"]]
    assert t0 // 10**9 <= secs[0] <= secs[-1] <= t1 // 10**9
    assert sum(x["requests"] for x in summ["per_second"]) == 3000


@needs_build
def test_without_the_flag_the_shard_writes_no_trace(tmp_path):
    port, bport = free_port(), free_port()
    logs = tmp_path / "s0"
    s = shard(port, bport, logs)
    try:
        wait_port(bport)
    finally:
        stop(s)
    assert not (logs / "order-trace.bin").exists()
    assert not (logs / "order-trace-clock.json").exists()


# --- serve_trace_summary on hand-made files ---------------------------------------------


def write_trace(d: Path, recs: list[tuple], *, steady=1_000_000_000_000, unix=None, dropped=0):
    d.mkdir(parents=True, exist_ok=True)
    body = b"".join(sts.REC.pack(*r) for r in recs)
    (d / "order-trace.bin").write_bytes(
        sts.HEAD.pack(sts.MAGIC, sts.REC.size, len(recs), dropped) + body
    )
    unix = 1_766_620_800_000_000_000 if unix is None else unix
    (d / "order-trace-clock.json").write_text(json.dumps({"steady_ns": steady, "unix_ns": unix}))


def serve(t0: int, res: int, n: int, handled: int | None = None) -> tuple:
    """A Batch record: n requests read at t0 (the pass began 50 ns before), applied at
    t0 + handled, sent at t0 + res; its first request's tag is 11, nothing left unsent."""
    h = t0 + (res // 2 if handled is None else handled)
    return (sts.BATCH, 0, 0, 7, n, 11, t0 - 50, t0, h, t0 + res, 0)


def test_residence_is_weighted_by_the_requests_in_each_read(tmp_path):
    base = 1_000_000_000_000
    # 98 requests at 10 us in one read, 2 requests at 900 us in another
    write_trace(tmp_path / "a", [serve(base, 10_000, 98), serve(base + 1000, 900_000, 2)])
    s = sts.summarize([tmp_path / "a"])
    assert s["residence"]["requests"] == 100
    assert s["residence"]["p50_ns"] == 10_000
    assert s["residence"]["p99_ns"] == 900_000  # the 99th of 100 is in the slow read
    assert s["residence"]["max_ns"] == 900_000


def test_a_batch_record_is_read_from_idx_and_t1_to_t3(tmp_path):
    """Batch (order_trace.h): idx = requests, seq = the first request's tag, t = {pass
    start, recv returned, applied, send returned, bytes unsent}. Every field distinct."""
    rec = (sts.BATCH, 0, 0, 7, 5, 99, 1_000, 2_000, 3_500, 9_000, 64)
    write_trace(tmp_path / "a", [rec])
    recs, counts = sts.read_serve(tmp_path / "a" / "order-trace.bin")
    assert recs == [(2_000, 3_500, 9_000, 5)] and counts["other_kinds"] == 0
    s = sts.summarize([tmp_path / "a"])
    assert s["residence"]["requests"] == 5 and s["residence"]["max_ns"] == 7_000
    assert s["handler"]["max_ns"] == 1_500


def test_seconds_are_wall_clock_seconds_from_the_sidecar(tmp_path):
    steady, unix = 5_000_000_000, 1_766_620_800_000_000_000  # unix is a whole second
    recs = [serve(steady + 100, 1_000, 1), serve(steady + 1_500_000_000, 2_000, 3)]
    write_trace(tmp_path / "a", recs, steady=steady, unix=unix)
    s = sts.summarize([tmp_path / "a"])
    u = unix // 10**9
    assert [(x["unix_s"], x["requests"]) for x in s["per_second"]] == [(u, 1), (u + 1, 3)]


def test_shards_pool_and_other_kinds_are_counted_not_read(tmp_path):
    other = (1, 0, 0, 7, 5, 9, 1, 2, 3, 4, 0)  # an Entry record (replicated path)
    write_trace(tmp_path / "a", [serve(10**12, 5_000, 4), other], dropped=3)
    write_trace(tmp_path / "b", [serve(10**12, 7_000, 6)])
    s = sts.summarize([tmp_path / "a", tmp_path / "b"])
    assert s["residence"]["requests"] == 10 and s["dropped"] == 3
    assert s["per_shard"][0]["other_kinds"] == 1


def test_a_file_that_is_not_an_order_trace_is_refused(tmp_path):
    d = tmp_path / "a"
    write_trace(d, [serve(10**12, 5_000, 4)])
    raw = bytearray((d / "order-trace.bin").read_bytes())
    raw[0] ^= 1
    (d / "order-trace.bin").write_bytes(bytes(raw))
    with pytest.raises(ValueError, match="not an order trace"):
        sts.summarize([d])
    write_trace(d, [serve(10**12, 5_000, 4)])
    (d / "order-trace.bin").write_bytes((d / "order-trace.bin").read_bytes()[:-8])
    with pytest.raises(ValueError, match="announced"):
        sts.summarize([d])


def test_the_record_layout_matches_the_header():
    """TraceRec in server/order_trace.h: 64 bytes, Batch = 6."""
    h = (REPO / "src" / "server" / "order_trace.h").read_text()
    assert "static_assert(sizeof(TraceRec) == 64);" in h and sts.REC.size == 64
    assert re.search(r"Batch = 6,", h) and sts.BATCH == 6
    assert "0x3154524F'44524F45ULL" in h and sts.MAGIC == 0x3154524F44524F45


# --- path_sampler -----------------------------------------------------------------------

SNMP = (
    "Ip: Forwarding DefaultTTL\nIp: 1 64\n"
    "Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens PassiveOpens AttemptFails"
    " EstabResets CurrEstab InSegs OutSegs RetransSegs InErrs OutRsts InCsumErrors\n"
    "Tcp: 1 200 120000 -1 10 5 0 0 3 1000 2000 7 1 2 0\n"
    "Udp: InDatagrams NoPorts\nUdp: 5 6\n"
)
SS = (
    "ESTAB 0      0      10.0.0.2:43210 10.0.0.1:9101\n"
    "\t cubic wscale:7,7 rto:204 rtt:53.7/1.2 ato:40 mss:1380 cwnd:10 bytes_sent:100"
    " unacked:3 retrans:0/5 rcv_space:14600\n"
    "ESTAB 0      0      10.0.0.2:43212 10.0.0.1:9102\n"
    "\t cubic wscale:7,7 rto:204 rtt:61.2/2.0 ato:40 mss:1380 cwnd:10 unacked:9 retrans:1/2\n"
)


def test_snmp_tcp_counters_are_read_by_name():
    assert ps.parse_snmp(SNMP) == {"RetransSegs": 7, "InErrs": 1, "OutRsts": 2, "InSegs": 1000,
                                   "OutSegs": 2000}  # fmt: skip
    assert ps.parse_snmp("Ip: 1\n") == {}


def test_ss_lines_become_counts_with_no_endpoint_kept():
    r = ps.parse_ss(SS)
    assert r == {"sockets": 2, "rtt_ms_max": 61.2, "unacked_max": 9, "retrans_total": 7}
    assert "10.0.0" not in json.dumps(r) and "43210" not in json.dumps(r)


def test_the_ss_filter_names_the_side():
    assert ps.ss_filter([9101, 9102], False)[-1] == "( dport = :9101 or dport = :9102 )"
    assert ps.ss_filter([9101], True)[-1] == "( sport = :9101 )"


def test_seconds_fold_counter_deltas_and_gauge_maxima():
    sec = ps.Seconds()
    snmp = {"RetransSegs": 7, "InErrs": 1, "OutRsts": 2, "InSegs": 1000, "OutSegs": 2000}
    ss1 = {"sockets": 2, "rtt_ms_max": 53.0, "unacked_max": 3, "retrans_total": 5}
    ss2 = {"sockets": 2, "rtt_ms_max": 70.0, "unacked_max": 1, "retrans_total": 8}
    wg = dict.fromkeys(ps.WG_FIELDS, 0)
    sec.add(100, snmp, ss1, wg)
    sec.add(100, {**snmp, "RetransSegs": 9, "InSegs": 1500}, ss2, {**wg, "rx_dropped": 4})
    sec.add(101, {**snmp, "RetransSegs": 9, "InSegs": 1600}, ss2, {**wg, "rx_dropped": 4})
    a, b = sec.rows
    assert a["samples"] == 2 and a["tcp"]["RetransSegs"] == 2 and a["tcp"]["InSegs"] == 500
    assert a["rtt_ms_max"] == 70.0 and a["unacked_max"] == 3 and a["retrans"] == 3
    assert a["wg"]["rx_dropped"] == 4
    assert b["tcp"]["InSegs"] == 100 and b["retrans"] == 0 and b["wg"]["rx_dropped"] == 0


def test_the_sampler_writes_its_file_and_its_own_cpu_on_sigterm(tmp_path):
    out = tmp_path / "path.json"
    p = subprocess.Popen(
        [sys.executable, "-I", str(REPO / "scripts" / "path_sampler.py"), "--out", str(out),
         "--ports", "1", "--hz", "20"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )  # fmt: skip
    end = time.monotonic() + 10
    while not out.exists() and time.monotonic() < end:
        time.sleep(0.1)
    time.sleep(1.2)
    p.send_signal(signal.SIGTERM)
    so, se = p.communicate(timeout=10)
    assert p.returncode == 0, se.decode()[-2000:]
    assert so == b""  # nothing printed: ss lines never leave the process
    d = json.loads(out.read_text())
    assert d["hz"] == 20 and d["ports"] == 1 and d["cpu_s"] >= 0
    assert len(d["per_second"]) >= 2 and sum(r["samples"] for r in d["per_second"]) >= 20


# --- trace_cost_ab's summary ------------------------------------------------------------


@pytest.fixture(scope="module")
def tcab():
    pytest.importorskip("numpy")
    return load("trace_cost_ab")


def runs(ab_p99, ab_cpu, aa_p99, aa_cpu, rounds=3):
    """Synthetic runs: each block's B arm reads its A arm plus the given difference."""
    out = []
    for r in range(rounds):
        for block, (a, b), dp, dc in (("ab", ("off", "on"), ab_p99, ab_cpu),
                                      ("aa", ("aa_x", "aa_y"), aa_p99, aa_cpu)):  # fmt: skip
            for arm in (a, b, b, a):
                p99 = 100_000 + (dp * 1000 if arm == b else 0)
                cpu = 10.0 * (1 + (dc / 100 if arm == b else 0))
                out.append({"round": r, "block": block, "arm": arm, "rc": 0,
                            "rtt": {"p99_ns": p99}, "cpu": {"us_per_order": cpu}})  # fmt: skip
    return out


def test_a_cost_inside_a_quiet_floor_is_within(tcab):
    s = tcab.summary(runs(ab_p99=5, ab_cpu=1.0, aa_p99=2, aa_cpu=0.3))
    assert s["p99_us"]["ab_median"] == pytest.approx(5) and s["p99_us"][
        "aa_floor"
    ] == pytest.approx(2)
    assert s["cpu_pct"]["ab_median"] == pytest.approx(1.0)
    assert s["verdict"] == "within"


def test_a_floor_wider_than_the_bound_cannot_resolve_it_so_it_is_over(tcab):
    s = tcab.summary(runs(ab_p99=1, ab_cpu=0.1, aa_p99=25, aa_cpu=0.1))
    assert not s["p99_us"]["resolvable"] and s["verdict"] == "over"


def test_a_cost_past_the_bound_is_over(tcab):
    s = tcab.summary(runs(ab_p99=1, ab_cpu=3.0, aa_p99=1, aa_cpu=0.2))
    assert s["cpu_pct"]["resolvable"] and not s["cpu_pct"]["within"] and s["verdict"] == "over"


def test_the_ab_and_aa_blocks_alternate_their_order(tcab):
    assert tcab.order(("off", "on"), 0) == ["off", "on", "on", "off"]
    assert tcab.order(("off", "on"), 1) == ["on", "off", "off", "on"]


def test_client_quantiles_skip_the_warmup(tcab, tmp_path):
    np = pytest.importorskip("numpy")
    recs = np.zeros(6, tcab.CLIENT_DT)
    recs["seq"] = [0, 1, 2, 3, 4, 5]
    recs["sent"] = 0
    recs["got"] = [9_000, 9_000, 100, 200, 300, 400]
    p = tmp_path / "t.bin"
    p.write_bytes(struct.pack("<4Q", tcab.CLIENT_MAGIC, 32, 6, 0) + recs.tobytes())
    q = tcab.client_quantiles(p, warmup_per_conn=2)
    assert q["count"] == 4 and q["max_ns"] == 400 and q["p50_ns"] == 200


# --- rules the docstrings state (Verifier 1, PR 194) ------------------------------------


def rounds_of(ab_p99, aa_p99, ab_cpu=None, aa_cpu=None):
    """Synthetic runs with a per-round difference: B arm = A arm + d (us of p99, % CPU)."""
    n = len(ab_p99)
    ab_cpu = ab_cpu or [0.1] * n
    aa_cpu = aa_cpu or [0.1] * n
    out = []
    for r in range(n):
        for block, (a, b), dp, dc in (("ab", ("off", "on"), ab_p99[r], ab_cpu[r]),
                                      ("aa", ("aa_x", "aa_y"), aa_p99[r], aa_cpu[r])):  # fmt: skip
            for arm in (a, b, b, a):
                p99 = 200_000 + (dp * 1000 if arm == b else 0)
                cpu = 10.0 * (1 + (dc / 100 if arm == b else 0))
                out.append({"round": r, "block": block, "arm": arm, "rc": 0,
                            "rtt": {"p99_ns": p99}, "cpu": {"us_per_order": cpu}})  # fmt: skip
    return out


def test_the_floor_is_the_largest_absolute_aa_difference(tcab):
    # median 2.0, largest signed 5.0, largest in size -12.0
    s = tcab.summary(rounds_of([1, 1, 1, 1], [3, -12, 5, 1]))
    assert s["p99_us"]["aa_floor"] == pytest.approx(12.0)


def test_the_cost_is_the_median_round(tcab):
    s = tcab.summary(rounds_of([1, 2, 30, 3], [0.5] * 4))
    assert s["p99_us"]["ab_median"] == pytest.approx(2.5)
    assert s["p99_us"]["ab_range"] == [pytest.approx(1), pytest.approx(30)]


def test_a_failed_run_is_not_counted(tcab):
    rs = rounds_of([1, 2, 3], [0.5] * 3)
    # round 2's A/B block: one "on" run failed, with a figure that would move the median
    bad = next(x for x in rs if x["round"] == 2 and x["arm"] == "on")
    bad.update(rc=1, rtt={"p99_ns": 10**9})
    s = tcab.summary(rs)
    assert "ab_p99_us_diff" not in s["rounds"][2] and s["p99_us"]["rounds"] == 2
    assert s["p99_us"]["ab_median"] == pytest.approx(1.5)


def test_one_run_per_arm_is_refused(tcab):
    rs = rounds_of([1, 2, 3], [0.5] * 3)
    rs.remove(next(x for x in rs if x["round"] == 1 and x["arm"] == "off"))
    s = tcab.summary(rs)
    assert "ab_p99_us_diff" not in s["rounds"][1] and s["p99_us"]["rounds"] == 2
    assert "aa_p99_us_diff" in s["rounds"][1]


def test_the_bounds_are_the_ruling_s_and_which_side_they_fall(tcab):
    """2% CPU per order and 20 us of p99 (the coordinator's ruling). The floor must be
    under the bound (equal cannot resolve it); the cost may equal it."""
    assert (tcab.BOUND_CPU_PCT, tcab.BOUND_P99_US) == (2.0, 20.0)
    at_floor = tcab.summary(rounds_of([1] * 3, [20, 1, 1]))
    assert not at_floor["p99_us"]["resolvable"] and at_floor["verdict"] == "over"
    at_cost = tcab.summary(rounds_of([20, 20, 20], [1] * 3))
    assert at_cost["p99_us"]["within"] and at_cost["verdict"] == "within"
    over = tcab.summary(rounds_of([20.001] * 3, [1] * 3))
    assert not over["p99_us"]["within"] and over["verdict"] == "over"
    cpu_at = tcab.summary(rounds_of([1] * 3, [1] * 3, ab_cpu=[2.0] * 3, aa_cpu=[0.5] * 3))
    assert cpu_at["cpu_pct"]["within"]


def test_unanswered_orders_stay_out_of_the_client_quantiles(tcab, tmp_path):
    np = pytest.importorskip("numpy")
    recs = np.zeros(5, tcab.CLIENT_DT)
    recs["seq"] = [0, 1, 2, 3, 4]
    recs["sent"] = 1_000
    recs["got"] = [1_100, 1_200, 0, 1_300, 0]  # got 0: never answered
    p = tmp_path / "t.bin"
    p.write_bytes(struct.pack("<4Q", tcab.CLIENT_MAGIC, 32, 5, 0) + recs.tobytes())
    q = tcab.client_quantiles(p, warmup_per_conn=0)
    assert q["count"] == 3 and q["max_ns"] == 300 and q["p50_ns"] == 200


def test_per_second_rows_hold_residence_and_handler_quantiles_hold_handler(tmp_path):
    base = 1_000_000_000_000
    # residence 800 us, handler 5 us: the two differ
    write_trace(tmp_path / "a", [serve(base, 800_000, 10, handled=5_000)])
    s = sts.summarize([tmp_path / "a"])
    assert s["per_second"][0]["p99_ns"] == 800_000 and s["per_second"][0]["max_ns"] == 800_000
    assert s["residence"]["p99_ns"] == 800_000
    assert s["handler"]["p99_ns"] == 5_000 and s["handler"]["max_ns"] == 5_000


def test_the_weighted_quantile_takes_the_value_that_reaches_q_exactly():
    # half the weight at 10, half at 20: p50 needs 50 of 100, reached at 10
    assert sts.wquantiles([(10, 50), (20, 50)])["p50_ns"] == 10
    assert sts.wquantiles([(10, 49), (20, 51)])["p50_ns"] == 20


def test_the_per_second_rtt_keeps_the_largest_sample_not_the_last():
    sec = ps.Seconds()
    snmp = {k: 0 for k in ps.SNMP_FIELDS}
    for rtt, socks in ((50.0, 3), (90.0, 5), (60.0, 4)):
        sec.add(100, snmp, {"sockets": socks, "rtt_ms_max": rtt, "unacked_max": 0,
                            "retrans_total": 0}, None)  # fmt: skip
    (row,) = sec.rows
    assert row["rtt_ms_max"] == 90.0 and row["sockets_max"] == 5


def test_the_sampler_s_own_cpu_includes_its_children():
    """own_cpu_s counts finished children (the ss processes) as well as itself."""
    c0 = ps.own_cpu_s()
    subprocess.run([sys.executable, "-c",
                    "import time\nt = time.process_time()\n"
                    "while time.process_time() - t < 0.3: pass"], check=True)  # fmt: skip
    assert ps.own_cpu_s() - c0 >= 0.25


def test_a_missing_block_gives_no_figure_and_an_over_verdict(tcab):
    rs = rounds_of([1, 1, 1], [1, 1, 1])
    no_aa = tcab.summary([x for x in rs if x["block"] == "ab"])
    assert no_aa["p99_us"]["aa_floor"] is None and not no_aa["p99_us"]["resolvable"]
    assert no_aa["verdict"] == "over"
    no_ab = tcab.summary([x for x in rs if x["block"] == "aa"])
    assert no_ab["p99_us"]["ab_median"] is None and no_ab["p99_us"]["ab_range"] is None
    assert not no_ab["p99_us"]["within"] and no_ab["verdict"] == "over"


def test_a_floor_of_exactly_zero_resolves(tcab):
    s = tcab.summary(rounds_of([1, 1, 1], [0, 0, 0], aa_cpu=[0.0] * 3))
    assert s["p99_us"]["aa_floor"] == 0 and s["p99_us"]["resolvable"]
    assert s["cpu_pct"]["aa_floor"] == 0 and s["verdict"] == "within"


def test_round_differences_keep_their_stated_digits(tcab):
    s = tcab.summary(rounds_of([1.23456], [0.5], ab_cpu=[1.23456]))
    assert s["rounds"][0]["ab_p99_us_diff"] == 1.2346  # 4 digits of us
    assert s["rounds"][0]["ab_cpu_pct_diff"] == 1.235  # 3 digits of percent


def test_the_alternation_follows_the_round_s_parity(tcab):
    assert [tcab.order(("a", "b"), r)[0] for r in range(4)] == ["a", "b", "a", "b"]


def client_file(tcab, path, rtts, *, magic=None, size=32):
    np = pytest.importorskip("numpy")
    recs = np.zeros(len(rtts), tcab.CLIENT_DT)
    recs["seq"] = np.arange(len(rtts))
    recs["sent"] = 1_000
    recs["got"] = 1_000 + np.asarray(rtts)
    head = struct.pack("<4Q", tcab.CLIENT_MAGIC if magic is None else magic, size, len(rtts), 0)
    path.write_bytes(head + recs.tobytes())
    return path


def test_client_quantiles_are_nearest_rank(tcab, tmp_path):
    q = tcab.client_quantiles(client_file(tcab, tmp_path / "t.bin", range(1, 1001)), 0)
    assert (q["p50_ns"], q["p99_ns"], q["p999_ns"], q["max_ns"]) == (500, 990, 999, 1000)
    one = tcab.client_quantiles(client_file(tcab, tmp_path / "u.bin", [7]), 0)
    assert one == {"count": 1, "p50_ns": 7, "p99_ns": 7, "p999_ns": 7, "max_ns": 7}


def test_a_client_file_with_a_wrong_magic_or_record_size_is_refused(tcab, tmp_path):
    with pytest.raises(ValueError, match="not a loadgen trace"):
        tcab.client_quantiles(client_file(tcab, tmp_path / "a.bin", [5], magic=1), 0)
    with pytest.raises(ValueError, match="not a loadgen trace"):
        tcab.client_quantiles(client_file(tcab, tmp_path / "b.bin", [5], size=64), 0)


def test_a_sample_with_no_socket_info_keeps_zeros_and_no_rtt():
    assert ps.parse_ss("") == {"sockets": 0, "rtt_ms_max": None, "unacked_max": 0,
                               "retrans_total": 0}  # fmt: skip
    bare = ps.parse_ss("ESTAB 0 0 a:1 b:2\n\t cubic wscale:7,7 mss:1380\n")
    assert bare == {"sockets": 1, "rtt_ms_max": None, "unacked_max": 0, "retrans_total": 0}
    sec = ps.Seconds()
    sec.add(100, {}, {"sockets": 0, "rtt_ms_max": None, "unacked_max": 0, "retrans_total": 0},
            None)  # fmt: skip
    (row,) = sec.rows
    assert row["sockets_max"] == 0 and row["unacked_max"] == 0
    assert "rtt_ms_max" not in row and "wg" not in row  # no RTT read, no WireGuard asked


def test_a_counter_missing_from_one_sample_is_skipped_not_guessed():
    sec = ps.Seconds()
    sec.add(100, {"InSegs": 10}, None, None)
    sec.add(100, {"InSegs": 15, "InErrs": 4}, None, None)
    sec.add(100, {"InSegs": 18, "InErrs": 6}, None, None)
    (row,) = sec.rows
    assert row["tcp"]["InSegs"] == 8 and row["tcp"]["InErrs"] == 2


def test_residence_quantiles_are_nearest_rank_and_an_empty_trace_has_none(tmp_path):
    base = 1_000_000_000_000
    write_trace(tmp_path / "a", [serve(base + i, 1_000 * (i + 1), 1) for i in range(1000)])
    r = sts.summarize([tmp_path / "a"])["residence"]
    assert (r["p50_ns"], r["p99_ns"], r["p999_ns"], r["max_ns"]) == (
        500_000, 990_000, 999_000, 1_000_000)  # fmt: skip
    write_trace(tmp_path / "b", [])
    assert sts.summarize([tmp_path / "b"])["residence"] == {"requests": 0}


def test_the_sampler_s_own_cpu_counts_its_system_time():
    import resource

    def own():
        s = resource.getrusage(resource.RUSAGE_SELF)
        return s.ru_utime, s.ru_stime

    c0, (u0, s0) = ps.own_cpu_s(), own()
    end = time.monotonic() + 0.4
    while time.monotonic() < end:
        os.stat(".")  # a system call: system time, not user time
    c1, (u1, s1) = ps.own_cpu_s(), own()
    assert s1 - s0 > 0.02  # the loop did run in the kernel
    assert c1 - c0 == pytest.approx((u1 - u0) + (s1 - s0), abs=0.01)
