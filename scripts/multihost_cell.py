#!/usr/bin/env python3
"""3 shards on one GitHub runner, the client on another: the multi-host cell.

bench/predictions/2026-12-17-multihost-cell.md. Two jobs of .github/workflows/multihost.yml
run this, one per role:

  multihost_cell.py --role shards --build build --addr-out addr/a.json \\
      --peer-file peer/peer.json --out a.json
  multihost_cell.py --role client --build build --input flow.bin --addr-out addr/b.json \\
      --peer-file peer/peer.json --out result.json

Both open the tunnel as scripts/multihost_probe.py does: a UDP hole punch through each
runner's NAT, then kernel WireGuard on the punched port (keys made by root per run;
only public keys are exchanged). Then the client drives everything over a small TCP
control channel to the shard runner (10.99.0.1:40200). Each row is one loadgen run:

  remote  loadgen on the client runner, 3 shards on the shard runner, over the tunnel;
          100 48-byte TCP ping-pongs over the tunnel just before and just after
  local   loadgen and 3 shards on the client runner, over loopback

each with an engine arm and an echo arm (--echo), 3 blocks of 4 in rotated order.
Engine rows replay every shard's input log and compare it with the shard's events.
The client writes the result (rows, both runners' machine facts) to --out and prints
each row as a ROUND_JSON line. Linux only (reads /proc).

Since bench/predictions/2026-12-24-multihost-trace.md:
  --rows remote    only the remote rows (3 blocks of engine and echo, alternating)
  --trace          remote loadgen runs write --trace (one record per answered order); the
                   runner reduces it to exact nearest-rank quantiles (all measured orders
                   after the warmup, sends before and from --steady-from-s, per second)
                   and deletes it: only aggregates leave the runner
  --probe-hz H     an open-loop tunnel probe: 48-byte timestamped messages at H per second
                   on their own TCP connection to the shard runner's echo server, during
                   each remote loadgen run (concurrent) and for --idle-probe-s before and
                   after it (idle); the 100 closed-loop ping-pongs stay as they were
Since bench/predictions/2026-12-25-multihost-connect-first.md:
  --steady-late-ms L  the steady window of a row opens at the first whole second k >= 2
                   after the first send such that every order sent in second k - 1 went
                   out at most L ms after its intended time (loadgen's schedule, read from
                   its start_steady_ns and workers: message i of a connection is due at
                   start + i / (rate / workers)); the trace also records every second's
                   sends (warmup included), its largest lateness and per-Unix-second RTT
  --diag-blocks N  after the scored rows, N blocks of diagnostic rows (engine and echo)
                   that also run the shards with --order-trace and scripts/path_sampler.py
                   on both runners; only per-second aggregates leave either runner
                   (scripts/serve_trace_summary.py), and the two runners' wall clocks
                   are compared over the control channel before the first row and after
                   the last
The tunnel's punch follows multihost_probe.plan (an endpoint-dependent NAT on one side
is punched through from that side, the other learns its address), and the NAT pair
drawn is recorded. A tunnel that never comes up is written as data (`tunnel_error`, no
rows) and the process exits 0.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib.util
import json
import os
import platform
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("multihost_probe", HERE / "multihost_probe.py")
probe = importlib.util.module_from_spec(spec)
sys.modules["multihost_probe"] = probe
spec.loader.exec_module(probe)
_sts = importlib.util.spec_from_file_location("serve_trace_summary",
                                              HERE / "serve_trace_summary.py")  # fmt: skip
serve_trace = importlib.util.module_from_spec(_sts)
_sts.loader.exec_module(serve_trace)

SHARD_IP, CLIENT_IP = probe.TUNNEL["a"], probe.TUNNEL["b"]
CONTROL_PORT, ECHO_PORT = 40200, 40100
# The client's wait for each shard reply on the control channel. A traced diagnostic stop
# (the shards' --order-trace write, 3 log replays, the residence summary) outlasted the 5 s
# socket limit of multihost_probe.connect in run 51816551771; minutes, never forever.
CONTROL_REPLY_S = 300.0
REMOTE_PORTS = {
    "grpc": 50051,
    "binary": 50061,
}  # shard i: base + i, on the shard runner
LOCAL_PORTS = {"grpc": 51051, "binary": 51061}  # on the client runner


def order(blocks: int) -> list[tuple[int, str, str]]:
    """(block, where, arm): block k runs the four cells rotated left by k."""
    cells = [
        ("remote", "engine"),
        ("local", "echo"),
        ("remote", "echo"),
        ("local", "engine"),
    ]
    return [(k, *cells[(k + i) % 4]) for k in range(blocks) for i in range(4)]


def remote_order(blocks: int) -> list[tuple[int, str, str]]:
    """(block, "remote", arm): engine then echo in even blocks, echo then engine in odd."""
    return [
        (k, "remote", arm)
        for k in range(blocks)
        for arm in (("engine", "echo") if k % 2 == 0 else ("echo", "engine"))
    ]


def machine() -> dict:
    model = ""
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            model = line.split(":", 1)[1].strip()
            break
    where = probe.cloud_region()
    return {
        "cpu_model": model,
        "cpus": os.cpu_count(),
        "cloud": where["cloud"],
        "region": where["region"],
        "platform": platform.platform(),
        "load_1m": round(os.getloadavg()[0], 2),
    }


def cpu_s(pid: int) -> float:
    """utime + stime of a process, in seconds, from /proc."""
    f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def wait_port(port: int, proc: subprocess.Popen, timeout: float = 20) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"shard exited rc={proc.returncode}: {proc.stderr.read()[-2000:]}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never opened")


def three_ports(p: int | list[int]) -> list[int]:
    """Shard i's port: base + i on the cell's runners, or a list of 3 given ports
    (tests: each one checked free, never a base whose neighbours nobody checked)."""
    if isinstance(p, int):
        return [p + i for i in range(3)]
    if len(p) != 3 or len(set(p)) != 3:
        raise ValueError(f"3 distinct ports needed, got {p}")
    return list(p)


class Shards:
    """3 exchange_server processes with fresh log directories."""

    def __init__(self, build: Path, work: Path, name: str, arm: str, ports: dict, symbols: int,
                 trace: bool = False):  # fmt: skip
        self.build, self.arm, self.dirs, self.procs = build, arm, [], []
        self.trace = trace
        self.gports = three_ports(ports["grpc"])
        self.bports = three_ports(ports["binary"])
        for i in range(3):
            d = work / f"{name}-s{i}"
            d.mkdir(parents=True)
            args = [
                str(build / "src/server/exchange_server"),
                "--port",
                str(self.gports[i]),
                "--shard",
                str(i),
                "--shards",
                "3",
                "--symbols",
                str(symbols),
                "--log-dir",
                str(d),
                "--binary-port",
                str(self.bports[i]),
            ]
            if arm == "echo":
                args.append("--echo")
            if trace:
                args.append("--order-trace")  # writes into the log directory at shutdown
            p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
            self.dirs.append(d)
            self.procs.append(p)
        for p, port in zip(self.procs, self.bports, strict=True):
            wait_port(port, p)
        self.t0, self.c0 = time.monotonic(), [cpu_s(p.pid) for p in self.procs]

    def stop(self) -> dict:
        el = time.monotonic() - self.t0
        cores = [
            round((cpu_s(p.pid) - c) / el, 3) for p, c in zip(self.procs, self.c0, strict=True)
        ]
        for p in self.procs:
            p.send_signal(signal.SIGTERM)
        for p in self.procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        out = {"shard_cores": cores, "logs_replay_identical": None}
        if self.arm == "engine":
            same = []
            for d in self.dirs:
                r = subprocess.run(
                    [
                        str(self.build / "src/replay/replay"),
                        str(d / "input.bin"),
                        "--out",
                        str(d / "replayed.bin"),
                    ],
                    capture_output=True,
                )
                same.append(
                    r.returncode == 0
                    and (d / "replayed.bin").read_bytes() == (d / "events.bin").read_bytes()
                )
            out["logs_replay_identical"] = same
        if self.trace:
            # per-second residence on this runner; the per-read records go with the dirs
            try:
                out["residence"] = serve_trace.summarize(self.dirs)
            except (OSError, ValueError, KeyError) as e:
                out["residence_error"] = f"{type(e).__name__}: {e}"
        for d in self.dirs:
            shutil.rmtree(d, ignore_errors=True)
        return out


def echo_server(ip: str, port: int) -> None:
    """Echo 48-byte messages back, any number of connections (the tunnel ping-pong)."""
    ls = socket.create_server((ip, port))

    def serve(c: socket.socket) -> None:
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with c:
            while (d := c.recv(probe.MSG, socket.MSG_WAITALL)) and len(d) == probe.MSG:
                c.sendall(d)

    def loop() -> None:
        while True:
            c, _ = ls.accept()
            threading.Thread(target=serve, args=(c,), daemon=True).start()

    threading.Thread(target=loop, daemon=True).start()


def pingpong(ip: str, port: int, n: int = 100) -> dict:
    c = probe.connect(ip, port)
    c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    c.settimeout(10)
    msg, rtts = b"x" * probe.MSG, []
    with c:
        for _ in range(n):
            t = time.perf_counter()
            c.sendall(msg)
            c.recv(probe.MSG, socket.MSG_WAITALL)
            rtts.append((time.perf_counter() - t) * 1e3)
    q = sorted(rtts)
    return {
        "n": n,
        "p50_ms": round(statistics.median(q), 3),
        "p99_ms": round(q[min(n - 1, int(0.99 * n))], 3),
        "max_ms": round(q[-1], 3),
    }


QS_BP = {"p50": 5000, "p90": 9000, "p99": 9900, "p999": 9990}


def nearest_rank(s: list[int], p_bp: int) -> int:
    """src/exchange/histogram.h nearest_rank on a sorted list: the smallest value with at
    least p_bp / 100 percent at or below it, rank ceil(p_bp x N / 10000) in integers."""
    n = len(s)
    return s[min(max((p_bp * n + 9999) // 10000, 1), n) - 1]


def quantiles(vals: list[int]) -> dict:
    if not vals:
        return {"count": 0}
    s = sorted(vals)
    return {**{f"{k}_ns": nearest_rank(s, bp) for k, bp in QS_BP.items()},
            "max_ns": s[-1], "count": len(s)}  # fmt: skip


def bucket_lower(v: int) -> int:
    """The lower bound of v's bucket in src/exchange/histogram.h (16 per power of two)."""
    if v < 16:
        return v
    e = v.bit_length() - 1
    return (v >> (e - 4)) << (e - 4)


TRACE_MAGIC = 0x31494C4344524F45  # "EORDCLI1"
TRACE_REC = struct.Struct("<IIQqq")  # symbol, pad, sequence on its connection, sent, got


def steady_start(late_by_second: dict[int, int], steady_from_s: float, whole: int,
                 late_limit_ns: int) -> int | None:  # fmt: skip
    """The first whole second k >= steady_from_s (and k <= whole, the run's last whole
    second boundary) such that second k - 1 sent at least one order and none of its
    orders went out more than late_limit_ns after its intended time; None if none."""
    k = max(1, -(-int(steady_from_s * 1e9) // 1_000_000_000))
    while k <= whole:
        late = late_by_second.get(k - 1)
        if late is not None and late <= late_limit_ns:
            return k
        k += 1
    return None


def trace_summary(path: Path, steady_from_s: float, hist: dict | None = None,
                  sched: dict | None = None) -> dict:  # fmt: skip
    """Exact RTT quantiles from loadgen --trace (steady_clock ns; RTT = answer received
    minus the stamp taken just before the request's send(), as loadgen's histogram has
    it). Measured = sequence >= the warmup per connection, as loadgen counts. t0 is the
    first send of the run, warmup included; `steady` = measured orders sent at or after
    t0 + steady_from_s, `first` = measured orders sent before it.

    With `sched` (--steady-late-ms): `steady` opens at steady_start's second instead
    (`steady_from_s_effective`; no steady orders if it is None), `first` stays before
    t0 + steady_from_s, and the summary adds each second's sends, warmup included, with
    the largest lateness among them, and measured RTT per Unix second (loadgen's
    start_unix_ns minus start_steady_ns converts the trace's clock)."""
    b = path.read_bytes()
    magic, size, n, warm = struct.unpack_from("<4Q", b, 0)
    if magic != TRACE_MAGIC or size != TRACE_REC.size or len(b) != 32 + n * size:
        raise RuntimeError(f"{path.name}: not a loadgen trace ({magic:#x}, {size}, {n})")
    t0, last = None, None
    rtt, steady, first = [], [], []
    per: dict[int, list[int]] = {}
    recs = list(TRACE_REC.iter_unpack(memoryview(b)[32:]))
    del b
    t0 = min(r[3] for r in recs)
    last = max(r[3] for r in recs)
    cut = t0 + int(steady_from_s * 1e9)
    extra: dict = {}
    if sched is not None:
        # sched: loadgen's start_steady_ns and start_unix_ns, its per-connection rate
        # (rate / workers) and the lateness limit of the steady-window rule
        start, prate = sched["start_steady_ns"], sched["per_connection_rate"]
        to_unix = sched["start_unix_ns"] - start
        sends: dict[int, int] = {}
        late_s: dict[int, int] = {}
        for _sym, _pad, seq, sent, _got in recs:
            k = (sent - t0) // 1_000_000_000
            late = max(0, sent - (start + int(seq * 1e9 / prate)))
            sends[k] = sends.get(k, 0) + 1
            late_s[k] = max(late_s.get(k, 0), late)
        whole = (last - t0) // 1_000_000_000
        k_star = steady_start(late_s, steady_from_s, whole, int(sched["late_limit_ms"] * 1e6))
        cut = t0 + k_star * 1_000_000_000 if k_star is not None else last + 1
        extra = {
            "steady_from_s_effective": k_star,
            "late_limit_ms": sched["late_limit_ms"],
            "whole_seconds": whole,
            "max_late_ns": max(late_s.values()),
            "t0_unix_ns": t0 + to_unix,
            "last_send_unix_ns": last + to_unix,
            "sends_per_second": [
                {"second": k, "sends": sends[k], "max_late_ns": late_s[k]} for k in sorted(sends)
            ],
        }
        per_unix: dict[int, list[int]] = {}
    first_cut = t0 + int(steady_from_s * 1e9)
    for _sym, _pad, seq, sent, got in recs:
        if seq < warm:
            continue
        x = got - sent
        rtt.append(x)
        if sched is None:
            (steady if sent >= cut else first).append(x)
        else:
            if sent >= cut:
                steady.append(x)
            if sent < first_cut:
                first.append(x)
            per_unix.setdefault((sent + to_unix) // 1_000_000_000, []).append(x)
        per.setdefault((sent - t0) // 1_000_000_000, []).append(x)
    out = {
        "records": n,
        "warmup_per_connection": warm,
        "t0_ns": t0,
        "last_send_ns": last,
        "steady_from_s": steady_from_s,
        "rtt": quantiles(rtt),
        "steady_rtt": quantiles(steady),
        "first_rtt": quantiles(first),
        "per_second": [
            {
                "second": k,
                **{
                    q: v
                    for q, v in quantiles(per[k]).items()
                    if q in ("p50_ns", "p99_ns", "max_ns", "count")
                },
            }
            for k in sorted(per)
        ],  # fmt: skip
        **extra,
    }
    if sched is not None:
        out["per_unix_second"] = [
            {"unix_s": u, **{q: v for q, v in quantiles(per_unix[u]).items()
                             if q in ("p99_ns", "max_ns", "count")}}
            for u in sorted(per_unix)
        ]  # fmt: skip
    if hist:
        out["histogram_count_agrees"] = hist.get("count") == len(rtt)
        out["histogram_bucket_agrees"] = {
            q: bucket_lower(out["rtt"][f"{q}_ns"]) == hist.get(f"{q}_ns") for q in QS_BP if rtt
        }
    return out


class Prober:
    """Open-loop tunnel probe: a 48-byte message carrying (sequence, send time) every
    1/hz s on one TCP connection to the shard runner's echo server, each timed on its
    return. Send times are time.monotonic_ns(), CLOCK_MONOTONIC on Linux, the clock
    loadgen's steady_clock trace uses, so windows can be cut by the trace's send times.
    A sender that falls behind sends at once and keeps its schedule."""

    def __init__(self, ip: str, port: int, hz: float):
        self.c = probe.connect(ip, port)
        self.c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.period = int(1e9 / hz)
        self.start_ns = time.monotonic_ns()
        self.samples: list[tuple[int, int]] = []
        self.sent = 0
        self.stop_ev = threading.Event()
        self.tx = threading.Thread(target=self._send, daemon=True)
        self.rx = threading.Thread(target=self._recv, daemon=True)
        self.tx.start()
        self.rx.start()

    def _send(self) -> None:
        nxt = time.monotonic_ns()
        pad = b"\0" * (probe.MSG - 16)
        while not self.stop_ev.is_set():
            now = time.monotonic_ns()
            if now < nxt:
                time.sleep((nxt - now) / 1e9)
            t = time.monotonic_ns()
            try:
                self.c.sendall(struct.pack("<Qq", self.sent, t) + pad)
            except OSError:
                return
            self.sent += 1
            nxt += self.period

    def _recv(self) -> None:
        while True:
            try:
                d = self.c.recv(probe.MSG, socket.MSG_WAITALL)
            except OSError:
                return
            if len(d) != probe.MSG:
                return
            _seq, t = struct.unpack_from("<Qq", d)
            self.samples.append((t, time.monotonic_ns() - t))

    def stop(self, drain_s: float = 5.0) -> dict:
        self.stop_ev.set()
        self.tx.join()
        t0 = time.monotonic()
        while len(self.samples) < self.sent and time.monotonic() - t0 < drain_s:
            time.sleep(0.01)
        with contextlib.suppress(OSError):
            self.c.shutdown(socket.SHUT_RDWR)
        self.c.close()
        self.rx.join(2)
        return {"sent": self.sent, "received": len(self.samples)}

    def window(self, lo: int | None = None, hi: int | None = None) -> dict:
        return quantiles(
            [r for t, r in self.samples if (lo is None or t >= lo) and (hi is None or t <= hi)]
        )

    def per_unix_second(self, lo: int, hi: int, to_unix: int) -> list[dict]:
        """p99, max and count of the samples sent in [lo, hi] (monotonic ns), per Unix
        second of their send time (monotonic + to_unix)."""
        by: dict[int, list[int]] = {}
        for t, r in self.samples:
            if lo <= t <= hi:
                by.setdefault((t + to_unix) // 1_000_000_000, []).append(r)
        return [
            {"unix_s": u, **{q: v for q, v in quantiles(by[u]).items()
                             if q in ("p99_ns", "max_ns", "count")}}
            for u in sorted(by)
        ]  # fmt: skip


PROBE_SETTLE_S = 0.5  # a new probe connection's first sends wait on TCP's opening window


def idle_probe(ip: str, port: int, hz: float, seconds: float) -> dict:
    """The tunnel with nothing else on it: `seconds` of probes after PROBE_SETTLE_S."""
    pr = Prober(ip, port, hz)
    time.sleep(PROBE_SETTLE_S + seconds)
    counts = pr.stop()
    return {**counts, "settle_s": PROBE_SETTLE_S,
            "rtt": pr.window(pr.start_ns + int(PROBE_SETTLE_S * 1e9))}  # fmt: skip


def loadgen(build: Path, ip: str, ports: list[int], a, js: Path, trace: Path | None = None) -> dict:
    args = [
        str(build / "src/server/loadgen"),
        "--targets",
        ",".join(f"{ip}:{p}" for p in ports),
        "--input",
        str(a.input),
        "--rate",
        str(a.rate),
        "--warmup",
        str(a.warmup),
        "--mode",
        "binary",
        "--binary-client",
        "shared",
        "--json",
        str(js),
    ]
    if trace is not None:
        args += ["--trace", str(trace)]
    t0 = time.monotonic()
    r = subprocess.run(args, capture_output=True, text=True)
    lg = json.loads(js.read_text()) if js.exists() else {}
    return {
        "rc": r.returncode,
        "wall_s": round(time.monotonic() - t0, 2),
        "loadgen": lg,
        "loadgen_tail": (r.stdout + r.stderr)[-1500:] if r.returncode else "",
    }


class Sampler:
    """scripts/path_sampler.py beside one diagnostic row, until stop(): per-second
    counters only (ss's lines, which name both ends, never leave it). Its stderr is
    discarded, so nothing it might print reaches a log."""

    def __init__(self, work: Path, name: str, ports: list[int], local: bool):
        self.out = work / f"{name}-path.json"
        args = [sys.executable, "-I", str(HERE / "path_sampler.py"), "--out", str(self.out),
                "--ports", ",".join(str(p) for p in ports), "--wg", "wg0"]  # fmt: skip
        if local:
            args.append("--local")
        self.p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop(self) -> dict:
        self.p.send_signal(signal.SIGTERM)
        try:
            self.p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.p.kill()
            self.p.wait()
        try:
            d = json.loads(self.out.read_text())
        except (OSError, ValueError) as e:
            d = {"error": type(e).__name__}
        self.out.unlink(missing_ok=True)
        d["rc"] = self.p.returncode
        return d


def clock_offset(c: socket.socket, inbox, n: int = 5) -> dict:
    """The shard runner's wall clock minus this one's, over the control channel: n
    exchanges, the one with the shortest round trip kept. offset = shard time minus
    the midpoint of the client's send and receive; its error is at most half that
    round trip (`bound_ns`)."""
    best = None
    for _ in range(n):
        t1 = time.time_ns()
        send(c, {"cmd": "clock"})
        t = next(inbox)["unix_ns"]
        t2 = time.time_ns()
        if best is None or t2 - t1 < best[1] - best[0]:
            best = (t1, t2, t)
    t1, t2, t = best
    return {"offset_ns": t - (t1 + t2) // 2, "bound_ns": (t2 - t1 + 1) // 2, "n": n}


def tunnel(a, side: str, info: dict) -> dict:
    """The probe's punch + WireGuard, then wait until the peer answers over the tunnel.
    Fills `info` as it goes (the NAT pair first), so a failure still leaves the data."""
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    u.bind(("0.0.0.0", a.udp_port))
    pub = probe.new_key()
    maps = [probe.stun(u, s) for s in probe.STUN_SERVERS]
    ports = {tuple(m["mapped"]) for m in maps if "mapped" in m}
    me = {
        "side": side,
        "stun": maps,
        "endpoint_independent_mapping": probe.eim(maps),
        "where": probe.cloud_region(),
        "public_ip": next(iter(ports))[0] if ports else None,
        "mapped_port": next(iter(ports))[1] if len(ports) == 1 else None,
        "wg_pub": pub,
    }
    a.addr_out.parent.mkdir(parents=True, exist_ok=True)
    a.addr_out.write_text(json.dumps(me))
    t0 = time.monotonic()
    while not a.peer_file.exists():
        if time.monotonic() - t0 > a.peer_wait_s:
            raise RuntimeError("peer addresses never arrived")
        time.sleep(0.5)
    peer = json.loads(a.peer_file.read_text())
    how = probe.plan(me, peer)
    info["nat"] = probe.nat_pair(me, peer, how)
    if how["mode"] == "none":
        raise RuntimeError("neither side has a single mapped UDP port")
    punched = probe.punch(u, tuple(how["target"]), 10, side)
    info["punch"] = {k: v for k, v in punched.items() if k not in ("peer", "learned")}
    u.close()
    ep = how["target"] if how["mode"] in ("both", "to-peer") else punched["learned"]
    probe.wg_up(side, a.udp_port, peer, ep)
    other = probe.TUNNEL["b" if side == "a" else "a"]
    t0 = time.monotonic()
    while subprocess.run(["ping", "-c", "1", "-W", "1", other], capture_output=True).returncode:
        if time.monotonic() - t0 > 60:
            raise RuntimeError("no ping across the tunnel in 60 s")
    info["tunnel_up_s"] = round(time.monotonic() - t0, 1)
    return info


def send(c: socket.socket, obj: dict) -> None:
    c.sendall((json.dumps(obj) + "\n").encode())


def lines(c: socket.socket):
    buf = b""
    while True:
        d = c.recv(65536)
        if not d:
            return
        buf += d
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            yield json.loads(line)


def shard_role(a, work: Path) -> dict:
    echo_server(SHARD_IP, ECHO_PORT)
    ls = socket.create_server((SHARD_IP, CONTROL_PORT))
    ls.settimeout(a.peer_wait_s)
    c, _ = ls.accept()
    send(c, {"machine": machine()})
    current, served, sampler = None, [], None
    for msg in lines(c):
        if msg["cmd"] == "clock":
            send(c, {"unix_ns": time.time_ns()})
        elif msg["cmd"] == "start":
            try:
                diag = bool(msg.get("diag"))
                current = Shards(a.build, work, msg["name"], msg["arm"], REMOTE_PORTS, a.symbols,
                                 trace=diag)  # fmt: skip
                sampler = Sampler(work, msg["name"], current.bports, local=True) if diag else None
                send(
                    c,
                    {
                        "ok": True,
                        "ports": current.bports,
                        "load_1m": round(os.getloadavg()[0], 2),
                    },
                )
            except RuntimeError as e:
                send(c, {"ok": False, "error": str(e)})
        elif msg["cmd"] == "stop":
            path = sampler.stop() if sampler else None
            sampler = None
            res = current.stop() if current else {"error": "no shards running"}
            if path is not None:
                res["path_shards"] = path
            res["load_1m"] = round(os.getloadavg()[0], 2)
            current = None
            served.append(msg["name"])
            send(c, res)
        elif msg["cmd"] == "bye":
            send(c, {"ok": True})
            break
    return {"served": served}


def control_channel(ip: str, port: int, wait_s: float = 120) -> socket.socket:
    """The client's control connection: connect attempts as multihost_probe.connect makes
    them (5 s each, retried for wait_s), then each reply waited for up to CONTROL_REPLY_S."""
    c = probe.connect(ip, port, wait_s=wait_s)
    c.settimeout(CONTROL_REPLY_S)
    return c


def client_role(a, work: Path, info: dict) -> dict:
    c = control_channel(SHARD_IP, CONTROL_PORT, wait_s=120)
    inbox = lines(c)
    shard_machine = next(inbox)["machine"]
    me = machine()
    rows = []
    diag_blocks = getattr(a, "diag_blocks", 0)
    late_ms = getattr(a, "steady_late_ms", None)
    clocks = {"before": clock_offset(c, inbox)} if diag_blocks else None
    plan_ = remote_order(a.blocks) if a.rows == "remote" else order(a.blocks)
    plan_ = [(*x, False) for x in plan_] + [(*x, True) for x in remote_order(diag_blocks)]
    for block, where, arm, diag in plan_:
        name = f"{'diag' if diag else where}-{arm}-{block}"
        js = work / f"{name}.json"
        row = {
            "block": block,
            "where": where,
            "arm": arm,
            "load_1m_before": round(os.getloadavg()[0], 2),
        }
        if diag:
            row["diag"] = True
        if where == "remote":
            row["tunnel_before"] = pingpong(SHARD_IP, ECHO_PORT)
            if a.probe_hz:
                row["probe_idle_before"] = idle_probe(SHARD_IP, ECHO_PORT, a.probe_hz,
                                                      a.idle_probe_s)  # fmt: skip
            send(c, {"cmd": "start", "name": name, "arm": arm, **({"diag": True} if diag else {})})
            started = next(inbox)
            if not started.get("ok"):
                raise RuntimeError(f"{name}: {started}")
            row["shard_load_1m_before"] = started["load_1m"]
            tr = work / f"{name}.trace" if a.trace else None
            pr = Prober(SHARD_IP, ECHO_PORT, a.probe_hz) if a.probe_hz else None
            if pr is not None:
                time.sleep(2 * PROBE_SETTLE_S)  # the probe's own window opens before loadgen
            smp = Sampler(work, name, started["ports"], local=False) if diag else None
            try:
                row.update(loadgen(a.build, SHARD_IP, started["ports"], a, js, tr))
            finally:
                counts = pr.stop() if pr else None
                if smp is not None:
                    row["path_client"] = smp.stop()
            send(c, {"cmd": "stop", "name": name})
            stopped = next(inbox)
            row["shard_load_1m_after"] = stopped.pop("load_1m")
            row.update(stopped)
            lg = row.get("loadgen") or {}
            sched = None
            if late_ms is not None and lg.get("workers"):
                sched = {
                    "start_steady_ns": lg["start_steady_ns"],
                    "start_unix_ns": lg["start_unix_ns"],
                    "per_connection_rate": a.rate / lg["workers"],
                    "late_limit_ms": late_ms,
                }
            if tr is not None and tr.exists():
                row["trace"] = trace_summary(tr, a.steady_from_s, lg.get("rtt"), sched)
                tr.unlink()  # per-order records never leave the runner
            if pr is not None:
                cut = {"probe": counts}
                if "trace" in row:
                    t0, last = row["trace"]["t0_ns"], row["trace"]["last_send_ns"]
                    mid = t0 + int(a.steady_from_s * 1e9)
                    sends = [t for t, _ in pr.samples]
                    steady_lo = mid
                    if sched is not None:
                        k = row["trace"]["steady_from_s_effective"]
                        steady_lo = t0 + k * 1_000_000_000 if k is not None else last + 1
                    cut.update(
                        covers_run=bool(sends) and min(sends) <= t0 and max(sends) >= last,
                        run=pr.window(t0, last),
                        steady=pr.window(steady_lo, last),
                        first=pr.window(t0, mid - 1),
                    )
                    if sched is not None:
                        cut["per_unix_second"] = pr.per_unix_second(
                            t0, last, sched["start_unix_ns"] - sched["start_steady_ns"]
                        )
                else:
                    cut["all"] = pr.window()
                row["probe_concurrent"] = cut
            if a.probe_hz:
                row["probe_idle_after"] = idle_probe(SHARD_IP, ECHO_PORT, a.probe_hz,
                                                     a.idle_probe_s)  # fmt: skip
            row["tunnel_after"] = pingpong(SHARD_IP, ECHO_PORT)
        else:
            sh = Shards(a.build, work, name, arm, LOCAL_PORTS, a.symbols)
            row.update(loadgen(a.build, "127.0.0.1", sh.bports, a, js))
            row.update(sh.stop())
        row["load_1m_after"] = round(os.getloadavg()[0], 2)
        rows.append(row)
        print("ROUND_JSON " + json.dumps(row), flush=True)
        a.out.write_text(json.dumps(doc(a, info, me, shard_machine, rows), indent=1) + "\n")
    if clocks is not None:
        clocks["after"] = clock_offset(c, inbox)
    send(c, {"cmd": "bye"})
    next(inbox, None)
    out = doc(a, info, me, shard_machine, rows)
    if clocks is not None:
        out["clock_offset"] = clocks
    return out


def input_detail(path: Path | None) -> dict | None:
    """Size and sha256 of the input file: the scorer checks both against the prediction."""
    if path is None or not path.exists():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return {"bytes": path.stat().st_size, "sha256": h.hexdigest()}


def doc(a, info: dict, me: dict, shard_machine: dict, rows: list) -> dict:
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout
    return {
        "prediction": a.prediction,
        "role": "client",
        "commit": commit.strip(),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "rate": a.rate,
        "warmup": a.warmup,
        "symbols": a.symbols,
        "shards": 3,
        "input": a.input.name if a.input else None,
        "input_detail": input_detail(a.input),
        "blocks": a.blocks,
        "instrument": {
            "rows": a.rows,
            "trace": a.trace,
            "probe_hz": a.probe_hz,
            "idle_probe_s": a.idle_probe_s,
            "steady_from_s": a.steady_from_s,
            "steady_late_ms": getattr(a, "steady_late_ms", None),
            "diag_blocks": getattr(a, "diag_blocks", 0),
            # loadgen: RTT from the stamp just before each request's send() to its answer;
            # response time from the request's intended send time
            "rtt_from": "actual send",
        },
        "client_machine": me,
        "shard_machine": shard_machine,
        "tunnel": info,
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--role", choices=["shards", "client"], required=True)
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path)
    ap.add_argument("--addr-out", type=Path, required=True)
    ap.add_argument("--peer-file", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--blocks", type=int, default=3)
    ap.add_argument("--udp-port", type=int, default=40000)
    ap.add_argument("--peer-wait-s", type=float, default=1500)
    ap.add_argument("--rows", choices=["all", "remote"], default="all")
    ap.add_argument("--trace", action="store_true")
    ap.add_argument("--probe-hz", type=float, default=0)
    ap.add_argument("--idle-probe-s", type=float, default=3.0)
    ap.add_argument("--steady-from-s", type=float, default=2.0)
    ap.add_argument("--steady-late-ms", type=float, default=None)
    ap.add_argument("--diag-blocks", type=int, default=0)
    ap.add_argument("--prediction", default="bench/predictions/2026-12-17-multihost-cell.md")
    a = ap.parse_args(argv)
    if a.role == "client" and not a.input:
        ap.error("--input is required for the client")
    a.build = a.build.resolve()
    work = Path(tempfile.mkdtemp(prefix="multihost-"))
    side = "a" if a.role == "shards" else "b"
    info: dict = {}
    try:
        try:
            tunnel(a, side, info)
        except Exception as e:  # noqa: BLE001 - any failure to bring the tunnel up
            # no tunnel, no measurement: written as data (the NAT pair drawn), exit 0
            out = {"prediction": a.prediction, "role": a.role,
                   "run_id": os.environ.get("GITHUB_RUN_ID"), "tunnel": info,
                   "tunnel_error": f"{type(e).__name__}: {e}", "machine": machine(),
                   "rows": []}  # fmt: skip
            a.out.write_text(json.dumps(out, indent=1) + "\n")
            print(f"tunnel never came up: {e}", flush=True)
            return 0
        # the stopping rule's hand label reads this line: a client job that logged it and
        # left no result file is the scored run, with every claim false
        print("TUNNEL_UP", flush=True)
        out = shard_role(a, work) if a.role == "shards" else client_role(a, work, info)
        out["role"] = a.role
        out["tunnel"] = info
        a.out.write_text(json.dumps(out, indent=1) + "\n")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
