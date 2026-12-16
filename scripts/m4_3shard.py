#!/usr/bin/env python3
"""Three shards and the binary client on one Mac: the roadmap's 3-shard cell.

  m4_3shard.py --build build --input bench/flow_3m_24sym.bin --out RESULT.json
               [--rate 150000] [--repeat 3] [--warmup 30000]

Starts 3 exchange_server shards (24 symbols, --binary-port) and runs
`loadgen --mode binary --binary-client shared` against their binary ports at --rate
in total (symbol s to shard s % 3). Two arms, alternated engine, echo, echo, engine,
...: `engine` (matching, risk, logs) and `echo` (--echo: the same transport, no lock,
engine or log), so the engine's share is the difference at the same rate.

Each run records the loadgen JSON, CPU seconds per shard process and for the
loadgen (ps cumulative time; its threads from ps -M samples every second, so the
busiest thread's share of a core shows a saturated sender or reader), the CPU of
the public servers on :8790 and :8000 over the run, and the machine before and
after: 1-min load, processes above half a core and processes with 1 GB or more
resident. Engine runs replay every shard's input log and compare it with the
shard's event log byte for byte. macOS only (ps -M, lsof).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PUBLIC_PORTS = (8790, 8000)
TIME = re.compile(r"^(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)$")


def cpu_seconds(t: str) -> float:
    """ps TIME (M:SS.ss or H:MM:SS.ss) in seconds."""
    m = TIME.match(t.strip())
    if not m:
        raise ValueError(t)
    h, mi, s = m.groups()
    return int(h or 0) * 3600 + int(mi) * 60 + float(s)


def proc_cpu(pids: list[int]) -> dict[int, float]:
    if not pids:
        return {}
    out = subprocess.run(
        ["ps", "-o", "pid=,time=", "-p", ",".join(map(str, pids))],
        capture_output=True,
        text=True,
    ).stdout
    res = {}
    for line in out.splitlines():
        p, t = line.split()
        res[int(p)] = cpu_seconds(t)
    return res


def thread_cpu(pid: int) -> list[float]:
    """Each thread's cumulative CPU seconds (system + user), from ps -M."""
    out = subprocess.run(
        ["ps", "-M", "-p", str(pid)], capture_output=True, text=True
    ).stdout
    res = []
    for line in out.splitlines()[1:]:
        ts = [x for x in line.split() if TIME.match(x)]
        if len(ts) >= 2:
            res.append(cpu_seconds(ts[-2]) + cpu_seconds(ts[-1]))
    return res


def listening(port: int) -> list[int]:
    out = subprocess.run(
        ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"],
        capture_output=True,
        text=True,
    ).stdout
    return sorted({int(x) for x in out.split()})


def machine(ours: set[int]) -> dict:
    """What else runs: 1-min load, processes over half a core, 1 GB+ resident."""
    out = subprocess.run(
        ["ps", "-Ao", "pid=,pcpu=,rss=,comm="], capture_output=True, text=True
    ).stdout
    busy, big = [], []
    for line in out.splitlines():
        f = line.split(None, 3)
        if len(f) < 4:
            continue
        pid, pcpu, rss, comm = int(f[0]), float(f[1]), int(f[2]), f[3]
        if pid in ours:
            continue
        name = os.path.basename(comm)
        if pcpu >= 50:
            busy.append({"pid": pid, "pcpu": pcpu, "comm": name})
        if rss >= 1 << 20:  # KiB
            big.append({"pid": pid, "rss_mb": rss // 1024, "pcpu": pcpu, "comm": name})
    top = subprocess.run(["ps", "-Ao", "pcpu,rss,comm", "-r"], capture_output=True, text=True)
    return {
        "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cpubusy": cpubusy(),
        "load_1m": round(os.getloadavg()[0], 2),
        "over_half_core": busy,
        "resident_1gb": big,
        "top10": [" ".join(x.split()[:2] + [os.path.basename(x.split(None, 2)[2])])
                  for x in top.stdout.splitlines()[1:11] if len(x.split(None, 2)) == 3],  # fmt: skip
        "memory_free_pct": memory_free(),
        "swap": run_text(["sysctl", "-n", "vm.swapusage"]),
        "power": run_text(["pmset", "-g", "batt"]).splitlines()[0] if run_text(["pmset", "-g", "batt"]) else "",
    }


def run_text(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()


def cpubusy() -> float | None:
    """Busy cores now (~/Projects/bin/cpubusy, a 1 s top sample)."""
    t = run_text([os.path.expanduser("~/Projects/bin/cpubusy")])
    try:
        return float(t)
    except ValueError:
        return None


def memory_free() -> int | None:
    m = re.search(r"free percentage: (\d+)%", run_text(["memory_pressure", "-Q"]))
    return int(m.group(1)) if m else None


def cool_down(limit: float = 1.5, cap_s: float = 180) -> dict:
    """BENCH-PROTOCOL: wait until at most `limit` cores are busy, at most `cap_s`."""
    t0 = time.monotonic()
    v = cpubusy()
    while (v is None or v > limit) and time.monotonic() - t0 < cap_s:
        time.sleep(5)
        v = cpubusy()
    return {"waited_s": round(time.monotonic() - t0, 1), "cpubusy": v,
            "quiet_gate_met": v is not None and v <= limit}  # fmt: skip


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, proc: subprocess.Popen, timeout: float = 20) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"shard exited rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} not ready")


def run_once(a, arm: str, idx: int, work: Path) -> dict:
    server = a.build / "src" / "server" / "exchange_server"
    loadgen = a.build / "src" / "server" / "loadgen"
    shards, bports = [], []
    for i in range(3):
        d = work / f"{arm}{idx}-s{i}"
        d.mkdir()
        bp = free_port()
        args = [str(server), "--port", str(free_port()), "--shard", str(i), "--shards", "3",
                "--symbols", str(a.symbols), "--log-dir", str(d), "--binary-port", str(bp)]  # fmt: skip
        if arm == "echo":
            args.append("--echo")
        p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        shards.append((p, d))
        bports.append(bp)
    try:
        for (p, _), bp in zip(shards, bports, strict=True):
            wait_port(bp, p)
        pids = [p.pid for p, _ in shards]
        public = {str(port): listening(port) for port in PUBLIC_PORTS}
        cooled = cool_down() if a.cool_down else None
        pub_pids = [x for v in public.values() for x in v]
        before = machine(set(pids))
        c0 = proc_cpu(pids + pub_pids)
        js = work / f"{arm}{idx}-lg.json"
        lg_args = [str(loadgen), "--targets", ",".join(f"127.0.0.1:{bp}" for bp in bports),
                   "--input", str(a.input), "--rate", str(a.rate), "--warmup", str(a.warmup),
                   "--mode", "binary", "--binary-client", "shared", "--json", str(js)]  # fmt: skip
        t0 = time.monotonic()
        lg = subprocess.Popen(
            lg_args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        samples = []
        while lg.poll() is None:
            ts = thread_cpu(lg.pid)
            if ts:
                samples.append((time.monotonic(), ts))
            time.sleep(1.0)
        wall = time.monotonic() - t0
        lg_out = lg.stdout.read()
        c1 = proc_cpu(pids + pub_pids)
        after = machine(set(pids))
        if lg.returncode != 0 or not js.exists():
            raise RuntimeError(f"loadgen rc={lg.returncode}: {lg_out[-2000:]}")
        res = json.loads(js.read_text())
    finally:
        for p, _ in shards:
            p.send_signal(signal.SIGTERM)
        for p, _ in shards:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
    threads = []
    if len(samples) >= 2 and samples[0][0] != samples[-1][0]:
        # The first sample with every thread the last one has: loadgen starts its
        # sender and reader after it reads the input.
        tb, b0 = samples[-1]
        ta, a0 = next(x for x in samples if len(x[1]) == len(b0))
        n = min(len(a0), len(b0))
        if tb > ta:
            threads = sorted(((b0[i] - a0[i]) / (tb - ta) for i in range(n)), reverse=True)
    row = {
        "arm": arm,
        "run": idx,
        "wall_s": round(wall, 3),
        "loadgen": res,
        "shard_cpu_s": [round(c1[p] - c0[p], 3) for p in pids],
        "shard_cores": [round((c1[p] - c0[p]) / wall, 3) for p in pids],
        "loadgen_thread_cores": [round(x, 3) for x in threads[:4]],
        "public_servers": {
            port: {
                "pids": v,
                "cores": round(
                    sum(c1[x] - c0[x] for x in v if x in c0 and x in c1) / wall, 3
                ),
            }
            for port, v in public.items()
        },
        "cool_down": cooled,
        "machine_before": before,
        "machine_after": after,
    }
    if arm == "engine":
        replay = a.build / "src" / "replay" / "replay"
        same = []
        for i, (_, d) in enumerate(shards):
            out = work / f"re-{idx}-{i}.bin"
            r = subprocess.run([str(replay), str(d / "input.bin"), "--out", str(out)],
                               capture_output=True, text=True)  # fmt: skip
            same.append(
                r.returncode == 0
                and out.read_bytes() == (d / "events.bin").read_bytes()
            )
        row["logs_replay_identical"] = same
    return row


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--no-cool-down", dest="cool_down", action="store_false")
    a = ap.parse_args(argv)
    a.build, a.input = a.build.resolve(), a.input.resolve()
    order = []
    for k in range(a.repeat):
        order += ["engine", "echo"] if k % 2 == 0 else ["echo", "engine"]
    rows = []
    work = Path(tempfile.mkdtemp(prefix="m4_3shard-"))
    try:
        count = {"engine": 0, "echo": 0}
        for arm in order:
            rows.append(run_once(a, arm, count[arm], work))
            count[arm] += 1
            r = rows[-1]
            lg = r["loadgen"]
            print(f"{arm} {r['run']}: achieved {lg['achieved_rate']:.0f} rtt p99 "
                  f"{lg['rtt']['p99_ns'] / 1e3:.0f} us, shards {r['shard_cores']}, "
                  f"loadgen threads {r['loadgen_thread_cores']}", flush=True)  # fmt: skip
            a.out.write_text(json.dumps(doc(a, order, rows), indent=1) + "\n")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


def doc(a, order: list[str], rows: list[dict]) -> dict:
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout
    return {
        "cpu_model": subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
        ).stdout.strip(),
        "cores": {
            "performance": int(
                subprocess.run(
                    ["sysctl", "-n", "hw.perflevel0.physicalcpu"],
                    capture_output=True,
                    text=True,
                ).stdout
            ),  # fmt: skip
            "efficiency": int(
                subprocess.run(
                    ["sysctl", "-n", "hw.perflevel1.physicalcpu"],
                    capture_output=True,
                    text=True,
                ).stdout
            ),  # fmt: skip
        },
        "platform": platform.platform(),
        "commit": commit.strip(),
        "input": a.input.name,
        "symbols": a.symbols,
        "shards": 3,
        "rate": a.rate,
        "warmup": a.warmup,
        "order": order,
        "rows": rows,
    }


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
