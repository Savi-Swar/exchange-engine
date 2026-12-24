#!/usr/bin/env python3
"""Where the auction service's throughput stops, layer by layer, with every
process's CPU (Linux runners; the CPU figures need /proc).

  auction_ceiling.py --build BUILD --out OUT.json [--layer inproc|grpc|both]

Layer `inproc`: P copies of `auction_loadgen --inproc K` at once, P = 1 to the
CPU count. Each is the auction core alone (the Auctioneer with K synthetic
bidders, one thread, no RPC). Aggregate = every copy's auctions over the
group's wall time: the core sharded one process per core.

Layer `grpc`: one `auction_server --local-bidders K` (the gRPC front end, the
auction under its mutex and the log append; no bidder round trip) driven by
`auction_loadgen` at each offered rate in --rates with --threads blocking
threads. Per round: the achieved rate, errors, RTT, the CPU of the server
(/proc/<pid>/stat over the round), of the load generator (its rusage from
wait4) and of the whole machine (/proc/stat), each as cores busy and per
auction, so a ceiling can be put on the layer that hit it.

Every round is appended to --out as it finishes and printed as one ROUND_JSON
line, so a killed job still leaves its rounds in the log. The lowest
MemAvailable during each round and the server's peak RSS are recorded.
"""

from __future__ import annotations

import argparse
import functools
import json
import os
import platform
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

TICK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


def cpu_model() -> str:
    try:
        for ln in Path("/proc/cpuinfo").read_text().splitlines():
            if ln.startswith("model name"):
                return ln.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def proc_cpu_s(pid: int) -> float | None:
    """utime + stime of a live process, all its threads, in seconds."""
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(f[11]) + int(f[12])) / TICK
    except (OSError, IndexError, ValueError):
        return None


def machine_cpu() -> tuple[float, float] | None:
    """(busy, total) jiffies over all CPUs."""
    try:
        f = [
            int(x) for x in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:]
        ]
        idle = f[3] + f[4]
        return float(sum(f) - idle), float(sum(f))
    except (OSError, IndexError, ValueError):
        return None


STAT_FIELDS = (
    "user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal", "guest", "guest_nice",
)  # fmt: skip


def proc_stat() -> dict | None:
    """The cpu lines of /proc/stat, every field, with the monotonic time they were read."""
    try:
        text = Path("/proc/stat").read_text()
    except OSError:
        return None
    t = time.monotonic()
    rows = {}
    for line in text.splitlines():
        if line.startswith("cpu"):
            name, *vals = line.split()
            rows[name] = [int(x) for x in vals]
    return {"t": t, "rows": rows} if "cpu" in rows else None


def stat_window(p0: dict | None, p1: dict | None, t0: float, t_end: float) -> dict | None:
    """What /proc/stat saw over a round: when each read was taken relative to the load's
    start (t0) and end, the aggregate line's change per field, and each CPU's busy change
    (all fields but idle and iowait) in jiffies."""
    if p0 is None or p1 is None:
        return None

    def delta(name: str) -> list[int] | None:
        a, b = p0["rows"].get(name), p1["rows"].get(name)
        return None if a is None or b is None else [y - x for x, y in zip(a, b, strict=False)]

    agg = delta("cpu") or []
    per = {}
    for name in sorted(p1["rows"]):
        d = delta(name)
        if name != "cpu" and d is not None:
            per[name] = sum(d) - sum(d[3:5])
    return {
        "read0_s": round(p0["t"] - t0, 4),
        "load_end_s": round(t_end - t0, 4),
        "read1_s": round(p1["t"] - t0, 4),
        "cpu_delta": dict(zip(STAT_FIELDS, agg, strict=False)),
        "per_cpu_busy": per,
    }


def machine_forks() -> int | None:
    """Processes and threads created since boot, machine-wide (/proc/stat)."""
    try:
        for line in Path("/proc/stat").read_text().splitlines():
            if line.startswith("processes "):
                return int(line.split()[1])
    except (OSError, ValueError):
        pass
    return None


def busy_cores(before, after) -> float | None:
    """Machine-wide busy cores over a window. /proc/stat samples each CPU's state at every
    tick, so a light, bursty load is undercounted and can read 0.0 (machine_stat shows the
    raw counts)."""
    if before is None or after is None or after[1] == before[1]:
        return None
    return round((after[0] - before[0]) / (after[1] - before[1]) * os.cpu_count(), 3)


def threads_cpu(pid: int) -> dict[str, list] | None:
    """{thread name: [threads, CPU seconds]} over a live process's threads."""
    out: dict[str, list] = {}
    try:
        tasks = list(Path(f"/proc/{pid}/task").iterdir())
    except OSError:
        return None
    for t in tasks:
        try:
            raw = (t / "stat").read_text()
            name = raw[raw.index("(") + 1 : raw.rindex(")")]
            f = raw.rsplit(")", 1)[1].split()
            cpu = (int(f[11]) + int(f[12])) / TICK
        except (OSError, ValueError, IndexError):
            continue
        g = out.setdefault(name, [0, 0.0])
        g[0] += 1
        g[1] += cpu
    return out


def threads_delta(before, after, wall: float) -> dict | None:
    """Per thread name: the threads at the end and the cores they used meanwhile."""
    if before is None or after is None:
        return None
    return {
        k: {
            "threads": v[0],
            "cores": round((v[1] - before.get(k, [0, 0.0])[1]) / wall, 3),
        }
        for k, v in sorted(after.items())
    }


def perf_report(data: Path, sort: str, limit: int = 40) -> list[str]:
    r = subprocess.run(
        [
            "sudo",
            "-n",
            "perf",
            "report",
            "-i",
            str(data),
            "--stdio",
            "--no-children",
            "--sort",
            sort,
            "--percent-limit",
            "0.5",
        ],
        capture_output=True,
        text=True,
    )
    lines = [
        ln.rstrip()
        for ln in r.stdout.splitlines()
        if ln.strip() and not ln.startswith("#")
    ]
    return lines[:limit]


def vm_hwm_kb(pid: int) -> int | None:
    try:
        for ln in Path(f"/proc/{pid}/status").read_text().splitlines():
            if ln.startswith("VmHWM:"):
                return int(ln.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return None


class MemSampler:
    """The lowest MemAvailable (kB) while running; None without /proc."""

    def __init__(self, every: float = 0.25):
        self.every, self.min_kb, self.samples = every, None, 0
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    def _loop(self) -> None:
        while True:
            try:
                for ln in Path("/proc/meminfo").read_text().splitlines():
                    if ln.startswith("MemAvailable:"):
                        v = int(ln.split()[1])
                        self.min_kb = v if self.min_kb is None else min(self.min_kb, v)
                        self.samples += 1
            except (OSError, ValueError):
                pass
            if self._stop.wait(self.every):
                return

    def __enter__(self) -> MemSampler:
        self._t.start()
        return self

    def __exit__(self, *_) -> None:
        self._stop.set()
        self._t.join()


def wait_rusage(p: subprocess.Popen, timeout: float) -> tuple[int, float]:
    """Wait for a child and return (exit code, user + system CPU seconds)."""
    end = time.time() + timeout
    while True:
        pid, status, ru = os.wait4(p.pid, os.WNOHANG)
        if pid:
            p.returncode = os.waitstatus_to_exitcode(status)
            return p.returncode, ru.ru_utime + ru.ru_stime
        if time.time() > end:
            p.kill()
            pid, status, ru = os.wait4(p.pid, 0)
            p.returncode = os.waitstatus_to_exitcode(status)
            return -9, ru.ru_utime + ru.ru_stime
        time.sleep(0.02)


@functools.cache
def _sdk_ports():
    """exchange_sdk.ports: the package's when it imports (the uv environments, where
    a caller's own free_port() calls share its record of ports given out), else
    ports.py loaded by path. The workflows run these scripts with the runner's
    python3, which lacks grpc, and the package's __init__ imports it; ports.py
    needs only the standard library. Loaded once per process: its record of ports
    given out is what keeps a cell's two ports apart."""
    try:
        from exchange_sdk import ports
    except ImportError:
        import importlib.util

        sdk = Path(__file__).resolve().parents[1] / "sdk" / "python"
        path = sdk / "exchange_sdk" / "ports.py"
        spec = importlib.util.spec_from_file_location("exchange_sdk_ports", path)
        ports = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(ports)
    return ports


def free_port() -> int:
    """A port below the kernel's ephemeral range that nothing listens on, never the
    same one twice in a process (exchange_sdk.ports.free_port). It used to bind port
    0: the OS then picks from the ephemeral range, and the port is free for anyone
    between this call and the server's bind (the race #41 took the tests out of).
    A ten-shards cell's stand-in shard found nothing to listen on that way (offload
    51558991821: "nothing listening on 51731")."""
    return _sdk_ports().free_port()


def wait_listening(port: int, timeout: float = 10.0, proc=None) -> None:
    """Until a connection to the port succeeds; fails at once if proc (the server)
    has exited."""
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            if proc is not None and proc.poll() is not None:
                raise SystemExit(
                    f"nothing listening on {port}: the server exited ({proc.returncode})"
                ) from None
            time.sleep(0.05)
    raise SystemExit(f"nothing listening on {port}")


class Out:
    def __init__(self, path: Path, head: dict):
        self.path, self.doc = path, {**head, "partial": True, "rounds": []}

    def add(self, row: dict) -> None:
        self.doc["rounds"].append(row)
        self.path.write_text(json.dumps(self.doc, indent=1))
        print("ROUND_JSON " + json.dumps(row, separators=(",", ":")), flush=True)

    def set(self, key: str, value) -> None:
        self.doc[key] = value
        self.path.write_text(json.dumps(self.doc, indent=1))

    def done(self) -> None:
        self.doc["partial"] = False
        self.path.write_text(json.dumps(self.doc, indent=1))


def inproc_round(a, procs: int, work: Path) -> dict:
    lg = a.build / "src/server/auction_loadgen"
    m0 = machine_cpu()
    with MemSampler() as mem:
        t0 = time.monotonic()
        ps = [
            subprocess.Popen(
                [
                    str(lg),
                    "--inproc",
                    str(a.bidders),
                    "--count",
                    str(a.inproc_count),
                    "--seed",
                    str(i + 1),
                    "--json",
                    str(work / f"inproc{i}.json"),
                ],
                stdout=subprocess.DEVNULL,
            )
            for i in range(procs)
        ]
        res = [wait_rusage(p, a.timeout) for p in ps]
        wall = time.monotonic() - t0
    m1 = machine_cpu()
    each = [json.loads((work / f"inproc{i}.json").read_text()) for i in range(procs)]
    total = sum(e["auctions"] for e in each)
    return {
        "layer": "inproc",
        "processes": procs,
        "bidders": a.bidders,
        "auctions": total,
        "wall_s": round(wall, 4),
        "aggregate_per_s": round(total / wall, 1),
        "per_process_per_s": [round(e["auctions_per_s"], 1) for e in each],
        "rcs": [r[0] for r in res],
        "process_cpu_s": [round(r[1], 4) for r in res],
        "cpu_us_per_auction": round(1e6 * sum(r[1] for r in res) / total, 4),
        "machine_busy_cores": busy_cores(m0, m1),
        "mem_available_min_kb": mem.min_kb,
        "mem_samples": mem.samples,
    }


def grpc_rounds(a, out: Out, work: Path) -> None:
    port = free_port()
    logdir = work / "auc"
    logdir.mkdir(exist_ok=True)
    server = subprocess.Popen(
        [
            str(a.build / "src/server/auction_server"),
            "--port",
            str(port),
            "--local-bidders",
            str(a.bidders),
            "--log-dir",
            str(logdir),
            "--seed",
            "1",
        ],
        stderr=open(work / "server.err", "w"),
    )
    try:
        wait_listening(port)
        for rep in range(a.repeat):
            for threads in a.threads:
                for rate in a.rates:
                    out.add(grpc_round(a, server.pid, port, rate, threads, rep, work))
                    if server.poll() is not None:
                        raise SystemExit(f"auction_server exited {server.returncode}")
    finally:
        server.terminate()
        server.wait(timeout=10)
    if a.verify_log:
        out.set("log_replay", verify_log(a, logdir / "auctions.bin"))


def verify_log(a, log: Path) -> dict:
    """Replays the server's auction log through a fresh Auctioneer (seed 1, as
    the server ran): `identical` when every outcome matches."""
    r = subprocess.run(
        [
            str(a.build / "src/server/auction_loadgen"),
            "--verify-log",
            str(log),
            "--seed",
            "1",
        ],
        capture_output=True,
        text=True,
        timeout=a.timeout,
    )
    last = (r.stdout.strip().splitlines() or [""])[-1]
    return {
        "rc": r.returncode,
        "identical": r.returncode == 0
        and "identical" in r.stdout
        and "DIFFERENT" not in r.stdout,
        "last_line": last[-300:],
        "log_bytes": log.stat().st_size if log.exists() else None,
    }


def grpc_round(
    a, spid: int, port: int, rate: int, threads: int, rep: int, work: Path
) -> dict:
    count = max(1000, int(rate * a.seconds))
    j = work / f"lg-{rate}-{threads}-{rep}.json"
    cmd = [
        str(a.build / "src/server/auction_loadgen"),
        "--target",
        f"127.0.0.1:{port}",
        "--rate",
        str(rate),
        "--count",
        str(count),
        "--threads",
        str(threads),
        "--json",
        str(j),
    ]
    profile = f"{rate}:{threads}" in a.perf_at and rep == 0
    pdata = work / f"perf-{rate}-{threads}.data"
    s0, m0, th0 = proc_cpu_s(spid), machine_cpu(), threads_cpu(spid)
    p0 = proc_stat()
    f0 = machine_forks()
    with MemSampler() as mem:
        t0 = time.monotonic()
        lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        perf = None
        if profile:  # after the load settles, a few seconds of the server's samples
            time.sleep(1.0)
            perf = subprocess.Popen(
                [
                    "sudo",
                    "-n",
                    "perf",
                    "record",
                    "-q",
                    "-F",
                    "999",
                    "-p",
                    str(spid),
                    "-o",
                    str(pdata),
                    "--",
                    "sleep",
                    str(a.perf_seconds),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        rc, lg_cpu = wait_rusage(lg, a.timeout)
        t_end = time.monotonic()
        wall = t_end - t0
        if perf is not None:
            perf.wait(timeout=a.perf_seconds + 30)
    s1, m1, th1 = proc_cpu_s(spid), machine_cpu(), threads_cpu(spid)
    p1 = proc_stat()
    f1 = machine_forks()
    # Includes the load generator's own process and its --threads threads.
    forks = None if f0 is None or f1 is None else f1 - f0
    err = lg.stderr.read().decode(errors="replace")[-300:] if lg.stderr else ""
    r = json.loads(j.read_text()) if j.exists() else {}
    ok = r.get("ok", 0)
    srv = None if s0 is None or s1 is None else s1 - s0

    def per(c: float | None) -> float | None:
        return round(1e6 * c / ok, 3) if c is not None and ok else None

    return {
        "layer": "grpc",
        "rep": rep,
        "offered_per_s": rate,
        "threads": threads,
        "bidders": a.bidders,
        "rc": rc,
        "stderr_tail": err if rc else "",
        "sent": r.get("sent"),
        "ok": ok,
        "errors": r.get("errors"),
        "achieved_per_s": r.get("auctions_per_s"),
        "loadgen_seconds": r.get("seconds"),
        "rtt_us": r.get("rtt_us"),
        "response_us": r.get("response_us"),
        "wall_s": round(wall, 4),
        "server_cpu_cores": None if srv is None else round(srv / wall, 3),
        "loadgen_cpu_cores": round(lg_cpu / wall, 3),
        "server_cpu_us_per_auction": per(srv),
        "loadgen_cpu_us_per_auction": per(lg_cpu),
        "machine_busy_cores": busy_cores(m0, m1),
        "machine_stat": stat_window(p0, p1, t0, t_end),
        "machine_forks": forks,
        "forks_per_auction": round(forks / ok, 4) if forks is not None and ok else None,
        "server_threads": threads_delta(th0, th1, wall),
        "perf": None
        if not profile
        else {
            "rc": perf.returncode,
            "by_dso": perf_report(pdata, "dso") if pdata.exists() else [],
            "by_sym": perf_report(pdata, "dso,sym") if pdata.exists() else [],
        },
        "server_vmhwm_kb": vm_hwm_kb(spid),
        "mem_available_min_kb": mem.min_kb,
        "mem_samples": mem.samples,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--layer", choices=("inproc", "grpc", "both"), default="both")
    ap.add_argument("--bidders", type=int, default=20)
    ap.add_argument("--inproc-count", type=int, default=5_000_000)
    ap.add_argument(
        "--max-processes", type=int, default=0, help="inproc: up to (0 = CPUs)"
    )
    ap.add_argument("--rates", default="5000,10000,20000,40000,80000,160000")
    ap.add_argument(
        "--threads", default="64", help="comma-separated loadgen thread counts"
    )
    ap.add_argument(
        "--seconds", type=float, default=5.0, help="grpc: offered seconds per round"
    )
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument(
        "--perf-at",
        default="",
        help="grpc cells RATE:THREADS to sample with perf (sudo)",
    )
    ap.add_argument("--perf-seconds", type=float, default=3.0)
    ap.add_argument(
        "--verify-log",
        action="store_true",
        help="grpc: replay the server's auction log after the rounds",
    )
    ap.add_argument("--timeout", type=float, default=120.0, help="per process")
    a = ap.parse_args(argv)
    a.build = a.build.resolve()
    a.rates = [int(x) for x in a.rates.split(",") if x]
    a.threads = [int(x) for x in a.threads.split(",") if x]
    a.perf_at = sorted(x for x in a.perf_at.split(",") if x)
    ncpu = os.cpu_count() or 1
    out = Out(
        a.out,
        {
            "cpu_model": cpu_model(),
            "cpus": ncpu,
            "args": {
                k: (str(v) if isinstance(v, Path) else v) for k, v in vars(a).items()
            },
        },
    )
    with tempfile.TemporaryDirectory() as td:
        work = Path(td)
        if a.layer in ("inproc", "both"):
            for p in range(1, (a.max_processes or ncpu) + 1):
                out.add(inproc_round(a, p, work))
        if a.layer in ("grpc", "both"):
            grpc_rounds(a, out, work)
    out.done()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
