#!/usr/bin/env python3
"""1M auctions/s aggregate over binary auction entry (EBA1), one runner
(bench/predictions/2026-12-17-auction-1m.md; Linux: the CPU figures need /proc).

  auction_1m.py --build BUILD --out OUT.json [--blocks 3] [--seconds 5]

Rows, each run once per block; block k starts at row k of the list (rotated):

  core         auction_loadgen --inproc 20, one process (the auction core alone)
  core-log     the same, writing the exchange's log (auction/auction_log.h)
  bin-sS@R     S auction_server shards (--local-bidders 20, --binary-threads 1, budget / S,
               log on disk) and one auction_loadgen --mode binary at R auctions/s in all,
               auction i to shard i mod S; then each shard's log replayed and its answers
               checked against it (--verify-log --responses), its counters read
  grpc@R       auction_server on gRPC, auction_ceiling.py's round (64 threads)

Per round: the loadgen's JSON, the CPU of every shard (and per thread) and of the
loadgen (rusage), machine busy cores (/proc/stat), the peak Dirty and Writeback
(/proc/meminfo) and the lowest MemAvailable. Each round is appended to --out as it
finishes and printed as one ROUND_JSON line, so a killed job keeps what ran.
Logs and responses are deleted once a round is checked.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (the /proc helpers and the gRPC round)

BUDGET = 1_000_000_000_000  # the server's default daily budget, split across shards


class MemPeaks:
    """Peak Dirty and Writeback and the lowest MemAvailable (kB) while running."""

    def __init__(self, every: float = 0.1):
        self.every = every
        self.dirty = self.writeback = self.avail_min = None
        self.samples = 0
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    def _loop(self) -> None:
        while True:
            try:
                f = {}
                for ln in Path("/proc/meminfo").read_text().splitlines():
                    k, _, v = ln.partition(":")
                    if k in ("Dirty", "Writeback", "MemAvailable"):
                        f[k] = int(v.split()[0])
                self.dirty = max(self.dirty or 0, f.get("Dirty", 0))
                self.writeback = max(self.writeback or 0, f.get("Writeback", 0))
                a = f.get("MemAvailable")
                if a is not None:
                    self.avail_min = a if self.avail_min is None else min(self.avail_min, a)
                self.samples += 1
            except (OSError, ValueError, IndexError):
                pass
            if self._stop.wait(self.every):
                return

    def __enter__(self) -> MemPeaks:
        self._t.start()
        return self

    def __exit__(self, *_) -> None:
        self._stop.set()
        self._t.join()

    def row(self) -> dict:
        return {
            "dirty_peak_kb": self.dirty,
            "writeback_peak_kb": self.writeback,
            "mem_available_min_kb": self.avail_min,
            "mem_samples": self.samples,
        }


def rows_for(a) -> list[dict]:
    rows = [{"cell": "core"}, {"cell": "core-log"}]
    rows += [{"cell": "bin-s2", "shards": 2, "rate": r} for r in a.s2_rates]
    rows += [{"cell": "bin-s1", "shards": 1, "rate": r} for r in a.s1_rates]
    rows += [{"cell": "grpc", "rate": r} for r in a.grpc_rates]
    return rows


def row_name(r: dict) -> str:
    return r["cell"] + (f"@{r['rate']}" if "rate" in r else "")


def core_round(a, log: bool, work: Path) -> dict:
    j = work / "core.json"
    logf = work / "core-log.bin"
    cmd = [
        str(a.build / "src/server/auction_loadgen"),
        "--inproc",
        "20",
        "--count",
        str(a.core_count),
        "--json",
        str(j),
    ]
    if log:
        cmd += ["--log", str(logf)]
    m0 = ac.machine_cpu()
    with MemPeaks() as mem:
        t0 = time.monotonic()
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL)
        rc, cpu = ac.wait_rusage(p, a.timeout)
        wall = time.monotonic() - t0
    m1 = ac.machine_cpu()
    r = json.loads(j.read_text()) if j.exists() else {}
    n = r.get("auctions") or 0
    row = {
        "rc": rc,
        "auctions": n,
        "auctions_per_s": r.get("auctions_per_s"),
        "loop_seconds": r.get("seconds"),
        "wall_s": round(wall, 4),
        "process_cpu_s": round(cpu, 4),
        "cpu_us_per_auction": round(1e6 * cpu / n, 4) if n else None,
        "machine_busy_cores": ac.busy_cores(m0, m1),
        "log_bytes": logf.stat().st_size if log and logf.exists() else None,
        **mem.row(),
    }
    logf.unlink(missing_ok=True)
    return row


def start_shard(a, i: int, shards: int, work: Path) -> dict:
    d = work / f"shard{i}"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    port, bport = ac.free_port(), ac.free_port()
    err = open(d / "server.err", "w")  # noqa: SIM115 (closed in stop_shard)
    p = subprocess.Popen(
        [
            str(a.build / "src/server/auction_server"),
            "--port",
            str(port),
            "--local-bidders",
            "20",
            "--budget",
            str(BUDGET // shards),
            "--log-dir",
            str(d),
            "--seed",
            str(101 + i),
            "--binary-port",
            str(bport),
            "--binary-threads",
            "1",
        ],
        stderr=err,
    )
    return {
        "i": i,
        "dir": d,
        "port": port,
        "bport": bport,
        "proc": p,
        "err": err,
        "seed": 101 + i,
    }


def stop_shard(s: dict) -> int | None:
    p = s["proc"]
    if p.poll() is None:
        p.send_signal(signal.SIGTERM)
        try:
            p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
    s["err"].close()
    return p.returncode


def verify_shard(a, s: dict, resp: Path) -> dict:
    r = subprocess.run(
        [
            str(a.build / "src/server/auction_loadgen"),
            "--verify-log",
            str(s["dir"] / "auctions.bin"),
            "--responses",
            str(resp),
            "--seed",
            str(s["seed"]),
        ],
        capture_output=True,
        text=True,
        timeout=a.timeout,
    )
    lines = r.stdout.strip().splitlines()
    replay = next((ln for ln in lines if "auctions replayed" in ln), "")
    answers = next((ln for ln in lines if "answers checked" in ln), "")

    def num(line: str, word: str) -> int | None:
        toks = line.replace(",", "").split()
        for k, t in enumerate(toks):
            if t == word and k > 0 and toks[k - 1].isdigit():
                return int(toks[k - 1])
        return None

    return {
        "rc": r.returncode,
        "replay_line": replay[-200:],
        "answers_line": answers[-200:],
        "log_auctions": num(replay, "auctions"),
        "replay_mismatches": num(replay, "mismatches:"),
        "answers_checked": num(answers, "answers"),
        "answers_differ": num(answers, "differ:"),
        "replay_identical": replay.endswith("identical") and "DIFFERENT" not in replay,
        "answers_identical": answers.endswith("identical") and "DIFFERENT" not in answers,
        "stderr_tail": r.stderr[-300:],
    }


def binary_round(a, shards: int, rate: int, work: Path) -> dict:
    count = int(rate * a.seconds)
    resp = work / "resp"
    shutil.rmtree(resp, ignore_errors=True)
    resp.mkdir()
    sh = [start_shard(a, i, shards, work) for i in range(shards)]
    try:
        for s in sh:
            ac.wait_listening(s["bport"])
        j = work / "binary.json"
        j.unlink(missing_ok=True)
        cmd = [
            str(a.build / "src/server/auction_loadgen"),
            "--mode",
            "binary",
            "--targets",
            ",".join(f"127.0.0.1:{s['bport']}" for s in sh),
            "--rate",
            str(rate),
            "--count",
            str(count),
            "--tick-us",
            str(a.tick_us),
            "--responses-dir",
            str(resp),
            "--json",
            str(j),
        ]
        c0 = [ac.proc_cpu_s(s["proc"].pid) for s in sh]
        th0 = [ac.threads_cpu(s["proc"].pid) for s in sh]
        m0, p0 = ac.machine_cpu(), ac.proc_stat()
        with MemPeaks() as mem:
            t0 = time.monotonic()
            lg = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            rc, lg_cpu = ac.wait_rusage(lg, a.timeout)
            t_end = time.monotonic()
        c1 = [ac.proc_cpu_s(s["proc"].pid) for s in sh]
        th1 = [ac.threads_cpu(s["proc"].pid) for s in sh]
        m1, p1 = ac.machine_cpu(), ac.proc_stat()
        wall = t_end - t0
        text = lg.stdout.read().decode(errors="replace") if lg.stdout else ""
        r = json.loads(j.read_text()) if j.exists() else {}
    finally:
        rcs = [stop_shard(s) for s in sh]
    answered = r.get("answered") or 0
    srv = [None if x is None or y is None else y - x for x, y in zip(c0, c1, strict=True)]
    srv_total = None if any(x is None for x in srv) else sum(srv)
    shard_rows = []
    for s, cpu, t0_, t1_, src in zip(sh, srv, th0, th1, rcs, strict=True):
        cpath = s["dir"] / "counters.json"
        counters = json.loads(cpath.read_text()) if cpath.exists() else None
        log = s["dir"] / "auctions.bin"
        shard_rows.append(
            {
                "shard": s["i"],
                "seed": s["seed"],
                "rc": src,
                "cpu_s": None if cpu is None else round(cpu, 4),
                "threads": ac.threads_delta(t0_, t1_, wall),
                "counters": counters,
                "log_bytes": log.stat().st_size if log.exists() else None,
                "verify": verify_shard(a, s, resp / f"responses-{s['i']}.bin"),
                "server_tail": (s["dir"] / "server.err").read_text()[-600:],
            }
        )
        shutil.rmtree(s["dir"], ignore_errors=True)
    shutil.rmtree(resp, ignore_errors=True)

    def per(c: float | None) -> float | None:
        return round(1e6 * c / answered, 4) if c is not None and answered else None

    return {
        "shards": shards,
        "offered_per_s": rate,
        "count": count,
        "rc": rc,
        "loadgen_tail": text[-600:] if rc else text[-300:],
        "loadgen": r,
        "aggregate_per_s": r.get("auctions_per_s"),
        "wall_s": round(wall, 4),
        "server_cpu_s": None if srv_total is None else round(srv_total, 4),
        "loadgen_cpu_s": round(lg_cpu, 4),
        "server_cpu_cores": None if srv_total is None else round(srv_total / wall, 3),
        "loadgen_cpu_cores": round(lg_cpu / wall, 3),
        "server_cpu_us_per_auction": per(srv_total),
        "loadgen_cpu_us_per_auction": per(lg_cpu),
        "machine_busy_cores": ac.busy_cores(m0, m1),
        "machine_stat": ac.stat_window(p0, p1, t0, t_end),
        "per_shard": shard_rows,
        **mem.row(),
    }


def grpc_round(a, rate: int, rep: int, work: Path) -> dict:
    d = work / "grpc"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir()
    port = ac.free_port()
    err = open(d / "server.err", "w")  # noqa: SIM115 (closed below)
    server = subprocess.Popen(
        [
            str(a.build / "src/server/auction_server"),
            "--port",
            str(port),
            "--local-bidders",
            "20",
            "--log-dir",
            str(d),
            "--seed",
            "1",
        ],
        stderr=err,
    )
    ns = argparse.Namespace(
        build=a.build,
        bidders=20,
        seconds=a.grpc_seconds,
        perf_at=[],
        perf_seconds=0.0,
        timeout=a.timeout,
    )
    try:
        ac.wait_listening(port)
        row = ac.grpc_round(ns, server.pid, port, rate, a.grpc_threads, rep, d)
    finally:
        server.terminate()
        server.wait(timeout=30)
        err.close()
    row["log_replay"] = ac.verify_log(ns, d / "auctions.bin")
    shutil.rmtree(d, ignore_errors=True)
    return row


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--work", type=Path, help="scratch for logs (default: beside --out)")
    ap.add_argument("--blocks", type=int, default=3)
    ap.add_argument("--seconds", type=float, default=5.0, help="binary round length")
    ap.add_argument("--tick-us", type=int, default=50)
    ap.add_argument("--core-count", type=int, default=5_000_000)
    ap.add_argument("--s2-rates", default="500000,1050000,1500000,2000000")
    ap.add_argument("--s1-rates", default="750000,1050000,1500000")
    ap.add_argument("--grpc-rates", default="40000,80000")
    ap.add_argument("--grpc-threads", type=int, default=64)
    ap.add_argument("--grpc-seconds", type=float, default=4.0)
    ap.add_argument("--only", default="", help="comma-separated row names (a smoke)")
    ap.add_argument("--timeout", type=float, default=180.0, help="per process")
    a = ap.parse_args(argv)
    for k in ("s2_rates", "s1_rates", "grpc_rates"):
        setattr(a, k, [int(x) for x in getattr(a, k).split(",") if x])
    a.build = a.build.resolve()
    work = (a.work or a.out.parent / "auction-1m-work").resolve()
    work.mkdir(parents=True, exist_ok=True)
    rows = rows_for(a)
    if a.only:
        keep = set(a.only.split(","))
        rows = [r for r in rows if row_name(r) in keep]
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parent,
    ).stdout.strip()
    out = ac.Out(
        a.out,
        {
            "_doc": "scripts/auction_1m.py: bench/predictions/2026-12-17-auction-1m.md",
            "commit": commit,
            "cpu_model": ac.cpu_model(),
            "cpus": os.cpu_count(),
            "kernel": platform.release(),
            "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "args": {
                k: (str(v) if isinstance(v, Path) else v)
                for k, v in vars(a).items()
                if k not in ("out", "work")
            },
            "rows": [row_name(r) for r in rows],
        },
    )
    for block in range(a.blocks):
        order = rows[block % len(rows) :] + rows[: block % len(rows)] if rows else []
        for pos, r in enumerate(order):
            t = time.time()
            if r["cell"] in ("core", "core-log"):
                row = core_round(a, r["cell"] == "core-log", work)
            elif r["cell"] == "grpc":
                row = grpc_round(a, r["rate"], block, work)
            else:
                row = binary_round(a, r["shards"], r["rate"], work)
            out.add(
                {
                    "row": row_name(r),
                    "cell": r["cell"],
                    "block": block,
                    "position": pos,
                    "started_unix": round(t, 3),
                    "load_avg_1m": os.getloadavg()[0],
                    **row,
                }
            )
    out.done()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
