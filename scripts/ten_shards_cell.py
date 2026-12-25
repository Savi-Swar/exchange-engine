#!/usr/bin/env python3
"""One cell of the 10-shard run (bench/predictions/2026-12-18-ten-shards.md; Linux: the
CPU figures need /proc): one unreplicated exchange_server with a binary port and one
loadgen --binary-client tick on the same runner, over loopback. With --client grpc
(bench/predictions/2026-12-20-grpc-shards.md) the shard has no binary port and loadgen
sends over gRPC streams instead: --mode stream --stream-client callback
--stream-channels per-target --wait sleep, each symbol paced at R / 8 (loadgen's default:
--pace file is the binary clients' only), the first --warmup answers left out of its
latency figures.

  ten_shards_cell.py --build BUILD --input FLOW --out OUT.json --cell C
                     --rounds 1@1000000,10@1000000,10@2000000x5
                     [--seconds 10] [--start-unix-ms T0 --period-s P] [--tick-us 50]
                     [--client binary|grpc] [--warmup N]
                     [--server-arg ARG ...] [--omit-host]

Round k is N@R[xS]: the cells numbered below N run it, each at R messages/s for S
seconds (--seconds unless given); a cell numbered N or above records the round as idle
and waits. A running cell starts a fresh shard, then loadgen with --count R x S (open
loop, --pace file: message n of the input due at start + n / R, whatever its symbol).
With --start-unix-ms every cell of an aggregate run starts round k at the same
wall-clock instant, T0 + k x P seconds
(loadgen --start-at-unix-ms, on the runner's NTP clock); a cell that is not ready by then
fails the round rather than start late. Without it each round starts when ready.

Per round: loadgen's JSON (its start and last answer on the wall clock among it), the
shard's CPU and per-thread CPU, the loadgen's CPU (rusage), machine busy cores, and the
shard's log replayed (replay --out) and compared with its events log by SHA-256. Each
round is appended to --out as it finishes and printed as one ROUND_JSON line, so a killed
job keeps what ran. Logs are deleted once a round is checked. Every shard and loadgen the
cell starts is listed in <work>/server.pids as it starts; SIGTERM stops the round's shard
and loadgen before the cell exits (tools/exchange_tools/procstop.reap_cells stops what a
killed cell left).

Each --server-arg is passed to every round's shard (the scored reserve attempt,
bench/predictions/2026-12-25-tenshard-reserve.md: --initial-orders 524288 --book-stats).
Each round also records the machine's MemAvailable at the shard's start, the time from the
shard's spawn to its first accepted connection, the shard's peak RSS (VmHWM) once loadgen
has ended (both memory figures need Linux), and the per-book lines and the reserve line
the shard prints, if any. The result records when the cell started (cell_started_unix_ms).
--omit-host leaves the runner's host name out of the result.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (the /proc helpers, ports, Out)

SYMBOLS = 8
BOOK_LINE = re.compile(
    r"^exchange_server shard \d+ book (\d+): resting (\d+) peak (\d+) pool_capacity (\d+) "
    r"pool_initial (\d+) id_slots (\d+) id_initial (\d+)$"
)
RESERVE_LINE = re.compile(
    r"^exchange_server books reserve: (\d+) orders, (\d+) id slots \(smallest per book\)$"
)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 22):
            h.update(chunk)
    return h.hexdigest()


PIDS_FILE = "server.pids"  # tools/exchange_tools/procstop.py PIDS_FILE reads it


def record(work: Path, name: str, pid: int) -> None:
    """Note a process this cell started in <work>/server.pids before anything can kill the
    cell, so a test can stop it by pid if the cell dies first (procstop.reap_cells)."""
    with (work / PIDS_FILE).open("a") as f:
        f.write(f"{name} {pid}\n")


def on_sigterm(signum, frame):
    """SIGTERM ends the cell through SystemExit, so each round's finally stops its loadgen
    and shard; Python's default for SIGTERM exits at once and leaves them running."""
    raise SystemExit(128 + signum)


def meminfo_kb(key: str) -> int | None:
    """A /proc/meminfo field in kB (MemAvailable, say); None off Linux."""
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            name, _, rest = line.partition(":")
            if name == key:
                return int(rest.split()[0])
    except OSError:
        return None
    return None


def vmhwm_kb(pid: int) -> int | None:
    """A process's peak resident set (VmHWM) in kB; None off Linux or once it has gone."""
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def shard_lines(text: str) -> dict:
    """The per-book lines (--book-stats) and the reserve line a shard printed."""
    books, reserve = [], None
    for line in text.splitlines():
        if m := BOOK_LINE.match(line):
            b, rest, peak, cap, cap0, slots, slots0 = (int(x) for x in m.groups())
            books.append({"book": b, "resting": rest, "peak": peak, "pool_capacity": cap,
                          "pool_initial": cap0, "id_slots": slots,
                          "id_initial": slots0})  # fmt: skip
        elif m := RESERVE_LINE.match(line):
            reserve = {"orders": int(m.group(1)), "id_slots": int(m.group(2))}
    return {"books": books, "book_reserve": reserve}


def server_cmd(a, port: int, bport: int, log_dir: Path) -> list[str]:
    """One round's shard: the 2026-12-18 cell's flags, then every --server-arg in order."""
    cmd = [str(a.build / "src/server/exchange_server"), "--port", str(port), "--shard", "0",
           "--shards", "1", "--symbols", str(SYMBOLS), "--log-dir", str(log_dir)]  # fmt: skip
    if a.client != "grpc":
        cmd += ["--binary-port", str(bport), "--binary-threads", "1"]
    return cmd + list(a.server_arg or [])


def header(a, rounds: list[dict], have: int) -> dict:
    """The result's header: what the cell was asked to run and where (no host with --omit-host)."""
    return {
        "kind": "ten-shards-cell",
        "cell": a.cell,
        "cpu_model": ac.cpu_model(),
        # the CPUs this process may run on (Linux); the machine's elsewhere
        "nproc": len(os.sched_getaffinity(0))
        if hasattr(os, "sched_getaffinity")
        else os.cpu_count(),
        **({} if a.omit_host else {"host": platform.node()}),
        "input_messages": have,
        "symbols": SYMBOLS,
        "tick_us": a.tick_us,
        "client": a.client,
        "warmup": a.warmup,
        "server_args": list(a.server_arg or []),
        # when this cell's harness started (wall clock): with --start-unix-ms, how long
        # before the common start it was ready to wait for it
        "cell_started_unix_ms": int(time.time() * 1000),
        "rounds_spec": rounds,
        "start_unix_ms": a.start_unix_ms or None,
        "period_s": a.period_s or None,
    }


def replay_check(a, d: Path) -> dict:
    """Replay the shard's admitted input; its events must equal the shard's events log."""
    rep = d / "replayed.bin"
    r = subprocess.run(
        [str(a.build / "src/replay/replay"), str(d / "input.bin"), "--out", str(rep),
         "--warmup", "0"],
        capture_output=True,
        text=True,
        timeout=a.timeout,
    )  # fmt: skip
    ev = d / "events.bin"
    out = {
        "rc": r.returncode,
        "messages": (d / "input.bin").stat().st_size // 48,
        "events": ev.stat().st_size // 48,
        "events_sha256": sha256(ev),
        "stderr_tail": r.stderr[-300:],
    }
    out["replayed_sha256"] = sha256(rep) if rep.exists() else None
    out["identical"] = r.returncode == 0 and out["replayed_sha256"] == out["events_sha256"]
    return out


def parse_rounds(spec: str, seconds: float) -> list[dict]:
    """ "N@R[xS],..." -> [{"cells": N, "rate": R, "seconds": S}, ...]."""
    out = []
    for item in (x.strip() for x in spec.split(",")):
        if not item:
            continue
        n, _, rest = item.partition("@")
        r, _, secs = rest.partition("x")
        rd = {
            "cells": int(n),
            "rate": int(float(r)),
            "seconds": float(secs) if secs else seconds,
        }
        if rd["cells"] < 1 or rd["rate"] <= 0 or rd["seconds"] <= 0:
            raise ValueError(f"bad round {item!r}")
        out.append(rd)
    if not out:
        raise ValueError("no rounds")
    return out


def cell_round(a, k: int, rd: dict, work: Path) -> dict:
    rate, seconds = rd["rate"], rd["seconds"]
    d = work / f"round{k}"
    shutil.rmtree(d, ignore_errors=True)
    (d / "log").mkdir(parents=True)  # the server writes shard.meta there, not mkdir
    count = int(rate * seconds)
    port, bport = ac.free_port(), ac.free_port()
    grpc = a.client == "grpc"
    err = (d / "server.err").open("w")
    srv_cmd = server_cmd(a, port, bport, d / "log")
    srv = lg = None
    row: dict = {
        "round": k,
        "cells": rd["cells"],
        "rate": rate,
        "count": count,
        "seconds": seconds,
        "idle": False,
    }
    try:  # from the shard's start: a SIGTERM any time after it still stops the shard
        row["mem_available_kb_at_start"] = meminfo_kb("MemAvailable")
        spawned = time.monotonic()
        srv = subprocess.Popen(srv_cmd, stderr=err)
        record(a.work, "exchange_server", srv.pid)
        try:
            ac.wait_listening(port if grpc else bport, proc=srv)
            row["startup_s"] = round(time.monotonic() - spawned, 4)
        except SystemExit as e:  # with the server's own words: a bind error, say
            err.flush()
            raise SystemExit(f"{e}\n{(d / 'server.err').read_text()[-1500:]}") from None
        j = d / "loadgen.json"
        if grpc:
            cmd = [str(a.build / "src/server/loadgen"), "--targets", f"127.0.0.1:{port}",
                   "--input", str(a.input), "--count", str(count), "--mode", "stream",
                   "--stream-client", "callback", "--stream-channels", "per-target",
                   "--wait", "sleep", "--rate", str(rate), "--warmup", str(a.warmup),
                   "--json", str(j)]  # fmt: skip
        else:
            cmd = [str(a.build / "src/server/loadgen"), "--targets", f"127.0.0.1:{bport}",
                   "--input", str(a.input), "--count", str(count), "--mode", "binary",
                   "--binary-client", "tick", "--binary-tick-us", str(a.tick_us),
                   "--rate", str(rate), "--pace", "file", "--json", str(j)]  # fmt: skip
            if a.warmup:
                cmd += ["--warmup", str(a.warmup)]
        if a.start_unix_ms:
            start_ms = a.start_unix_ms + int(k * a.period_s * 1000)
            cmd += ["--start-at-unix-ms", str(start_ms)]
            row["start_unix_ms"] = start_ms
        row["cmd"] = " ".join(cmd[1:])
        lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        record(a.work, "loadgen", lg.pid)
        # The CPU window (and busy cores) starts at the round's start instant, not at the
        # launch: a cell waits up to a period for it, and what runs while it waits is not
        # the round's (the smoke, offload 50533750664, divided ~10 s of wall by 2 s of load).
        if a.start_unix_ms:
            time.sleep(max(0.0, row["start_unix_ms"] / 1000 - time.time()))
        c0, th0, m0 = ac.proc_cpu_s(srv.pid), ac.threads_cpu(srv.pid), ac.machine_cpu()
        lg0 = ac.proc_cpu_s(lg.pid)  # reading the input, before the window
        t0 = time.time()
        rc, lg_cpu = ac.wait_rusage(lg, a.timeout)
        wall = time.time() - t0
        row["loadgen_cpu_before_start_s"] = lg0
        if lg0 is not None:
            lg_cpu -= lg0
        c1, th1, m1 = ac.proc_cpu_s(srv.pid), ac.threads_cpu(srv.pid), ac.machine_cpu()
        row["loadgen_rc"] = rc
        row["loadgen_stderr_tail"] = lg.stderr.read().decode(errors="replace")[-1500:]
        row["loadgen"] = json.loads(j.read_text()) if j.exists() else None
        row["loadgen_cpu_s"] = round(lg_cpu, 3)
        row["server_cpu_s"] = round(c1 - c0, 3) if c0 is not None and c1 is not None else None
        row["server_threads"] = ac.threads_delta(th0, th1, wall)
        row["busy_cores"] = ac.busy_cores(m0, m1)
        row["wall_s"] = round(wall, 3)
        row["server_vmhwm_kb"] = vmhwm_kb(srv.pid)  # after loadgen, before the SIGTERM
    finally:
        # a second SIGTERM must not cut this short: it is what stops the shard
        held = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if lg is not None and lg.poll() is None:  # only when the round did not finish
            lg.kill()
            lg.wait()
        if srv is not None and srv.poll() is None:
            srv.send_signal(signal.SIGTERM)
            try:
                srv.wait(timeout=60)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait()
        err.close()
        signal.signal(signal.SIGTERM, held)
    row["server_rc"] = srv.returncode
    srv_err = (d / "server.err").read_text(errors="replace")
    row["server_stderr_tail"] = srv_err[-600:]
    row.update(shard_lines(srv_err))
    row["replay"] = replay_check(a, d / "log")
    lj = row.get("loadgen") or {}
    answered = lj.get("messages", 0) - lj.get("errors", 0) - lj.get("status_frames", 0)
    row["answered"] = answered
    row["answered_rate"] = answered / lj["seconds"] if lj.get("seconds") else None
    if answered and row["server_cpu_s"] is not None:
        row["server_cpu_us_per_msg"] = round(row["server_cpu_s"] / answered * 1e6, 4)
        row["loadgen_cpu_us_per_msg"] = round(lg_cpu / answered * 1e6, 4)
    shutil.rmtree(d, ignore_errors=True)
    return row


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rounds", required=True, help="N@R[xS],... one round each")
    ap.add_argument("--seconds", type=float, default=10.0)
    ap.add_argument("--start-unix-ms", type=int, default=0)
    ap.add_argument("--period-s", type=float, default=0.0)
    ap.add_argument("--tick-us", type=float, default=50.0)
    ap.add_argument("--work", type=Path, default=Path("/tmp/ten-shards-work"))
    ap.add_argument("--timeout", type=float, default=300.0)
    ap.add_argument("--cell", type=int, required=True, help="this cell's number, from 0")
    ap.add_argument("--client", choices=("binary", "grpc"), default="binary")
    ap.add_argument("--warmup", type=int, default=0, help="loadgen --warmup")
    ap.add_argument("--server-arg", action="append", help="passed to every round's shard")
    ap.add_argument("--omit-host", action="store_true", help="no host name in the result")
    a = ap.parse_args(argv)
    signal.signal(signal.SIGTERM, on_sigterm)
    try:
        rounds = parse_rounds(a.rounds, a.seconds)
    except ValueError as e:
        ap.error(str(e))
    longest = max(rd["seconds"] for rd in rounds)
    if a.start_unix_ms and a.period_s < longest + 5:
        ap.error("--period-s must leave at least 5 s after each round's window")
    need = max(int(rd["rate"] * rd["seconds"]) for rd in rounds)
    have = a.input.stat().st_size // 48
    if have < need:
        ap.error(f"--input has {have} messages, a round needs {need}")
    out = ac.Out(a.out, header(a, rounds, have))
    a.work.mkdir(parents=True, exist_ok=True)
    for k, rd in enumerate(rounds):
        if a.cell >= rd["cells"]:
            out.add({"round": k, **rd, "idle": True})
            continue
        out.add(cell_round(a, k, rd, a.work))
    out.done()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
