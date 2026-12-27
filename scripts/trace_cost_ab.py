"""What the shard trace and the path samplers cost, single host (a runner, never the Mac).

The cross-host cell's configuration on one machine: 3 unreplicated engine shards
(binary entry, 24 symbols), the shared binary loadgen at 150,000 orders/s with --trace,
all on one runner. Two arms:
  off: as the cell ran before;
  on:  every shard with --order-trace (one Batch record per read), plus two
       scripts/path_sampler.py processes at 10 Hz (one as the client side's, over the
       shards' ports as remote ports; one as the shard side's, over them as local
       ports), since on two hosts each runner runs one beside its processes.
Each round runs an A/B block (off, on, on, off; on, off, off, on in odd rounds) and an
A/A block of the same shape with both arms off (aa_x, aa_y), so the A/A's spread is the
noise floor of the same statistic as the A/B's.

The committed result (bench/results/trace-cost-ab-offload-51697055827-20261225.json) was
run on the pre-merge, Serve-only trace (f09db3a: one Serve record per read and nothing
else). On code merged with PR 186, --order-trace also writes LogWrite and LogFlush records
and takes the traced apply path, so that result does not describe it.

Per run: the client's exact RTT quantiles from its trace (warmup excluded), CPU per order
(the shards' CPU from /proc, loadgen's from wait4, the samplers' own; total over orders
sent), and in the on arm the shards' residence quantiles (scripts/serve_trace_summary.py).
The result file is rewritten after every run (a killed runner keeps the finished ones).
Aggregates only: no address, port or per-order record is written.

    cd tools && uv run python ../scripts/trace_cost_ab.py --build ../build \\
        --input ../bench/flow_2m_24sym.bin --out RESULT.json [--rounds 4]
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
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (exchange_sdk.ports.free_port)
import serve_trace_summary as sts  # noqa: E402

HERE = Path(__file__).resolve().parent
CLIENT_MAGIC = 0x31494C4344524F45  # "EORDCLI1", loadgen --trace
CLIENT_DT = np.dtype(
    [("sym", "<u4"), ("pad", "<u4"), ("seq", "<u8"), ("sent", "<i8"), ("got", "<i8")]
)
BOUND_CPU_PCT, BOUND_P99_US = 2.0, 20.0  # the coordinator's ruling, 2026-12-25
AB = ("off", "on")
AA = ("aa_x", "aa_y")


def free_ports(n: int) -> list[int]:
    """n exchange_sdk.ports.free_port() ports (below the ephemeral range, checked free, never
    repeated). It used to bind n port-0 sockets and close them (issue 225)."""
    return [ac.free_port() for _ in range(n)]


def cpu_s(pid: int) -> float:
    f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def wait_port(port: int, p: subprocess.Popen, timeout: float = 20) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if p.poll() is not None:
            raise RuntimeError(f"shard exited {p.returncode} before its port opened")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("a shard's port never opened")


def stop(p: subprocess.Popen, timeout: float = 20) -> None:
    if p.poll() is None:
        p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def client_quantiles(path: Path, warmup_per_conn: int) -> dict:
    raw = path.read_bytes()
    head = [int(x) for x in np.frombuffer(raw[:32], "<u8")]
    if head[0] != CLIENT_MAGIC or head[1] != CLIENT_DT.itemsize:
        raise ValueError(f"{path}: not a loadgen trace (header {head})")
    r = np.frombuffer(raw[32:], CLIENT_DT, count=head[2])
    r = r[(r["seq"] >= warmup_per_conn) & (r["got"] > 0)]
    rtt = np.sort((r["got"] - r["sent"]).astype(np.int64))
    n = len(rtt)

    def q(p: float) -> int:  # nearest rank
        return int(rtt[max(0, int(np.ceil(p * n)) - 1)])

    return {"count": n, "p50_ns": q(0.5), "p99_ns": q(0.99), "p999_ns": q(0.999),
            "max_ns": int(rtt[-1])}  # fmt: skip


def run_once(a, arm: str, work: Path) -> dict:
    on = arm == "on"
    gports, bports = free_ports(3), free_ports(3)
    dirs, shards, samplers = [], [], []
    try:
        for i in range(3):
            d = work / f"s{i}"
            d.mkdir()
            args = [str(a.build / "src/server/exchange_server"), "--port", str(gports[i]),
                    "--shard", str(i), "--shards", "3", "--symbols", str(a.symbols),
                    "--log-dir", str(d), "--binary-port", str(bports[i])]  # fmt: skip
            if on:
                args.append("--order-trace")
            dirs.append(d)
            shards.append(
                subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            )
        for p, port in zip(shards, bports, strict=True):
            wait_port(port, p)
        if on:
            plist = ",".join(map(str, bports))
            for side, extra in (("client", []), ("shard", ["--local"])):
                samplers.append(
                    subprocess.Popen(
                        [sys.executable, "-I", str(HERE / "path_sampler.py"), "--out",
                         str(work / f"path-{side}.json"), "--ports", plist, *extra],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    )
                )  # fmt: skip
        c0 = [cpu_s(p.pid) for p in shards]
        js, tr = work / "lg.json", work / "lg-trace.bin"
        lg = subprocess.Popen(
            [str(a.build / "src/server/loadgen"), "--targets",
             ",".join(f"127.0.0.1:{p}" for p in bports), "--input", str(a.input),
             "--rate", str(a.rate), "--warmup", str(a.warmup), "--mode", "binary",
             "--binary-client", "shared", "--trace", str(tr), "--json", str(js)],
            stdout=subprocess.DEVNULL, stderr=(work / "lg.err").open("wb"),
        )  # fmt: skip
        _, status, ru = os.wait4(lg.pid, 0)
        lg.returncode = os.waitstatus_to_exitcode(status)
        lg_err = re.sub(r"\d+\.\d+\.\d+\.\d+(:\d+)?", "<addr>",
                        (work / "lg.err").read_text(errors="replace"))[-800:]  # fmt: skip
        shard_cpu = sum(cpu_s(p.pid) - c for p, c in zip(shards, c0, strict=True))
        for p in samplers:
            stop(p, 10)
        for p in shards:
            stop(p)
        out = json.loads(js.read_text()) if js.exists() else {}
        row = {
            "arm": arm,
            "rc": lg.returncode,
            "loadgen_tail": lg_err if lg.returncode else "",
            "messages": out.get("messages"),
            "errors": out.get("errors"),
            "achieved_rate": out.get("achieved_rate"),
            "connect_ns": out.get("connect_ns"),
            "max_behind_schedule_ns": out.get("max_behind_schedule_ns"),
            "rtt_hist_p99_ns": (out.get("rtt") or {}).get("p99_ns"),
            "load_1m_after": os.getloadavg()[0],
        }
        if tr.exists():
            row["rtt"] = client_quantiles(tr, a.warmup // a.symbols)
        sampler_cpu = 0.0
        for side in ("client", "shard"):
            f = work / f"path-{side}.json"
            if f.exists():
                s = json.loads(f.read_text())
                sampler_cpu += s["cpu_s"]
                row[f"sampler_{side}"] = {"cpu_s": s["cpu_s"], "seconds": s["seconds"],
                                          "rows": len(s["per_second"])}  # fmt: skip
        cpu = {"shards_s": round(shard_cpu, 3),
               "loadgen_s": round(ru.ru_utime + ru.ru_stime, 3),
               "samplers_s": round(sampler_cpu, 3)}  # fmt: skip
        cpu["total_s"] = round(sum(cpu.values()), 3)
        if row["messages"]:
            cpu["us_per_order"] = round(cpu["total_s"] / row["messages"] * 1e6, 4)
        row["cpu"] = cpu
        if on:
            s = sts.summarize(dirs)
            row["residence"] = s["residence"]
            row["handler"] = s["handler"]
            row["trace_dropped"] = s["dropped"]
            row["residence_per_second_p99_max_ns"] = max(
                (x["p99_ns"] for x in s["per_second"] if "p99_ns" in x), default=None
            )
        return row
    finally:
        for p in samplers + shards:
            if p.poll() is None:
                p.kill()
                p.wait()


def order(block: tuple[str, str], r: int) -> list[str]:
    x, y = block
    return [x, y, y, x] if r % 2 == 0 else [y, x, x, y]


def summary(runs: list[dict]) -> dict:
    """Per round and block: B minus A of the mean of each arm's two runs. The A/A's
    largest |difference| over rounds is the floor; the A/B's median is the cost."""

    def m(rs, arm, f):
        v = [f(x) for x in rs if x["arm"] == arm and x["rc"] == 0 and x.get("rtt")]
        return statistics.mean(v) if len(v) == 2 else None

    metrics = {
        "p99_us": lambda x: x["rtt"]["p99_ns"] / 1e3,
        "cpu_us_per_order": lambda x: x["cpu"]["us_per_order"],
    }
    out = {"bounds": {"cpu_pct": BOUND_CPU_PCT, "p99_us": BOUND_P99_US}, "rounds": []}
    for r in sorted({x["round"] for x in runs}):
        row = {"round": r}
        for name, (a_arm, b_arm) in (("ab", AB), ("aa", AA)):
            rs = [x for x in runs if x["round"] == r and x["block"] == name]
            for k, f in metrics.items():
                a, b = m(rs, a_arm, f), m(rs, b_arm, f)
                if a is not None and b is not None:
                    row[f"{name}_{k}_diff"] = round(b - a, 4)
                    if k == "cpu_us_per_order":
                        row[f"{name}_cpu_pct_diff"] = round((b - a) / a * 100, 3)
        out["rounds"].append(row)

    def col(key):
        return [x[key] for x in out["rounds"] if key in x]

    for k in ("p99_us", "cpu_pct"):
        aa = col(f"aa_{k}_diff")
        ab = col(f"ab_{k}_diff")
        bound = BOUND_P99_US if k == "p99_us" else BOUND_CPU_PCT
        floor = max((abs(v) for v in aa), default=None)
        cost = statistics.median(ab) if ab else None
        out[k] = {
            "aa_floor": floor,
            "ab_median": cost,
            "ab_range": [min(ab), max(ab)] if ab else None,
            "rounds": len(ab),
            "resolvable": floor is not None and floor < bound,
            "within": floor is not None and floor < bound and cost is not None and cost <= bound,
        }
    out["verdict"] = "within" if out["p99_us"]["within"] and out["cpu_pct"]["within"] else "over"
    return out


def machine() -> dict:
    model = ""
    try:
        for ln in Path("/proc/cpuinfo").read_text().splitlines():
            if ln.startswith("model name"):
                model = ln.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return {"cpu_model": model, "nproc": os.cpu_count(), "os": platform.platform(),
            "load_1m_before": os.getloadavg()[0]}  # fmt: skip


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rounds", type=int, default=4)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--commit", default="")
    a = ap.parse_args(argv)
    a.build = a.build.resolve()
    doc = {
        "kind": "trace-cost-ab",
        "scored": False,
        "label": "unscored: the cost of the shard trace and path samplers, single host",
        "commit": a.commit,
        "config": {
            "rate": a.rate,
            "warmup": a.warmup,
            "symbols": a.symbols,
            "shards": 3,
            "arm": "engine",
            "client": "binary shared --trace",
            "samplers_on": 2,
            "sampler_hz": 10,
            "rounds": a.rounds,
        },  # fmt: skip
        "machine": machine(),
        "runs": [],
    }
    for r in range(a.rounds):
        for name, block in (("ab", AB), ("aa", AA)):
            for k, arm in enumerate(order(block, r)):
                work = Path(tempfile.mkdtemp(prefix="tcab-"))
                try:
                    row = run_once(a, "on" if arm == "on" else "off", work)
                finally:
                    shutil.rmtree(work, ignore_errors=True)
                row.update({"round": r, "block": name, "slot": k, "arm": arm})
                doc["runs"].append(row)
                doc["summary"] = summary(doc["runs"])
                a.out.write_text(json.dumps(doc, indent=1) + "\n")
                rtt = row.get("rtt", {}).get("p99_ns")
                print(f"round {r} {name} {k} {arm}: rc {row['rc']} p99 "
                      f"{rtt / 1e3 if rtt else None} us cpu/order "
                      f"{row['cpu'].get('us_per_order')} us", flush=True)  # fmt: skip
    print(json.dumps(doc["summary"], indent=1))
    return 0 if all(x["rc"] == 0 for x in doc["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
