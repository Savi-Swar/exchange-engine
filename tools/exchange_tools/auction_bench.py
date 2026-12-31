"""Auction throughput: the core alone, then the exchange with local and remote bidders.

    uv run auction-bench --build ../build --out ../bench/results/auction-<ts>.json \
        --update-readme ../README.md

1. Core: `auction_loadgen --inproc` runs K bidders' worth of second-price
   auctions with pacing in one thread. P copies run at once (one Auctioneer per
   process, the way shards would split advertisers); the aggregate is P x count
   over the slowest copy's wall time, so a straggler counts against it. Median of
   `--repeat` runs per P.
2. Exchange, local bidders: `auction_server --local-bidders N` (synthetic bidders
   in process, no bidder RPC), driven over gRPC by `auction_loadgen` at each
   offered rate. Measures the exchange's request path: gRPC, fan-out bookkeeping,
   the auction under its mutex, the append-only bid log.
3. Exchange, remote bidders: the same with `bidder_sim` processes on localhost,
   so every auction also makes N bidder RPCs under one `tmax` deadline.
After every exchange run the bid log is replayed (`--verify-log`) and must be
identical. Every run records the machine state (load, swap, heavy processes).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import socket
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

from exchange_sdk.machine import machine_state
from exchange_sdk.ports import free_port

from exchange_tools.bench import git_commit, machine_info
from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
SEED = 7


def wait_port(port: int, timeout: float = 10.0) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise SystemExit(f"nothing listening on {port}")


def core_run(loadgen: Path, procs: int, bidders: int, count: int, tmp: Path) -> dict:
    outs = [tmp / f"core-{procs}-{i}.json" for i in range(procs)]
    ps = [
        subprocess.Popen(
            [
                str(loadgen),
                "--inproc",
                str(bidders),
                "--count",
                str(count),
                "--seed",
                str(i + 1),
                "--json",
                str(o),
            ],
            stdout=subprocess.DEVNULL,
        )
        for i, o in enumerate(outs)
    ]
    for p in ps:
        if p.wait() != 0:
            raise SystemExit("auction_loadgen --inproc failed")
    runs = [json.loads(o.read_text()) for o in outs]
    slowest = max(r["seconds"] for r in runs)
    return {
        "processes": procs,
        "per_process_per_s": [round(r["auctions_per_s"]) for r in runs],
        "aggregate_per_s": round(procs * count / slowest),
        "sold": sum(r["sold"] for r in runs),
    }


class Exchange:
    def __init__(self, build: Path, log_dir: Path, local: int, remote: int, tmax_ms: int):
        bin_ = build / "src" / "server"
        self.loadgen = bin_ / "auction_loadgen"
        self.log_dir = log_dir
        self.bidders = []
        addrs = []
        for i in range(remote):
            port = free_port()
            self.bidders.append(
                subprocess.Popen(
                    [
                        str(bin_ / "bidder_sim"),
                        "--port",
                        str(port),
                        "--mean-micros",
                        str(800_000 + 50_000 * i),
                        "--seed",
                        str(i + 1),
                    ],
                    stderr=subprocess.DEVNULL,
                )
            )
            addrs.append(f"127.0.0.1:{port}")
        for a in addrs:
            wait_port(int(a.rsplit(":", 1)[1]))
        self.port = free_port()
        cmd = [
            str(bin_ / "auction_server"),
            "--port",
            str(self.port),
            "--tmax-ms",
            str(tmax_ms),
            "--log-dir",
            str(log_dir),
            "--seed",
            str(SEED),
        ]
        if addrs:
            cmd += ["--bidders", ",".join(addrs)]
        if local:
            cmd += ["--local-bidders", str(local)]
        self.server = subprocess.Popen(cmd, stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        wait_port(self.port)
        time.sleep(0.5)  # bidder channels connect at registration

    def load(self, rate: int, seconds: float, threads: int, out: Path) -> dict:
        subprocess.run(
            [
                str(self.loadgen),
                "--target",
                f"127.0.0.1:{self.port}",
                "--rate",
                str(rate),
                "--count",
                str(int(rate * seconds)),
                "--threads",
                str(threads),
                "--json",
                str(out),
            ],
            check=False,
            stdout=subprocess.DEVNULL,
            timeout=seconds * 10 + 60,
        )
        return json.loads(out.read_text())

    def stop_and_verify(self) -> bool:
        self.server.terminate()
        self.server.wait(timeout=10)
        for b in self.bidders:
            b.terminate()
            b.wait(timeout=10)
        r = subprocess.run(
            [
                str(self.loadgen),
                "--verify-log",
                str(self.log_dir / "auctions.bin"),
                "--seed",
                str(SEED),
            ],
            capture_output=True,
            text=True,
            timeout=600,
        )
        return r.returncode == 0 and "0 mismatches: identical" in r.stdout


def service_runs(
    build: Path,
    kind: str,
    local: int,
    remote: int,
    rates: list[int],
    seconds: float,
    threads: int,
    tmax_ms: int,
    tmp: Path,
) -> list[dict]:
    rows = []
    for rate in rates:
        log_dir = tmp / f"{kind}-{rate}"
        log_dir.mkdir()
        ex = Exchange(build, log_dir, local, remote, tmax_ms)
        state = machine_state()
        try:
            r = ex.load(rate, seconds, threads, tmp / f"{kind}-{rate}.json")
        finally:
            identical = ex.stop_and_verify()
        r.update(
            {
                "kind": kind,
                "bidders": local + remote,
                "tmax_ms": tmax_ms,
                "log_replay_identical": identical,
                "machine": state,
            }
        )
        rows.append(r)
        print(
            f"{kind} offered {rate}/s: achieved {r['auctions_per_s']:.0f}/s, rtt p99 "
            f"{r['rtt_us']['p99']} us, errors {r['errors']}, replay {identical}",
            flush=True,
        )
    return rows


def fmt_int(x: float, favourable: str = "high") -> str:
    """Auctions per second, rounded down (exchange_tools.rounding); whole values print as is."""
    return fmt(x, 0, favourable, grouping=True)


def markdown(d: dict) -> str:
    m = d["machine"]
    lines = [
        f"Measured {d['utc'][:10]} at commit `{d['commit'][:7]}` on {m.get('cpu', '?')} "
        f"({m.get('cores', '?')} cores). Load average at start {m['state']['load_avg'][0]}, swap "
        f"in use {m['state'].get('swap_used_mb')} MiB, {len(m['state']['heavy_processes'] or [])} "
        "other process(es) above half a core or 1 GiB.",
        "",
        f"Core alone: second-price auctions with reserve and pacing, {d['core_bidders']} bidders, "
        f"{fmt_int(d['core_count'], 'none')} auctions per process, median of {d['repeat']} "
        "runs; the "
        "noise floor is half the spread of those runs.",
        "",
        "| Processes | Aggregate auctions/s | Noise floor | Per process (median run) |",
        "|---:|---:|---:|---|",
    ]
    for row in d["core"]:
        per = ", ".join(fmt_int(x) for x in row["median_run"]["per_process_per_s"])
        spread = d["core_spread_pct"][str(row["processes"])]
        lines.append(
            f"| {row['processes']} | {fmt_int(row['aggregate_per_s'])} | ±{spread}% | {per} |"
        )
    lines += [
        "",
        f"Exchange over gRPC: one `auction_server`, `auction_loadgen` with {d['threads']} "
        f"synchronous client threads on the same machine, {d['seconds']} s per rate, tmax "
        f"{d['tmax_ms']} ms. Response time is from the intended send time.",
        "",
        "| Bidders | Offered/s | Achieved/s | RTT p50 | RTT p99 | Response p99 | Bidder timeouts "
        "| Errors | Log replay |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in d["service"]:
        who = f"{r['bidders']} {'in process' if r['kind'] == 'local' else 'bidder_sim over gRPC'}"
        lines.append(
            f"| {who} | {fmt_int(r['offered_rate'], 'none')} | {fmt_int(r['auctions_per_s'])} "
            f"| {r['rtt_us']['p50']} µs | {r['rtt_us']['p99']} µs | {r['response_us']['p99']} µs "
            f"| {r['timeouts']} | {r['errors']} "
            f"| {'identical' if r['log_replay_identical'] else 'DIFFERENT'} |"
        )
    return "\n".join(lines)


def update_readme(readme: Path, block: str) -> None:
    text = readme.read_text()
    start, end = "<!-- auction:start -->", "<!-- auction:end -->"
    if start not in text:
        raise SystemExit(f"{readme} has no {start} marker")
    head, rest = text.split(start, 1)
    _, tail = rest.split(end, 1)
    readme.write_text(f"{head}{start}\n{block}\n{end}{tail}")


def ints(s: str) -> list[int]:
    return [int(x) for x in s.split(",") if x]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--build", type=Path, default=REPO / "build")
    ap.add_argument("--core-procs", default="1,2,4,8")
    ap.add_argument("--core-count", type=int, default=5_000_000)
    ap.add_argument("--core-bidders", type=int, default=20)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--local-bidders", type=int, default=8)
    ap.add_argument("--remote-bidders", type=int, default=4)
    ap.add_argument("--local-rates", default="5000,20000,50000")
    ap.add_argument("--remote-rates", default="2000,10000")
    ap.add_argument("--seconds", type=float, default=5.0)
    ap.add_argument("--threads", type=int, default=64)
    ap.add_argument("--tmax-ms", type=int, default=50)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--update-readme", type=Path)
    a = ap.parse_args(argv)
    loadgen = a.build / "src" / "server" / "auction_loadgen"
    if not loadgen.is_file():
        raise SystemExit(f"missing {loadgen}; build with -DEXCHANGE_BUILD_GRPC=ON")
    machine = machine_info()  # before anything of ours runs
    tmp = Path(tempfile.mkdtemp(prefix="auction-bench-"))
    core = []
    for p in ints(a.core_procs):
        runs = [core_run(loadgen, p, a.core_bidders, a.core_count, tmp) for _ in range(a.repeat)]
        runs.sort(key=lambda r: r["aggregate_per_s"])
        med = runs[len(runs) // 2]
        core.append(
            {
                "processes": p,
                "aggregate_per_s": med["aggregate_per_s"],
                "runs_aggregate_per_s": [r["aggregate_per_s"] for r in runs],
                "median_run": med,
            }
        )
        print(
            f"core x{p}: {med['aggregate_per_s']:,} auctions/s "
            f"(runs {[r['aggregate_per_s'] for r in runs]})",
            flush=True,
        )
    service = service_runs(
        a.build,
        "local",
        a.local_bidders,
        0,
        ints(a.local_rates),
        a.seconds,
        a.threads,
        a.tmax_ms,
        tmp,
    )
    service += service_runs(
        a.build,
        "remote",
        0,
        a.remote_bidders,
        ints(a.remote_rates),
        a.seconds,
        a.threads,
        a.tmax_ms,
        tmp,
    )
    d = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(REPO),
        "machine": machine,
        "machine_after": machine_state(),
        "core_bidders": a.core_bidders,
        "core_count": a.core_count,
        "repeat": a.repeat,
        "core": core,
        "threads": a.threads,
        "seconds": a.seconds,
        "tmax_ms": a.tmax_ms,
        "service": service,
        "core_spread_pct": {
            str(c["processes"]): round(
                100
                * (max(c["runs_aggregate_per_s"]) - min(c["runs_aggregate_per_s"]))
                / 2
                / statistics.median(c["runs_aggregate_per_s"]),
                1,
            )
            for c in core
        },
    }
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    if a.update_readme:
        update_readme(a.update_readme, markdown(d))
    print(markdown(d))
    bad = any(not r["log_replay_identical"] or r["errors"] for r in service)
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
