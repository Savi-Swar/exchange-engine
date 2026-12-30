"""End-to-end benchmark: N shard servers + loadgen over gRPC on localhost.

    uv run e2e --build-dir ../build --input ../bench/flow_600k_24sym.bin \
        --shards 3 --symbols 24 --rate 150000 --repeat 3 --update-readme ../README.md

Per repetition: start the shard processes with log dirs, wait for the ports,
run loadgen, SIGTERM the shards, then replay each shard's admitted input log
and require its event log to be reproduced byte for byte. Results go to
bench/results/e2e-<utc-timestamp>.json and the README block between
<!-- e2e:start --> and <!-- e2e:end -->.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from exchange_sdk.ports import free_port

from exchange_tools import histogram_edges
from exchange_tools.bench import fmt_ns, git_commit, machine_info, sha256
from exchange_tools.rounding import fmt


def wait_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as s:
            s.settimeout(0.2)
            try:
                s.connect(("127.0.0.1", port))
                return
            except OSError:
                time.sleep(0.05)
    raise SystemExit(f"port {port} not ready after {timeout}s")


def port_is_free(port: int) -> bool:
    """Nothing holds port on any address: the check exchange_sdk.ports.free_port() makes."""
    with socket.socket() as s:
        try:
            s.bind(("0.0.0.0", port))
        except OSError:
            return False
    return True


def shard_ports(shards: int, base: int | None = None) -> list[int]:
    """The shards' gRPC ports.

    No base (the default): each its own exchange_sdk.ports.free_port(), below the kernel's
    ephemeral range, checked free and never the same twice, so a port something already
    holds is never picked. The default used to be the block 50051+i (soak 50061+i), which
    failed as one shard's bind error once anything held one of its ports (issue 225).
    A base: the block base .. base + shards - 1, every port in it checked free first, so a
    held port stops the run here, by name, before any shard starts."""
    if base is None:
        return [free_port() for _ in range(shards)]
    ports = list(range(base, base + shards))
    held = [p for p in ports if not port_is_free(p)]
    if held:
        raise SystemExit(
            f"--base-port {base}: port(s) {held} of {ports[0]}..{ports[-1]} are in use; "
            "omit --base-port to take free ports"
        )
    return ports


def start_shards(
    server: Path,
    shards: int,
    symbols: int,
    ports: int | list[int],
    logroot: Path,
    book: str,
    echo: bool,
    extra_args: list[str] | None = None,
):
    """ports: one per shard (from shard_ports), or a base port for base + i."""
    if isinstance(ports, int):
        ports = [ports + i for i in range(shards)]
    procs = []
    for i in range(shards):
        d = logroot / f"shard{i}"
        d.mkdir(parents=True, exist_ok=True)
        cmd = [
            str(server),
            "--port",
            str(ports[i]),
            "--shard",
            str(i),
            "--shards",
            str(shards),
            "--symbols",
            str(symbols),
            "--log-dir",
            str(d),
            "--book",
            book,
        ]
        if echo:
            cmd.append("--echo")
        cmd += extra_args or []
        procs.append(subprocess.Popen(cmd, stderr=subprocess.DEVNULL))
    for i in range(shards):
        wait_port(ports[i])
    return procs


def stop_shards(procs) -> None:
    for p in procs:
        p.send_signal(signal.SIGTERM)
    for p in procs:
        p.wait(timeout=15)


def check_logs(replay: Path, logroot: Path, shards: int, symbols: int) -> list[dict]:
    out = []
    for i in range(shards):
        d = logroot / f"shard{i}"
        inp, ev, rep = d / "input.bin", d / "events.bin", d / "replayed.bin"
        subprocess.run(
            # --shard/--shards: the server rejects symbols it does not serve; replay must too
            [
                str(replay),
                str(inp),
                "--symbols",
                str(symbols),
                "--shard",
                str(i),
                "--shards",
                str(shards),
                "--out",
                str(rep),
                "--warmup",
                "0",
            ],
            check=True,
            capture_output=True,
        )
        out.append(
            {
                "shard": i,
                "messages": inp.stat().st_size // 48,
                "events": ev.stat().st_size // 48,
                "events_sha256": sha256(ev),
                "reproduced": ev.read_bytes() == rep.read_bytes(),
            }
        )
    return out


def run_loadgen(loadgen: Path, targets: list[str], a, tmp: Path) -> dict:
    js = tmp / "loadgen.json"
    cmd = [
        str(loadgen),
        "--targets",
        ",".join(targets),
        "--input",
        str(a.input),
        "--rate",
        str(a.rate),
        "--mode",
        a.mode,
        "--warmup",
        str(a.warmup),
        "--json",
        str(js),
    ]
    if a.count:
        cmd += ["--count", str(a.count)]
    r = subprocess.run(cmd, capture_output=True, text=True)
    print(r.stderr, file=sys.stderr, end="")
    if r.returncode not in (0, 1):
        raise SystemExit(f"loadgen failed: {r.stderr}")
    return json.loads(js.read_text())


def med(runs: list[dict], *path):
    vals = []
    for r in runs:
        v = r
        for k in path:
            v = v[k]
        vals.append(v)
    return statistics.median(vals)


def summarize(runs: list[dict]) -> dict:
    return {
        "achieved_rate_median": med(runs, "loadgen", "achieved_rate"),
        "rtt_p50_ns": med(runs, "loadgen", "rtt", "p50_ns"),
        "rtt_p99_ns": med(runs, "loadgen", "rtt", "p99_ns"),
        "rtt_p999_ns": med(runs, "loadgen", "rtt", "p999_ns"),
        "rtt_max_ns": med(runs, "loadgen", "rtt", "max_ns"),
        "response_p50_ns": med(runs, "loadgen", "response_time", "p50_ns"),
        "response_p99_ns": med(runs, "loadgen", "response_time", "p99_ns"),
        "errors": sum(r["loadgen"]["errors"] for r in runs),
        "rejects": sum(r["loadgen"]["rejects"] for r in runs),
        "logs_reproduced": sum(x["reproduced"] for r in runs for x in r["shard_logs"]),
        "logs_total": sum(len(r["shard_logs"]) for r in runs),
    }


def upper_median(runs: list[dict], *path) -> float:
    """The median over runs of each run's histogram bucket upper edge (loadgen reports a
    percentile as its bucket's lower edge; histogram_edges.edges)."""
    return statistics.median(histogram_edges.edges(med([r], *path))[1] for r in runs)


def row(
    label: str, result: dict, s: dict, control: bool = False, runs: list[dict] | None = None
) -> str:
    """One block row. The echo row is the control: the README reads matching's cost as
    engine minus echo, so its rate rounds up and its latencies down (control=True), and
    its percentiles are the runs' median bucket lower edges. The engine row's percentiles
    are the median of the runs' bucket upper edges when `runs` is given; its max is exact."""
    logs = f"{s['logs_reproduced']}/{s['logs_total']}" if s["logs_total"] else "n/a"
    rate, lat = ("low", "high") if control else ("high", "low")

    def pct(hist: str, key: str) -> float:
        if control or not runs:
            return s[f"{'rtt' if hist == 'rtt' else 'response'}_{key}"]
        return upper_median(runs, "loadgen", hist, key)

    cells = [
        label,
        str(result["shards"]),
        fmt(result["rate"], 0, "none", grouping=True),  # offered: a config value
        fmt(s["achieved_rate_median"], 0, rate, grouping=True),
        fmt_ns(pct("rtt", "p50_ns"), lat),
        fmt_ns(pct("rtt", "p99_ns"), lat),
        fmt_ns(pct("rtt", "p999_ns"), lat),
        fmt_ns(s["rtt_max_ns"], lat),
        fmt_ns(pct("response_time", "p99_ns"), lat),
        str(s["errors"]),
        str(s["rejects"]),
        logs,
    ]
    return "| " + " | ".join(cells) + " |"


def markdown(result: dict) -> str:
    m = result["machine"]
    s = result["summary"]
    load = m.get("load_avg_1m")
    cores = m.get("cores") or 1
    cond = f" Load average at start: {load}." if load is not None else ""
    if load is not None and load > cores:
        cond += f" **Above the {cores} cores: other work was running; lower bound only.**"
    lines = [
        f"Measured {result['timestamp_utc'][:10]} at commit `{result['commit']}` on "
        f"{m.get('cpu', '?')} ({m.get('cores', '?')} cores), {m.get('platform', '')}.{cond}",
        "",
        f"{result['shards']} shard process(es) and the load generator on the same machine, "
        f"localhost TCP, gRPC {result['mode']} RPCs, one client thread per symbol "
        f"({result['symbols']} symbols). Input `{result['input']['name']}`, "
        f"**{result['input']['kind']}**. Median of {result['repeat']} run(s); shards restart "
        "between runs. RTT is request-to-response; response time is measured from the "
        "intended (paced) send time, so it includes queueing when the offered rate is not met.",
        "",
        "| Server | Shards | Offered (msgs/s) | Achieved | RTT p50 | RTT p99 | RTT p99.9 "
        "| RTT max | Response p99 | Errors | Rejects | Shard logs reproduced by replay |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
        row("matching engine", result, s, runs=result.get("runs")),
    ]
    if result.get("echo_summary"):
        lines.append(
            row("echo (gRPC only, no matching)", result, result["echo_summary"], control=True)
        )
        lines += [
            "",
            "The echo row is the same server with `--echo`: the request is acknowledged "
            "without touching the engine or the logs, so it is the cost of gRPC, TCP loopback "
            "and the client threads alone. The difference between the rows is what matching "
            "plus the mutex plus the log append cost end to end.",
        ]
    if result.get("runs"):
        lines += [
            "",
            "The matching engine's RTT and response percentiles are histogram bucket upper "
            "edges (the median of the runs' upper edges), so the true value is below them"
            + (
                "; the echo row's are bucket lower edges, as for a control"
                if result.get("echo_summary")
                else ""
            )
            + ". Max is exact.",
        ]
    return "\n".join(lines)


def update_readme(readme: Path, table: str) -> None:
    start, end = "<!-- e2e:start -->", "<!-- e2e:end -->"
    text = readme.read_text()
    if start not in text or end not in text:
        raise SystemExit(f"{readme} lacks {start}/{end} markers")
    pre, rest = text.split(start, 1)
    _, post = rest.split(end, 1)
    readme.write_text(f"{pre}{start}\n{table}\n{end}{post}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--build-dir", type=Path, default=Path(__file__).resolve().parents[2] / "build")
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--kind", default="synthetic Poisson flow (tools/exchange_tools/gen_flow.py)")
    ap.add_argument("--shards", type=int, default=3)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--count", type=int, default=0)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--mode", choices=["unary", "stream"], default="unary")
    ap.add_argument("--book", choices=["fast", "map"], default="fast")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument(
        "--base-port",
        type=int,
        help="shard i on base + i, the whole block checked free first "
        "(default: a free port per shard)",
    )
    ap.add_argument(
        "--targets", help="comma-separated; skip launching shards (e.g. a kind cluster)"
    )
    ap.add_argument("--with-echo", action="store_true", help="also run the echo reference")
    ap.add_argument(
        "--results-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "bench" / "results",
    )
    ap.add_argument("--update-readme", type=Path)
    a = ap.parse_args(argv)

    server = a.build_dir / "src" / "server" / "exchange_server"
    loadgen = a.build_dir / "src" / "server" / "loadgen"
    replay = a.build_dir / "src" / "replay" / "replay"
    for b in (loadgen, replay) + (() if a.targets else (server,)):
        if not b.is_file():
            raise SystemExit(f"missing {b}; build with -DEXCHANGE_BUILD_GRPC=ON")
    repo = Path(__file__).resolve().parents[2]
    # an explicit block is checked once: between runs the shards' old connections can
    # still hold its ports in TIME_WAIT, which the servers' own binds allow
    fixed = None if a.targets or a.base_port is None else shard_ports(a.shards, a.base_port)

    def do_runs(echo: bool) -> list[dict]:
        runs = []
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            for rep in range(a.repeat):
                logroot = tmp / f"run{rep}"
                procs = None
                if a.targets:
                    targets = a.targets.split(",")
                else:
                    ports = fixed or shard_ports(a.shards)
                    procs = start_shards(server, a.shards, a.symbols, ports, logroot, a.book, echo)
                    targets = [f"127.0.0.1:{p}" for p in ports]
                print(f"[{'echo' if echo else 'engine'} run {rep}] -> {targets}", file=sys.stderr)
                lg = run_loadgen(loadgen, targets, a, tmp)
                logs = []
                if procs is not None:
                    stop_shards(procs)
                    if not echo:
                        logs = check_logs(replay, logroot, a.shards, a.symbols)
                runs.append({"loadgen": lg, "shard_logs": logs})
        return runs

    machine = machine_info()  # sample load BEFORE our own shards and client threads add to it
    runs = do_runs(echo=False)
    summary = summarize(runs)
    echo_runs = do_runs(echo=True) if a.with_echo and not a.targets else []
    echo_summary = summarize(echo_runs) if echo_runs else None
    result = {
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(repo),
        "machine": machine,
        "shards": a.shards,
        "symbols": a.symbols,
        "mode": a.mode,
        "book": a.book,
        "rate": a.rate,
        "repeat": a.repeat,
        "targets": a.targets,
        "input": {
            "name": a.input.name,
            "messages": a.input.stat().st_size // 48,
            "sha256": sha256(a.input),
            "kind": a.kind,
        },
        "summary": summary,
        "runs": runs,
        "echo_summary": echo_summary,
        "echo_runs": echo_runs,
    }
    a.results_dir.mkdir(parents=True, exist_ok=True)
    out = a.results_dir / ("e2e-" + result["timestamp_utc"].replace(":", "") + ".json")
    out.write_text(json.dumps(result, indent=2) + "\n")
    table = markdown(result)
    print(table)
    print(f"\nwrote {out}", file=sys.stderr)
    if a.update_readme:
        update_readme(a.update_readme, table)
    return (
        0 if summary["errors"] == 0 and summary["logs_reproduced"] == summary["logs_total"] else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
