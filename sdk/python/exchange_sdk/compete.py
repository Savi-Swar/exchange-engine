"""Competition harness: start shards, run a population of bots for a while, stop,
compute the leaderboard from the shard logs and check the logs replay.

    uv run compete --build ../../build --shards 2 --symbols 4 --bots 12 --seconds 30 \
        --out ../../bench/results/compete-<ts>.json [--html ../../site/leaderboard.html]

The bot population is deterministic from --seed: 1/3 market makers, 1/2 noise
traders, the rest momentum, each with its own account. The run records the load
average before and after because bot throughput depends on it.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import platform
import signal
import socket
import subprocess
import time
from pathlib import Path

from exchange_sdk import wire
from exchange_sdk.bots import BotRunner, MarketMaker, Momentum, NoiseTrader
from exchange_sdk.leaderboard import compute, render_html, render_markdown


def wait_port(port: int, timeout: float = 10.0) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise SystemExit(f"port {port} not ready")


def free_ports(n: int) -> list[int]:
    """n distinct free ports: every socket stays bound until all are chosen, so the
    kernel cannot hand out the same port twice."""
    socks = []
    try:
        for _ in range(n):
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            socks.append(s)
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


def wait_listening(proc: subprocess.Popen, err: Path, port: int, timeout: float = 10.0) -> None:
    """Until this server says it is listening. A connect to its port is not proof:
    another process may hold the port, and then this server exits instead."""
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise SystemExit(f"server for port {port} exited {proc.returncode}: {err.read_text()}")
        if "listening on" in err.read_text(errors="replace"):
            wait_port(port)
            return
        time.sleep(0.05)
    raise SystemExit(f"server for port {port} not listening after {timeout} s")


def load_avg() -> float | None:
    with contextlib.suppress(OSError):
        return round(os.getloadavg()[0], 1)
    return None


def population(n: int, symbols: int, seed: int) -> list:
    bots = []
    syms = list(range(symbols))
    for i in range(n):
        acct = 100 + i
        kind = i % 6
        if kind in (0, 1):
            bots.append(MarketMaker(acct, symbols=syms, seed=seed + i, half_spread=1 + i % 3))
        elif kind in (2, 3, 4):
            bots.append(NoiseTrader(acct, symbols=syms, seed=seed + i, p=0.4))
        else:
            bots.append(Momentum(acct, symbols=syms, seed=seed + i))
    return bots


def run(
    build: Path,
    shards: int,
    symbols: int,
    bots: int,
    seconds: float,
    seed: int,
    logroot: Path,
    rate_limit: int,
) -> dict:
    server = build / "src" / "server" / "exchange_server"
    replay = build / "src" / "replay" / "replay"
    if not server.is_file():
        raise SystemExit(f"missing {server}; build with -DEXCHANGE_BUILD_GRPC=ON")
    ports = free_ports(shards)
    procs = []
    for i in range(shards):
        d = logroot / f"shard{i}"
        d.mkdir(parents=True, exist_ok=True)
        procs.append(
            subprocess.Popen(
                [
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
                ],
                stderr=(d / "server.err").open("wb"),
            )
        )
    for i, (p, port) in enumerate(zip(procs, ports, strict=True)):
        wait_listening(p, logroot / f"shard{i}" / "server.err", port)
    load_before = load_avg()
    targets = [f"127.0.0.1:{p}" for p in ports]
    runner = BotRunner(targets, symbols, rate_limit=rate_limit)
    pop = population(bots, symbols, seed)
    for b in pop:
        runner.add(b)
    t0 = time.monotonic()
    result = runner.run(seconds)
    elapsed = time.monotonic() - t0
    load_after = load_avg()
    # A server that died during the run (or never bound its port) is the first
    # suspect when the logs do not replay: record it rather than infer it.
    alive_at_end = [p.poll() is None for p in procs]
    for p in procs:
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
    for p in procs:
        p.wait(timeout=10)
    logs = [logroot / f"shard{i}" for i in range(shards)]
    board = compute(logs)
    replayed = None
    mismatch: list[dict] = []
    if replay.is_file():
        replayed = True
        for i, d in enumerate(logs):
            subprocess.run(
                [
                    str(replay),
                    str(d / "input.bin"),
                    "--symbols",
                    str(symbols),
                    "--shard",
                    str(i),
                    "--shards",
                    str(shards),
                    "--out",
                    str(d / "re.bin"),
                ],
                check=True,
                capture_output=True,
            )
            if (d / "re.bin").read_bytes() != (d / "events.bin").read_bytes():
                replayed = False
                mismatch.append(first_difference(d))
    names = {b.account: f"{b.name}-{b.account}" for b in pop}
    total_sent = sum(r["sent"] for r in result["bots"])
    return {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": load_after,
        "shards": shards,
        "symbols": symbols,
        "bots": bots,
        "seconds": seconds,
        "seed": seed,
        "elapsed_s": round(elapsed, 1),
        "messages": board["messages"],
        "msgs_per_s": round(board["messages"] / elapsed),
        "trades": board["trades"],
        "bot_sent": total_sent,
        "bot_rejects": sum(r["rejects"] for r in result["bots"]),
        "md_updates": result["md_updates"],
        "md_dropped": result["md_dropped"],
        "drop_copy_ready": result["drop_copy_ready"],
        "drop_copy_drained": result["drop_copy_drained"],
        # Each bot's own fill count (from its responses and drop copy) against the log.
        # Exact: any difference is a lost or double-counted event, not rounding.
        "fill_mismatches": fill_mismatches(result["bots"], board["rows"]),
        "logs_replayed_identically": replayed,
        "diagnostics": {
            "ports": ports,
            "servers_alive_at_end": alive_at_end,
            "server_exit_codes": [p.returncode for p in procs],
            "server_stderr_tail": [tail(d / "server.err") for d in logs],
            "reject_reasons": [reject_reasons(d / "events.bin") for d in logs],
            "replay_mismatch": mismatch,
        },
        "names": names,
        "leaderboard": board,
        "bots_self_report": result["bots"],
    }


def tail(path: Path, n: int = 400) -> str:
    try:
        return path.read_bytes()[-n:].decode(errors="replace")
    except OSError as e:
        return f"<{e}>"


def reject_reasons(events: Path) -> dict[str, int]:
    """RejectReason name -> count in one shard's event log."""
    names = {v: k for k, v in vars(wire).items() if k.startswith("R_") and isinstance(v, int)}
    out: dict[str, int] = {}
    if not events.is_file():
        return {"<no events.bin>": 1}
    for e in wire.iter_events(events.read_bytes()):
        if e[0] == wire.REJECTED:
            k = names.get(e[1], str(e[1]))
            out[k] = out.get(k, 0) + 1
    return out


def first_difference(d: Path) -> dict:
    """Where the live event log and its replay first part, with both events."""
    live = (d / "events.bin").read_bytes()
    re = (d / "re.bin").read_bytes()
    n = wire.EVT.size
    i = 0
    while i * n < min(len(live), len(re)) and live[i * n : (i + 1) * n] == re[i * n : (i + 1) * n]:
        i += 1

    def ev(b: bytes) -> list[int] | None:
        return list(wire.EVT.unpack(b[i * n : (i + 1) * n])) if len(b) >= (i + 1) * n else None

    return {
        "shard_dir": d.name,
        "live_events": len(live) // n,
        "replay_events": len(re) // n,
        "input_messages": (d / "input.bin").stat().st_size // wire.MSG.size,
        "first_diff_index": i,
        "live": ev(live),
        "replay": ev(re),
    }


def fill_mismatches(self_rows: list[dict], board_rows: list[dict]) -> dict[int, list[int]]:
    """account -> [self-reported fills, log-derived fills] where they differ."""
    log = {r["account"]: r["fills"] for r in board_rows}
    return {
        r["account"]: [r["fills"], log.get(r["account"], 0)]
        for r in self_rows
        if r["fills"] != log.get(r["account"], 0)
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", default="../../build")
    ap.add_argument("--shards", type=int, default=2)
    ap.add_argument("--symbols", type=int, default=4)
    ap.add_argument("--bots", type=int, default=12)
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rate-limit", type=int, default=200, help="orders/s per bot (0 = none)")
    ap.add_argument("--logs", default=None, help="log root (default: temp dir)")
    ap.add_argument("--out", default=None, help="result JSON")
    ap.add_argument("--html", default=None, help="write leaderboard HTML here")
    a = ap.parse_args(argv)
    import tempfile

    logroot = Path(a.logs) if a.logs else Path(tempfile.mkdtemp(prefix="compete-"))
    res = run(
        Path(a.build).resolve(),
        a.shards,
        a.symbols,
        a.bots,
        a.seconds,
        a.seed,
        logroot,
        a.rate_limit,
    )
    names = {int(k): v for k, v in res["names"].items()}
    print(render_markdown(res["leaderboard"], names))
    print(
        json.dumps(
            {k: v for k, v in res.items() if k not in ("leaderboard", "bots_self_report", "names")},
            indent=1,
        )
    )
    # Cross-check: the bots' own PnL accounting must agree with the log-derived board.
    self_pnl = {r["account"]: r["pnl"] for r in res["bots_self_report"]}
    board_pnl = {r["account"]: r["pnl"] for r in res["leaderboard"]["rows"]}
    mism = {
        a_: (self_pnl[a_], board_pnl.get(a_))
        for a_ in self_pnl
        if a_ in board_pnl and abs(self_pnl[a_] - board_pnl[a_]) > 0.5 * max(1, abs(board_pnl[a_]))
    }
    res["self_report_mismatches"] = mism
    if mism:
        print(f"WARNING: {len(mism)} bots disagree with the log-derived PnL: {mism}")
    if a.out:
        Path(a.out).write_text(json.dumps(res, indent=1))
    if a.html:
        meta = {
            "when": res["utc"],
            "bots": a.bots,
            "shards": a.shards,
            "seconds": a.seconds,
            "messages": res["messages"],
            "trades": res["trades"],
            "load avg before/after": f"{res['load_avg_1m_before']}/{res['load_avg_1m_after']}",
        }
        Path(a.html).write_text(
            render_html(res["leaderboard"], "exchange-engine leaderboard", names, meta)
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
