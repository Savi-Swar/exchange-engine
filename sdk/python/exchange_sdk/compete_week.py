"""Simulated competition week: independent bot processes on the real front ends.

    uv run compete-week --build ../../build --bots 200 --days 7 --day-seconds 300 \\
        --out ../../bench/results/compete-week-$(date -u +%Y%m%dT%H%M%SZ).json

Starts the shards, the FIX gateway and the websocket market-data gateway, then for
each simulated trading day starts one OS process per participant
(`exchange_sdk.botproc`): market makers, noise, momentum, mean reversion and
cross-symbol arbitrage over gRPC (a third of them reading market data from the
websocket gateway), noise traders over FIX, and adversarial clients (a flooder
that ignores the rate limit, clients that vanish mid-day leaving quotes, malformed
FIX sessions, websocket subscribers that never read). A day is a session of
`--day-seconds`; a week is `--days` of them, compressed in time.

Afterwards the leaderboard (per day and for the week) comes from the shard logs,
not from what bots report, and the run counts as incident-free only if:
every trading bot's own count of accepted orders and fills equals the log's for
its account (a bot that vanished may have fills after it left, so only <= for
its fills); every shard log replays to identical events; the gateways had no RPC
errors; no participant process crashed or hung; the FIX gateway answered every
malformed-FIX case within its wait (closing the session counts as an answer);
and a clean FIX session still works after the malformed ones.

How many processes fit is measured, not assumed: one probe process's peak RSS,
the free memory, and `--mem-floor` (the bench protocol keeps 30% free) give the
number that runs; the JSON records the request, the fit and the reason.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import platform
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import grpc

from exchange_sdk.botproc import HOSTABLE, seconds_arg, unanswered_cases
from exchange_sdk.client import ExchangeClient
from exchange_sdk.compete import free_ports, load_avg, wait_port
from exchange_sdk.compete_merge import exit_status
from exchange_sdk.leaderboard import compute, render_html
from exchange_sdk.machine import machine_state
from exchange_sdk.wire import EVT, MSG

# Share of the field per kind (normalised); adversarial kinds are a small minority.
MIX = {
    "mm": 0.20,
    "noise": 0.20,
    "momo": 0.10,
    "meanrev": 0.12,
    "arb": 0.10,
    "fix": 0.14,
    "flood": 0.02,
    "vanish": 0.04,
    "badfix": 0.04,
    "slowws": 0.04,
}
TRADING = ("mm", "noise", "momo", "meanrev", "arb", "fix", "flood", "vanish")
# FIX kinds the compiled host runs (sdk_bot_host --fix); botproc runs each in its own process.
CPP_FIX_HOSTABLE = ("fix", "badfix")
ACCOUNT_BASE = 1000


RUNNER_ENV = ("RUNNER_NAME", "RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion", "GITHUB_RUN_ID")


def runner() -> dict | None:
    """Which GitHub Actions runner ran this (None outside Actions)."""
    if not os.environ.get("GITHUB_ACTIONS"):
        return None
    return {k: os.environ.get(k) for k in RUNNER_ENV}


def commit() -> str | None:
    # EXCHANGE_COMMIT: the workflow passes the PR head (GITHUB_SHA is the merge commit there)
    sha = os.environ.get("EXCHANGE_COMMIT") or os.environ.get("GITHUB_SHA")
    if sha:
        return sha[:7]
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=5
        )
        return out.stdout.strip() or None
    return None


def parse_think(spec: str) -> dict[str, int]:
    """`--think-ms mm=100,fix=150`: a decision interval per bot kind, in ms."""
    out: dict[str, int] = {}
    for part in filter(None, (x.strip() for x in spec.split(","))):
        kind, _, ms = part.partition("=")
        if kind not in TRADING or not ms.isdigit() or int(ms) <= 0:
            raise ValueError(f"--think-ms: {part!r} is not <trading kind>=<ms > 0>")
        out[kind] = int(ms)
    return out


def think_ms(kind: str, think: dict[str, int], tick_ms: int) -> int:
    """A kind's think time: its --think-ms entry, else --tick-ms. A flooder without an
    entry keeps its own tick (0 = the bot's default), as before --think-ms existed."""
    if kind in think:
        return think[kind]
    return 0 if kind == "flood" else tick_ms


def population(n: int, seed: int, mix: dict[str, float] = MIX) -> list[dict]:
    """n participants: kind counts proportional to `mix` (largest remainder), at least
    one of each kind when n allows, shuffled deterministically by `seed`."""
    total = sum(mix.values())
    raw = {k: n * v / total for k, v in mix.items()}
    counts = {k: int(r) for k, r in raw.items()}
    if n >= len(mix):
        for k in counts:
            counts[k] = max(1, counts[k])
    floor = 1 if n >= len(mix) else 0
    while sum(counts.values()) > n:
        k = max(
            (k for k in counts if counts[k] > floor), key=lambda k: (counts[k] - raw[k], counts[k])
        )
        counts[k] -= 1
    for k in sorted(raw, key=lambda k: raw[k] - int(raw[k]), reverse=True):
        if sum(counts.values()) >= n:
            break
        counts[k] += 1
    kinds = [k for k, c in counts.items() for _ in range(c)]
    random.Random(seed).shuffle(kinds)
    out = []
    grpc_seen = 0
    for i, k in enumerate(kinds):
        md = "grpc"
        if k in ("mm", "noise", "momo", "meanrev", "arb", "vanish"):
            md = "ws" if grpc_seen % 3 == 2 else "grpc"
            grpc_seen += 1
        elif k in ("fix", "slowws"):
            md = "ws"
        out.append({"kind": k, "account": ACCOUNT_BASE + i, "md": md, "seed": seed * 1000 + i})
    return out


def _meminfo() -> dict[str, int]:
    """Linux /proc/meminfo in kB (empty elsewhere)."""
    out: dict[str, int] = {}
    with contextlib.suppress(OSError), open("/proc/meminfo") as f:
        for line in f:
            k, _, v = line.partition(":")
            out[k] = int(v.split()[0])
    return out


def mem_free_pct() -> int | None:
    """Memory free as the bench protocol measures it: macOS memory_pressure's
    free percentage, Linux MemAvailable over MemTotal."""
    mi = _meminfo()
    if mi.get("MemTotal"):
        return int(100 * mi.get("MemAvailable", 0) / mi["MemTotal"])
    try:
        out = subprocess.run(["memory_pressure", "-Q"], capture_output=True, text=True).stdout
    except OSError:
        return None
    m = re.search(r"free percentage:\s*(\d+)%", out)
    return int(m.group(1)) if m else None


def total_mem_mb() -> float:
    mi = _meminfo()
    if mi.get("MemTotal"):
        return mi["MemTotal"] / 1024
    try:
        out = subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True)
        return int(out.stdout) / 2**20
    except (OSError, ValueError):
        return 0.0


def rss_mb(pids: list[int]) -> float:
    if not pids:
        return 0.0
    out = subprocess.run(
        ["ps", "-o", "rss=", "-p", ",".join(map(str, pids))], capture_output=True, text=True
    ).stdout
    return round(sum(int(x) for x in out.split()) / 1024, 1)


def parse_cputime(t: str) -> float:
    """ps's cumulative CPU time, `[[dd-]hh:]mm:ss[.ff]`, in seconds."""
    t = t.strip()
    days = 0
    if "-" in t:
        d, t = t.split("-", 1)
        days = int(d)
    secs = 0.0
    for part in t.split(":"):
        secs = secs * 60 + float(part)
    return round(days * 86400 + secs, 2)


def proc_cpu_s(pid: int) -> float | None:
    """User + system CPU seconds a live process has used so far, or None if it is gone."""
    try:  # Linux: /proc/<pid>/stat fields 14 and 15 (after the parenthesised name)
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return round((int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"), 2)
    except (OSError, IndexError, ValueError):
        pass
    out = subprocess.run(
        ["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()
    return parse_cputime(out) if out else None


def cpu_summary(
    venue_before: dict[str, float | None],
    venue_after: dict[str, float | None],
    hosts: dict[str, float],
    singles: list[tuple[str, float]],
    wall: float,
) -> dict:
    """Where a day's CPU went, per process: each venue process (its CPU over the day),
    each bot host (its whole life) and the single-bot processes by kind. `cores` is
    CPU seconds over the day's wall time; `hot_spot` is the busiest single process."""
    w = max(wall, 1e-9)

    def entry(cpu: float) -> dict:
        return {"cpu_s": round(cpu, 2), "cores": round(cpu / w, 3)}

    venue = {}
    for name, after in venue_after.items():
        before = venue_before.get(name)
        if after is not None and before is not None:
            venue[name] = entry(after - before)
    by_kind: dict[str, dict] = {}
    for kind, cpu in singles:
        k = by_kind.setdefault(kind, {"procs": 0, "cpu_s": 0.0, "max_cpu_s": 0.0})
        k["procs"] += 1
        k["cpu_s"] += cpu
        k["max_cpu_s"] = max(k["max_cpu_s"], cpu)
    for k in by_kind.values():
        k["cores"] = round(k["cpu_s"] / w, 3)
        k["cpu_s"] = round(k["cpu_s"], 2)
        k["max_cpu_s"] = round(k["max_cpu_s"], 2)
    procs = {n: v["cpu_s"] for n, v in venue.items()} | dict(hosts)
    procs |= {f"{kind} (busiest single)": k["max_cpu_s"] for kind, k in by_kind.items()}
    hot = max(procs, key=lambda n: procs[n]) if procs else None
    groups: dict[str, float] = {}
    for name, cpu in hosts.items():  # host-<md>-<k>: totals per host group kind
        g = name.split("-")[1] if name.count("-") >= 2 else name
        groups[g] = groups.get(g, 0.0) + cpu
    return {
        "wall_s": round(wall, 1),
        "venue": venue,
        "venue_cores": round(sum(v["cpu_s"] for v in venue.values()) / w, 3),
        "hosts": {n: entry(c) for n, c in sorted(hosts.items())},
        "host_groups_cores": {g: round(c / w, 3) for g, c in sorted(groups.items())},
        "singles_by_kind": dict(sorted(by_kind.items())),
        "hot_spot": hot,
        "hot_spot_cores": round(procs[hot] / w, 3) if hot else None,
        "machine_cores": os.cpu_count(),
    }


# A day is over the limit when the machine's median busy cores pass this share of its
# CPU count: the runner was saturated, and its latencies measure the runner, not the
# venue. Recorded as data (days[].cpu_busy.over_limit), not as an incident. A day under
# it is not shown to be free of queueing: in fan-out run 48158018505 order RTT p99 grew
# fourfold with 2.0 of 4 cores busy, so threads wait well below this share, and the
# 1-min load (days[].load_1m, data only) stays the record of that. It replaced a gate
# on the 1-min load median (2 x the CPU count) on 2026-12-08, because the load does not
# measure CPU: the fan-out run read 19 to 27 with 2.0 of 4 cores busy machine-wide, and
# compete day 48157683130 read a median of 10.36 while the processes it launched summed
# to 1.24 cores (bench/predictions/2026-12-08-compete-fanout-load.md).
CPU_BUSY_LIMIT_SHARE = 0.9


def proc_stat_jiffies(text: str) -> tuple[int, int] | None:
    """(busy, total) jiffies from /proc/stat's aggregate `cpu` line, or None without one.
    Idle and iowait are free (a CPU waiting on I/O can run something else); steal is
    busy (a stolen CPU is not ours to use). Guest time is already inside user and nice,
    so only the first 8 fields count."""
    for line in text.splitlines():
        if line.startswith("cpu "):
            v = [int(x) for x in line.split()[1:9]]
            total = sum(v)
            return total - v[3] - (v[4] if len(v) > 4 else 0), total
    return None


def proc_stat_text() -> str | None:
    try:
        return Path("/proc/stat").read_text()
    except OSError:  # not Linux
        return None


def busy_cores(
    prev: tuple[int, int] | None, cur: tuple[int, int] | None, cores: int
) -> float | None:
    """Busy cores between two /proc/stat reads, or None with no interval to measure."""
    if prev is None or cur is None or cur[1] <= prev[1]:
        return None
    return round((cur[0] - prev[0]) / (cur[1] - prev[1]) * cores, 2)


class CpuSampler:
    """Busy cores over each interval between two /proc/stat reads (one read per
    monitor pass). A read that fails ends the interval; the next one starts anew."""

    def __init__(self, cores: int, read=proc_stat_text) -> None:
        self.cores = cores
        self.read = read
        self.prev: tuple[int, int] | None = None
        self.samples: list[float] = []

    def observe(self, text: str | None) -> float | None:
        cur = proc_stat_jiffies(text) if text else None
        b = busy_cores(self.prev, cur, self.cores)
        if b is not None:
            self.samples.append(b)
        self.prev = cur
        return b

    def poll(self) -> float | None:
        return self.observe(self.read())


def _quantiles(samples: list[float]) -> tuple[list[float], dict]:
    xs = sorted(samples)
    pick = (lambda q: xs[min(len(xs) - 1, int(q * len(xs)))]) if xs else (lambda q: None)
    return xs, {
        "samples": len(xs),
        "median": pick(0.5),
        "p90": pick(0.9),
        "max": xs[-1] if xs else None,
    }


def cpu_busy_summary(
    samples: list[float], cores: int, limit_share: float = CPU_BUSY_LIMIT_SHARE
) -> dict:
    """Busy cores sampled through a day (one /proc/stat interval per monitor pass):
    median, p90 and max beside the CPU count, and whether the median passed
    `limit_share` x cores. The median, because the first minute carries every
    participant's start-up."""
    xs, q = _quantiles(samples)
    limit = round(limit_share * cores, 2)
    return {
        "cores": cores,
        "source": "/proc/stat" if xs else None,
        **q,
        "limit_share": limit_share,
        "limit": limit,
        "over_limit": bool(xs) and q["median"] > limit,
        "share_over_limit": round(sum(x > limit for x in xs) / len(xs), 3) if xs else None,
    }


def cpu_over_limit_days(days: list[dict]) -> list[int]:
    """The days whose busy-CPU median passed the limit (days[].cpu_busy.over_limit)."""
    return [d["day"] for d in days if d["cpu_busy"]["over_limit"]]


def load_summary(samples: list[float], cores: int) -> dict:
    """The 1-min load sampled through a day: median, p90 and max beside the CPU count.
    Data only: the day's limit is on busy CPU (cpu_busy_summary)."""
    return {"cores": cores, **_quantiles(samples)[1]}


def reconcile(
    self_rows: dict[int, dict], log_rows: dict[int, dict], vanished: set[int]
) -> list[dict]:
    """Accounts whose own counts differ from the log's. Exact equality: any difference is
    a lost, duplicated or misattributed acknowledgement or fill, not rounding."""
    bad = []
    for acct, mine in sorted(self_rows.items()):
        log = log_rows.get(acct, {"accepted": 0, "fills": 0})
        fills_ok = (
            mine["fills"] <= log["fills"] if acct in vanished else mine["fills"] == log["fills"]
        )
        if mine["accepted"] != log["accepted"] or not fills_ok:
            bad.append(
                {
                    "account": acct,
                    "self_accepted": mine["accepted"],
                    "log_accepted": log["accepted"],
                    "self_fills": mine["fills"],
                    "log_fills": log["fills"],
                    "vanished": acct in vanished,
                }
            )
    return bad


def prefix_board(logs: list[Path], marks: list[tuple[int, int]], tmp: Path) -> dict:
    """Leaderboard over the first (messages, events) of each shard log."""
    dirs = []
    for i, (d, (nm, ne)) in enumerate(zip(logs, marks, strict=True)):
        p = tmp / f"s{i}"
        p.mkdir(parents=True, exist_ok=True)
        (p / "input.bin").write_bytes((d / "input.bin").read_bytes()[: nm * MSG.size])
        (p / "events.bin").write_bytes((d / "events.bin").read_bytes()[: ne * EVT.size])
        dirs.append(p)
    return compute(dirs)


def badfix_delay_args(delay_s: float) -> list[str]:
    """`--badfix-delay-s` for a bot or host command, only when set: compete-ab runs the
    base build's sdk_bot_host, which may not know the flag."""
    return ["--badfix-delay-s", str(delay_s)] if delay_s else []


def host_spec(grp: list[dict], day: int, think: dict[str, int], tick_ms: int) -> list[dict]:
    """A host's --group: each member with its day's seed and its own think time."""
    return [
        {
            "kind": p["kind"],
            "account": p["account"],
            "seed": p["seed"] * 10 + day,
            "tick_ms": think_ms(p["kind"], think, tick_ms),
        }
        for p in grp
    ]


def day_config(a, think: dict[str, int], per_day: int) -> dict:
    """The day JSON's config: what ran, with the think times and their reason."""
    return {
        "shards": a.shards,
        "symbols": a.symbols,
        "days": a.days,
        "day_seconds": a.day_seconds,
        "seed": a.seed,
        "day_index": a.day_index,
        "rate_limit": a.rate_limit,
        "tick_ms": a.tick_ms,
        "think_ms": think,
        "think_ms_reason": a.think_reason or None,
        "flood_burst": a.flood_burst or None,
        "badfix_delay_s": a.badfix_delay_s,
        "fix_gateway_limits": {
            "max_msg_rate": a.fix_max_msg_rate,
            "msg_burst": a.fix_msg_burst,
        },
        "day_messages": per_day,
        "max_open_orders": a.max_open_orders,
        "mix": MIX,
    }


def bot_cmd(
    a,
    think: dict[str, int],
    venue: tuple[str, str, int],
    p: dict,
    day: int,
    seconds: float,
    out: Path,
    est_day: float = 0,
) -> list[str]:
    """One bot process's argv. `venue` is (gRPC targets, ws URL, FIX gateway port)."""
    targets, ws_url, fp = venue
    return [
        sys.executable,
        "-m",
        "exchange_sdk.botproc",
        "--kind",
        p["kind"],
        "--account",
        str(p["account"]),
        "--targets",
        targets,
        "--symbols",
        str(a.symbols),
        "--seconds",
        str(seconds),
        "--seed",
        str(p["seed"] * 10 + day),
        "--day",
        str(day),
        "--md",
        p["md"],
        "--ws",
        ws_url,
        "--fix",
        f"127.0.0.1:{fp}",
        "--rate-limit",
        str(a.rate_limit),
        "--tick-ms",
        str(think_ms(p["kind"], think, a.tick_ms)),
        "--flood-burst",
        str(a.flood_burst),
        *badfix_delay_args(a.badfix_delay_s),
        "--vanish-after",
        str(round(est_day, 1)),
        "--out",
        str(out),
    ]


def host_cmd(
    a,
    think: dict[str, int],
    venue: tuple[str, str, int],
    md: str,
    spec: list[dict],
    day: int,
    seconds: float,
    out: Path,
    est_day: float = 0,
) -> list[str]:
    """One process for a group of hostable bots: botproc's host or the compiled one."""
    targets, ws_url, fp = venue
    if a.host_impl == "python":
        return bot_cmd(
            a,
            think,
            venue,
            {"kind": "host", "account": 0, "seed": 0, "md": md},
            day,
            seconds,
            out,
            est_day,
        ) + ["--group", json.dumps(spec)]
    return [
        str(Path(a.build) / "sdk" / "cpp" / "sdk_bot_host"),
        "--targets",
        targets,
        "--symbols",
        str(a.symbols),
        "--seconds",
        str(seconds),
        "--day",
        str(day),
        "--md",
        md,
        "--ws",
        ws_url,
        "--rate-limit",
        str(a.rate_limit),
        "--tick-ms",
        str(a.tick_ms),
        *badfix_delay_args(a.badfix_delay_s),
        "--fix",
        f"127.0.0.1:{fp}",
        "--group",
        json.dumps(spec),
        "--out",
        str(out),
    ]


def run(a) -> dict:
    think = parse_think(getattr(a, "think_ms", "") or "")
    a.flood_burst = getattr(a, "flood_burst", 0)
    a.badfix_delay_s = getattr(a, "badfix_delay_s", 0.0)
    a.think_reason = getattr(a, "think_reason", "")
    build = Path(a.build)
    server = build / "src" / "server" / "exchange_server"
    fixgw = build / "src" / "server" / "fix_gateway"
    wsgw = build / "src" / "server" / "md_ws_gateway"
    replay = build / "src" / "replay" / "replay"
    for b in (server, fixgw, wsgw, replay):
        if not b.is_file():
            raise SystemExit(f"missing {b}; build with -DEXCHANGE_BUILD_GRPC=ON")
    logroot = Path(a.logroot) if a.logroot else Path(tempfile.mkdtemp(prefix="compete-week-"))
    logroot.mkdir(parents=True, exist_ok=True)
    risk = ["--max-open-orders", str(a.max_open_orders)] if a.max_open_orders else []
    machine_before = machine_state()
    load_before = load_avg()

    # Shards, then the FIX and websocket gateways: all chosen at once so no two collide.
    *ports, fp, wp = free_ports(a.shards + 2)
    shards = []
    for i in range(a.shards):
        d = logroot / f"shard{i}"
        d.mkdir(exist_ok=True)
        shards.append(
            subprocess.Popen(
                [
                    str(server),
                    "--port",
                    str(ports[i]),
                    "--shard",
                    str(i),
                    "--shards",
                    str(a.shards),
                    "--symbols",
                    str(a.symbols),
                    "--log-dir",
                    str(d),
                    *risk,
                ],
                stderr=(logroot / f"shard{i}.err").open("w"),
            )
        )
    for p in ports:
        wait_port(p)
    targets = ",".join(f"127.0.0.1:{p}" for p in ports)
    fix_out = (logroot / "fix_gateway.out").open("w")
    gws = [
        subprocess.Popen(
            [str(fixgw), "--port", str(fp), "--targets", targets, "--symbols", str(a.symbols)]
            + ["--max-msg-rate", str(a.fix_max_msg_rate), "--msg-burst", str(a.fix_msg_burst)],
            stdout=fix_out,
            stderr=(logroot / "fix_gateway.err").open("w"),
        ),
        subprocess.Popen(
            [str(wsgw), "--port", str(wp), "--targets", targets, "--symbols", str(a.symbols)],
            stdout=(logroot / "ws_gateway.out").open("w"),
            stderr=(logroot / "ws_gateway.err").open("w"),
        ),
    ]
    wait_port(fp)
    wait_port(wp)
    ws_url = f"ws://127.0.0.1:{wp}/"
    venue = [(f"shard{i}", s) for i, s in enumerate(shards)] + [
        ("fix_gateway", gws[0]),
        ("ws_gateway", gws[1]),
    ]

    def stack_dumps(tag: str) -> None:
        """Every venue thread's stack via gdb (CI: sudo, ptrace is restricted)."""
        if not a.stack_dumps:
            return
        for name, pr in venue:
            if pr.poll() is not None:
                continue
            with (
                (logroot / f"stack-{name}-{tag}.out").open("w") as f,
                contextlib.suppress(OSError, subprocess.TimeoutExpired),
            ):
                subprocess.run(
                    [
                        "sudo",
                        "-n",
                        "gdb",
                        "-batch",
                        "-p",
                        str(pr.pid),
                        "-ex",
                        "thread apply all bt",
                    ],
                    stdout=f,
                    stderr=subprocess.STDOUT,
                    timeout=60,
                    check=False,
                )

    venue_addr = (targets, ws_url, fp)

    def bot_cmd_(p: dict, day: int, seconds: float, out: Path, est_day: float = 0) -> list[str]:
        return bot_cmd(a, think, venue_addr, p, day, seconds, out, est_day)

    def host_cmd_(
        md: str, spec: list[dict], day: int, seconds: float, out: Path, est_day: float = 0
    ) -> list[str]:
        return host_cmd(a, think, venue_addr, md, spec, day, seconds, out, est_day)

    # Kinds a host runs: botproc's host takes the gRPC strategy kinds; the compiled host
    # also runs the FIX trader and the malformed-FIX client (fix_bot.h, bot_host.cpp).
    hostable = HOSTABLE + CPP_FIX_HOSTABLE if a.host_impl == "cpp" else HOSTABLE

    # How many fit: one probe market maker's peak RSS against the memory floor.
    probe_out = logroot / "probe.json"
    subprocess.run(
        bot_cmd_(
            {"kind": "mm", "account": ACCOUNT_BASE - 1, "md": "grpc", "seed": 0}, 0, 3, probe_out
        ),
        timeout=60,
        check=False,
    )
    probe = json.loads(probe_out.read_text()) if probe_out.exists() else {}
    probe_rss = probe.get("peak_rss_mb", 60.0)
    # CPU is recorded, not enforced yet: a bot's share of a core at this tick, and how
    # many such bots the runner's cores could carry at 75% busy.
    probe_cpu = (probe.get("cpu_s") or 0) / max(probe.get("wall_s") or 3, 0.1)
    # Per-bot cost. Python hosts: every bot costs one probe bot (the rule the ladder
    # ran under). Compiled hosts: the hostable share of the population costs a cpp
    # host's peak RSS and CPU over its group (measured with a full group of market
    # makers), the rest (FIX, flood, vanish, badfix, slowws) one Python probe bot each.
    bot_rss, bot_cpu, cpp_probe = probe_rss, probe_cpu, None
    if a.host_impl == "cpp":
        g = max(1, a.group_size)
        cdir = logroot / "probe-cpp"
        cdir.mkdir(exist_ok=True)
        spec = [{"kind": "mm", "account": ACCOUNT_BASE - 2 - i, "seed": i} for i in range(g)]
        subprocess.run(
            host_cmd_("grpc", spec, 0, 3, cdir), timeout=60, check=False, stdout=subprocess.DEVNULL
        )
        f = cdir / f"{ACCOUNT_BASE - 2}.json"
        c = json.loads(f.read_text()) if f.exists() else {}
        c_rss = c.get("peak_rss_mb") or probe_rss * g
        c_cpu = (c.get("host_cpu_s") or 0) / max(c.get("wall_s") or 3, 0.1)
        hosted_frac = sum(MIX[k] for k in hostable) / sum(MIX.values()) if g > 1 else 0.0
        bot_rss = hosted_frac * c_rss / g + (1 - hosted_frac) * probe_rss
        bot_cpu = hosted_frac * c_cpu / g + (1 - hosted_frac) * probe_cpu
        cpp_probe = {
            "group": g,
            "peak_rss_mb": c_rss,
            "cpu_fraction": round(c_cpu, 3),
            "error": c.get("error"),
            "hosted_share": round(hosted_frac, 3),
        }
    cores = os.cpu_count() or 1
    free = mem_free_pct()
    total = total_mem_mb()
    headroom_mb = (free - a.mem_floor) / 100 * total if free is not None else 0
    fit = max(1, int(headroom_mb / (bot_rss * 1.25)))  # 25% margin: bots grow as books fill
    n = min(a.bots, fit)
    pop = population(n, a.seed)
    sizing = {
        "requested": a.bots,
        "fit": fit,
        "running": n,
        "probe_peak_rss_mb": probe_rss,
        "probe_cpu_fraction": round(probe_cpu, 3),
        "cores": cores,
        "cpu_fit_at_75pct": int(cores * 0.75 / bot_cpu) if bot_cpu > 0 else None,
        "host_impl": a.host_impl,
        "cpp_host_probe": cpp_probe,
        "per_bot_rss_mb": round(bot_rss, 1),
        "mem_free_pct_before": free,
        "mem_floor_pct": a.mem_floor,
        "total_mem_mb": round(total),
        "rule": "running = min(requested, (free% - floor%) x total / (1.25 x per-bot RSS))",
        "group_size": a.group_size,
        "tick_ms": a.tick_ms,
        "think_ms": think,
    }

    days = []
    self_rows: dict[int, dict] = {}
    incidents: list[str] = []
    # Incidents that mean the harness or the venue did not finish properly (a process
    # that crashed, hung or did not stop); --incidents-ok never covers these.
    harness: list[str] = []
    # Lines the counting before 2026-12-07 also made incidents (see badfix_health_incidents).
    counted_twice: list[str] = []
    adversarial: dict = {"badfix": [], "slowws": [], "flood": []}
    vanished: set[int] = set()
    marks = []
    t_week = time.monotonic()
    feed = ExchangeClient(targets.split(","), account=0xFEFE)
    per_day = a.day_messages or max(1, a.target // a.days)
    est_day = a.day_seconds / 3  # day 0 guess for when vanishers leave; then the last day's length
    for day in range(a.day_index, a.day_index + a.days):
        ddir = logroot / f"day{day}"
        ddir.mkdir(exist_ok=True)
        procs = []
        t0 = time.monotonic()
        # Hostable kinds share processes, `group_size` bots each, grouped by feed source
        # (FIX kinds in groups of their own, on the websocket feed); every other kind
        # gets its own process. Each member still writes its own result.
        hosted = [p for p in pop if a.group_size > 1 and p["kind"] in hostable]
        singles = [p for p in pop if p not in hosted]
        launches = 0
        host_of: dict[int, str] = {}  # account -> host label, for per-process CPU
        venue_cpu0 = {name: proc_cpu_s(pr.pid) for name, pr in venue}
        for md in ("grpc", "ws", "fix"):
            if md == "fix":
                members = [p for p in hosted if p["kind"] in CPP_FIX_HOSTABLE]
            else:
                members = [p for p in hosted if p["md"] == md and p["kind"] not in CPP_FIX_HOSTABLE]
            for k in range(0, len(members), a.group_size):
                grp = members[k : k + a.group_size]
                spec = host_spec(grp, day, think, a.tick_ms)
                pr = subprocess.Popen(
                    host_cmd_(
                        "ws" if md == "fix" else md, spec, day, a.day_seconds + 30, ddir, est_day
                    ),
                    stdout=subprocess.DEVNULL,
                    stderr=(ddir / f"host-{md}-{k // a.group_size}.err").open("w"),
                )
                for p in grp:
                    host_of[p["account"]] = f"host-{md}-{k // a.group_size}"
                procs += [(p, ddir / f"{p['account']}.json", pr) for p in grp]
                launches += 1
        for p in singles:
            out = ddir / f"{p['account']}.json"
            procs.append(
                (
                    p,
                    out,
                    subprocess.Popen(
                        bot_cmd_(p, day, a.day_seconds + 30, out, est_day),
                        stdout=subprocess.DEVNULL,
                        stderr=(ddir / f"{p['account']}.err").open("w"),
                    ),
                )
            )
            launches += 1
            if launches % 20 == 19:
                time.sleep(0.2)  # stagger interpreter start-up
        mem_min, rss_max = 100, 0.0
        mon = {"info_misses": 0, "info_max_ms": 0.0, "load_1m_max": 0.0, "longest_silence_s": 0.0}
        load_samples: list[float] = []  # 1-min load, once per monitor pass (about 1 s)
        busy_sampler = CpuSampler(cores)  # busy cores over each monitor pass (Linux)
        last_ok = [time.monotonic()]

        def venue_messages(mon: dict = mon, last_ok: list = last_ok) -> int | None:
            """Messages across shards, or None if a shard missed the deadline (counted)."""
            t = time.monotonic()
            try:
                total = sum(feed.info(shard=s, timeout=10)["messages"] for s in range(a.shards))
            except grpc.RpcError:
                mon["info_misses"] += 1
                mon["longest_silence_s"] = max(
                    mon["longest_silence_s"], time.monotonic() - last_ok[0]
                )
                return None
            now = time.monotonic()
            mon["info_max_ms"] = max(mon["info_max_ms"], round((now - t) * 1000, 1))
            mon["longest_silence_s"] = max(mon["longest_silence_s"], round(now - last_ok[0], 1))
            last_ok[0] = now
            return total

        dumped = {"t60": False, "silent": False}
        start_msgs = None
        while start_msgs is None and time.monotonic() - t0 < 120:
            start_msgs = venue_messages()
        if start_msgs is None:
            raise SystemExit(
                f"day {day}: venue did not answer Info for 120 s after the bots started"
            )
        ended_by = "bots finished"
        term_at = None
        deadline = t0 + a.day_seconds + 60
        while any(pr.poll() is None for _, _, pr in procs) and time.monotonic() < deadline:
            f = mem_free_pct()
            if f is not None:
                mem_min = min(mem_min, f)
            rss_max = max(
                rss_max, rss_mb(list({pr.pid for _, _, pr in procs if pr.poll() is None}))
            )
            load_samples.append(round(os.getloadavg()[0], 2))
            busy_sampler.poll()  # the first pass only primes: each sample is one pass
            mon["load_1m_max"] = max(mon["load_1m_max"], load_samples[-1])
            if not dumped["t60"] and time.monotonic() - t0 >= 60:
                dumped["t60"] = True
                stack_dumps(f"day{day}-t60")
            cur = venue_messages()
            if cur is None and not dumped["silent"] and time.monotonic() - last_ok[0] > 20:
                dumped["silent"] = True
                stack_dumps(f"day{day}-silent")
            done = (cur - start_msgs) if cur is not None else 0
            if time.monotonic() - last_ok[0] > 60 and not any(
                "venue silent" in x for x in incidents if x.startswith(f"day {day}:")
            ):
                incidents.append(f"day {day}: venue silent > 60 s (Info missed its 10 s deadline)")
            if term_at is None and (done >= per_day or time.monotonic() - t0 >= a.day_seconds):
                ended_by = "message target" if done >= per_day else "time cap"
                term_at = time.monotonic()
                for _, _, pr in procs:  # the close: every participant stops and reports
                    if pr.poll() is None:
                        pr.send_signal(signal.SIGTERM)
                deadline = min(deadline, term_at + 60)
            time.sleep(1)
        hung = kill_hung(day, procs)
        incidents += hung
        harness += hung
        wall = time.monotonic() - t0
        venue_cpu1 = {name: proc_cpu_s(pr.pid) for name, pr in venue}
        est_day = wall
        info = [feed.info(shard=s, timeout=30) for s in range(a.shards)]
        marks.append([(x["messages"], x["events"]) for x in info])
        crashed = 0
        host_cpu: dict[str, float] = {}
        single_cpu: list[tuple[str, float]] = []
        for p, out, pr in procs:
            if not out.exists():
                crashed += 1
                who = f"day {day}: {p['kind']} {p['account']}"
                line = f"{who} exited {pr.returncode} without a result"
                incidents.append(line)
                harness.append(line)
                continue
            r = json.loads(out.read_text())
            if p["account"] in host_of:  # every member reports its host's CPU; keep the latest
                lbl = host_of[p["account"]]
                host_cpu[lbl] = max(host_cpu.get(lbl, 0.0), r.get("host_cpu_s") or 0.0)
            elif r.get("cpu_s") is not None:
                single_cpu.append((p["kind"], r["cpu_s"]))
            if r.get("error"):
                incidents.append(f"day {day}: {p['kind']} {p['account']} raised {r['error']}")
            if p["kind"] == "badfix":
                entry, inc, twice = badfix_day(day, r)
                adversarial["badfix"].append(entry)
                incidents += inc
                counted_twice += twice
            elif p["kind"] == "slowws":
                adversarial["slowws"].append(
                    {"day": day, "conns": r.get("slow_conns"), "closed": r.get("closed_by_gateway")}
                )
            row = r.get("row")
            if p["kind"] in TRADING and row:
                s = self_rows.setdefault(
                    p["account"],
                    {"kind": p["kind"], "accepted": 0, "fills": 0, "sent": 0, "rejects": 0},
                )
                for k in ("accepted", "fills", "sent", "rejects"):
                    s[k] += row.get(k, 0)
                if "throttled" in row:  # FIX bots: gateway throttle rejects, logged per bot
                    s["throttled"] = s.get("throttled", 0) + row["throttled"]
                    if row["throttled"]:
                        incidents.append(
                            f"day {day}: {p['kind']} {p['account']} throttled {row['throttled']} "
                            "times (bots are sized to stay under the gateway limit)"
                        )
                if p["kind"] == "vanish":
                    vanished.add(p["account"])
                if p["kind"] == "flood":
                    adversarial["flood"].append(
                        {"day": day, "sent": row.get("sent"), "rejects": row.get("rejects")}
                    )
        prev = [sum(m) for m in zip(*marks[-2], strict=True)] if len(marks) > 1 else [0, 0]
        msgs = sum(x["messages"] for x in info)
        days.append(
            {
                "day": day,
                "wall_s": round(wall, 1),
                "messages": msgs - prev[0],
                "msgs_per_s": round((msgs - prev[0]) / wall),
                "mem_free_min_pct": mem_min,
                "bots_rss_max_mb": rss_max,
                "crashed": crashed,
                "ended_by": ended_by,
                "monitor": mon,
                "processes": launches,
                "cpu": cpu_summary(venue_cpu0, venue_cpu1, host_cpu, single_cpu, wall),
                "load_1m": load_summary(load_samples, cores),
                "cpu_busy": cpu_busy_summary(busy_sampler.samples, cores),
            }
        )
        print(
            f"day {day}: {days[-1]['messages']:,} messages in {wall:.0f} s, "
            f"mem free min {mem_min}%",
            flush=True,
        )
    week_s = time.monotonic() - t_week
    load_after = load_avg()
    machine_after = machine_state()

    # Gateways first: they are the shards' clients.
    stopped = stop_processes([("FIX gateway", gws[0]), ("websocket gateway", gws[1])], 10)
    fix_out.close()
    stopped += stop_processes([(f"shard {i}", s) for i, s in enumerate(shards)], 30)
    incidents += stopped
    harness += stopped
    gw_stats = {}
    lines = (logroot / "fix_gateway.out").read_text().strip().splitlines()
    if lines:
        with contextlib.suppress(json.JSONDecodeError):
            gw_stats = json.loads(lines[-1])
    if gw_stats.get("rpc_errors"):
        incidents.append(f"FIX gateway rpc_errors {gw_stats['rpc_errors']}")

    logs = [logroot / f"shard{i}" for i in range(a.shards)]
    board = compute(logs)
    replayed = True
    for d in logs:
        subprocess.run(
            [
                str(replay),
                str(d / "input.bin"),
                "--symbols",
                str(a.symbols),
                *risk,
                "--out",
                str(d / "re.bin"),
            ],
            check=True,
            capture_output=True,
        )
        if (d / "re.bin").read_bytes() != (d / "events.bin").read_bytes():
            replayed = False
            incidents.append(f"{d.name}: replay differs from the live event log")
    log_rows = {r["account"]: r for r in board["rows"]}
    mismatches = reconcile(self_rows, log_rows, vanished)
    for m in mismatches:
        incidents.append(
            f"account {m['account']}: self accepted/fills "
            f"{m['self_accepted']}/{m['self_fills']} vs log {m['log_accepted']}/{m['log_fills']}"
        )

    daily = []
    with tempfile.TemporaryDirectory() as tmp:
        for i, mk in enumerate(marks):
            b = prefix_board(logs, mk, Path(tmp) / f"d{i}")
            daily.append(
                {
                    "day": a.day_index + i,
                    "top": [
                        {"rank": r["rank"], "account": r["account"], "pnl": r["pnl"]}
                        for r in b["rows"][:10]
                    ],
                }
            )
    kinds = {p["account"]: p["kind"] for p in pop}
    names = {acct: f"{k}-{acct}" for acct, k in kinds.items()}
    if a.html:
        Path(a.html).write_text(render_html(board, title="Simulated competition week", names=names))
    new_orders = sum(r["orders"] for r in board["rows"])
    result = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
        "commit": commit(),
        "runner": runner(),
        "machine_before": machine_before,
        "machine_after": machine_after,
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": load_after,
        # Days whose median busy cores passed CPU_BUSY_LIMIT_SHARE x cores
        # (days[].cpu_busy): data, not an incident; their latencies and unanswered cases
        # were measured on a saturated runner.
        "cpu_over_limit_days": cpu_over_limit_days(days),
        "config": day_config(a, think, per_day),
        "sizing": sizing,
        "population": {k: sum(1 for p in pop if p["kind"] == k) for k in MIX},
        "md_sources": {s: sum(1 for p in pop if p["md"] == s) for s in ("grpc", "ws")},
        "week_wall_s": round(week_s, 1),
        "messages": board["messages"],
        "new_orders": new_orders,
        "trades": board["trades"],
        "days": days,
        "target_messages": a.target,
        "target_met": board["messages"] >= a.target,
        "check": {
            "logs_replay_identically": replayed,
            "reconciled_accounts": len(self_rows),
            "mismatches": mismatches,
            "fix_gateway": gw_stats,
            "harness_failures": harness,
            # malformed-FIX cases the gateway owed an answer and did not give within
            # the wait, over every badfix participant (adversarial.badfix[].unanswered)
            "badfix_unanswered": unanswered_total(adversarial["badfix"]),
        },
        "adversarial": adversarial,
        "incidents": incidents,
        "incident_free": not incidents,
        # The same day counted the old way: these lines were incidents too, each a
        # second count of a failure already in `incidents`.
        "counted_twice_before": counted_twice,
        "incidents_old_counting": len(incidents) + len(counted_twice),
        "leaderboard": [
            {
                **{
                    k: r[k]
                    for k in ("account", "pnl", "orders", "accepted", "rejected", "fills", "volume")
                },
                "kind": kinds.get(r["account"], "probe"),
            }
            for r in board["rows"]
        ],
        "daily_top10": daily,
        "logroot": str(logroot),
    }
    if not a.keep_logs and a.logroot is None:
        shutil.rmtree(logroot, ignore_errors=True)
    return result


def kill_hung(day: int, procs: list[tuple[dict, Path, subprocess.Popen]]) -> list[str]:
    """Kill every participant process still running after the close, one line each.

    Members of one host share its process: the first member's line reports the host,
    the rest find it already dead. SIGUSR1 first, so botproc dumps its stacks."""
    lines = []
    for p, _, pr in procs:
        if pr.poll() is None:
            pr.send_signal(signal.SIGUSR1)  # botproc dumps every thread's stack to its .err
            time.sleep(1)
            pr.kill()
            pr.wait()
            lines.append(f"day {day}: {p['kind']} {p['account']} hung past the day and was killed")
    return lines


def stop_processes(named: list[tuple[str, subprocess.Popen]], timeout: float) -> list[str]:
    """SIGTERM every process, then wait for each; a line for each that did not stop cleanly.

    Clean is exit 0 or death by the SIGTERM itself. exchange_server, fix_gateway and
    md_ws_gateway all catch SIGTERM, leave their loop and return 0 from main
    (fix_gateway_main.cpp on_signal and run(); md_ws_gateway_main.cpp on_signal and
    run()), so any other status is a crash. A process still running after `timeout`
    seconds is killed and reported."""
    for _, pr in named:
        pr.send_signal(signal.SIGTERM)  # a no-op for one that already exited
    lines = []
    for name, pr in named:
        try:
            pr.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pr.kill()
            pr.wait()
            lines.append(f"{name} did not stop within {timeout:g} s and was killed")
            continue
        if pr.returncode not in (0, -signal.SIGTERM):
            lines.append(f"{name} exited {pr.returncode}")
    return lines


def badfix_health_incidents(day: int, r: dict) -> tuple[list[str], list[str]]:
    """Incidents for a badfix participant's health check, and lines counted twice.

    A badfix that raised before its health check (no `healthy_after` in its
    result) is already an incident through its error; until 2026-12-07 the harness
    also reported "did not serve a clean session" for it, counting one failure
    twice. That line now goes to the second list, so a result can report both
    counts. A check that ran and failed is still an incident."""
    line = f"day {day}: FIX gateway did not serve a clean session after malformed ones"
    if r.get("healthy_after"):
        return [], []
    if "healthy_after" not in r and r.get("error"):
        return [], [line]
    return [line], []


def badfix_day(day: int, r: dict) -> tuple[dict, list[str], list[str]]:
    """A badfix participant's day: its `adversarial.badfix` entry, its incidents (the
    health check's, then the unanswered cases'), and the lines counted twice before."""
    unanswered, missed = badfix_unanswered(day, r)
    entry = {
        "day": day,
        **{k: r.get(k) for k in ("cases", "healthy_after", "cases_at_s", "health_ms")},
        "unanswered": unanswered,
    }
    health, twice = badfix_health_incidents(day, r)
    return entry, health + missed, twice


def unanswered_total(badfix: list[dict]) -> int:
    """`check.badfix_unanswered`: the unanswered cases over every badfix entry."""
    return sum(len(b.get("unanswered") or []) for b in badfix)


def badfix_unanswered(day: int, r: dict) -> tuple[list[str], list[str]]:
    """The cases a badfix participant's gateway left unanswered, and its incident line.

    A case with no answer within its wait is a failure of its own, apart from the
    health check (which asks whether a clean session is served afterwards): until
    2026-12-08 botproc recorded it as the outcome "ignored" and nothing counted it.
    A participant that raised before its cases has none, and its error is already
    an incident."""
    names = unanswered_cases(r.get("cases") or {})
    if not names:
        return [], []
    return names, [
        f"day {day}: FIX gateway left {len(names)} malformed-FIX cases unanswered "
        f"within the wait ({', '.join(names)})"
    ]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", required=True)
    ap.add_argument("--shards", type=int, default=3)
    ap.add_argument("--symbols", type=int, default=8)
    ap.add_argument("--bots", type=int, default=200)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument(
        "--day-index", type=int, default=0, help="first day's number (one matrix job per day)"
    )
    ap.add_argument("--day-seconds", type=float, default=900, help="cap on one day's length")
    ap.add_argument(
        "--day-messages",
        type=int,
        default=0,
        help="a day closes at this many (default target/days)",
    )
    ap.add_argument(
        "--tick-ms", type=int, default=50, help="bot decision interval (kinds without --think-ms)"
    )
    ap.add_argument(
        "--think-ms",
        default="",
        help="think time per kind, kind=ms,... (e.g. mm=100,fix=150); recorded in the JSON",
    )
    ap.add_argument(
        "--think-reason", default="", help="why these think times (recorded in the JSON)"
    )
    ap.add_argument(
        "--flood-burst", type=int, default=0, help="flooder orders per tick (0 = its default 200)"
    )
    ap.add_argument(
        "--badfix-delay-s",
        type=seconds_arg,
        default=0,
        help="badfix bots wait this long (at most the day) before their malformed cases",
    )
    ap.add_argument(
        "--group-size",
        type=int,
        default=8,
        help="bots per host process (gRPC strategy bots; with --host-impl cpp also FIX "
        "bots, in groups of their own); 1 = one process each",
    )
    ap.add_argument(
        "--host-impl",
        choices=("python", "cpp"),
        default="python",
        help="what runs a group of strategy bots: botproc, or build/sdk/cpp/sdk_bot_host",
    )
    # A FIX bot sends at most one order and one cancel per fixed-period tick, so at the
    # default 50 ms tick it stays at or under 40 msgs/s, far under the gateway's limit;
    # a throttled bot is an incident, not a strategy result.
    ap.add_argument("--fix-max-msg-rate", type=int, default=1000, help="gateway per-session limit")
    ap.add_argument("--fix-msg-burst", type=int, default=200, help="gateway per-session burst")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rate-limit", type=int, default=1000, help="per-bot courtesy limit, orders/s")
    ap.add_argument("--max-open-orders", type=int, default=500, help="venue risk limit per account")
    ap.add_argument("--mem-floor", type=int, default=30, help="percent of memory kept free")
    ap.add_argument("--target", type=int, default=100_000_000, help="messages for the week")
    ap.add_argument("--logroot", default=None)
    ap.add_argument(
        "--stack-dumps",
        action="store_true",
        help="gdb every venue process 60 s into each day and at the first 20 s of Info silence",
    )
    ap.add_argument("--keep-logs", action="store_true")
    ap.add_argument(
        "--incidents-ok",
        action="store_true",
        help="exit 0 with incidents (a diagnostic run: they are what it measures, and they "
        "are in the result and in a warning line); a replay difference, an account that does "
        "not reconcile or a harness failure (a process that crashed, hung or did not stop) "
        "still exits 1",
    )
    ap.add_argument("--html", default=None)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    res = run(a)
    a.out.write_text(json.dumps(res, indent=1))
    print(
        json.dumps(
            {k: res[k] for k in ("messages", "trades", "incident_free", "sizing")}
            | {"incidents": res["incidents"][:50], "check": res["check"]},
            indent=1,
        )
    )
    return exit_status(res, a.incidents_ok)


if __name__ == "__main__":
    raise SystemExit(main())
