"""Market data fan-out study: one shard, N gRPC subscribers, latency to each.

    uv run mdfanout --build ../build --subscribers 100,1000 --rate 10,100,1000 --seconds 20 \
        --repeat 3 --out ../bench/results/mdfanout-<ts>.json
    # before/after on one machine: alternate two server builds, repeat by repeat
    uv run mdfanout --build ../build --server base=../build-base/src/server/exchange_server \
        --server change=../build/src/server/exchange_server --repeat 3 --out ab.json

For each repeat, offered rate, subscriber count and server variant (in that
order, so base and change run back to back in every cell) it starts a fresh
shard (1 shard, 4 symbols), runs `md_fanout` (src/server/md_fanout_main.cpp)
against it and keeps its JSON. The latency is from an order's intended send
time to the moment each subscriber receives the update it caused, so it
includes the order's own round trip, queueing in the server's fan-out and the
subscriber's thread waking up. The
roadmap target is 1,000 subscribers at p99 under 2 ms.

A run counts only if every subscriber received exactly the updates the orders
caused (`complete`, checked by md_fanout against the Submit responses). On
Linux a sampler reads /proc every 0.5 s: CPU cores used by the server, by the
subscriber process and by the whole machine, and the server's thread count, so
a result also says whether the machine itself was the limit. The exit code is 1
only when the harness failed (a run left no JSON); an incomplete feed or a
missed target is a recorded result, not a crash.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from exchange_tools.bench import git_commit, machine_info
from exchange_tools.e2e import start_shards, stop_shards

REPO = Path(__file__).resolve().parents[2]
TARGET_P99_US = 2000.0
TARGET_SUBSCRIBERS = 1000


def fmt_us(x: float) -> str:
    return f"{x:,.0f} µs" if x >= 100 else f"{x:.1f} µs"


def _proc_cpu_ticks(pid: int) -> tuple[int, int] | None:
    """(utime + stime ticks, threads) of a process from /proc/<pid>/stat."""
    try:
        s = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    f = s[s.rindex(")") + 2 :].split()  # fields from 3 (state) on
    return int(f[11]) + int(f[12]), int(f[17])


def _machine_ticks() -> tuple[int, int] | None:
    """(busy, total) jiffies over all CPUs from /proc/stat."""
    try:
        first = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
    except OSError:
        return None
    v = [int(x) for x in first]
    idle = v[3] + (v[4] if len(v) > 4 else 0)
    return sum(v) - idle, sum(v)


class Sampler:
    """Every `period` s: cores used by the server, the subscriber process and the machine."""

    def __init__(self, server_pid: int, client_pid: int, period: float = 0.5):
        self.pids = {"server": server_pid, "client": client_pid}
        self.period = period
        self.samples: list[dict] = []
        self._stop = threading.Event()
        self._hz = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
        self._cores = os.cpu_count() or 1
        self._t = threading.Thread(target=self._run, daemon=True)
        self.enabled = sys.platform.startswith("linux")
        if self.enabled:
            self._t.start()

    def _run(self) -> None:
        t0 = time.monotonic()
        prev = None
        while not self._stop.is_set():
            now = time.monotonic()
            cur = {k: _proc_cpu_ticks(p) for k, p in self.pids.items()}
            mach = _machine_ticks()
            if prev is not None:
                pt, pcur, pmach = prev
                dt_s = now - pt
                s: dict = {"t": round(now - t0, 2)}
                for k in self.pids:
                    if cur[k] and pcur[k]:
                        s[f"{k}_cores"] = round((cur[k][0] - pcur[k][0]) / self._hz / dt_s, 3)
                        s[f"{k}_threads"] = cur[k][1]
                if mach and pmach and mach[1] > pmach[1]:
                    busy = (mach[0] - pmach[0]) / (mach[1] - pmach[1])
                    s["machine_cores"] = round(busy * self._cores, 3)
                self.samples.append(s)
            prev = (now, cur, mach)
            self._stop.wait(self.period)

    def stop(self) -> None:
        self._stop.set()
        if self.enabled:
            self._t.join(timeout=5)

    def summary(self, seconds: float) -> dict | None:
        """Mean over the drive window: the `seconds` before md_fanout's 1 s drain."""
        if not self.samples:
            return None
        end = self.samples[-1]["t"] - 1.0
        win = [s for s in self.samples if end - seconds <= s["t"] <= end] or self.samples
        out: dict = {"samples": len(win), "window_s": seconds}
        for k in ("server_cores", "client_cores", "machine_cores"):
            v = [s[k] for s in win if k in s]
            if v:
                out[k] = round(sum(v) / len(v), 3)
                out[k + "_max"] = round(max(v), 3)
        th = [s["server_threads"] for s in win if "server_threads" in s]
        if th:
            out["server_threads_max"] = max(th)
        out["cores"] = self._cores
        return out


def summarize(runs: list[dict]) -> list[dict]:
    """Per (variant, subscribers, offered rate): ranges across repeats and completeness."""
    groups: dict[tuple[str, int, int], list[dict]] = {}
    for r in runs:
        key = (r.get("variant", "server"), r["subscribers"], int(r.get("offered_rate", 0)))
        groups.setdefault(key, []).append(r)
    out = []
    for (variant, n, rate), rs in groups.items():
        lat = [r["latency_us"] for r in rs]

        def rng(key: str, lat=lat) -> list[float]:
            v = [x[key] for x in lat]
            return [min(v), max(v)]

        complete = all(r.get("complete") for r in rs)
        p99 = rng("p99")
        cpu = {}
        for k in ("server_cores", "client_cores", "machine_cores"):
            v = [r["cpu"][k] for r in rs if r.get("cpu") and k in r["cpu"]]
            if v:
                cpu[k] = [min(v), max(v)]
        dropped = sum(r["dropped_subscribers"] for r in rs)
        errors = sum(r["errors"] for r in rs)
        out.append(
            {
                "variant": variant,
                "subscribers": n,
                "offered_rate": rate,
                "repeats": len(rs),
                "p50_us": rng("p50"),
                "p99_us": p99,
                "p999_us": rng("p999"),
                "max_us": rng("max"),
                "expected_updates_per_subscriber": [
                    r.get("expected_updates_per_subscriber") for r in rs
                ],
                "min_updates_per_subscriber": [r.get("min_updates_per_subscriber") for r in rs],
                "deliveries": [r["deliveries"] for r in rs],
                "dropped_subscribers": dropped,
                "errors": errors,
                "complete": complete,
                # seconds the order sender took for `seconds` worth of orders (backlog if longer)
                "drive_s": [min(r["drive_s"] for r in rs), max(r["drive_s"] for r in rs)],
                "cpu_cores": cpu,
                # met only if every repeat is complete, nothing dropped or failed, and every
                # repeat's p99 is under target
                "target_p99_us": TARGET_P99_US,
                "meets_target": complete
                and dropped == 0
                and errors == 0
                and p99[1] < TARGET_P99_US,
            }
        )
    return out


def highest_rate_meeting_target(summary: list[dict], subscribers: int) -> dict:
    """Per variant: the highest offered rate whose row at `subscribers` meets the target.

    None when no measured rate does. `rates_meeting` lists every one that does, so a
    rate ladder that passes low, fails, then passes again is visible, not hidden.
    """
    out: dict[str, dict] = {}
    for s in summary:
        if s["subscribers"] != subscribers:
            continue
        v = out.setdefault(s["variant"], {"highest": None, "rates_meeting": [], "rates": []})
        v["rates"].append(s["offered_rate"])
        if s["meets_target"]:
            v["rates_meeting"].append(s["offered_rate"])
    for v in out.values():
        v["rates"].sort()
        v["rates_meeting"].sort()
        v["highest"] = v["rates_meeting"][-1] if v["rates_meeting"] else None
    return out


def markdown(d: dict) -> str:
    m = d["machine"]
    st = m.get("state", {})
    lines = [
        f"Measured {d['utc'][:10]} at commit `{d['commit'][:7]}` on {m.get('cpu')} "
        f"({m.get('cores')} cores). Load average at start {m.get('load_avg_1m')}, swap in use "
        f"{st.get('swap_used_mb')} MB, {len(st.get('heavy_processes', []))} other process(es) "
        "above half a core or 1 GB.",
        "",
        f"One shard ({d['symbols']} symbols) and every subscriber on the same machine over "
        f"localhost gRPC, {d['channels']} channels shared by the subscribers, orders at "
        f"{', '.join(f'{x:,}' for x in d.get('offered_rates', [d.get('offered_rate')]))} "
        f"per second for {d['seconds']} s. Latency is from an order's "
        "intended send time to each subscriber's receipt of the update it caused.",
        "",
        "| Subscribers | Deliveries | p50 | p99 | p99.9 | max | First to last subscriber p99 "
        "| Dropped | Errors |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in d["runs"]:
        lat, sk = r["latency_us"], r["skew_us"]
        lines.append(
            f"| {r['subscribers']:,} | {r['deliveries']:,} | {fmt_us(lat['p50'])} "
            f"| {fmt_us(lat['p99'])} | {fmt_us(lat['p999'])} | {fmt_us(lat['max'])} "
            f"| {fmt_us(sk['p99'])} | {r['dropped_subscribers']} | {r['errors']} |"
        )
    if d.get("summary"):
        lines += [
            "",
            "| Variant | Subscribers | Orders/s | Repeats | p50 range | p99 range | max range "
            "| Complete | p99 < 2 ms |",
            "|---|---:|---:|---:|---|---|---|---|---|",
        ]
        for s in d["summary"]:
            lines.append(
                f"| {s['variant']} | {s['subscribers']:,} | {s.get('offered_rate', '')} "
                f"| {s['repeats']} "
                f"| {fmt_us(s['p50_us'][0])} to {fmt_us(s['p50_us'][1])} "
                f"| {fmt_us(s['p99_us'][0])} to {fmt_us(s['p99_us'][1])} "
                f"| {fmt_us(s['max_us'][0])} to {fmt_us(s['max_us'][1])} "
                f"| {'yes' if s['complete'] else 'NO'} | {'yes' if s['meets_target'] else 'no'} |"
            )
    return "\n".join(lines)


def run_one(
    server: Path, fanout: Path, n: int, rate: int, a: argparse.Namespace
) -> tuple[dict | None, str]:
    root = Path(tempfile.mkdtemp(prefix="mdfanout-"))
    procs = start_shards(server, 1, a.symbols, a.port, root, "fast", False)
    cmd = [
        str(fanout),
        "--target",
        f"127.0.0.1:{a.port}",
        "--subscribers",
        str(n),
        "--channels",
        str(min(a.channels, n)),
        "--rate",
        str(rate),
        "--seconds",
        str(a.seconds),
        "--symbols",
        str(a.symbols),
        "--json",
        str(root / "out.json"),
    ]
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        sampler = Sampler(procs[0].pid, p.pid)
        try:
            out, err = p.communicate(timeout=a.seconds + 180)
        finally:
            sampler.stop()
    finally:
        stop_shards(procs)
    text = out + (err if p.returncode != 0 else "")
    if not (root / "out.json").is_file():
        return None, text
    r = json.loads((root / "out.json").read_text())
    r["exit_code"] = p.returncode
    r["cpu"] = sampler.summary(a.seconds)
    return r, text


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--build", type=Path, default=REPO / "build")
    ap.add_argument(
        "--server",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="server variant (repeatable; variants alternate within each repeat)",
    )
    ap.add_argument("--subscribers", default="100,1000")
    ap.add_argument("--channels", type=int, default=10)
    ap.add_argument("--rate", default="1000", help="offered orders/s; a comma list is a ladder")
    ap.add_argument("--seconds", type=float, default=20.0)
    ap.add_argument("--symbols", type=int, default=4)
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--port", type=int, default=50091)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    variants = [tuple(s.split("=", 1)) for s in a.server] or [
        ("server", str(a.build / "src" / "server" / "exchange_server"))
    ]
    fanout = a.build / "src" / "server" / "md_fanout"
    machine = machine_info()
    load_before = machine.get("load_avg_1m")
    rates = [int(x) for x in str(a.rate).split(",")]
    counts = [int(x) for x in a.subscribers.split(",")]
    runs, ok = [], True
    for rep in range(a.repeat):
        for rate in rates:
            for n in counts:
                for name, path in variants:
                    r, text = run_one(Path(path), fanout, n, rate, a)
                    print(f"[repeat {rep} {rate}/s n={n} {name}]\n{text}", end="", flush=True)
                    if r is None:
                        ok = False
                        continue
                    r["variant"], r["repeat"] = name, rep
                    runs.append(r)
    with_load = getattr(os, "getloadavg", None)
    d = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": os.environ.get("EXCHANGE_COMMIT") or git_commit(REPO),
        "machine": machine,
        "load_avg_1m_before": load_before,
        "load_avg_1m_after": round(with_load()[0], 1) if with_load else None,
        "symbols": a.symbols,
        "channels": a.channels,
        "offered_rates": rates,
        "seconds": a.seconds,
        "repeats": a.repeat,
        "variants": [{"name": n, "server": p} for n, p in variants],
        "runs": runs,
        "summary": summarize(runs),
    }
    d["highest_rate_meeting_target"] = highest_rate_meeting_target(
        d["summary"], TARGET_SUBSCRIBERS
    )
    for k in ("GITHUB_RUN_ID", "GITHUB_SHA", "RUNNER_NAME"):
        if os.environ.get(k):
            d.setdefault("ci", {})[k.lower()] = os.environ[k]
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    print(markdown(d))
    return 0 if ok and runs else 1


if __name__ == "__main__":
    raise SystemExit(main())
