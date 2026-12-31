"""Market data fan-out study: one shard, N gRPC subscribers, latency to each.

    uv run mdfanout --build ../build --subscribers 100,1000 --rate 10,100,1000 --seconds 20 \
        --repeat 3 --out ../bench/results/mdfanout-<ts>.json
    # before/after on one machine: alternate two server builds, repeat by repeat
    uv run mdfanout --build ../build --server base=../build-base/src/server/exchange_server \
        --server change=../build/src/server/exchange_server --repeat 3 --out ab.json

For each repeat, offered rate, subscriber count and server variant (in that
order, so base and change run back to back in every cell; the variants run in
the given order on even repeats and reversed on odd ones, base-change then
change-base, so neither always runs second on a machine that has warmed up; each
run records its `position` in its cell and the output the order per repeat) it
starts a fresh shard (1 shard, 4 symbols), runs `md_fanout` (src/server/md_fanout_main.cpp)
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
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from exchange_tools.bench import git_commit, machine_info
from exchange_tools.e2e import start_shards, stop_shards, wait_port
from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
TARGET_P99_US = 2000.0
TARGET_SUBSCRIBERS = 1000


def fmt_us(x: float) -> str:
    """A delivery latency, rounded up (exchange_tools.rounding)."""
    return f"{fmt(x, 0, 'low', grouping=True)} µs" if x >= 100 else f"{fmt(x, 1, 'low')} µs"


def parse_proc_pid_stat(text: str) -> tuple[int, int]:
    """(utime + stime ticks, threads) from the text of /proc/<pid>/stat.

    The command name (field 2) is in parentheses and may itself contain spaces
    and parentheses, so fields are counted from the last ')'.
    """
    f = text[text.rindex(")") + 2 :].split()  # fields from 3 (state) on
    return int(f[11]) + int(f[12]), int(f[17])


def parse_proc_stat(text: str) -> tuple[int, int]:
    """(busy, total) jiffies over all CPUs from the text of /proc/stat.

    idle and iowait both count as not busy: a CPU waiting on I/O is free to run
    the server or a subscriber, which is what "cores busy" is meant to show.
    """
    v = [int(x) for x in text.splitlines()[0].split()[1:]]
    idle = v[3] + (v[4] if len(v) > 4 else 0)
    return sum(v) - idle, sum(v)


def cpu_window(samples: list[dict], start: float, end: float, cores: int) -> dict | None:
    """Mean and max cores over the samples whose whole interval lies in [start, end].

    A sample covers (`mono_start`, `mono`]: from the snapshot before it to its
    own. One that began before `start` would mix in the time before the drive
    (connecting subscribers, an idle machine), so it is left out, as is one that
    ends after `end`; up to one sample period at each end of the window goes
    uncounted. `start`/`end` are on the samples' clock (CLOCK_MONOTONIC seconds,
    the clock md_fanout stamps its drive with). None when no sample falls inside,
    so a wrong window shows up instead of quietly averaging something else.
    """
    win = [s for s in samples if start <= s["mono_start"] and s["mono"] <= end]
    if not win:
        return None
    out: dict = {"samples": len(win), "window_s": round(end - start, 3)}
    for k in ("server_cores", "client_cores", "gateway_cores", "machine_cores"):
        v = [s[k] for s in win if k in s]
        if v:
            out[k] = round(sum(v) / len(v), 3)
            out[k + "_max"] = round(max(v), 3)
    th = [s["server_threads"] for s in win if "server_threads" in s]
    if th:
        out["server_threads_max"] = max(th)
    out["cores"] = cores
    return out


class Sampler:
    """Every `period` s: cores used by the server, the subscriber process and the machine."""

    def __init__(
        self,
        server_pid: int,
        client_pid: int,
        period: float = 0.5,
        *,
        hz: int | None = None,
        cores: int | None = None,
        start: bool = True,
        gateway_pid: int | None = None,
    ):
        self.pids = {"server": server_pid, "client": client_pid}
        if gateway_pid is not None:  # md_ws_gateway, for a websocket client variant
            self.pids["gateway"] = gateway_pid
        self.period = period
        self.samples: list[dict] = []
        self._stop = threading.Event()
        if hz is None:
            hz = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
        self._hz = hz
        self._cores = cores or os.cpu_count() or 1
        self._t0: float | None = None
        self._prev: tuple | None = None
        self._t = threading.Thread(target=self._run, daemon=True)
        self.enabled = start and sys.platform.startswith("linux")
        if self.enabled:
            self._t.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            pid_stats: dict[str, str | None] = {}
            for k, pid in self.pids.items():
                try:
                    pid_stats[k] = Path(f"/proc/{pid}/stat").read_text()
                except OSError:
                    pid_stats[k] = None
            try:
                proc_stat: str | None = Path("/proc/stat").read_text()
            except OSError:
                proc_stat = None
            self.observe(time.monotonic(), pid_stats, proc_stat)
            self._stop.wait(self.period)

    def observe(self, now: float, pid_stats: dict[str, str | None], proc_stat: str | None) -> None:
        """Take one snapshot: the text of /proc/<pid>/stat per process and of /proc/stat.

        From the second snapshot on, appends a sample of cores used since the
        previous one, stamped `mono_start` (the previous snapshot) and `mono` =
        `now`: the interval it covers.
        """
        cur = {k: parse_proc_pid_stat(v) if v else None for k, v in pid_stats.items()}
        mach = parse_proc_stat(proc_stat) if proc_stat else None
        if self._t0 is None:
            self._t0 = now
        if self._prev is not None:
            pt, pcur, pmach = self._prev
            dt_s = now - pt
            s: dict = {"t": round(now - self._t0, 2), "mono_start": pt, "mono": now}
            for k in cur:
                if cur[k] and pcur.get(k):
                    s[f"{k}_cores"] = round((cur[k][0] - pcur[k][0]) / self._hz / dt_s, 3)
                    s[f"{k}_threads"] = cur[k][1]
            if mach and pmach and mach[1] > pmach[1]:
                busy = (mach[0] - pmach[0]) / (mach[1] - pmach[1])
                s["machine_cores"] = round(busy * self._cores, 3)
            self.samples.append(s)
        self._prev = (now, cur, mach)

    def stop(self) -> None:
        self._stop.set()
        if self.enabled:
            self._t.join(timeout=5)

    def summary(self, run: dict) -> dict | None:
        """CPU over the order drive of `run` (md_fanout's JSON).

        The window is the drive itself, from md_fanout's monotonic stamps. Runs
        recorded before those stamps (2026-12-08, run 48081522418) used the last
        `seconds` before the drain instead, which for a drive longer than
        `seconds` is only its tail; without stamps this falls back to a window of
        the run's whole `drive_s` ending 1 s before the last sample.
        """
        if not self.samples:
            return None
        if "drive_t0_mono_s" in run and "drive_t1_mono_s" in run:
            out = cpu_window(
                self.samples, run["drive_t0_mono_s"], run["drive_t1_mono_s"], self._cores
            )
            if out:
                out["window"] = "drive"
            return out
        end = self.samples[-1]["mono"] - 1.0
        out = cpu_window(self.samples, end - run["drive_s"], end, self._cores)
        if out:
            out["window"] = "drive_s before the drain"
        return out


# An order sender below this share of the offered rate is saturated: its cell's
# latencies (counted from each order's intended send time) are mostly its backlog,
# not fan-out latency. readme-check applies the same rule to README numbers.
SATURATED_SHARE = 0.95


def achieved_rate(run: dict) -> float | None:
    """Orders actually sent per second of the drive."""
    if run.get("orders") is None or not run.get("drive_s"):
        return None
    return run["orders"] / run["drive_s"]


def sender_saturated(run: dict) -> bool:
    rate, offered = achieved_rate(run), run.get("offered_rate")
    return rate is not None and bool(offered) and rate < SATURATED_SHARE * offered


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
        for k in ("server_cores", "client_cores", "gateway_cores", "machine_cores"):
            v = [r["cpu"][k] for r in rs if r.get("cpu") and k in r["cpu"]]
            if v:
                cpu[k] = [min(v), max(v)]
        achieved = [a for a in (achieved_rate(r) for r in rs) if a is not None]
        saturated = any(sender_saturated(r) for r in rs)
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
                "achieved_rate": [round(min(achieved), 1), round(max(achieved), 1)]
                if achieved
                else None,
                # the order sender fell more than 5% short of the offered rate in some
                # repeat: the latencies are its backlog, not a fan-out latency result
                "sender_saturated": saturated,
                # met only if every repeat is complete, nothing dropped or failed, the
                # sender kept the offered rate, and every repeat's p99 is under target
                "target_p99_us": TARGET_P99_US,
                "meets_target": complete
                and not saturated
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


def sent(s: dict) -> str:
    """Achieved order rate range of a summary row (absent in results before 2026-12-10)."""
    a = s.get("achieved_rate")
    if not a:
        return ""
    return f"{fmt(a[0], 0, 'high', grouping=True)} to {fmt(a[1], 0, 'high', grouping=True)}"


def target(s: dict) -> str:
    if s.get("sender_saturated"):
        return "sender-saturated"
    return "yes" if s["meets_target"] else "no"


def markdown(d: dict) -> str:
    m = d["machine"]
    st = m.get("state", {})
    lines = [
        f"Measured {d['utc'][:10]} at commit `{d['commit'][:7]}` on {m.get('cpu')} "
        f"({m.get('cores')} cores). Load average at start {m.get('load_avg_1m')}, swap in use "
        f"{st.get('swap_used_mb')} MiB, {len(st.get('heavy_processes', []))} other process(es) "
        "above half a core or 1 GiB.",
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
            "| Variant | Subscribers | Orders/s | Sent/s | Repeats | p50 range | p99 range "
            "| max range | Complete | p99 < 2 ms |",
            "|---|---:|---:|---|---:|---|---|---|---|---|",
        ]
        for s in d["summary"]:
            lines.append(
                f"| {s['variant']} | {s['subscribers']:,} | {s.get('offered_rate', '')} "
                f"| {sent(s)} | {s['repeats']} "
                f"| {fmt_us(s['p50_us'][0])} to {fmt_us(s['p50_us'][1])} "
                f"| {fmt_us(s['p99_us'][0])} to {fmt_us(s['p99_us'][1])} "
                f"| {fmt_us(s['max_us'][0])} to {fmt_us(s['max_us'][1])} "
                f"| {'yes' if s['complete'] else 'NO'} | {target(s)} |"
            )
    return "\n".join(lines)


def variant_order(variants: list[tuple], rep: int) -> list[tuple]:
    """The order the variants run in, within every cell of repeat `rep`.

    As given on even repeats, reversed on odd ones (ABBA over two repeats), so
    with two variants each runs first in half the repeats.
    """
    return list(variants) if rep % 2 == 0 else list(reversed(variants))


def fanout_cmd(
    fanout: Path,
    n: int,
    rate: int,
    a: argparse.Namespace,
    out: Path,
    client_args: list[str] | None = None,
) -> list[str]:
    """md_fanout's command line for one run; a client variant's args go last."""
    return [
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
        str(out),
        *(client_args or []),
    ]


def server_args_for(client_args: list[str] | None) -> list[str]:
    """The shard flags a client variant needs: a UDP client reads the shard's
    multicast feed, so the shard publishes to the same GROUP:PORT."""
    if client_args and "--udp" in client_args:
        i = client_args.index("--udp")
        return ["--md-udp", client_args[i + 1]]
    return []


def ws_gateway_port(client_args: list[str] | None) -> int | None:
    """The md_ws_gateway port a websocket client variant reads (--ws HOST:PORT), or
    None: run_one starts the gateway there, subscribed to the shard."""
    if client_args and "--ws" in client_args:
        i = client_args.index("--ws")
        return int(client_args[i + 1].rsplit(":", 1)[1])
    return None


# variant flag -> md_ws_gateway flag
GATEWAY_FLAGS = {
    "--gateway-writers": "--writers",
    "--gateway-wait": "--writer-wait",  # poll (default) | epoll
    "--gateway-write": "--write-mode",  # copy (default) | shared
}


def split_gateway_args(client_args: list[str] | None) -> tuple[list[str], list[str]]:
    """A variant's args split into md_fanout's and md_ws_gateway's: `--gateway-writers
    K`, `--gateway-wait poll|epoll` and `--gateway-write copy|shared` are for the
    gateway (its --writers, --writer-wait, --write-mode), everything else goes to
    md_fanout."""
    out, gw = [], []
    args = list(client_args or [])
    i = 0
    while i < len(args):
        if args[i] in GATEWAY_FLAGS and i + 1 < len(args):
            gw += [GATEWAY_FLAGS[args[i]], args[i + 1]]
            i += 2
        else:
            out.append(args[i])
            i += 1
    return out, gw


def start_ws_gateway(
    fanout: Path, port: int, a: argparse.Namespace, log: Path, extra: list[str] | None = None
):
    """md_ws_gateway (next to md_fanout) on `port`, reading the shard on a.port.
    The readiness probe is one TCP connect, so clients_served counts it."""
    gw = fanout.parent / "md_ws_gateway"
    cmd = [str(gw), "--port", str(port), "--targets", f"127.0.0.1:{a.port}"]
    cmd += ["--symbols", str(a.symbols), *(extra or [])]
    with log.open("w") as f:
        p = subprocess.Popen(cmd, stderr=f)
    wait_port(port)
    return p


def gateway_counts(text: str) -> dict | None:
    """md_ws_gateway's exit line: updates received, frames sent, clients served,
    clients dropped as slow, and (since --writers) the writer count."""
    m = re.search(
        r"(\d+) updates received, (\d+) frames sent, (\d+) clients served, (\d+) dropped", text
    )
    if not m:
        return None
    keys = ("updates", "frames_sent", "clients_served", "dropped_slow")
    out = dict(zip(keys, (int(x) for x in m.groups()), strict=True))
    w = re.search(r"dropped \(slow\), (\d+) writer", text)
    if w:
        out["writers"] = int(w.group(1))
    m = re.search(r"writer\(s\), wait (\w+), write (\w+)", text)
    if m:  # since the epoll/shared paths
        out["wait"], out["write"] = m.group(1), m.group(2)
    stats = [writer_stats(x) for x in re.findall(r"md_ws_gateway: writer \d+ passes .*", text)]
    if stats:
        out["writer_stats"] = stats
    return out


def writer_stats(line: str) -> dict:
    """One `writer <i> passes ...` exit line as numbers: pass count, sampled passes,
    and per pass (microseconds) wall p50/p99/max, thread CPU, wake to first write,
    queue to wake, the loop's own work; write calls and short writes."""
    f = line.split()
    out: dict = {"writer": int(f[f.index("writer") + 1])}
    for key in ("passes", "sampled", "writes", "short"):
        out[key] = int(f[f.index(key) + 1])
    for key in ("pass_us", "cpu_us", "first_write_us", "queue_wake_us", "loop_us"):
        i = f.index(key)
        j = i + 1
        while j + 1 < len(f) and f[j] in ("p50", "p99", "max"):
            out[f"{key[:-3]}_{f[j]}_us"] = float(f[j + 1])
            j += 2
    return out


def client_mismatch(r: dict, client_args: list[str]) -> str | None:
    """Why a run's md_fanout JSON does not show the client its variant asked for,
    or None. Guards against a variant silently running the default client."""
    if not client_args:
        return None
    want = {"client": "callback", "cq_threads": None, "udp_threads": None, "ws_threads": None}
    for flag, key in (
        ("--client", "client"),
        ("--cq-threads", "cq_threads"),
        ("--udp-threads", "udp_threads"),
        ("--ws-threads", "ws_threads"),
    ):
        if flag in client_args:
            i = client_args.index(flag)
            want[key] = client_args[i + 1] if i + 1 < len(client_args) else None
    if want["client"] == "cq" and want["cq_threads"] is None:
        want["cq_threads"] = "1"  # md_fanout's default
    got_client = r.get("client")
    if got_client != want["client"]:
        return f"asked for --client {want['client']}, md_fanout ran {got_client!r}"
    if want["client"] == "udp" and want["udp_threads"] is None:
        want["udp_threads"] = "1"
    if want["client"] == "udp" and str(r.get("udp_threads")) != want["udp_threads"]:
        return (
            f"asked for --udp-threads {want['udp_threads']}, md_fanout ran {r.get('udp_threads')!r}"
        )
    for flag, key in (
        ("--gateway-writers", "writers"),
        ("--gateway-wait", "wait"),
        ("--gateway-write", "write"),
    ):
        if flag in client_args:
            i = client_args.index(flag)
            k = client_args[i + 1] if i + 1 < len(client_args) else None
            got = (r.get("ws_gateway") or {}).get(key)
            if str(got) != k:
                return f"asked for {flag} {k}, md_ws_gateway ran {got!r}"
    if want["client"] == "ws" and want["ws_threads"] is None:
        want["ws_threads"] = "1"
    if want["client"] == "ws" and str(r.get("ws_threads")) != want["ws_threads"]:
        return f"asked for --ws-threads {want['ws_threads']}, md_fanout ran {r.get('ws_threads')!r}"
    if want["client"] == "cq" and str(r.get("cq_threads")) != want["cq_threads"]:
        return f"asked for --cq-threads {want['cq_threads']}, md_fanout ran {r.get('cq_threads')!r}"
    return None


def run_one(
    server: Path,
    fanout: Path,
    n: int,
    rate: int,
    a: argparse.Namespace,
    client_args: list[str] | None = None,
) -> tuple[dict | None, str]:
    root = Path(tempfile.mkdtemp(prefix="mdfanout-"))
    procs = start_shards(
        server, 1, a.symbols, a.port, root, "fast", False, server_args_for(client_args)
    )
    fanout_args, gw_args = split_gateway_args(client_args)
    cmd = fanout_cmd(fanout, n, rate, a, root / "out.json", fanout_args)
    gw_port, gw, gw_log = ws_gateway_port(client_args), None, root / "md_ws_gateway.log"
    try:
        if gw_port is not None:
            gw = start_ws_gateway(fanout, gw_port, a, gw_log, gw_args)
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        kw = {"gateway_pid": gw.pid} if gw else {}
        sampler = Sampler(procs[0].pid, p.pid, **kw)
        try:
            out, err = p.communicate(timeout=a.seconds + 180)
        finally:
            sampler.stop()
    finally:
        if gw:
            gw.send_signal(signal.SIGTERM)
            gw.wait(timeout=15)
        stop_shards(procs)
    text = out + (err if p.returncode != 0 else "")
    if not (root / "out.json").is_file():
        return None, text
    r = json.loads((root / "out.json").read_text())
    r["exit_code"] = p.returncode
    r["cpu"] = sampler.summary(r)
    if gw:
        r["ws_gateway"] = gateway_counts(gw_log.read_text())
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
    ap.add_argument(
        "--client-variant",
        action="append",
        default=[],
        metavar="NAME=ARGS",
        help="md_fanout client variant, e.g. 'cq1=--client cq --cq-threads 1' (repeatable; "
        "alternates like --server, against the one server; not with two --server)",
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
    servers = [tuple(s.split("=", 1)) for s in a.server] or [
        ("server", str(a.build / "src" / "server" / "exchange_server"))
    ]
    if a.client_variant and len(servers) > 1:
        ap.error("--client-variant compares clients against one server")
    variants = [(name, path, []) for name, path in servers]
    if a.client_variant:
        variants = [
            (name, servers[0][1], args.split())
            for name, args in (s.split("=", 1) for s in a.client_variant)
        ]
    fanout = a.build / "src" / "server" / "md_fanout"
    machine = machine_info()
    load_before = machine.get("load_avg_1m")
    rates = [int(x) for x in str(a.rate).split(",")]
    counts = [int(x) for x in a.subscribers.split(",")]
    runs, ok = [], True

    def document() -> dict:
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
            "variants": [{"name": n, "server": p, "client_args": c} for n, p, c in variants],
            # variant names in the order they ran in every cell of each repeat
            "variant_order": [[v[0] for v in variant_order(variants, k)] for k in range(a.repeat)],
            "runs": runs,
            "summary": summarize(runs),
        }
        d["highest_rate_meeting_target"] = highest_rate_meeting_target(
            d["summary"], TARGET_SUBSCRIBERS
        )
        for k in ("GITHUB_RUN_ID", "GITHUB_SHA", "RUNNER_NAME"):
            if os.environ.get(k):
                d.setdefault("ci", {})[k.lower()] = os.environ[k]
        return d

    for rep in range(a.repeat):
        for rate in rates:
            for n in counts:
                for pos, (name, path, cargs) in enumerate(variant_order(variants, rep)):
                    r, text = run_one(Path(path), fanout, n, rate, a, cargs)
                    print(f"[repeat {rep} {rate}/s n={n} {name}]\n{text}", end="", flush=True)
                    if r is None:
                        ok = False
                        continue
                    why = client_mismatch(r, cargs)
                    if why:
                        print(f"[repeat {rep} {rate}/s n={n} {name}] not recorded: {why}")
                        ok = False
                        continue
                    r["variant"], r["repeat"], r["position"] = name, rep, pos
                    r["cpu_model"] = machine.get("cpu")  # on every row, for per-model reading
                    r["achieved_rate"] = achieved_rate(r)
                    r["sender_saturated"] = sender_saturated(r)
                    runs.append(r)
                    if a.out:  # every finished run is on disk: a killed job keeps them
                        a.out.write_text(json.dumps(document(), indent=1))
    d = document()
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    print(markdown(d))
    return 0 if ok and runs else 1


if __name__ == "__main__":
    raise SystemExit(main())
