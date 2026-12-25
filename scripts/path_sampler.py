"""Kernel and path counters at 10 Hz, summarized per wall-clock second (Linux; aggregates only).

Beside a load generator or a shard, until SIGTERM or SIGINT:
  * /proc/net/snmp Tcp: RetransSegs, InErrs, OutRsts, InSegs, OutSegs (per-second deltas);
  * `ss -tinH` over the established TCP sockets whose remote port is one of --ports (or
    whose local port is, with --local): per sample the largest smoothed RTT and unacked
    count among them and their total retransmits, then per second the largest RTT and
    unacked and the retransmits added;
  * with --wg IFACE: that interface's rx/tx errors and drops from sysfs (deltas).

    path_sampler.py --out path.json --ports 9101,9102,9103 [--local] [--wg wg0] [--hz 10]

Only counts and quantities leave this process: ss's lines name both ends' addresses and
ports, so they are parsed here and never printed or written. The file is rewritten about
once a second and on exit, so a killed sampler still leaves what it summarized. It records
its own CPU time (itself and its ss children), the cost it adds beside the measured process.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import resource
import signal
import subprocess
import sys
import time
from pathlib import Path

SNMP_FIELDS = ("RetransSegs", "InErrs", "OutRsts", "InSegs", "OutSegs")
WG_FIELDS = ("rx_errors", "tx_errors", "rx_dropped", "tx_dropped")
RTT = re.compile(r"\brtt:([\d.]+)/")
UNACKED = re.compile(r"\bunacked:(\d+)")
RETRANS = re.compile(r"\bretrans:\d+/(\d+)")


def parse_snmp(text: str) -> dict[str, int]:
    """The Tcp line pair of /proc/net/snmp: header names, then values."""
    rows = [ln.split() for ln in text.splitlines() if ln.startswith("Tcp:")]
    if len(rows) < 2:
        return {}
    named = dict(zip(rows[0][1:], rows[1][1:], strict=False))
    return {k: int(named[k]) for k in SNMP_FIELDS if k in named}


def parse_ss(text: str) -> dict:
    """`ss -tinH` output: each socket is a line with the endpoints, then an indented
    line of TCP info. Returns the sample's sockets, largest RTT (ms) and unacked, and
    total retransmits; no endpoint leaves this function."""
    socks, rtt, unacked, retrans = 0, None, 0, 0
    for ln in text.splitlines():
        if not ln[:1].isspace():
            continue  # the endpoint line
        socks += 1
        if m := RTT.search(ln):
            v = float(m.group(1))
            rtt = v if rtt is None else max(rtt, v)
        if m := UNACKED.search(ln):
            unacked = max(unacked, int(m.group(1)))
        if m := RETRANS.search(ln):
            retrans += int(m.group(1))
    return {
        "sockets": socks,
        "rtt_ms_max": rtt,
        "unacked_max": unacked,
        "retrans_total": retrans,
    }


def ss_filter(ports: list[int], local: bool) -> list[str]:
    side = "sport" if local else "dport"
    expr = " or ".join(f"{side} = :{p}" for p in ports)
    return ["state", "established", f"( {expr} )"]


def read_ss(ports: list[int], local: bool) -> dict | None:
    if not ports:
        return None
    try:
        r = subprocess.run(
            ["ss", "-tinH", *ss_filter(ports, local)],
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return parse_ss(r.stdout) if r.returncode == 0 else None


def read_wg(iface: str | None) -> dict[str, int] | None:
    if not iface:
        return None
    base = Path("/sys/class/net") / iface / "statistics"
    try:
        return {k: int((base / k).read_text()) for k in WG_FIELDS}
    except OSError:
        return None


def own_cpu_s() -> float:
    s, c = (
        resource.getrusage(resource.RUSAGE_SELF),
        resource.getrusage(resource.RUSAGE_CHILDREN),
    )
    return s.ru_utime + s.ru_stime + c.ru_utime + c.ru_stime


class Seconds:
    """Folds samples into per-second rows: deltas of counters, maxima of gauges."""

    def __init__(self):
        self.rows: list[dict] = []
        self.cur: dict | None = None
        self.last_snmp = self.last_wg = None
        self.last_retrans: int | None = None

    def add(self, unix_s: int, snmp: dict, ss: dict | None, wg: dict | None) -> None:
        if self.cur is None or self.cur["unix_s"] != unix_s:
            self.cur = {
                "unix_s": unix_s,
                "samples": 0,
                "tcp": dict.fromkeys(SNMP_FIELDS, 0),
            }
            self.rows.append(self.cur)
        c = self.cur
        c["samples"] += 1
        if snmp and self.last_snmp:
            for k in SNMP_FIELDS:
                if k in snmp and k in self.last_snmp:
                    c["tcp"][k] += snmp[k] - self.last_snmp[k]
        self.last_snmp = snmp or self.last_snmp
        if ss is not None:
            c["sockets_max"] = max(c.get("sockets_max", 0), ss["sockets"])
            if ss["rtt_ms_max"] is not None:
                c["rtt_ms_max"] = max(c.get("rtt_ms_max", 0.0), ss["rtt_ms_max"])
            c["unacked_max"] = max(c.get("unacked_max", 0), ss["unacked_max"])
            if self.last_retrans is not None:
                c["retrans"] = c.get("retrans", 0) + max(0, ss["retrans_total"] - self.last_retrans)
            self.last_retrans = ss["retrans_total"]
        if wg is not None:
            c.setdefault("wg", dict.fromkeys(WG_FIELDS, 0))
            if self.last_wg:
                for k in WG_FIELDS:
                    c["wg"][k] += wg[k] - self.last_wg[k]
            self.last_wg = wg


def doc(a, secs: Seconds, t0: float, cpu0: float) -> dict:
    el = time.monotonic() - t0
    return {
        "hz": a.hz,
        "ports": len(a.ports),
        "side": "local" if a.local else "remote",
        "wg": bool(a.wg),
        "seconds": round(el, 3),
        "cpu_s": round(own_cpu_s() - cpu0, 4),
        "per_second": secs.rows,
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--ports", default="", help="comma-separated ports (remote unless --local)")
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--wg")
    ap.add_argument("--hz", type=float, default=10.0)
    a = ap.parse_args(argv)
    a.ports = [int(p) for p in a.ports.split(",") if p]
    stop = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.append(1))
    secs, t0, cpu0 = Seconds(), time.monotonic(), own_cpu_s()
    period, nxt, last_write = 1.0 / a.hz, time.monotonic(), 0.0
    snmp_path = Path("/proc/net/snmp")
    while not stop:
        try:
            snmp = parse_snmp(snmp_path.read_text())
        except OSError:
            snmp = {}
        secs.add(int(time.time()), snmp, read_ss(a.ports, a.local), read_wg(a.wg))
        now = time.monotonic()
        if now - last_write >= 1.0:
            tmp = a.out.with_suffix(".tmp")
            tmp.write_text(json.dumps(doc(a, secs, t0, cpu0)) + "\n")
            os.replace(tmp, a.out)
            last_write = now
        nxt += period
        if nxt > now:
            time.sleep(nxt - now)
        else:
            nxt = now
    a.out.write_text(json.dumps(doc(a, secs, t0, cpu0), indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
