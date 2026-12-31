"""What else the machine was doing when a measurement started.

The benchmark protocol (one session benchmarks at a time) asks every run to
record the load average, swap in use, and any foreign process using more than
half a core or more than 1 GiB resident, so a reader can tell a quiet run from a
contended one without trusting the load average alone.
"""

from __future__ import annotations

import contextlib
import os
import re
import subprocess
import sys

CPU_PCT = 50.0
RSS_GB = 1.0


def parse_ps(text: str, own: set[int]) -> list[dict]:
    """`ps -Axo pid=,ppid=,pcpu=,rss=,comm=` -> heavy processes not in `own`."""
    out = []
    for line in text.splitlines():
        parts = line.split(None, 4)
        if len(parts) < 5:
            continue
        try:
            pid, ppid, cpu, rss_kb = int(parts[0]), int(parts[1]), float(parts[2]), int(parts[3])
        except ValueError:
            continue
        if pid in own or ppid in own:
            continue
        rss_gb = rss_kb / 2**20
        if cpu > CPU_PCT or rss_gb > RSS_GB:
            out.append(
                {
                    "pid": pid,
                    "cpu_pct": cpu,
                    "rss_gb": round(rss_gb, 2),
                    "command": os.path.basename(parts[4].strip()),
                }
            )
    return sorted(out, key=lambda p: (-p["cpu_pct"], -p["rss_gb"]))


def parse_swap(text: str) -> float | None:
    """`sysctl vm.swapusage` -> MiB used (its M is 2^20 bytes; G is 1,024 M)."""
    m = re.search(r"used = ([\d.]+)([MG])", text)
    if not m:
        return None
    v = float(m.group(1))
    return round(v * 1024 if m.group(2) == "G" else v, 1)


def parse_cpuinfo(text: str) -> str | None:
    """Linux `/proc/cpuinfo` -> the first "model name" (None if there is none)."""
    for line in text.splitlines():
        key, sep, value = line.partition(":")
        if sep and key.strip() == "model name" and value.strip():
            return value.strip()
    return None


def cpu_model() -> str | None:
    """The CPU this ran on: Actions runners differ (one slow runner made day 5 of
    week run 48212054141 an outlier), so results name it."""
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        if sys.platform == "darwin":
            out = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=5,
            ).stdout.strip()
            return out or None
        with open("/proc/cpuinfo") as f:
            return parse_cpuinfo(f.read())
    return None


def machine_state() -> dict:
    s: dict = {"cpu_model": cpu_model()}
    with contextlib.suppress(OSError):
        s["load_avg"] = [round(x, 2) for x in os.getloadavg()]
    own = {os.getpid(), os.getppid()}
    try:
        ps = subprocess.run(
            ["ps", "-Axo", "pid=,ppid=,pcpu=,rss=,comm="],
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout
        s["heavy_processes"] = parse_ps(ps, own)
    except (OSError, subprocess.SubprocessError):
        s["heavy_processes"] = None
    if sys.platform == "darwin":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            sw = subprocess.run(
                ["sysctl", "vm.swapusage"], capture_output=True, text=True, timeout=5
            ).stdout
            s["swap_used_mb"] = parse_swap(sw)
    lock = os.path.expanduser("~/Projects/.bench-lock")
    with contextlib.suppress(OSError), open(lock) as f:
        s["bench_lock"] = f.read().strip()
    return s
