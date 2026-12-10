#!/usr/bin/env python3
"""Helper for scripts/md_write_profile.sh (Linux runners only).

mark DIR PID TIDS NAME
    Appends to DIR/marks.json the steady-clock time (CLOCK_MONOTONIC, the clock of
    the server's trace CSV) and, per sender thread, its CPU ticks and context
    switches from /proc.

summarize WORK OUT COMMIT PROFILER SERVER_CPUS CLIENT_CPUS SECS REPEAT
    Reads every run directory under WORK and writes one JSON:
    - record window (perf record): writes started, the sender threads' CPU over
      it, CPU per write, and perf's self-time shares by library and by symbol;
    - syscall window (perf trace -s, or strace -c): syscalls per write, by name.
    Writes in a window are counted from the server trace CSV: each (sender, pass)
    once, by its pass start time.
"""

from __future__ import annotations

import json
import os
import platform
import re
import sys
import time
from pathlib import Path


def proc_thread(pid: str, tid: str) -> dict:
    base = f"/proc/{pid}/task/{tid}"
    stat = Path(f"{base}/stat").read_text()
    fields = stat[stat.rindex(")") + 2 :].split()
    out = {"utime": int(fields[11]), "stime": int(fields[12])}
    for line in Path(f"{base}/status").read_text().splitlines():
        if line.startswith("voluntary_ctxt_switches"):
            out["vcsw"] = int(line.split()[1])
        elif line.startswith("nonvoluntary_ctxt_switches"):
            out["ncsw"] = int(line.split()[1])
    return out


def mark(d: str, pid: str, tids: str, name: str) -> None:
    p = Path(d) / "marks.json"
    marks = json.loads(p.read_text()) if p.exists() else {}
    marks[name] = {
        "t_ns": time.monotonic_ns(),
        "threads": {t: proc_thread(pid, t) for t in tids.split(",") if t},
    }
    p.write_text(json.dumps(marks))


def passes_in(csv: Path, t0: int, t1: int) -> tuple[int, int, int]:
    """(passes, writes started, pass CPU ns) of passes starting in [t0, t1)."""
    seen = set()
    passes = writes = cpu = 0
    lines = csv.read_text().splitlines()
    head = lines[0].split(",")
    ix = {k: i for i, k in enumerate(head)}
    for line in lines[1:]:
        f = line.split(",")
        t = int(f[ix["t_pass0_ns"]])
        key = (f[ix["sender"]], t)
        if t0 <= t < t1 and key not in seen:
            seen.add(key)
            passes += 1
            writes += int(f[ix["writes_started"]])
            if "cpu_pass_ns" in ix:
                cpu += int(f[ix["cpu_pass_ns"]])
    return passes, writes, cpu


def window(marks: dict, a: str, b: str, hz: int) -> dict:
    t0, t1 = marks[a]["t_ns"], marks[b]["t_ns"]
    cpu = vcsw = ncsw = 0
    for tid, s in marks[b]["threads"].items():
        s0 = marks[a]["threads"].get(tid)
        if not s0:
            continue
        cpu += (s["utime"] + s["stime"]) - (s0["utime"] + s0["stime"])
        vcsw += s["vcsw"] - s0["vcsw"]
        ncsw += s["ncsw"] - s0["ncsw"]
    return {
        "t0": t0,
        "t1": t1,
        "seconds": (t1 - t0) / 1e9,
        "thread_cpu_s": cpu / hz,
        "vcsw": vcsw,
        "ncsw": ncsw,
    }


PCT = re.compile(r"^\s+([\d.]+)%\s+(.*?)\s*$")


def perf_shares(path: Path, limit: int) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for line in path.read_text().splitlines():
        if line.startswith("#"):
            continue
        m = PCT.match(line)
        if m:
            cols = re.split(r"\s{2,}", m.group(2).strip())
            out.append(
                {
                    "pct": float(m.group(1)),
                    "dso": cols[0],
                    "sym": " ".join(cols[1:]) or None,
                }
            )
        if len(out) >= limit:
            break
    return out


THREAD = re.compile(r"^\s*(\S+) \((\d+)\), (\d+) events")
SYSROW = re.compile(r"^\s+([a-z_0-9]+)\s+(\d+)\s+(\d+)\s+([\d.]+)\s")
STRACE = re.compile(r"^\s*[\d.]+\s+[\d.]+\s+\d+\s+(\d+)\s+(?:\d+\s+)?([a-z_0-9]+)\s*$")


def syscalls(d: Path) -> dict:
    """{syscall: {"calls": n, "msec": total or None}} over the sender threads."""
    out: dict = {}
    p = d / "trace-s.txt"
    if p.exists():
        in_thread = False
        for line in p.read_text().splitlines():
            m = THREAD.match(line)
            if m:
                in_thread = m.group(1).startswith("md-send-")
                continue
            r = SYSROW.match(line)
            if in_thread and r:
                e = out.setdefault(r.group(1), {"calls": 0, "msec": 0.0})
                e["calls"] += int(r.group(2))
                e["msec"] += float(r.group(4))
        return out
    p = d / "strace-c.txt"
    if p.exists():
        for line in p.read_text().splitlines():
            r = STRACE.match(line)
            if r and r.group(2) != "total":
                out[r.group(2)] = {"calls": int(r.group(1)), "msec": None}
    return out


def summarize(
    work: str,
    out: str,
    commit: str,
    profiler: str,
    scpus: str,
    ccpus: str,
    secs: str,
    repeat: str,
) -> None:
    hz = os.sysconf("SC_CLK_TCK")
    info = Path("/proc/cpuinfo")
    cpu_model = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in (info.read_text().splitlines() if info.exists() else [])
            if ln.startswith("model name")
        ),
        None,
    )
    runs = []
    for name in sorted(os.listdir(work)):
        d = Path(work) / name
        marks = json.loads((d / "marks.json").read_text())
        fan = json.loads((d / "fanout.json").read_text())
        rec = window(marks, "rec0", "rec1", hz)
        p, w, c = passes_in(d / "server.csv", rec["t0"], rec["t1"])
        rec.update(passes=p, writes=w, pass_cpu_s=c / 1e9)
        rec["thread_cpu_per_write_us"] = round(rec["thread_cpu_s"] / w * 1e6, 3) if w else None
        rec["pass_cpu_per_write_us"] = round(c / w / 1e3, 3) if w else None
        sysw = window(marks, "rec1", "sys1", hz)
        p, w, c = passes_in(d / "server.csv", sysw["t0"], sysw["t1"])
        sysw.update(passes=p, writes=w, pass_cpu_s=c / 1e9)
        calls = syscalls(d)
        sysw["syscalls"] = calls
        sysw["syscalls_per_write"] = (
            {k: round(v["calls"] / w, 4) for k, v in calls.items()} if w else {}
        )
        for k in ("vcsw", "ncsw"):
            rec[f"{k}_per_write"] = round(rec[k] / rec["writes"], 4) if rec["writes"] else None
        runs.append(
            {
                "config": name.rsplit("-", 1)[0],
                "repeat": int(name.rsplit("-", 1)[1]),
                "client": fan.get("client"),
                "tids": (d / "tids").read_text().strip(),
                "record_window": rec,
                "syscall_window": sysw,
                "by_dso": perf_shares(d / "by-dso.txt", 15),
                "by_sym": perf_shares(d / "by-sym.txt", 40),
                "fanout": {
                    k: fan.get(k)
                    for k in (
                        "complete",
                        "unmatched",
                        "p50_us",
                        "p99_us",
                        "achieved_rate",
                    )
                },
            }
        )
    doc = {
        "_source": "scripts/md_write_profile.sh",
        "profiler": profiler,
        "server_cpus": scpus,
        "client_cpus": ccpus,
        "seconds": int(secs),
        "repeat": int(repeat),
        "commit": commit,
        "cpu_model": cpu_model,
        "kernel": platform.release(),
        "runs": runs,
    }
    Path(out).write_text(json.dumps(doc, indent=1))
    for r in runs:
        rw, sw = r["record_window"], r["syscall_window"]
        top = ", ".join(f"{s['dso']} {s['pct']:.1f}%" for s in r["by_dso"][:5])
        sc = ", ".join(
            f"{k} {v}"
            for k, v in sorted(sw["syscalls_per_write"].items(), key=lambda kv: -kv[1])[:5]
        )
        print(
            f"{r['config']}/{r['repeat']}: {rw['writes']} writes,"
            f" thread CPU/write {rw['thread_cpu_per_write_us']} us"
            f" (pass {rw['pass_cpu_per_write_us']}),"
            f" csw/write v {rw['vcsw_per_write']} n {rw['ncsw_per_write']}"
        )
        print(f"  dso: {top}")
        print(f"  syscalls/write: {sc}")
    print("wrote", out, len(runs), "runs")


if __name__ == "__main__":
    cmd, *args = sys.argv[1:]
    {"mark": mark, "summarize": summarize}[cmd](*args)
