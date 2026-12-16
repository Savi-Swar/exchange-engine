#!/usr/bin/env python3
"""Where one shard's gRPC tail goes at 50,000 orders/s: CPU and run-queue wait
per thread, for the server and loadgen, under each loadgen wait mode.

Linux runners only (/proc/<pid>/task/*/schedstat; taskset for pinned cells).
Each cell starts one exchange_server (--echo for echo cells) and one loadgen in
stream mode, both fresh, and samples every thread of both processes over a
window in the middle of the send: CPU time and time spent runnable but waiting
for a CPU (schedstat), and context switches. /proc/stat gives the machine's busy
cores over the same window. Cells run in a seeded random order, R repeats each.
With --perf, one more run per listed cell records `perf record -g` on both
processes over the window (its latencies are perturbed and not scored).

With --replicas N (N >= 3, unpinned cells only) each run starts a Raft group of
N replicas of the shard instead (replica i on PORT + i, binary port REPL_BPORT + i),
waits for a leader, and points loadgen at the leader ({BPORT} in the loadgen
args becomes the leader's binary port; {TRACE} becomes the run's client trace
file: with exchange_server --order-trace in the server args and loadgen --trace
{TRACE}, the row gets `order_trace`, scripts/order_trace_report.py's summary of
where each order's time went, hop by hop). Every row then records each replica's
threads (CPU and run-queue wait, role) and the client's, and the log check waits
for the replicas to converge, replays each replica's input and requires every
replica's event log to be identical.

    cd tools && uv run python ../scripts/e2e_profile.py --build ../build \\
        --input ../bench/flow_600k_8sym.bin --symbols 8 --repeat 3 --out /tmp/prof.json
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import shlex
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import numpy as np

PORT = 50611
BPORT = (
    50612  # "{BPORT}" in --base-args/--change-args/--*-loadgen-args becomes this port
)
# Replicated runs: replica i serves gRPC on PORT + i and binary on REPL_BPORT + i.
# The two ranges must not overlap (BPORT + i would be replica i + 1's gRPC port).
REPL_BPORT = 50711
# "{RTCP}" in a replicated arm's args becomes every replica's --raft-tcp address,
# replica i on REPL_TCP_PORT + i (exchange_server --raft-tcp, since 2026-12-16).
# Without it a server from 2026-12-16 on sends Raft over TCP on its gRPC port +
# 1000 (51611 + i here); "--raft-transport grpc" in an arm's args selects the
# Raft.Pipe stream, the default before.
REPL_TCP_PORT = 50911


def replica_ports(n: int) -> tuple[list[int], list[int]]:
    grpc_ports = [PORT + i for i in range(n)]
    bin_ports = [REPL_BPORT + i for i in range(n)]
    assert not set(grpc_ports) & set(bin_ports), "replica port ranges overlap"
    return grpc_ports, bin_ports


# (wait, server, rate, pinned)
CELLS = [
    ("spin", "engine", 50000, False),
    ("sleep", "engine", 50000, False),
    ("spin", "echo", 50000, False),
    ("sleep", "echo", 50000, False),
    ("spin", "engine", 25000, False),
    ("sleep", "engine", 25000, False),
    ("spin", "engine", 50000, True),
    ("sleep", "engine", 50000, True),
    ("sleep", "engine", 25000, True),
    (
        "sleep",
        "echo",
        50000,
        True,
    ),  # client-alone baseline, pinned like the engine cells
]


def cell_name(c: tuple) -> str:
    w, s, r, p = c
    return f"{w}-{s}-{r}" + ("-pinned" if p else "")


def cpus_split() -> tuple[str, str]:
    """Server on cpu 0 and its hyperthread siblings, loadgen on the rest."""
    sib = (
        Path("/sys/devices/system/cpu/cpu0/topology/thread_siblings_list")
        .read_text()
        .strip()
    )
    s: set[int] = set()
    for part in sib.split(","):
        a, _, b = part.partition("-")
        s.update(range(int(a), int(b or a) + 1))
    rest = [c for c in sorted(os.sched_getaffinity(0)) if c not in s]
    return sib, ",".join(map(str, rest))


def group_of(comm: str) -> str:
    return re.sub(r"[-_]?\d+$", "", comm) or comm


def threads(pid: int) -> dict[int, dict]:
    out = {}
    for t in Path(f"/proc/{pid}/task").iterdir():
        try:
            comm = (t / "comm").read_text().strip()
            run_ns, wait_ns, slices = map(int, (t / "schedstat").read_text().split())
            st = (t / "status").read_text()
            vol = int(
                re.search(r"^voluntary_ctxt_switches:\s+(\d+)", st, re.M).group(1)
            )
            inv = int(
                re.search(r"^nonvoluntary_ctxt_switches:\s+(\d+)", st, re.M).group(1)
            )
        except (OSError, AttributeError, ValueError):
            continue
        out[int(t.name)] = {
            "comm": comm,
            "run": run_ns,
            "wait": wait_ns,
            "vol": vol,
            "inv": inv,
        }
    return out


# Since 2026-12-16 (--syscalls): system calls counted per thread over the window
# by `perf stat` on the syscall-entry tracepoints of the replicas and loadgen.
SYSCALLS = (
    "sendto",
    "recvfrom",
    "sendmsg",
    "recvmsg",
    "write",
    "writev",
    "read",
    "futex",
    "poll",
    "epoll_wait",
    "fdatasync",
    "fsync",
)


def syscall_counts(text: str, where: dict[int, tuple[str, str]]) -> dict:
    """`perf stat -x, --per-thread` output -> {role: {thread group: {syscall: n}}}.

    `where` maps a thread id to (role, thread group); a line's first field is
    "<comm>-<tid>". Threads not in `where` go to role "other"."""
    out: dict = {}
    for ln in text.splitlines():
        f = ln.split(",")
        if len(f) < 4 or not f[1].strip().isdigit() or "sys_enter_" not in f[3]:
            continue
        m = re.match(r"^(.*)-(\d+)$", f[0].strip())
        if not m:
            continue
        role, group = where.get(int(m.group(2)), ("other", re.sub(r"[-_]?\d+$", "", m.group(1))))
        name = f[3].split("sys_enter_", 1)[1].strip()
        g = out.setdefault(role, {}).setdefault(group, {})
        g[name] = g.get(name, 0) + int(f[1])
    return out


def machine_busy() -> tuple[int, int]:
    f = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
    v = list(map(int, f))
    idle = v[3] + v[4]
    return sum(v) - idle, sum(v)


def delta(a: dict[int, dict], b: dict[int, dict], secs: float) -> dict:
    groups: dict[str, dict] = {}
    for tid, y in b.items():
        x = a.get(tid, {"run": 0, "wait": 0, "vol": 0, "inv": 0})
        g = groups.setdefault(
            group_of(y["comm"]),
            {"threads": 0, "cpu": 0.0, "runq_wait": 0.0, "vol": 0, "inv": 0},
        )
        g["threads"] += 1
        g["cpu"] += (y["run"] - x["run"]) / 1e9 / secs
        g["runq_wait"] += (y["wait"] - x["wait"]) / 1e9 / secs
        g["vol"] += y["vol"] - x["vol"]
        g["inv"] += y["inv"] - x["inv"]
    tot = {
        k: sum(g[k] for g in groups.values())
        for k in ("threads", "cpu", "runq_wait", "vol", "inv")
    }
    for g in [*groups.values(), tot]:
        g["cpu"] = round(g["cpu"], 4)
        g["runq_wait"] = round(g["runq_wait"], 4)
    return {"total": tot, "groups": dict(sorted(groups.items()))}


def wait_port(port: int) -> None:
    for _ in range(200):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise SystemExit(f"server did not listen on port {port}")


def info(port: int, timeout: float = 0.3):
    """Info from the server on port, or None (replicated runs only)."""
    import grpc
    from exchange_sdk.pb import exchange_pb2 as pb
    from exchange_sdk.pb import exchange_pb2_grpc as rpc

    try:
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            return rpc.ExchangeStub(ch).Info(pb.InfoRequest(), timeout=timeout)
    except grpc.RpcError:
        return None


def leader_of(n: int, timeout: float = 15.0) -> int:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        roles = [info(PORT + i) for i in range(n)]
        ls = [i for i, x in enumerate(roles) if x is not None and x.role == "leader"]
        if len(ls) == 1:
            return ls[0]
        time.sleep(0.05)
    raise SystemExit("no single leader")


def stderr_tails(d: Path, n: int) -> list[list[str]]:
    """The last lines each replica wrote to stderr (for hang reports)."""
    out = []
    for i in range(n):
        f = d / f"r{i}.err"  # run_replicated's replica stderr
        out.append(
            f.read_text(errors="replace").splitlines()[-6:] if f.exists() else []
        )
    return out


def wait_converged(n: int, timeout: float = 30.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        xs = [info(PORT + i) for i in range(n)]
        if all(x is not None for x in xs) and len({x.commit_index for x in xs}) == 1:
            time.sleep(
                0.5
            )  # applied entries reach the log files (flushed every 200 ms)
            return True
        time.sleep(0.05)
    return False


RAFT_FIELDS = (
    "role",
    "term",
    "leader_changes",
    "pre_vote_rounds",
    "dropped_ticks",
    "effective_timeout_ticks",
    "appends_received",
    "append_gap_max_us",
    "append_delay_max_us",
    # Since 2026-12-13 (after the binary-replicated A/B): what a replica applied and
    # holds, whether it took or installed a state image (an installed image makes
    # its logs a suffix), and its sender's failed Step calls and coalesced appends.
    "commit_index",
    "messages",
    "events",
    "snapshot_index",
    "snapshots_taken",
    "snapshots_installed",
    "snapshot_max_us",
    "snapshot_bytes",
    "step_failures",
    "appends_coalesced",
    # Since 2026-12-13 (the image-off-the-loop A/B): the loop's longest time on one
    # image, how far an image-thread image trailed, and which path made images.
    "image_loop_max_us",
    "image_lag_max",
    "image_on_loop",
    # The loop's longest single step (diagnostics, after the A/B's S3 miss).
    "image_flush_max_us",
    "image_compact_max_us",
    "snapshot_save_max_us",
    "log_rewrite_max_us",
    "log_append_max_us",
    "image_phase",
    # Since 2026-12-14 (files without replace): which way files take their names.
    "raft_rename_over",
    # Since 2026-12-14 (the loop's steps): AppendEntries built by the node and put
    # on the wire by the senders, and the entries in them.
    "appends_built",
    "entries_built",
    "appends_sent",
    "entries_sent",
    # Since 2026-12-14 (pipelined appends): which way the replica replicates, the
    # streams it opened to its peers and the answers its senders merged.
    "raft_pipeline",
    "pipe_opens",
    "answers_merged",
    "step_calls",
    # Since 2026-12-14 (the rewrite's parts, raft/rewrite_profile.h): what the log
    # rewrites wrote and how often their thread waited or lost the CPU. The parts'
    # times are in raft_stages (rewrite_close .. rewrite_open, rewrite_cpu).
    "rewrite_entries",
    "rewrite_bytes",
    "rewrite_voluntary_switches",
    "rewrite_involuntary_switches",
    # Since 2026-12-16 (--raft-tcp, DESIGN.md 17.7): connections opened and accepted.
    "raft_tcp_connects",
    "raft_tcp_accepted",
)


class MemSampler:
    """The machine's MemAvailable (/proc/meminfo, kB), read every `every` s on a
    thread while a run's load generator runs: the lowest seen, and how many reads.
    None on a machine without /proc."""

    def __init__(self, every: float = 0.25):
        self.every, self.min_kb, self.total_kb, self.samples = every, None, None, 0
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    @staticmethod
    def read() -> tuple[int, int] | None:
        try:
            lines = Path("/proc/meminfo").read_text().splitlines()
            info = dict(ln.split(":", 1) for ln in lines if ":" in ln)
            avail = int(info["MemAvailable"].split()[0])
            return avail, int(info["MemTotal"].split()[0])
        except (OSError, KeyError, ValueError):
            return None

    def _loop(self) -> None:
        while True:
            r = self.read()
            if r is not None:
                avail, self.total_kb = r
                self.min_kb = avail if self.min_kb is None else min(self.min_kb, avail)
                self.samples += 1
            if self._stop.wait(self.every):
                return

    def start(self) -> MemSampler:
        self._t.start()
        return self

    def stop(self) -> dict:
        self._stop.set()
        self._t.join()
        return {
            "mem_available_min_kb": self.min_kb,
            "mem_total_kb": self.total_kb,
            "mem_samples": self.samples,
        }


# /proc/stat's per-CPU fields, in its order (jiffies since boot).
CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


def cpu_stat() -> dict[str, list[int]] | None:
    """/proc/stat's "cpu" (all CPUs) and "cpuN" lines: the CPU_FIELDS counters.
    None on a machine without /proc."""
    try:
        lines = Path("/proc/stat").read_text().splitlines()
    except OSError:
        return None
    out = {}
    for ln in lines:
        if not ln.startswith("cpu"):
            continue
        f = ln.split()
        out[f[0]] = [int(x) for x in f[1 : 1 + len(CPU_FIELDS)]]
    return out


def dirty_writeback(text: str | None = None) -> tuple[int, int] | None:
    """/proc/meminfo's Dirty and Writeback in kB, or None."""
    try:
        text = Path("/proc/meminfo").read_text() if text is None else text
        f = dict(ln.split(":", 1) for ln in text.splitlines() if ":" in ln)
        return int(f["Dirty"].split()[0]), int(f["Writeback"].split()[0])
    except (OSError, KeyError, ValueError):
        return None


class CpuSampler:
    """/proc/stat read every `every` s on a thread through a run's window, each read
    stamped with time.monotonic_ns() (CLOCK_MONOTONIC, the clock of loadgen's
    --trace times on Linux). Steal is time the hypervisor ran something else while
    this guest wanted the CPU: machine_busy() counts it as busy, this splits it out."""

    def __init__(self, every: float = 0.1):
        self.every = every
        self.samples: list[tuple[int, dict[str, list[int]]]] = []
        # /proc/meminfo's Dirty and Writeback (kB) at each read: page cache waiting
        # for and under writeback, to tie a stall to the kernel flushing file writes.
        self.mem: list[tuple[int, int] | None] = []
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    def _read(self) -> None:
        st = cpu_stat()
        if st is not None:
            self.samples.append((time.monotonic_ns(), st))
            self.mem.append(dirty_writeback())

    def _loop(self) -> None:
        while True:
            self._read()
            if self._stop.wait(self.every):
                return

    def start(self) -> CpuSampler:
        self._t.start()
        return self

    def stop(self) -> list[tuple[int, dict[str, list[int]]]]:
        self._stop.set()
        self._t.join()
        self._read()
        return self.samples


def cpu_shares(a: list[int], b: list[int]) -> dict[str, float]:
    """Each CPU_FIELDS counter's share of the time between two reads of one line."""
    d = [y - x for x, y in zip(a, b, strict=True)]
    tot = sum(d)
    return {k: (v / tot if tot > 0 else 0.0) for k, v in zip(CPU_FIELDS, d, strict=True)}


def cpu_breakdown(samples: list[tuple[int, dict[str, list[int]]]]) -> dict | None:
    """The window's CPU time by kind, first read to last: the machine's in cores
    ("busy" = user+nice+system+irq+softirq, steal apart) and each CPU's as shares."""
    if len(samples) < 2:
        return None
    (_, a), (_, b) = samples[0], samples[-1]
    names = sorted((k for k in b if k != "cpu" and k in a), key=lambda k: int(k[3:]))
    ncpu = len(names)

    def kinds(sh: dict[str, float], scale: float) -> dict[str, float]:
        busy = sh["user"] + sh["nice"] + sh["system"] + sh["irq"] + sh["softirq"]
        return {
            **{k: round(v * scale, 4) for k, v in sh.items()},
            "busy": round(busy * scale, 4),
        }

    return {
        "cores": kinds(cpu_shares(a["cpu"], b["cpu"]), ncpu),
        "per_cpu": [{"cpu": int(k[3:]), **kinds(cpu_shares(a[k], b[k]), 1.0)} for k in names],
        "samples": len(samples),
        "every_s": round((samples[-1][0] - samples[0][0]) / 1e9 / (len(samples) - 1), 4),
    }


def rank(x: np.ndarray) -> np.ndarray:
    """Average ranks (ties share their mean rank)."""
    import numpy as np  # only for these summaries (the order trace's too)

    order = np.argsort(x, kind="stable")
    r = np.empty(len(x), float)
    xs = x[order]
    i = 0
    while i < len(x):
        j = i
        while j + 1 < len(x) and xs[j + 1] == xs[i]:
            j += 1
        r[order[i : j + 1]] = (i + j) / 2.0
        i = j + 1
    return r


def spearman(x: np.ndarray, y: np.ndarray) -> float | None:
    import numpy as np

    if len(x) < 3:
        return None
    rx, ry = rank(np.asarray(x, float)), rank(np.asarray(y, float))
    if rx.std() == 0 or ry.std() == 0:
        return None
    return round(float(np.corrcoef(rx, ry)[0, 1]), 4)


STEAL_BIN_CORES = 0.05  # an interval "with steal": at least this many cores stolen


GAP_BIN_US = 100  # a clock_gap gap this long or longer marks an interval / an order
STALL_US = 1000  # an interval whose slowest order took this long or longer is a stall
IMAGE_FIELDS = ("snapshots_taken", "rewrite_entries")


class ImagePoller:
    """Each replica's image and log-rewrite counters (Info) every `every` s on a
    thread, one channel per replica kept open, each read stamped with
    time.monotonic_ns(): when an image or a rewrite finished, within one poll."""

    def __init__(self, ports: list[int], every: float = 0.1):
        self.ports, self.every = ports, every
        self.polls: list[tuple[int, list[tuple[int, ...] | None]]] = []
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, daemon=True)

    def _loop(self) -> None:
        import grpc
        from exchange_sdk.pb import exchange_pb2 as pb
        from exchange_sdk.pb import exchange_pb2_grpc as rpc

        chans = [grpc.insecure_channel(f"127.0.0.1:{p}") for p in self.ports]
        stubs = [rpc.ExchangeStub(c) for c in chans]
        try:
            while True:
                row = []
                for st in stubs:
                    try:
                        x = st.Info(pb.InfoRequest(), timeout=0.3)
                        row.append(tuple(getattr(x, k) for k in IMAGE_FIELDS))
                    except grpc.RpcError:
                        row.append(None)
                self.polls.append((time.monotonic_ns(), row))
                if self._stop.wait(self.every):
                    return
        finally:
            for c in chans:
                c.close()

    def start(self) -> ImagePoller:
        self._t.start()
        return self

    def stop(self) -> list[tuple[int, list[tuple[int, ...] | None]]]:
        self._stop.set()
        self._t.join()
        return self.polls


def image_events(polls, lead: int) -> list[dict]:
    """From ImagePoller's reads: each image or rewrite a replica finished between two
    reads, as {"t0", "t1" (the reads' ns), "replica", "role", "kind"}."""
    out = []
    for (ta, ra), (tb, rb) in zip(polls, polls[1:], strict=False):
        for i, (x, y) in enumerate(zip(ra, rb, strict=True)):
            if x is None or y is None:
                continue
            for k, kind in enumerate(("image", "rewrite")):
                if y[k] > x[k]:
                    role = "leader" if i == lead else "follower"
                    out.append({"t0": ta, "t1": tb, "replica": i, "role": role, "kind": kind})
    return out


def read_gaps(path: Path):
    """scripts/clock_gap.c's output: (start_ns, len_ns, switched) arrays and its
    trailer ({"reads", "cpu", "threshold_ns"}), or None if it wrote nothing."""
    import numpy as np

    if not path.exists():
        return None
    rows, meta = [], {}
    for ln in path.read_text().splitlines():
        if ln.startswith("#"):
            f = ln[1:].split()
            meta = {f[i]: int(f[i + 1]) for i in range(0, len(f) - 1, 2)}
        elif ln:
            rows.append([int(x) for x in ln.split(",")])
    a = np.array(rows, np.int64).reshape(-1, 3)
    return a[:, 0], a[:, 1], a[:, 2].astype(bool), meta


def overlaps(sent, got, gs, ge) -> np.ndarray:
    """Per order: does [sent, got) overlap any gap [gs, ge)? Gaps from one thread
    are disjoint and in order, so their ends are sorted too."""
    import numpy as np

    if len(gs) == 0:
        return np.zeros(len(sent), bool)
    i = np.searchsorted(ge, sent, side="right")
    ok = i < len(gs)
    out = np.zeros(len(sent), bool)
    out[ok] = gs[i[ok]] < got[ok]
    return out


def gap_summary(gaps, t0: int, t1: int, sent, got, rtt, p99: float) -> dict:
    """The probe's gaps inside the window: how many and how long, split by whether
    the guest scheduler switched the probe out, and whether the window's slow
    orders overlap a long unswitched gap more often than all orders do."""
    import numpy as np

    gs, gl, gsw, meta = gaps
    k = (gs >= t0) & (gs < t1)
    gs, gl, gsw = gs[k], gl[k], gsw[k]
    ge = gs + gl
    secs = (t1 - t0) / 1e9
    edges = [50, 100, 200, 500, 1000, 5000]

    def hist(x):
        us = x / 1e3
        return {
            f"{lo}-{hi}us" if hi else f"{lo}us+": int(((us >= lo) & (us < (hi or np.inf))).sum())
            for lo, hi in zip(edges, [*edges[1:], None], strict=True)
        }

    tail = rtt >= p99
    out = {k: meta.get(k) for k in ("cpu", "reads", "threshold_ns")}
    for name, m in (("switched", gsw), ("unswitched", ~gsw)):
        long_ = m & (gl >= GAP_BIN_US * 1000)
        ov = overlaps(sent, got, gs[long_], ge[long_])
        out[name] = {
            "gaps": int(m.sum()),
            "time_share": round(float(gl[m].sum()) / 1e9 / secs, 5),
            "max_us": round(float(gl[m].max()) / 1e3, 1) if m.any() else None,
            "by_length": hist(gl[m]),
            f"share_of_orders_overlapping_{GAP_BIN_US}us": round(float(ov.mean()), 4),
            f"share_of_tail_overlapping_{GAP_BIN_US}us": round(float(ov[tail].mean()), 4)
            if tail.any()
            else None,
        }
    return out


def writeback_summary(rows: list[dict]) -> dict:
    """Stall intervals against the page cache's writeback: the share of stall
    intervals with pages under writeback at either end against the share of all
    intervals, the mean Dirty in each, and the rank correlation of each
    interval's writeback with its p99."""
    import numpy as np

    have = [x for x in rows if "writeback_kb_max" in x]
    if not have:
        return {}
    st = [x for x in have if (x["max_us"] or 0) >= STALL_US]
    full = [x for x in have if x["orders"] >= 100]

    def share(xs):
        return round(sum(1 for x in xs if x["writeback_kb_max"] > 0) / len(xs), 4) if xs else None

    def mean_dirty(xs):
        return round(float(np.mean([x["dirty_kb"] for x in xs])), 1) if xs else None

    return {
        "intervals": len(have),
        "stall_intervals": len(st),
        "share_of_intervals_with_writeback": share(have),
        "share_of_stall_intervals_with_writeback": share(st),
        "dirty_kb_mean": mean_dirty(have),
        "dirty_kb_mean_in_stalls": mean_dirty(st),
        "writeback_kb_max": max(x["writeback_kb_max"] for x in have),
        "spearman_writeback_p99": spearman(
            np.array([x["writeback_kb_max"] for x in full]), np.array([x["p99_us"] for x in full])
        ),
        "spearman_dirty_p99": spearman(
            np.array([x["dirty_kb"] for x in full]), np.array([x["p99_us"] for x in full])
        ),
    }


def image_summary(rows: list[dict]) -> dict:
    """Stall intervals (slowest order >= STALL_US) against the images and rewrites
    that finished in them or in the interval on either side (an image takes tens
    of ms and is seen at the next poll, so one that stalls interval i finishes in
    i or i + 1): how many stalls had one, by replica role, against the share of
    all intervals that had one. And the other way: how many images had a stall
    in their interval or the one before."""

    def near(i: int) -> list[dict]:
        return [e for j in (i - 1, i, i + 1) if 0 <= j < len(rows) for e in rows[j]["images"]]

    def stalled(i: int) -> bool:
        return (rows[i]["max_us"] or 0) >= STALL_US

    stalls = [i for i in range(len(rows)) if stalled(i)]
    with_any = [i for i in range(len(rows)) if near(i)]
    imaged = [i for i, x in enumerate(rows) if any(e["kind"] == "image" for e in x["images"])]
    stall_or_before = [i for i in range(len(rows)) if stalled(i) or (i > 0 and stalled(i - 1))]
    by = {}
    for i in stalls:
        kinds = {(e["kind"], e["role"]) for e in near(i)}
        key = ",".join(sorted(f"{k}:{r}" for k, r in kinds)) or "none"
        by[key] = by.get(key, 0) + 1
    tail = sum(x["over_p99"] for x in rows)
    return {
        "stall_us": STALL_US,
        "stall_intervals": len(stalls),
        "stall_intervals_near_image_or_rewrite": sum(1 for i in stalls if near(i)),
        "stall_intervals_by_event": by,
        "share_of_intervals_near_image_or_rewrite": round(len(with_any) / len(rows), 4),
        "share_of_tail_in_stall_intervals": round(
            sum(rows[i]["over_p99"] for i in stalls) / tail, 4
        )
        if tail
        else None,
        "stall_offsets_ms": [rows[i]["t_ms"] for i in stalls],
        "image_intervals": len(imaged),
        "image_intervals_with_stall": sum(
            1 for i in imaged if stalled(i) or (i > 0 and stalled(i - 1))
        ),
        "share_of_intervals_with_stall_or_stall_before": round(
            len(stall_or_before) / len(rows), 4
        ),
        "events": sum(len(x["images"]) for x in rows),
    }


def cpu_timeline(
    samples: list[tuple[int, dict[str, list[int]]]],
    sent,
    got,
    gaps=None,
    images=None,
    ids=None,
    mem=None,
) -> dict | None:
    """The window cut at the sampler's reads: per interval, cores stolen and cores
    busy, and the RTT of the orders sent in it (client trace times, ns). Then
    whether the slow orders came when steal was high: the rank correlation of
    each interval's steal with its p99, and the share of the orders at or over
    the window's p99 sent in intervals with steal against the share of all
    orders sent in them. Each interval also has each CPU's busy share (steal
    apart) and the busiest CPU's, with that one's rank correlation to p99."""
    import numpy as np  # only for these summaries (the order trace's too)

    if len(samples) < 2:
        return None
    names = [k for k in samples[0][1] if k != "cpu"]
    ncpu = len(names)
    sent, got = np.asarray(sent, np.int64), np.asarray(got, np.int64)
    t0, t1 = samples[0][0], samples[-1][0]
    keep = (sent >= t0) & (sent < t1) & (got > sent)
    sent, got = sent[keep], got[keep]
    if ids is not None:
        ids = (np.asarray(ids[0])[keep], np.asarray(ids[1])[keep])
    rtt = (got - sent) / 1e3
    if len(rtt) == 0:
        return None
    p99 = float(np.percentile(rtt, 99))
    edges = np.array([t for t, _ in samples], np.int64)
    which = np.searchsorted(edges, sent, side="right") - 1
    if gaps is not None:
        gwhich = np.searchsorted(edges, gaps[0], side="right") - 1
        gnosw = ~gaps[2]
    rows = []
    for i in range(len(samples) - 1):
        (_, a), (_, b) = samples[i], samples[i + 1]
        sh = cpu_shares(a["cpu"], b["cpu"])
        busy = sh["user"] + sh["nice"] + sh["system"] + sh["irq"] + sh["softirq"]
        each = [cpu_shares(a[k], b[k]) for k in names]
        per = [x["steal"] for x in each]
        busy_per = [
            x["user"] + x["nice"] + x["system"] + x["irq"] + x["softirq"] for x in each
        ]
        r = rtt[which == i]
        rows.append(
            {
                "t_ms": round((samples[i][0] - t0) / 1e6, 1),
                "steal_cores": round(sh["steal"] * ncpu, 4),
                "steal_max_cpu": round(max(per), 4),
                "busy_cores": round(busy * ncpu, 4),
                "busy_per_cpu": [round(x, 3) for x in busy_per],
                "busy_max_cpu": round(max(busy_per), 4),
                "orders": int(len(r)),
                "p50_us": round(float(np.percentile(r, 50)), 1) if len(r) else None,
                "p99_us": round(float(np.percentile(r, 99)), 1) if len(r) else None,
                "max_us": round(float(r.max()), 1) if len(r) else None,
                "over_p99": int((r >= p99).sum()),
            }
        )
        if mem is not None and mem[i] is not None and mem[i + 1] is not None:
            rows[-1]["dirty_kb"] = mem[i + 1][0]
            rows[-1]["writeback_kb_max"] = max(mem[i][1], mem[i + 1][1])
        if ids is not None and len(r) and r.max() >= STALL_US:
            # The interval's three slowest orders, by (symbol, per-symbol seq): the
            # same orders stalling in every run would point at the input.
            sel = np.flatnonzero(which == i)
            top = sel[np.argsort(rtt[sel])[::-1][:3]]
            rows[-1]["slowest"] = [
                {"sym": int(ids[0][j]), "seq": int(ids[1][j]), "rtt_us": round(float(rtt[j]), 1)}
                for j in top
            ]
        if images is not None:
            lo, hi = samples[i][0], samples[i + 1][0]
            rows[-1]["images"] = [
                {k: e[k] for k in ("replica", "role", "kind")}
                for e in images
                if e["t1"] > lo and e["t0"] < hi
            ]
        if gaps is not None:
            g = gwhich == i
            rows[-1]["gap_us"] = round(float(gaps[1][g].sum()) / 1e3, 1)
            rows[-1]["gap_unswitched_us"] = round(float(gaps[1][g & gnosw].sum()) / 1e3, 1)
            rows[-1]["gap_unswitched_max_us"] = (
                round(float(gaps[1][g & gnosw].max()) / 1e3, 1) if (g & gnosw).any() else 0.0
            )
    full = [x for x in rows if x["orders"] >= 100]
    steal = np.array([x["steal_cores"] for x in full])
    with_steal = [x for x in rows if x["steal_cores"] >= STEAL_BIN_CORES]
    n_all = sum(x["orders"] for x in rows)
    n_tail = sum(x["over_p99"] for x in rows)
    out = {
        "intervals": rows,
        "orders": n_all,
        "rtt_p99_us": round(p99, 1),
        "steal_cores_mean": round(float(np.mean([x["steal_cores"] for x in rows])), 4),
        "steal_cores_max": round(max(x["steal_cores"] for x in rows), 4),
        "spearman_steal_p99": spearman(steal, np.array([x["p99_us"] for x in full])),
        "spearman_busy_p99": spearman(
            np.array([x["busy_cores"] for x in full]), np.array([x["p99_us"] for x in full])
        ),
        "spearman_busy_max_cpu_p99": spearman(
            np.array([x["busy_max_cpu"] for x in full]), np.array([x["p99_us"] for x in full])
        ),
        "intervals_with_steal": len(with_steal),
        "steal_bin_cores": STEAL_BIN_CORES,
        "share_of_orders_in_steal_intervals": round(
            sum(x["orders"] for x in with_steal) / n_all, 4
        ),
        "share_of_tail_in_steal_intervals": round(
            sum(x["over_p99"] for x in with_steal) / n_tail, 4
        )
        if n_tail
        else None,
    }
    if images is not None:
        out["images"] = image_summary(rows)
    if mem is not None:
        out["writeback"] = writeback_summary(rows)
    if gaps is not None:
        out["clock_gap"] = gap_summary(gaps, t0, t1, sent, got, rtt, p99)
        out["spearman_gap_unswitched_p99"] = spearman(
            np.array([x["gap_unswitched_us"] for x in full]), np.array([x["p99_us"] for x in full])
        )
        out["spearman_gap_p99"] = spearman(
            np.array([x["gap_us"] for x in full]), np.array([x["p99_us"] for x in full])
        )
    return out


def client_trace_times(path: Path):
    """loadgen --trace's (sent, got, (sym, seq)) per order after its warmup, or None."""
    if not path.exists():
        return None
    import order_trace_report as otr

    c, head = otr.read(path, otr.CLIENT_MAGIC, otr.CLIENT_DT)
    c = c[c["seq"] >= head[3]]
    return c["sent"], c["got"], (c["sym"], c["seq"])


def fs_type(path: Path, mounts: str | None = None) -> str | None:
    """The filesystem type /proc/mounts gives for the mount holding `path` (the
    longest mount point that is a prefix of it), or None without /proc."""
    if mounts is None:
        try:
            mounts = Path("/proc/mounts").read_text()
        except OSError:
            return None
    p = str(Path(path).resolve())
    best, kind = "", None
    for ln in mounts.splitlines():
        f = ln.split()
        if len(f) < 3:
            continue
        mp = f[1]
        inside = p == mp or p.startswith(mp.rstrip("/") + "/")
        if inside and len(mp) >= len(best):
            best, kind = mp, f[2]
    return kind


def vm_hwm_kb(pid: int) -> int | None:
    """Peak resident memory of a process (Linux /proc), or None elsewhere."""
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def raft_info(n: int) -> list[dict | None]:
    """Each replica's Raft counters (since its start; append delay is same-host only)."""
    out = []
    for i in range(n):
        x = info(PORT + i, timeout=1.0)
        if x is None:
            out.append(None)
            continue
        d = {k: getattr(x, k) for k in RAFT_FIELDS}
        # Since 2026-12-14: the loop's time per step (raft/stage_stats.h), since
        # the replica's start; a run's share is raft_after minus raft_before.
        d["raft_stages"] = {
            s.name: {"count": s.count, "sum_ns": s.sum_ns, "hist": list(s.hist)}
            for s in x.raft_stages
        }
        out.append(d)
    return out


def elections(before: list[dict | None], after: list[dict | None]) -> int | None:
    """Term advance over the run (the highest term any replica saw), or None if a
    replica did not answer Info at either end."""
    if any(x is None for x in before + after):
        return None
    return max(x["term"] for x in after) - max(x["term"] for x in before)


def run_replicated(
    a: argparse.Namespace,
    c: tuple,
    work: Path,
    arm: str,
    server_bin: Path,
    extra_args: str,
    perf: bool = False,
) -> dict:
    wait, server, rate, pinned = c
    n = a.replicas
    d = Path(tempfile.mkdtemp(dir=work))
    gports, bports = replica_ports(n)
    addrs = ",".join(f"127.0.0.1:{p}" for p in gports)
    procs, scmds = [], []
    for i in range(n):
        (d / f"r{i}").mkdir()
        scmd = [
            str(server_bin),
            "--port",
            str(PORT + i),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            str(a.symbols),
            "--log-dir",
            str(d / f"r{i}"),
            "--replicas",
            addrs,
            "--replica-id",
            str(i),
            *shlex.split(
                extra_args.replace("{BPORT}", str(bports[i])).replace(
                    "{RTCP}", ",".join(f"127.0.0.1:{REPL_TCP_PORT + j}" for j in range(n))
                )
            ),
        ]
        scmds.append(scmd)
        procs.append(subprocess.Popen(scmd, stderr=(d / f"r{i}.err").open("wb")))
    try:
        for i in range(n):
            wait_port(PORT + i)
        lead = leader_of(n)
        raft_before = raft_info(n)
        # {TRACE}: the client half of the order trace (loadgen --trace {TRACE}).
        extra = shlex.split(
            (a.base_loadgen_args if arm == "base" else a.change_loadgen_args)
            .replace("{BPORT}", str(bports[lead]))
            .replace("{TRACE}", str(d / "lg-trace.bin"))
        )
        defaults = {"--targets": f"127.0.0.1:{PORT + lead}", "--mode": "stream"}
        for k in [k for k in defaults if k in extra]:
            del defaults[k]
        lcmd = [
            str(a.build / "src/server/loadgen"),
            *[x for kv in defaults.items() for x in kv],
            *extra,
            "--input",
            str(a.input),
            "--rate",
            str(rate),
            "--warmup",
            str(a.warmup),
            "--wait",
            wait,
            "--json",
            str(d / "lg.json"),
        ]
        lg = subprocess.Popen(lcmd, stderr=subprocess.PIPE, text=True)
        mem = MemSampler().start()
        err: list[str] = []
        reader = threading.Thread(target=lambda: err.append(lg.stderr.read()))
        reader.start()
        time.sleep(a.window_start)
        ra, la, ma = [threads(p.pid) for p in procs], threads(lg.pid), machine_busy()
        cpus = CpuSampler(a.cpu_sample_ms / 1000.0).start()
        poller = (
            ImagePoller([PORT + i for i in range(n)], a.image_poll_ms / 1000.0).start()
            if a.image_poll_ms > 0
            else None
        )
        probe = None
        if a.clock_gap_bin and arm in a.clock_gap_arms.split(","):
            # One spinning thread pinned to one CPU for the window: it takes that
            # CPU's share from the group, so it runs in one arm only.
            probe_cpu = a.clock_gap_cpu if a.clock_gap_cpu >= 0 else (os.cpu_count() or 1) - 1
            probe = subprocess.Popen(
                [
                    str(a.clock_gap_bin),
                    str(probe_cpu),
                    str(a.window + 0.5),
                    str(d / "gaps.csv"),
                    str(int(a.clock_gap_us * 1000)),
                ]
            )
        t0 = time.monotonic()
        if perf:
            # The whole machine (every replica, loadgen, the kernel's softirq work),
            # with call stacks: split afterwards by process, thread and library, and
            # kernel time by syscall (scripts/perf_kernel_split.py).
            subprocess.run(
                [
                    "sudo",
                    "perf",
                    "record",
                    "-q",
                    "-a",
                    "-g",
                    "-F",
                    "999",
                    "-o",
                    str(d / "perf.data"),
                    "--",
                    "sleep",
                    str(a.window),
                ],
                stderr=subprocess.DEVNULL,
            )
        elif a.syscalls:
            pids = [p.pid for p in procs] + [lg.pid]
            subprocess.run(
                [
                    "sudo",
                    "perf",
                    "stat",
                    "-x,",
                    "--per-thread",
                    "-p",
                    ",".join(map(str, pids)),
                    "-o",
                    str(d / "syscalls.csv"),
                    "-e",
                    ",".join(f"syscalls:sys_enter_{x}" for x in SYSCALLS),
                    "--",
                    "sleep",
                    str(a.window),
                ],
                stderr=subprocess.DEVNULL,
                check=False,
            )
        else:
            time.sleep(a.window)
        cpu_samples = cpus.stop()
        cpu_mem = cpus.mem
        polls = poller.stop() if poller is not None else None
        rb, lb, mb = [threads(p.pid) for p in procs], threads(lg.pid), machine_busy()
        secs = time.monotonic() - t0
        try:
            rc = lg.wait(timeout=a.loadgen_timeout)
        except subprocess.TimeoutExpired:
            # A hang, not a slow run: say where, with what each replica last said.
            lg.kill()
            lg.wait()
            reader.join()
            raise SystemExit(
                f"HANG phase=loadgen arm={arm} cell={cell_name(c)}: loadgen still running after "
                f"{a.loadgen_timeout:.0f} s; raft {raft_info(n)}; stderr {stderr_tails(d, n)}; "
                f"loadgen stderr {''.join(err)[-500:]}"
            ) from None
        reader.join()
        memory = mem.stop()
        if rc not in (0, 1):
            raise SystemExit(f"loadgen failed: {''.join(err)}")
        lj = json.loads((d / "lg.json").read_text())
        lead_after = leader_of(n)
        raft_after = raft_info(n)
        converged = wait_converged(n)
        raft_converged = raft_info(n)  # after commit indexes agree (diagnostic)
        vmhwm = [vm_hwm_kb(p.pid) for p in procs]  # peak resident memory per replica
    finally:
        for p in procs:
            p.terminate()
        hung = []
        for i, p in enumerate(procs):
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                hung.append(i)
                p.kill()
                p.wait()
        if hung:
            # SIGTERM ignored for 30 s: a shutdown that does not finish is a finding.
            print(
                f"HANG phase=shutdown arm={arm} cell={cell_name(c)}: replicas {hung} still up 30 s "
                f"after SIGTERM (killed); stderr {stderr_tails(d, n)}",
                flush=True,
            )
    # The order trace (exchange_server --order-trace plus loadgen --trace {TRACE}):
    # each replica wrote it at SIGTERM. Summarized here and the files deleted (each
    # is tens of MB, and the run directory lives until the whole job ends).
    order_trace = None
    timeline = None
    gaps = None
    if probe is not None:
        probe.wait(timeout=60)
        gaps = read_gaps(d / "gaps.csv")
    ct = client_trace_times(d / "lg-trace.bin")
    if ct is not None:
        images = image_events(polls, lead) if polls is not None else None
        timeline = cpu_timeline(
            cpu_samples, ct[0], ct[1], gaps=gaps, images=images, ids=ct[2], mem=cpu_mem
        )
    tfiles = [d / f"r{i}" / "order-trace.bin" for i in range(n)]
    if (d / "lg-trace.bin").exists() and all(f.exists() for f in tfiles):
        import order_trace_report

        order_trace = order_trace_report.report(d / "lg-trace.bin", tfiles)
        order_trace["worst"] = order_trace["worst"][:5]
    for f in [d / "lg-trace.bin", *tfiles]:
        f.unlink(missing_ok=True)
    ncpu = os.cpu_count() or 1
    reps = [
        {
            "replica": i,
            "role": "leader" if i == lead else "follower",
            **delta(ra[i], rb[i], secs),
        }
        for i in range(n)
    ]
    tot = {
        k: round(sum(r["total"][k] for r in reps), 4)
        for k in ("threads", "cpu", "runq_wait")
    }
    row = {
        "cell": cell_name(c),
        "arm": arm,
        "wait": wait,
        "server": server,
        "rate": rate,
        "pinned": pinned,
        "perf": perf,
        "replicas": n,
        "leader": lead,
        "leader_after": lead_after,
        # Raft counters before loadgen started and after it finished, per replica:
        # a term change or leader change in between means the run saw an election.
        "raft_before": raft_before,
        "raft_after": raft_after,
        "elections_during_run": elections(raft_before, raft_after),
        "window_s": round(secs, 3),
        "machine_busy_cores": round((mb[0] - ma[0]) / max(1, mb[1] - ma[1]) * ncpu, 3),
        # Since 2026-12-16: the window's CPU time by kind, steal apart (machine_busy_cores
        # above counts steal as busy), and, with loadgen --trace {TRACE}, per sampler
        # interval the steal and the RTT of the orders sent in it.
        "cpu_breakdown": cpu_breakdown(cpu_samples),
        "cpu_timeline": timeline,
        "server_threads": reps[lead],  # the leader's, as in unreplicated rows
        "replica_threads": reps,
        "replicas_total": tot,
        "loadgen_threads": delta(la, lb, secs),
        "loadgen": lj,
        "loadgen_args": lcmd[1:],
        "server_args": scmds[lead][1:],
        "converged": converged,
        "raft_converged": raft_converged,
        "shutdown_hung": hung,  # replicas still up 30 s after SIGTERM (then killed)
        "replicas_vmhwm_kb": vmhwm,
        # Since 2026-12-14: the machine's lowest MemAvailable while loadgen ran.
        **memory,
    }
    if order_trace is not None:
        row["order_trace"] = order_trace  # since 2026-12-16 (scripts/order_trace_report.py)
    if a.syscalls and not perf:
        where = {}
        for i, p in enumerate(procs):
            for tid, t in rb[i].items():
                where[tid] = ("leader" if i == lead else "follower", re.sub(r"[-_]?\d+$", "", t["comm"]))
        for tid, t in lb.items():
            where[tid] = ("loadgen", re.sub(r"[-_]?\d+$", "", t["comm"]))
        try:
            text = (d / "syscalls.csv").read_text()
        except OSError:
            text = ""
        counts = syscall_counts(text, where)
        row["syscalls"] = {"window_s": a.window, "counts": counts}
        if not counts:
            row["syscalls"]["raw"] = text[:20000]  # nothing parsed: keep what perf wrote
    if perf:
        # Share of all samples on the machine by process, thread and library
        # (leaf frames; [kernel.kallsyms] is the kernel working for that thread).
        p = subprocess.run(
            [
                "sudo",
                "perf",
                "report",
                "-i",
                str(d / "perf.data"),
                "--stdio",
                "--no-children",
                "--sort",
                "pid,comm,dso",
                "--percent-limit",
                "0.2",
            ],
            capture_output=True,
            text=True,
        )
        row["perf_report"] = {
            "by_pid_comm_dso": [
                ln for ln in p.stdout.splitlines() if ln.strip() and not ln.startswith("#")
            ],
            "pids": {
                str(procs[i].pid): f"replica {i} ({'leader' if i == lead else 'follower'})"
                for i in range(n)
            }
            | {str(lg.pid): "loadgen"},
        }
        import perf_kernel_split

        ps = subprocess.run(
            ["sudo", "perf", "script", "-F", "pid,tid,comm,ip,sym,dso", "-i", str(d / "perf.data")],
            capture_output=True,
            text=True,
        )
        roles = {str(procs[i].pid): "leader" if i == lead else "follower" for i in range(n)}
        roles[str(lg.pid)] = "loadgen"
        # Since 2026-12-16: [role, thread group, kind, detail, samples], most first.
        row["perf_split"] = perf_kernel_split.rows(perf_kernel_split.split(ps.stdout, roles))
        (d / "perf.data").unlink(missing_ok=True)
    if server == "engine":
        ok = converged
        evs = []
        detail = []
        for i in range(n):
            r = subprocess.run(
                [
                    str(a.build / "src/replay/replay"),
                    str(d / f"r{i}/input.bin"),
                    "--out",
                    str(d / f"re{i}.bin"),
                ],
                capture_output=True,
            )
            e = (d / f"r{i}/events.bin").read_bytes()
            re = (d / f"re{i}.bin").read_bytes() if (d / f"re{i}.bin").exists() else b""
            ok = ok and r.returncode == 0 and re == e
            evs.append(e)
            # Why a replica's log does or does not replay: a follower that installed
            # the leader's image keeps only a suffix (logs.base), which replay from an
            # empty book cannot reproduce; that is not a divergence.
            detail.append(
                {
                    "replay_rc": r.returncode,
                    "replay_stderr": r.stderr.decode(errors="replace")[-300:],
                    "input_bytes": (d / f"r{i}/input.bin").stat().st_size,
                    "events_bytes": len(e),
                    "replayed_bytes": len(re),
                    "replay_equal": re == e,
                    "logs_base": (d / f"r{i}/logs.base").exists(),
                    "events_equal_r0": e == evs[0],
                    "events_prefix_of_r0": evs[0].startswith(e) or e.startswith(evs[0]),
                    "events_suffix_of_r0": evs[0].endswith(e) or e.endswith(evs[0]),
                }
            )
        # Replaying each replica's log from an empty book: a replica that installed
        # the leader's image holds a suffix and fails this without any divergence
        # (offload 49072419053). Kept for comparison with rows before 2026-12-13.
        row["log_reproduced_from_zero"] = ok and all(e == evs[0] for e in evs)
        row["log_check"] = detail
        # The campaign's check (exchange_sdk.chaos.verify): one history stitched from
        # every replica's segments at their logs.base offsets, every segment equal to
        # it where it lies, no gap, and the stitched input replayed from message 0
        # gives the stitched events.
        from exchange_sdk import chaos

        v = chaos.verify(d, n, [], a.build / "src/replay/replay", a.symbols)
        row["log_check_stitched"] = {
            k: v[k]
            for k in (
                "applied_messages",
                "inputs_prefix_consistent",
                "inputs_identical_across_replicas",
                "events_identical_across_replicas",
                "lagging_replicas",
                "partial_history_replicas",
                "history_gaps",
                "logs_replay_identically",
            )
        }
        row["log_check_definition"] = "stitched (chaos.verify), since 2026-12-13"
        row["log_reproduced"] = bool(
            converged
            and v["inputs_identical_across_replicas"]
            and v["events_identical_across_replicas"]
            and not v["history_gaps"]["inputs"]
            and not v["history_gaps"]["events"]
            and v["logs_replay_identically"] is True
        )
    t = row["loadgen"]
    lt = row["loadgen_threads"]["total"]
    print(
        f"{arm} {row['cell']} x{n}: achieved {t['achieved_rate']:,.0f} rtt p99 "
        f"{t['rtt']['p99_ns'] / 1e3:.0f} us; errors {t['errors']}; busy "
        f"{row['machine_busy_cores']} cores; loadgen cpu {lt['cpu']:.2f} runq "
        f"{lt['runq_wait']:.2f}; replicas cpu {tot['cpu']:.2f} runq {tot['runq_wait']:.2f} "
        f"(leader {reps[lead]['total']['cpu']:.2f}/{reps[lead]['total']['runq_wait']:.2f})",
        flush=True,
    )
    if order_trace is not None:
        tl = order_trace["tail"].get("hops", {})
        top = sorted(tl.items(), key=lambda kv: -kv[1]["share_of_rtt"])[:4]
        print(
            f"  order trace: {order_trace['attributed']}/{order_trace['orders']} attributed; "
            f"tail (rtt >= {order_trace['rtt_us']['p99']} us) "
            + ", ".join(f"{h} {v['share_of_rtt']:.2f}" for h, v in top),
            flush=True,
        )
    return row


def run(
    a: argparse.Namespace, c: tuple, perf: bool, work: Path, arm: str = "change"
) -> dict:
    wait, server, rate, pinned = c
    server_bin = (
        a.base_server if arm == "base" else a.build / "src/server/exchange_server"
    )
    if a.replicas > 1:
        if pinned or server != "engine":
            raise SystemExit("--replicas: unpinned engine cells only")
        return run_replicated(
            a,
            c,
            work,
            arm,
            server_bin,
            a.base_args if arm == "base" else a.change_args,
            perf,
        )
    d = Path(tempfile.mkdtemp(dir=work))
    (d / "log").mkdir()
    pre_s, pre_l = [], []
    if pinned:
        s_cpus, l_cpus = cpus_split()
        pre_s, pre_l = ["taskset", "-c", s_cpus], ["taskset", "-c", l_cpus]
    scmd = [
        *pre_s,
        str(server_bin),
        "--port",
        str(PORT),
        "--shard",
        "0",
        "--shards",
        "1",
        "--symbols",
        str(a.symbols),
        "--log-dir",
        str(d / "log"),
    ]
    if server == "echo":
        scmd.append("--echo")
    scmd += shlex.split(
        (a.base_args if arm == "base" else a.change_args).replace("{BPORT}", str(BPORT))
    )
    srv = subprocess.Popen(scmd, stderr=subprocess.DEVNULL)
    try:
        wait_port(PORT)
        # Per-arm loadgen flags (e.g. --mode binary --targets 127.0.0.1:{BPORT}) replace
        # the defaults they name: loadgen appends every --targets it is given.
        extra = shlex.split(
            (a.base_loadgen_args if arm == "base" else a.change_loadgen_args).replace(
                "{BPORT}", str(BPORT)
            )
        )
        defaults = {"--targets": f"127.0.0.1:{PORT}", "--mode": "stream"}
        for k in [k for k in defaults if k in extra]:
            del defaults[k]
        lcmd = [
            *pre_l,
            str(a.build / "src/server/loadgen"),
            *[x for kv in defaults.items() for x in kv],
            *extra,
            "--input",
            str(a.input),
            "--rate",
            str(rate),
            "--warmup",
            str(a.warmup),
            "--wait",
            wait,
            "--json",
            str(d / "lg.json"),
        ]
        lg = subprocess.Popen(lcmd, stderr=subprocess.PIPE, text=True)
        err: list[str] = []
        reader = threading.Thread(target=lambda: err.append(lg.stderr.read()))
        reader.start()
        time.sleep(a.window_start)
        sa, la, ma = threads(srv.pid), threads(lg.pid), machine_busy()
        t0 = time.monotonic()
        pr = None
        if perf:
            pr = subprocess.Popen(
                [
                    "sudo",
                    "perf",
                    "record",
                    "-q",
                    "-g",
                    "-F",
                    "999",
                    "-p",
                    f"{srv.pid},{lg.pid}",
                    "-o",
                    str(d / "perf.data"),
                    "--",
                    "sleep",
                    str(a.window),
                ],
                stderr=subprocess.DEVNULL,
            )
            pr.wait()
        else:
            time.sleep(a.window)
        sb, lb, mb = threads(srv.pid), threads(lg.pid), machine_busy()
        secs = time.monotonic() - t0
        rc = lg.wait()
        reader.join()
        if rc not in (0, 1):
            raise SystemExit(f"loadgen failed: {''.join(err)}")
        lj = json.loads((d / "lg.json").read_text())
    finally:
        srv.terminate()
        srv.wait()
    ncpu = os.cpu_count() or 1
    row = {
        "cell": cell_name(c),
        "arm": arm,
        "wait": wait,
        "server": server,
        "rate": rate,
        "pinned": pinned,
        "perf": perf,
        "window_s": round(secs, 3),
        "machine_busy_cores": round((mb[0] - ma[0]) / max(1, mb[1] - ma[1]) * ncpu, 3),
        "server_threads": delta(sa, sb, secs),
        "loadgen_threads": delta(la, lb, secs),
        "loadgen": lj,
        "loadgen_args": lcmd[len(pre_l) + 1 :],
        "server_args": scmd[len(pre_s) + 1 :],
    }
    if server == "engine" and not perf:
        r = subprocess.run(
            [
                str(a.build / "src/replay/replay"),
                str(d / "log/input.bin"),
                "--out",
                str(d / "replay.bin"),
            ],
            capture_output=True,
        )
        row["log_reproduced"] = (
            r.returncode == 0
            and (d / "replay.bin").read_bytes() == (d / "log/events.bin").read_bytes()
        )
    if perf:
        rep = {}
        for k, sort in (("by_comm_dso", "comm,dso"), ("by_comm_sym", "comm,sym")):
            p = subprocess.run(
                [
                    "sudo",
                    "perf",
                    "report",
                    "-i",
                    str(d / "perf.data"),
                    "--stdio",
                    "--no-children",
                    "--sort",
                    sort,
                    "--percent-limit",
                    "0.5",
                    "-g",
                    "none",
                ],
                capture_output=True,
                text=True,
            )
            rep[k] = [
                ln
                for ln in p.stdout.splitlines()
                if ln.strip() and not ln.startswith("#")
            ]
        row["perf_report"] = rep
    t = row["loadgen"]
    lt, st = row["loadgen_threads"]["total"], row["server_threads"]["total"]
    print(
        f"{arm} {row['cell']}{' (perf)' if perf else ''}: "
        f"achieved {t['achieved_rate']:,.0f} rtt p99 "
        f"{t['rtt']['p99_ns'] / 1e3:.0f} us resp p99 {t['response_time']['p99_ns'] / 1e3:.0f} us; "
        f"busy {row['machine_busy_cores']} cores; loadgen cpu "
        f"{lt['cpu']:.2f} runq {lt['runq_wait']:.2f}; "
        f"server cpu {st['cpu']:.2f} runq {st['runq_wait']:.2f} "
        f"({st['cpu'] / t['achieved_rate'] * 1e6:.1f} us/order)",
        flush=True,
    )
    return row


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--symbols", type=int, required=True)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--window-start", type=float, default=3.0)
    ap.add_argument("--window", type=float, default=6.0)
    ap.add_argument(
        "--loadgen-timeout",
        type=float,
        default=1800.0,
        help="replicated runs: seconds before a loadgen still running is a hang (killed, reported)",
    )
    ap.add_argument("--perf", default="spin-engine-50000,sleep-engine-50000")
    ap.add_argument(
        "--syscalls",
        action="store_true",
        help="count system calls per thread over each run's window (perf stat, Linux, sudo)",
    )
    ap.add_argument("--seed", type=int, default=20261211)
    ap.add_argument(
        "--cells", default="", help="comma-separated cell names (default: all)"
    )
    ap.add_argument(
        "--base-server",
        type=Path,
        help="A/B: also run this exchange_server as arm 'base', in pairs with the build's "
        "('change'); the first arm of each pair is balanced and seeded, loadgen is the build's",
    )
    ap.add_argument(
        "--base-args",
        default="",
        help="A/B: extra exchange_server flags for arm 'base' (with no --base-server, "
        "arm 'base' runs the build's server with these flags)",
    )
    ap.add_argument(
        "--change-args", default="", help="extra exchange_server flags for 'change'"
    )
    ap.add_argument(
        "--base-loadgen-args", default="", help="A/B: extra loadgen flags for 'base'"
    )
    ap.add_argument(
        "--change-loadgen-args",
        default="",
        help="A/B: extra loadgen flags for 'change'",
    )
    ap.add_argument(
        "--replicas",
        type=int,
        default=1,
        help="N >= 3: each run is a Raft group of N replicas; loadgen targets the leader",
    )
    ap.add_argument(
        "--cpu-sample-ms",
        type=float,
        default=100.0,
        help="replicated runs: /proc/stat read every this many ms through the window "
        "(cpu_breakdown; cpu_timeline with loadgen --trace {TRACE})",
    )
    ap.add_argument(
        "--clock-gap-bin",
        type=Path,
        help="replicated runs: scripts/clock_gap.c built; runs pinned to one CPU through "
        "the window in the --clock-gap-arms arms, its gaps put on cpu_timeline",
    )
    ap.add_argument("--clock-gap-arms", default="change")
    ap.add_argument("--base-work-dir", type=Path, help="A/B: arm 'base' runs (log dirs) here")
    ap.add_argument("--change-work-dir", type=Path, help="A/B: arm 'change' runs here")
    ap.add_argument(
        "--image-poll-ms",
        type=float,
        default=0.0,
        help="replicated runs: read each replica's image and rewrite counters this often "
        "through the window (0: off); cpu_timeline marks each interval's images by role",
    )
    ap.add_argument("--clock-gap-cpu", type=int, default=-1, help="default: the last CPU")
    ap.add_argument("--clock-gap-us", type=float, default=50.0)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    if a.replicas != 1 and a.replicas < 3:
        raise SystemExit("--replicas must be 1 or at least 3")
    a.build, a.input = a.build.resolve(), a.input.resolve()
    by = {cell_name(c): c for c in CELLS}
    names = [x for x in a.cells.split(",") if x] or list(by)
    rng = random.Random(a.seed)
    ab = bool(
        a.base_server
        or a.base_args
        or a.change_args
        or a.base_loadgen_args
        or a.change_loadgen_args
    )
    a.base_server = (
        a.base_server.resolve()
        if a.base_server
        else a.build / "src/server/exchange_server"
    )
    if ab:
        # One pair per (cell, repeat); half the pairs of each cell run base first.
        pairs = []
        for n in names:
            firsts = ["base", "change"] * ((a.repeat + 1) // 2)
            firsts = firsts[: a.repeat]
            rng.shuffle(firsts)
            pairs += [(n, f) for f in firsts]
        rng.shuffle(pairs)
        order = [(n, f, i) for i, (n, f) in enumerate(pairs)]
        runs = [
            (n, arm, i, f)
            for n, f, i in order
            for arm in ((f, "change") if f == "base" else (f, "base"))
        ]
    else:
        seq = [n for n in names for _ in range(a.repeat)]
        rng.shuffle(seq)
        order = seq
        runs = [(n, "change", None, None) for n in seq]
    rows = []
    with tempfile.TemporaryDirectory() as w:
        for n, arm, pair, first in runs:
            # --base-work-dir / --change-work-dir: that arm's run directories (the
            # replicas' log dirs) go there, e.g. tmpfs against the runner's disk.
            wd = Path(getattr(a, f"{arm}_work_dir", None) or w)
            row = run(a, by[n], False, wd, arm)
            row["work_fs"] = fs_type(wd)
            if pair is not None:
                row["pair"], row["first"] = pair, first
            rows.append(row)
            a.out.write_text(json.dumps({"partial": True, "rows": rows}, indent=1))
            # Also into the job log, one line per run: a runner that is killed
            # uploads no file, and its log keeps every run finished before.
            print("ROUND_JSON " + json.dumps(row, separators=(",", ":")), flush=True)
        for n in [x for x in a.perf.split(",") if x]:
            rows.append(run(a, by[n], True, Path(w)))
    cpu = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in Path("/proc/cpuinfo").read_text().splitlines()
            if ln.startswith("model name")
        ),
        None,
    )
    out = {
        "_source": "scripts/e2e_profile.py",
        "seed": a.seed,
        "order": order,
        "ab": ab,
        "base_args": a.base_args,
        "change_args": a.change_args,
        "base_loadgen_args": a.base_loadgen_args,
        "change_loadgen_args": a.change_loadgen_args,
        "repeat": a.repeat,
        "replicas": a.replicas,
        "symbols": a.symbols,
        "window_start_s": a.window_start,
        "window_s": a.window,
        "cpu_model": cpu,
        "cores": os.cpu_count(),
        "cpus_split": cpus_split(),
        "rows": rows,
    }
    a.out.write_text(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
