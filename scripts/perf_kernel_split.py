#!/usr/bin/env python3
"""Where a replicated group's CPU goes, from `perf script` of a system-wide
`perf record -a -g`: samples per (role, thread group, kind, detail).

  perf script -F pid,tid,comm,ip,sym,dso -i perf.data | perf_kernel_split.py PIDS.json

PIDS.json maps a process id to its role ("leader", "follower", "loadgen"); other
processes are "other". The thread group is the thread name without a trailing
number ("raft-send-1" -> "raft-send"), as e2e_profile.py groups threads.

Each sample is classified by its stack (leaf first, as perf script prints it):
- user: the leaf is not in the kernel; detail = the leaf's library (grpc for
  libgrpc/libgpr/libabsl/libupb..., protobuf, libc for libc/libstdc++/libgcc/ld,
  self for the program, else the file name);
- syscall: a kernel leaf under a syscall entry; detail = the syscall's name
  (the outermost __x64_sys_/__arm64_sys_/__se_sys_/__do_sys_ frame), then
  ":sched" if a scheduler frame (schedule, __schedule, finish_task_switch) is on
  the stack, ":net" if a network frame is (tcp_, ip_, __dev_, loopback_, net_rx_,
  __netif_, sock_, skb_), else ":other";
- softirq: a kernel leaf with no syscall entry under __do_softirq/net_rx_action
  (the network receive work the kernel charges to whatever thread it interrupted);
- idle: the swapper/idle threads;
- kernel: any other kernel leaf (interrupts, faults, timers); detail = the
  outermost kernel frame.
"""

from __future__ import annotations

import json
import re
import sys
from collections import Counter
from pathlib import Path

GRPC_LIBS = (
    "libgrpc",
    "libgpr",
    "libabsl",
    "libupb",
    "libre2",
    "libcares",
    "libaddress_sorting",
    "libssl",
    "libcrypto",
    "libz.",
)
SCHED = ("schedule", "__schedule", "finish_task_switch")
NET = ("tcp_", "ip_", "__dev_", "loopback_", "net_rx_", "__netif_", "sock_", "skb_")
SYS = re.compile(r"^(?:__x64_sys_|__arm64_sys_|__se_sys_|__do_sys_|ksys_)(\w+)")
HEAD = re.compile(r"^\s*(\S.*?)\s+(\d+)/(\d+)\s*$")
FRAME = re.compile(r"^\s+([0-9a-f]+)\s+(.*?)\s+\((.*)\)\s*$")


def group_of(comm: str) -> str:
    return re.sub(r"[-_]?\d+$", "", comm) or comm


def lib_of(dso: str) -> str:
    name = dso.rsplit("/", 1)[-1]
    if any(name.startswith(x) for x in GRPC_LIBS):
        return "grpc"
    if name.startswith("libprotobuf"):
        return "protobuf"
    if name.startswith(("libc.", "libc-", "libstdc++", "libgcc", "ld-linux", "libm.")):
        return "libc"
    if name in ("exchange_server", "loadgen"):
        return "self"
    return name or "unknown"


def classify(frames: list[tuple[str, str]]) -> tuple[str, str]:
    """frames: (symbol, dso), leaf first. Returns (kind, detail)."""
    if not frames:
        return "unknown", ""
    sym0, dso0 = frames[0]
    if not dso0.startswith("[kernel"):
        return "user", lib_of(dso0)
    kernel = [s for s, d in frames if d.startswith("[kernel")]
    calls = [m.group(1) for s in kernel if (m := SYS.match(s))]
    if calls:
        call = calls[-1]
        if any(s.startswith(SCHED) for s in kernel):
            sub = "sched"
        elif any(s.startswith(NET) for s in kernel):
            sub = "net"
        else:
            sub = "other"
        return "syscall", f"{call}:{sub}"
    if any(s in ("__do_softirq", "net_rx_action", "handle_softirqs") for s in kernel):
        return "softirq", ""
    return "kernel", kernel[-1]


def split(text: str, roles: dict[str, str]) -> Counter:
    out: Counter = Counter()
    head = None
    frames: list[tuple[str, str]] = []

    def flush():
        if head is None:
            return
        comm, pid = head
        if pid == "0" or comm.startswith("swapper"):
            out[("idle", "", "idle", "")] += 1
            return
        kind, detail = classify(frames)
        out[(roles.get(pid, "other"), group_of(comm), kind, detail)] += 1

    for ln in text.splitlines():
        if not ln.strip():
            flush()
            head, frames = None, []
            continue
        if head is None:
            m = HEAD.match(ln)
            if m:
                head = (m.group(1), m.group(2))
            continue
        f = FRAME.match(ln)
        if f:
            frames.append((re.sub(r"\+0x[0-9a-f]+$", "", f.group(2)), f.group(3)))
    flush()
    return out


def rows(c: Counter) -> list[list]:
    return [[*k, n] for k, n in sorted(c.items(), key=lambda kv: -kv[1])]


if __name__ == "__main__":
    roles = json.loads(Path(sys.argv[1]).read_text())
    print(json.dumps(rows(split(sys.stdin.read(), roles))))
