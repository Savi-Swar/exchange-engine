#!/usr/bin/env python3
"""Where a replicated group's CPU goes, from `perf script` of a system-wide
`perf record -a -g`: samples per (role, thread group, kind, detail).

  perf script -F pid,tid,comm,ip,sym,dso -i perf.data | perf_kernel_split.py PIDS.json
  perf_kernel_split.py build OUT.json COMMIT DOC LOG [LOG...]   (offload logs of e2e_profile
      --replicas 3 --perf, result between ==AB_JSON_BEGIN perf25 and ==AB_JSON_END)
  perf_kernel_split.py check OUT.json                           (recompute every summary)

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


TRANSPORT = ("nexting_thread", "raft-send")


def summarize(result: dict) -> dict:
    """us of machine CPU per order, from the perf row's perf_split: by role, by
    role and thread group, by kind/detail, and the replicas' Raft transport (gRPC
    callback threads, which on a replica serve Raft.Pipe, plus the peer senders)."""
    row = next(r for r in result["rows"] if r.get("perf"))
    sp = row["perf_split"]
    busy = row["machine_busy_cores"]
    rate = row["loadgen"]["achieved_rate"]
    busy_samples = sum(x[4] for x in sp if x[2] != "idle")

    def us(n: float) -> float:
        return round(n / busy_samples * busy / rate * 1e6, 2)

    by_role: Counter = Counter()
    by_thread: Counter = Counter()
    by_detail: Counter = Counter()
    transport: Counter = Counter()
    for role, group, kind, detail, n in sp:
        if kind == "idle":
            continue
        by_role[role] += n
        by_thread[f"{role}/{group}"] += n
        by_detail[f"{kind}/{detail}"] += n
        if role in ("leader", "follower") and group in TRANSPORT:
            transport[f"{kind}/{detail}"] += n
    return {
        "rtt_p99_us": round(row["loadgen"]["rtt"]["p99_ns"] / 1e3, 1),
        "machine_busy_cores": busy,
        "cpu_us_per_order": us(busy_samples),
        "by_role": {k: us(v) for k, v in by_role.most_common()},
        "by_thread": {k: us(v) for k, v in by_thread.most_common() if us(v) >= 0.5},
        "by_detail": {k: us(v) for k, v in by_detail.most_common() if us(v) >= 0.5},
        "raft_transport": {
            "us_per_order": us(sum(transport.values())),
            "parts": {k: us(v) for k, v in transport.most_common() if us(v) >= 0.3},
        },
    }


def main(argv: list[str]) -> int:
    if len(argv) == 1 and argv[0] != "check":
        roles = json.loads(Path(argv[0]).read_text())
        print(json.dumps(rows(split(sys.stdin.read(), roles))))
        return 0
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            found = re.findall(r"==AB_JSON_BEGIN perf25\n(.*?)\n==AB_JSON_END", text, re.S)
            if len(found) != 1 or "--- rc=0" not in text:
                raise SystemExit(f"{log}: want one perf25 result and rc=0")
            model = re.search(r"^MODEL: (.+)$", text, re.M)
            result = json.loads(found[0])
            x = {
                "run": p.parent.parent.name,
                "cpu_model": model.group(1).strip() if model else None,
                "result": result,
                "summary": summarize(result),
            }
            print(x["run"], x["cpu_model"], x["summary"]["cpu_us_per_order"], "us/order")
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if summarize(x["result"]) != x["summary"]]
        print("summaries match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
