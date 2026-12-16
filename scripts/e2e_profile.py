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
        else:
            time.sleep(a.window)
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
            row = run(a, by[n], False, Path(w), arm)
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
