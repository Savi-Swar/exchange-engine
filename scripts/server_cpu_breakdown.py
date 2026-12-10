#!/usr/bin/env python3
"""Where one shard's server CPU per order goes: perf samples of exchange_server,
pinned to one physical core, at a fixed rate from a pinned sleeping stream client,
split into gRPC, protobuf, kernel (network/loopback, scheduling and wakeups,
other), matching, risk, market data, logging and server glue.

Linux runners only (taskset, perf, /proc). Each run starts a fresh server and
loadgen (`--mode stream --wait sleep`, no market-data subscriber), measures the
server's CPU over a window from schedstat (all threads), and, except for the
reference runs, records `perf record --call-graph fp` on the server alone over
the same window.

Attribution, per sample:
- kernel leaf: network if any kernel frame is a network function (tcp_, ip_,
  sock_, skb, inet_, net_, loopback, __dev_, napi, __netif, the socket
  syscalls), else scheduling if any is a scheduler/wait function (schedule,
  futex, wake_up, ttwu, epoll, ep_), else kernel other (syscall entry, timers,
  faults). Network is checked first: a loopback receive that wakes the reader
  counts as network. A plain read/write syscall is network only if a socket
  frame is under it (file and eventfd writes are kernel other);
- a leaf in libc, libstdc++ or libgcc is charged to the nearest caller frame in
  another object (then classified as below); none found -> libc (no caller);
- libgrpc/libgpr/libabsl/libupb/libre2/libaddress_sorting/libcares/libssl/
  libcrypto/libz -> gRPC; libprotobuf -> protobuf;
- exchange_server: by the function's qualified name with template arguments,
  "(anonymous namespace)::" and the parameter list removed, in that order (so
  `RiskEngine<OrderBook<..>>::apply` is risk and the anonymous-namespace
  `Service::encode_entry` is market data); std:: machinery instantiated for
  grpc:: types (std::function handlers of gRPC's callbacks) -> gRPC; exchange::v1 or
  google::protobuf -> protobuf; grpc -> gRPC; MarketData/Md*/md_/encode_entry/
  Udp -> market data; Risk -> risk; OrderBook/Engine/Levels/IdMap/IdHistory/
  EventSink -> matching; Logs/log -> logging; anything else -> glue.
Inlined code is charged to the function it was inlined into: matching inlined
into RiskEngine::apply counts as risk, anything inlined into Service::handle as
glue. The in-process cross-check (`replay --md`, risk + matching + market-data
builder, no gRPC) bounds the engine side independently.

    cd tools && uv run python ../scripts/server_cpu_breakdown.py --build ../build \\
        --input ../bench/flow_600k_8sym.bin --symbols 8 --out /tmp/bd.json
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e2e_profile as ep  # noqa: E402

KERNEL_NET = re.compile(
    r"^(tcp_|__tcp|ip_|__ip|ipv6_|sock_|__sock|sk_|__sk_|skb_|__skb|inet_|__inet|net_|__net|"
    r"loopback|__dev_|dev_|napi|__napi|__netif|netif_|__sys_sendto|__sys_recvfrom|__sys_sendmsg|"
    r"__sys_recvmsg|___sys_|____sys_|sendmsg|recvmsg|__x64_sys_send|__x64_sys_recv|"
    r"tcp|udp_|__udp)"
)
KERNEL_SCHED = re.compile(
    r"^(schedule|__schedule|futex|__futex|do_futex|wake_up|__wake_up|try_to_wake_up|ttwu|"
    r"enqueue_|dequeue_|pick_next|finish_task_switch|__x64_sys_futex|ep_|do_epoll|"
    r"__x64_sys_epoll|epoll|hrtimer_nanosleep|do_nanosleep|select_task_rq|psi_|update_curr|"
    r"set_next_entity|put_prev)"
)
GRPC_DSO = re.compile(r"lib(grpc|gpr|absl|upb|re2|address_sorting|cares|ssl|crypto|z)[\w+.-]*\.so")
PROTO_DSO = re.compile(r"libprotobuf[\w.-]*\.so")
LIBC_DSO = re.compile(r"(libc\.so|libc-|libstdc\+\+|libgcc_s|ld-linux|libm\.so|libpthread)")
BUCKETS = [
    "grpc",
    "protobuf",
    "kernel_network",
    "kernel_sched",
    "kernel_other",
    "matching",
    "risk",
    "market_data",
    "logging",
    "glue",
    "libc_no_caller",
    "unknown",
]


def strip_templates(s: str) -> str:
    out, depth = [], 0
    for ch in s:
        if ch == "<":
            depth += 1
        elif ch == ">":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(ch)
    return "".join(out)


OPERATORS = re.compile(r"operator(<<=|>>=|<<|>>|<=>|<=|>=|->\*|->|<|>)")


def own_name(sym: str) -> str:
    """A symbol's qualified name without template arguments, parameters or the
    anonymous namespace: templates go first (their arguments can hold "("),
    then "(anonymous namespace)::", then everything from the parameter list on."""
    s = OPERATORS.sub("operator@", sym)
    s = strip_templates(s).replace("(anonymous namespace)::", "")
    return s.split("(")[0]


def classify_own(sym: str) -> str:
    n = own_name(sym)
    if n.startswith("std::") and "grpc::" in sym:
        return "grpc"  # std::function / shared_ptr machinery instantiated for gRPC's callbacks
    if "exchange::v1::" in n or "google::protobuf" in n or "::pb" in n:
        return "protobuf"
    if "grpc" in n.lower():
        return "grpc"
    if re.search(r"MarketData|Md[A-Z]|md_|encode_entry|Udp", n):
        return "market_data"
    if "Risk" in n:
        return "risk"
    if re.search(r"OrderBook|Engine|Levels|IdMap|IdHistory|EventSink|Book", n):
        return "matching"
    if re.search(r"Logs|log_|Log::", n):
        return "logging"
    return "glue"


def classify_frame(sym: str, dso: str) -> str | None:
    """Bucket for a user frame, or None if it is libc-like (keep walking)."""
    if LIBC_DSO.search(dso):
        return None
    if GRPC_DSO.search(dso):
        return "grpc"
    if PROTO_DSO.search(dso):
        return "protobuf"
    if dso.endswith("exchange_server"):
        return classify_own(sym)
    if dso in ("[unknown]", "") or sym == "[unknown]":
        return "unknown"
    return "unknown"


def parse_samples(script: str):
    """Yield each sample's frames [(sym, dso)], leaf first, from `perf script` output."""
    frames: list[tuple[str, str]] = []
    in_sample = False
    for ln in script.splitlines():
        if not ln.strip():
            if in_sample:
                yield frames
            frames, in_sample = [], False
            continue
        if ln[0] not in " \t":
            if in_sample:
                yield frames
            frames, in_sample = [], True
            continue
        m = re.match(r"\s*[0-9a-f]+\s+(.*)\s+\((.*)\)\s*$", ln)
        if m:
            sym = re.sub(r"\+0x[0-9a-f]+$", "", m.group(1).strip())
            frames.append((sym, m.group(2).strip()))
    if in_sample:
        yield frames


def attribute(frames: list[tuple[str, str]]) -> tuple[str, str]:
    """(bucket, leaf symbol) for one sample."""
    if not frames:
        return "unknown", "[none]"
    leaf_sym, leaf_dso = frames[0]
    if leaf_dso.startswith("[kernel") or leaf_dso == "[kernel.kallsyms]":
        ksyms = [s for s, d in frames if d.startswith("[kernel")]
        if any(KERNEL_NET.match(s) for s in ksyms):
            return "kernel_network", leaf_sym
        if any(KERNEL_SCHED.match(s) for s in ksyms):
            return "kernel_sched", leaf_sym
        return "kernel_other", leaf_sym
    for sym, dso in frames:
        if dso.startswith("[kernel"):
            continue
        b = classify_frame(sym, dso)
        if b is not None:
            return b, leaf_sym if b != "unknown" else f"{leaf_sym} ({leaf_dso})"
    return "libc_no_caller", leaf_sym


def one_run(a, work: Path, perf: bool) -> dict:
    d = Path(tempfile.mkdtemp(dir=work))
    (d / "log").mkdir()
    s_cpus, l_cpus = ep.cpus_split()
    srv = subprocess.Popen(
        [
            "taskset",
            "-c",
            s_cpus,
            str(a.build / "src/server/exchange_server"),
            "--port",
            str(ep.PORT),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            str(a.symbols),
            "--log-dir",
            str(d / "log"),
            *a.server_args.split(),
        ],
        stderr=subprocess.DEVNULL,
    )
    try:
        ep.wait_port(ep.PORT)
        lg = subprocess.Popen(
            [
                "taskset",
                "-c",
                l_cpus,
                str(a.build / "src/server/loadgen"),
                "--targets",
                f"127.0.0.1:{ep.PORT}",
                "--input",
                str(a.input),
                "--rate",
                str(a.rate),
                "--mode",
                "stream",
                "--warmup",
                str(a.warmup),
                "--wait",
                "sleep",
                "--json",
                str(d / "lg.json"),
            ],
            stderr=subprocess.PIPE,
            text=True,
        )
        err: list[str] = []
        reader = threading.Thread(target=lambda: err.append(lg.stderr.read()))
        reader.start()
        time.sleep(a.window_start)
        sa = ep.threads(srv.pid)
        t0 = time.monotonic()
        if perf:
            subprocess.run(
                [
                    "sudo",
                    "perf",
                    "record",
                    "-q",
                    "-F",
                    str(a.freq),
                    "--call-graph",
                    "fp",
                    "-p",
                    str(srv.pid),
                    "-o",
                    str(d / "perf.data"),
                    "--",
                    "sleep",
                    str(a.window),
                ],
                stderr=subprocess.DEVNULL,
                check=True,
            )
        else:
            time.sleep(a.window)
        sb = ep.threads(srv.pid)
        secs = time.monotonic() - t0
        rc = lg.wait()
        reader.join()
        if rc not in (0, 1):
            raise SystemExit(f"loadgen failed: {''.join(err)}")
        lj = json.loads((d / "lg.json").read_text())
    finally:
        srv.terminate()
        srv.wait()
    r = subprocess.run(
        [
            str(a.build / "src/replay/replay"),
            str(d / "log/input.bin"),
            "--out",
            str(d / "re.bin"),
        ],
        capture_output=True,
    )
    st = ep.delta(sa, sb, secs)
    ach = lj["achieved_rate"]
    row = {
        "perf": perf,
        "window_s": round(secs, 3),
        "server_threads": st,
        "server_cpu_per_order_us": round(st["total"]["cpu"] / ach * 1e6, 3),
        "loadgen": lj,
        "log_reproduced": r.returncode == 0
        and (d / "re.bin").read_bytes() == (d / "log/events.bin").read_bytes(),
    }
    if perf:
        script = subprocess.run(
            [
                "sudo",
                "perf",
                "script",
                "-i",
                str(d / "perf.data"),
                "-F",
                "comm,ip,sym,dso",
            ],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        counts: collections.Counter[str] = collections.Counter()
        tops: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
        comms: collections.Counter[str] = collections.Counter()
        n = 0
        for frames in parse_samples(script):
            b, leaf = attribute(frames)
            counts[b] += 1
            tops[b][leaf] += 1
            n += 1
        for ln in script.splitlines():
            if ln and ln[0] not in " \t":
                comms[ep.group_of(ln.split()[0])] += 1
        row["samples"] = n
        row["share"] = {b: round(counts[b] / max(1, n), 4) for b in BUCKETS}
        row["us_per_order"] = {
            b: round(row["share"][b] * row["server_cpu_per_order_us"], 3) for b in BUCKETS
        }
        row["top_symbols"] = {
            b: [[s, c] for s, c in tops[b].most_common(12)] for b in BUCKETS if tops[b]
        }
        row["samples_by_thread_group"] = dict(comms.most_common())
    print(
        f"{'perf' if perf else 'ref '} cpu/order {row['server_cpu_per_order_us']:.2f} us "
        f"rtt p99 {lj['rtt']['p99_ns'] / 1e3:.0f} us achieved {ach:.0f} errors {lj['errors']} "
        f"log {'ok' if row['log_reproduced'] else 'DIFFERENT'}"
        + (f" samples {row['samples']}" if perf else ""),
        file=sys.stderr,
    )
    return row


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--symbols", type=int, required=True)
    ap.add_argument("--rate", type=int, default=50000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--window-start", type=float, default=3.0)
    ap.add_argument("--window", type=float, default=6.0)
    ap.add_argument("--freq", type=int, default=2999)
    ap.add_argument("--ref", type=int, default=3, help="runs without perf")
    ap.add_argument("--repeat", type=int, default=3, help="runs with perf")
    ap.add_argument("--server-args", default="")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.build, a.input = a.build.resolve(), a.input.resolve()
    rows = []
    with tempfile.TemporaryDirectory() as w:
        for perf in [False] * a.ref + [True] * a.repeat:
            rows.append(one_run(a, Path(w), perf))
    with tempfile.TemporaryDirectory() as w:
        rj_path = Path(w) / "replay.json"
        inproc = subprocess.run(
            [str(a.build / "src/replay/replay"), str(a.input), "--md", "--repeat", "5"]
            + ["--json", str(rj_path)],
            capture_output=True,
            text=True,
        )
        try:
            rj = json.loads(rj_path.read_text())
            ns = sorted(1e9 / r["msgs_per_sec"] for r in rj["runs"])
            inproc_row = {"ns_per_message_runs": [round(x, 1) for x in ns], "md": True}
        except (OSError, ValueError, KeyError) as e:
            inproc_row = {"error": f"{e}: {inproc.stdout[-500:]} {inproc.stderr[-500:]}"}
    perf_rows = [r for r in rows if r["perf"]]
    summary = {
        "server_cpu_per_order_us_ref_median": sorted(
            r["server_cpu_per_order_us"] for r in rows if not r["perf"]
        )[len([r for r in rows if not r["perf"]]) // 2]
        if a.ref
        else None,
        "server_cpu_per_order_us_perf_median": sorted(
            r["server_cpu_per_order_us"] for r in perf_rows
        )[len(perf_rows) // 2]
        if perf_rows
        else None,
        "share_median": {
            b: sorted(r["share"][b] for r in perf_rows)[len(perf_rows) // 2] for b in BUCKETS
        }
        if perf_rows
        else None,
    }
    cpu = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in Path("/proc/cpuinfo").read_text().splitlines()
            if ln.startswith("model name")
        ),
        None,
    )
    out = {
        "_source": "scripts/server_cpu_breakdown.py",
        "cpu_model": cpu,
        "cores": os.cpu_count(),
        "cpus_split": ep.cpus_split(),
        "rate": a.rate,
        "symbols": a.symbols,
        "freq_hz": a.freq,
        "window_s": a.window,
        "server_args": a.server_args,
        "summary": summary,
        "inproc_replay_md": inproc_row,
        "rows": rows,
    }
    a.out.write_text(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
