#!/usr/bin/env python3
"""Three shards and the binary client on one Mac: the roadmap's 3-shard cell.

  m4_3shard.py --build build --input bench/flow_3m_24sym.bin --out RESULT.json
               [--rate 150000] [--repeat 3] [--warmup 30000]

Starts 3 exchange_server shards (24 symbols, --binary-port) and runs
`loadgen --mode binary --binary-client shared` against their binary ports at --rate
in total (symbol s to shard s % 3). Two arms, alternated engine, echo, echo, engine,
...: `engine` (matching, risk, logs) and `echo` (--echo: the same transport, no lock,
engine or log), so the engine's share is the difference at the same rate.

Each run records the loadgen JSON, CPU seconds per shard process and for the
loadgen (ps cumulative time; its threads from ps -M samples every second, so the
busiest thread's share of a core shows a saturated sender or reader), the CPU of
the public servers on :8790 and :8000 over the run, and the machine before and
after: 1-min load, processes above half a core and processes with 1 GB or more
resident, and Spotlight's CPU over the run (`spotlight`, since the second gRPC client
run), and every other process's CPU while loadgen runs, by category (`foreign`, since
bench/predictions/2026-12-24-m4-grpc-quiet.md). Since that prediction a row records
process categories, never names (BENCH-PROTOCOL; `public_machine`, `spotlight_cores`).
Since its 2026-12-24 addendum `spotlight` and `foreign` sum each process's CPU interval by
interval over the 1 s samples (`interval_cpu`), so a process that exits mid-run keeps
what it used up to its last sample, and a loadgen run that fails is a row with `error`
(the remaining runs go on); only an external stop leaves a partial file.
Engine runs replay every shard's input log and compare it with the shard's event log
byte for byte. macOS only (ps -M, lsof).
--indexing-detail (since bench/predictions/2026-12-29-m4-grpc-submsec.md; off by default,
and no other field changes with it): rows also carry `indexing` (the indexing category's
cores by part, file indexing and app content, and a per-interval series of it and of the
foreign total, from the same samples) and `sampler` (the harness's own CPU and its ps calls'
CPU while loadgen ran). In no claim.

--mode stream|unary runs the gRPC client against the shards' gRPC ports instead.
--client NAME=ARGS (repeatable; ARGS are more loadgen flags, space-separated, may be
empty) compares client variants: each of --repeat blocks runs every client once, both
arms, the client order rotated by one per block (a, b, c; b, c, a; ...) and each client's
arm order alternating from block to block. Rows then carry
`client` and `block`. Each row also has the loadgen's thread count and total cores,
and each shard's thread count and four busiest threads (the per-thread lists are
empty when the process's thread count changed between samples).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (exchange_sdk.ports.free_port, here or by path)

PUBLIC_PORTS = (8790, 8000)
TIME = re.compile(r"^(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)$")


def cpu_seconds(t: str) -> float:
    """ps TIME (M:SS.ss or H:MM:SS.ss) in seconds."""
    m = TIME.match(t.strip())
    if not m:
        raise ValueError(t)
    h, mi, s = m.groups()
    return int(h or 0) * 3600 + int(mi) * 60 + float(s)


# The CPU of the harness's own ps calls (their children's time, from the kernel's
# accounting of reaped children around each call), summed: [seconds, calls]. Read per run
# as `sampler` under --indexing-detail (bench/predictions/2026-12-29-m4-grpc-submsec.md).
# The harness is single-threaded, so only that ps is reaped inside a call.
SAMPLER = [0.0, 0]


def _ps(cmd: list[str]) -> str:
    """subprocess.run(cmd).stdout, adding the child's CPU seconds to SAMPLER."""
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    out = subprocess.run(cmd, capture_output=True, text=True).stdout
    r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    SAMPLER[0] += (r1.ru_utime + r1.ru_stime) - (r0.ru_utime + r0.ru_stime)
    SAMPLER[1] += 1
    return out


def proc_cpu(pids: list[int]) -> dict[int, float]:
    if not pids:
        return {}
    out = _ps(["ps", "-o", "pid=,time=", "-p", ",".join(map(str, pids))])
    res = {}
    for line in out.splitlines():
        p, t = line.split()
        res[int(p)] = cpu_seconds(t)
    return res


def thread_cpu(pid: int) -> list[float]:
    """Each thread's cumulative CPU seconds (system + user), from ps -M."""
    out = _ps(["ps", "-M", "-p", str(pid)])
    res = []
    for line in out.splitlines()[1:]:
        ts = [x for x in line.split() if TIME.match(x)]
        if len(ts) >= 2:
            res.append(cpu_seconds(ts[-2]) + cpu_seconds(ts[-1]))
    return res


def thread_rates(samples: list[tuple[float, list[float]]]) -> list[float]:
    """Each thread's share of a core between two ps -M samples, busiest first: from
    the first sample that has as many threads as the last (a process starts some of
    its threads late) to the last."""
    samples = [x for x in samples if x[1]]
    if len(samples) < 2:
        return []
    tb, b0 = samples[-1]
    ta, a0 = next(x for x in samples if len(x[1]) == len(b0))
    if tb <= ta:
        return []
    return sorted(((b0[i] - a0[i]) / (tb - ta) for i in range(len(b0))), reverse=True)


def listening(port: int) -> list[int]:
    out = subprocess.run(
        ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"],
        capture_output=True,
        text=True,
    ).stdout
    return sorted({int(x) for x in out.split()})


SPOTLIGHT = re.compile(r"^(mds|mds_stores|mdworker\w*|mdsync|spotlightknowledged|corespotlightd)$")

# The indexing category (SPOTLIGHT) split by function, since 2026-12-29
# (bench/predictions/2026-12-29-m4-grpc-submsec.md): the same processes, in two parts.
# Rows record the part, never a name.
INDEXING_PARTS = (
    ("file_indexing", re.compile(r"^(mds|mds_stores|mdworker\w*|mdsync)$")),
    ("app_content", re.compile(r"^(spotlightknowledged|corespotlightd)$")),
)
PART_NAMES = tuple(name for name, _ in INDEXING_PARTS)


def indexing_part(name: str) -> str | None:
    for part, pat in INDEXING_PARTS:
        if pat.search(name):
            return part
    return None


class CpuSample(dict):
    """all_cpu()'s result: pid -> (ppid, category, seconds), and `parts`: pid -> the
    indexing part of each indexing-category process (INDEXING_PARTS). Compares as the
    plain dict."""

    parts: dict[int, str]


# Foreign processes are recorded by category, not by name (BENCH-PROTOCOL): the first
# pattern that matches a process's command name (basename) names its category.
CATEGORIES = (
    ("spotlight", SPOTLIGHT),
    ("claude", re.compile(r"(?i)^claude|^node$")),
    ("browser", re.compile(r"(?i)chrome|safari|firefox|webkit|renderer|\bhelper\b")),
    ("python", re.compile(r"(?i)^python")),
    ("photos", re.compile(r"^(mediaanalysisd|photoanalysisd|photolibraryd)")),
    ("ollama", re.compile(r"(?i)^ollama")),
    ("windowserver", re.compile(r"^WindowServer$")),
)


def category(name: str) -> str:
    for cat, pat in CATEGORIES:
        if pat.search(name):
            return cat
    return "other"


def all_cpu() -> dict[int, tuple[int, str, float]]:
    """Every process's cumulative CPU seconds: pid -> (ppid, category, seconds). The
    result is a CpuSample: its `parts` names the indexing part of each indexing process."""
    out = _ps(["ps", "-Ao", "pid=,ppid=,time=,comm="])
    res = CpuSample()
    res.parts = {}
    for line in out.splitlines():
        f = line.split(None, 3)
        if len(f) == 4 and TIME.match(f[2]):
            base = os.path.basename(f[3])
            res[int(f[0])] = (int(f[1]), category(base), cpu_seconds(f[2]))
            part = indexing_part(base)
            if part is not None:
                res.parts[int(f[0])] = part
    return res


def interval_deltas(a: dict, b: dict, skip) -> dict[int, tuple[str, float]]:
    """CPU seconds each process used between two all_cpu() samples: pid -> (category,
    seconds). A pid not in `a` (born in between) counts from zero, and so does a pid
    whose time went down (the pid was reused). A category change with the time not
    lower is the same process after an exec: the difference counts, under the new
    category. A process in `a` and gone from `b` is not in the result: what it used
    after `a` is unseen. `skip(pid, info)` leaves a process out."""
    out = {}
    for pid, info in b.items():
        if skip(pid, info):
            continue
        prev = a.get(pid)
        same = prev is not None and info[2] >= prev[2]
        d = info[2] - prev[2] if same else info[2]
        if d > 0:
            out[pid] = (info[1], d)
    return out


def interval_cpu(samples: list[tuple[float, dict]], skip) -> dict[int, dict[str, float]]:
    """Each process's CPU seconds over all samples, summed interval by interval
    (interval_deltas), by the category it had in each interval: pid -> {category:
    seconds}. A process that exits before the last sample keeps what it used up to the
    last sample it was in. One born and gone inside one interval is unseen."""
    tot: dict[int, dict[str, float]] = {}
    for (_, sa), (_, sb) in zip(samples, samples[1:], strict=False):
        for pid, (cat, d) in interval_deltas(sa, sb, skip).items():
            per = tot.setdefault(pid, {})
            per[cat] = per.get(cat, 0.0) + d
    return tot


def spotlight_cores(samples: list[tuple[float, dict]]) -> dict | None:
    """Cores Spotlight's processes used over all_cpu() samples (interval_cpu), and how
    many used any CPU. No process names (BENCH-PROTOCOL); runs before 2026-12-24
    recorded them as `by_name`, from a reading before and after the run."""
    if len(samples) < 2 or samples[-1][0] <= samples[0][0]:
        return None
    used = interval_cpu(samples, lambda pid, info: info[1] != "spotlight")
    secs = sum(d for per in used.values() for d in per.values())
    return {
        "cores": round(secs / (samples[-1][0] - samples[0][0]), 3),
        "processes": len(used),
    }


def foreign_cores(
    samples: list[tuple[float, dict]], ours: set[int], me: int
) -> dict | None:
    """Foreign CPU during the run, from all_cpu() samples taken about every second while
    loadgen ran and once after it: everything but `ours` (shards, loadgen, public
    servers), this harness (`me`) and the harness's own children (ps, lsof, top). Each
    process's CPU is summed interval by interval (interval_cpu). Over the run: total
    cores, cores by category, and the busiest single process's cores and category. Per
    interval between two samples: the largest total and the largest single process.
    ps on macOS does not list pid 0, so the kernel's own CPU is in no figure."""
    if len(samples) < 2:
        return None

    def mine(pid: int, info: tuple) -> bool:
        return pid in ours or pid == me or info[0] == me

    wall = samples[-1][0] - samples[0][0]
    if wall <= 0:
        return None
    run = interval_cpu(samples, mine)
    by_cat: dict[str, float] = {}
    for per in run.values():
        for cat, d in per.items():
            by_cat[cat] = by_cat.get(cat, 0.0) + d
    # a process's total over the run, under the category it spent most of it in
    procs = [(max(per, key=per.get), sum(per.values())) for per in run.values()]
    top = max(procs, key=lambda x: x[1], default=("none", 0.0))
    iv_total, iv_proc = 0.0, 0.0
    for (ta, sa), (tb, sb) in zip(samples, samples[1:], strict=False):
        if tb <= ta:
            continue
        d = interval_deltas(sa, sb, mine)
        iv_total = max(iv_total, sum(x[1] for x in d.values()) / (tb - ta))
        iv_proc = max(iv_proc, max((x[1] for x in d.values()), default=0.0) / (tb - ta))
    return {
        "cores": round(sum(by_cat.values()) / wall, 3),
        "by_category": {k: round(v / wall, 3) for k, v in sorted(by_cat.items())},
        "max_process_cores": round(top[1] / wall, 3),
        "max_process_category": top[0],
        "interval_max_total_cores": round(iv_total, 3),
        "interval_max_process_cores": round(iv_proc, 3),
        "samples": len(samples),
        "seconds": round(wall, 3),
    }


SERIES_FIELDS = [
    "t_s",
    "interval_s",
    "indexing_cores",
    "file_indexing_cores",
    "app_content_cores",
    "foreign_cores",
]


def indexing_detail(
    samples: list[tuple[float, dict]], ours: set[int], me: int, t_start: float | None
) -> dict | None:
    """Since 2026-12-29 (--indexing-detail; bench/predictions/2026-12-29-m4-grpc-submsec.md),
    in no claim. From the same all_cpu() samples as `foreign` and `spotlight`: no new
    sampling. `parts_cores`: the indexing category's cores over the run by part
    (INDEXING_PARTS; summed interval by interval as spotlight_cores does, so the parts add
    up to `spotlight.cores` but for rounding; "unknown" only for a sample without parts).
    `series`: per interval between two samples, SERIES_FIELDS: the interval's end in
    seconds from `t_start` (the harness's start; the first sample if None), its length,
    the indexing category's cores, each part's, and the foreign total's cores (the
    processes `foreign` counts)."""
    if len(samples) < 2:
        return None
    wall = samples[-1][0] - samples[0][0]
    if wall <= 0:
        return None

    def mine(pid: int, info: tuple) -> bool:
        return pid in ours or pid == me or info[0] == me

    def not_indexing(pid: int, info: tuple) -> bool:
        return info[1] != "spotlight"

    origin = samples[0][0] if t_start is None else t_start
    total: dict[str, float] = dict.fromkeys(PART_NAMES, 0.0)
    series = []
    for (ta, sa), (tb, sb) in zip(samples, samples[1:], strict=False):
        names = getattr(sb, "parts", {})
        per: dict[str, float] = dict.fromkeys(PART_NAMES, 0.0)
        for pid, (_, d) in interval_deltas(sa, sb, not_indexing).items():
            part = names.get(pid, "unknown")
            per[part] = per.get(part, 0.0) + d
        for part, d in per.items():
            total[part] = total.get(part, 0.0) + d
        if tb <= ta:
            continue
        dt = tb - ta
        fsum = sum(x[1] for x in interval_deltas(sa, sb, mine).values())
        series.append(
            [
                round(tb - origin, 3),
                round(dt, 3),
                round(sum(per.values()) / dt, 3),
                round(per["file_indexing"] / dt, 3),
                round(per["app_content"] / dt, 3),
                round(fsum / dt, 3),
            ]
        )
    return {
        "parts_cores": {
            k: round(v / wall, 3) for k, v in total.items() if k in PART_NAMES or v > 0
        },
        "series_fields": SERIES_FIELDS,
        "series": series,
    }


_PREVENTED = re.compile(r"\(sleep prevented by (.*)\)\s*$")


def public_power(line: str) -> str:
    """A pmset line as committed: a list of processes preventing sleep becomes their count
    and categories, in order; any other line is kept."""
    m = _PREVENTED.search(line or "")
    if not m:
        return line
    cats = [category(n.strip()) for n in m.group(1).split(",")]
    return line[: m.start()] + f"(sleep prevented by {len(cats)} processes: {', '.join(cats)})"


def public_machine(m: dict) -> dict:
    """A machine() sample as committed (BENCH-PROTOCOL): process categories, never names.
    over_half_core and resident_1gb entries keep pid, CPU and RSS with the name's category,
    top10 lines become "pcpu rss category", and pmset's sleep-prevented list becomes
    categories. CPU figures are unchanged."""
    out = dict(m)
    out["over_half_core"] = [
        {"pid": x["pid"], "pcpu": x["pcpu"], "category": category(x["comm"])}
        for x in m.get("over_half_core", [])
    ]
    out["resident_1gb"] = [
        {"pid": x["pid"], "rss_mb": x["rss_mb"], "pcpu": x["pcpu"], "category": category(x["comm"])}
        for x in m.get("resident_1gb", [])
    ]
    top = []
    for line in m.get("top10", []):
        f = line.split(None, 2)
        if len(f) == 3:
            top.append(f"{f[0]} {f[1]} {category(f[2])}")
    out["top10"] = top
    if "power" in m:
        out["power"] = public_power(m["power"])
    return out


def machine(ours: set[int]) -> dict:
    """What else runs: 1-min load, processes over half a core, 1 GB+ resident."""
    out = subprocess.run(
        ["ps", "-Ao", "pid=,pcpu=,rss=,comm="], capture_output=True, text=True
    ).stdout
    busy, big = [], []
    for line in out.splitlines():
        f = line.split(None, 3)
        if len(f) < 4:
            continue
        pid, pcpu, rss, comm = int(f[0]), float(f[1]), int(f[2]), f[3]
        if pid in ours:
            continue
        name = os.path.basename(comm)
        if pcpu >= 50:
            busy.append({"pid": pid, "pcpu": pcpu, "comm": name})
        if rss >= 1 << 20:  # KiB
            big.append({"pid": pid, "rss_mb": rss // 1024, "pcpu": pcpu, "comm": name})
    top = subprocess.run(["ps", "-Ao", "pcpu,rss,comm", "-r"], capture_output=True, text=True)
    return {
        "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "cpubusy": cpubusy(),
        "load_1m": round(os.getloadavg()[0], 2),
        "over_half_core": busy,
        "resident_1gb": big,
        "top10": [" ".join(x.split()[:2] + [os.path.basename(x.split(None, 2)[2])])
                  for x in top.stdout.splitlines()[1:11] if len(x.split(None, 2)) == 3],  # fmt: skip
        "memory_free_pct": memory_free(),
        "swap": run_text(["sysctl", "-n", "vm.swapusage"]),
        "power": run_text(["pmset", "-g", "batt"]).splitlines()[0] if run_text(["pmset", "-g", "batt"]) else "",
    }


def run_text(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()


def cpubusy() -> float | None:
    """Busy cores now (~/Projects/bin/cpubusy, a 1 s top sample)."""
    t = run_text([os.path.expanduser("~/Projects/bin/cpubusy")])
    try:
        return float(t)
    except ValueError:
        return None


def memory_free() -> int | None:
    m = re.search(r"free percentage: (\d+)%", run_text(["memory_pressure", "-Q"]))
    return int(m.group(1)) if m else None


def cool_down(limit: float = 1.5, cap_s: float = 180) -> dict:
    """BENCH-PROTOCOL: wait until at most `limit` cores are busy, at most `cap_s`."""
    t0 = time.monotonic()
    v = cpubusy()
    while (v is None or v > limit) and time.monotonic() - t0 < cap_s:
        time.sleep(5)
        v = cpubusy()
    return {"waited_s": round(time.monotonic() - t0, 1), "cpubusy": v, "limit": limit,
            "cap_s": cap_s, "quiet_gate_met": v is not None and v <= limit}  # fmt: skip


def free_port() -> int:
    """exchange_sdk.ports.free_port(): below the kernel's ephemeral range, checked free, never
    the same twice. It used to bind port 0 and release it, a port from the ephemeral range
    that anything could take before the shard bound it (issue 225)."""
    return ac.free_port()


def wait_port(port: int, proc: subprocess.Popen, timeout: float = 20) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"shard exited rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} not ready")


def run_once(a, arm: str, idx: int, work: Path, client: str = "", extra=()) -> dict:
    server = a.build / "src" / "server" / "exchange_server"
    loadgen = a.build / "src" / "server" / "loadgen"
    shards, bports, gports = [], [], []
    for i in range(3):
        d = work / f"{client}{arm}{idx}-s{i}"
        d.mkdir()
        bp, gp = free_port(), free_port()
        gports.append(gp)
        args = [str(server), "--port", str(gp), "--shard", str(i), "--shards", "3",
                "--symbols", str(a.symbols), "--log-dir", str(d), "--binary-port", str(bp)]  # fmt: skip
        if arm == "echo":
            args.append("--echo")
        p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        shards.append((p, d))
        bports.append(bp)
    try:
        for (p, _), bp in zip(shards, bports, strict=True):
            wait_port(bp, p)
        pids = [p.pid for p, _ in shards]
        public = {str(port): listening(port) for port in PUBLIC_PORTS}
        cooled = cool_down(a.gate, a.gate_cap_s) if a.cool_down else None
        pub_pids = [x for v in public.values() for x in v]
        before = machine(set(pids))
        detail = getattr(a, "indexing_detail", False)
        me = [os.getpid()] if detail else []  # the harness, under --indexing-detail
        c0 = proc_cpu(pids + pub_pids + me)
        sampler0 = list(SAMPLER)
        js = work / f"{client}{arm}{idx}-lg.json"
        ports = bports if a.mode == "binary" else gports
        lg_args = [str(loadgen), "--targets", ",".join(f"127.0.0.1:{p}" for p in ports),
                   "--input", str(a.input), "--rate", str(a.rate), "--warmup", str(a.warmup),
                   "--mode", a.mode, "--json", str(js), *a.loadgen_args, *extra]  # fmt: skip
        if a.mode == "binary":
            lg_args += ["--binary-client", "shared"]
        t0 = time.monotonic()
        lg = subprocess.Popen(
            lg_args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        samples, shard_samples, lg_cpu, fg = [], [], [], []
        while lg.poll() is None:
            fg.append((time.monotonic(), all_cpu()))
            ts = thread_cpu(lg.pid)
            if ts:
                samples.append((time.monotonic(), ts))
            pc = proc_cpu([lg.pid]).get(lg.pid)
            if pc is not None:
                lg_cpu.append((time.monotonic(), pc))
            shard_samples.append((time.monotonic(), [thread_cpu(p) for p in pids]))
            time.sleep(1.0)
        wall = time.monotonic() - t0
        fg.append((time.monotonic(), all_cpu()))
        sampler1 = list(SAMPLER)
        foreign = foreign_cores(fg, set(pids) | {lg.pid} | set(pub_pids), os.getpid())
        lg_out = lg.stdout.read()
        c1 = proc_cpu(pids + pub_pids + me)
        after = machine(set(pids))
        error = None
        if lg.returncode != 0 or not js.exists():
            # recorded as a failed run (the prediction's addendum): no rerun, the set goes on
            error = f"loadgen rc={lg.returncode}, json {'written' if js.exists() else 'missing'}"
            print(f"{client} {arm} {idx}: {error}\n{lg_out[-2000:]}", flush=True)
        res = json.loads(js.read_text()) if js.exists() else None
    finally:
        for p, _ in shards:
            p.send_signal(signal.SIGTERM)
        for p, _ in shards:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
    threads = thread_rates(samples)
    shard_threads = [
        thread_rates([(t, per[i]) for t, per in shard_samples]) for i in range(len(pids))
    ]
    row = {
        "arm": arm,
        "run": idx,
        "wall_s": round(wall, 3),
        "loadgen": res,
        "shard_cpu_s": [round(c1[p] - c0[p], 3) for p in pids],
        "shard_cores": [round((c1[p] - c0[p]) / wall, 3) for p in pids],
        "loadgen_thread_cores": [round(x, 3) for x in threads[:4]],
        "loadgen_threads": len(threads),
        # The loadgen process's CPU between its first and last 1 s sample (ps time):
        # every thread, whether or not the per-thread list above could follow it
        # (gRPC's pool starts and stops threads, and ps -M has no thread ids).
        "loadgen_cores": (
            round((lg_cpu[-1][1] - lg_cpu[0][1]) / (lg_cpu[-1][0] - lg_cpu[0][0]), 3)
            if len(lg_cpu) >= 2
            else None
        ),
        "loadgen_cpu_samples": len(lg_cpu),
        "loadgen_thread_cores_sum": round(sum(threads), 3),
        # each shard's four busiest threads over the loadgen's run (ps -M samples)
        "shard_thread_cores": [[round(x, 3) for x in t[:4]] for t in shard_threads],
        "shard_threads": [len(t) for t in shard_threads],
        # Spotlight's CPU over the run (mds, mds_stores, mdworker, spotlightknowledged, ...):
        # total cores and how many processes, no names
        "spotlight": spotlight_cores(fg),
        # Every other process's CPU while loadgen ran, by category (foreign_cores)
        "foreign": foreign,
        "public_servers": {
            port: {
                "pids": v,
                "cores": round(
                    sum(c1[x] - c0[x] for x in v if x in c0 and x in c1) / wall, 3
                ),
            }
            for port, v in public.items()
        },
        "cool_down": cooled,
        "machine_before": public_machine(before),
        "machine_after": public_machine(after),
    }
    if detail:
        # in no claim (bench/predictions/2026-12-29-m4-grpc-submsec.md): the indexing
        # category by part and per interval, and the harness's own cost while loadgen ran
        ind = indexing_detail(
            fg, set(pids) | {lg.pid} | set(pub_pids), os.getpid(), getattr(a, "t_start", None)
        )
        if ind is not None and getattr(a, "t_start", None) is not None:
            ind["loadgen_start_s"] = round(t0 - a.t_start, 3)
        row["indexing"] = ind
        h = os.getpid()
        row["sampler"] = {
            # the harness process, ps cumulative time over the run (as shard_cores)
            "harness_cores": (
                round((c1[h] - c0[h]) / wall, 3) if h in c0 and h in c1 and wall > 0 else None
            ),
            # its ps calls while loadgen ran (all_cpu, ps -M, ps -o): reaped-child CPU
            "ps_children_cores": round((sampler1[0] - sampler0[0]) / wall, 4) if wall > 0 else None,
            "ps_calls": sampler1[1] - sampler0[1],
        }
    if error is not None:
        row["error"] = error
    if arm == "engine":
        replay = a.build / "src" / "replay" / "replay"
        same = []
        for i, (_, d) in enumerate(shards):
            out = work / f"re-{client}{idx}-{i}.bin"
            r = subprocess.run([str(replay), str(d / "input.bin"), "--out", str(out)],
                               capture_output=True, text=True)  # fmt: skip
            same.append(
                r.returncode == 0
                and out.read_bytes() == (d / "events.bin").read_bytes()
            )
        row["logs_replay_identical"] = same
    return row


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--no-cool-down", dest="cool_down", action="store_false")
    ap.add_argument("--gate", type=float, default=1.5,
                    help="cool-down: wait until at most this many cores are busy (default 1.5)")
    ap.add_argument("--gate-cap-s", type=float, default=180,
                    help="cool-down: run anyway after this many seconds (default 180)")  # fmt: skip
    ap.add_argument("--mode", default="binary", choices=["binary", "stream", "unary"],
                    help="loadgen --mode; stream and unary use the shards' gRPC ports")  # fmt: skip
    ap.add_argument("--loadgen-args", default="", help="more loadgen flags, space-separated")
    ap.add_argument("--indexing-detail", action="store_true",
                    help="rows also record the indexing category by part and per "
                         "interval, and the harness's own CPU (in no claim)")  # fmt: skip
    ap.add_argument(
        "--client",
        action="append",
        default=[],
        metavar="NAME=ARGS",
        help="a client variant: more loadgen flags for its runs (repeatable)",
    )
    a = ap.parse_args(argv)
    a.t_start = time.monotonic()
    a.build, a.input = a.build.resolve(), a.input.resolve()
    a.loadgen_args = a.loadgen_args.split()
    clients = {}
    for c in a.client:
        name, sep, args = c.partition("=")
        if not sep or not name.isidentifier() or name in clients:
            ap.error(f"--client {c!r}: want NAME=ARGS, each NAME once")
        clients[name] = args.split()
    a.clients = clients
    order = client_order(list(clients), a.repeat)
    rows = []
    work = Path(tempfile.mkdtemp(prefix="m4_3shard-"))
    # Spotlight is asked to leave the shards' logs alone (a full Spotlight core ran through
    # the first gRPC client run, 2026-12-17). The input's directory gets the same file by hand.
    (work / ".metadata_never_index").touch()
    try:
        count: dict[tuple[str, str], int] = {}
        for block, client, arm in order:
            idx = count.get((client, arm), 0)
            count[(client, arm)] = idx + 1
            try:
                r = run_once(a, arm, idx, work, client, clients.get(client, ()))
            except Exception as e:  # noqa: BLE001 - a failed run is a row (no rerun)
                msg = str(e).replace(str(Path.home()), "~")[:300]
                r = {"arm": arm, "run": idx, "error": f"{type(e).__name__}: {msg}"}
                print(f"{client} {arm} {idx}: failed: {r['error']}", flush=True)
            rows.append(r)
            if clients:
                r["client"], r["block"] = client, block
            lg = r.get("loadgen")
            if "error" not in r:
                print(f"{client} {arm} {r['run']}: achieved {lg['achieved_rate']:.0f} rtt p99 "
                      f"{lg['rtt']['p99_ns'] / 1e3:.0f} us, shards {r['shard_cores']}, "
                      f"loadgen {r['loadgen_cores']} cores in {r['loadgen_threads']} threads, "
                      f"busiest {r['loadgen_thread_cores'][:2]}", flush=True)  # fmt: skip
            a.out.write_text(json.dumps(doc(a, order, rows), indent=1) + "\n")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


def client_order(clients: list[str], repeat: int) -> list[tuple[int, str, str]]:
    """(block, client, arm) for every run. With no clients: engine, echo, echo,
    engine, ... as before. With clients: block k runs them rotated left by k, and
    client number i goes engine then echo in block k if k + i is even, else echo then
    engine, so a client's arm order alternates from block to block."""
    out = []
    for k in range(repeat):
        if not clients:
            arms = ("engine", "echo") if k % 2 == 0 else ("echo", "engine")
            out += [(k, "", arm) for arm in arms]
            continue
        rot = clients[k % len(clients) :] + clients[: k % len(clients)]
        for c in rot:
            arms = ("engine", "echo") if (k + clients.index(c)) % 2 == 0 else ("echo", "engine")
            out += [(k, c, arm) for arm in arms]
    return out


def doc(a, order: list[tuple[int, str, str]], rows: list[dict]) -> dict:
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout
    dirty = subprocess.run(
        ["git", "status", "--porcelain", "--", "src", "proto", "CMakeLists.txt"],
        capture_output=True, text=True,
    ).stdout  # fmt: skip
    return {
        "cpu_model": subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
        ).stdout.strip(),
        "cores": {
            "performance": int(
                subprocess.run(
                    ["sysctl", "-n", "hw.perflevel0.physicalcpu"],
                    capture_output=True,
                    text=True,
                ).stdout
            ),  # fmt: skip
            "efficiency": int(
                subprocess.run(
                    ["sysctl", "-n", "hw.perflevel1.physicalcpu"],
                    capture_output=True,
                    text=True,
                ).stdout
            ),  # fmt: skip
        },
        "platform": platform.platform(),
        "commit": commit.strip(),
        # uncommitted changes under src/, proto/ or CMakeLists.txt when the result was written
        "source_dirty": bool(dirty.strip()),
        "input": a.input.name,
        "symbols": a.symbols,
        "shards": 3,
        "rate": a.rate,
        "warmup": a.warmup,
        "gate": {"busy_cores": a.gate, "cap_s": a.gate_cap_s} if a.cool_down else None,
        "mode": a.mode,
        "loadgen_args": a.loadgen_args,
        "clients": a.clients,
        "order": [arm for _, _, arm in order] if not a.clients else [list(x) for x in order],
        "rows": rows,
    }


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
