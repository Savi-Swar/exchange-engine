#!/usr/bin/env python3
"""Where the 10-shard RTT tail waits: the instrumented diagnosis of
bench/predictions/2026-12-24-tenshard-diag.md (exploratory, not scored).

  tenshard_diag.py run --build BUILD --input FLOW --out OUT.json [--set plan|arms] [--only NAME,...]
                       [--work DIR] [--scale F]
  tenshard_diag.py build OUT.json --run-id ID=JOB.json [ID=JOB.json ...] --commit SHA
  tenshard_diag.py check OUT.json

`run` (Linux: /proc, schedstat, taskset) is one job on one runner: ROUNDS in order.
Each round has a fresh unreplicated shard (one binary worker) and loadgen
--binary-client tick (50 us, --pace file, 8 connections) on loopback, as one cell of
the 10-shard run. It writes the shard's order trace (Batch, LogWrite, LogFlush:
src/server/order_trace.h), the client trace (loadgen --trace) and a 10 ms /proc
sampler. They are reduced on the runner to aggregates (`reduce`), and OUT.json is
rewritten after every round. Per-request rows never leave the runner: the trace files
are deleted once reduced. --scale F multiplies every window (a smoke: --scale 0.02).

`build` puts the jobs' OUT.json files into one result, with each job's verdicts under
the plan's decision rules (`verdicts`) and the jobs' agreement (`agree`). `check`
recomputes the verdicts from the embedded rounds and compares.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (/proc helpers, ports, cpu model)

PLAN = "bench/predictions/2026-12-24-tenshard-diag.md"
SYMBOLS = 8
TICK_US = 50
HOT_NS = 2_000_000  # a bin is hot when its largest RTT is over 2 ms
BIN_NS = 10_000_000  # 10 ms bins (by send time) and sampler period
ONSET_LEAD_NS = 50_000_000  # the onset window starts 50 ms before an episode
INPUT_MATCH = 50_000  # messages: an episode in round 1 matched in round 6
SHARE_DOMINANT = 0.6


# The plan's round table. trace: the shard's order trace (the client trace is kept in
# every round: loadgen takes those times anyway). target: the scored load (1M/s per
# shard) or the same rig at another rate; "different" rounds are other loads.
# extra: server flags of a diagnosis arm; group: "plan" (the plan's eight rounds, `run`'s
# default) or "arms" (the separation arms of the 2026-12-24 addendum, `run --set arms`,
# which runs them after an r1m of the same job).
def _rd(
    name, rate, seconds, trace=True, logs=True, pin=False, load="target", extra=(), group="plan"
):
    return {"name": name, "rate": rate, "seconds": seconds, "trace": trace, "logs": logs,
            "pin": pin, "load": load, "extra": list(extra), "group": group}  # fmt: skip


BUF_1M = ("--log-buffer-bytes", str(1 << 20))  # a real 1 MiB stdio buffer per log
RESERVE = ("--initial-orders", str(1 << 19))  # no pool or id-map growth up to 524,288 per book
# Every round's shard gets the reserve the study ran with (65,536 orders, 131,072 id slots
# per book) before its own flags. Since 2026-12-30 the server's id map starts at 1,024
# without the flag; the flag sets both, so the rounds reproduce the 2026-12-25 server and
# DEFAULT_RESERVE below still holds. A round's own --initial-orders comes later and wins.
STUDY_RESERVE = ("--initial-orders", str(1 << 16))


ROUNDS = [
    _rd("r1m", 1_000_000, 10.0),
    _rd("r1m-short", 1_000_000, 6.25),
    _rd("r1.25m", 1_250_000, 5.0),
    _rd("r1m-nolog", 1_000_000, 10.0, logs=False),
    _rd("r1m-pinned", 1_000_000, 10.0, pin=True),
    _rd("r1m-untraced", 1_000_000, 10.0, trace=False),
    _rd("r0.75m", 750_000, 10.0, load="different"),
    _rd("r0.5m", 500_000, 10.0, load="different"),
    _rd("r1m-buf1m", 1_000_000, 10.0, extra=BUF_1M, group="arms"),
    _rd("r1m-reserve", 1_000_000, 10.0, extra=RESERVE, group="arms"),
    _rd("r1m-both", 1_000_000, 10.0, extra=BUF_1M + RESERVE, group="arms"),
]
ARMS = {"r1m-buf1m": "buf1m_arm", "r1m-reserve": "reserve_arm", "r1m-both": "both_arm"}
# What the books reserve per book, as the server reads them back (book_reserve): the
# default BookConfig, and the reserve arm's 524,288 orders (id map: 2x, a power of two).
DEFAULT_RESERVE = {"orders": 1 << 16, "id_slots": 1 << 17}
ARM_RESERVE = {"orders": 1 << 19, "id_slots": 1 << 20}
# Input positions where each book's pool and id map double, read off the scored input's
# resting count (0.32 resting orders per message; 8 books of 65,536, 131,072, 262,144):
# the addendum's H-growth. An episode "at a growth position" starts within 5% of one.
GROWTH_POSITIONS = (1_634_000, 3_268_000, 6_536_000)
GROWTH_TOL = 0.05
LONGEST_APPLIES = 20  # per round
OFF_CPU = ("preempted", "blocked")  # the plan's one label "worker off CPU", two in code

KIND_BATCH, KIND_LOGWRITE, KIND_LOGFLUSH = 6, 7, 8
WORKER, SENDER, READER = "bin-work-0", "lg-send-0", "lg-read-0"


# ---------------------------------------------------------------- topology, pinning


def siblings() -> dict[int, tuple[int, ...]]:
    """{cpu: the CPUs of its physical core} from sysfs (Linux); {} elsewhere."""
    out: dict[int, tuple[int, ...]] = {}
    base = Path("/sys/devices/system/cpu")
    for d in sorted(base.glob("cpu[0-9]*")):
        f = d / "topology" / "thread_siblings_list"
        if f.exists():
            out[int(d.name[3:])] = parse_cpulist(f.read_text())
    return out


def parse_cpulist(text: str) -> tuple[int, ...]:
    """'0-1,4' -> (0, 1, 4)."""
    cpus: list[int] = []
    for part in text.strip().split(","):
        if not part:
            continue
        lo, _, hi = part.partition("-")
        cpus.extend(range(int(lo), int(hi or lo) + 1))
    return tuple(sorted(cpus))


def pin_sets(sib: dict[int, tuple[int, ...]]) -> tuple[list[int], list[int]]:
    """(shard CPUs, loadgen CPUs): the shard on the first CPU of one physical core, the
    loadgen on every CPU of another, so the worker shares its core with neither of
    loadgen's threads. One core only: shard on its first CPU, loadgen on the rest."""
    cores = sorted({c for c in sib.values()})
    if len(cores) >= 2:
        return [cores[0][0]], list(cores[1])
    cpus = sorted(sib) or [0]
    return [cpus[0]], cpus[1:] or cpus


def topology() -> dict:
    lscpu = subprocess.run(["lscpu", "-e"], capture_output=True, text=True)
    sib = siblings()
    return {
        "lscpu_e": lscpu.stdout if lscpu.returncode == 0 else None,
        "siblings": {str(k): list(v) for k, v in sib.items()},
        "threads_per_core": max((len(v) for v in sib.values()), default=None),
    }


# ---------------------------------------------------------------- the 10 ms sampler


def _read(path: str) -> str | None:
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def find_tid(pid: int, comm: str) -> int | None:
    try:
        for t in os.listdir(f"/proc/{pid}/task"):
            if (_read(f"/proc/{pid}/task/{t}/comm") or "").strip() == comm:
                return int(t)
    except OSError:
        pass
    return None


class Sampler(threading.Thread):
    """Every BIN_NS: for each named thread its schedstat (on-CPU ns, runqueue-wait ns)
    and the CPU it is on; every CPU's /proc/stat line (steal among them); Dirty and
    Writeback; the PSI totals. Samples are kept in memory (one round: ~1,500)."""

    def __init__(self, threads: dict[str, tuple[int, str]]):
        super().__init__(daemon=True)
        self.want = threads  # label -> (pid, comm)
        self.tids: dict[str, int] = {}
        self.samples: list[dict] = []
        self.stop_ev = threading.Event()

    def run(self) -> None:
        nxt = time.monotonic_ns()
        while not self.stop_ev.is_set():
            self.samples.append(self.sample())
            nxt += BIN_NS
            delay = (nxt - time.monotonic_ns()) / 1e9
            if delay > 0:
                self.stop_ev.wait(delay)
            else:
                nxt = time.monotonic_ns()

    def stop(self) -> list[dict]:
        self.stop_ev.set()
        self.join(timeout=5)
        return self.samples

    def sample(self) -> dict:
        s: dict = {"t": time.monotonic_ns(), "th": {}}
        for label, (pid, comm) in self.want.items():
            tid = self.tids.get(label)
            if tid is None:
                tid = find_tid(pid, comm)
                if tid is None:
                    continue
                self.tids[label] = tid
            ss = _read(f"/proc/{pid}/task/{tid}/schedstat")
            st = _read(f"/proc/{pid}/task/{tid}/stat")
            if not ss or not st:
                continue
            s["th"][label] = thread_sample(ss, st)
        stat = _read("/proc/stat") or ""
        s["cpus"] = {
            int(ln.split()[0][3:]): [int(x) for x in ln.split()[1:9]]
            for ln in stat.splitlines()
            if ln.startswith("cpu") and ln[3:4].isdigit()
        }
        mem = _read("/proc/meminfo") or ""
        for ln in mem.splitlines():
            if ln.startswith(("Dirty:", "Writeback:")):
                s[ln.split(":")[0].lower()] = int(ln.split()[1])
        for res in ("cpu", "io", "memory"):
            p = _read(f"/proc/pressure/{res}")
            if p:  # "some avg10=.. total=<us>"
                s["psi_" + res] = int(p.splitlines()[0].rsplit("total=", 1)[1])
        return s


def thread_sample(schedstat: str, stat: str) -> tuple[int, int, int]:
    """(on-CPU ns, runqueue-wait ns, CPU) from a thread's schedstat and stat files."""
    run, wait = (int(x) for x in schedstat.split()[:2])
    cpu = int(stat.rsplit(")", 1)[1].split()[36])  # field 39: processor
    return run, wait, cpu


def sampler_intervals(samples: list[dict], sib: dict[int, tuple[int, ...]]) -> list[dict]:
    """Per interval between consecutive samples: its midpoint and length, each named
    thread's on-CPU and runqueue-wait shares and its CPU at the interval's end, steal
    share on the worker's CPU, whether worker and sender (or reader) sat on one
    physical core, and Dirty kB."""
    out = []
    for a, b in zip(samples, samples[1:], strict=False):
        dt = b["t"] - a["t"]
        if dt <= 0:
            continue
        iv: dict = {"mid": (a["t"] + b["t"]) // 2, "dt": dt}
        for label in (WORKER, SENDER, READER):
            if label in a["th"] and label in b["th"]:
                (r0, w0, _), (r1, w1, cpu) = a["th"][label], b["th"][label]
                iv[label] = {"run": (r1 - r0) / dt, "wait": (w1 - w0) / dt, "cpu": cpu}
        wk = iv.get(WORKER)
        if wk:
            c = wk["cpu"]
            if c in a.get("cpus", {}) and c in b.get("cpus", {}):
                d = [y - x for x, y in zip(a["cpus"][c], b["cpus"][c], strict=True)]
                tot = sum(d)
                iv["steal"] = d[7] / tot if tot > 0 else 0.0
            core = sib.get(c, (c,))
            for other, key in (
                (SENDER, "same_core_sender"),
                (READER, "same_core_reader"),
            ):
                if other in iv:
                    iv[key] = iv[other]["cpu"] in core
        if "dirty" in b:
            iv["dirty_kb"] = b["dirty"]
        out.append(iv)
    return out


# ---------------------------------------------------------------- reduction


def _np():
    import numpy as np

    return np


def read_trace(path: Path, kind: str):
    """(records, header) of a shard (kind 'server') or loadgen ('client') trace."""
    np = _np()
    import order_trace_report as otr

    magic, dt = (
        (otr.SERVER_MAGIC, otr.SERVER_DT) if kind == "server" else (otr.CLIENT_MAGIC, otr.CLIENT_DT)
    )
    return (
        otr.read(path, magic, dt)
        if path.exists()
        else (np.zeros(0, dt), [magic, dt.itemsize, 0, 0])
    )


def pct(a, qs=(50, 90, 99, 99.9)) -> dict:
    np = _np()
    if len(a) == 0:
        return {}
    v = np.percentile(a, qs, method="higher")
    out = {
        f"p{str(q).replace('.', '')}_us": round(float(x) / 1e3, 1)
        for q, x in zip(qs, v, strict=True)
    }
    out["max_us"] = round(float(a.max()) / 1e3, 1)
    out["mean_us"] = round(float(a.mean()) / 1e3, 1)
    return out


def join_batches(client, batches):
    """For each client record, the index of the Batch carrying it (by symbol and tag),
    -1 if none. Batches of one connection follow on in tag order."""
    np = _np()
    out = np.full(len(client), -1, np.int64)
    for sym in np.unique(client["sym"]):
        bi = np.nonzero(batches["sym"] == sym)[0]
        if len(bi) == 0:
            continue
        bi = bi[np.argsort(batches["seq"][bi], kind="stable")]
        first, n = batches["seq"][bi], batches["idx"][bi]
        ci = np.nonzero(client["sym"] == sym)[0]
        k = np.searchsorted(first, client["seq"][ci], side="right") - 1
        ok = (k >= 0) & (client["seq"][ci] < first[np.clip(k, 0, None)] + n[np.clip(k, 0, None)])
        out[ci[ok]] = bi[k[ok]]
    return out


def reduce(
    client, server, intervals: list[dict], start_ns: int, rate: float, window_s: float
) -> dict:
    """Aggregates of one round: RTT and its three segments (when the shard was traced),
    a 10 ms series, the log writes and flushes, and the episodes with their labels."""
    np = _np()
    out: dict = {"requests": int(len(client))}
    if len(client) == 0:
        return out
    sent, got = client["sent"].astype(np.int64), client["got"].astype(np.int64)
    rtt = got - sent
    out["rtt"] = pct(rtt)
    p99 = float(np.percentile(rtt, 99, method="higher"))
    batches = server[server["kind"] == KIND_BATCH]
    traced = len(batches) > 0
    seg = None
    if traced:
        j = join_batches(client, batches)
        ok = j >= 0
        out["joined"] = int(ok.sum())
        bt = batches["t"][j[ok]]
        seg = {
            "wait_in": np.zeros(len(client), np.int64),
            "pass": np.zeros(len(client), np.int64),
            "wait_out": np.zeros(len(client), np.int64),
        }
        seg["wait_in"][ok] = bt[:, 1] - sent[ok]
        seg["pass"][ok] = bt[:, 3] - bt[:, 1]
        seg["wait_out"][ok] = got[ok] - bt[:, 3]
        out["segments"] = {k: pct(v[ok]) for k, v in seg.items()}
        tail = ok & (rtt >= p99)
        tot = float(rtt[tail].sum()) or 1.0
        out["tail_shares"] = {k: round(float(v[tail].sum()) / tot, 4) for k, v in seg.items()}
        # the longest applies (t[2] - t[1]: recv returned to the batch applied, under
        # mu_), each with its input position (the first request's send time x rate)
        # and size: where the order path itself took long, e.g. a pool or id-map growth
        apply_ns = batches["t"][:, 2] - batches["t"][:, 1]
        first_sent = np.full(len(batches), np.iinfo(np.int64).max, np.int64)
        np.minimum.at(first_sent, j[ok], sent[ok])
        top = np.argsort(apply_ns, kind="stable")[::-1][:LONGEST_APPLIES]
        out["longest_applies"] = [
            {
                "apply_us": round(float(apply_ns[i]) / 1e3, 1),
                "at_ms": round(float(batches["t"][i, 1] - start_ns) / 1e6, 1),
                "input_position": (
                    int((first_sent[i] - start_ns) / 1e9 * rate)
                    if first_sent[i] != np.iinfo(np.int64).max
                    else None
                ),
                "requests": int(batches["idx"][i]),
            }
            for i in top
        ]
        out["applies"] = pct(apply_ns, (50, 99, 99.9))
        out["batches"] = {
            "count": int(len(batches)),
            "requests_mean": round(float(batches["idx"].mean()), 2),
            "requests_max": int(batches["idx"].max()),
            "left_unsent_share": round(float((batches["t"][:, 4] > 0).mean()), 5),
        }
    lw = server[server["kind"] == KIND_LOGWRITE]
    lw_dur = lw["t"][:, 1] - lw["t"][:, 0]
    out["log_writes"] = {
        "count": int(len(lw)),
        "by_type": {"input": int((lw["type"] == 0).sum()), "events": int((lw["type"] == 1).sum())},
        # each log's stdio buffer as its writes report it (None: that log made no write)
        "buffer_bytes_by_type": {
            name: (int(lw["t"][lw["type"] == k, 2].max()) if (lw["type"] == k).any() else None)
            for k, name in ((0, "input"), (1, "events"))
        },
        "buffer_bytes": int(lw["t"][:, 2].max()) if len(lw) else None,
        **pct(lw_dur, (50, 99)),
    }
    fl = server[server["kind"] == KIND_LOGFLUSH]
    fl_hold, fl_wait = fl["t"][:, 3] - fl["t"][:, 1], fl["t"][:, 1] - fl["t"][:, 0]
    out["flushes"] = {
        "count": int(len(fl)),
        "hold": pct(fl_hold, (50, 99)),
        "lock_wait": pct(fl_wait, (50, 99)),
    }

    # the 10 ms series, by send time from the round's start
    nb = max(1, int(np.ceil(window_s * 1e9 / BIN_NS)) + 1)
    b = np.clip((sent - start_ns) // BIN_NS, 0, nb - 1)
    cnt = np.bincount(b, minlength=nb)
    mx = np.zeros(nb, np.int64)
    np.maximum.at(mx, b, rtt)
    excess = np.clip(rtt - HOT_NS, 0, None)
    exb = np.bincount(b, weights=excess, minlength=nb)
    series: dict = {
        "bin_ms": BIN_NS // 1_000_000,
        "count": cnt.tolist(),
        "rtt_max_us": (mx // 1000).tolist(),
        "rtt_mean_us": np.round(
            np.bincount(b, weights=rtt, minlength=nb) / np.maximum(cnt, 1) / 1e3, 1
        ).tolist(),
    }
    if seg is not None:
        for k, v in seg.items():
            series[k + "_mean_us"] = np.round(
                np.bincount(b, weights=v, minlength=nb) / np.maximum(cnt, 1) / 1e3, 1
            ).tolist()
        bb = np.clip((batches["t"][:, 1] - start_ns) // BIN_NS, 0, nb - 1)
        bc = np.bincount(bb, minlength=nb)
        series["batches"] = bc.tolist()
        series["requests_per_batch"] = np.round(
            np.bincount(bb, weights=batches["idx"], minlength=nb) / np.maximum(bc, 1), 1
        ).tolist()
    ivb = [(int((iv["mid"] - start_ns) // BIN_NS), iv) for iv in intervals]
    ivb = [(k, iv) for k, iv in ivb if 0 <= k < nb]

    def ser(f):
        col = [None] * nb
        for k, iv in ivb:
            v = f(iv)
            if v is not None:
                col[k] = round(v, 3) if isinstance(v, float) else v
        return col

    series["worker_run"] = ser(lambda iv: iv.get(WORKER, {}).get("run"))
    series["worker_wait"] = ser(lambda iv: iv.get(WORKER, {}).get("wait"))
    series["worker_cpu"] = ser(lambda iv: iv.get(WORKER, {}).get("cpu"))
    series["sender_cpu"] = ser(lambda iv: iv.get(SENDER, {}).get("cpu"))
    series["reader_run"] = ser(lambda iv: iv.get(READER, {}).get("run"))
    series["reader_wait"] = ser(lambda iv: iv.get(READER, {}).get("wait"))
    series["steal"] = ser(lambda iv: iv.get("steal"))
    series["same_core_sender"] = ser(lambda iv: iv.get("same_core_sender"))
    series["dirty_kb"] = ser(lambda iv: iv.get("dirty_kb"))
    out["series"] = series

    # episodes: runs of hot bins with gaps of at most one bin
    hot = mx > HOT_NS
    eps, k = [], 0
    while k < nb:
        if not hot[k]:
            k += 1
            continue
        s0 = e0 = k
        while e0 + 1 < nb and (hot[e0 + 1] or (e0 + 2 < nb and hot[e0 + 2])):
            e0 += 1
        e0 = max(i for i in range(s0, e0 + 1) if hot[i])
        eps.append((s0, e0))
        k = e0 + 1
    total_ex = float(exb.sum()) or 1.0
    on_core = [iv for _, iv in ivb if "same_core_sender" in iv]
    episodes = []
    for s0, e0 in eps:
        pk = s0 + int(np.argmax(mx[s0 : e0 + 1]))
        t_start = start_ns + s0 * BIN_NS
        # the onset window: ONSET_LEAD_NS before the episode to the end of its peak bin,
        # clipped at the round's start (the sampler starts 0.5 s early, while the worker
        # still idles; addendum of 2026-12-24)
        on0 = max(t_start - ONSET_LEAD_NS, start_ns)
        on1 = start_ns + (pk + 1) * BIN_NS
        ep: dict = {
            "start_ms": s0 * BIN_NS // 1_000_000,
            "end_ms": (e0 + 1) * BIN_NS // 1_000_000,
            "peak_ms": pk * BIN_NS // 1_000_000,
            "peak_rtt_us": int(mx[pk] // 1000),
            "input_position": int(s0 * BIN_NS / 1e9 * rate),
            "weight": round(float(exb[s0 : e0 + 1].sum()) / total_ex, 4),
        }
        if seg is not None:
            sel = (b >= s0) & (b <= e0) & (rtt > HOT_NS)
            tot = float(rtt[sel].sum()) or 1.0
            ep["shares"] = {k2: round(float(v[sel].sum()) / tot, 3) for k2, v in seg.items()}
        win = [iv for iv in intervals if on0 <= iv["mid"] < on1]
        if win:
            w = [iv[WORKER] for iv in win if WORKER in iv]
            ep["worker_run"] = round(sum(x["run"] for x in w) / len(w), 3) if w else None
            ep["worker_wait"] = round(sum(x["wait"] for x in w) / len(w), 3) if w else None
            st = [iv["steal"] for iv in win if "steal" in iv]
            ep["steal"] = round(sum(st) / len(st), 3) if st else None
            sc = [iv["same_core_sender"] for iv in win if "same_core_sender" in iv]
            ep["same_core_sender"] = round(sum(sc) / len(sc), 3) if sc else None
        if traced:
            fh = [
                (int(fl["t"][i, 3]), int(fl_hold[i]))
                for i in range(len(fl))
                if fl_hold[i] >= 1_000_000 and on0 <= fl["t"][i, 3] < on1
            ]
            ep["flush_hold_us"] = max((h // 1000 for _, h in fh), default=0)
            ep["flush_release_to_start_ms"] = (
                round(min(abs(t_start - t) for t, _ in fh) / 1e6, 2) if fh else None
            )
            lws = [int(lw_dur[i]) for i in range(len(lw)) if on0 <= lw["t"][i, 0] < on1]
            ep["log_write_max_us"] = max(lws, default=0) // 1000
            # the longest apply that began (recv returned) in the onset window
            inw = np.nonzero((batches["t"][:, 1] >= on0) & (batches["t"][:, 1] < on1))[0]
            if len(inw):
                i = int(inw[np.argmax(apply_ns[inw])])
                ep["apply_max_us"] = round(float(apply_ns[i]) / 1e3, 1)
                ep["apply_max_input_position"] = (
                    int((first_sent[i] - start_ns) / 1e9 * rate)
                    if first_sent[i] != np.iinfo(np.int64).max
                    else None
                )
        episodes.append(ep)
    outside = [iv["same_core_sender"] for iv in on_core if not _in_any(iv["mid"], eps, start_ns)]
    out["same_core_sender_outside_episodes"] = (
        round(sum(outside) / len(outside), 3) if outside else None
    )
    out["episodes"] = episodes
    out["excess_ms"] = round(total_ex / 1e6, 1)
    # the reader around the tail's answers (rule 3)
    if len(client):
        tail_got = got[rtt >= p99]
        rb = set(((tail_got - start_ns) // BIN_NS).tolist())
        rw = [iv[READER] for k2, iv in ivb if k2 in rb and READER in iv]
        out["reader_at_tail"] = (
            {
                "run": round(sum(x["run"] for x in rw) / len(rw), 3),
                "wait": round(sum(x["wait"] for x in rw) / len(rw), 3),
            }
            if rw
            else None
        )
    return out


def _in_any(t: int, eps: list[tuple[int, int]], start_ns: int) -> bool:
    return any(start_ns + s * BIN_NS <= t < start_ns + (e + 1) * BIN_NS for s, e in eps)


# ---------------------------------------------------------------- the decision rules


def label(ep: dict, outside_same_core: float | None) -> str:
    """Rule 2: the first label that fits an episode's onset window."""
    rel = ep.get("flush_release_to_start_ms")
    if ep.get("flush_hold_us", 0) >= 1000 and rel is not None and rel <= 10:
        return "flush"
    if ep.get("log_write_max_us", 0) >= 1000:
        return "log_write"
    run, wait = ep.get("worker_run"), ep.get("worker_wait")
    if run is not None and run < 0.8:
        return "preempted" if (wait or 0) > 0.1 else "blocked"
    if (ep.get("steal") or 0) >= 0.10:
        return "steal"
    sc = ep.get("same_core_sender")
    if sc is not None and sc >= 0.5 and outside_same_core is not None and outside_same_core < 0.2:
        return "placement"
    if ep.get("input_matched"):
        return "input_state"
    if run is not None and run >= 0.95:
        return "unattributed_on_cpu"
    return "unlabelled"


def segment(shares: dict | None) -> str:
    if not shares:
        return "unknown"
    for k, name in (
        ("wait_in", "shard_queue"),
        ("wait_out", "reader"),
        ("pass", "batch"),
    ):
        if shares.get(k, 0) >= SHARE_DOMINANT:
            return name
    return "mixed"


def p99_of(row: dict) -> float | None:
    r = (row.get("reduced") or {}).get("rtt") or {}
    return r.get("p99_us")


def verdicts(job: dict) -> dict:
    """The plan's rules 1 to 6 on one job's rounds."""
    rows = {r["name"]: r for r in job["rounds"] if not r.get("skipped")}
    red = {n: r.get("reduced") or {} for n, r in rows.items()}
    v: dict = {}
    # rule 1: tail segment shares pooled over the traced rounds 1 to 3
    core = [n for n in ("r1m", "r1m-short", "r1.25m") if red.get(n, {}).get("tail_shares")]
    if core:
        pooled = {
            k: round(sum(red[n]["tail_shares"][k] for n in core) / len(core), 4)
            for k in ("wait_in", "pass", "wait_out")
        }
        v["tail_shares"] = pooled
        v["segment"] = segment(pooled)
    else:
        v["segment"] = "unknown"
    # rule 2: episode labels, weights pooled (each round's weights sum to 1)
    r1, r6 = red.get("r1m", {}), red.get("r1m-untraced", {})
    r6_pos = [e["input_position"] for e in r6.get("episodes", [])]
    p99s = {n: p99_of(r) for n, r in rows.items()}
    short_ok = (
        p99s.get("r1m")
        and p99s.get("r1m-short") is not None
        and p99s["r1m-short"] <= 0.5 * p99s["r1m"]
    )
    weights: dict[str, float] = {}
    for n in core:
        out_sc = red[n].get("same_core_sender_outside_episodes")
        for e in red[n].get("episodes", []):
            e2 = dict(e)
            e2["input_matched"] = bool(
                n == "r1m"
                and short_ok
                and any(abs(e["input_position"] - p) <= INPUT_MATCH for p in r6_pos)
            )
            lab = label(e2, out_sc)
            weights[lab] = weights.get(lab, 0.0) + e["weight"] / len(core)
    v["label_weights"] = {k: round(x, 4) for k, x in sorted(weights.items())}
    # the cause: preempted and blocked sum as the plan's "worker off CPU" (both stay in
    # label_weights); a core round with no episode adds no weight (addendum)
    merged: dict[str, float] = {}
    for k, x in weights.items():
        key = "worker_off_cpu" if k in OFF_CPU else k
        merged[key] = merged.get(key, 0.0) + x
    v["cause_weights"] = {k: round(x, 4) for k, x in sorted(merged.items())}
    top = max(merged.items(), key=lambda kv: kv[1], default=(None, 0.0))
    v["cause"] = top[0] if top[1] >= SHARE_DOMINANT else ("several" if weights else "none")
    # the flush period: episode starts at multiples of 200 ms +- 20 ms of each other
    starts = sorted(e["start_ms"] for e in r1.get("episodes", []))
    gaps = [b - a for a, b in zip(starts, starts[1:], strict=False)]
    v["flush_period_gaps"] = (
        round(sum(1 for g in gaps if min(g % 200, 200 - g % 200) <= 20) / len(gaps), 3)
        if gaps
        else None
    )
    # rule 3: the reader
    if v["segment"] == "reader":
        ra = [red[n].get("reader_at_tail") for n in core if red[n].get("reader_at_tail")]
        if ra:
            wait = sum(x["wait"] for x in ra) / len(ra)
            v["reader"] = "cpu_contention" if wait >= 0.1 else "slow_per_answer"
    # rule 4: the arms against the mean of rounds 1 and 6
    base = [p for p in (p99s.get("r1m"), p99s.get("r1m-untraced")) if p]
    if base:
        b = sum(base) / len(base)
        v["base_p99_us"] = round(b, 1)
        for n, key in (("r1m-nolog", "logs"), ("r1m-pinned", "placement")):
            p = p99s.get(n)
            if p is None:
                continue
            v[key + "_arm"] = (
                "implicated" if p <= 0.5 * b else "worse" if p >= 2 * b else "not_implicated"
            )
    # rule 5: the trace's own cost
    if p99s.get("r1m") and p99s.get("r1m-untraced"):
        ratio = p99s["r1m"] / p99s["r1m-untraced"]
        v["trace_p99_ratio"] = round(ratio, 3)
        v["trace_perturbs"] = ratio > 2 or ratio < 0.5
    # rule 7 (addendum): the separation arms against the same job's r1m. An arm counts
    # only if its round, and the job's r1m, show what they were meant to have (addendum
    # of the re-read); otherwise it reads "void" and the job is run again
    if p99s.get("r1m"):
        base_bad = arm_problems(rows["r1m"])
        for n, key in ARMS.items():
            p = p99s.get(n)
            if p is None:
                continue
            bad = base_bad + arm_problems(rows[n])
            if bad:
                v[key] = "void"
                v.setdefault("void", {})[n] = bad
                continue
            ratio = p / p99s["r1m"]
            v[key + "_p99_ratio"] = round(ratio, 3)
            v[key] = "implicated" if ratio <= 0.5 else "worse" if ratio >= 2 else "not_implicated"
    v["growth_weight"] = {
        n: round(growth_weight(red[n]), 4) for n in red if red[n].get("episodes") is not None
    }
    # rule 6: other loads
    v["other_loads"] = {
        n: {"p99_us": p99s.get(n), "under_2ms": (p99s.get(n) or 1e9) < 2000}
        for n in ("r0.75m", "r0.5m")
        if n in rows
    }
    return v


def arm_problems(row: dict) -> list[str]:
    """What a round of an arm job shows against what its flags (the round table's, not the
    record's) were meant to give: the books' reserve and each log's stdio buffer."""
    extra = next(r["extra"] for r in ROUNDS if r["name"] == row["name"])
    want = ARM_RESERVE if RESERVE[0] in extra else DEFAULT_RESERVE
    out = []
    if row.get("book_reserve") != want:
        out.append(f"{row['name']}: book_reserve {row.get('book_reserve')}, not {want}")
    buf = ((row.get("reduced") or {}).get("log_writes") or {}).get("buffer_bytes_by_type") or {}
    if BUF_1M[0] in extra:
        ok = all(buf.get(k) == 1 << 20 for k in ("input", "events"))
    else:
        ok = all(buf.get(k) and buf[k] != 1 << 20 for k in ("input", "events"))
    if not ok:
        out.append(f"{row['name']}: log buffers {buf or None}")
    return out


def growth_weight(red: dict) -> float:
    """Share of a round's episode weight in episodes that start near a growth position."""
    return sum(
        e["weight"]
        for e in red.get("episodes", [])
        if any(abs(e["input_position"] - g) <= GROWTH_TOL * g for g in GROWTH_POSITIONS)
    )


# Which set's jobs vote on which conclusion: rules 1 to 6 read the plan's jobs only, rule 7
# the arm jobs only (an arm job's one r1m round also gets a segment and a cause; it does
# not vote on them). The set is the job file's "set", written by `run --set`.
VOTE_KEYS = {
    "plan": ("segment", "cause", "logs_arm", "placement_arm"),
    "arms": tuple(ARMS.values()),
}
JOBS_PER_SET = 3


def strict_majority(vals: list) -> str | None:
    """The value at least 2 of vals share when no other value has as many, else None.
    No set iteration: the answer cannot depend on hash order or on the order of vals."""
    counts: dict = {}
    for x in vals:
        counts[x] = counts.get(x, 0) + 1
    top = max(counts.values(), default=0)
    winners = [x for x, c in counts.items() if c == top]
    return winners[0] if top >= 2 and len(winners) == 1 else None


def agree(jobs: dict[str, dict]) -> dict:
    """A conclusion needs 2 of its set's jobs (3 per set) to agree, a tie or no pair is
    'mixed'; a job without the verdict (a skipped round) does not vote."""
    out = {}
    for name, keys in VOTE_KEYS.items():
        mine = [j for j in jobs.values() if j.get("set") == name]
        for key in keys:
            vals = [j["verdicts"].get(key) for j in mine]
            vals = [x for x in vals if x is not None]
            if not vals:
                continue
            best = strict_majority(vals)
            out[key] = best if best is not None else "mixed"
    return out


def set_round_names(name: str) -> list[str]:
    """The rounds a job of a set runs (cmd_run's pick): plan, its group; arms, r1m and the
    arms. A job's set label must name the rounds it holds."""
    return [r["name"] for r in ROUNDS if (r["group"] == "plan" if name == "plan"
            else r["name"] == "r1m" or r["group"] == "arms")]  # fmt: skip


def set_problems(jobs: dict[str, dict]) -> list[str]:
    """build and check take exactly 3 finished jobs of each set (the plan does not say what
    happens otherwise; the addendum: refuse, and run a failed job again at the same commit)."""
    bad = []
    for rid, j in sorted(jobs.items()):
        if j.get("set") not in VOTE_KEYS:
            bad.append(f"job {rid} has set {j.get('set')!r}, not plan or arms")
        if j.get("set") in VOTE_KEYS and not j.get("partial"):
            names = [r.get("name") for r in j.get("rounds") or []]
            if names != set_round_names(j["set"]):
                bad.append(f"job {rid} is labelled {j['set']} but holds rounds {names}")
        if j.get("partial"):
            bad.append(f"job {rid} did not finish (partial)")
        elif j.get("set") == "arms" and j.get("rounds") is not None:
            void = verdicts(j).get("void")
            if void:
                bad.append(f"job {rid} is void ({'; '.join(sum(void.values(), []))})")
    # one job file under two run ids: two real jobs never record the same rounds
    seen: dict[str, str] = {}
    for rid, j in sorted(jobs.items()):
        key = json.dumps(j.get("rounds"), sort_keys=True)
        if key in seen:
            bad.append(f"jobs {seen[key]} and {rid} hold the same rounds (one job twice)")
        else:
            seen[key] = rid
    for name in VOTE_KEYS:
        n = sum(1 for j in jobs.values() if j.get("set") == name)
        if n != JOBS_PER_SET:
            bad.append(f"the {name} set has {n} jobs, needs {JOBS_PER_SET}")
    return bad


# ---------------------------------------------------------------- one round, one job


def server_cmd(build: Path, rd: dict, d: Path, port: int, bport: int, srv_pin) -> list[str]:
    """The shard of one round: unreplicated, one binary worker, its flags from the round."""
    pre_srv = ["taskset", "-c", ",".join(map(str, srv_pin))] if srv_pin else []
    srv_cmd = pre_srv + [str(build / "src/server/exchange_server"), "--port", str(port),
               "--shard", "0", "--shards", "1", "--symbols", str(SYMBOLS),
               "--binary-port", str(bport), "--binary-threads", "1"]  # fmt: skip
    if rd["logs"]:
        srv_cmd += ["--log-dir", str(d / "log")]
    if rd["trace"]:
        srv_cmd += ["--order-trace", "--order-trace-file", str(d / "srv-trace.bin")]
    srv_cmd += list(STUDY_RESERVE) + rd.get("extra", [])
    return srv_cmd


def loadgen_cmd(build: Path, inp: Path, rd: dict, d: Path, bport: int, lg_pin, count: int,
                start_ms: int) -> list[str]:  # fmt: skip
    """The scored run's tick client: file pacing, client trace, a wall-clock start."""
    pre_lg = ["taskset", "-c", ",".join(map(str, lg_pin))] if lg_pin else []
    j = d / "loadgen.json"
    return pre_lg + [str(build / "src/server/loadgen"), "--targets", f"127.0.0.1:{bport}",
               "--input", str(inp), "--count", str(count), "--mode", "binary",
               "--binary-client", "tick", "--binary-tick-us", str(TICK_US),
               "--rate", str(rd["rate"]), "--pace", "file", "--json", str(j),
               "--trace", str(d / "lg-trace.bin"), "--start-at-unix-ms", str(start_ms)]  # fmt: skip


def one_round(a, rd: dict, sib, work: Path) -> dict:
    d = work / rd["name"]
    subprocess.run(["rm", "-rf", str(d)], check=False)
    (d / "log").mkdir(parents=True)
    count = int(rd["rate"] * rd["seconds"])
    port, bport = ac.free_port(), ac.free_port()
    srv_pin, lg_pin = pin_sets(sib) if rd["pin"] else (None, None)
    srv_cmd = server_cmd(a.build, rd, d, port, bport, srv_pin)
    row: dict = {**rd, "count": count, "pinned": {"shard": srv_pin, "loadgen": lg_pin}}
    err = (d / "server.err").open("w")
    srv = lg = None
    try:
        srv = subprocess.Popen(srv_cmd, stderr=err)
        ac.wait_listening(bport, proc=srv)
        start_ms = int(time.time() * 1000) + 4000  # loadgen reads its input first
        j = d / "loadgen.json"
        cmd = loadgen_cmd(a.build, a.input, rd, d, bport, lg_pin, count, start_ms)
        row["cmd"] = " ".join(cmd[cmd.index(str(a.build / "src/server/loadgen")) + 1 :])
        lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        sampler = Sampler(
            {
                WORKER: (srv.pid, WORKER),
                SENDER: (lg.pid, SENDER),
                READER: (lg.pid, READER),
            }
        )
        time.sleep(max(0.0, start_ms / 1000 - time.time() - 0.5))
        sampler.start()
        time.sleep(max(0.0, start_ms / 1000 - time.time()))
        c0, th0, m0 = ac.proc_cpu_s(srv.pid), ac.threads_cpu(srv.pid), ac.machine_cpu()
        lg0 = ac.proc_cpu_s(lg.pid)
        t0 = time.time()
        rc, lg_cpu = ac.wait_rusage(lg, a.timeout)
        wall = time.time() - t0
        samples = sampler.stop()
        c1, th1, m1 = ac.proc_cpu_s(srv.pid), ac.threads_cpu(srv.pid), ac.machine_cpu()
        row["loadgen_rc"] = rc
        row["loadgen_stderr_tail"] = lg.stderr.read().decode(errors="replace")[-600:]
        lj = json.loads(j.read_text()) if j.exists() else {}
        row["loadgen"] = {k: v for k, v in lj.items() if k in LOADGEN_KEYS}
        row["loadgen_cpu_s"] = round(lg_cpu - (lg0 or 0.0), 3)
        row["server_cpu_s"] = round(c1 - c0, 3) if c0 is not None and c1 is not None else None
        row["server_threads"] = ac.threads_delta(th0, th1, wall)
        row["busy_cores"] = ac.busy_cores(m0, m1)
        row["wall_s"] = round(wall, 3)
        row["samples"] = len(samples)
    finally:
        held = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if lg is not None and lg.poll() is None:
            lg.kill()
            lg.wait()
        if srv is not None and srv.poll() is None:
            srv.send_signal(signal.SIGTERM)
            try:
                srv.wait(timeout=60)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait()
        err.close()
        signal.signal(signal.SIGTERM, held)
    row["server_rc"] = srv.returncode
    srv_err = (d / "server.err").read_text(errors="replace")
    row["server_stderr_head"], row["server_stderr_tail"] = srv_err[:600], srv_err[-600:]
    # the books' own reserves as the server read them from its books after building them
    # (printed with --order-trace or an arm flag): rule 7 counts an arm only if they match
    m = re.search(r"books reserve: (\d+) orders, (\d+) id slots", srv_err)
    row["book_reserve"] = {"orders": int(m[1]), "id_slots": int(m[2])} if m else None
    if rd["logs"]:
        import ten_shards_cell as tsc

        row["replay"] = tsc.replay_check(
            SimpleNamespace(build=a.build, timeout=a.timeout), d / "log"
        )
    client, _ = read_trace(d / "lg-trace.bin", "client")
    server, sh = read_trace(d / "srv-trace.bin", "server")
    row["server_trace"] = {
        "records": int(len(server)),
        "dropped": int(sh[3]) if len(sh) > 3 else 0,
    }
    start = int(lj.get("start_steady_ns") or 0)
    row["reduced"] = reduce(
        client,
        server,
        sampler_intervals(samples, sib),
        start,
        rd["rate"],
        rd["seconds"],
    )
    subprocess.run(["rm", "-rf", str(d)], check=False)  # per-request files stay on the runner
    return row


LOADGEN_KEYS = (
    "messages", "errors", "status_frames", "seconds", "achieved_rate", "offered_rate",
    "max_behind_schedule_ns", "binary_sends", "rtt", "response_time", "start_steady_ns",
    "start_unix_ns", "end_unix_ns", "binary_stalled_connections", "binary_send_stalled_connections",
)  # fmt: skip


def cmd_run(a) -> int:
    only = set(a.only.split(",")) if a.only else None
    pick = (lambda r: r["name"] in only) if only else (
        (lambda r: r["group"] == "plan") if a.set == "plan"
        else (lambda r: r["name"] == "r1m" or r["group"] == "arms")
    )  # fmt: skip
    rounds = [dict(r, seconds=r["seconds"] * a.scale) for r in ROUNDS if pick(r)]
    need = max(int(r["rate"] * r["seconds"]) for r in rounds)
    have = a.input.stat().st_size // 48
    if have < need:
        raise SystemExit(f"--input has {have} messages, a round needs {need}")
    sib = siblings()
    doc = {
        "kind": "tenshard-diag-job",
        "plan": PLAN,
        "cpu_model": ac.cpu_model(),
        "nproc": len(os.sched_getaffinity(0))
        if hasattr(os, "sched_getaffinity")
        else os.cpu_count(),
        "topology": topology(),
        "input_messages": have,
        "scale": a.scale,
        # the set whose conclusions this job votes on; an --only job votes on none
        "set": "only" if only else a.set,
        "partial": True,
        "rounds": [],
    }
    a.work.mkdir(parents=True, exist_ok=True)
    for rd in rounds:
        row = one_round(a, {"load": "target", **rd}, sib, a.work)
        doc["rounds"].append(row)
        a.out.write_text(json.dumps(doc, indent=1))  # raw JSON after every round
        red = row.get("reduced", {})
        print("ROUND_JSON " + json.dumps({
            "name": row["name"], "rc": row.get("loadgen_rc"), "rtt": red.get("rtt"),
            "tail_shares": red.get("tail_shares"), "episodes": len(red.get("episodes", [])),
            "excess_ms": red.get("excess_ms"),
        }, separators=(",", ":")), flush=True)  # fmt: skip
    doc["partial"] = False
    doc["verdicts"] = verdicts(doc)
    a.out.write_text(json.dumps(doc, indent=1))
    print("VERDICTS " + json.dumps(doc["verdicts"]), flush=True)
    return 0


# ---------------------------------------------------------------- build / check


def coarse(series: dict, factor: int = 5) -> dict:
    """The committed result keeps the series at 50 ms (the job artifact has 10 ms)."""
    out = {"bin_ms": series.get("bin_ms", 10) * factor}
    for k, col in series.items():
        if k == "bin_ms" or not isinstance(col, list):
            continue
        chunks = [col[i : i + factor] for i in range(0, len(col), factor)]
        vals = []
        for ch in chunks:
            xs = [x for x in ch if x is not None]
            if not xs:
                vals.append(None)
            elif k in ("count", "batches"):
                vals.append(sum(xs))
            elif k.endswith("_max_us"):
                vals.append(max(xs))
            elif k.endswith("_cpu"):
                vals.append(xs[-1])
            else:
                vals.append(round(sum(xs) / len(xs), 3))
        out[k] = vals
    return out


def build(jobs: dict[str, dict], commit: str, job_commits: dict | None = None) -> dict:
    out_jobs = {}
    for rid, job in jobs.items():
        j = json.loads(json.dumps(job))
        if job_commits and rid in job_commits:
            j["commit"] = job_commits[rid]
        for r in j["rounds"]:
            red = r.get("reduced") or {}
            if "series" in red:
                red["series"] = coarse(red["series"])
        j["verdicts"] = verdicts(j)
        out_jobs[rid] = j
    return {
        "kind": "tenshard-diag",
        "plan": PLAN,
        "scored": False,
        "commit": commit,
        "jobs": out_jobs,
        "agree": agree(out_jobs),
        "agree_by_model": agree_by_model(out_jobs),
    }


def agree_by_model(jobs: dict[str, dict]) -> dict:
    """agree() within each CPU model (the leads may weigh differently per model), with
    each job's verdicts listed by model so agreement across models can be read too."""
    models = sorted({j.get("cpu_model") or "unknown" for j in jobs.values()})
    out = {}
    for m in models:
        mine = {r: j for r, j in jobs.items() if (j.get("cpu_model") or "unknown") == m}
        out[m] = {"jobs": sorted(mine), "agree": agree(mine)}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--build", type=Path, required=True)
    r.add_argument("--input", type=Path, required=True)
    r.add_argument("--out", type=Path, required=True)
    r.add_argument("--work", type=Path, default=Path("/tmp/tenshard-diag-work"))
    r.add_argument("--only", default="")
    r.add_argument("--set", choices=("plan", "arms"), default="plan")
    r.add_argument("--scale", type=float, default=1.0)
    r.add_argument("--timeout", type=float, default=300.0)
    b = sub.add_parser("build")
    b.add_argument("out", type=Path)
    b.add_argument("--run-id", action="append", required=True, help="RUN=JOB.json")
    b.add_argument("--commit", required=True)
    b.add_argument("--job-commit", action="append", default=[], help="RUN=SHA the job ran at")
    c = sub.add_parser("check")
    c.add_argument("out", type=Path)
    a = ap.parse_args(argv)
    if a.cmd == "run":
        return cmd_run(a)
    if a.cmd == "build":
        jobs, paths, bad = {}, {}, []
        for item in a.run_id:
            rid, _, path = item.partition("=")
            real = str(Path(path).resolve())
            if rid in jobs:
                bad.append(f"run id {rid} given twice")
            if real in paths:
                bad.append(f"{path} given for runs {paths[real]} and {rid}")
            paths.setdefault(real, rid)
            jobs[rid] = json.loads(Path(path).read_text())
        jc = dict(item.partition("=")[::2] for item in a.job_commit)
        bad += set_problems(jobs)
        if bad:
            print("build: refused: " + "; ".join(bad))
            return 2
        a.out.write_text(json.dumps(build(jobs, a.commit, jc), indent=1) + "\n")
        print(json.dumps(json.loads(a.out.read_text())["agree"]))
        return 0
    doc = json.loads(a.out.read_text())
    bad = set_problems(doc["jobs"])
    for rid, job in doc["jobs"].items():
        if verdicts(job) != job["verdicts"]:
            bad.append(rid)
    if agree(doc["jobs"]) != doc["agree"]:
        bad.append("agree")
    if agree_by_model(doc["jobs"]) != doc.get("agree_by_model"):
        bad.append("agree_by_model")
    if bad:
        print("check: verdicts differ or jobs refused: " + ", ".join(bad))
        return 1
    print("check: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
