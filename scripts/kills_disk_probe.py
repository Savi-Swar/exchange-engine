#!/usr/bin/env python3
"""Time the runner's disk and the probe's own wake-ups during the failover A/B.

  kills_disk_probe.py DATA_FILE OUT.jsonl [--period-ms 10] [--record-ms 10]

Started by soaks.yml's kills_ab job before its first block and stopped (SIGTERM) after
its last (bench/predictions/2026-12-24-failover-fsync-loop-ab.md). Every PERIOD it
overwrites one 4 KiB block of DATA_FILE, which is preallocated with written bytes
(so the file's size and allocation never change), and fdatasyncs it. That is the sync
a v2 replica's append does, so a probe sync that takes 20 ms or more says the disk the
replicas' logs are on was slow at that moment, whichever replica was waiting.

It also times its own wake-ups. It sleeps until its next due time, measured from when
the previous sync returned, so a late wake-up is time the probe was ready to run and
did not: the runner's CPUs, not its disk.

OUT gets one JSON object per line, flushed as written:
  {"type": "start", "t_ns", "period_ms", "record_ms", "cpu_model", "nproc", "mount", "disk_model",
   "backing_disks", "matrix_run", "host", "gh_run_id"}  (the last three tie the file to its
                                        runner's blocks; backing_disks: every whole disk
                                        under the filesystem, through device-mapper)
  {"type": "sync", "t_ns", "d_ns"}     a sync of record_ms or more (start, duration)
  {"type": "late", "t_ns", "late_ns"}  a wake-up record_ms or more after its due time
  {"type": "beat", "t_ns", "syncs", "hist_us"}  every 5 s: syncs so far, and how many
                                        took < 2^k us for each k (cumulative)
  {"type": "stop", "t_ns", "syncs", "hist_us"}  on SIGTERM
Times are time.monotonic_ns(): CLOCK_MONOTONIC on Linux, the clock of the chaos
harness's t_kill_ns and of the replicas' slow passes (exchange_sdk.chaos.steady_ns).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import time
from pathlib import Path

BLOCK = 4096
BLOCKS = 256
BEAT_NS = 5_000_000_000


def cpu_model(cpuinfo: Path = Path("/proc/cpuinfo")) -> str | None:
    """The first "model name" line's value; None when it can't be read (an unreadable or
    non-UTF-8 file), so the start line is still written."""
    try:
        for line in cpuinfo.read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except (OSError, ValueError):
        pass
    return None


def mount_of(path: Path, mounts: Path = Path("/proc/mounts")) -> dict | None:
    """The /proc/mounts entry with the longest mount point that holds path. None when the
    file can't be read (unreadable or non-UTF-8); a line of fewer than four fields is
    skipped. Either way the start line is still written."""
    best = None
    try:
        lines = mounts.read_text().splitlines()
    except (OSError, ValueError):
        return None
    p = str(path.resolve())
    for line in lines:
        fields = line.split()
        if len(fields) < 4:
            continue
        dev, mnt, fstype, opts = fields[:4]
        if (p == mnt or p.startswith(mnt.rstrip("/") + "/")) and (
            best is None or len(mnt) > len(best["mount"])
        ):
            best = {"device": dev, "mount": mnt, "fstype": fstype, "options": opts}
    return best


def disk_model(path: Path, sys_root: Path = Path("/sys")) -> str | None:
    """The model of the disk holding path, from /sys/dev/block/MAJ:MIN of its st_dev
    (the mount's device may be /dev/root, which names no disk). None on a stacked
    device (device-mapper, md), which has no model of its own: see backing_disks.
    Only the model file's first line is kept (a one-line model reads as before; a blank
    one is still ""). Any failure gives None, so it can never stop the probe before its
    start line."""
    try:
        dev = os.stat(path).st_dev
        node = (sys_root / "dev" / "block" / f"{os.major(dev)}:{os.minor(dev)}").resolve()
        disk = node.parent if (node / "partition").exists() else node
        lines = (disk / "device" / "model").read_text().strip().splitlines()
        return lines[0].strip() if lines else ""
    except Exception:  # noqa: BLE001 - a recorded-only field must not stop the probe
        return None


def backing_disks(path: Path, sys_root: Path = Path("/sys")) -> list[dict] | None:
    """The whole disks under the filesystem holding path, as lsblk's tree shows them:
    from the block device of its st_dev down through `slaves/` (device-mapper, md) to
    each partition's parent disk. One {"name", "model"} per disk, sorted by name, model
    None where the disk names none. A plain partition gives its one disk; a
    device-mapper root over two NVMe devices gives both.
    [] when the walk completes and finds no disk: a cycle of stacked devices, a start
    entry that resolves outside sys_root, or slaves that all lead nowhere (a slave link
    that follow() cannot resolve, whether dangling, linked to itself or behind an
    unreadable directory, is skipped the same way on every Python version). None when
    the walk cannot be made: no sysfs entry for the file's device (or that entry cannot
    be resolved), an unlistable slaves/ directory, a model file that is not UTF-8, or
    any other error while walking. A model file that cannot be read gives that disk's
    model None, not a None field.
    Only the first line of the model string is read: no serial, WWN or other identifier.
    Recorded only, never gated on, so this field can never stop the probe before its
    start line."""
    try:
        root = sys_root.resolve()
        dev = os.stat(path).st_dev
        start = follow(root / "dev" / "block" / f"{os.major(dev)}:{os.minor(dev)}")
        return disks_under(start, root) if start is not None else None
    except Exception:  # noqa: BLE001 - a recorded-only field must not stop the probe
        return None


def follow(link: Path) -> Path | None:
    """link fully resolved, or None for any link it cannot resolve: dangling, a loop, or
    behind a directory it may not read. Strict resolution, so the answer does not depend
    on the Python version: a self-link raises RuntimeError up to 3.12 and OSError from
    3.13 under strict=True."""
    try:
        return link.resolve(strict=True)
    except (OSError, RuntimeError):
        return None


def disks_under(start: Path, root: Path | None = None) -> list[dict]:
    """backing_disks from a resolved /sys block device node. With root, a link that
    resolves outside root is not followed."""
    disks: dict[str, str | None] = {}
    todo, seen = [start], set()
    while todo:
        node = todo.pop()
        if node in seen or not node.is_dir():  # a cycle, or a slave that is not a device directory
            continue
        if root is not None and not node.is_relative_to(root):  # escaped /sys
            continue
        seen.add(node)
        slaves = node / "slaves"
        under = sorted(slaves.iterdir()) if slaves.is_dir() else []
        if under:  # a stacked device: walk to what it is built on
            todo.extend(n for n in map(follow, under) if n is not None)
            continue
        # A partition's disk is its parent directory, when that is a block device
        # (has a dev file); otherwise the node stands for itself.
        part = (node / "partition").exists() and (node.parent / "dev").is_file()
        disk = node.parent if part else node
        try:
            lines = (disk / "device" / "model").read_text().strip().splitlines()
            model = lines[0].strip() if lines else None  # after strip(), line 0 is non-blank
        except OSError:
            model = None
        disks[disk.name] = model
    return [{"name": n, "model": disks[n]} for n in sorted(disks)]


class Probe:
    matrix_run: int | None = None

    def __init__(self, data: Path, out: Path, period_ms: float, record_ms: float):
        self.data, self.period_ns = data, int(period_ms * 1e6)
        self.record_ns = int(record_ms * 1e6)
        self.out = out.open("a")
        self.hist = [0] * 32  # hist[k]: syncs under 2^k us
        self.syncs = 0
        self.stop = False
        self.period_ms, self.record_ms = period_ms, record_ms

    def emit(self, obj: dict) -> None:
        self.out.write(json.dumps(obj, separators=(",", ":")) + "\n")
        self.out.flush()

    def counts(self) -> dict:
        return {
            "syncs": self.syncs,
            "hist_us": {str(2**k): n for k, n in enumerate(self.hist) if n},
        }

    def run(self) -> None:
        fd = os.open(self.data, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        os.pwrite(fd, b"\x00" * (BLOCK * BLOCKS), 0)
        os.fsync(fd)
        sync = getattr(os, "fdatasync", os.fsync)
        m = mount_of(self.data)
        self.emit(
            {
                "type": "start",
                "t_ns": time.monotonic_ns(),
                "period_ms": self.period_ms,
                "record_ms": self.record_ms,
                "cpu_model": cpu_model(),
                "nproc": os.cpu_count(),
                "mount": m,
                "disk_model": disk_model(self.data),
                "backing_disks": backing_disks(self.data),
                "matrix_run": self.matrix_run,
                "host": socket.gethostname(),
                "gh_run_id": os.environ.get("GITHUB_RUN_ID"),
            }
        )
        buf = b"\x01" * BLOCK
        k = 0
        next_beat = time.monotonic_ns() + BEAT_NS
        while not self.stop:
            t = time.monotonic_ns()
            os.pwrite(fd, buf, BLOCK * (k % BLOCKS))
            sync(fd)
            done = time.monotonic_ns()
            d = done - t
            k += 1
            self.syncs += 1
            self.hist[min(31, max(0, (d // 1000)).bit_length())] += 1
            if d >= self.record_ns:
                self.emit({"type": "sync", "t_ns": t, "d_ns": d})
            if done >= next_beat:
                self.emit({"type": "beat", "t_ns": done, **self.counts()})
                next_beat = done + BEAT_NS
            due = done + self.period_ns
            time.sleep(max(0.0, (due - time.monotonic_ns()) / 1e9))
            woke = time.monotonic_ns()
            if woke - due >= self.record_ns:
                self.emit({"type": "late", "t_ns": due, "late_ns": woke - due})
        os.close(fd)
        self.emit({"type": "stop", "t_ns": time.monotonic_ns(), **self.counts()})


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data")
    ap.add_argument("out")
    ap.add_argument("--period-ms", type=float, default=10.0)
    ap.add_argument("--record-ms", type=float, default=10.0)
    ap.add_argument("--run", type=int, default=None, help="the job's matrix run (stamped)")
    a = ap.parse_args()
    p = Probe(Path(a.data), Path(a.out), a.period_ms, a.record_ms)
    p.matrix_run = a.run

    def halt(*_):
        p.stop = True

    signal.signal(signal.SIGTERM, halt)
    signal.signal(signal.SIGINT, halt)
    p.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
