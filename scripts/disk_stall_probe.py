#!/usr/bin/env python3
"""Does storing a state image stall the appends of other files on the same disk?

  disk_stall_probe.py [DIR] [SECONDS_PER_SLOT]

No server runs. Three appender processes (three replicas on one runner's disk) each
write a 320-byte record to their own log 5,000 times a second and time every write().
A fourth process stores a 12.6 MB image every 1.3 s, for the three in turn, and right
after it rewrites that replica's 200 KB log tail (a new file renamed over the old
one), as a replica's loop does after an image. How the image is stored is the variant:

  none          no image and no rewrite: the appends alone
  write_only    the image is written to a new file and nothing else
  sync_replace  written, fsynced, renamed over the old image (main at 2689482)
  replace       written, renamed over the old image with no fsync (--image-on-loop)
  swap          written; the old image renamed away, the new one renamed into the
                free name, the old one unlinked. No fsync, no rename over a file.

Each variant runs for one slot, then the five again in reverse order, with 2 s of
quiet between slots. Per variant and slot: the appends' longest write and how many took
over 1 ms and over 10 ms, and the publisher's longest step. For the prediction that
follows bench/predictions/2026-12-13-image-publish-off-loop.md.
"""

import json
import os
import shutil
import sys
import tempfile
import time

VARIANTS = ["none", "write_only", "sync_replace", "replace", "swap"]
ROOT = sys.argv[1] if len(sys.argv) > 1 else None
SLOT = float(sys.argv[2]) if len(sys.argv) > 2 else 15.0
GAP = 2.0
PERIOD = 1.3  # one image somewhere every 1.3 s: three replicas, each every 4 s
IMAGE = os.urandom(12_600_000)
TAIL = os.urandom(200_000)
RECORD = os.urandom(320)


def ms_since(t: float) -> float:
    return (time.perf_counter() - t) * 1e3


def appender(d: str, i: int, stop_at: float) -> None:
    """Appends until stop_at (time.time()); keeps every write over 0.1 ms."""
    fd = os.open(f"{d}/r{i}.log", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    slow, n = [], 0
    while time.time() < stop_at:
        t = time.perf_counter()
        os.write(fd, RECORD)
        dt = ms_since(t)
        n += 1
        if dt > 0.1:
            slow.append((time.time(), round(dt, 3)))
        time.sleep(0.0002)
    os.close(fd)
    with open(f"{d}/appender{i}.json", "w") as f:
        json.dump({"writes": n, "slow": slow}, f)


def write_file(path: str, data: bytes, sync: bool) -> dict:
    out = {}
    t = time.perf_counter()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    os.write(fd, data)
    out["write"] = ms_since(t)
    if sync:
        t = time.perf_counter()
        os.fsync(fd)
        out["fsync"] = ms_since(t)
    os.close(fd)
    return out


def store_image(d: str, i: int, variant: str) -> dict:
    snap, staged = f"{d}/r{i}.snap", f"{d}/r{i}.snap.staged"
    if variant == "write_only":
        steps = write_file(staged, IMAGE, False)
        return steps
    steps = write_file(staged, IMAGE, variant == "sync_replace")
    if variant == "swap":
        t = time.perf_counter()
        os.rename(snap, snap + ".old")
        os.rename(staged, snap)
        steps["rename"] = ms_since(t)
        t = time.perf_counter()
        os.unlink(snap + ".old")
        steps["unlink"] = ms_since(t)
    else:
        t = time.perf_counter()
        os.rename(staged, snap)
        steps["rename"] = ms_since(t)
    return steps


def rewrite_tail(d: str, i: int) -> float:
    t = time.perf_counter()
    write_file(f"{d}/r{i}.tail.tmp", TAIL, False)
    os.rename(f"{d}/r{i}.tail.tmp", f"{d}/r{i}.tail")
    return ms_since(t)


def publisher(d: str, slots: list[dict]) -> None:
    for s in slots:
        steps: list[dict] = []
        k = 0
        while time.time() < s["start"]:
            time.sleep(0.005)
        while time.time() + PERIOD < s["end"]:
            due = s["start"] + k * PERIOD
            while time.time() < due:
                time.sleep(0.002)
            if s["variant"] != "none":
                one = store_image(d, k % 3, s["variant"])
                one["rewrite"] = rewrite_tail(d, k % 3)
                steps.append({a: round(b, 3) for a, b in one.items()})
            k += 1
        s["steps"] = steps
    with open(f"{d}/publisher.json", "w") as f:
        json.dump(slots, f)


def main() -> None:
    d = tempfile.mkdtemp(prefix="diskstall-", dir=ROOT)
    try:
        for i in range(3):
            write_file(f"{d}/r{i}.snap", IMAGE, True)
            write_file(f"{d}/r{i}.tail", TAIL, True)
        order = VARIANTS + VARIANTS[::-1]
        t0 = time.time() + 1.0
        slots = [
            {
                "variant": v,
                "start": t0 + j * (SLOT + GAP),
                "end": t0 + j * (SLOT + GAP) + SLOT,
            }
            for j, v in enumerate(order)
        ]
        stop_at = slots[-1]["end"] + 0.5
        kids = []
        for i in range(3):
            pid = os.fork()
            if pid == 0:
                appender(d, i, stop_at)
                os._exit(0)
            kids.append(pid)
        pid = os.fork()
        if pid == 0:
            publisher(d, slots)
            os._exit(0)
        kids.append(pid)
        for pid in kids:
            _, status = os.waitpid(pid, 0)
            if status != 0:
                raise SystemExit(f"child {pid} ended with status {status}")
        with open(f"{d}/publisher.json") as f:
            slots = json.load(f)
        apps = []
        for i in range(3):
            with open(f"{d}/appender{i}.json") as f:
                apps.append(json.load(f))
        for j, s in enumerate(slots):
            per = []
            for a in apps:
                xs = [dt for (t, dt) in a["slow"] if s["start"] <= t < s["end"]]
                per.append(
                    {
                        "max_ms": max(xs, default=0.0),
                        "over_1ms": sum(x > 1 for x in xs),
                        "over_10ms": sum(x > 10 for x in xs),
                    }
                )
            s["slot"] = j
            s["appends"] = per
            s["append_max_ms"] = max(p["max_ms"] for p in per)
            s["appenders_over_10ms"] = sum(p["over_10ms"] > 0 for p in per)
            s["step_max_ms"] = {
                k: max(x[k] for x in s["steps"] if k in x)
                for k in ("write", "fsync", "rename", "unlink", "rewrite")
                if any(k in x for x in s["steps"])
            }
            s["images"] = len(s["steps"])
        out = {
            "slot_seconds": SLOT,
            "writes_per_appender": [a["writes"] for a in apps],
            "slots": slots,
        }
        for s in slots:
            print(
                f"{s['slot']:2} {s['variant']:13} images {s['images']:2}  "
                f"append max {s['append_max_ms']:8.2f} ms  "
                f"over 1 ms {sum(p['over_1ms'] for p in s['appends']):5}  "
                f"over 10 ms {sum(p['over_10ms'] for p in s['appends']):4}  "
                f"steps {s['step_max_ms']}"
            )
        print("==STALL_JSON_BEGIN")
        print(json.dumps(out))
        print("==STALL_JSON_END")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
