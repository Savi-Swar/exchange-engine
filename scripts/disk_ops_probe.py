#!/usr/bin/env python3
"""Time the file operations a replica's Raft loop did for one state image.

  disk_ops_probe.py [DIR]

No server runs. It writes files of the sizes seen at 25,000 orders/s (a 12.6 MB image,
a 6.5 MB log, a 150 KB log tail) in a temporary directory under DIR and times, 12 times
each: the rename of an unsynced image over the old one and the log rewrite behind it;
the same with the image synced first; a new file in place of the rewrite; and an
append. Used for the outcome of bench/predictions/2026-12-13-image-off-loop.md.
"""

import os
import shutil
import statistics
import sys
import tempfile
import time

d = tempfile.mkdtemp(prefix="diskops-", dir=sys.argv[1] if len(sys.argv) > 1 else None)
BIG = os.urandom(12_600_000)
MID = os.urandom(6_500_000)
SMALL = os.urandom(150_000)
N = 12


def ms(f):
    t = time.perf_counter()
    f()
    return (time.perf_counter() - t) * 1e3


def write(path, data, sync=False):
    with open(path, "wb") as f:
        f.write(data)
        if sync:
            f.flush()
            os.fsync(f.fileno())


def show(name, xs):
    xs = sorted(xs)
    med = statistics.median(xs)
    print(f"{name:58} min {xs[0]:7.2f}  med {med:7.2f}  max {xs[-1]:7.2f} ms")


snap, log = f"{d}/raft.snap", f"{d}/raft.log"
write(snap, BIG, True)
write(log, MID, True)
r = {k: [] for k in "abcdefghij"}
for i in range(N):
    # a/b: today's image-thread path. Write the image (no sync), rename it over the
    # old one, then at once rewrite the log (small file renamed over a 6.5 MB one).
    write(f"{d}/s.tmp", BIG)
    r["a"].append(ms(lambda: os.rename(f"{d}/s.tmp", snap)))

    def rewrite():
        write(f"{d}/l.tmp", SMALL)
        os.rename(f"{d}/l.tmp", log)

    r["b"].append(ms(rewrite))
    time.sleep(0.5)
    write(log, MID)  # the log grows back
    time.sleep(0.5)
    # c/d/e: the image synced first (off the loop), then the rename, then the rewrite.
    write(f"{d}/s.tmp", BIG)
    fd = os.open(f"{d}/s.tmp", os.O_RDONLY)
    r["c"].append(ms(lambda: os.fsync(fd)))
    os.close(fd)
    r["d"].append(ms(lambda: os.rename(f"{d}/s.tmp", snap)))
    r["e"].append(ms(rewrite))
    time.sleep(0.5)
    write(log, MID)
    time.sleep(0.5)

    # f/g/h: a segment roll in place of the rewrite. Create a new small file (no
    # rename), then unlink the old 6.5 MB one separately.
    def roll():
        write(f"{d}/raft.log.{i}", SMALL)

    r["f"].append(ms(roll))
    r["g"].append(ms(lambda: os.unlink(log)))
    r["h"].append(ms(lambda: os.rename(f"{d}/raft.log.{i}", log)))  # onto no file
    write(log, MID)
    time.sleep(0.5)
    # i: an append of 64 KB to the log while an unsynced image write-out is forced.
    write(f"{d}/s.tmp", BIG)
    os.rename(f"{d}/s.tmp", snap)

    def append():
        with open(log, "ab") as f:
            f.write(SMALL[:65536])

    r["i"].append(ms(append))
    time.sleep(0.5)
    r["j"].append(ms(append))
show("a rename unsynced 12.6 MB image over the old one", r["a"])
show("b   then log rewrite (150 KB renamed over 6.5 MB)", r["b"])
show("c fsync the 12.6 MB image (off the loop)", r["c"])
show("d   then rename it over the old one", r["d"])
show("e   then log rewrite (150 KB renamed over 6.5 MB)", r["e"])
show("f create+write a new 150 KB file (segment roll)", r["f"])
show("g unlink the old 6.5 MB log", r["g"])
show("h rename the new file onto no file", r["h"])
show("i append 64 KB right after an unsynced image rename", r["i"])
show("j append 64 KB, disk quiet", r["j"])
shutil.rmtree(d)
