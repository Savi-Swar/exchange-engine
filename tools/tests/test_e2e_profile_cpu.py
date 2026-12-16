"""scripts/e2e_profile.py: steal split from busy, and the per-interval timeline."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import numpy as np
import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location("e2e_profile", REPO / "scripts" / "e2e_profile.py")
ep = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ep)

MS = 1_000_000


def stat(per: list[list[int]]) -> dict[str, list[int]]:
    """A /proc/stat read: per-CPU counters (CPU_FIELDS order) and their sum."""
    return {"cpu": [sum(c[i] for c in per) for i in range(8)]} | {
        f"cpu{j}": c for j, c in enumerate(per)
    }


def add(per, j, **kw):
    out = [list(c) for c in per]
    for k, v in kw.items():
        out[j][ep.CPU_FIELDS.index(k)] += v
    return out


def test_steal_is_counted_apart_from_busy():
    z = [[0] * 8, [0] * 8]
    # cpu0: 60 user, 40 idle; cpu1: 30 system, 20 softirq, 50 steal.
    b = add(add(z, 0, user=60, idle=40), 1, system=30, softirq=20, steal=50)
    br = ep.cpu_breakdown([(0, stat(z)), (100 * MS, stat(b))])
    assert br["cores"]["steal"] == pytest.approx(0.5)
    assert br["cores"]["busy"] == pytest.approx(0.6 + 0.5)
    assert br["cores"]["idle"] == pytest.approx(0.4)
    assert br["per_cpu"][1] == pytest.approx(
        {
            "cpu": 1,
            "user": 0,
            "nice": 0,
            "system": 0.3,
            "idle": 0,
            "iowait": 0,
            "irq": 0,
            "softirq": 0.2,
            "steal": 0.5,
            "busy": 0.5,
        }
    )
    assert ep.cpu_breakdown([(0, stat(z))]) is None


def timeline_case():
    """Four 100 ms intervals; the third has 0.5 cores stolen and slow orders."""
    per = [[0] * 8, [0] * 8]
    samples = [(0, stat(per))]
    for i in range(4):
        steal = 50 if i == 2 else 0
        per = add(add(per, 0, user=100), 1, user=100 - steal, steal=steal)
        samples.append(((i + 1) * 100 * MS, stat(per)))
    sent, got = [], []
    for i in range(4):
        for k in range(200):
            t = i * 100 * MS + k * 400_000
            sent.append(t)
            got.append(t + (2_000_000 if i == 2 and k % 4 == 0 else 100_000 + k * 100))
    # Outside the window, or never answered: left out.
    sent += [-5, 500 * MS, 10 * MS]
    got += [10, 501 * MS, 10 * MS]
    return samples, np.array(sent), np.array(got)


def test_the_timeline_puts_the_slow_orders_in_the_stolen_interval():
    tl = ep.cpu_timeline(*timeline_case())
    assert tl["orders"] == 800
    assert [x["orders"] for x in tl["intervals"]] == [200, 200, 200, 200]
    assert [x["steal_cores"] for x in tl["intervals"]] == [0, 0, 0.5, 0]
    assert tl["intervals"][2]["steal_max_cpu"] == 0.5
    assert tl["intervals"][2]["busy_cores"] == pytest.approx(1.5)
    assert tl["intervals"][2]["busy_per_cpu"] == [1.0, 0.5]
    assert tl["intervals"][0]["busy_max_cpu"] == 1.0
    assert tl["intervals_with_steal"] == 1
    assert tl["share_of_orders_in_steal_intervals"] == 0.25
    # The 50 slow orders (2 ms) are the window's p99 and over: all in interval 2.
    assert tl["share_of_tail_in_steal_intervals"] == 1.0
    assert tl["spearman_steal_p99"] > 0.7
    assert tl["steal_cores_max"] == 0.5


def test_no_steal_anywhere_gives_no_correlation_and_no_tail_share():
    samples, sent, got = timeline_case()
    flat = [(t, {k: [*v[:7], 0] for k, v in st.items()}) for t, st in samples]
    tl = ep.cpu_timeline(flat, sent, got)
    assert tl["intervals_with_steal"] == 0
    assert tl["share_of_tail_in_steal_intervals"] == 0.0
    assert tl["spearman_steal_p99"] is None  # steal is constant: no ranking


def test_ranks_share_ties():
    assert list(ep.rank(np.array([3.0, 1.0, 3.0, 2.0]))) == [2.5, 0.0, 2.5, 1.0]
    assert ep.spearman(np.array([1, 2, 3, 4]), np.array([10, 20, 30, 40])) == 1.0
    assert ep.spearman(np.array([1, 2]), np.array([2, 1])) is None


def test_cpu_stat_reads_this_machine_or_none():
    st = ep.cpu_stat()
    if st is None:  # no /proc (macOS)
        assert not Path("/proc/stat").exists()
        return
    assert "cpu" in st and "cpu0" in st
    assert all(len(v) == len(ep.CPU_FIELDS) for v in st.values())


def test_clock_gap_output_is_read_with_its_trailer(tmp_path):
    p = tmp_path / "gaps.csv"
    p.write_text("100,60000,0\n500000,250000,1\n# reads 123 cpu 3 threshold_ns 50000\n")
    gs, gl, sw, meta = ep.read_gaps(p)
    assert list(gs) == [100, 500000] and list(gl) == [60000, 250000]
    assert list(sw) == [False, True]
    assert meta == {"reads": 123, "cpu": 3, "threshold_ns": 50000}
    none = write(tmp_path / "none.csv", "# reads 9 cpu 0 threshold_ns 1\n")
    gs, gl, sw, meta = ep.read_gaps(none)
    assert len(gs) == 0 and meta["reads"] == 9
    assert ep.read_gaps(tmp_path / "missing.csv") is None


def write(p, text):
    p.write_text(text)
    return p


def test_an_order_overlaps_a_gap_only_if_their_spans_meet():
    gs, ge = np.array([10, 100]), np.array([20, 150])
    sent = np.array([0, 0, 21, 95, 150, 160])
    got = np.array([10, 11, 99, 101, 170, 170])
    assert list(ep.overlaps(sent, got, gs, ge)) == [False, True, False, True, False, False]
    assert not ep.overlaps(sent, got, gs[:0], ge[:0]).any()


def test_unswitched_gaps_in_the_slow_interval_mark_the_tail():
    samples, sent, got = timeline_case()
    # Interval 2 (200-300 ms): 400 us unswitched gaps over the slow orders; interval 0:
    # a 300 us gap the scheduler made (switched). Plus a short one under 100 us.
    starts = [i * 100 * MS + k * 400_000 + 50_000 for i in (2,) for k in range(0, 200, 4)]
    gs = np.array([10 * MS, 50 * MS] + starts, np.int64)
    gl = np.array([300_000, 70_000] + [400_000] * len(starts), np.int64)
    sw = np.array([True, False] + [False] * len(starts))
    tl = ep.cpu_timeline(samples, sent, got, gaps=(gs, gl, sw, {"cpu": 1, "reads": 5}))
    iv = tl["intervals"]
    assert iv[0]["gap_us"] == pytest.approx(370.0) and iv[0]["gap_unswitched_us"] == 70.0
    assert iv[2]["gap_unswitched_us"] == pytest.approx(400.0 * len(starts))
    assert iv[2]["gap_unswitched_max_us"] == 400.0 and iv[1]["gap_unswitched_max_us"] == 0.0
    cg = tl["clock_gap"]
    assert cg["cpu"] == 1
    assert cg["switched"]["gaps"] == 1 and cg["switched"]["by_length"]["200-500us"] == 1
    assert cg["unswitched"]["gaps"] == 1 + len(starts)
    assert cg["unswitched"]["by_length"]["50-100us"] == 1
    assert cg["unswitched"]["share_of_tail_overlapping_100us"] == 1.0
    # Each 400 us gap meets its slow order and the next one (sent 400 us later): 100 of 800.
    assert cg["unswitched"]["share_of_orders_overlapping_100us"] == 0.125
    assert tl["spearman_gap_unswitched_p99"] > 0.7


def test_image_events_name_the_replica_and_its_role():
    polls = [
        (0, [(0, 0), (0, 0), (0, 0)]),
        (100, [(0, 0), (1, 0), None]),
        (200, [(1, 5), (1, 0), (0, 0)]),
        (300, [(1, 5), (1, 0), (1, 0)]),
    ]
    ev = ep.image_events(polls, lead=0)
    assert ev == [
        {"t0": 0, "t1": 100, "replica": 1, "role": "follower", "kind": "image"},
        {"t0": 100, "t1": 200, "replica": 0, "role": "leader", "kind": "image"},
        {"t0": 100, "t1": 200, "replica": 0, "role": "leader", "kind": "rewrite"},
        {"t0": 200, "t1": 300, "replica": 2, "role": "follower", "kind": "image"},
    ]


def test_stall_intervals_are_matched_with_the_images_beside_them():
    samples, sent, got = timeline_case()
    # A follower's image finishes in interval 2 (the stall: 2 ms orders); a leader's
    # rewrite in interval 0, where nothing is slow.
    images = [
        {"t0": 210 * MS, "t1": 290 * MS, "replica": 2, "role": "follower", "kind": "image"},
        {"t0": 10 * MS, "t1": 20 * MS, "replica": 0, "role": "leader", "kind": "rewrite"},
    ]
    tl = ep.cpu_timeline(samples, sent, got, images=images)
    iv = tl["intervals"]
    assert iv[2]["images"] == [{"replica": 2, "role": "follower", "kind": "image"}]
    assert iv[0]["images"] == [{"replica": 0, "role": "leader", "kind": "rewrite"}]
    assert iv[1]["images"] == [] and iv[3]["images"] == []
    im = tl["images"]
    assert im["stall_intervals"] == 1 and im["stall_offsets_ms"] == [200.0]
    assert im["stall_intervals_near_image_or_rewrite"] == 1
    assert im["stall_intervals_by_event"] == {"image:follower": 1}
    # Intervals 0, 1 (beside the rewrite), 1, 2 and 3 (beside the image): all four.
    assert im["share_of_intervals_near_image_or_rewrite"] == 1.0
    assert im["image_intervals"] == 1 and im["image_intervals_with_stall"] == 1
    # The stall is interval 2: intervals 2 and 3 have it in them or just before.
    assert im["share_of_intervals_with_stall_or_stall_before"] == 0.5
    assert im["share_of_tail_in_stall_intervals"] == 1.0
    assert im["events"] == 2


def test_a_stall_with_no_image_near_it_is_counted_as_none():
    samples, sent, got = timeline_case()
    tl = ep.cpu_timeline(samples, sent, got, images=[])
    assert tl["images"]["stall_intervals_by_event"] == {"none": 1}
    assert tl["images"]["stall_intervals_near_image_or_rewrite"] == 0


def test_an_image_finishing_after_its_stall_still_counts():
    samples, sent, got = timeline_case()
    images = [{"t0": 310 * MS, "t1": 390 * MS, "replica": 1, "role": "leader", "kind": "image"}]
    im = ep.cpu_timeline(samples, sent, got, images=images)["images"]
    assert im["stall_intervals_by_event"] == {"image:leader": 1}
    assert im["image_intervals_with_stall"] == 1


def test_stall_intervals_name_their_slowest_orders():
    samples, sent, got = timeline_case()
    sym = np.arange(len(sent)) % 8
    seq = np.arange(len(sent))
    iv = ep.cpu_timeline(samples, sent, got, ids=(sym, seq))["intervals"]
    assert "slowest" not in iv[0] and "slowest" not in iv[1]
    top = iv[2]["slowest"]
    assert len(top) == 3 and all(x["rtt_us"] == 2000.0 for x in top)
    assert all((x["seq"] - 400) % 4 == 0 and x["sym"] == x["seq"] % 8 for x in top)


def test_the_filesystem_of_a_path_is_its_longest_mount():
    m = "/dev/root / ext4 rw 0 0\ntmpfs /dev/shm tmpfs rw 0 0\n/dev/sdb1 /mnt ext4 rw 0 0\n"
    assert ep.fs_type(Path("/dev/shm/x/y"), m) == "tmpfs"
    assert ep.fs_type(Path("/dev/shmx"), m) == "ext4"
    assert ep.fs_type(Path("/tmp/a"), m) == "ext4"
    assert ep.fs_type(Path("/"), "") is None


def test_dirty_and_writeback_are_read_from_meminfo():
    m = "MemTotal: 100 kB\nDirty:        1234 kB\nWriteback:       56 kB\n"
    assert ep.dirty_writeback(m) == (1234, 56)
    assert ep.dirty_writeback("MemTotal: 1 kB\n") is None


def test_writeback_is_put_on_intervals_and_matched_with_stalls():
    samples, sent, got = timeline_case()
    # Writeback only at the reads around interval 2 (the stall).
    mem = [(100, 0), (200, 0), (300, 40), (400, 0), (500, 0)]
    tl = ep.cpu_timeline(samples, sent, got, mem=mem)
    iv = tl["intervals"]
    assert [x["writeback_kb_max"] for x in iv] == [0, 40, 40, 0]
    assert [x["dirty_kb"] for x in iv] == [200, 300, 400, 500]
    wb = tl["writeback"]
    assert wb["stall_intervals"] == 1
    assert wb["share_of_stall_intervals_with_writeback"] == 1.0
    assert wb["share_of_intervals_with_writeback"] == 0.5
    assert wb["dirty_kb_mean_in_stalls"] == 400.0 and wb["writeback_kb_max"] == 40
    # A missing read leaves its intervals out.
    tl = ep.cpu_timeline(samples, sent, got, mem=[None, *mem[1:]])
    assert "writeback_kb_max" not in tl["intervals"][0]
    assert tl["writeback"]["intervals"] == 3


def test_syscall_counts_group_threads_by_role():
    text = "\n".join(
        [
            "# started on Wed Dec 16",
            "",
            "raft-loop-101,500,,syscalls:sys_enter_futex,6000000000,100.00,,",
            "raft-send-1-102,300,,syscalls:sys_enter_sendto,6000000000,100.00,,",
            "raft-send-2-103,200,,syscalls:sys_enter_sendto,6000000000,100.00,,",
            "lg-send-201,150000,,syscalls:sys_enter_sendto,6000000000,100.00,,",
            "bash-999,7,,syscalls:sys_enter_read,6000000000,100.00,,",
            "raft-loop-101,<not counted>,,syscalls:sys_enter_poll,0,0.00,,",
        ]
    )
    where = {
        101: ("leader", "raft-loop"),
        102: ("leader", "raft-send"),
        103: ("leader", "raft-send"),
        201: ("loadgen", "lg-send"),
    }
    assert ep.syscall_counts(text, where) == {
        "leader": {"raft-loop": {"futex": 500}, "raft-send": {"sendto": 500}},
        "loadgen": {"lg-send": {"sendto": 150000}},
        "other": {"bash": {"read": 7}},
    }
