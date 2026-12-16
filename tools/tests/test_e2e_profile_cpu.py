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
