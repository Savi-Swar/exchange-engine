"""The shared-disk floor run's harness pieces (scripts/kills_floor_order.py,
kills_floor_gate.py, kills_floor_killfree.py's counting): the Latin square, the gate's
window and count, and how spurious elections and leaderless samples are counted."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


order_m = load("kills_floor_order")
gate_m = load("kills_floor_gate")

S = 10**9
MS = 10**6


# --- the Latin square ---------------------------------------------------------------


def test_each_arm_twice_per_job_and_once_per_position_over_three_jobs():
    for run in range(3):
        o = order_m.order(run)
        assert sorted(o) == ["async", "async", "short", "short", "sync", "sync"]
    for pos in range(6):
        assert sorted(order_m.order(r)[pos] for r in range(3)) == ["async", "short", "sync"]


def test_the_kill_free_order_is_a_latin_square_too():
    firsts = [order_m.order(r)[:3] for r in range(3)]
    for f in firsts:
        assert sorted(f) == ["async", "short", "sync"]
    for pos in range(3):
        assert sorted(f[pos] for f in firsts) == ["async", "short", "sync"]


def test_order_repeats_by_run_mod_3_and_refuses_negative_runs():
    assert order_m.order(4) == order_m.order(1)
    with pytest.raises(ValueError):
        order_m.order(-1)


# --- the gate -----------------------------------------------------------------------


def gate_doc(t0=100 * S, kills=100, gap_s=2.0):
    return {
        "failovers": [
            {
                "t_kill_ns": t0 + int((5 + gap_s * k) * S),
                "t_kill_s": 5 + gap_s * k,
                "failover_ms": 60.0,
            }
            for k in range(kills)
        ]
    }


def probe(t0, offsets_s, d_ms=25.0):
    lines = [json.dumps({"type": "start", "t_ns": t0})]
    lines += [
        json.dumps({"type": "sync", "t_ns": t0 + int(o * S), "d_ns": int(d_ms * MS)})
        for o in offsets_s
    ]
    return lines


def test_seven_stalls_in_the_window_pass_six_fail():
    t0 = 100 * S
    assert gate_m.judge(gate_doc(), probe(t0, [50 + 10 * i for i in range(7)]))["pass"] is True
    r = gate_m.judge(gate_doc(), probe(t0, [50 + 10 * i for i in range(6)]))
    assert r["pass"] is False and r["stalls20"] == 6


def test_window_edges_and_stall_length_threshold():
    t0 = 100 * S
    # 45 s counts, 180 s does not, 44.9 s does not
    r = gate_m.judge(gate_doc(), probe(t0, [45.0] * 7))
    assert r["stalls20"] == 7
    assert gate_m.judge(gate_doc(), probe(t0, [180.0] * 7 + [44.9] * 7))["stalls20"] == 0
    # 20 ms counts, 19.999 ms does not
    assert gate_m.judge(gate_doc(), probe(t0, [60] * 7, d_ms=20.0))["pass"] is True
    assert gate_m.judge(gate_doc(), probe(t0, [60] * 7, d_ms=19.999))["stalls20"] == 0


def test_t0_is_the_group_start_not_the_first_kill():
    t0 = 100 * S
    # the first kill is 5 s after t0: a stall at first-kill + 41 s is t0 + 46 s, inside
    assert gate_m.judge(gate_doc(), probe(t0, [46] * 7))["t0_ns"] == t0
    assert gate_m.judge(gate_doc(), probe(t0, [46] * 7))["pass"] is True


def gate_kills() -> int:
    src = (REPO / "scripts" / "kills_floor_block.sh").read_text()
    return int(src.split("kills=${GATE_KILLS:-", 1)[1].split("}", 1)[0])


def test_the_gate_blocks_load_spans_the_window_on_real_kill_timings():
    """On the committed sync kills1000 runs (50984031518), the gate's GATE_KILLS kills reach past
    t0 + 180 s; their first 90 would not (kill 89 came at 174.8 to 176.7 s)."""
    for i in range(3):
        d = json.loads(
            (REPO / "bench/results" / f"soaks-kills1000-50984031518-{i}.json").read_text()
        )
        t0 = 100 * S
        fos = [
            {
                "t_kill_s": f["t_kill_s"],
                "t_kill_ns": t0 + int(f["t_kill_s"] * S),
                "failover_ms": f["failover_ms"],
            }
            for f in d["failovers"]
        ]
        assert gate_m.judge({"failovers": fos[: gate_kills()]}, [])["covered"] is True
        assert gate_m.judge({"failovers": fos[:90]}, [])["covered"] is False


def test_a_gate_block_that_stops_before_its_window_ends_fails():
    t0 = 100 * S
    r = gate_m.judge(gate_doc(kills=40), probe(t0, [50 + i for i in range(20)]))
    assert r["covered"] is False and r["pass"] is False


def test_no_kills_or_no_file_fails(tmp_path):
    assert gate_m.judge({"failovers": []}, [])["pass"] is False
    (tmp_path / "probe.jsonl").write_text("")
    rc = gate_m.main(
        [
            "x",
            str(tmp_path / "missing.json"),
            str(tmp_path / "probe.jsonl"),
            str(tmp_path / "o.json"),
        ]
    )
    assert rc == 0
    assert json.loads((tmp_path / "o.json").read_text())["pass"] is False


def test_main_prints_the_github_output_line(tmp_path, capsys):
    t0 = 100 * S
    (tmp_path / "g.json").write_text(json.dumps(gate_doc()))
    (tmp_path / "p.jsonl").write_text("\n".join(probe(t0, [50 + i for i in range(7)])) + "\n")
    gate_m.main(
        ["x", str(tmp_path / "g.json"), str(tmp_path / "p.jsonl"), str(tmp_path / "o.json")]
    )
    assert capsys.readouterr().out.strip() == "pass=true"


# --- kill-free counting -------------------------------------------------------------


@pytest.fixture(scope="module")
def kf():
    pytest.importorskip("exchange_sdk")
    return load("kills_floor_killfree")


def test_elections_are_term_growth_from_the_first_sample(kf):
    s = [
        [0, [[3, "leader"], [3, "follower"], [3, "follower"]]],
        [1, [[3, "leader"], None, [4, "candidate"]]],
        [2, [[5, "follower"], [5, "leader"], [5, "follower"]]],
    ]
    assert kf.elections(s) == 2
    assert kf.elections(s[:1]) is None
    assert kf.elections([[0, [None, None, None]], [1, [None, None, None]]]) is None


def test_leaderless_counts_samples_with_no_replica_reporting_leader(kf):
    s = [
        [0, [[3, "leader"], [3, "follower"], None]],
        [1, [[4, "candidate"], [3, "follower"], None]],
        [2, [None, None, None]],
    ]
    assert kf.leaderless(s) == 2


def test_a_kill_free_block_records_the_replicas_stop_all_had_to_sigkill(kf, monkeypatch, tmp_path):
    """The block's finally keeps chaos.Group.stop_all's SIGKILL records (real processes are
    tested in sdk/python/tests/test_chaos_stop_all.py)."""
    rec = [{"replica": 1, "pid": 4242, "signal": "SIGKILL", "after_s": 10.0, "rc": -9}]

    class Group:
        def __init__(self, *a, **k):
            pass

        def start_all(self):
            pass

        def leader(self, timeout=5.0):
            return None  # no leader: the block ends early, the finally still stops the group

        def stop_all(self):
            return rec

    monkeypatch.setattr(kf.chaos, "Group", Group)
    out = kf.block(tmp_path, tmp_path / "w", "sync", 5, 300.0)
    assert out["error"] == "no leader within 10 s" and out["stop_sigkill"] == rec


def test_coverage_counts_the_last_kills_failover():
    t0 = 100 * S
    b = t0 + gate_m.WINDOW_NS[1]
    fos = [
        {"t_kill_s": 5.0, "t_kill_ns": t0 + 5 * S, "failover_ms": 60.0},
        {"t_kill_s": 179.95, "t_kill_ns": b - 50 * MS, "failover_ms": 60.0},
    ]
    assert gate_m.judge({"failovers": fos}, [])["covered"] is True
    fos[-1]["failover_ms"] = 40.0
    assert gate_m.judge({"failovers": fos}, [])["covered"] is False


def test_every_scored_block_step_runs_only_after_a_passed_gate():
    import yaml

    wf = yaml.safe_load((REPO / ".github" / "workflows" / "soaks.yml").read_text())
    steps = wf["jobs"]["kills_floor"]["steps"]
    names = [s.get("name", "") for s in steps]
    gate_i = next(i for i, n in enumerate(names) if n.startswith("Gate"))
    kf_i = next(i for i, n in enumerate(names) if n.startswith("Kill-free"))
    blocks = [i for i, n in enumerate(names) if n.startswith("Block ")]
    assert len(blocks) == 6 and gate_i < kf_i < blocks[0]
    for i in blocks:
        assert steps[i]["if"] == "${{ !cancelled() && steps.gate.outputs.pass == 'true' }}"
    assert steps[gate_i]["id"] == "gate" and "kills_floor_gate.py" in steps[gate_i]["run"]
    assert '>> "$GITHUB_OUTPUT"' in steps[gate_i]["run"]
