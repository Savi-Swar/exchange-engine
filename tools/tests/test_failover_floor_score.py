"""scripts/failover_floor_score.py (bench/predictions/2026-12-25-failover-shared-disk-floor.md)
on synthetic dispatches: every claim must be able to fail, the floor follows the probe, the
gate and the informative rule decide which jobs count, and the paired rules need both the
excess and the split."""

from __future__ import annotations

import copy
import importlib.util
import json
import math
import random
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "failover_floor_score", REPO / "scripts" / "failover_floor_score.py"
)
fs = importlib.util.module_from_spec(spec)
sys.modules["failover_floor_score"] = fs
spec.loader.exec_module(fs)

SHA = "e" * 40
_PRED = fs.PRED_PATH.read_bytes()
PRED = {"sha256": __import__("hashlib").sha256(_PRED).hexdigest(), "bytes": len(_PRED)}
S = 10**9
MS = 10**6
GAP_S = 2.0
CPU = "Test CPU"
OK_CHECK = {
    "acknowledged": 100,
    "lost_acknowledged": 0,
    "duplicate_accepts": 0,
    "reordered_acknowledged": 0,
    "inputs_identical_across_replicas": True,
    "events_identical_across_replicas": True,
    "logs_replay_identically": True,
    "history_gaps": {},
}


def block(dispatch, run, b, t0, slow=(), f=60.0):
    arm = fs.SQUARE[run % 3][b]
    fos = []
    for k in range(fs.KILLS):
        ts = 5 + GAP_S * k
        fos.append(
            {
                "kill": k,
                "t_kill_s": ts,
                "t_kill_ns": t0 + int(ts * S),
                "failover_ms": 150.0 if k in slow else f,
            }
        )
    return {
        "commit": SHA,
        "fsync": fs.FSYNC[arm],
        "raft_files": "v2",
        "raft_transport": "tcp",
        "client": "grpc",
        "faults": "kill",
        "replicas": 3,
        "tick_ms": fs.TICK[arm],
        "slow_pass_ms": 20,
        "cpu_model": CPU,
        "kills": list(range(fs.KILLS)),
        "failovers": fos,
        "check": dict(OK_CHECK),
        "floor": {
            "run": run,
            "block": b,
            "arm": arm,
            "order": list(fs.SQUARE[run % 3]),
            "rc": 0,
            "short_tick_ms": fs.SHORT_TICK,
            "prediction": dict(PRED),
            "host": f"h{run}",
            "gh_run_id": dispatch,
        },
    }


BLOCK_S = 5 + GAP_S * fs.KILLS + 10  # one block's span
T_START = 1000 * S
GATE_T0 = T_START - 400 * S  # the gate block's group start


def block_t0(b):
    return T_START + int(b * (BLOCK_S + 30) * S)


def job(dispatch, run, rate_per_h=0.0, stall_ms=60.0, gate=True, seed=0, slow=None):
    """A job whose probe stalls at rate_per_h (each stall_ms long) evenly through every block."""
    blocks = {
        b: block(dispatch, run, b, block_t0(b), **({"slow": slow[b]} if slow and b in slow else {}))
        for b in range(6)
    }
    end = block_t0(6)
    # The unscored gate block runs before block 0: 100 kills 2 s apart from 5 s (covered to
    # 203 s), with 9 (or 2) probe stalls of 60 ms inside its t0 + 45 .. 180 s window.
    gate_fos = [
        {
            "kill": k,
            "t_kill_s": 5 + GAP_S * k,
            "t_kill_ns": GATE_T0 + int((5 + GAP_S * k) * S),
            "failover_ms": 60.0,
        }
        for k in range(100)
    ]
    lines = [
        {
            "type": "start",
            "t_ns": GATE_T0 - 30 * S,
            "cpu_model": CPU,
            "host": f"h{run}",
            "gh_run_id": dispatch,
            "matrix_run": run,
            "disk_model": None,
            "mount": None,
        }
    ]
    t = GATE_T0 - 25 * S
    while t < end:
        lines.append({"type": "beat", "t_ns": t})
        t += 5 * S
    if rate_per_h:
        rng = random.Random(seed)
        step = 3600 / rate_per_h
        x = T_START / S
        while x < end / S:
            lines.append({"type": "sync", "t_ns": int(x * S), "d_ns": int(stall_ms * MS)})
            x += step * (0.5 + rng.random())
    for i in range(9 if gate else 2):
        lines.append({"type": "sync", "t_ns": GATE_T0 + (50 + 12 * i) * S, "d_ns": 60 * MS})
    lines.sort(key=lambda r: r["t_ns"])
    lines.append({"type": "stop", "t_ns": end + S})
    kf = {
        k: {
            "arm": fs.SQUARE[run % 3][k],
            "tick_ms": fs.TICK[fs.SQUARE[run % 3][k]],
            "commit": SHA,
            "gh_run_id": dispatch,
            "elections": 0,
            "leaderless_samples": 0,
            "samples": [[0, []]] * 151,
            "seconds": fs.KILLFREE_S,
            "prediction": dict(PRED),
        }
        for k in range(3)
    }
    return {
        "gate": {"failovers": gate_fos},
        "gate_result": fs.kills_floor_gate.judge({"failovers": gate_fos}, lines),
        "killfree": kf,
        "blocks": blocks if gate else {b: None for b in range(6)},
        "probe": lines,
    }


def run_of(n_disp=1, **kw):
    jobs = {}
    for i in range(n_disp):
        d = str(5000 + i)
        for r in range(3):
            jobs[(d, r)] = job(d, r, **kw)
    return jobs


def scored(jobs):
    return fs.score(jobs, [], SHA)


# --- pieces -------------------------------------------------------------------------


def test_exposure_matches_a_brute_force_sweep():
    """For one stall [0, L] and exposures at kill-relative offsets 0 and gap, the kills it makes
    slow (remaining at an exposure point >= h) measure exactly what exposure_ms says."""
    for L, h, gap in (
        (50, 30, None),
        (50, 30, 30.0),
        (50, 30, 5.0),
        (20, 30, 30.0),
        (100, 0, 30.0),
    ):
        step = 0.01
        n = 0
        x = -200.0
        while x < 200:
            pts = [x] if gap is None else [x, x + gap]
            if any(0 <= p < L and L - p >= h for p in pts):
                n += 1
            x += step
        assert abs(n * step - fs.exposure_ms(L, h, gap)) < 0.05, (L, h, gap)


def test_the_paired_rule_needs_both_the_excess_and_the_split():
    assert fs.more_than(3, 0)["fires"] is False  # P(B(3) >= 3) = 0.125
    assert fs.more_than(5, 0)["fires"] is True  # 0.031
    assert fs.more_than(12, 10)["fires"] is False  # excess 2
    assert fs.more_than(40, 37)["fires"] is False  # excess 3, split 0.4
    assert fs.more_than(30, 12)["fires"] is True


def test_stalls_meets_agrees_with_a_plain_scan():
    rng = random.Random(7)
    iv = [(rng.randrange(0, 10**6), rng.randrange(1, 5000)) for _ in range(300)]
    st = fs.Stalls(iv)
    for _ in range(2000):
        a = rng.randrange(-(10**4), 10**6 + 10**4)
        b = a + rng.randrange(0, 3000)
        assert st.meets(a, b) == any(t < b and t + d > a for t, d in iv)


def test_poisson_cdf():
    assert fs.poisson_cdf(0, 3.0) == pytest.approx(0.049787, abs=1e-6)
    assert fs.poisson_cdf(2, 0.0) == 1.0


# --- jobs ---------------------------------------------------------------------------


def test_a_quiet_job_is_not_informative_and_has_no_floor():
    out = scored(run_of(rate_per_h=0))
    j = out["jobs"]["5000-0"]
    assert j["status"].startswith("not informative")
    assert j["arms"]["async"]["mu_lo"] == 0.0
    assert out["verdict"] == "not informative"


def test_a_gated_out_job_is_never_scored_but_keeps_its_kill_free_blocks():
    out = scored(run_of(rate_per_h=3000, gate=False))
    j = out["jobs"]["5000-1"]
    assert j["status"] == "gated out" and "arms" not in j
    assert j["killfree"]["short"]["usable"] is True
    assert out["informative_jobs"] == []


def test_the_settle_exclusion_drops_the_first_60_s_of_each_group():
    jobs = run_of(rate_per_h=3000)
    # kills 0..27 are at 5..59 s after group start; kill 28 at 61 s
    j = scored(jobs)["jobs"]["5000-0"]
    assert j["arms"]["sync"]["scored_kills"] == 2 * (fs.KILLS - 28)
    for b in range(6):
        jobs[("5000", 0)]["blocks"][b]["failovers"][27]["failover_ms"] = 500.0
    j2 = scored(jobs)["jobs"]["5000-0"]
    assert all(j2["arms"][a]["slow_kills"] == 0 for a in fs.ARMS)
    assert all(bl["unexcluded_slow"] == 1 for a in fs.ARMS for bl in j2["arms"][a]["blocks"])


def test_floor_follows_the_formula_on_regular_stalls():
    """mu_lo = kills x stalls x (L - h)+ / load time, h = 100 - F0 (F0 = 60 on every
    untouched kill)."""
    jobs = run_of(rate_per_h=3000, stall_ms=60.0)
    j = scored(jobs)["jobs"]["5000-0"]
    a = j["arms"]["async"]
    expect = (
        a["scored_kills"]
        * a_stalls(jobs[("5000", 0)], 0, "async")
        * (60 - 40)
        / (a["load_hours"] * 3.6e6)
    )
    assert a["mu_lo"] == pytest.approx(expect, rel=1e-3)
    # mu_hi: L + 10 = 70, over = 30, plus min(30, 30) = 60 ms per stall
    assert a["mu_hi"] == pytest.approx(a["mu_lo"] * 60 / 20, rel=1e-3)


def a_stalls(jb, run, arm):
    wins = [fs.block_window(jb["blocks"][b]) for b in range(6) if fs.SQUARE[run % 3][b] == arm]
    return sum(
        1
        for x in jb["probe"]
        if x["type"] == "sync" and any(lo <= x["t_ns"] < hi for lo, hi in wins)
    )


def test_f0_comes_only_from_kills_no_probe_stall_touched():
    jobs = run_of(rate_per_h=3000, stall_ms=60.0)
    jb = jobs[("5000", 0)]
    # make every touched kill slow-looking: F0 must not move
    before = scored(jobs)["jobs"]["5000-0"]["arms"]["async"]["f0_median_ms"]
    p10 = fs.Stalls(fs.syncs(jb["probe"], fs.TOUCH_NS))
    for b in range(6):
        for f in jb["blocks"][b]["failovers"]:
            if fs.touched(f, p10):
                f["failover_ms"] = 99.0
    after = scored(jobs)["jobs"]["5000-0"]["arms"]["async"]
    assert before == after["f0_median_ms"] == 60.0
    # the floor too: touched kills at 99 ms would give h = 1 and a much larger floor
    assert (
        after["mu_lo"]
        == scored(run_of(rate_per_h=3000, stall_ms=60.0))["jobs"]["5000-0"]["arms"]["async"][
            "mu_lo"
        ]
    )
    assert after["untouched_kills"] < after["scored_kills"]


def test_a_block_with_a_problem_is_dropped_and_the_job_fails_under_1000():
    jobs = run_of(rate_per_h=3000)
    jobs[("5000", 0)]["blocks"][1]["tick_ms"] = 5  # block 1 of run 0 is async: tick 5 is right
    assert scored(jobs)["jobs"]["5000-0"]["problems"] == []
    jobs[("5000", 0)]["blocks"][2]["tick_ms"] = 5  # block 2 of run 0 is short: must be SHORT_TICK
    j = scored(jobs)["jobs"]["5000-0"]
    assert j["problems"] and j["status"].startswith("failed")


@pytest.mark.parametrize(
    "edit",
    [
        lambda d: d["check"].update(lost_acknowledged=1),
        lambda d: d["check"].update(logs_replay_identically=False),
        lambda d: d.update(commit="0" * 40),
        lambda d: d["floor"].update(gh_run_id="999"),
        lambda d: d["floor"].update(host="other"),
        lambda d: d.update(cpu_model="Other CPU"),
        lambda d: d.update(partial=True),
        lambda d: d["failovers"][300].update(failover_ms=None),
        lambda d: d["check"].update(logs_replay_identically=None),
        lambda d: d["floor"]["prediction"].update(sha256="0" * 64),
        lambda d: d["floor"]["prediction"].update(bytes=10**9),
        lambda d: d["floor"].pop("prediction"),
    ],
)
def test_each_block_check_can_fail(edit):
    jobs = run_of(rate_per_h=3000)
    edit(jobs[("5000", 0)]["blocks"][0])
    assert scored(jobs)["jobs"]["5000-0"]["problems"]


def test_a_probe_gap_or_a_foreign_probe_fails():
    jobs = run_of(rate_per_h=3000)
    jb = jobs[("5000", 0)]
    lo, hi = fs.block_window(jb["blocks"][3])
    jb["probe"] = [x for x in jb["probe"] if not (lo + 100 * S < x["t_ns"] < lo + 120 * S)]
    assert any("probe does not cover" in p for p in scored(jobs)["jobs"]["5000-0"]["problems"])
    jobs = run_of(rate_per_h=3000)
    jobs[("5000", 1)]["probe"][0]["matrix_run"] = 0
    assert scored(jobs)["jobs"]["5000-1"]["status"] == "failed: the probe is not this job's"


def test_informative_needs_100_per_hour_and_falls_back_to_sync_when_rates_differ():
    out = scored(run_of(rate_per_h=150))
    assert out["jobs"]["5000-0"]["status"] == "informative"
    assert scored(run_of(rate_per_h=60))["jobs"]["5000-0"]["status"].startswith("not informative")
    jobs = run_of(rate_per_h=150)
    jb = jobs[("5000", 0)]
    # remove every stall in the sync blocks (0 and 5 of run 0): rates now differ, sync decides
    wins = [fs.block_window(jb["blocks"][b]) for b in (0, 5)]
    jb["probe"] = [
        x
        for x in jb["probe"]
        if not (x["type"] == "sync" and any(lo <= x["t_ns"] < hi for lo, hi in wins))
    ]
    j = scored(jobs)["jobs"]["5000-0"]
    assert j["informative_on"] == "sync blocks" and j["status"].startswith("not informative")


# --- the run ------------------------------------------------------------------------


def test_three_moderate_jobs_count_but_leave_f_untestable():
    out = scored(run_of(rate_per_h=300, stall_ms=45.0))
    assert len(out["informative_jobs"]) == 3
    mu = out["arms"]["async"]["mu_lo"]
    assert mu / fs.MODEL_ERROR < fs.F_TESTABLE
    assert out["verdict"] == "F not testable on this draw"
    assert out["claims"]["F"]["verdict"] == "not testable on this draw"
    assert "P_sync_over_async" in out["claims"] and "rows" in out["claims"]


def accel(slow_async):
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    for r in range(3):
        bs = [b for b in range(6) if fs.SQUARE[r][b] == "async"]
        for i, b in enumerate(bs):
            n = slow_async // 6 + (1 if r * 2 + i < slow_async % 6 else 0)
            for k in range(100, 100 + n):
                jobs[("5000", r)]["blocks"][b]["failovers"][k]["failover_ms"] = 150.0
    return jobs


def test_f_holds_at_the_floor_and_is_refuted_well_below_it():
    out = scored(accel(0))
    m = out["claims"]["F"]["mu_lo_over_model_error"]
    assert m >= fs.F_TESTABLE and out["verdict"] == "informative"
    assert out["claims"]["F"]["verdict"].startswith("refuted")
    near = int(m)
    assert scored(accel(near))["claims"]["F"]["verdict"] == "held"


def test_p_fires_only_on_a_clear_excess():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    for r in range(3):
        for b in range(6):
            if fs.SQUARE[r][b] == "sync":
                for k in range(100, 110):
                    jobs[("5000", r)]["blocks"][b]["failovers"][k]["failover_ms"] = 150.0
    out = scored(jobs)
    assert out["claims"]["P_sync_over_async"]["verdict"] == "async removed slow kills"
    assert out["claims"]["P_async_over_short"]["verdict"] == "no difference shown"
    assert out["claims"]["rows"]["sync"]["met"] is False
    assert out["claims"]["rows"]["async"]["line"] == "this run met the row"


def test_short_arm_with_spurious_elections_is_unusable_even_at_zero_slow_kills():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    for r in range(3):
        for k in range(3):
            kf = jobs[("5000", r)]["killfree"][k]
            kf["elections"] = 3 if kf["arm"] == "short" else 0
    out = scored(jobs)
    assert out["claims"]["short_elections"]["verdict"] == "unusable (spurious elections)"
    assert out["claims"]["rows"]["short"]["met"] is False
    assert out["arms"]["short"]["spurious_elections_per_h"] == pytest.approx(36.0)  # 9 in 15 min
    jobs2 = copy.deepcopy(jobs)
    for r in range(3):
        for k in range(3):
            kf = jobs2[("5000", r)]["killfree"][k]
            kf["elections"] = 1 if kf["arm"] == "short" else 0
    assert scored(jobs2)["claims"]["short_elections"]["fires"] is False  # 3 vs 0: split 0.125


def test_dispatch_limit_and_missing_jobs_are_problems():
    out = scored(run_of(n_disp=5, rate_per_h=3500, stall_ms=80.0))
    assert out["problems"] and out["verdict"].startswith("run problems")
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    del jobs[("5000", 2)]
    assert scored(jobs)["problems"]


def write_dispatch(root: Path, jobs: dict, per_artifact: bool = False) -> Path:
    """Write the jobs as soaks.yml's artifacts: flat in one directory per dispatch, or one
    subdirectory per artifact (as gh run download writes them)."""
    sub = root / "5000"
    for (_d, r), jb in jobs.items():
        sq = fs.SQUARE[r % 3]

        def w(art: str, name: str, text: str, r=r) -> None:
            p = sub / art if per_artifact else sub
            p.mkdir(parents=True, exist_ok=True)
            (p / name).write_text(text)

        w(f"kills-floor-{r}-pre", f"kills-floor-{r}-gate.json", json.dumps(jb["gate"]))
        w(
            f"kills-floor-{r}-pre",
            f"kills-floor-{r}-gate-result.json",
            json.dumps(jb["gate_result"]),
        )
        for k, kf in jb["killfree"].items():
            w(f"kills-floor-{r}-pre", f"kills-floor-{r}-killfree-{k}-{sq[k]}.json", json.dumps(kf))
        for b, bl in jb["blocks"].items():
            if bl is not None:
                w(f"kills-floor-{r}-{b}", f"kills-floor-{r}-{b}-{sq[b]}.json", json.dumps(bl))
        w(
            f"kills-floor-probe-{r}",
            f"kills-floor-probe-{r}.jsonl",
            "\n".join(json.dumps(x) for x in jb["probe"]) + "\n",
        )
    return sub


def without_read(jobs: dict) -> dict:
    return {k: {kk: vv for kk, vv in v.items() if kk != "read"} for k, v in jobs.items()}


def test_load_dir_and_check_round_trip(tmp_path, monkeypatch):
    jobs = run_of(rate_per_h=300, stall_ms=45.0)
    sub = write_dispatch(tmp_path, jobs)
    loaded = fs.load_dir(tmp_path)
    assert without_read(loaded) == jobs
    assert sorted(p for j in loaded.values() for p in j["read"]) == fs.files_of(tmp_path)
    monkeypatch.setattr(fs, "REPO", tmp_path)
    out = tmp_path / "score.json"
    assert fs.main(["build", str(out), "--commit", SHA, str(tmp_path)]) == 0
    assert json.loads(out.read_text())["problems"] == []
    assert fs.main(["check", str(out)]) == 0
    (sub / "kills-floor-0-0-sync.json").write_text(
        json.dumps(jobs[("5000", 0)]["blocks"][0] | {"commit": "1" * 40})
    )
    assert fs.main(["check", str(out)]) == 1


def test_the_gh_run_download_layout_scores_as_the_flat_one(tmp_path):
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    flat, nested = tmp_path / "flat", tmp_path / "nested"
    write_dispatch(flat, jobs)
    write_dispatch(nested, jobs, per_artifact=True)
    a = fs.score(fs.load_dir(flat), fs.files_of(flat), SHA)
    b = fs.score(fs.load_dir(nested), fs.files_of(nested), SHA)
    assert without_read(fs.load_dir(nested)) == jobs
    assert len(b["files"]) == len(a["files"]) == 3 * (1 + 1 + 3 + 6 + 1)
    assert b["problems"] == a["problems"] == []
    assert b["verdict"] == a["verdict"] == "informative"
    assert b["claims"] == a["claims"] and b["informative_jobs"] == a["informative_jobs"]


def test_a_file_the_loader_did_not_read_is_a_run_problem(tmp_path):
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    sub = write_dispatch(tmp_path, jobs, per_artifact=True)
    assert fs.score(fs.load_dir(tmp_path), fs.files_of(tmp_path), SHA)["problems"] == []
    # a second copy of one file under another artifact directory, and a name no job reads
    (sub / "extra").mkdir()
    (sub / "extra" / "kills-floor-0-0-sync.json").write_text("{}")
    (sub / "kills-floor-0-pre" / "kills-floor-0-gate-result.json.tmp").write_text("{}")
    out = fs.score(fs.load_dir(tmp_path), fs.files_of(tmp_path), SHA)
    assert any("did not read" in p and "2 kills-floor files" in p for p in out["problems"])
    assert out["verdict"].startswith("run problems")


@pytest.mark.parametrize("gone", ["gate_result", "gate", "probe"])
def test_a_missing_gate_file_is_a_run_problem_never_gated_out(gone):
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    assert scored(jobs)["verdict"] == "informative"
    jobs[("5000", 0)][gone] = None
    out = scored(jobs)
    j = out["jobs"]["5000-0"]
    assert j["status"].startswith("failed: gate") and j["status"] != "gated out"
    assert any(p.startswith("job 5000-0: gate: missing") for p in out["problems"])
    assert out["verdict"].startswith("run problems")


def test_a_stored_gate_result_that_does_not_recompute_is_a_run_problem():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    jobs[("5000", 1)]["gate_result"] = jobs[("5000", 1)]["gate_result"] | {"stalls20": 8}
    out = scored(jobs)
    assert any("is not the recomputed one" in p for p in out["problems"])
    assert out["verdict"].startswith("run problems")
    # a gate that really failed, stored as failed, with no blocks: gated out, no problem
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    jobs[("5000", 2)] = job("5000", 2, rate_per_h=3500, stall_ms=80.0, gate=False)
    out = scored(jobs)
    assert out["jobs"]["5000-2"]["status"] == "gated out"
    assert out["jobs"]["5000-2"]["gate"]["stalls20"] == 2 and out["problems"] == []


def test_scored_blocks_behind_a_failed_gate_are_a_run_problem():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    ran = job("5000", 2, rate_per_h=3500, stall_ms=80.0, gate=True)
    jobs[("5000", 2)] = job("5000", 2, rate_per_h=3500, stall_ms=80.0, gate=False)
    jobs[("5000", 2)]["blocks"] = ran["blocks"]
    out = scored(jobs)
    assert any("scored blocks behind a failed gate" in p for p in out["problems"])


def test_the_harness_runs_what_the_scorer_expects():
    spec2 = importlib.util.spec_from_file_location("kfo", REPO / "scripts" / "kills_floor_order.py")
    kfo = importlib.util.module_from_spec(spec2)
    spec2.loader.exec_module(kfo)
    assert kfo.SQUARE == fs.SQUARE
    src = (REPO / "scripts" / "kills_floor_block.sh").read_text()
    assert "kills=${KILLS:-540}" in src and fs.KILLS == 540
    assert 'short) flags=(--fsync-async --tick-ms "$short_tick")' in src
    assert "sync) flags=(--fsync)" in src and "async) flags=(--fsync-async)" in src
    assert "--raft-files v2 --slow-pass-ms 20" in src
    wf = (REPO / ".github" / "workflows" / "soaks.yml").read_text()
    assert f'SHORT_TICK: "{fs.SHORT_TICK}"' in wf
    for b in range(6):
        assert (
            f"scripts/kills_floor_block.sh ${{{{ matrix.run }}}} {b} "
            '"$GITHUB_WORKSPACE/floor-blocks"' in wf
        )
    # the gate: an unscored sync block of 90 kills, through the same script, before the gate check
    assert "arm=sync" in src and "kills=${GATE_KILLS:-100}" in src
    assert 'f="$out/kills-floor-$run-gate.json"' in src
    gate = wf.index('scripts/kills_floor_block.sh ${{ matrix.run }} gate "$GITHUB_WORKSPACE/floor"')
    assert (
        gate
        < wf.index("python3 scripts/kills_floor_gate.py")
        < wf.index("kills_floor_block.sh ${{ matrix.run }} 0")
    )
    kf = (REPO / "scripts" / "kills_floor_killfree.py").read_text()
    assert "default=300.0" in kf and fs.KILLFREE_S == 300.0


def test_a_prediction_with_an_addendum_still_matches_and_an_edited_prefix_does_not(
    tmp_path, monkeypatch
):
    p = tmp_path / "pred.md"
    p.write_bytes(_PRED + b"\n## Addendum (2026-12-26)\nlater text\n")
    monkeypatch.setattr(fs, "PRED_PATH", p)
    assert fs.prediction_ok(PRED) is True
    p.write_bytes(_PRED.replace(b"Scope", b"scope", 1))
    assert fs.prediction_ok(PRED) is False
    jobs = run_of(rate_per_h=3000)
    assert scored(jobs)["jobs"]["5000-0"]["problems"]
    assert scored(jobs)["jobs"]["5000-0"]["killfree"]["sync"]["usable"] is False


def brute_floor(stalls, f0s, window_ms, kills, add_ms, gap, step=0.02):
    """Expected slow kills by sweeping the first exposure point: a kill is slow when a stall
    [t, t + L + add) holds any exposure point with at least h = 100 - F0 left. The stalls are
    isolated (further apart than gap + their length), so each is swept over its own reach."""
    slow = 0.0
    for f0 in f0s:
        h = 100.0 - f0
        n = 0
        for t, d in stalls:
            a, b = t, t + d + add_ms
            x = a - (gap or 0) - 1.0
            while x < b + 1.0:
                pts = (x,) if gap is None else (x, x + gap)
                if any(a <= q < b and b - q >= h for q in pts):
                    n += 1
                x += step
        slow += n * step / window_ms
    return kills * slow / len(f0s)


@pytest.mark.parametrize("which", ["mu_lo", "mu_hi"])
def test_each_floor_definition_matches_a_brute_force_sweep(which):
    rng = random.Random(11 if which == "mu_lo" else 12)
    window = 20_000.0
    stalls, t = [], 200.0
    while t < window - 400:
        d = rng.choice([12.0, 25.0, 40.0, 63.0, 90.0, 175.0])
        stalls.append((t, d))
        t += d + 60 + rng.random() * 300  # isolated: gaps longer than gap + 10
    f0s = [rng.uniform(25, 95) for _ in range(7)]
    add, gap = (0.0, None) if which == "mu_lo" else (fs.INSTRUMENT_MS, fs.G_HI_MS)
    got = fs.floor_expected([d for _, d in stalls], f0s, window, 1000, add, gap)
    assert got == pytest.approx(brute_floor(stalls, f0s, window, 1000, add, gap), rel=0.01)


def test_two_informative_jobs_are_not_enough_even_on_accelerator_like_runners():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    q = run_of(rate_per_h=0)
    jobs[("5000", 2)] = q[("5000", 2)]
    out = scored(jobs)
    assert len(out["informative_jobs"]) == 2
    assert out["verdict"] == "not informative" and out["claims"] == {}


# --- the prediction's worked figures, recomputed ---------------------------------------

SERIES = json.loads((REPO / "bench" / "results" / "failover-floor-worked-series.json").read_text())
ROW_NAMES = {
    "Accelerator-like": "Accelerator-like (EPYC 9V74, MSFT NVMe Accelerator)",
    "moderate": "moderate (Xeon 8573C, Virtual Disk)",
    "quiet runner 2": "quiet runner 2 of 12-24",
}


def worked(cls: str, tick: int) -> tuple[float, float, float]:
    c = SERIES["classes"][cls]
    shift = 0.0 if tick == 5 else SERIES["tick2_shift_ms"]
    f0 = [max(SERIES["f0_min_ms"], f - shift) for f in SERIES["f0_ms"]["values"]]
    args = (c["stalls_ms"], f0, c["window_ms"], 1000)
    return (
        fs.floor_expected(*args, 0.0, None),
        fs.floor_expected(*args, fs.INSTRUMENT_MS, None),
        fs.floor_expected(*args, fs.INSTRUMENT_MS, fs.G_HI_MS),
    )


def fmt(x: float, like: str) -> str:
    d = len(like.split(".")[1]) if "." in like else 0
    return f"{x:.{d}f}"


@pytest.mark.parametrize("cls", list(ROW_NAMES))
def test_the_worked_figures_table_is_the_scorers_own(cls):
    text = fs.PRED_PATH.read_text()
    row = next(
        ln.strip() for ln in text.splitlines() if ln.strip().startswith(f"| {ROW_NAMES[cls]} |")
    )
    cells = [x.strip() for x in row.strip("|").split("|")]
    c = SERIES["classes"][cls]
    rate = sum(d >= 20 for d in c["stalls_ms"]) / (c["window_ms"] / 3.6e6)
    assert cells[1].replace(",", "") == f"{rate:.0f}"
    for tick, cell in ((5, cells[2]), (2, cells[3])):
        want = [x.strip() for x in cell.split("/")]
        got = [fmt(v, w) for v, w in zip(worked(cls, tick), want, strict=True)]
        assert got == want, (cls, tick)


def test_the_figures_derived_from_the_worked_ones():
    text = " ".join(fs.PRED_PATH.read_text().split())
    acc, mod = worked("Accelerator-like", 5)[0], worked("moderate", 5)[0]
    assert f"μ_lo about {acc:.0f}; {acc:.0f} / 1.5 = {acc / 1.5:.1f}" in text
    assert f"four give {4 * mod / 1.5:.2f}, three give {3 * mod / 1.5:.2f}" in text
    m = acc / fs.MODEL_ERROR
    k = 0
    while fs.poisson_cdf(k, m) < fs.ALPHA:
        k += 1
    assert f"refuted at {k - 1} or fewer slow async kills" in text
    p5 = (math.exp(-worked("moderate", 5)[1]), math.exp(-worked("moderate", 5)[0]))
    p2 = (math.exp(-worked("moderate", 2)[1]), math.exp(-worked("moderate", 2)[0]))
    assert (
        f"is {p5[0]:.2f} to {p5[1]:.2f} at the default tick and "
        f"{p2[0]:.2f} to {p2[1]:.2f} at tick 2" in text
    )
    assert f"about {worked('Accelerator-like', 2)[0]:.0f} slow kills per 1,000 at best" in text
    assert (
        f"sits at {65 / acc:.2f}x μ_lo ({65 / worked('Accelerator-like', 5)[1]:.2f}x at L = d + 10)"
        in text
    )


def test_a_gate_block_is_never_scored_even_under_a_block_name():
    """The gate's file is not a block file; and a gate-stamped block under block 0's name (540
    kills, every other field right) is refused by its stamp."""
    jobs = run_of(rate_per_h=3000)
    jb = jobs[("5000", 0)]
    jb["gate"] = copy.deepcopy(jb["blocks"][0])
    jb["gate_result"] = fs.kills_floor_gate.judge(jb["gate"], jb["probe"])  # stored = recomputed
    jb["blocks"][0]["floor"]["block"] = "gate"
    j = scored(jobs)["jobs"]["5000-0"]
    assert any(p.startswith("block 0:") and "floor stamp" in p for p in j["problems"])
    assert all(bl["block"] != 0 for a in fs.ARMS for bl in j["arms"][a]["blocks"])


# --- Verifier 2's pass (addendum 3) ---------------------------------------------------------


def test_the_election_rule_pools_only_jobs_with_all_three_kill_free_blocks_usable():
    """Verifier 2's case: async's kill-free block unusable in two jobs left 15 short minutes
    against 5 async minutes; at equal true rates (48/h) that is 12 against 4, split p 0.038,
    which read "unusable". Only the job with all three blocks usable is pooled now."""
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    for r in range(3):
        for k in range(3):
            kf = jobs[("5000", r)]["killfree"][k]
            kf["elections"] = 4 if kf["arm"] in ("short", "async") else 0
            if r < 2 and kf["arm"] == "async":
                kf["seconds"] = 290.0
    assert fs.more_than(12, 4)["fires"] is True  # what pooling unequal minutes would read
    out = scored(jobs)
    a = out["arms"]
    assert a["short"]["killfree_jobs"] == a["async"]["killfree_jobs"] == 1
    assert a["short"]["killfree_minutes"] == a["async"]["killfree_minutes"] == 5.0
    assert (a["short"]["killfree_elections"], a["async"]["killfree_elections"]) == (4, 4)
    assert out["claims"]["short_elections"]["fires"] is False


def test_a_kill_free_block_of_any_length_but_300_s_is_unusable():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    jobs[("5000", 0)]["killfree"][1]["seconds"] = 30.0  # a dry suite's kill-free block
    j = scored(jobs)["jobs"]["5000-0"]
    assert j["killfree"][fs.SQUARE[0][1]]["usable"] is False
    assert j["killfree"][fs.SQUARE[0][0]]["usable"] is True


def test_f_testable_and_informative_include_their_boundaries():
    assert fs.f_is_testable(3.0 * fs.MODEL_ERROR) is True
    assert fs.f_is_testable(3.0 * fs.MODEL_ERROR - 1e-9) is False
    assert fs.f_is_testable(None) is False
    assert fs.informative_status(100.0) == "informative"
    assert fs.informative_status(99.99).startswith("not informative")
    assert fs.informative_status(None).startswith("not informative")


def test_a_kill_is_touched_by_a_stall_anywhere_inside_its_failover():
    f = {"t_kill_ns": 10 * S, "failover_ms": 60.0}
    inside = fs.Stalls([(10 * S + 30 * MS, 10 * MS)])  # starts 30 ms after the kill
    assert fs.touched(f, inside) is True
    assert fs.touched(f, fs.Stalls([(10 * S + 61 * MS, 10 * MS)])) is False
    assert fs.touched(f, fs.Stalls([(10 * S - 5 * MS, 10 * MS)])) is True  # spans the kill


def test_the_probe_must_reach_the_end_of_the_block():
    lines = [{"type": "start", "t_ns": 0}] + [
        {"type": "beat", "t_ns": t * S} for t in range(0, 100, 5)
    ]
    assert fs.probe_covers(lines, 10 * S, 90 * S) is True
    assert fs.probe_covers(lines, 10 * S, 96 * S) is False  # last line at 95 s


def set_arm_stalls(jb, run, per_block: dict[str, int], ms: float = 60.0) -> None:
    """Replace the probe stalls inside block windows: per_block[arm] evenly in each block."""
    wins = {b: fs.block_window(jb["blocks"][b]) for b in range(6)}
    keep = [
        x
        for x in jb["probe"]
        if not (x["type"] == "sync" and any(lo <= x["t_ns"] < hi for lo, hi in wins.values()))
    ]
    for b, (lo, hi) in wins.items():
        n = per_block[fs.SQUARE[run % 3][b]]
        for i in range(n):
            keep.append(
                {"type": "sync", "t_ns": lo + (i + 1) * (hi - lo) // (n + 1), "d_ns": int(ms * MS)}
            )
    stop = [x for x in keep if x["type"] == "stop"]
    jb["probe"] = sorted((x for x in keep if x["type"] != "stop"), key=lambda r: r["t_ns"]) + stop


def test_sync_alone_decides_only_when_the_counts_also_differ_by_20():
    jobs = run_of(rate_per_h=0)
    jb = jobs[("5000", 0)]
    # async and short at 3x sync's rate, but 24 against 8 stalls: under 20 apart
    set_arm_stalls(jb, 0, {"sync": 4, "async": 12, "short": 12})
    j = scored(jobs)["jobs"]["5000-0"]
    assert (j["arms"]["sync"]["probe_stalls_20ms"], j["arms"]["async"]["probe_stalls_20ms"]) == (
        8,
        24,
    )
    assert j["informative_on"] == "all scored blocks"
    # the same ratio 40 against 8: sync alone decides
    set_arm_stalls(jb, 0, {"sync": 4, "async": 20, "short": 4})
    j = scored(jobs)["jobs"]["5000-0"]
    assert j["informative_on"] == "sync blocks"


def test_description_lines_never_change_the_verdict_or_a_claim():
    jobs = run_of(rate_per_h=3500, stall_ms=80.0)
    base = scored(jobs)
    assert base["verdict"] == "informative"
    d = base["description"]
    assert set(d) == {
        "note",
        "F_per_job",
        "short_E1_to_E4",
        "unexcluded_slow_per_arm",
        "stop_sigkill",
    }
    assert d["F_per_job"]["5000-0"]["cpu_model"] == CPU
    # what only the description reads: term jumps (E1 to E4), a disk model, slow kills inside
    # the settle window (the unexcluded reading), SIGKILLs after the stop wait
    for r in range(3):
        jb = jobs[("5000", r)]
        jb["probe"][0]["disk_model"] = "Other Disk"
        for b in range(6):
            bl = jb["blocks"][b]
            bl["stop_sigkill"] = [{"replica": 1, "pid": 4242, "signal": "SIGKILL"}]
            bl["failovers"][3]["failover_ms"] = 400.0  # 11 s after group start: unscored
            term = 1
            for k, f in enumerate(bl["failovers"]):
                jump = 3 if bl["floor"]["arm"] == "short" and k % 2 else 0
                f["term_before"], f["term_after"] = term + jump, term + jump + 1 + jump
                term = f["term_after"]
    out = scored(jobs)
    assert out["verdict"] == base["verdict"] and out["claims"] == base["claims"]
    assert out["arms"] == base["arms"] and out["problems"] == base["problems"]
    e = out["description"]["short_E1_to_E4"]
    assert e["short"]["between_kills"] > 0 and e["short"]["within_failovers"] > 0
    assert e["async"]["extra_elections"] == 0 and e["async"]["terms_per_kill"] == 1.0
    assert e["reference_12_24_per_kill"]["bound_between"] == round(62 / 3000, 5)
    assert out["description"]["unexcluded_slow_per_arm"] == {a: 3 * 2 for a in fs.ARMS}
    assert out["description"]["stop_sigkill"]["5000-0"]["block 0"][0]["pid"] == 4242
    assert out["description"]["F_per_job"]["5000-0"]["disk_model"] == "Other Disk"
