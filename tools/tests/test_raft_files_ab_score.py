"""scripts/raft_files_ab_score.py: the v2-vs-v1 Raft files A/B's scorer
(bench/predictions/2026-12-23-raft-files-ab.md). Synthetic dispatch directories in the
layout `offload wait` downloads hold every field the claims read; each test bends one
of them. The bounds are pinned to the numbers in the prediction."""

from __future__ import annotations

import copy
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "raft_files_ab_score.py"
spec = importlib.util.spec_from_file_location("raft_files_ab_score", SCRIPT)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

SHA = "f0404de810d33fcb9f09bd33558c9e2ce4c7e996"
CPU = "AMD EPYC 9V74 80-Core Processor"
DISK = "MSFT NVMe Accelerator v1.0"
NB = 24  # histogram buckets


def hist(us: int, n: int) -> list[int]:
    """n samples, all in the bucket that holds `us`."""
    h = [0] * NB
    b = 0 if us < 1 else min(us.bit_length(), NB - 1)
    h[b] = n
    return h


def stage(mean_us: float, n: int) -> dict:
    return {"count": n, "sum_ns": int(mean_us * 1000 * n), "hist": hist(int(mean_us), n)}


def slow(t_ns: int, pass_us: int, part: str) -> dict:
    p = {
        "t_ns": t_ns,
        "late_us": 100,
        "pass_us": pass_us,
        "cpu_us": 50,
        "step_us": 10,
        "append_us": 0,
        "extend_us": 0,
        "rewrite_us": 0,
        "send_us": 5,
    }
    p[part] = pass_us - 15
    p["other_us"] = 0
    return p


def load(append_us: float, rewrite_us: float, *, appslow: int = 0, rwslow: int = 0) -> dict:
    t0 = 1_000_000_000
    reps = []
    for r in range(3):
        passes = [slow(t0 - 5, 50_000, "append_us")]  # start-up: before t_load_ns
        if r == 0:
            passes += [
                slow(t0 + 10 + k, 20_000 if k == 0 else 25_000, "append_us")  # 20 ms counts
                for k in range(appslow)
            ]
            passes += [slow(t0 + 100 + k, 30_000, "rewrite_us") for k in range(rwslow)]
            passes += [slow(t0 + 200, 19_999, "append_us")]  # under 20 ms: not slow
            passes += [slow(t0 + 300, 20_000, "send_us")]  # slow, but not append/rewrite
        reps.append(
            {
                "stages": {
                    "append": stage(append_us, 1000),
                    "rewrite": stage(rewrite_us, 20),
                    "pass": stage(50, 5000),
                },
                "dropped_ticks": 0,
                "log_append_max_us": 900,
                "log_rewrite_max_us": 900,
                "commit_index": 3000,
                "slow_passes": passes,
            }
        )
    return {
        "seconds": 30.0,
        "t_load_ns": t0,
        "wall_s": 33.0,
        "acked": 3000,
        "failed_calls": 0,
        "replicas": reps,
    }


def failover(med_ms: float, *, over: int = 0, stalls: int = 0) -> dict:
    """chaos.run's result as the harness keeps it (run 51424083225's shape)."""
    k = sc.SCORED_ARGS["kills"]
    fos = [med_ms] * (k - over) + [150.0] * over
    det = []
    for i in range(k):
        ps = {"1": [], "2": []}
        if i < stalls:
            ps["1"] = [{"t_ms": -3.0, **slow(0, 40_000, "append_us")}]
        det.append(
            {
                "kill": i,
                "killed": i % 3,
                "failover_ms": fos[i],
                "election_ms": fos[i] - 5,
                "slow_passes": ps,
            }
        )
    return {
        "wall_s": 120.0,
        "kills": [[1.5 * i, f"kill {i}"] for i in range(k)],  # the fault log
        "raft_files": "v1",
        "seed": 1,
        "client_ok": 28000,  # acknowledged calls
        "failover_ms": {"n": k, "median": med_ms},  # a summary: not read
        "election_ms": {"n": k},
        "slow_pass_counts": {"0": 0},
        "check": {
            "acknowledged": 28000,
            "lost_acknowledged": 0,
            "duplicate_accepts": 0,
            "reordered_acknowledged": 0,
            "inputs_identical_across_replicas": True,
            "events_identical_across_replicas": True,
            "history_gaps": {"inputs": [], "events": []},
            "logs_replay_identically": True,
        },
        "kill_detail": det,
    }


ARM = {
    # steady append mean, rewrite-phase append mean, rewrite mean, failover median
    "v1": (100.0, 100.0, 1000.0, 80.0),
    "v2": (100.0, 300.0, 500.0, 80.0),
}


def block(i: int, arm: str) -> dict:
    sa, ra, rw, fo = ARM[arm]
    return {
        "block": i,
        "arm": arm,
        "wall_s": 200.0,
        "steady": load(sa, rw),
        "rewrite": load(ra, rw),
        "failover": failover(fo),
    }


def raw(run_id: int) -> dict:
    return {
        "schema": 1,
        "commit": SHA,
        "run_id": str(run_id),
        "run_attempt": "1",
        "cpu_model": CPU,
        "platform": "Linux",
        "nproc": 4,
        "lsblk": "nvme0n1 MSFT NVMe Accelerator v1.0 150G 0",
        "work_device": "/dev/nvme0n1p1",
        "disk_model": DISK,
        "build": "/b",
        "args": dict(sc.SCORED_ARGS),
        "order": list(sc.ORDER),
        "blocks": [block(i, a) for i, a in enumerate(sc.ORDER)],
        "partial": False,
    }


def meta(run_id: int) -> dict:
    return {
        "id": run_id,
        "run_attempt": 1,
        "path": ".github/workflows/run.yml",
        "head_branch": "main",
        "head_sha": "ee3b19a83d0818bc64d0051a936d09863b3e018f",
        "display_title": f"o1798 Savi-Swar/exchange-engine@{SHA}",
    }


def write_dispatch(root: Path, run_id: int, kind: str) -> Path:
    d = root / f"offload-{run_id}"
    d.mkdir(parents=True)
    (d / "run.json").write_text(json.dumps(meta(run_id)))
    (d / "offload.json").write_text(json.dumps({"rc": 0, "seconds": 900, "commit": SHA}))
    log = [f"repo Savi-Swar/exchange-engine commit {SHA}", "gate: cpu 'x', work on '/dev/x'"]
    if kind == "gated_out":
        log.append("gate: not run (needs CPU /9V74|9V45/ and an MSFT NVMe Accelerator disk)")
        (d / "gate.json").write_text(json.dumps({"gate": "skipped", "cpu_model": "Xeon"}))
    elif kind == "infra":
        log.append("E: apt failed")
    else:
        log.append("harness: start")
        (d / "raft-files-ab.json").write_text(json.dumps(raw(run_id)))
    log.append("--- rc=0 seconds=900")
    (d / "offload.log").write_text("\n".join(log) + "\n")
    return d


def tree(root: Path, kinds=("gated_out", "scored", "infra", "scored", "scored")) -> list[Path]:
    return [write_dispatch(root, 51400000000 + i, k) for i, k in enumerate(kinds)]


def scored(dirs: list[Path]) -> dict:
    return sc.score(sc.collect(dirs), SHA)


@pytest.fixture
def bands(monkeypatch):
    """Bands every synthetic figure meets, so a test sees one bent field only (the
    prediction's own bands are pinned in test_bounds_are_the_predictions)."""
    monkeypatch.setattr(sc, "STEADY_APPEND_MEAN", (0.5, 1.5))
    monkeypatch.setattr(sc, "REWRITE_APPEND_MEAN", (2.0, 4.0))
    monkeypatch.setattr(sc, "REWRITE_MEAN", (0.3, 0.7))
    monkeypatch.setattr(sc, "FAILOVER_MEDIAN", (0.9, 1.1))


def test_the_synthetic_tree_meets_every_claim(tmp_path, bands):
    r = scored(tree(tmp_path))
    assert r["gate_ok"], r["gate_why"]
    assert r["classes"] == ["gated_out", "scored", "infra", "scored", "scored"]
    assert r["scored"] == [1, 3, 4]
    assert all(r["verdicts"].values()), r["verdicts"]
    f = r["figures"]
    assert f["steady_append_mean"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert f["rewrite_append_mean"] == {"v1_first": 3.0, "v2_first": 3.0}
    assert f["rewrite_mean"] == {"v1_first": 0.5, "v2_first": 0.5}


def test_build_then_check_round_trips_and_check_catches_an_edit(tmp_path, bands):
    out = tmp_path / "out.json"
    dirs = tree(tmp_path / "d")
    assert sc.build(out, SHA, dirs) == 0
    assert sc.check(out) == 0
    doc = json.loads(out.read_text())
    doc["verdicts"]["S_safety"] = False
    out.write_text(json.dumps(doc))
    assert sc.check(out) == 1
    doc = json.loads(out.read_text())
    doc["verdicts"]["S_safety"] = True
    doc["dispatches"][1]["raw"]["blocks"][1]["steady"]["replicas"][0]["stages"]["append"][
        "sum_ns"
    ] *= 5
    out.write_text(json.dumps(doc))
    assert sc.check(out) == 1, "a raw figure edited after the build is caught"


def test_the_cli_runs_with_the_standard_library_only(tmp_path):
    out = tmp_path / "out.json"
    dirs = tree(tmp_path / "d")
    p = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), "build", str(out), "--commit", SHA, *map(str, dirs)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert p.returncode == 0, p.stderr
    p = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), "check", str(out)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert p.returncode == 0, p.stdout + p.stderr
    p = subprocess.run(
        [sys.executable, "-I", str(SCRIPT)], capture_output=True, text=True, check=False
    )
    assert p.returncode == 2


# ---- the gate ---------------------------------------------------------------------


def all_false(r: dict) -> bool:
    return not r["gate_ok"] and not any(r["verdicts"].values())


@pytest.mark.parametrize(
    "kinds",
    [
        ("scored", "scored"),  # too few runners
        ("scored", "scored", "scored", "scored"),  # a fourth scored dispatch
        ("gated_out",) * 10 + ("scored", "scored", "scored"),  # over MAX_DISPATCHES
    ],
)
def test_the_runner_count_and_dispatch_cap(tmp_path, bands, kinds):
    assert all_false(scored(tree(tmp_path, kinds)))


def test_twelve_dispatches_are_allowed(tmp_path, bands):
    r = scored(tree(tmp_path, ("gated_out",) * 9 + ("scored",) * 3))
    assert r["gate_ok"], r["gate_why"]


def bend(tmp_path: Path, i: int, name: str, fn) -> list[Path]:
    dirs = tree(tmp_path)
    p = dirs[i] / name
    x = json.loads(p.read_text())
    fn(x)  # edits in place; its return value is ignored (list.pop returns one)
    p.write_text(json.dumps(x))
    return dirs


@pytest.mark.parametrize(
    "name,fn",
    [
        ("run.json", lambda m: m.update(run_attempt=2)),
        ("run.json", lambda m: m.update(path=".github/workflows/other.yml")),
        ("run.json", lambda m: m.update(head_branch="dev")),
        ("run.json", lambda m: m.update(display_title="o1 Savi-Swar/exchange-engine@" + "0" * 40)),
        ("run.json", lambda m: m.update(id="51400000001")),
        ("offload.json", lambda m: m.update(commit="0" * 40)),
    ],
)
@pytest.mark.parametrize("i", [0, 1])  # a gated-out dispatch's record counts too
def test_every_dispatch_record_is_gated(tmp_path, bands, name, fn, i):
    assert all_false(scored(bend(tmp_path, i, name, fn)))


@pytest.mark.parametrize(
    "fn",
    [
        lambda r: r.update(partial=True),
        lambda r: r.pop("partial"),
        lambda r: r.update(commit=SHA[:7]),
        lambda r: r.update(run_id="51400000009"),
        lambda r: r.update(run_attempt="2"),
        lambda r: r.update(schema=2),
        lambda r: r["args"].update(kills=49),
        lambda r: r["args"].update(steady_s=20.0),
        lambda r: r.update(order=["v1", "v2"] * 4),
        lambda r: r.update(cpu_model="AMD EPYC 7763 64-Core Processor"),
        lambda r: r.update(disk_model="Virtual Disk"),
        lambda r: r.update(disk_model=None),
        lambda r: r["blocks"].pop(),
        lambda r: r["blocks"][2].update(arm="v1"),
        lambda r: r["blocks"][2].update(block=3),
        lambda r: r["blocks"][5].update(steady={"error": "no leader elected"}),
        lambda r: r["blocks"][5]["rewrite"].update(acked=0),
        lambda r: r["blocks"][5]["steady"]["replicas"].pop(),
        lambda r: r["blocks"][5]["steady"]["replicas"][1]["stages"].pop("append"),
        lambda r: r["blocks"][5]["steady"]["replicas"][1]["stages"]["append"].update(count=7),
        lambda r: r["blocks"][5]["steady"]["replicas"][1]["stages"]["append"].update(hist=[]),
        lambda r: r["blocks"][5]["steady"]["replicas"][1]["stages"]["append"].update(sum_ns="1"),
        lambda r: r["blocks"][5]["steady"]["replicas"][1].update(slow_passes=None),
        lambda r: r["blocks"][5]["steady"]["replicas"][0]["slow_passes"][2].pop("t_ns"),
        lambda r: r["blocks"][5]["steady"].pop("t_load_ns"),
        lambda r: r["blocks"][5]["failover"].update(kill_detail=None),
        lambda r: r["blocks"][5]["failover"].update(kills=50),
        lambda r: r["blocks"][5]["failover"]["kill_detail"][0].update(failover_ms="fast"),
        lambda r: r["blocks"][5]["failover"]["kill_detail"][0].update(election_ms="x"),
        lambda r: r["blocks"][5]["failover"].update(client_ok=True),
        lambda r: r["blocks"][5]["failover"]["kill_detail"][0].pop("slow_passes"),
        lambda r: r["blocks"][5]["failover"].pop("check"),
        lambda r: r.update(blocks="none"),
    ],
)
def test_a_malformed_or_partial_runner_fails_the_gate(tmp_path, bands, fn):
    r = scored(bend(tmp_path, 3, "raft-files-ab.json", fn))
    assert all_false(r)


@pytest.mark.parametrize("content", ["", "{", "[]", "null"])
def test_a_truncated_raw_file_fails_the_gate_without_a_crash(tmp_path, bands, content):
    dirs = tree(tmp_path)
    (dirs[3] / "raft-files-ab.json").write_text(content)
    assert all_false(scored(dirs))


def test_a_scored_dispatch_with_no_raw_is_scored_and_fails(tmp_path, bands):
    """The harness started, then the runner died: still the scored run."""
    dirs = tree(tmp_path)
    (dirs[3] / "raft-files-ab.json").unlink()
    r = scored(dirs)
    assert r["classes"][3] == "scored" and all_false(r)


def test_a_gate_file_beside_a_raw_file_is_malformed(tmp_path, bands):
    dirs = tree(tmp_path)
    (dirs[2] / "raft-files-ab.json").write_text(json.dumps(raw(51400000002)))
    r = scored(dirs)
    assert r["classes"][2] == "malformed" and all_false(r)


def test_a_short_commit_fails_the_gate(tmp_path, bands, monkeypatch):
    """Every record names the same short commit: still refused (40 hex digits only)."""
    monkeypatch.setattr(sys.modules[__name__], "SHA", SHA[:12])
    assert all_false(sc.score(sc.collect(tree(tmp_path)), SHA[:12]))


@pytest.mark.parametrize("name", ["run.json", "offload.json"])
def test_a_record_that_is_not_an_object_fails_the_gate(tmp_path, bands, name):
    dirs = tree(tmp_path)
    (dirs[1] / name).write_text(json.dumps([meta(51400000001)]))
    assert all_false(scored(dirs))


# ---- figures and claims ---------------------------------------------------------------


def bend_arm(tmp_path: Path, arm: str, fn, runners=(1, 3, 4)) -> list[Path]:
    dirs = tree(tmp_path)
    for i in runners:
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for b in x["blocks"]:
            if b["arm"] == arm:
                fn(b)
        p.write_text(json.dumps(x))
    return dirs


def set_mean(ph: dict, name: str, us: float) -> None:
    for r in ph["replicas"]:
        r["stages"][name] = stage(us, r["stages"][name]["count"])


@pytest.mark.parametrize(
    "fn",
    [
        lambda b: b["failover"]["check"].update(lost_acknowledged=1),
        lambda b: b["failover"]["check"].update(duplicate_accepts=1),
        lambda b: b["failover"]["check"].update(reordered_acknowledged=2),
        lambda b: b["failover"]["check"].update(inputs_identical_across_replicas=False),
        lambda b: b["failover"]["check"].update(events_identical_across_replicas=None),
        lambda b: b["failover"]["check"].update(logs_replay_identically=None),
        lambda b: b["failover"]["check"]["history_gaps"]["events"].append([3, 5]),
        lambda b: b["failover"]["check"].pop("history_gaps"),
        lambda b: b["failover"].update(client_ok=0),
        lambda b: b["failover"]["kills"].pop(),
        lambda b: b["failover"]["kill_detail"].pop(),
        lambda b: b["failover"]["kill_detail"][7].update(failover_ms=None),
    ],
)
def test_one_unsafe_block_fails_safety_and_the_net_win(tmp_path, bands, fn):
    dirs = tree(tmp_path)
    p = dirs[4] / "raft-files-ab.json"
    x = json.loads(p.read_text())
    fn(x["blocks"][6])
    p.write_text(json.dumps(x))
    r = scored(dirs)
    assert r["gate_ok"]
    assert not r["verdicts"]["S_safety"] and not r["verdicts"]["NW_net_win"]
    assert r["verdicts"]["R1_rewrite_mean_ratio_in_band"]


def test_ratios_pair_blocks_by_order(tmp_path, bands):
    """v2 slower only in the blocks it ran second (v1-first pairs): only that order moves."""
    dirs = tree(tmp_path)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for j in (1, 5):  # the v2 block of each v1-first pair
            set_mean(x["blocks"][j]["steady"], "append", 200.0)
        p.write_text(json.dumps(x))
    f = scored(dirs)["figures"]
    assert f["steady_append_mean"] == {"v1_first": 2.0, "v2_first": 1.0}


def test_the_geometric_mean_over_pairs(tmp_path, bands):
    dirs = tree(tmp_path)
    p = dirs[1] / "raft-files-ab.json"
    x = json.loads(p.read_text())
    set_mean(x["blocks"][1]["rewrite"], "rewrite", 4000.0)  # one pair 4.0, five 0.5
    p.write_text(json.dumps(x))
    f = scored(dirs)["figures"]
    assert f["rewrite_mean"]["v1_first"] == pytest.approx((4.0 * 0.5**5) ** (1 / 6), abs=1e-4)
    assert f["rewrite_mean"]["v2_first"] == 0.5


def test_slow_passes_count_after_the_load_starts_and_by_their_largest_part(tmp_path, bands):
    dirs = bend_arm(
        tmp_path, "v2", lambda b: b.update(steady=load(100.0, 500.0, appslow=2, rwslow=1))
    )
    f = scored(dirs)["figures"]
    # 2 per v2 block x 2 pairs per order x 3 runners; start-up and 19.999 ms passes left out.
    assert f["steady_append_slow"] == {
        "v1_first": {"v1": 0, "v2": 12},
        "v2_first": {"v1": 0, "v2": 12},
    }


def test_extend_counts_as_append_and_ties_go_to_the_first_name():
    p = slow(5, 30_000, "extend_us")
    assert sc.dominant(p) == "extend_us"
    q = slow(5, 30_000, "append_us") | {"rewrite_us": 29_985}  # append_us == rewrite_us
    assert sc.dominant(q) == "append_us"
    assert sc.slow_count([p, q], sc.APPEND_PARTS, None) == 2


def test_the_quantile_is_the_bucket_upper_edge():
    h = [0] * NB
    h[7] = 98  # [64, 128) us
    h[13] = 2  # [4096, 8192) us
    assert sc.quantile_us(h, 0.5) == 128
    assert sc.quantile_us(h, 0.98) == 128
    assert sc.quantile_us(h, 0.99) == 8192
    assert sc.quantile_us([0] * NB, 0.5) is None


def test_a_count_may_rise_by_the_slack_or_half_and_no_more():
    assert sc.no_worse({"o": {"v1": 0, "v2": 3}})
    assert not sc.no_worse({"o": {"v1": 0, "v2": 4}})
    assert sc.no_worse({"o": {"v1": 10, "v2": 15}})
    assert not sc.no_worse({"o": {"v1": 10, "v2": 16}})
    assert not sc.no_worse({"a": {"v1": 0, "v2": 0}, "b": {"v1": 0, "v2": 4}}), "each order"


def test_halved_needs_a_v1_count_of_at_least_gain_min():
    assert sc.halved({"o": {"v1": 4, "v2": 2}})
    assert not sc.halved({"o": {"v1": 3, "v2": 0}})
    assert not sc.halved({"o": {"v1": 4, "v2": 3}})


def test_a_band_needs_both_orders_and_unset_bands_fail():
    assert sc.in_band({"a": 1.0, "b": 1.2}, (0.9, 1.2))
    assert not sc.in_band({"a": 1.0, "b": 1.21}, (0.9, 1.2))
    assert not sc.in_band({"a": 1.0, "b": None}, (0.9, 1.2))
    assert not sc.in_band({"a": 1.0, "b": 1.0}, (None, None))


# ---- the net-win rule ---------------------------------------------------------------


def test_rewrites_alone_never_pass_when_appends_get_worse(tmp_path, bands):
    """The synthetic v2 halves the rewrite (a gain); steady appends 1.11x fail it."""
    dirs = bend_arm(tmp_path, "v2", lambda b: set_mean(b["steady"], "append", 111.0))
    r = scored(dirs)
    assert r["figures"]["rewrite_mean"] == {"v1_first": 0.5, "v2_first": 0.5}
    assert not r["verdicts"]["NW_net_win"]
    dirs = bend_arm(tmp_path / "b", "v2", lambda b: set_mean(b["steady"], "append", 110.0))
    assert scored(dirs)["verdicts"]["NW_net_win"], "1.10x is the margin, inclusive"


def test_rewrites_alone_never_pass_when_append_tails_get_worse(tmp_path, bands):
    dirs = bend_arm(tmp_path, "v2", lambda b: b.update(steady=load(100.0, 500.0, appslow=1)))
    r = scored(dirs)  # 6 per order against 0: over the slack of 3
    assert not r["verdicts"]["A2_steady_append_slow_passes_no_worse"]
    assert not r["verdicts"]["NW_net_win"]


@pytest.mark.parametrize(
    "fn",
    [
        lambda b: b.update(failover=failover(84.5)),  # median 1.056x
        lambda b: b.update(failover=failover(80.0, over=2)),  # 12 per order over 100 ms
        lambda b: b.update(failover=failover(80.0, stalls=1)),  # 6 kills with an append stall
    ],
)
def test_rewrites_alone_never_pass_when_failover_gets_worse(tmp_path, bands, fn):
    r = scored(bend_arm(tmp_path, "v2", fn))
    assert r["gate_ok"] and r["verdicts"]["S_safety"]
    assert not r["verdicts"]["NW_net_win"]


def test_no_gain_no_net_win(tmp_path, bands):
    """Everything equal: non-inferior everywhere, but nothing better."""
    dirs = bend_arm(tmp_path, "v2", lambda b: b.update(rewrite=load(300.0, 1000.0)))
    r = scored(dirs)
    assert r["figures"]["rewrite_mean"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert not r["verdicts"]["NW_net_win"]
    dirs = bend_arm(tmp_path / "b", "v2", lambda b: b.update(rewrite=load(300.0, 800.0)))
    assert scored(dirs)["verdicts"]["NW_net_win"], "0.80x rewrite is a gain, inclusive"
    dirs = bend_arm(tmp_path / "c", "v2", lambda b: b.update(rewrite=load(300.0, 850.0)))
    assert not scored(dirs)["verdicts"]["NW_net_win"], "0.85x is no gain"


def test_a_gain_in_one_order_only_is_no_gain(tmp_path, bands):
    dirs = tree(tmp_path)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for j in (2, 6):  # the v2 blocks of the v2-first pairs: rewrite as v1's
            set_mean(x["blocks"][j]["rewrite"], "rewrite", 1000.0)
        p.write_text(json.dumps(x))
    r = scored(dirs)
    assert r["figures"]["rewrite_mean"] == {"v1_first": 0.5, "v2_first": 1.0}
    assert not r["verdicts"]["NW_net_win"]


def test_the_rewrite_phase_appends_are_scored_but_outside_the_net_win(tmp_path, bands):
    """v2's rewrite-phase appends at 3x (claim A3's band) leave the net win standing."""
    r = scored(tree(tmp_path))
    assert r["figures"]["rewrite_append_mean"]["v1_first"] == 3.0
    assert r["verdicts"]["NW_net_win"]


def test_an_unset_band_fails_its_claim_only(tmp_path):
    """Before the bands are set (the module's None) the band claims are false."""
    r = scored(tree(tmp_path))
    assert r["gate_ok"]
    if sc.STEADY_APPEND_MEAN[0] is None:
        assert not r["verdicts"]["A1_steady_append_mean_ratio_in_band"]
    assert r["verdicts"]["S_safety"]


def test_claim_names_are_frozen():
    assert sc.CLAIMS == (
        "S_safety",
        "A1_steady_append_mean_ratio_in_band",
        "A2_steady_append_slow_passes_no_worse",
        "A3_rewrite_phase_append_mean_ratio_in_band",
        "R1_rewrite_mean_ratio_in_band",
        "R2_rewrite_slow_passes_no_worse",
        "F1_failover_median_ratio_in_band",
        "F2_failover_over_100ms_no_worse",
        "NW_net_win",
    )


def test_the_atomic_write_leaves_no_temporary(tmp_path, bands):
    out = tmp_path / "out.json"
    sc.build(out, SHA, tree(tmp_path / "d"))
    assert out.is_file() and not (tmp_path / "out.json.tmp").exists()


def test_copy_is_unchanged_by_scoring(tmp_path, bands):
    ds = sc.collect(tree(tmp_path))
    before = copy.deepcopy(ds)
    sc.score(ds, SHA)
    assert ds == before


def test_a_failover_of_exactly_100_ms_is_over_and_summaries_are_not_read():
    ph = failover(80.0)
    ph["kill_detail"][0]["failover_ms"] = 100.0
    ph["kill_detail"][1]["failover_ms"] = 99.9
    ph["failover_ms"] = {"n": 50, "median": 5.0}  # chaos's summary: the scorer ignores it
    f = sc.failover_phase(ph, sc.SCORED_ARGS["kills"])
    assert f["failover_over_100"] == 1
    assert f["failover_median_ms"] == 80.0
    assert f["election_median_ms"] == 75.0
    assert f["safe"]
