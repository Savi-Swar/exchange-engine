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


def load(
    append_us: float,
    rewrite_us: float,
    *,
    appslow: int = 0,
    rwslow: int = 0,
    otherslow: int = 0,
    acked: int = 3000,
) -> dict:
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
            passes += [slow(t0 + 400 + k, 30_000, "apply_us") for k in range(otherslow)]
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
        "acked": acked,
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
    # steady append mean, rewrite-phase append mean, rewrite mean, failover median,
    # steady orders acknowledged, rewrite-phase orders acknowledged. v2's only gain is
    # the steady orders, 4/3 of v1's (a client total).
    "v1": (100.0, 100.0, 1000.0, 80.0, 3000, 3000),
    "v2": (100.0, 100.0, 500.0, 80.0, 4000, 3000),
}


def block(i: int, arm: str) -> dict:
    sa, ra, rw, fo, so, ro = ARM[arm]
    return {
        "block": i,
        "arm": arm,
        "wall_s": 200.0,
        "steady": load(sa, rw, acked=so),
        "rewrite": load(ra, rw, acked=ro),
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
    monkeypatch.setattr(sc, "REWRITE_APPEND_MEAN", (0.5, 1.5))
    monkeypatch.setattr(sc, "STEADY_ORDERS", (1.2, 1.5))
    monkeypatch.setattr(sc, "REWRITE_ORDERS", (0.8, 1.2))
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
    assert f["rewrite_append_mean"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert f["rewrite_mean"] == {"v1_first": 0.5, "v2_first": 0.5}
    assert f["steady_orders"] == {"v1_first": 1.3333, "v2_first": 1.3333}
    assert f["rewrite_orders"] == {"v1_first": 1.0, "v2_first": 1.0}
    cpu = "AMD EPYC 9V74 80-Core Processor"
    zero = {o: {"v1": 0.0, "v2": 0.0} for o in ("v1_first", "v2_first")}
    per_k = {k: zero for k in ("steady_append_slow", "rewrite_append_slow", "rewrite_slow")}
    assert r["slow_per_1000_orders"] == per_k
    assert r["by_cpu"] == {cpu: {"runners": 3, "figures": f, "slow_per_1000_orders": per_k}}


def test_slow_passes_per_1000_orders_are_described_never_scored(tmp_path, bands):
    """v2 acknowledges 2,500 rewrite-phase orders a block with 6 append slow passes, v1
    2,000 with 3 (the steady phase's 3,000 and 4,000 differ, so the right phase divides):
    per order and arm over 3 runners x 2 blocks, v2 36 / 15,000 = 2.4 per 1,000, v1
    18 / 12,000 = 1.5. The count rule fails (36 > 18 + 9); the description changes no
    verdict."""

    def arm(rewrite_us, n, k):
        def fn(b):
            b["rewrite"] = load(100.0, rewrite_us, appslow=k, rwslow=1, acked=n)

        return fn

    dirs = bend_arm(tmp_path, "v1", arm(1000.0, 2000, 3))
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for b in x["blocks"]:
            if b["arm"] == "v2":
                arm(500.0, 2500, 6)(b)
        p.write_text(json.dumps(x))
    r = scored(dirs)
    both = {o: {"v1": 1.5, "v2": 2.4} for o in ("v1_first", "v2_first")}
    assert r["slow_per_1000_orders"]["rewrite_append_slow"] == both
    rw = {o: {"v1": 0.5, "v2": 0.4} for o in ("v1_first", "v2_first")}
    assert r["slow_per_1000_orders"]["rewrite_slow"] == rw
    cpu = "AMD EPYC 9V74 80-Core Processor"
    assert r["by_cpu"][cpu]["slow_per_1000_orders"] == r["slow_per_1000_orders"]
    assert not r["verdicts"]["NW_net_win"]  # the fixed-time count still fails the rule
    assert r["verdicts"]["R2_rewrite_slow_passes_no_worse"]  # 6 against 6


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
        lambda r: r.update(cpu_model=""),
        lambda r: r.update(cpu_model=None),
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


def test_a_raw_file_with_no_harness_start_is_malformed(tmp_path, bands):
    dirs = tree(tmp_path)
    (dirs[2] / "raft-files-ab.json").write_text(json.dumps(raw(51400000002)))
    r = scored(dirs)
    assert r["classes"][2] == "malformed" and all_false(r)


@pytest.mark.parametrize("i", [0, 3])  # beside a gated-out dispatch's gate, a scored one's raw
def test_a_gate_file_beside_a_raw_file_is_malformed(tmp_path, bands, i):
    """Prediction: "a gate.json beside a raw file is malformed", whatever the log says (the
    job writes gate.json only when it exits before the harness)."""
    dirs = tree(tmp_path)
    (dirs[i] / "raft-files-ab.json").write_text(json.dumps(raw(51400000000 + i)))
    (dirs[i] / "gate.json").write_text(json.dumps({"gate": "skipped", "cpu_model": "x"}))
    r = scored(dirs)
    assert r["classes"][i] == "malformed" and all_false(r)


@pytest.mark.parametrize(
    "rc_line", ["--- rc=1 seconds=900", "--- rc=137 seconds=3600", "--- rc=01 seconds=9", None]
)
def test_a_scored_runner_that_did_not_exit_zero_fails_the_gate(tmp_path, bands, rc_line):
    """A crash fails the gate even with a complete raw file; no exit line (cancelled at
    the limit) too."""
    dirs = tree(tmp_path)
    log = dirs[3] / "offload.log"
    lines = [ln for ln in log.read_text().splitlines() if not ln.startswith("--- rc=")]
    log.write_text("\n".join(lines + ([rc_line] if rc_line else [])) + "\n")
    r = scored(dirs)
    assert r["classes"][3] == "scored" and all_false(r)


def test_a_gated_out_dispatch_need_not_exit_zero(tmp_path, bands):
    dirs = tree(tmp_path)
    log = dirs[0] / "offload.log"
    log.write_text(log.read_text().replace("--- rc=0 ", "--- rc=1 "))
    assert scored(dirs)["gate_ok"]


EVIDENCE = ROOT / "tools" / "tests" / "evidence" / "raft_files_ab_cancelled"
CANCELLED_SHA = "34cd338e2005580a644a43348a5a53e8979758bb"  # offload 51448451880's commit


def cancelled_tree(root: Path, *, log: bool = True) -> list[Path]:
    """Offload 51448451880 copied as `offload wait` left it (offload.log only, cancelled
    in `uv sync`'s checks) with its API record, then three scored runners after it."""
    d = root / "offload-51448451880"
    d.mkdir(parents=True)
    (d / "run.json").write_bytes((EVIDENCE / "run.json").read_bytes())
    if log:
        (d / "offload.log").write_bytes((EVIDENCE / "offload.log").read_bytes())
    return [d] + [write_dispatch(root, 51448451881 + i, "scored") for i in range(3)]


@pytest.mark.parametrize("log", [True, False])  # cancelled, or never started (no log)
def test_a_cancelled_infra_dispatch_is_bound_by_its_title(tmp_path, bands, monkeypatch, log):
    monkeypatch.setattr(sys.modules[__name__], "SHA", CANCELLED_SHA)
    dirs = cancelled_tree(tmp_path, log=log)
    assert not (dirs[0] / "offload.json").exists()
    r = sc.score(sc.collect(dirs), CANCELLED_SHA)
    assert r["classes"] == ["infra", "scored", "scored", "scored"]
    assert r["gate_ok"], r["gate_why"]
    assert all(r["verdicts"].values())


def test_a_cancelled_dispatch_titled_with_another_commit_fails(tmp_path, bands):
    dirs = cancelled_tree(tmp_path)  # the runners at SHA, the cancelled run at 34cd338
    r = scored(dirs)
    assert r["classes"][0] == "infra" and all_false(r)


@pytest.mark.parametrize("i", [0, 1])
def test_a_gated_out_or_scored_dispatch_needs_its_offload_json(tmp_path, bands, i):
    dirs = tree(tmp_path)
    (dirs[i] / "offload.json").unlink()
    assert all_false(scored(dirs))


def test_an_infra_dispatch_offload_json_still_names_the_commit(tmp_path, bands):
    assert all_false(scored(bend(tmp_path, 2, "offload.json", lambda m: m.update(commit="0" * 40))))


@pytest.mark.parametrize(
    "pick",
    [
        lambda d: [d[1], d[1], d[1]],  # one run listed three times
        lambda d: [d[4], d[3], d[1]],  # out of dispatch order
        lambda d: [d[0], d[0], d[1], d[3], d[4]],  # a gated-out run listed twice
        lambda d: [d[0], d[1], d[2], d[4], d[3]],  # the last two swapped
    ],
)
def test_dispatches_are_distinct_and_in_dispatch_order(tmp_path, bands, pick):
    assert all_false(scored(pick(tree(tmp_path))))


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


@pytest.mark.parametrize("phase", ["steady", "rewrite"])
def test_a_gain_never_passes_when_appends_get_worse_in_either_phase(tmp_path, bands, phase):
    """The synthetic v2 gains steady orders (4/3); appends 1.11x in either load phase
    fail the net win, 1.10x is the margin, inclusive."""
    dirs = bend_arm(tmp_path, "v2", lambda b: set_mean(b[phase], "append", 111.0))
    r = scored(dirs)
    assert r["figures"]["steady_orders"]["v1_first"] > 1.25
    assert not r["verdicts"]["NW_net_win"]
    dirs = bend_arm(tmp_path / "b", "v2", lambda b: set_mean(b[phase], "append", 110.0))
    assert scored(dirs)["verdicts"]["NW_net_win"]


@pytest.mark.parametrize("phase", ["steady", "rewrite"])
def test_a_gain_never_passes_when_append_tails_get_worse_in_either_phase(tmp_path, bands, phase):
    def fn(b):
        b[phase] = load(100.0, 500.0, appslow=1, acked=b[phase]["acked"])

    r = scored(bend_arm(tmp_path, "v2", fn))  # 6 per order against 0: over the slack of 3
    assert not r["verdicts"]["NW_net_win"]
    if phase == "steady":
        assert not r["verdicts"]["A2_steady_append_slow_passes_no_worse"]


def test_rewrite_phase_orders_bound_the_net_win(tmp_path, bands):
    """Fewer orders through the rewrite phase (each waits longer) fail it below 0.91."""
    dirs = bend_arm(tmp_path, "v2", lambda b: b["rewrite"].update(acked=2700))  # 0.90
    r = scored(dirs)
    assert r["figures"]["rewrite_orders"] == {"v1_first": 0.9, "v2_first": 0.9}
    assert not r["verdicts"]["NW_net_win"]
    dirs = bend_arm(tmp_path / "b", "v2", lambda b: b["rewrite"].update(acked=2730))  # 0.91
    assert scored(dirs)["verdicts"]["NW_net_win"]
    dirs = bend_arm(tmp_path / "c", "v2", lambda b: b["steady"].update(acked=2700))
    assert not scored(dirs)["verdicts"]["NW_net_win"], "and through the steady phase"


@pytest.mark.parametrize(
    "fn",
    [
        lambda b: b.update(failover=failover(84.5)),  # median 1.056x
        lambda b: b.update(failover=failover(80.0, over=2)),  # 12 per order over 100 ms
        lambda b: b.update(failover=failover(80.0, stalls=1)),  # 6 kills with an append stall
    ],
)
def test_a_gain_never_passes_when_failover_gets_worse(tmp_path, bands, fn):
    r = scored(bend_arm(tmp_path, "v2", fn))
    assert r["gate_ok"] and r["verdicts"]["S_safety"]
    assert not r["verdicts"]["NW_net_win"]


def test_a_stage_that_got_faster_is_no_gain(tmp_path, bands):
    """With the client totals equal, a rewrite at half the time and appends at half the
    time are no gain: their time could have moved into another part of the loop."""

    def fn(b):
        b["steady"]["acked"] = 3000
        set_mean(b["steady"], "append", 50.0)

    r = scored(bend_arm(tmp_path, "v2", fn))
    f = r["figures"]
    assert f["rewrite_mean"] == {"v1_first": 0.5, "v2_first": 0.5}
    assert f["steady_append_mean"] == {"v1_first": 0.5, "v2_first": 0.5}
    assert f["steady_orders"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert not r["verdicts"]["NW_net_win"]


@pytest.mark.parametrize(
    "orders,gain",
    [(3750, True), (3700, False)],  # 1.25x inclusive; 1.233x is no gain
)
def test_the_orders_gain_is_1_25x(tmp_path, bands, orders, gain):
    r = scored(bend_arm(tmp_path, "v2", lambda b: b["steady"].update(acked=orders)))
    assert r["verdicts"]["NW_net_win"] is gain


@pytest.mark.parametrize("phase", ["steady", "rewrite"])
def test_every_slow_pass_halved_is_a_gain(tmp_path, bands, phase):
    """v1 with 2 more slow passes (apply) per block than v2, every block also holding
    one 20 ms send pass: 18 per order against 6, halved, with the client totals equal."""

    def v1(b):
        b[phase] = load(100.0, 1000.0, otherslow=2, acked=3000)

    def v2(b):
        b["steady"]["acked"] = 3000

    dirs = bend_arm(tmp_path, "v1", v1)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for blk in x["blocks"]:
            if blk["arm"] == "v2":
                v2(blk)
        p.write_text(json.dumps(x))
    r = scored(dirs)
    assert r["figures"][f"{phase}_slow_all"]["v1_first"] == {"v1": 18, "v2": 6}
    assert r["verdicts"]["NW_net_win"]


def test_a_gain_in_one_order_only_is_no_gain(tmp_path, bands):
    dirs = tree(tmp_path)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for j in (2, 6):  # the v2 blocks of the v2-first pairs: orders as v1's
            x["blocks"][j]["steady"]["acked"] = 3000
        p.write_text(json.dumps(x))
    r = scored(dirs)
    assert r["figures"]["steady_orders"] == {"v1_first": 1.3333, "v2_first": 1.0}
    assert not r["verdicts"]["NW_net_win"]


def test_the_cpu_breakdown_is_description_only(tmp_path, bands):
    dirs = tree(tmp_path)
    p = dirs[3] / "raft-files-ab.json"
    x = json.loads(p.read_text())
    x["cpu_model"] = "INTEL(R) XEON(R) PLATINUM 8573C"
    for blk in x["blocks"]:
        if blk["arm"] == "v2":
            blk["failover"] = failover(200.0)  # this runner alone: v2 much worse
    p.write_text(json.dumps(x))
    r = scored(dirs)
    assert sorted(r["by_cpu"]) == [
        "AMD EPYC 9V74 80-Core Processor",
        "INTEL(R) XEON(R) PLATINUM 8573C",
    ]
    assert r["by_cpu"]["INTEL(R) XEON(R) PLATINUM 8573C"]["runners"] == 1
    assert r["by_cpu"]["INTEL(R) XEON(R) PLATINUM 8573C"]["figures"]["failover_median"] == {
        "v1_first": 2.5,
        "v2_first": 2.5,
    }
    assert r["by_cpu"]["AMD EPYC 9V74 80-Core Processor"]["figures"]["failover_median"] == {
        "v1_first": 1.0,
        "v2_first": 1.0,
    }
    # The scored figure pools the three runners: (1 x 1 x 2.5)^(1/3) per pair set.
    assert r["figures"]["failover_median"]["v1_first"] == round(2.5 ** (1 / 3), 4)


def test_an_unset_band_fails_its_claim_only(tmp_path, monkeypatch):
    """An unset band (None) fails its claim and no other."""
    monkeypatch.setattr(sc, "STEADY_APPEND_MEAN", (None, None))
    r = scored(tree(tmp_path))
    assert r["gate_ok"]
    assert not r["verdicts"]["A1_steady_append_mean_ratio_in_band"]
    assert r["verdicts"]["S_safety"]


def test_bounds_are_the_predictions():
    assert sc.STEADY_APPEND_MEAN == (0.35, 0.60)
    assert sc.REWRITE_APPEND_MEAN == (0.35, 0.85)
    assert sc.STEADY_ORDERS == (1.35, 1.70)
    assert sc.REWRITE_ORDERS == (1.10, 1.75)
    assert sc.REWRITE_MEAN == (0.30, 0.60)
    assert sc.FAILOVER_MEDIAN == (0.95, 1.05)
    assert (sc.NW_APPEND_MEAN_MAX, sc.NW_ORDERS_MIN, sc.NW_FAILOVER_MEDIAN_MAX) == (
        1.10,
        0.91,
        1.05,
    )
    assert (sc.NW_COUNT_SLACK, sc.GAIN_ORDERS, sc.GAIN_RATIO, sc.GAIN_MIN) == (3, 1.25, 0.80, 4)
    assert (sc.RUNNERS, sc.MAX_DISPATCHES, sc.SLOW_US, sc.FAILOVER_SLOW_MS) == (
        3,
        12,
        20_000,
        100.0,
    )


def test_claim_names_are_frozen():
    assert sc.CLAIMS == (
        "S_safety",
        "A1_steady_append_mean_ratio_in_band",
        "A2_steady_append_slow_passes_no_worse",
        "A3_rewrite_phase_append_mean_ratio_in_band",
        "T1_steady_orders_ratio_in_band",
        "T2_rewrite_phase_orders_ratio_in_band",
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


@pytest.mark.parametrize("med,gain", [(64.0, True), (68.0, False)])  # 0.80x, 0.85x
def test_the_failover_median_gain_is_0_80x(tmp_path, bands, med, gain):
    def fn(b):
        b["steady"]["acked"] = 3000  # no orders gain
        b["failover"] = failover(med)

    r = scored(bend_arm(tmp_path, "v2", fn))
    assert r["verdicts"]["NW_net_win"] is gain


def test_a_margin_broken_in_one_order_only_fails_the_net_win(tmp_path, bands):
    dirs = tree(tmp_path)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for j in (1, 5):  # the v2 blocks of the v1-first pairs
            x["blocks"][j]["failover"] = failover(90.0)
        p.write_text(json.dumps(x))
    r = scored(dirs)
    assert r["figures"]["failover_median"] == {"v1_first": 1.125, "v2_first": 1.0}
    assert not r["verdicts"]["NW_net_win"]


# ---- pins (hand mutants that survived Verifier 2's round on 04558db) -------------------


def test_a_band_includes_both_edges():
    assert sc.in_band({"a": 0.35, "b": 0.5}, (0.35, 0.60))
    assert sc.in_band({"a": 0.60, "b": 0.5}, (0.35, 0.60))


def test_halved_needs_each_order():
    assert not sc.halved({"a": {"v1": 10, "v2": 4}, "b": {"v1": 10, "v2": 6}})
    assert not sc.halved({"a": {"v1": 10, "v2": 4}, "b": {"v1": 3, "v2": 0}})


def test_the_v2_first_order_reads_both_its_pairs(tmp_path, bands):
    """v1 slower only in block 7 (the second v2-first pair, (7, 6)): that order is
    sqrt(1 x 0.5) over every runner, the other order unmoved."""
    dirs = tree(tmp_path)
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        set_mean(x["blocks"][7]["steady"], "append", 200.0)
        p.write_text(json.dumps(x))
    f = scored(dirs)["figures"]
    assert f["steady_append_mean"] == {"v1_first": 1.0, "v2_first": 0.7071}


def test_rewrite_phase_orders_alone_are_a_gain(tmp_path, bands):
    def fn(b):
        b["steady"]["acked"] = 3000
        b["rewrite"]["acked"] = 3750

    r = scored(bend_arm(tmp_path, "v2", fn))
    assert r["figures"]["steady_orders"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert r["figures"]["rewrite_orders"] == {"v1_first": 1.25, "v2_first": 1.25}
    assert r["verdicts"]["NW_net_win"]


def test_failovers_over_100_ms_halved_alone_are_a_gain(tmp_path, bands):
    """v1 8 kills of 150 ms per block, v2 2: 48 against 12 per order, medians equal."""
    dirs = bend_arm(tmp_path, "v1", lambda b: b.update(failover=failover(80.0, over=8)))
    for i in (1, 3, 4):
        p = dirs[i] / "raft-files-ab.json"
        x = json.loads(p.read_text())
        for blk in x["blocks"]:
            if blk["arm"] == "v2":
                blk["steady"]["acked"] = 3000
                blk["failover"] = failover(80.0, over=2)
        p.write_text(json.dumps(x))
    r = scored(dirs)
    f = r["figures"]
    assert f["failover_over_100"]["v1_first"] == {"v1": 48, "v2": 12}
    assert f["failover_median"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert f["steady_orders"] == {"v1_first": 1.0, "v2_first": 1.0}
    assert r["verdicts"]["NW_net_win"]


def test_an_append_stall_kill_needs_an_append_dominated_pass():
    fo = failover(80.0)
    fo["kill_detail"][0]["slow_passes"]["1"] = [{"t_ms": -3.0, **slow(0, 40_000, "rewrite_us")}]
    assert sc.failover_phase(fo, sc.SCORED_ARGS["kills"])["append_stall_kills"] == 0
    fo["kill_detail"][1]["slow_passes"]["2"] = [{"t_ms": -3.0, **slow(0, 40_000, "extend_us")}]
    assert sc.failover_phase(fo, sc.SCORED_ARGS["kills"])["append_stall_kills"] == 1


def test_the_median_of_an_even_count_is_the_mean_of_the_middle_two():
    assert sc.median([4.0, 1.0, 3.0, 2.0]) == 2.5
    fo = failover(60.0)  # 50 kills: 25 at 60 ms, 25 at 80 ms
    for k in fo["kill_detail"][25:]:
        k["failover_ms"] = 80.0
    assert sc.failover_phase(fo, sc.SCORED_ARGS["kills"])["failover_median_ms"] == 70.0


def test_a_pass_that_woke_as_the_load_started_counts():
    """The prediction: a pass that woke at or after the load started (t_ns >= t_load_ns)."""
    assert sc.slow_count([slow(1_000, 25_000, "append_us")], sc.APPEND_PARTS, 1_000) == 1
    assert sc.slow_count([slow(999, 25_000, "append_us")], sc.APPEND_PARTS, 1_000) == 0
