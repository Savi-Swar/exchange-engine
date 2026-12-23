"""The committed faulty-week outcome: the score rebuilds from the three committed raw
results at the scored commit, the three runners are three distinct runs, and the figures
the Outcome section of bench/predictions/2026-12-23-auction-faults.md quotes hold. The
literals here are the quoted figures; this test does not read the prediction."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "auction_faults_score", REPO / "scripts" / "auction_faults_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["auction_faults_score"] = sc
spec.loader.exec_module(sc)

COMMIT = "ec4f3d8185010440a94c5265a87765444a54446a"
RUNS = ["51284793698", "51289663917", "51294615086"]
SCORE = REPO / f"bench/results/faults-week-auction-score-gha-{'-'.join(RUNS)}.json"
RAWS = [REPO / f"bench/results/faults-week-auction-gha-{r}.json" for r in RUNS]
D = json.loads(SCORE.read_text())
S = [p["summary"] for p in D["runners"]]
BUILD = "/home/runner/work/offload/offload/build"


def test_the_score_rebuilds_from_the_committed_raws_at_the_scored_commit(tmp_path):
    out = tmp_path / "score.json"
    specs = [f"{r}={p}" for r, p in zip(RUNS, RAWS, strict=True)]
    assert sc.main(["build", str(out), "--commit", COMMIT, *specs]) == 0
    assert json.loads(out.read_text()) == D
    assert sc.main(["check", str(SCORE)]) == 0
    assert [x["raw"] for x in D["raw"]] == [json.loads(p.read_text()) for p in RAWS]


def test_three_distinct_runs_at_the_scored_commit():
    assert D["commit"] == COMMIT and D["runners_ok"] is True
    assert [p["run"] for p in D["runners"]] == RUNS
    raws = [x["raw"] for x in D["raw"]]
    for x in raws:
        assert re.fullmatch(r"[0-9a-f]{40}", x["commit"]) and x["commit"] == COMMIT
        assert x["partial"] is False
        assert x["args"]["build"] == BUILD
    assert len({x["log_table"]["sha256"] for x in raws}) == 3
    assert len({x["started_utc"] for x in raws}) == 3
    assert [x["started_utc"][11:19] for x in raws] == ["08:18:40", "08:44:39", "09:11:07"]


def test_the_runners_cpus_and_disks():
    assert [s["cpu_model"] for s in S] == [
        "Intel(R) Xeon(R) 6975P-C",
        "AMD EPYC 9V74 80-Core Processor",
        "AMD EPYC 7763 64-Core Processor",
    ]
    assert [s["work_device"] for s in S] == ["/dev/mapper/cow-root", "/dev/nvme0n1p1", "/dev/sda1"]
    disks = [" ".join(" ".join(s["disks"]).split()) for s in S]
    assert "nvme0n1 Amazon Elastic Block Store 150G" in disks[0]
    assert "nvme0n1 MSFT NVMe Accelerator v1.0 150G" in disks[1]
    assert "sda Virtual Disk 150G" in disks[2]


def test_every_claim_held_on_every_runner():
    assert D["claims"] == {str(k): True for k in range(1, 12)}
    for p in D["runners"]:
        assert all(p["claims"].values()), p["run"]


def test_the_quoted_figures():
    for s in S:
        assert (s["answered"], s["expected"], s["log_auctions"], s["errors"]) == (
            2_800_000,
            2_800_000,
            2_800_000,
            0,
        )
        assert s["log_seqs_in_order"] and s["log_replay_identical"]
        assert s["rtt_p999_us_even"] == [50_331] * 8
        assert s["b0_fail_share_even"] == 0.0
        assert s["overspent"] == 0
    assert [round(max(s["rtt_max_us_even"]) / 1000, 1) for s in S] == [55.4, 58.9, 56.6]
    assert [s["stall_b2_timeouts"] for s in S] == [141, 140, 136]
    assert [s["stall_b2_skipped"] for s in S] == [79_883, 79_894, 79_906]
    assert [s["kill_b2_errors"] for s in S] == [69, 78, 77]
    assert [s["kill_b2_skipped"] for s in S] == [79_956, 79_960, 79_965]
    assert [list(s["recovery_auctions"].values()) for s in S] == [
        [92, 2_099],
        [90, 2_095],
        [87, 1_775],
    ]
    assert [round(100 * s["b1_timeout_share_even"], 3) for s in S] == [4.977, 4.979, 4.982]
    assert [round(100 * s["b1_skipped_share_even"], 3) for s in S] == [0.231, 0.242, 0.227]
    assert [round(100 * s["b1_skipped_share_burst"], 2) for s in S] == [18.52, 9.46, 5.94]
    assert [round(min(s["keep_up"]), 4) for s in S] == [0.9993, 0.9994, 0.9992]


def test_b0_requests_and_pacing():
    for x in D["raw"]:
        even = [r for r in sc.phases(x["raw"]) if r.get("schedule") == "even"]
        assert sum(r["delta"][str(sc.B0)]["req"] for r in even) == 2_400_000
        # "the healthy bidder never failed" (README): no failure on any day, burst day too.
        b0 = [r["delta"][str(sc.B0)] for r in sc.phases(x["raw"])]
        assert len(b0) == 9 and sum(d["timeouts"] + d["errors"] for d in b0) == 0
    for s, worst in zip(S, [0.098, 0.280, 0.113], strict=True):
        pace = [p for p in s["pacing"] if p["advertiser"] != sc.B3]
        assert len(pace) == 49
        assert all(100 * abs(p["spend"] - p["budget"]) <= p["budget"] for p in pace)
        dev = max(abs(p["spend"] - p["budget"]) / p["budget"] for p in pace)
        assert round(100 * dev, 3) == worst


def test_the_burst_day_and_busy_cores_of_the_epyc_7763():
    x = D["raw"][2]["raw"]
    busy = [r["busy_cores"] for r in x["rounds"] if str(r.get("phase", "")).startswith("d")]
    assert (round(min(busy), 2), round(max(busy), 2)) == (1.40, 1.99)
    others = [
        max(r["busy_cores"] for r in y["raw"]["rounds"] if str(r["phase"]).startswith("d"))
        for y in D["raw"][:2]
    ]
    assert max(busy) > max(others)
