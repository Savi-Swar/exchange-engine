"""The committed 100M-New-order week: the frozen scorer's `check` passes on the score, the
score is run 51413915693's first attempt at the scored commit, and the figures the Outcome
section of bench/predictions/2026-12-23-compete-100m-orders.md quotes hold. The literals
here are the quoted figures; this test does not read the prediction."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "compete_week_score", REPO / "scripts" / "compete_week_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["compete_week_score"] = sc
spec.loader.exec_module(sc)

COMMIT = "5fc7751fed99e271a8b9f4b33c7dfd8cbe0f3082"
RUN = "51413915693"
SCORE = REPO / f"bench/results/week100m-score-gha-{RUN}.json"
D = json.loads(SCORE.read_text())
P = D["summary"]["parts"]
KEYS = [f"{d}-{k}" for d in range(7) for k in range(2)]


def test_check_passes_and_every_claim_holds():
    assert sc.main(["check", str(SCORE)]) == 0
    assert D["summary"]["gate"] == []
    assert D["claims"] == dict.fromkeys(sc.CLAIMS, True)


def test_the_scored_run_and_commit():
    assert (D["commit"], D["run"]) == (COMMIT, RUN)
    m = D["raw"]["run_meta"]
    assert (m["id"], m["run_attempt"], m["head_sha"]) == (int(RUN), 1, COMMIT)
    assert m["path"] == ".github/workflows/compete-week.yml"
    assert m["head_branch"] == "profile/try-compete-100m-week"
    assert (m["event"], m["conclusion"]) == ("workflow_dispatch", "success")
    assert D["raw"]["week"]["commits"] == [COMMIT[:7]]


def test_the_week_figures():
    w = D["summary"]["week"]
    assert w["new_orders"] == w["new_orders_sum_of_parts"] == 100_003_237
    assert (w["messages"], w["trades"]) == (157_814_829, 36_358_159)
    assert w["probe_orders"] == 2_060
    probes = [P[f"{d}-0"]["new_orders"] - P[f"{d}-0"]["new_orders_day_line"] for d in range(7)]
    assert probes == [288, 320, 288, 292, 296, 288, 288]
    days = [P[f"{d}-0"]["new_orders"] + P[f"{d}-1"]["new_orders"] for d in range(7)]
    over = [x - sc.DAY_ORDERS for x in days]
    assert (min(over), max(over)) == (120, 765)
    chk = D["raw"]["week"]["check"]
    assert chk["reconciled_account_days"] == 2_520
    assert (chk["drop_copy_fills"], chk["fix_gateway_rpc_errors"]) == (1_771_487, 0)


def test_the_ranges_the_claims_table_quotes():
    nps = [P[k]["new_per_s"] for k in KEYS]
    cpu = [P[k]["cpu_median"] for k in KEYS]
    job = [P[k]["job_total_s"] for k in KEYS]
    resume = [P[f"{d}-1"]["resume_s"] for d in range(7)]
    adopted = [P[f"{d}-1"]["adopted_orders"] for d in range(7)]
    assert (min(nps), max(nps)) == (568.343, 598.932)
    assert (min(cpu), max(cpu)) == (1.51, 2.79)
    assert (min(job), max(job)) == (12_049, 12_755)
    assert (min(resume), max(resume)) == (1.5, 2.8)
    assert (min(adopted), max(adopted)) == (6_080, 6_126)
    assert [P[f"{d}-0"]["reconciled"] for d in range(7)] == [184] * 7
    assert [P[f"{d}-1"]["reconciled"] for d in range(7)] == [176] * 7


def test_each_parts_cpu():
    cpus = [D["raw"]["parts"][k]["machine_before"]["cpu_model"] for k in KEYS]
    assert cpus == [
        "AMD EPYC 7763 64-Core Processor",
        "AMD EPYC 9V74 80-Core Processor",
        "Intel(R) Xeon(R) 6975P-C",
        "Intel(R) Xeon(R) 6975P-C",
        "INTEL(R) XEON(R) PLATINUM 8573C",
        "AMD EPYC 9V74 80-Core Processor",
        "AMD EPYC 7763 64-Core Processor",
        "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
        "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
        "AMD EPYC 7763 64-Core Processor",
        "AMD EPYC 7763 64-Core Processor",
        "Intel(R) Xeon(R) 6975P-C",
        "AMD EPYC 9V45 96-Core Processor",
        "INTEL(R) XEON(R) PLATINUM 8573C",
    ]
    assert P["6-0"]["cpu_median"] == 1.51  # the closest to claim 10's floor of 1.3
