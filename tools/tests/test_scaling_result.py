"""The committed shard-scaling run: `scaling_score.py check` recomputes it from the raw cells,
and the figures the outcome in bench/predictions/2026-12-21-scaling.md and the README quote
hold. The literals here are those quoted figures; this test does not read the docs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
FILE = REPO / "bench/results/scaling-score-50857947570.json"
spec = importlib.util.spec_from_file_location(
    "scaling_score", REPO / "scripts" / "scaling_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["scaling_score"] = sc
spec.loader.exec_module(sc)

D = json.loads(FILE.read_text())


def test_check_recomputes_the_committed_file():
    assert sc.main(["check", str(FILE)]) == 0


def test_run_commit_and_rounds_as_predicted():
    assert (D["run"], D["commit"]) == ("50857947570", "6402a6c41cf5e929e339815b7fdd5229599a129b")
    assert D["rounds_as_predicted"] and D["cells_reported"] == list(range(10))
    assert all(c["rounds_spec"] == D["raw"]["0"]["rounds_spec"] for c in D["raw"].values())


def test_every_claim_held_and_the_quoted_figures():
    assert D["row_met"] and all(c["held"] for c in D["claims"].values())
    ratios = [x["ratio"] for x in D["cell_ratios"]]
    assert (min(ratios), max(ratios), len(ratios)) == (0.9915, 1.0711, 8)
    rates = [c["answered_rate"] for r in D["rounds"] for c in r["cells_detail"]]
    assert (min(rates), max(rates)) == (1192017.2, 1860989.0)
    n10 = D["per_n"][-1]
    assert n10["n"] == 10 and n10["sum_of_cell_rates"] == [15127260.5, 15112999.1]
    assert n10["aggregate_rate"] == [12023550.6, 12887287.4]


def test_claim_4_is_vacuous_every_skew_is_zero():
    """The outcome's disclosure: start_unix_ns is the scheduled instant, so skew is 0."""
    assert D["start_skew_ns_max"] == 0
    assert all(r["start_skew_ns_max"] == 0 for r in D["rounds"])


def test_cpu_models_per_cell():
    models = [D["raw"][str(c)]["cpu_model"] for c in range(10)]
    assert {m: models.count(m) for m in models} == {
        "AMD EPYC 7763 64-Core Processor": 4,
        "AMD EPYC 9V74 80-Core Processor": 4,
        "Intel(R) Xeon(R) 6973P-C": 1,
        "AMD EPYC 9V45 96-Core Processor": 1,
    }
    assert {D["raw"][str(c)]["host"] for c in range(10)} == {"runnervmee2he"}


def test_site_plots_the_scored_run_and_the_exploratory_rounds():
    from exchange_tools import site

    html = site.section_runners(REPO / "bench/results")
    assert "50857947570" in html and ": held." in html and "0.9915" in html
    assert "exploratory, unscored: run 50549981570" in html
    assert "held by construction and tested nothing" in html
    assert "records its scheduled start, not when it began" in html
    assert html.count("<circle") == 12 + 12 + 4  # 2 sums, 2 aggregates per N; 4 earlier rounds


def test_site_says_did_not_hold_when_the_row_missed(tmp_path):
    from exchange_tools import site

    d = json.loads(FILE.read_text())
    d["row_met"] = False
    (tmp_path / FILE.name).write_text(json.dumps(d))
    html = site.section_runners(tmp_path)
    assert ": did not hold." in html and ": held." not in html
