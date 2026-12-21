"""The committed UDP fan-out target run: `udp_target_score.py check` recomputes it from the
runners' raw files, and the claims and figures the outcome in
bench/predictions/2026-12-21-udp-target.md and the README quote hold. The literals here are
those quoted figures; this test does not read the docs."""

from __future__ import annotations

import importlib.util
import json
import math
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/udp-target-score-20261221.json"
spec = importlib.util.spec_from_file_location(
    "udp_target_score", REPO / "scripts" / "udp_target_score.py"
)
us = importlib.util.module_from_spec(spec)
sys.modules["udp_target_score"] = us
spec.loader.exec_module(us)

D = json.loads(FILE.read_text())
COMMIT = "0745e66c6590b3da05b129c1cfbf1b38f3fc2249"
RUNS = [
    "50843135066",
    "50843160393",
    "50843188055",
    "50843214039",
    "50843241606",
    "50843266398",
    "50843293898",
    "50843321214",
]


def test_check_recomputes_the_committed_file():
    assert us.main(["check", str(FILE)]) == 0
    assert us.score(D["raw"], D["commit"]) == {k: v for k, v in D.items() if k != "raw"}


def test_eight_runners_on_the_merged_commit_every_claim_held():
    assert D["commit"] == COMMIT and sorted(D["raw"]) == RUNS
    assert all(f["commit"] == COMMIT and f["configs"] == "target" for f in D["raw"].values())
    assert (D["dispatched"], D["under_target"], D["complete"]) == (8, 8, True)
    assert all(c["held"] for c in D["claims"].values())


def test_quoted_runner_figures():
    p99 = {r["run"]: r["p99_us"] for r in D["runners"]}
    assert (min(p99.values()), max(p99.values())) == (695.274, 1651.03)
    assert max(p99, key=p99.get) == "50843188055"
    assert D["raw"]["50843188055"]["cpu_model"] == "AMD EPYC 9V74 80-Core Processor"
    assert round(statistics.median(p99.values()), 3) == 1205.755
    models = sorted(r["cpu_model"] for r in D["runners"])
    assert {m: models.count(m) for m in models} == {
        "AMD EPYC 7763 64-Core Processor": 1,
        "AMD EPYC 9V45 96-Core Processor": 3,
        "AMD EPYC 9V74 80-Core Processor": 2,
        "Intel(R) Xeon(R) 6975P-C": 2,
    }


def test_every_run_complete_with_3000_updates_per_subscriber():
    runs = [x["fanout"] for f in D["raw"].values() for x in f["runs"]]
    assert len(runs) == 24
    for fo in runs:
        assert (fo["subscribers"], fo["deliveries"], fo["offered_rate"]) == (1000, 3_000_000, 100)
        assert fo["complete"] and fo["udp_gaps"] == 0 and fo["dropped_subscribers"] == 0


def test_p999_tail_and_histogram_below_exact():
    p999 = [x["fanout"]["latency_exact_us"]["p999"] for f in D["raw"].values() for x in f["runs"]]
    assert (min(p999), max(p999)) == (1093.03, 3174.85)
    for f in D["raw"].values():
        for x in f["runs"]:
            hist, exact = x["fanout"]["latency_us"]["p99"], x["fanout"]["latency_exact_us"]["p99"]
            # the histogram's bucket at a value v (ns) is 2**(floor(log2 v) - 4) ns wide
            width_us = 2 ** (math.floor(math.log2(exact * 1000)) - 4) / 1000
            assert hist < exact < hist + width_us


def test_host_names_do_not_tell_azure_runners_apart():
    """The outcome's correction: every EPYC (Azure) runner reports the image's host name;
    runner_name tells the 8 apart."""
    azure = {f["host"] for f in D["raw"].values() if "EPYC" in f["cpu_model"]}
    assert azure == {"runnervmdxvd2"}
    assert len({f["runner_name"] for f in D["raw"].values()}) == 8
