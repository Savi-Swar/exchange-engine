"""The committed pipelined-appends result (bench/results/pipeline-ab-gha-49334040036-
20261214.json) is what scripts/pipeline_score.py gives on its own raw rows.

README.md, DESIGN.md 17.5 and the prediction's outcome quote its `scored` blocks. A
separate file from tests/test_pipeline_score.py, which stays as it was pushed before
any run."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "pipeline-ab-gha-49334040036-20261214.json"
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "pipeline_score", REPO / "scripts" / "pipeline_score.py"
)
ps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ps)


def test_every_scored_block_is_the_scorers_on_the_raw_rows():
    assert ps.main(["check", str(RESULT)]) == 0


def test_six_runners_each_held_all_nine_claims():
    d = json.loads(RESULT.read_text())
    assert len(d["runners"]) == 6
    assert len({x["run"] for x in d["runners"]}) == 6
    for x in d["runners"]:
        assert x["scored"]["claims"] == 9, x["run"]
        assert x["scored"]["held_count"] == 9, x["run"]
        assert all(x["scored"]["held"].values()), x["run"]
