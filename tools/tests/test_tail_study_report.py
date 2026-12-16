"""scripts/tail_study_report.py: the committed 9V45 study summary is what its rounds give."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("tsr", REPO / "scripts" / "tail_study_report.py")
tsr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tsr)


def test_the_committed_summary_matches_the_rounds():
    assert tsr.main(["x", "check"]) == 0


def test_an_edited_summary_fails_the_check(tmp_path, monkeypatch):
    s = json.loads(tsr.OUT.read_text())
    s["v45_images"]["share_of_stalls_near_image_or_rewrite"] = 0.9
    p = tmp_path / tsr.OUT.name
    p.write_text(json.dumps(s))
    monkeypatch.setattr(tsr, "OUT", p)
    assert tsr.main(["x", "check"]) == 1


def test_the_images_off_stall_is_the_16384th_order_of_a_symbol_and_only_there():
    s = json.loads(tsr.OUT.read_text())["seq_16383_stall"]
    assert s["images_off_rows_with_it"] > s["images_off_rows"] // 2
    assert s["images_on_rows_with_it"] == 0


def test_images_off_has_the_4ms_step_passes_and_images_on_rarely():
    s = json.loads(tsr.OUT.read_text())["step_passes_per_replica_run"]
    assert s["round3_images_off_ext4"]["ge_4ms_range"][0] >= 2
    assert s["round3_images_on_ext4"]["ge_4ms_range"][1] <= 1
