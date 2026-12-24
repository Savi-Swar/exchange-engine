"""scripts/itch_bench.py: the contention flag and the committed (public) form of the
machine samples. No market data; the samples are made up."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    sys.path.insert(0, str(REPO / "scripts"))
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


bench = load("itch_bench")

MET = {"quiet_gate_met": True, "load_gate_met": True}


def sample(busy=(), big=()) -> dict:
    return {
        "load_1m": 0.8,
        "over_half_core": [{"pid": 1, "pcpu": p, "comm": "python"} for p in busy],
        "resident_1gb": [{"pid": 2, "rss_mb": 1500, "pcpu": 1.0, "comm": "x"} for _ in big],
        "top10": [
            "101.0 900000 /Users/someone/.venv/bin/python",
            "20.0 1000 /System/Library/mds_stores",
            "3.0 10 top",
            "1.0 10 zsh",
        ],
    }


def test_quiet_run_is_not_contended():
    assert not bench.contended(MET, sample(), sample())


def test_a_foreign_busy_process_before_or_after_marks_contention():
    # The PR 172 busy run: a foreign python at a full core with the gate met.
    assert bench.contended(MET, sample(busy=[101.0]), sample())
    assert bench.contended(MET, sample(), sample(busy=[55.0]))


def test_a_foreign_large_process_marks_contention():
    assert bench.contended(MET, sample(big=[1]), sample())


def test_a_missed_gate_marks_contention():
    assert bench.contended({"quiet_gate_met": True, "load_gate_met": False}, sample())
    assert bench.contended({"quiet_gate_met": False}, sample())


def test_public_form_keeps_counts_and_three_names_only():
    pub = bench.public_state(sample(busy=[101.0], big=[1]))
    assert pub["over_half_core_count"] == 1 and pub["resident_1gb_count"] == 1
    assert pub["top3"] == [
        {"comm": "python", "pcpu": 101.0},
        {"comm": "mds_stores", "pcpu": 20.0},
        {"comm": "top", "pcpu": 3.0},
    ]
    text = json.dumps(pub)
    assert "/" not in text and "pid" not in text


def test_public_doc_has_no_home_directory():
    home = str(Path.home())
    proc = {"machine_before": sample(), "machine_after": sample(), "result": {}}
    doc = {
        "input": {"name": "day.gz"},
        "args": {"input": f"{home}/x/day.gz", "out": f"{home}/x/raw.json", "rounds": 6},
        "argv": ["itch_bench.py", "--input", f"{home}/x/day.gz"],
        "processes": [proc],
        "python": {},
    }
    pub = bench.public_doc(doc)
    assert home not in json.dumps(pub)
    assert pub["args"]["input"] == "data/day.gz" and pub["argv"][-1] == "data/day.gz"
    assert pub["args"]["out"] == "~/x/raw.json" and pub["args"]["rounds"] == 6
