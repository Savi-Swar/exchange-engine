"""scripts/book_h2h_facts.py: the run facts beside the scorer's figures (aggregates only)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

from test_book_h2h_score import COMMIT, OPS, make_dispatch, sc

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "book_h2h_facts", REPO / "scripts" / "book_h2h_facts.py"
)
fa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fa)


def test_facts_of_a_clean_dispatch(tmp_path):
    d = make_dispatch(tmp_path)
    f = fa.facts(d)
    assert f["commit"] == COMMIT and f["rc"] == 0 and f["seconds"] == 600
    assert f["result_line"].startswith("RESULT book_h2h_job stage=scored ok=1")
    assert f["machine"]["cpu_model"] == "Test CPU"
    assert f["build"]["liquibook_commit"] == sc.LB_COMMIT
    n = len(sc.ORDER) * sc.PASSES * len(sc.STREAMS)
    assert f["window_ns_passes"] == n and f["window_ns_zero_or_missing"] == 0
    for s in sc.STREAMS:
        st = f["streams"][s]
        assert st["processes"] == len(sc.ORDER)
        assert st["wall_passes"] == len(sc.ORDER) * sc.PASSES
        assert st["latency_passes"] == len(sc.ORDER) * sc.LAT_PASSES
        assert st["ops_per_pass"] == [OPS[s]]
        assert st["nivcsw_hit_passes"] == {"ours": 0, "liquibook": 0}
    # each stream's smallest window is its ours passes (10M/s against Liquibook's 2M/s)
    for s in sc.STREAMS:
        assert f["streams"][s]["window_ns_min"] == int(OPS[s] * 1e9 / 10e6), s
    # the smallest window: phases' ours passes (450,000 ops at 10M/s)
    assert f["window_ns_min"] == int(450_000 * 1e9 / 10e6)


def test_facts_count_hits_zero_windows_and_mixed_machines(tmp_path):
    def mutate(f):
        for w in f["time-bx-1-liquibook"]["wall"][:2]:
            w["window_ns"] = 1_000_000_000
            w["rusage"]["nivcsw"] = 1000  # 1,000/s: hit
        f["time-flow-0-ours"]["wall"][0]["window_ns"] = 0
        f["time-ptlike-3-ours"]["host"]["cpu_model"] = "Other CPU"

    f = fa.facts(make_dispatch(tmp_path, mutate=mutate))
    assert f["streams"]["bx"]["nivcsw_hit_passes"] == {"ours": 0, "liquibook": 2}
    assert f["window_ns_zero_or_missing"] == 1
    assert f["machine"] is None  # two CPU models: no single machine recorded


def test_main_writes_the_record(tmp_path):
    d = make_dispatch(tmp_path)
    out = tmp_path / "facts.json"
    assert fa.main(["x", str(d), str(out)]) == 0
    assert json.loads(out.read_text())["offload_run"] is None  # fixture dir is not an offload dir
