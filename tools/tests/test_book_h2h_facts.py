"""scripts/book_h2h_facts.py: the run facts beside the scorer's figures (aggregates only)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

from test_book_h2h_score import COMMIT, OPS, make_dispatch, sc, time_json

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
        assert st["class_counts"] == {"add": 1}  # every process's counts, as the fixture writes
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


def sub(tmp: Path, name: str) -> Path:
    d = tmp / name
    d.mkdir()
    return d


COUNTS = {"add": 40, "match": 3, "cancel": 50, "replace": 6, "reject": 1}


def test_class_counts_are_recorded_only_when_every_process_agrees(tmp_path):
    def same(f):
        for k, t in f.items():
            if k.startswith("time-"):
                t["classes"] = dict(COUNTS)

    f = fa.facts(make_dispatch(sub(tmp_path, "a"), mutate=same))
    assert all(f["streams"][s]["class_counts"] == COUNTS for s in sc.STREAMS)

    def differ(f):
        same(f)
        f["time-bx-7-ours"]["classes"]["reject"] = 2

    f = fa.facts(make_dispatch(sub(tmp_path, "b"), mutate=differ))
    assert f["streams"]["bx"]["class_counts"] is None
    assert f["streams"]["flow"]["class_counts"] == COUNTS

    def missing(f):
        same(f)
        del f["time-flow-2-liquibook"]["classes"]

    f = fa.facts(make_dispatch(sub(tmp_path, "c"), mutate=missing))
    assert f["streams"]["flow"]["class_counts"] is None


def test_main_writes_the_record(tmp_path):
    d = make_dispatch(tmp_path)
    out = tmp_path / "facts.json"
    assert fa.main(["x", str(d), str(out)]) == 0
    assert json.loads(out.read_text())["offload_run"] is None  # fixture dir is not an offload dir


def nq_dispatch(tmp: Path) -> Path:
    """A Nasdaq-stage directory: the eight processes of the one stream nq."""
    d = tmp / "n"
    d.mkdir()
    for i, arm in enumerate(sc.ORDER):
        f = time_json("ptlike", arm, 10e6 if arm == "ours" else 2e6)
        f["classes"] = dict(COUNTS)
        (d / f"time-nq-{i}-{arm}.json").write_text(json.dumps(f))
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        "RESULT book_h2h_job stage=nq ok=1 bad=0\n--- rc=0 seconds=700\n"
    )
    return d


def test_facts_of_a_nasdaq_dispatch_read_the_one_stream(tmp_path):
    f = fa.facts(nq_dispatch(tmp_path), ("nq",))
    assert list(f["streams"]) == ["nq"]
    assert f["streams"]["nq"]["processes"] == len(sc.ORDER)
    assert f["window_ns_passes"] == len(sc.ORDER) * sc.PASSES
    assert f["window_ns_zero_or_missing"] == 0 and f["machine"]["cpu_model"] == "Test CPU"
    assert f["result_line"].startswith("RESULT book_h2h_job stage=nq ok=1")
    assert f["streams"]["nq"]["class_counts"] == COUNTS


def test_rematch_mode_writes_one_record_per_dispatch(tmp_path):
    bx = make_dispatch(tmp_path)
    nq = nq_dispatch(tmp_path)
    out = tmp_path / "run.json"
    assert fa.main(["x", "rematch", str(out), "--bx", str(bx), "--nq", str(nq)]) == 0
    doc = json.loads(out.read_text())
    assert [list(f["streams"]) for f in doc["bx"]] == [list(sc.STREAMS)]
    assert [list(f["streams"]) for f in doc["nq"]] == [["nq"]]
    assert fa.main(["x", "rematch", str(out), "--nq", str(nq), "--bx", str(bx)]) == 2
