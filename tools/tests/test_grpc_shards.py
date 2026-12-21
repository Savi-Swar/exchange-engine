"""The 3-shard gRPC run's harness and scorer (bench/predictions/2026-12-20-grpc-shards.md):
scripts/ten_shards_cell.py --client grpc on loopback (two cells, one common start), and
scripts/grpc_shards_score.py verdicts on made-up cell results: one edge per bound, that
a missing cell, round or figure makes its claim false, and that `check` catches an
edited result."""

from __future__ import annotations

import copy
import importlib.util
import json
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BUILD = REPO / "build"
SERVER = BUILD / "src" / "server" / "exchange_server"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sys.path.insert(0, str(REPO / "scripts"))
cell = load("ten_shards_cell")
sc = load("grpc_shards_score")

ROUNDS = "3@50000,3@50000,3@50000,3@50000,3@50000,3@75000,3@100000"
T0_MS = 1_800_000_000_000
PERIOD_S = 35.0
XEON = "Intel(R) Xeon(R) 6975P-C"
EPYC = "AMD EPYC 9V74 80-Core Processor"


def made_row(k: int, rd: dict, rate_ratio: float = 0.992, rtt: int = 200_000,
             resp: int = 300_000) -> dict:  # fmt: skip
    """A cell's round that answered everything over gRPC streams."""
    count = int(rd["rate"] * rd["seconds"])
    start_ms = T0_MS + int(k * PERIOD_S * 1000)
    seconds = count / (rd["rate"] * rate_ratio)
    return {
        "round": k, **rd, "count": count, "idle": False, "start_unix_ms": start_ms,
        "loadgen_rc": 0,
        "loadgen": {
            "messages": count, "errors": 0, "status_frames": 0, "streams_failed": 0,
            "mode": "stream", "stream_client": "callback", "stream_channels": "per-target",
            "wait": "sleep", "warmup": 30_000, "seconds": seconds,
            "start_unix_ns": start_ms * 1_000_000,
            "end_unix_ns": start_ms * 1_000_000 + int(seconds * 1e9),
            "rtt": {"p99_ns": rtt}, "response_time": {"p99_ns": resp},
        },
        "replay": {"identical": True},
    }  # fmt: skip


def made_cells(models: tuple[str, ...] = (XEON, XEON, EPYC)) -> dict[int, dict]:
    spec = cell.parse_rounds(ROUNDS, 20.0)
    out = {}
    for c, m in enumerate(models):
        rtt = 200_000 if m == XEON else 480_000
        rows = [made_row(k, rd, rtt=rtt, resp=rtt + 100_000) for k, rd in enumerate(spec)]
        out[c] = {"cell": c, "cpu_model": m, "rounds_spec": spec, "client": "grpc",
                  "warmup": 30_000, "rounds": rows}  # fmt: skip
    return out


def verdicts(cells: dict[int, dict], n: int = 3) -> dict[str, bool]:
    doc = sc.score(cells, n, "1", "abc")
    return {k: v["held"] for k, v in doc["claims"].items()}


def lg(cells: dict, c: int, k: int) -> dict:
    return cells[c]["rounds"][k]["loadgen"]


def test_every_claim_holds_on_good_cells():
    assert all(verdicts(made_cells()).values())


def test_claim_1_edge_99pct_of_50k():
    cells = made_cells()
    r = cells[1]["rounds"][3]
    lg(cells, 1, 3)["seconds"] = r["count"] / 49_500  # exactly 99%: held
    assert verdicts(cells)["claim1_all_answered_at_50k"]
    lg(cells, 1, 3)["seconds"] = r["count"] / 49_499
    v = verdicts(cells)
    assert not any(v.values()), v  # every claim needs claim 1


@pytest.mark.parametrize(
    "key,bad",
    [("errors", 1), ("status_frames", 1), ("streams_failed", 1), ("messages", 999_999),
     ("stream_client", "sync"), ("stream_channels", "per-symbol"), ("wait", "spin"),
     ("warmup", 0), ("mode", "binary")],
)  # fmt: skip
def test_claim_1_needs_every_answer_and_the_predicted_client(key, bad):
    cells = made_cells()
    lg(cells, 2, 4)[key] = bad
    assert not verdicts(cells)["claim1_all_answered_at_50k"]


def test_claim_1_needs_an_identical_replay_and_rc_0():
    cells = made_cells()
    cells[0]["rounds"][2]["replay"]["identical"] = False
    assert not verdicts(cells)["claim1_all_answered_at_50k"]
    cells = made_cells()
    cells[0]["rounds"][2]["loadgen_rc"] = 1
    assert not verdicts(cells)["claim1_all_answered_at_50k"]


def test_claims_2_and_3_edge_1ms():
    cells = made_cells()
    lg(cells, 2, 0)["rtt"]["p99_ns"] = 999_999
    lg(cells, 2, 0)["response_time"]["p99_ns"] = 999_999
    v = verdicts(cells)
    assert v["claim2_rtt_p99_under_1ms"] and v["claim3_response_p99_under_1ms"]
    lg(cells, 2, 0)["rtt"]["p99_ns"] = 1_000_000
    v = verdicts(cells)
    assert not v["claim2_rtt_p99_under_1ms"] and v["claim3_response_p99_under_1ms"]
    lg(cells, 2, 0)["rtt"]["p99_ns"] = 999_999
    lg(cells, 2, 0)["response_time"]["p99_ns"] = 1_000_000
    v = verdicts(cells)
    assert v["claim2_rtt_p99_under_1ms"] and not v["claim3_response_p99_under_1ms"]


def test_a_missing_figure_fails_its_claim():
    cells = made_cells()
    del lg(cells, 0, 1)["rtt"]["p99_ns"]
    assert not verdicts(cells)["claim2_rtt_p99_under_1ms"]
    cells = made_cells()
    del lg(cells, 0, 1)["response_time"]
    assert not verdicts(cells)["claim3_response_p99_under_1ms"]


def test_the_headroom_rounds_are_not_scored():
    cells = made_cells()
    for c in range(3):
        for k in (5, 6):
            lg(cells, c, k)["rtt"]["p99_ns"] = 50_000_000
            lg(cells, c, k)["errors"] = 7
    assert all(verdicts(cells).values())


def test_a_missing_cell_or_round_fails_every_claim():
    cells = made_cells()
    del cells[2]
    assert not any(verdicts(cells).values())
    cells = made_cells()
    cells[1]["rounds"] = cells[1]["rounds"][:4]  # killed in round 4
    assert not any(verdicts(cells).values())


def test_claim_4_counts_one_window_to_the_latest_last_answer():
    cells = made_cells()
    # cell 2 ends round 0 late: the window grows to its last answer
    count = cells[2]["rounds"][0]["count"]
    end = lg(cells, 2, 0)["start_unix_ns"] + int(count / 49_000 * 1e9)
    lg(cells, 2, 0)["end_unix_ns"] = end
    doc = sc.score(cells, 3, "1", "abc")
    r0 = doc["rounds"][0]
    assert r0["window_s"] == pytest.approx(count / 49_000, rel=1e-6)
    assert not doc["claims"]["claim4_aggregate_150k_in_one_window"]["held"]  # 147k < 148.5k
    assert doc["claims"]["claim1_all_answered_at_50k"]["held"]  # its own seconds unchanged


def test_claim_5_per_model_bounds():
    cells = made_cells()
    lg(cells, 0, 2)["rtt"]["p99_ns"] = 350_000  # Xeon bound, inclusive
    lg(cells, 2, 2)["rtt"]["p99_ns"] = 800_000  # EPYC 9V74 bound
    doc = sc.score(cells, 3, "1", "abc")
    c5 = doc["claims"]["claim5_rtt_p99_per_model"]
    assert c5["held"] and c5["models"][XEON]["max_ns"] == 350_000
    assert c5["models"][EPYC]["max_ns"] == 800_000
    lg(cells, 0, 2)["rtt"]["p99_ns"] = 350_001
    assert not verdicts(cells)["claim5_rtt_p99_per_model"]
    lg(cells, 0, 2)["rtt"]["p99_ns"] = 350_000
    lg(cells, 2, 2)["rtt"]["p99_ns"] = 800_001
    assert not verdicts(cells)["claim5_rtt_p99_per_model"]


def test_claim_5_skips_unlisted_models_and_needs_one_listed():
    other = "AMD EPYC 7763 64-Core Processor"
    cells = made_cells((XEON, other, other))
    for k in range(7):
        lg(cells, 1, k)["rtt"]["p99_ns"] = 900_000  # over the Xeon bound, not scored here
    assert verdicts(cells)["claim5_rtt_p99_per_model"]
    assert not verdicts(made_cells((other, other, other)))["claim5_rtt_p99_per_model"]


def test_another_round_table_or_client_scores_nothing():
    cells = made_cells()
    cells[0]["client"] = "binary"
    assert not any(verdicts(cells).values())
    cells = made_cells()
    cells[1]["rounds_spec"] = cells[1]["rounds_spec"][:6]
    assert not any(verdicts(cells).values())
    assert not any(verdicts(made_cells(), n=2).values())


def test_check_catches_an_edited_result(tmp_path):
    files = []
    for c, d in made_cells().items():
        f = tmp_path / f"c{c}.json"
        f.write_text(json.dumps(d))
        files.append(str(f))
    out = tmp_path / "s.json"
    assert sc.main(["build", str(out), "--cells", "3", "--run", "9", "--commit", "x", *files]) == 0
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    bad = copy.deepcopy(doc)
    bad["raw"]["1"]["rounds"][0]["loadgen"]["rtt"]["p99_ns"] = 1_200_000
    (tmp_path / "bad.json").write_text(json.dumps(bad))
    assert sc.main(["check", str(tmp_path / "bad.json")]) == 1


def test_the_workflow_defaults_are_the_predicted_rounds():
    """A push to claude/grpc-shards-run runs the workflow's defaults: they must be the
    prediction's table, client and warmup, or the scored run would score nothing."""
    wf = (REPO / ".github" / "workflows" / "grpc-shards.yml").read_text()
    used = set(re.findall(r"inputs\.rounds \|\| '([^']+)'", wf))
    assert len(used) == 1, used
    secs = set(re.findall(r"inputs\.seconds \|\| '([^']+)'", wf))
    assert secs == {"20"}, secs
    assert cell.parse_rounds(used.pop(), 20.0) == sc.EXPECTED_ROUNDS
    assert set(re.findall(r"inputs\.cells \|\| '([^']+)'", wf)) == {"3"}
    assert set(re.findall(r"inputs\.warmup \|\| '([^']+)'", wf)) == {str(sc.WARMUP)}
    assert "--client grpc" in wf and "scripts/grpc_shards_score.py build" in wf


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_two_grpc_cells_on_loopback_start_together_and_score(tmp_path, cells):
    """Two cells with --client grpc, one common start, both in round 0 and 1: every log
    replays identically, each loadgen is the predicted gRPC client and starts at its
    round's instant, and the scorer aggregates the window."""
    from exchange_tools import wire as w

    flow = tmp_path / "flow.bin"
    recs = [w.MSG.pack(w.NEW, w.BUY if n % 2 else w.SELL, w.GTC, 0, n % 8, n + 1, 0, 7, 0,
                       100 + n % 5, 1 + n % 3) for n in range(4000)]  # fmt: skip
    flow.write_bytes(b"".join(recs))
    t0 = int(time.time() * 1000) + 3000
    procs = [
        cells(
            [
                sys.executable,
                "-B",
                str(REPO / "scripts" / "ten_shards_cell.py"),
                "--build",
                str(BUILD),
                "--input",
                str(flow),
                "--out",
                str(tmp_path / f"c{c}.json"),
                "--cell",
                str(c),
                "--rounds",
                "2@8000x0.25,2@8000x0.25",
                "--seconds",
                "0.25",
                "--start-unix-ms",
                str(t0),
                "--period-s",
                "6",
                "--client",
                "grpc",
                "--warmup",
                "100",
                "--work",
                str(tmp_path / f"w{c}"),
            ],
            tmp_path / f"w{c}",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )  # fmt: skip
        for c in (0, 1)
    ]
    for p in procs:
        _, err = p.communicate(timeout=120)
        assert p.returncode == 0, err.decode()[-2000:]
    docs = [json.loads((tmp_path / f"c{c}.json").read_text()) for c in (0, 1)]
    for doc in docs:
        assert not doc["partial"] and doc["client"] == "grpc" and doc["warmup"] == 100
        for r in doc["rounds"]:
            g = r["loadgen"]
            assert r["loadgen_rc"] == 0 and r["replay"]["identical"], r
            assert g["messages"] == 2000 and g["errors"] == 0 and g["streams_failed"] == 0
            assert (g["mode"], g["stream_client"], g["stream_channels"], g["wait"]) == (
                "stream", "callback", "per-target", "sleep")  # fmt: skip
            assert g["warmup"] == 100 and "--binary-port" not in r["cmd"]
            assert abs(g["start_unix_ns"] - r["start_unix_ms"] * 1_000_000) < 1_000_000
            assert sc.row_ok({**r, "loadgen": {**g, "warmup": sc.WARMUP}})
    assert docs[0]["rounds"][1]["start_unix_ms"] == t0 + 6000
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--cells", "2", "--run", "0", "--commit", "x",
                    str(tmp_path / "c0.json"), str(tmp_path / "c1.json")]) == 0  # fmt: skip
    doc = json.loads(out.read_text())
    r1 = doc["rounds"][1]
    assert r1["complete"] and r1["answered"] == 4000
    assert 4000 / r1["window_s"] == pytest.approx(r1["aggregate_rate"], rel=1e-3)
    # each symbol is paced at 8,000 / 8 = 1,000/s and holds 250 of the 2,000 messages:
    # its last order is due 0.249 s after the start, the window's floor
    assert r1["window_s"] >= 0.249
    assert not any(cl["held"] for cl in doc["claims"].values())  # not the predicted run
    assert sc.main(["check", str(out)]) == 0


RESULT = REPO / "bench/results/grpc-shards-gha-50693803425.json"
SMOKE = REPO / "bench/results/grpc-shards-smoke-offload-50599062712.json"


def test_the_committed_run_rescores_to_its_outcome():
    """The scored run (grpc-shards 50693803425): check rebuilds it from the raw cells, and
    the figures the outcome and README quote are the ones it holds."""
    d = json.loads(RESULT.read_text())
    assert sc.main(["check", str(RESULT)]) == 0
    held = [k for k, c in d["claims"].items() if c["held"]]
    assert held == [
        "claim1_all_answered_at_50k",
        "claim2_rtt_p99_under_1ms",
        "claim3_response_p99_under_1ms",
        "claim4_aggregate_150k_in_one_window",
    ]
    assert d["rounds_as_predicted"] and d["cells_reported"] == [0, 1, 2]
    assert d["cpu_models"] == ["AMD EPYC 9V45 96-Core Processor"]
    assert d["claims"]["claim5_rtt_p99_per_model"]["models"] == {}  # no probed model came up
    c = d["claims"]
    assert c["claim2_rtt_p99_under_1ms"]["rtt_p99_ns_range"] == [221_184, 524_288]
    assert c["claim3_response_p99_under_1ms"]["response_p99_ns_range"] == [327_680, 720_896]
    assert min(c["claim4_aggregate_150k_in_one_window"]["aggregate_rates"]) >= 149_218
    # every headroom cell-round answered everything and replayed; the queue is in the latency
    for r in d["rounds"][5:]:
        assert r["all_ok"] and r["complete"]
    p99 = sorted(d["raw"][str(i)]["rounds"][6]["loadgen"]["rtt"]["p99_ns"] for i in range(3))
    assert p99[0] > 39_000_000 and p99[-1] < 437_000_000


def test_the_committed_smoke_is_the_epyc_7763_miss():
    d = json.loads(SMOKE.read_text())
    r = d["rounds"][0]
    assert d["cpu_model"] == "AMD EPYC 7763 64-Core Processor" and r["rate"] == 50_000
    assert round(r["answered_rate"]) == 49_393 < 49_500
    assert r["loadgen"]["rtt"]["p99_ns"] == 209_715_200
