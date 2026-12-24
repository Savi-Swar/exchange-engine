"""scripts/m4_grpc_quiet_score.py (bench/predictions/2026-12-24-m4-grpc-quiet.md): one
edge per bound, claims 3 to 5 need claims 1 and 2, the run set is checked, and
scripts/m4_3shard.py's foreign-CPU record (foreign_cores, category) that claim 2 reads."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


qs = load("m4_grpc_quiet_score")
runner = load("m4_3shard")

CLIENTS = ["cb1conn", "cb1sleep"]
UNDER = 917_504  # a reading under 1 ms


def row(block, client, arm, run, **kw):
    p99 = kw.get("p99", UNDER)
    r = {
        "client": client,
        "block": block,
        "arm": arm,
        "run": run,
        "loadgen": {
            "achieved_rate": kw.get("achieved", 149_400.0),
            "errors": kw.get("errors", 0),
            "streams_failed": kw.get("streams_failed", 0),
            "status_frames": kw.get("status", 0),
            "messages": 3_000_000,
            "max_behind_schedule_ns": 2_000_000,
            "rtt": {"p50_ns": 245_760, "p99_ns": p99, "p999_ns": 2 * p99},
            "response_time": {"p50_ns": 278_528, "p99_ns": 2 * p99, "p999_ns": 3 * p99},
        },
        "shard_cpu_s": [27.0] * 3,
        "shard_cores": [1.35] * 3,
        "loadgen_cores": kw.get("cores", 3.9),
        "logs_replay_identical": kw.get("replay", [True] * 3) if arm == "engine" else None,
        "spotlight": {"cores": kw.get("spotlight", 0.01), "processes": 2},
        "foreign": {
            "cores": kw.get("foreign", 0.3),
            "by_category": {"other": 0.3},
            "max_process_cores": kw.get("foreign_max", 0.1),
            "max_process_category": "other",
            "kernel_cores": 0.2,
            "interval_max_total_cores": 0.6,
            "interval_max_process_cores": 0.3,
            "samples": 21,
            "seconds": 20.0,
        },
        "cool_down": {"waited_s": 2.0, "cpubusy": 0.3, "quiet_gate_met": kw.get("cool", True)},
        "machine_before": {"power": kw.get("power", "Now drawing from 'AC Power'")},
        "machine_after": {"power": "Now drawing from 'AC Power'"},
    }
    if kw.get("no_foreign"):
        r["foreign"] = None
    return r


def result(over=None, sha=qs.INPUT_SHA256):
    """12 runs in the runner's order; over maps (block, client, arm) -> row kwargs."""
    over = over or {}
    rows, count = [], {}
    for block, client, arm in runner.client_order(CLIENTS, 3):
        k = count.get((client, arm), 0)
        count[(client, arm)] = k + 1
        rows.append(row(block, client, arm, k, **over.get((block, client, arm), {})))
    return {"rate": 150000, "rows": rows, "input_detail": {"sha256": sha}}


def claims(over=None, **kw):
    return qs.score(result(over, **kw))["claims"]


def test_the_order_is_abba_over_three_blocks():
    order = runner.client_order(CLIENTS, 3)
    assert [c for _, c, _ in order] == ["cb1conn"] * 2 + ["cb1sleep"] * 4 + ["cb1conn"] * 4 + [
        "cb1sleep"
    ] * 2
    assert len(order) == 12 and {b for b, _, _ in order} == {0, 1, 2}


def test_every_claim_holds_on_the_expected_shape():
    assert all(claims().values())


@pytest.mark.parametrize("arm,key", [("engine", "3"), ("echo", "4")])
def test_the_1ms_reading_edges(arm, key):
    name = next(k for k in claims() if k.startswith(key))
    assert claims({(1, "cb1conn", arm): {"p99": 950_272}})[name] is True
    assert claims({(1, "cb1conn", arm): {"p99": 983_040}})[name] is False  # straddles 1 ms
    assert claims({(1, "cb1conn", arm): {"p99": 1_015_808}})[name] is False


def test_the_secondary_client_is_in_no_claim():
    over = {(b, "cb1sleep", a): {"p99": 5_000_000} for b in range(3) for a in ("engine", "echo")}
    assert all(claims(over).values())


def test_readings_name_the_straddling_bucket():
    s = qs.score(result({(0, "cb1conn", "engine"): {"p99": 983_040},
                         (2, "cb1conn", "engine"): {"p99": 1_048_576}}))  # fmt: skip
    assert s["primary_engine_readings"] == ["undecided", "under", "over"]


def test_the_median_edge():
    hi = {(b, "cb1conn", "engine"): {"p99": 1_179_648} for b in range(3)}
    c = claims(hi)
    assert c["5_cb1conn_engine_median_below_20261217"] is False
    assert c["3_cb1conn_engine_rtt_p99_under_1ms_every_run"] is False
    lo = {(b, "cb1conn", "engine"): {"p99": 1_146_880} for b in range(3)}
    assert claims(lo)["5_cb1conn_engine_median_below_20261217"] is True


@pytest.mark.parametrize(
    "kw,ok",
    [
        ({"foreign_max": 0.499}, True),
        ({"foreign_max": 0.5}, False),
        ({"foreign": 1.0}, True),
        ({"foreign": 1.001}, False),
        ({"spotlight": 0.25}, True),
        ({"spotlight": 0.251}, False),
        ({"cool": False}, False),
        ({"power": "Now drawing from 'Battery Power'"}, False),
        ({"no_foreign": True}, False),
    ],
)
def test_quiet_edges_and_what_needs_quiet(kw, ok):
    c = claims({(2, "cb1sleep", "echo"): kw})  # a secondary run: quiet covers every run
    assert c["2_quiet"] is ok
    for k in ("3_", "4_", "5_"):
        assert next(v for n, v in c.items() if n.startswith(k)) is ok


@pytest.mark.parametrize(
    "kw",
    [
        {"errors": 1},
        {"streams_failed": 1},
        {"status": 1},
        {"achieved": 148_499.0},
        {"replay": [True, False, True]},
    ],  # fmt: skip
)
def test_soundness_and_what_needs_it(kw):
    c = claims({(0, "cb1sleep", "engine"): kw})
    assert c["1_sound"] is False and not any(c[k] for k in c if k[0] in "345")


def test_the_input_must_be_the_old_file():
    assert claims(sha="0" * 64)["1_sound"] is False
    d = result()
    del d["input_detail"]
    s = qs.score(d)
    assert s["claims"]["1_sound"] is False and "input_detail.sha256" in s["missing"]


def test_a_missing_or_doubled_run_stops_the_scorer():
    d = result()
    d["rows"].pop()
    with pytest.raises(SystemExit):
        qs.score(d)
    d = result()
    d["rows"].append(copy.deepcopy(d["rows"][0]))
    with pytest.raises(SystemExit):
        qs.score(d)


def test_build_then_check_round_trips(tmp_path):
    flow = tmp_path / "flow.bin"
    flow.write_bytes(bytes(48) * 4)
    res = tmp_path / "r.json"
    res.write_text(json.dumps(result()))
    assert qs.main(["build", str(res), str(flow)]) == 0
    d = json.loads(res.read_text())
    assert d["input_detail"]["messages_per_symbol"] == [4]
    assert d["scored"]["claims"]["1_sound"] is False  # not the 2026-12-17 file
    assert qs.main(["check", str(res)]) == 0
    d["scored"]["claims"]["1_sound"] = True
    res.write_text(json.dumps(d))
    assert qs.main(["check", str(res)]) == 1


# -- m4_3shard.py's foreign-CPU record --


def test_categories_are_recorded_not_names():
    assert runner.category("spotlightknowledged") == "spotlight"
    assert runner.category("Google Chrome Helper (Renderer)") == "browser"
    assert runner.category("Claude Helper (Renderer)") == "claude"
    assert runner.category("kernel_task") == "kernel"
    assert runner.category("mediaanalysisd") == "photos"
    assert runner.category("zsh") == "other"


def test_foreign_cores_leaves_out_ours_the_harness_its_children_and_the_kernel():
    me = 100
    s0 = {1: (0, "other", 10.0), 2: (0, "spotlight", 5.0), 7: (1, "other", 0.0),
          100: (1, "python", 3.0), 101: (100, "other", 0.0), 0: (0, "kernel", 50.0)}  # fmt: skip
    s1 = {1: (0, "other", 11.0), 2: (0, "spotlight", 5.4), 7: (1, "other", 9.0),
          100: (1, "python", 8.0), 101: (100, "other", 0.9), 0: (0, "kernel", 52.0),
          9: (1, "browser", 0.6)}  # fmt: skip
    s2 = dict(s1)
    s2[1] = (0, "other", 12.0)
    f = runner.foreign_cores([(0.0, s0), (1.0, s1), (2.0, s2)], ours={7}, me=me)
    assert f["cores"] == pytest.approx((2.0 + 0.4 + 0.6) / 2)
    assert f["by_category"] == {"browser": 0.3, "other": 1.0, "spotlight": 0.2}
    assert f["max_process_cores"] == 1.0 and f["max_process_category"] == "other"
    assert f["kernel_cores"] == 1.0
    assert f["interval_max_total_cores"] == pytest.approx(2.0)  # 1 + 0.4 + 0.6 in the first second
    assert f["interval_max_process_cores"] == 1.0
    assert f["samples"] == 3 and f["seconds"] == 2.0


def test_foreign_cores_needs_two_samples():
    assert runner.foreign_cores([(0.0, {})], set(), 1) is None


# -- no process name reaches a committed row (BENCH-PROTOCOL: categories, not names) --

NAMES = ["spotlightknowledged", "mds_stores", "Google Chrome Helper (Renderer)", "secretd",
         "photoanalysisd", "Grok Bot", "powerd", "sharingd"]  # fmt: skip


class Done:
    def __init__(self, stdout):
        self.stdout, self.returncode = stdout, 0


def fake_run(cmd, **_):
    if cmd[:2] == ["ps", "-Ao"] and cmd[2] == "pid=,pcpu=,rss=,comm=":
        return Done(
            " 11  98.0  65248 /System/Library/spotlightknowledged\n"
            " 12  61.0 2100000 /Applications/Google Chrome Helper (Renderer)\n"
            " 13   3.0  1000 /usr/libexec/secretd\n"
            " 14  70.0  1500000 /usr/libexec/photoanalysisd\n"
        )
    if cmd[:2] == ["ps", "-Ao"]:
        return Done(
            "%CPU   RSS COMM\n 98.0 65248 /System/Library/spotlightknowledged\n"
            " 61.0 2100000 /Applications/Google Chrome Helper (Renderer)\n"
            "  0.3 141664 /Applications/Grok Bot\n  0.1 900 /usr/libexec/mds_stores\n"
        )
    if cmd[:2] == ["pmset", "-g"]:
        return Done("Now drawing from 'AC Power' (sleep prevented by powerd, sharingd)\n")
    return Done("")


def test_a_machine_sample_as_committed_has_categories_and_no_names(monkeypatch):
    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    monkeypatch.setattr(runner, "cpubusy", lambda: 0.3)
    monkeypatch.setattr(runner, "memory_free", lambda: 60)
    raw = runner.machine(set())
    assert "spotlightknowledged" in json.dumps(raw)  # the raw sample has the names
    pub = runner.public_machine(raw)
    text = json.dumps(pub)
    for name in NAMES:
        assert name not in text, name
    assert [x["category"] for x in pub["over_half_core"]] == ["spotlight", "browser", "photos"]
    assert [x["pcpu"] for x in pub["over_half_core"]] == [98.0, 61.0, 70.0]  # CPU unchanged
    assert [x["category"] for x in pub["resident_1gb"]] == ["browser", "photos"]
    assert pub["top10"][:2] == ["98.0 65248 spotlight", "61.0 2100000 browser"]
    assert (
        pub["power"] == "Now drawing from 'AC Power' (sleep prevented by 2 processes: other, other)"
    )


def test_spotlight_cores_records_no_names():
    a = {1: ("mds", 1.0), 2: ("spotlightknowledged", 5.0)}
    b = {1: ("mds", 1.0), 2: ("spotlightknowledged", 7.0), 3: ("mdworker_shared", 1.0)}
    out = runner.spotlight_cores(a, b, 2.0)
    assert out == {"cores": 1.5, "processes": 2}
    assert not any(n in json.dumps(out) for n in ("mds", "spotlightknowledged", "mdworker"))


def test_rows_commit_the_public_machine_samples():
    import inspect

    src = inspect.getsource(runner.run_once)
    assert '"machine_before": public_machine(before)' in src
    assert '"machine_after": public_machine(after)' in src
    assert '"machine_before": before' not in src and '"machine_after": after' not in src


def test_bx_inproc_rows_hold_no_process_name(monkeypatch, tmp_path):
    bx = load("bx_inproc")

    def run(cmd, **kw):
        if cmd and cmd[0].endswith("replay"):
            out = Path(cmd[cmd.index("--json") + 1])
            out.write_text(json.dumps({"runs": [{"msgs_per_sec": 1.0e7}]}))
            return Done("")
        return fake_run(cmd, **kw)

    monkeypatch.setattr(runner.subprocess, "run", run)
    monkeypatch.setattr(runner, "cpubusy", lambda: 0.3)
    monkeypatch.setattr(runner, "memory_free", lambda: 60)
    a = type("A", (), {"build": tmp_path, "symbols": 24, "repeat": 1, "cool_down": False})()
    row = bx.run_one(a, "bx", tmp_path / "in.bin", False, tmp_path, 0)
    text = json.dumps(row)
    for name in NAMES:
        assert name not in text, name
    assert row["machine_before"]["over_half_core"][0] == {
        "pid": 11,
        "pcpu": 98.0,
        "category": "spotlight",
    }
