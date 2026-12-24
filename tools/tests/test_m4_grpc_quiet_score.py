"""scripts/m4_grpc_quiet_score.py (bench/predictions/2026-12-24-m4-grpc-quiet.md): one
edge per bound, claims 3 to 5 need claims 1 and 2, the run set and the run's settings are
checked, a failed run is a row, and scripts/m4_3shard.py's foreign-CPU record
(foreign_cores, spotlight_cores, all_cpu, category, run_once's wiring) that claim 2 reads."""

from __future__ import annotations

import copy
import importlib.util
import io
import json
import os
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
            "interval_max_total_cores": 0.6,
            "interval_max_process_cores": 0.3,
            "samples": 21,
            "seconds": 20.0,
        },
        "cool_down": {
            "waited_s": 2.0,
            "cpubusy": kw.get("busy", 0.3),
            "limit": kw.get("limit", 0.5),
            "cap_s": 600.0,
            "quiet_gate_met": kw.get("cool", True),
        },  # fmt: skip
        "machine_before": {"power": kw.get("power", "Now drawing from 'AC Power'")},
        "machine_after": {"power": kw.get("power_after", "Now drawing from 'AC Power'")},
    }
    drop = {"no_foreign": "foreign", "no_spotlight": "spotlight", "no_cool": "cool_down",
            "no_replay": "logs_replay_identical"}  # fmt: skip
    for key, field in drop.items():
        if kw.get(key):
            r.pop(field)
    if kw.get("failed"):
        r["loadgen"], r["error"] = None, "loadgen rc=1, json missing"
    if kw.get("error_only"):  # loadgen figures that look clean, but the run failed
        r["error"] = "loadgen rc=1, json written"
    if kw.get("no_p99"):
        r["loadgen"]["rtt"]["p99_ns"] = None
    return r


def result(over=None, sha=qs.INPUT_SHA256):
    """12 runs in the runner's order; over maps (block, client, arm) -> row kwargs."""
    over = over or {}
    rows, count = [], {}
    for block, client, arm in runner.client_order(CLIENTS, 3):
        k = count.get((client, arm), 0)
        count[(client, arm)] = k + 1
        rows.append(row(block, client, arm, k, **over.get((block, client, arm), {})))
    order = runner.client_order(CLIENTS, 3)
    return {
        "rate": 150000.0,
        "mode": "stream",
        "warmup": 30000,
        "symbols": 24,
        "loadgen_args": [],
        "clients": {
            "cb1conn": ["--stream-client", "callback", "--stream-channels", "per-target"],
            "cb1sleep": [
                "--stream-client",
                "callback",
                "--stream-channels",
                "per-target",
                "--wait",
                "sleep",
            ],  # fmt: skip
        },
        "gate": {"busy_cores": 0.5, "cap_s": 600.0},
        "source_dirty": False,
        "input": "flow_3m_24sym.bin",
        "order": [list(x) for x in order],
        "rows": rows,
        "input_detail": {"sha256": sha, "file": "flow_3m_24sym.bin"},
    }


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


def test_the_label_at_exactly_950272_is_under():
    assert qs.reading(950_272) == "under"
    assert qs.reading(950_271) == "under" and qs.reading(983_040) == "undecided"
    s = qs.score(result({(1, "cb1conn", "engine"): {"p99": 950_272}}))
    assert s["primary_engine_readings"] == ["under"] * 3


@pytest.mark.parametrize(
    "readings,ok",
    [
        # median 1,179,648 is not below; the smallest is (min in place of the median fails)
        ((917_504, 1_179_648, 1_245_184), False),
        # median 1,114,112 is below; the largest is not (max in place of the median fails)
        ((917_504, 1_114_112, 1_245_184), True),
        ((1_245_184, 1_146_880, 917_504), True),
    ],
)
def test_claim_5_takes_the_median_of_three_distinct_readings(readings, ok):
    over = {(b, "cb1conn", "engine"): {"p99": v} for b, v in enumerate(readings)}
    assert claims(over)["5_cb1conn_engine_median_below_20261217"] is ok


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
        ({"no_spotlight": True}, False),
        ({"no_cool": True}, False),
        ({"power_after": "Now drawing from 'Battery Power'"}, False),  # battery after only
        # the recorded reading must be under the gate too, not only quiet_gate_met
        ({"busy": 0.5}, True),
        ({"busy": 0.501}, False),
        ({"busy": None}, False),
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
        {"achieved": 148_499.0},
        {"replay": [True, False, True]},
        {"no_replay": True},  # an engine run with no replay record
    ],  # fmt: skip
)
def test_soundness_and_what_needs_it(kw):
    s = qs.score(result({(0, "cb1sleep", "engine"): kw}))
    c = s["claims"]
    assert c["1_sound"] is False and not any(c[k] for k in c if k[0] in "345")
    assert all(s["status"][k] == "not scored (needs 1)" for k in c if k[0] in "345")


def test_a_failed_run_with_clean_looking_figures_is_unsound():
    s = qs.score(result({(2, "cb1conn", "echo"): {"error_only": True}}))
    assert s["claims"]["1_sound"] is False
    assert s["failed_runs"] == [[2, "cb1conn", "echo", "loadgen rc=1, json written"]]


@pytest.mark.parametrize("arm,key", [("engine", "3_"), ("echo", "4_")])
def test_a_cb1conn_run_with_no_p99_fails_claims_3_and_4(arm, key):
    c = claims({(1, "cb1conn", arm): {"no_p99": True}})
    assert c["1_sound"] is True and c["2_quiet"] is True
    assert next(v for k, v in c.items() if k.startswith(key)) is False


def test_exactly_99_percent_achieved_is_sound():
    assert qs.SOUND_SHARE == 148_500.0 / 150_000
    assert claims({(0, "cb1conn", "engine"): {"achieved": 148_500.0}})["1_sound"] is True
    assert claims({(0, "cb1conn", "engine"): {"achieved": 148_499.9}})["1_sound"] is False


def test_status_words():
    assert set(qs.score(result())["status"].values()) == {"met"}
    s = qs.score(result({(2, "cb1sleep", "echo"): {"cool": False}}))
    assert s["status"]["1_sound"] == "met" and s["status"]["2_quiet"] == "not met"
    assert all(s["status"][k] == "not scored (needs 2)" for k in s["claims"] if k[0] in "345")
    s = qs.score(result({(0, "cb1conn", "engine"): {"p99": 983_040}}))
    assert s["status"]["3_cb1conn_engine_rtt_p99_under_1ms_every_run"] == "not met"


# -- the run's settings must be the prediction's (claim 1) --


def wrong(d, key):
    """Change one setting, as the verifier's probes did."""
    if key == "rate":
        d["rate"] = 100000.0
    elif key == "mode":
        d["mode"] = "unary"
    elif key == "warmup":
        d["warmup"] = 0
    elif key == "symbols":
        d["symbols"] = 8
    elif key == "loadgen_args":
        d["loadgen_args"] = ["--stream-pacers", "2"]
    elif key == "clients_primary":
        d["clients"]["cb1conn"] = ["--stream-client", "callback"]
    elif key == "clients_secondary":
        d["clients"]["cb1sleep"] = d["clients"]["cb1conn"]
    elif key == "gate":
        d["gate"] = {"busy_cores": 1.5, "cap_s": 600.0}
    elif key == "gate_cap":
        d["gate"] = {"busy_cores": 0.5, "cap_s": 180.0}
    elif key == "cool_down_limit":
        d["rows"][5]["cool_down"]["limit"] = 1.5
    elif key == "cool_down_cap":
        d["rows"][7]["cool_down"]["cap_s"] = 180.0
    elif key == "last_cool_down":
        d["rows"][-1]["cool_down"]["limit"] = 1.5
    elif key == "source_dirty":
        d["source_dirty"] = True
    elif key == "order":
        d["order"] = d["order"][::-1]
    elif key == "rows_order":
        d["rows"] = d["rows"][::-1]
    elif key == "input_file":
        d["input_detail"]["file"] = "flow_600k_24sym.bin"
    return d


SETTING_KEYS = ["rate", "mode", "warmup", "symbols", "loadgen_args", "clients_primary",
                "clients_secondary", "gate", "gate_cap", "cool_down_limit", "cool_down_cap",
                "last_cool_down",
                "source_dirty", "order", "rows_order", "input_file"]  # fmt: skip


@pytest.mark.parametrize("key", SETTING_KEYS)
def test_each_setting_not_the_predictions_fails_claim_1(key):
    s = qs.score(wrong(result(), key))
    assert s["claims"]["1_sound"] is False and s["settings_mismatch"], key
    assert not any(s["claims"][k] for k in s["claims"] if k[0] in "345")


@pytest.mark.parametrize("key", list(qs.SETTINGS))
def test_a_setting_absent_from_the_file_is_a_mismatch(key):
    d = result()
    del d[key]
    s = qs.score(d)
    assert key in s["settings_mismatch"] and s["claims"]["1_sound"] is False


def test_the_predicted_settings_have_no_mismatch():
    assert qs.score(result())["settings_mismatch"] == []
    assert [list(x) for x in runner.client_order(CLIENTS, 3)] == qs.ORDER


# -- a failed run (the addendum's ruling) vs. a window that ends early --


def test_a_failed_run_is_scored_claim_1_false_and_reported():
    s = qs.score(result({(1, "cb1conn", "engine"): {"failed": True}}))
    assert s["claims"]["1_sound"] is False
    assert all(s["status"][k] == "not scored (needs 1)" for k in s["claims"] if k[0] in "345")
    assert s["failed_runs"] == [[1, "cb1conn", "engine", "loadgen rc=1, json missing"]]
    assert any("failed run" in m for m in s["missing"])
    assert s["median_rtt_p99_ns"]["cb1conn"]["engine"] is None


def test_a_window_that_ends_early_is_not_a_scored_set():
    d = result()
    d["rows"] = d["rows"][:5]
    with pytest.raises(SystemExit, match="not a scored set"):
        qs.score(d)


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
    assert runner.category("mediaanalysisd") == "photos"
    assert runner.category("zsh") == "other"


def test_foreign_cores_leaves_out_ours_the_harness_and_its_children():
    me = 100
    s0 = {1: (0, "other", 10.0), 2: (0, "spotlight", 5.0), 7: (1, "other", 0.0),
          100: (1, "python", 3.0), 101: (100, "other", 0.0)}  # fmt: skip
    s1 = {1: (0, "other", 11.0), 2: (0, "spotlight", 5.4), 7: (1, "other", 9.0),
          100: (1, "python", 8.0), 101: (100, "other", 0.9), 9: (1, "browser", 0.6)}  # fmt: skip
    s2 = dict(s1)
    s2[1] = (0, "other", 12.0)
    f = runner.foreign_cores([(0.0, s0), (1.0, s1), (2.0, s2)], ours={7}, me=me)
    assert f["cores"] == pytest.approx((2.0 + 0.4 + 0.6) / 2)
    assert f["by_category"] == {"browser": 0.3, "other": 1.0, "spotlight": 0.2}
    assert f["max_process_cores"] == 1.0 and f["max_process_category"] == "other"
    assert "kernel_cores" not in f  # ps on macOS lists no pid 0: the kernel is not measured
    assert f["interval_max_total_cores"] == pytest.approx(2.0)  # 1 + 0.4 + 0.6 in the first second
    assert f["interval_max_process_cores"] == 1.0
    assert f["samples"] == 3 and f["seconds"] == 2.0


def test_foreign_cores_needs_two_samples():
    assert runner.foreign_cores([(0.0, {})], set(), 1) is None


def early_exit(n_alive: int, rate: float = 0.9, n: int = 20):
    """Samples at 0..n s; one process at `rate` cores is in samples 0..n_alive-1 only."""
    return [(float(t), {5: (1, "other", rate * t)} if t < n_alive else {}) for t in range(n + 1)]


def test_a_process_that_exits_before_the_last_sample_keeps_its_cpu():
    # Verifier probe F: 0.9 core for 19 of 20 s read 0.05 from first and last samples alone
    f = runner.foreign_cores(early_exit(20), set(), 999)
    assert f["cores"] == pytest.approx(0.9 * 19 / 20, abs=1e-3)
    assert f["max_process_cores"] == pytest.approx(0.855, abs=1e-3)
    assert f["interval_max_process_cores"] == 0.9
    assert runner.foreign_cores(early_exit(21), set(), 999)["cores"] == 0.9


def test_twenty_one_second_workers_in_turn_are_all_counted():
    # Verifier probe F2: worker k is born after sample k, seen at sample k + 1, gone after
    samples = [(float(t), {1000 + t - 1: (1, "other", 0.95)} if t >= 1 else {}) for t in range(21)]
    f = runner.foreign_cores(samples, set(), 999)
    assert f["cores"] == pytest.approx(0.95, abs=1e-3)
    assert f["max_process_cores"] == pytest.approx(0.95 / 20, abs=1e-3)


def test_an_exec_counts_only_the_difference_under_the_new_category():
    # Verifier round 2: 2.0 s as python, then exec'd into another program, time rising
    s = [(0.0, {5: (1, "python", 1.0)}), (1.0, {5: (1, "python", 2.0)}),
         (2.0, {5: (1, "other", 2.5)})]  # fmt: skip
    f = runner.foreign_cores(s, set(), 999)
    assert f["by_category"] == {"other": 0.25, "python": 0.5}
    assert f["cores"] == 0.75 and f["interval_max_process_cores"] == 1.0
    assert f["max_process_cores"] == 0.75 and f["max_process_category"] == "python"


def test_a_reused_pid_counts_from_zero():
    s = [(0.0, {5: (1, "other", 50.0)}), (1.0, {5: (1, "browser", 0.4)}),
         (2.0, {5: (1, "browser", 0.3)})]  # fmt: skip
    f = runner.foreign_cores(s, set(), 999)
    assert f["by_category"] == {"browser": 0.35}


def test_spotlight_keeps_processes_that_exit_mid_run():
    # Verifier probe F3: ten workers alive at the start and gone at the end read 0.005
    samples = []
    for t in range(21):
        procs = {7: (1, "spotlight", 0.01 * t), 8: (1, "other", 1.0 * t)}
        procs.update({100 + k: (1, "spotlight", 0.02 * t) for k in range(10) if t <= 10})
        samples.append((float(t), procs))
    out = runner.spotlight_cores(samples)
    assert out == {"cores": round((0.2 + 10 * 0.2) / 20, 3), "processes": 11}
    assert runner.spotlight_cores(samples[:1]) is None


PS_ALL = (
    "    1     0   0:03.50 /sbin/launchd\n"
    "  210     1   1:02.25 /Applications/Claude.app/Contents/MacOS/Claude\n"
    "  211     1   0:00.40 /opt/homebrew/Cellar/python@3.13/bin/python3.13\n"
    "  212     1   2:00:01.00 /System/Library/CoreServices/spotlightknowledged\n"
    "  213   210   0:01.00 /Applications/Google Chrome.app/Google Chrome Helper (Renderer)\n"
    "  214     1   bad line\n"
)


def test_all_cpu_records_categories_of_basenames_never_names(monkeypatch):
    seen = []

    def run(cmd, **_):
        seen.append(cmd)
        return Done(PS_ALL)

    monkeypatch.setattr(runner.subprocess, "run", run)
    out = runner.all_cpu()
    assert seen == [["ps", "-Ao", "pid=,ppid=,time=,comm="]]
    assert out == {
        1: (0, "other", 3.5),
        210: (1, "claude", 62.25),  # the basename's category; the full path's is "other"
        211: (1, "python", 0.4),
        212: (1, "spotlight", 7201.0),
        213: (210, "browser", 1.0),
    }
    text = json.dumps(out)
    for name in ("launchd", "Claude", "python3.13", "spotlightknowledged", "Chrome", "/"):
        assert name not in text, name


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
    a = {1: (0, "spotlight", 1.0), 2: (0, "spotlight", 5.0), 4: (0, "other", 1.0)}
    b = {1: (0, "spotlight", 1.0), 2: (0, "spotlight", 7.0), 3: (0, "spotlight", 1.0),
         4: (0, "other", 9.0)}  # fmt: skip
    out = runner.spotlight_cores([(0.0, a), (2.0, b)])
    assert out == {"cores": 1.5, "processes": 2}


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


# -- run_once's wiring of `foreign`, with every subprocess faked --


class Clock:
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s


class FakeProc:
    def __init__(self, pid, clock=None, rc=0, json_path=None):
        self.pid, self.clock, self.rc, self.returncode = pid, clock, rc, None
        self.stdout = io.StringIO("loadgen output")
        if json_path is not None:
            Path(json_path).write_text(json.dumps({"achieved_rate": 150000.0}))

    def poll(self):
        if self.clock is not None and self.clock.t >= 3.0:
            self.returncode = self.rc
        return self.returncode

    def send_signal(self, _sig):
        pass

    def wait(self, timeout=None):
        return 0

    def kill(self):
        pass


ME, PARENT = os.getpid(), os.getppid()
SHARDS, LOADGEN, PUBLIC = [101, 102, 103], 200, {8790: [300], 8000: [301]}


def fake_harness(monkeypatch, tmp_path, rc=0, write_json=True):
    """run_once with fake processes: 1 s samples at t = 0, 1, 2 while loadgen runs and one
    at t = 3 after it ends. Children of the harness (shards, loadgen, a ps) have ppid ME."""
    clock = Clock()
    shard_pids = iter(SHARDS)
    ports = iter(range(41000, 41100))
    calls = {}

    def popen(args, **_):
        if args[0].endswith("exchange_server"):
            return FakeProc(next(shard_pids))
        js = args[args.index("--json") + 1] if write_json else None
        return FakeProc(LOADGEN, clock, rc, js)

    def all_cpu():
        t = clock.t
        procs = {p: (ME, "other", 1.0 * t) for p in SHARDS}
        procs[LOADGEN] = (ME, "other", 2.0 * t)
        procs.update({v[0]: (1, "other", 0.05 * t) for v in PUBLIC.values()})
        procs[ME] = (PARENT, "python", 0.5 * t)  # the harness
        procs[400] = (ME, "other", 0.3 * t)  # a ps the harness started
        procs[PARENT] = (1, "other", 0.1 * t)  # whatever started the harness: foreign
        procs[500] = (1, "browser", 0.2 * t)
        if t >= 3.0:
            procs[600] = (1, "python", 0.45)  # born after the last sample in the loop
        return procs

    real = runner.foreign_cores

    def spy(samples, ours, me):
        calls.update(samples=samples, ours=ours, me=me)
        return real(samples, ours, me)

    monkeypatch.setattr(runner, "time", type("T", (), {"monotonic": clock.monotonic,
                                                       "sleep": clock.sleep})())  # fmt: skip
    monkeypatch.setattr(runner.subprocess, "Popen", popen)
    monkeypatch.setattr(runner, "free_port", lambda: next(ports))
    monkeypatch.setattr(runner, "wait_port", lambda port, proc: None)
    monkeypatch.setattr(runner, "listening", lambda port: PUBLIC[port])
    monkeypatch.setattr(runner, "machine", lambda ours: {"power": "Now drawing from 'AC Power'"})
    monkeypatch.setattr(runner, "proc_cpu", lambda pids: {p: clock.t for p in pids})
    monkeypatch.setattr(runner, "thread_cpu", lambda pid: [])
    monkeypatch.setattr(runner, "all_cpu", all_cpu)
    monkeypatch.setattr(runner, "foreign_cores", spy)
    a = type("A", (), {"build": tmp_path, "input": tmp_path / "in.bin", "symbols": 24,
                       "cool_down": False, "gate": 0.5, "gate_cap_s": 600.0, "mode": "stream",
                       "rate": 150000.0, "warmup": 30000, "loadgen_args": []})()  # fmt: skip
    return a, clock, calls


def test_run_once_records_foreign_over_the_whole_run(monkeypatch, tmp_path):
    a, clock, calls = fake_harness(monkeypatch, tmp_path)
    row = runner.run_once(a, "echo", 0, tmp_path, "cb1conn", ())
    # ours: the 3 shards, loadgen and the public servers; me: this harness, not its parent
    assert calls["ours"] == {*SHARDS, LOADGEN, 300, 301}
    assert calls["me"] == ME
    # samples at 0, 1, 2 while loadgen ran and one after it ended
    assert [t for t, _ in calls["samples"]] == [0.0, 1.0, 2.0, 3.0]
    f = row["foreign"]
    assert f is not None and f == runner.foreign_cores(calls["samples"], calls["ours"], ME)
    # the parent 0.1, the browser 0.2, the late python 0.45 s over 3 s
    assert f["by_category"] == {"browser": 0.2, "other": 0.1, "python": 0.15}
    assert f["cores"] == 0.45 and f["max_process_category"] == "browser"
    assert row["spotlight"] == {"cores": 0.0, "processes": 0}
    assert "error" not in row and row["loadgen"] == {"achieved_rate": 150000.0}


def test_a_failed_loadgen_run_is_a_row_with_its_error(monkeypatch, tmp_path):
    a, _, _ = fake_harness(monkeypatch, tmp_path, rc=1, write_json=False)
    row = runner.run_once(a, "echo", 0, tmp_path, "cb1conn", ())
    assert row["error"] == "loadgen rc=1, json missing"
    assert row["loadgen"] is None and row["foreign"]["cores"] == 0.45


def run_main(monkeypatch, tmp_path, fail):
    def fake_run_once(a, arm, idx, work, client, extra):
        n = len(seen)
        seen.append((client, arm))
        return fail(n, arm, idx) or {"arm": arm, "run": idx, "loadgen": {
            "achieved_rate": 1.0, "rtt": {"p99_ns": 1}}, "shard_cores": [], "loadgen_cores": 0,
            "loadgen_threads": 0, "loadgen_thread_cores": []}  # fmt: skip

    seen: list = []
    out = tmp_path / "out.json"
    monkeypatch.setattr(runner, "run_once", fake_run_once)
    monkeypatch.setattr(runner, "doc", lambda a, order, rows: {"rows": rows})
    argv = ["--build", str(tmp_path), "--input", str(tmp_path / "in.bin"), "--out", str(out),
            "--mode", "stream", "--repeat", "3", "--gate", "0.5", "--gate-cap-s", "600",
            "--client", "cb1conn=--stream-client callback --stream-channels per-target",
            "--client", "cb1sleep=--stream-client callback --stream-channels per-target"
            " --wait sleep"]  # fmt: skip
    return argv, out, seen


def test_the_harness_goes_on_after_a_failed_run(monkeypatch, tmp_path):
    def fail(n, arm, idx):
        if n == 2:
            return {"arm": arm, "run": idx, "loadgen": None, "error": "loadgen rc=1, json missing"}
        if n == 6:
            raise RuntimeError(f"port 1 not ready under {Path.home()}/x")
        return None

    argv, out, seen = run_main(monkeypatch, tmp_path, fail)
    assert runner.main(argv) == 0
    rows = json.loads(out.read_text())["rows"]
    assert len(rows) == 12 and len(seen) == 12
    assert [i for i, r in enumerate(rows) if "error" in r] == [2, 6]
    assert rows[6]["error"] == "RuntimeError: port 1 not ready under ~/x"
    assert [[r["block"], r["client"], r["arm"]] for r in rows] == qs.ORDER


def test_an_external_stop_leaves_a_partial_file(monkeypatch, tmp_path):
    def fail(n, arm, idx):
        if n == 4:
            raise KeyboardInterrupt
        return None

    argv, out, _ = run_main(monkeypatch, tmp_path, fail)
    with pytest.raises(KeyboardInterrupt):
        runner.main(argv)
    assert len(json.loads(out.read_text())["rows"]) == 4


@pytest.mark.parametrize(
    "rc,write_json,error",
    [(1, True, "loadgen rc=1, json written"), (0, False, "loadgen rc=0, json missing")],
)
def test_a_bad_exit_status_or_a_missing_json_is_a_failed_row(monkeypatch, tmp_path, rc,
                                                             write_json, error):  # fmt: skip
    a, _, _ = fake_harness(monkeypatch, tmp_path, rc=rc, write_json=write_json)
    row = runner.run_once(a, "echo", 0, tmp_path, "cb1conn", ())
    assert row["error"] == error


def prediction_command() -> list[str]:
    """The harness command in the prediction's Run section, as frozen."""
    import shlex

    text = (REPO / qs.PREDICTION).read_text()
    block = text.split("```\n", 2)[1]
    line = block.split("\npython3 scripts/m4_grpc_quiet_score.py")[0].replace("\\\n", " ")
    argv = shlex.split(line)
    assert argv[:2] == ["python3", "scripts/m4_3shard.py"]
    return argv[2:]


def test_the_predictions_command_writes_a_file_with_no_settings_mismatch(monkeypatch, tmp_path):
    """The real argparse and doc(), the frozen command, runs faked: nothing in the harness
    or the scorer may drift from the prediction before the window."""
    argv = prediction_command()
    inp = tmp_path / Path(argv[argv.index("--input") + 1]).name
    inp.write_bytes(bytes(48 * 24))
    out = tmp_path / "RESULT.json"
    argv[argv.index("--input") + 1], argv[argv.index("--out") + 1] = str(inp), str(out)
    argv[argv.index("--build") + 1] = str(tmp_path)
    good = {(r["block"], r["client"], r["arm"]): r for r in result()["rows"]}
    seen: list = []

    def fake_run_once(a, arm, idx, work, client="", extra=()):
        seen.append(extra)
        row = dict(good[(len(seen) - 1) // 4, client, arm])
        row["cool_down"] = runner.cool_down(a.gate, a.gate_cap_s) if a.cool_down else None
        row.update(loadgen_threads=0, loadgen_thread_cores=[])
        return {k: v for k, v in row.items() if k not in ("client", "block")}

    def run(cmd, **_):
        if cmd[:2] == ["git", "rev-parse"]:
            return Done("0" * 40 + "\n")
        if cmd[:2] == ["git", "status"]:
            return Done("")
        return Done("4\n")  # sysctl

    monkeypatch.setattr(runner, "run_once", fake_run_once)
    monkeypatch.setattr(runner, "cpubusy", lambda: 0.3)
    monkeypatch.setattr(runner.subprocess, "run", run)
    monkeypatch.setattr(runner.platform, "platform", lambda: "test")
    assert runner.main(argv) == 0
    assert len(seen) == 12
    assert qs.main(["build", str(out), str(inp)]) == 0
    s = json.loads(out.read_text())["scored"]
    assert s["settings_mismatch"] == []
    assert s["claims"]["2_quiet"] is True  # every run's cool-down: 0.3 busy, limit 0.5
