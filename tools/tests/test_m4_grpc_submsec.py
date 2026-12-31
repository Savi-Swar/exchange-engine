"""bench/predictions/2026-12-29-m4-grpc-submsec.md: the void-and-replace rule in
scripts/m4_grpc_submsec.py (blind decision, fixed order, the cap, the void log before the
row), its scorer scripts/m4_grpc_submsec_score.py (every refusal, the scored set, claims
from the sleep scorer unchanged), the instrument's resolution at the bound, and the
additive --indexing-detail record in scripts/m4_3shard.py (old fields byte-equal)."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import io
import json
import os
import re
import shlex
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


load("m4_3shard")
wrapper = load("m4_grpc_submsec")
runner = wrapper.h
sub = load("m4_grpc_submsec_score")
q = sub.q
sleep = sub.s

PREDICTION = REPO / sub.PREDICTION
RECORD = REPO / "bench/results/m4-3shard-grpc-sleep-20261227.json"
QUIET_SHA256 = "65ea124c6ab5739348b52d3a423ab33a608c6969a7ef4a88e1be4e789a0f0bd2"
SLEEP_SHA256 = "95a67c52d8aa5669b9e950dbc4b5058e51e9d976ec5f2c42c2490adca055191c"


# -- the pinned scorers this one imports --


def test_the_scorers_it_imports_are_the_pinned_files():
    for name, sha in (("m4_grpc_quiet_score", QUIET_SHA256), ("m4_grpc_sleep_score", SLEEP_SHA256)):
        got = hashlib.sha256((REPO / "scripts" / f"{name}.py").read_bytes()).hexdigest()
        assert got == sha, name


def test_the_wrapper_decides_with_the_pinned_quiet_scorer():
    assert Path(wrapper.q.__file__).name == "m4_grpc_quiet_score.py"
    assert Path(q.__file__).name == "m4_grpc_quiet_score.py"


# -- resolution: the bound sits on a bucket edge of loadgen's histogram --


def header_lower_bound(b: int, k_sub: int) -> int:
    """LatencyHistogram::lower_bound, as src/exchange/histogram.h writes it."""
    if b < 16:
        return b
    e = (b - 16) // k_sub + 4
    s = (b - 16) % k_sub
    return (16 + s) << (e - 4)


def test_the_bound_is_a_bucket_edge_and_no_bound_is_finer_than_a_bucket():
    text = (REPO / "src/exchange/histogram.h").read_text()
    k_sub = int(re.search(r"static constexpr int kSub = (\d+);", text).group(1))
    assert k_sub == 16
    assert "return (16 + sub) << (e - 4)" in text.replace(
        "static_cast<uint64_t>(16 + sub)", "(16 + sub)"
    )
    edges = [header_lower_bound(b, k_sub) for b in range(16 + 60 * k_sub)]
    assert q.MET_MAX_NS == sub.MET_MAX_NS == 950_272 and q.MET_MAX_NS in edges
    i = edges.index(q.MET_MAX_NS)
    # the bucket [950,272, 983,040) is under 1 ms; [983,040, 1,015,808) holds 1 ms
    assert edges[i + 1] == q.STRADDLE_NS == 983_040 < 1_000_000 < edges[i + 2] == 1_015_808
    assert edges[i + 1] - edges[i] == (1 << 19) // k_sub == 32_768
    assert [q.reading(x) for x in (950_272, 983_040, 1_015_808)] == ["under", "undecided", "over"]


# -- the frozen text --


def prediction_command() -> list[str]:
    block = PREDICTION.read_text().split("```\n", 2)[1]
    line = block.split("\npython3 scripts/m4_grpc_submsec_score.py")[0].replace("\\\n", " ")
    argv = shlex.split(line)
    assert argv[:2] == ["python3", "scripts/m4_grpc_submsec.py"]
    return argv[2:]


def test_the_text_says_the_rule_is_new_and_freezes_the_wording():
    text = PREDICTION.read_text()
    claims = text.split("## Claims", 1)[1].split("\n## ", 1)[0]
    assert "new to this prediction; #3 and the sleep-pacing" in " ".join(claims.split())
    flat = " ".join(text.split())
    assert '"on runs the frozen quiet rule kept"' in flat
    assert '"N runs voided as unquiet and replaced under the frozen rule"' in flat
    assert "never in a footnote" in flat and "the same sentence says so" in flat
    assert "`m4-grpc-submsec-pin`" in text
    assert "bands and odds below were set with both windows' figures seen" in flat


def test_the_frozen_command_is_the_predicted_run(monkeypatch, tmp_path):
    argv = prediction_command()
    seen = {}
    monkeypatch.setattr(wrapper, "run", lambda a: seen.setdefault("a", a) and 0)
    wrapper.main(argv)
    a = seen["a"]
    assert a.replace_max == sub.REPLACE_MAX == 3
    assert (a.mode, a.repeat, a.gate, a.gate_cap_s) == ("stream", 3, 0.5, 600.0)
    assert a.clients == q.SETTINGS["clients"]
    assert a.indexing_detail is True and a.loadgen_args == []


# -- fixtures: the committed 12-27 record's rows --


def quiet(r):
    r["spotlight"]["cores"] = 0.01
    r["foreign"]["cores"], r["foreign"]["max_process_cores"] = 0.2, 0.05


def unquiet(r):
    r["spotlight"]["cores"] = 0.337
    r["foreign"]["cores"], r["foreign"]["max_process_cores"] = 0.456, 0.335


def is_void(r, offered=150000.0):
    x = q.per_run(r, offered, [])
    return x["sound"] and not x["quiet"]


def build(unquiet_seq=(), reps=(), rep_unquiet=(), unsound=()):
    """The 12-27 rows, quiet but for `unquiet_seq`, then one replacement per entry of
    `reps` (the seq it replaces; a copy of that run's cell), void when in rep_unquiet."""
    d = json.loads(RECORD.read_text())
    d.pop("scored")
    d.update(harness=sub.HARNESS, replace_max=sub.REPLACE_MAX)
    rows = d["rows"]
    for i, r in enumerate(rows):
        r.update(seq=i, replaces=None)
        (unquiet if i in unquiet_seq else quiet)(r)
        if i in unsound:
            r["loadgen"]["errors"] = 1
    pairs = []
    for k, of in enumerate(reps):
        seq = 12 + k
        r = copy.deepcopy(rows[of])
        r.update(seq=seq, replaces=of, run=r["run"] + 10)
        r["loadgen"]["errors"] = 0
        (unquiet if seq in rep_unquiet else quiet)(r)
        rows.append(r)
        pairs.append([of, seq])
    for r in rows:
        r["void"] = is_void(r)
    d["replacements"] = pairs
    return d


def refused(d, words):
    with pytest.raises(SystemExit) as e:
        sub.score(d)
    assert "not a scored set" in str(e.value) and words in str(e.value), str(e.value)


# -- the scorer: scored sets --


def test_no_void_scores_the_twelve_with_the_sleep_scorer():
    d = build()
    out = sub.score(d)
    assert out["scored_seq"] == list(range(12))
    assert out["replacement"]["voided"] == 0 and out["voided_runs"] == []
    want = sleep.score({**d, "rows": d["rows"]})
    assert out["claims"] == want["claims"] and out["status"] == want["status"]
    assert out["prediction"] == sub.PREDICTION


def test_one_void_replaced_scores_the_replacement_and_publishes_the_void():
    d = build(unquiet_seq={7}, reps=(7,))
    out = sub.score(d)
    assert out["scored_seq"] == [*range(7), 12, *range(8, 12)]
    assert out["replacement"] == {
        "rule": "new to this prediction; #3 and the sleep-pacing prediction had none",
        "max": 3, "voided": 1, "replaced": 1, "pairs": [[7, 12]], "bound_ran_out": False,
    }  # fmt: skip
    (v,) = out["voided_runs"]
    assert (v["seq"], v["block"], v["client"], v["arm"]) == (7, 1, "cb1conn", "engine")
    assert (v["response_p99_ns"], v["response_p99_reading"]) == (1_835_008, "over")
    assert (v["rtt_p99_ns"], v["rtt_p99_reading"]) == (1_048_576, "over")
    assert out["voided_over_bound"] == [[7, "cb1conn", "engine", "response_p99"],
                                        [7, "cb1conn", "engine", "rtt_p99"]]  # fmt: skip
    assert out["status"]["1_sound"] == "met" and out["status"]["2_quiet"] == "met"
    assert out["status"]["4_cb1sleep_engine_response_p99_under_1ms_every_run"] == "met"
    reduced = {**d, "rows": [d["rows"][i] for i in out["scored_seq"]]}
    assert out["claims"] == sleep.score(reduced)["claims"]


def test_two_voids_replaced_in_void_order():
    out = sub.score(build(unquiet_seq={2, 7}, reps=(2, 7)))
    assert out["replacement"]["pairs"] == [[2, 12], [7, 13]]
    assert out["scored_seq"][2] == 12 and out["scored_seq"][7] == 13
    # seq 2 (block 0 cb1sleep echo) read under on both; only seq 7's figures are over
    v2 = out["voided_runs"][0]
    assert (v2["seq"], v2["response_p99_reading"], v2["rtt_p99_reading"]) == (2, "under", "under")
    assert [x[0] for x in out["voided_over_bound"]] == [7, 7]


def test_a_void_replacement_queues_another_and_the_bound_can_run_out():
    out = sub.score(build(unquiet_seq={7}, reps=(7, 12, 13), rep_unquiet={12, 13, 14}))
    assert out["replacement"]["pairs"] == [[7, 12], [12, 13], [13, 14]]
    assert out["replacement"]["voided"] == 4 and out["replacement"]["bound_ran_out"] is True
    assert out["scored_seq"][7] == 14  # the cell's last run, void
    assert out["status"]["2_quiet"] == "not met"
    assert out["status"]["4_cb1sleep_engine_response_p99_under_1ms_every_run"] == (
        "not scored (needs 2)"
    )


def test_a_replacement_that_is_quiet_ends_the_queue():
    out = sub.score(build(unquiet_seq={7}, reps=(7, 12), rep_unquiet={12}))
    assert out["scored_seq"][7] == 13 and out["status"]["2_quiet"] == "met"


def test_build_then_check_round_trips(tmp_path):
    d = build(unquiet_seq={7}, reps=(7,))
    d.pop("input_detail")
    path, inp = tmp_path / "RESULT.json", tmp_path / "flow_3m_24sym.bin"
    inp.write_bytes(bytes(48 * 24))
    path.write_text(json.dumps(d))
    assert sub.main(["build", str(path), str(inp)]) == 0
    assert sub.main(["check", str(path)]) == 0
    x = json.loads(path.read_text())
    x["scored"]["voided_runs"][0]["response_p99_ns"] = 1
    path.write_text(json.dumps(x))
    assert sub.main(["check", str(path)]) == 1


# -- the scorer: refusals --


def test_refuses_a_replacement_for_a_quiet_run():
    d = build()
    r = copy.deepcopy(d["rows"][7])
    r.update(seq=12, replaces=7)
    d["rows"].append(r)
    d["replacements"] = [[7, 12]]
    refused(d, "replaces no void run")


def test_refuses_more_than_three_replacements():
    refused(build(unquiet_seq={1, 2, 3, 7}, reps=(1, 2, 3, 7)), "more than 3")


def test_refuses_a_replacement_out_of_void_order():
    refused(build(unquiet_seq={2, 7}, reps=(7, 2)), "the next replacement in void order")


def test_refuses_a_chosen_cell():
    d = build(unquiet_seq={7}, reps=(7,))
    d["rows"][12]["block"] = 2  # same client and arm, another block
    refused(d, "the next replacement in void order")


def test_refuses_a_replacement_for_an_unsound_run():
    d = build(unquiet_seq={7}, unsound={7}, reps=(7,))
    assert d["rows"][7]["void"] is False
    refused(d, "replaces no void run")


def test_refuses_a_void_with_no_replacement_while_the_bound_allows_one():
    refused(build(unquiet_seq={7}), "have no replacement")


def test_refuses_a_row_whose_void_flag_or_replaced_run_disagrees():
    d = build(unquiet_seq={7}, reps=(7,))
    d["rows"][7]["void"] = False
    refused(d, "row 7 records void False")
    d = build(unquiet_seq={7}, reps=(7,))
    d["rows"][12]["replaces"] = 6
    refused(d, "the next replacement in void order")
    d = build(unquiet_seq={7}, reps=(7,))
    d["rows"][3]["replaces"] = 1
    refused(d, "one of the 12")
    d = build(unquiet_seq={7}, reps=(7,))
    d["replacements"] = []
    refused(d, "differ from the rows'")
    d = build()
    d["rows"][4]["seq"] = 5
    refused(d, "records seq")


def test_refuses_the_twelve_out_of_order():
    d = build()
    d["rows"][0], d["rows"][1] = d["rows"][1], d["rows"][0]
    refused(d, "first 12 runs are not the predicted order")


@pytest.mark.parametrize("key, value", [("replace_max", 4), ("harness", "scripts/m4_3shard.py")])
def test_refuses_other_rule_settings(key, value):
    d = build()
    d[key] = value
    refused(d, key)


def test_refuses_a_void_row_with_another_gate():
    d = build(unquiet_seq={7}, reps=(7,))
    d["rows"][7]["cool_down"]["limit"] = 1.5
    refused(d, "rows[7].cool_down")


# -- the wrapper: a blind decision --

LATENCY = re.compile(r"rtt|response|p\d|_ns$|max_behind|mean")


def keys(o, prefix=""):
    if isinstance(o, dict):
        for k, v in o.items():
            yield f"{prefix}{k}"
            yield from keys(v, f"{prefix}{k}.")


def test_the_view_holds_no_latency_field():
    r = build(unquiet_seq={7})["rows"][7]
    assert any(LATENCY.search(k.split(".")[-1]) for k in keys(r))
    v = wrapper.quiet_view(r)
    assert [k for k in keys(v) if LATENCY.search(k.split(".")[-1])] == []
    assert set(v) <= wrapper.VIEW_KEYS


def test_decide_refuses_anything_but_the_view():
    r = build()["rows"][0]
    with pytest.raises(ValueError, match="sees only quiet_view"):
        wrapper.decide(r, 150000.0)
    v = wrapper.quiet_view(r)
    v["loadgen"]["rtt"] = {"p99_ns": 1}
    with pytest.raises(ValueError, match="loadgen.rtt"):
        wrapper.decide(v, 150000.0)


def test_decide_matches_the_quiet_scorer_on_every_run():
    d = build(unquiet_seq={2, 7}, unsound={5})
    for r in d["rows"]:
        x = q.per_run(r, 150000.0, [])
        dec = wrapper.decide(wrapper.quiet_view(r), 150000.0)
        assert (dec["sound"], dec["quiet"]) == (x["sound"], x["quiet"])
        assert dec["void"] is (x["sound"] and not x["quiet"])


def with_latency(r, ns):
    r = copy.deepcopy(r)
    for m in ("rtt", "response_time"):
        for k in list(r["loadgen"][m]):
            r["loadgen"][m][k] = ns
    r["loadgen"]["max_behind_schedule_ns"] = ns
    return r


# -- the wrapper's loop, with run_once faked --


class Done:
    def __init__(self, out):
        self.stdout = out


def fake_git(monkeypatch):
    def run(cmd, **_):
        if cmd[:2] == ["git", "rev-parse"]:
            return Done("0" * 40 + "\n")
        if cmd[:2] == ["git", "status"]:
            return Done("")
        return Done("4\n")

    monkeypatch.setattr(runner.subprocess, "run", run)
    monkeypatch.setattr(runner.platform, "platform", lambda: "test")


def args(tmp_path, name="w"):
    d = tmp_path / name
    for sub_dir in ("build", "out", "input"):
        (d / sub_dir).mkdir(parents=True)
    inp = d / "input" / "flow_3m_24sym.bin"
    inp.write_bytes(bytes(48 * 24))
    argv = prediction_command()
    argv[argv.index("--build") + 1] = str(d / "build")
    argv[argv.index("--input") + 1] = str(inp)
    argv[argv.index("--out") + 1] = str(d / "out" / "RESULT.json")
    argv[argv.index("--void-log") + 1] = str(d / "out" / "void.jsonl")
    return argv, d


def fake_runs(monkeypatch, d, plan, latency=None, checks=None):
    """run_once returns the 12-27 row for the client and arm, quiet or not by `plan`
    (seq -> "q", "u" or "x" for unsound); `checks(seq)` runs at the start of each call."""
    rows = build()["rows"]
    by = {}
    for r in rows:
        by.setdefault((r["client"], r["arm"]), r)
    calls = []

    def run_once(a, arm, idx, work, client="", extra=()):
        seq = len(calls)
        if checks:
            checks(seq)
        calls.append((client, arm, idx))
        r = copy.deepcopy(by[(client, arm)])
        for k in ("client", "block", "seq", "replaces", "void"):
            r.pop(k, None)
        r["run"] = idx
        kind = plan.get(seq, "q")
        (unquiet if kind in "ux" else quiet)(r)
        if kind == "x":
            r["loadgen"]["errors"] = 1
        if latency is not None:
            r = with_latency(r, latency)
        return r

    monkeypatch.setattr(runner, "run_once", run_once)
    return calls


def run_wrapper(monkeypatch, tmp_path, plan, name="w", latency=None, checks=None):
    fake_git(monkeypatch)
    argv, d = args(tmp_path, name)
    calls = fake_runs(monkeypatch, d, plan, latency, checks)
    assert wrapper.main(argv) == 0
    out = json.loads((d / "out" / "RESULT.json").read_text())
    log = [json.loads(x) for x in (d / "out" / "void.jsonl").read_text().splitlines()]
    return out, log, calls, d


def cells(out):
    return [[r["block"], r["client"], r["arm"]] for r in out["rows"]]


def test_no_void_runs_the_twelve_and_scores(monkeypatch, tmp_path):
    out, log, calls, d = run_wrapper(monkeypatch, tmp_path, {})
    assert cells(out) == q.ORDER and len(log) == 12
    out["input_detail"] = q.input_detail(d / "input" / "flow_3m_24sym.bin")
    out["input_detail"]["sha256"] = q.INPUT_SHA256  # stands in for the 12-17 file
    s = sub.score(out)
    assert s["settings_mismatch"] == [] and s["status"]["1_sound"] == "met"
    assert s["status"]["2_quiet"] == "met"
    assert out["no_index_markers"] == {"build": True, "out": True, "input": True}
    for x in ("build", "out", "input"):
        assert (d / x / wrapper.MARKER).exists()


def test_voids_are_replaced_in_void_order_with_their_cells(monkeypatch, tmp_path):
    out, log, calls, d = run_wrapper(monkeypatch, tmp_path, {2: "u", 7: "u"})
    assert cells(out) == q.ORDER + [q.ORDER[2], q.ORDER[7]]
    assert out["replacements"] == [[2, 12], [7, 13]]
    assert [r["replaces"] for r in out["rows"][12:]] == [2, 7]
    assert [x["void"] for x in log] == [i in (2, 7) for i in range(14)]
    out["input_detail"] = q.input_detail(d / "input" / "flow_3m_24sym.bin")
    assert sub.score(out)["scored_seq"][2] == 12


def test_at_most_three_replacements(monkeypatch, tmp_path):
    out, log, *_ = run_wrapper(monkeypatch, tmp_path, {1: "u", 2: "u", 3: "u", 7: "u"})
    assert len(out["rows"]) == 15 and out["replacements"] == [[1, 12], [2, 13], [3, 14]]
    assert [x["replacement_queued"] for x in log if x["void"]] == [True, True, True, False]


def test_a_void_replacement_queues_another(monkeypatch, tmp_path):
    out, *_ = run_wrapper(monkeypatch, tmp_path, {7: "u", 12: "u"})
    assert out["replacements"] == [[7, 12], [12, 13]]
    assert cells(out)[12] == cells(out)[13] == q.ORDER[7]


def test_an_unsound_run_is_never_replaced(monkeypatch, tmp_path):
    out, log, *_ = run_wrapper(monkeypatch, tmp_path, {7: "x"})
    assert len(out["rows"]) == 12 and out["replacements"] == []
    assert log[7]["sound"] is False and log[7]["void"] is False


def test_the_decision_is_on_disk_before_the_row_and_before_the_next_run(monkeypatch, tmp_path):
    d = tmp_path / "w"
    seen = []

    def checks(seq):
        log = d / "out" / "void.jsonl"
        lines = log.read_text().splitlines() if log.exists() else []
        res = d / "out" / "RESULT.json"
        rows = json.loads(res.read_text())["rows"] if res.exists() else []
        seen.append((seq, len(lines), len(rows)))

    real = wrapper.log_decision

    def spy(path, line):
        res = d / "out" / "RESULT.json"
        rows = json.loads(res.read_text())["rows"] if res.exists() else []
        assert len(rows) == line["seq"]  # this run's row is not written yet
        real(path, line)

    monkeypatch.setattr(wrapper, "log_decision", spy)
    run_wrapper(monkeypatch, tmp_path, {7: "u"}, checks=checks)
    assert seen == [(i, i, i) for i in range(13)]


def test_the_decisions_do_not_depend_on_latency(monkeypatch, tmp_path):
    """Control's condition 1: rows that differ only in latency give the same decisions."""
    plan = {2: "u", 7: "u", 12: "u"}
    _, low, *_ = run_wrapper(monkeypatch, tmp_path, plan, name="low", latency=1)
    _, high, *_ = run_wrapper(monkeypatch, tmp_path, plan, name="high", latency=10**9)
    for x in low + high:
        x.pop("time")
    assert low == high
    assert all(not LATENCY.search(k.split(".")[-1]) for x in low for k in keys(x["fields"]))


def test_one_window_one_log(monkeypatch, tmp_path):
    fake_git(monkeypatch)
    argv, d = args(tmp_path)
    (d / "out" / "void.jsonl").write_text("")
    with pytest.raises(SystemExit):
        wrapper.main(argv)


# -- scripts/m4_3shard.py --indexing-detail: additive --


def test_the_parts_split_exactly_the_indexing_category():
    def alts(p):
        m = re.fullmatch(r"\^\((.*)\)\$", p.pattern)
        return set(m.group(1).split("|"))

    parts = [alts(p) for _, p in runner.INDEXING_PARTS]
    assert parts[0].isdisjoint(parts[1]) and parts[0] | parts[1] == alts(runner.SPOTLIGHT)
    assert runner.PART_NAMES == ("file_indexing", "app_content")


class Clock:
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s


class FakeProc:
    def __init__(self, pid, clock=None, json_path=None):
        self.pid, self.clock, self.returncode = pid, clock, None
        self.stdout = io.StringIO("loadgen output")
        if json_path is not None:
            Path(json_path).write_text(json.dumps({"achieved_rate": 150000.0}))

    def poll(self):
        if self.clock is not None and self.clock.t >= 3.0:
            self.returncode = 0
        return self.returncode

    def send_signal(self, _sig):
        pass

    def wait(self, timeout=None):
        return 0

    def kill(self):
        pass


ME, PARENT = os.getpid(), os.getppid()
SHARDS, LOADGEN, PUBLIC = [101, 102, 103], 200, {8790: [300], 8000: [301]}


def fake_harness(monkeypatch, tmp_path, detail):
    clock = Clock()
    shard_pids, ports = iter(SHARDS), iter(range(41000, 41100))

    def popen(argv, **_):
        if argv[0].endswith("exchange_server"):
            return FakeProc(next(shard_pids))
        return FakeProc(LOADGEN, clock, argv[argv.index("--json") + 1])

    def all_cpu():
        t = clock.t
        procs = runner.CpuSample({p: (ME, "other", 1.0 * t) for p in SHARDS})
        procs[LOADGEN] = (ME, "other", 2.0 * t)
        procs.update({v[0]: (1, "other", 0.05 * t) for v in PUBLIC.values()})
        procs[ME] = (PARENT, "python", 0.5 * t)
        procs[400] = (ME, "other", 0.3 * t)
        procs[500] = (1, "browser", 0.2 * t)
        procs[700] = (1, "spotlight", 0.1 * t)
        procs[701] = (1, "spotlight", 0.3 * t if t < 2 else 0.6 + 0.9 * (t - 2))
        procs.parts = {700: "file_indexing", 701: "app_content"}
        return procs

    monkeypatch.setattr(runner, "time", type("T", (), {"monotonic": clock.monotonic,
                                                       "sleep": clock.sleep})())  # fmt: skip
    monkeypatch.setattr(runner.subprocess, "Popen", popen)
    monkeypatch.setattr(runner, "free_port", lambda: next(ports))
    monkeypatch.setattr(runner, "wait_port", lambda port, proc: None)
    monkeypatch.setattr(runner, "listening", lambda port: PUBLIC[port])
    monkeypatch.setattr(runner, "machine", lambda ours: {"power": "Now drawing from 'AC Power'"})
    asked = []

    def proc_cpu(pids):
        asked.append(list(pids))
        return {p: 0.25 * clock.t for p in pids}

    monkeypatch.setattr(runner, "proc_cpu", proc_cpu)
    monkeypatch.setattr(runner, "thread_cpu", lambda pid: [])
    monkeypatch.setattr(runner, "all_cpu", all_cpu)
    a = type("A", (), {"build": tmp_path, "input": tmp_path / "in.bin", "symbols": 24,
                       "cool_down": False, "gate": 0.5, "gate_cap_s": 600.0, "mode": "stream",
                       "rate": 150000.0, "warmup": 30000, "loadgen_args": [],
                       "indexing_detail": detail, "t_start": -10.0})()  # fmt: skip
    a.asked = asked
    return a


NEW = ("indexing", "sampler")


def test_old_fields_are_byte_equal_with_and_without_the_detail(monkeypatch, tmp_path):
    rows = {}
    for detail in (False, True):
        work = tmp_path / str(detail)
        work.mkdir()
        a = fake_harness(monkeypatch, work, detail)
        rows[detail] = runner.run_once(a, "echo", 0, work, "cb1conn", ())
        # without the detail, the harness asks ps for exactly what it asked before
        assert (ME in sum(a.asked, [])) is detail
    off, on = rows[False], rows[True]
    assert not set(NEW) & set(off) and set(NEW) <= set(on)
    old = {k: v for k, v in on.items() if k not in NEW}
    assert json.dumps(old, indent=1) == json.dumps(off, indent=1)


def test_the_detail_record(monkeypatch, tmp_path):
    a = fake_harness(monkeypatch, tmp_path, True)
    row = runner.run_once(a, "echo", 0, tmp_path, "cb1conn", ())
    ind = row["indexing"]
    # 0.1 + 0.3 core for 2 s, then 0.1 + 0.9 for 1 s, over 3 s
    assert ind["parts_cores"] == {"file_indexing": 0.1, "app_content": 0.5}
    assert round(sum(ind["parts_cores"].values()), 3) == row["spotlight"]["cores"]
    assert ind["series_fields"] == runner.SERIES_FIELDS
    assert ind["series"] == [
        [11.0, 1.0, 0.4, 0.1, 0.3, 0.6],
        [12.0, 1.0, 0.4, 0.1, 0.3, 0.6],
        [13.0, 1.0, 1.0, 0.1, 0.9, 1.2],
    ]
    assert ind["loadgen_start_s"] == 10.0
    assert row["sampler"] == {"harness_cores": 0.25, "ps_children_cores": 0.0, "ps_calls": 0}


def first_name(pattern) -> str:
    """A process name the pattern matches, taken from the pattern itself (no name is
    written in this file)."""
    m = re.fullmatch(r"\^\((.*)\)\$", pattern.pattern)
    return sorted(x for x in m.group(1).split("|") if x.isalnum() or "_" in x)[0]


def test_all_cpu_marks_parts_and_still_compares_as_before(monkeypatch):
    f, c = (first_name(p) for _, p in runner.INDEXING_PARTS)
    out_ps = (
        "    1     0   0:03.50 /sbin/a\n"
        f"  212     1 2:00:01.00 /System/x/{f}\n"
        f"  213     1   0:01.00 /System/x/{c}\n"
    )
    monkeypatch.setattr(runner.subprocess, "run", lambda cmd, **_: Done(out_ps))
    calls = runner.SAMPLER[1]
    got = runner.all_cpu()
    assert got == {1: (0, "other", 3.5), 212: (1, "spotlight", 7201.0),
                   213: (1, "spotlight", 1.0)}  # fmt: skip
    assert got.parts == {212: "file_indexing", 213: "app_content"}
    assert runner.SAMPLER[1] == calls + 1


# -- Verifier 4, round 1: the undecided reading is over the bound; the void log is fsynced --


def test_a_void_run_at_exactly_983040_ns_is_listed_over_the_bound():
    """983,040 ns straddles 1 ms (undecided, not met), so the frozen wording rule counts it
    as over the bound. Seq 9 (block 2 cb1conn echo) read response p99 983,040 ns and RTT
    p99 720,896 ns on 12-27."""
    out = sub.score(build(unquiet_seq={9}, reps=(9,)))
    (v,) = out["voided_runs"]
    assert (v["seq"], v["response_p99_ns"], v["response_p99_reading"]) == (9, 983_040, "undecided")
    assert (v["rtt_p99_ns"], v["rtt_p99_reading"]) == (720_896, "under")
    assert out["voided_over_bound"] == [[9, "cb1conn", "echo", "response_p99"]]


def test_the_void_log_is_fsynced_before_the_row_is_written(monkeypatch, tmp_path):
    d = tmp_path / "w"
    log, res = d / "out" / "void.jsonl", d / "out" / "RESULT.json"
    synced = []
    real_fsync = wrapper.os.fsync

    def fsync(fd):
        st = os.fstat(fd)
        assert (st.st_dev, st.st_ino) == (log.stat().st_dev, log.stat().st_ino)
        rows = json.loads(res.read_text())["rows"] if res.exists() else []
        assert len(rows) == len(synced)  # the row of this decision is not written yet
        real_fsync(fd)
        synced.append(len(log.read_text().splitlines()))

    monkeypatch.setattr(wrapper.os, "fsync", fsync)
    out, logged, *_ = run_wrapper(monkeypatch, tmp_path, {7: "u"})
    assert len(out["rows"]) == len(logged) == 13
    assert synced == list(range(1, 14))  # one fsync per decision, after its line


# -- The scored window, 2026-12-29: the record, the void log, the outcome and the README --


RECORD_1229 = REPO / "bench" / "results" / "m4-3shard-grpc-submsec-20261229.json"
VOID_LOG_1229 = REPO / "bench" / "results" / "m4-3shard-grpc-submsec-void-20261229.jsonl"
VERDICT = (
    "Not met with the sleep-paced client on runs the frozen quiet rule kept: RTT p99 688.1 to "
    "917.5 µs is under 1 ms, but response p99 from the intended send is 0.85 to 1.11 ms"
)
VOIDED = (
    "1 run voided as unquiet and replaced under the frozen rule, a rule new to this attempt: "
    "the spinning client's engine run in block 1, response p99 2,228,224 ns and RTT p99 "
    "1,245,184 ns, both over the bound"
)


def test_the_scored_window_is_not_met_on_the_primary_and_quotes_its_figures():
    d = json.loads(RECORD_1229.read_text())
    s = sub.score(d)
    assert s == d["scored"]  # check: the committed verdict is the scorer's
    assert d["commit"] == "fda54ec94cb5d15894dc70e060577caeb2bdead3" and not d["source_dirty"]
    assert s["status"] == {
        "1_sound": "met", "2_quiet": "met", "3_fair": "met",
        "4_cb1sleep_engine_response_p99_under_1ms_every_run": "not met",
        "4b_cb1sleep_engine_rtt_p99_under_1ms_every_run": "met",
        "5_cb1sleep_echo_response_p99_under_1ms_every_run": "met",
        "6_cb1sleep_fewer_loadgen_cores_every_block_and_arm": "met",
    }  # fmt: skip
    assert s["replacement"]["pairs"] == [[7, 12]] and not s["replacement"]["bound_ran_out"]
    assert s["scored_seq"] == [0, 1, 2, 3, 4, 5, 6, 12, 8, 9, 10, 11]

    def p99s(client, arm):
        rs = [r for r in s["runs"] if r["client"] == client and r["arm"] == arm]
        assert [r["block"] for r in rs] == [0, 1, 2]
        return [r["response_p99_ns"] for r in rs], [r["rtt_p99_ns"] for r in rs]

    resp, rtt = p99s("cb1sleep", "engine")
    assert resp == [851_968, 983_040, 1_114_112]
    assert [q.reading(x) for x in resp] == ["under", "undecided", "over"]
    assert rtt == [688_128, 786_432, 917_504]
    assert [q.reading(x) for x in rtt] == ["under"] * 3
    resp, rtt = p99s("cb1sleep", "echo")
    assert resp == [688_128, 688_128, 950_272] and rtt == [557_056, 557_056, 720_896]
    assert [q.reading(x) for x in resp] == ["under"] * 3
    # the reference client against the same bound, scored set (block 1 is the replacement)
    resp, rtt = p99s("cb1conn", "engine")
    assert resp == [3_276_800, 1_966_080, 1_769_472] and rtt == [1_507_328, 1_245_184, 1_114_112]
    assert {q.reading(x) for x in resp + rtt} == {"over"}
    resp, rtt = p99s("cb1conn", "echo")
    assert resp == [1_572_864, 1_114_112, 1_179_648] and rtt == [917_504, 753_664, 786_432]
    assert {q.reading(x) for x in resp} == {"over"} and {q.reading(x) for x in rtt} == {"under"}
    # the void run, published beside the scored set
    (v,) = s["voided_runs"]
    assert (v["seq"], v["block"], v["client"], v["arm"]) == (7, 1, "cb1conn", "engine")
    assert (v["response_p99_ns"], v["rtt_p99_ns"]) == (2_228_224, 1_245_184)
    assert s["voided_over_bound"] == [[7, "cb1conn", "engine", "response_p99"],
                                      [7, "cb1conn", "engine", "rtt_p99"]]  # fmt: skip
    assert v["decision"]["fields"]["indexing_cores"] == 0.347
    ratios = s["cb1sleep_over_cb1conn"]
    cores = [x for arm in ("engine", "echo") for x in ratios[arm]["loadgen_cores"]]
    assert (min(cores), max(cores)) == (0.7292, 0.7763)  # README: 0.73 to 0.78


def test_the_void_log_holds_every_decision_the_record_does():
    d = json.loads(RECORD_1229.read_text())
    lines = [json.loads(x) for x in VOID_LOG_1229.read_text().splitlines()]
    assert len(lines) == len(d["rows"]) == 13
    for line, row in zip(lines, d["rows"], strict=True):
        assert line["seq"] == row["seq"] and line["replaces"] == row["replaces"]
        assert {k: line[k] for k in ("sound", "quiet", "void", "fields")} == row["decision"]
    assert [x["seq"] for x in lines if x["void"]] == [7]
    assert lines[12]["replaces"] == 7 and lines[7]["replacement_queued"]


def test_the_outcome_and_the_readme_use_the_frozen_wording():
    pred = " ".join((REPO / sub.PREDICTION).read_text().split())
    assert pred.count(VERDICT) == 1 and pred.count(VOIDED) == 1
    text = " ".join((REPO / "README.md").read_text().split())
    assert text.count(VERDICT) == 2  # the row and the bullet
    assert text.count("1 run voided as unquiet and replaced under the frozen rule") == 2
    void_figures = (
        "engine run in block 1, response p99 2.36 ms and RTT p99 1.32 ms (bucket upper edges), "
        "both over the bound."
    )
    assert text.count(void_figures) == 1  # the bullet, at the row's upper edges
    # the row prints our latencies at bucket upper edges (ruling 12-30)
    assert (
        text.count(
            "engine run in block 1, response p99 2.36 ms and RTT p99 1.32 ms, both over the bound"
        )
        == 1
    )
    reference = (
        "The spinning client's kept engine runs read response p99 1.84 to 3.41 ms and RTT p99 "
        "1.18 to 1.58 ms (bucket upper edges), all over the bound."
    )
    assert text.count(reference) == 1
    assert (
        text.count(
            "kept engine runs read response p99 1.84 to 3.41 ms "
            "and RTT p99 1.18 to 1.58 ms, all over"
        )
        == 1
    )
    assert "983.1 µs (undecided: 983,040 ns straddles 1 ms) and 1.12 ms (over)" in text
