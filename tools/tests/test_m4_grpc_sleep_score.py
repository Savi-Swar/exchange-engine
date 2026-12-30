"""scripts/m4_grpc_sleep_score.py (bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md):
one edge per bound, the fairness void rule, claims 4 to 6 need claims 1 to 3, the primary
claim reads response time (from the intended send), and the #3 design is reused unchanged."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str, where: str = "scripts"):
    spec = importlib.util.spec_from_file_location(name, REPO / where / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


ss = load("m4_grpc_sleep_score")
t3 = load("test_m4_grpc_quiet_score", "tools/tests")  # its row()/result() build the #3 shape

# the expected shape: every claim holds
SLEEP = {"rtt": 786_432, "resp": 917_504, "cores": 3.1}
CONN = {"rtt": 1_114_112, "resp": 1_966_080, "cores": 4.0}
K4, K4B, K5, K6 = (
    "4_cb1sleep_engine_response_p99_under_1ms_every_run",
    "4b_cb1sleep_engine_rtt_p99_under_1ms_every_run",
    "5_cb1sleep_echo_response_p99_under_1ms_every_run",
    "6_cb1sleep_fewer_loadgen_cores_every_block_and_arm",
)


def result(figs=None, over=None):
    """figs maps (block, client, arm) -> {rtt, resp, cores}; over -> #3 row kwargs."""
    d = t3.result(over)
    for r in d["rows"]:
        f = {**(SLEEP if r["client"] == "cb1sleep" else CONN)}
        f.update((figs or {}).get((r["block"], r["client"], r["arm"]), {}))
        if r.get("loadgen"):
            r["loadgen"]["rtt"]["p99_ns"] = f["rtt"]
            r["loadgen"]["response_time"]["p99_ns"] = f["resp"]
            if "behind" in f:
                r["loadgen"]["max_behind_schedule_ns"] = f["behind"]
        r["loadgen_cores"] = f["cores"]
    return d


def score(figs=None, over=None):
    return ss.score(result(figs, over))


def claims(figs=None, over=None):
    return score(figs, over)["claims"]


def test_every_claim_holds_on_the_expected_shape():
    s = score()
    assert all(s["claims"].values()), s["claims"]
    assert set(s["status"].values()) == {"met"}


def test_the_design_is_the_3_run_unchanged():
    assert ss.q.PREDICTION == "bench/predictions/2026-12-24-m4-grpc-quiet.md"
    assert ss.PREDICTION == "bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md"
    assert (ss.PRIMARY, ss.REFERENCE) == ("cb1sleep", "cb1conn")
    assert ss.MET_MAX_NS == 950_272 and ss.SOUND_SHARE == 0.99
    assert score()["settings_mismatch"] == []


@pytest.mark.parametrize("block", [0, 1, 2])
def test_claim_4_reads_response_time_at_the_bucket_edge(block):
    k = (block, "cb1sleep", "engine")
    assert claims({k: {"resp": 950_272}})[K4] is True
    assert claims({k: {"resp": 983_040}})[K4] is False  # straddles 1 ms: not met
    # RTT under the bound does not make claim 4: the late wakes are in response time
    c = claims({k: {"rtt": 786_432, "resp": 983_040}})
    assert (c[K4], c[K4B]) == (False, True)


@pytest.mark.parametrize("block", [0, 1, 2])
def test_claim_4b_reads_rtt(block):
    k = (block, "cb1sleep", "engine")
    assert claims({k: {"rtt": 950_272}})[K4B] is True
    c = claims({k: {"rtt": 983_040}})
    assert (c[K4B], c[K4]) == (False, True)


@pytest.mark.parametrize("block", [0, 1, 2])
def test_claim_5_reads_echo_response_time(block):
    k = (block, "cb1sleep", "echo")
    assert claims({k: {"resp": 950_272}})[K5] is True
    c = claims({k: {"resp": 983_040, "rtt": 557_056}})
    assert (c[K5], c[K4]) == (False, True)


def test_the_reference_client_is_in_no_bound():
    # cb1conn over 1 ms on both measures leaves claims 4, 4b and 5 alone
    big = {"rtt": 2_097_152, "resp": 4_194_304}
    figs = {(b, "cb1conn", a): big for b in range(3) for a in ("engine", "echo")}
    assert all(claims(figs).values())


@pytest.mark.parametrize("arm", ["engine", "echo"])
@pytest.mark.parametrize("block", [0, 1, 2])
def test_fair_needs_response_at_most_the_reference_in_every_block_and_arm(block, arm):
    ref = CONN["resp"]
    assert claims({(block, "cb1sleep", arm): {"resp": ref}})["3_fair"] is True
    # equal is fair; one bucket over the reference is not
    s = score(
        {(block, "cb1conn", arm): {"resp": 917_504}, (block, "cb1sleep", arm): {"resp": 950_272}}
    )
    assert s["claims"]["3_fair"] is False
    assert s["fair_parts"] == {"rate_kept": True, "response_at_most_reference": False}
    assert {s["status"][k] for k in (K4, K4B, K5, K6)} == {"void (claim 3)"}
    assert not any(s["claims"][k] for k in (K4, K4B, K5, K6))


def test_fair_needs_the_rate_kept_at_exactly_99_percent():
    k = (1, "cb1sleep", "engine")
    assert claims(over={k: {"achieved": 148_500.0}})["3_fair"] is True
    s = score(over={k: {"achieved": 148_499.0}})
    assert s["claims"]["3_fair"] is False and s["claims"]["1_sound"] is False  # also unsound
    assert s["fair_parts"]["rate_kept"] is False
    # the reference client's rate is claim 1's, not claim 3's
    s = score(over={(1, "cb1conn", "engine"): {"achieved": 148_499.0}})
    assert s["fair_parts"]["rate_kept"] is True and s["claims"]["1_sound"] is False


def test_a_missing_response_figure_is_unfair():
    d = result()
    r = next(x for x in d["rows"] if (x["block"], x["client"], x["arm"]) == (2, "cb1sleep", "echo"))
    r["loadgen"]["response_time"]["p99_ns"] = None
    s = ss.score(d)
    assert s["claims"]["3_fair"] is False and not s["claims"][K5]
    d = result()
    r = next(x for x in d["rows"] if (x["block"], x["client"], x["arm"]) == (2, "cb1conn", "echo"))
    r["loadgen"]["response_time"]["p99_ns"] = None
    assert ss.score(d)["claims"]["3_fair"] is False


@pytest.mark.parametrize("arm", ["engine", "echo"])
@pytest.mark.parametrize("block", [0, 1, 2])
def test_claim_6_fewer_loadgen_cores_in_every_block_and_arm(block, arm):
    assert claims({(block, "cb1sleep", arm): {"cores": 3.999}})[K6] is True
    assert claims({(block, "cb1sleep", arm): {"cores": 4.0}})[K6] is False  # equal is not fewer
    assert claims({(block, "cb1sleep", arm): {"cores": None}})[K6] is False
    assert claims({(block, "cb1conn", arm): {"cores": None}})[K6] is False


def test_claim_6_has_no_rtt_median_half():
    # cb1sleep's RTT above cb1conn's in every run: recorded, not in claim 6
    figs = {(b, "cb1sleep", a): {"rtt": 917_504} for b in range(3) for a in ("engine", "echo")}
    figs.update({(b, "cb1conn", a): {"rtt": 851_968} for b in range(3) for a in ("engine", "echo")})
    s = score(figs)
    assert s["claims"][K6] is True
    assert (
        s["median_ns"]["cb1sleep"]["engine"]["rtt_p99_ns"]
        > s["median_ns"]["cb1conn"]["engine"]["rtt_p99_ns"]
    )


@pytest.mark.parametrize(
    "over,need",
    [
        ({(1, "cb1conn", "echo"): {"errors": 1}}, "not scored (needs 1)"),
        ({(0, "cb1conn", "engine"): {"spotlight": 0.26}}, "not scored (needs 2)"),
        ({(2, "cb1sleep", "echo"): {"foreign_max": 0.5}}, "not scored (needs 2)"),
    ],  # fmt: skip
)
def test_claims_3_to_6_need_1_and_2(over, need):
    s = score(over=over)
    assert not any(s["claims"][k] for k in ("3_fair", K4, K4B, K5, K6))
    assert {s["status"][k] for k in ("3_fair", K4, K4B, K5, K6)} == {need}


def test_a_failed_run_is_unsound_and_nothing_after_is_scored():
    s = score(over={(1, "cb1sleep", "engine"): {"failed": True}})
    assert s["claims"]["1_sound"] is False and s["failed_runs"]
    assert s["status"][K4] == "not scored (needs 1)"


def test_a_setting_not_the_predictions_fails_claim_1():
    d = result()
    d["clients"]["cb1sleep"] = d["clients"]["cb1sleep"][:-2]  # no --wait sleep
    s = ss.score(d)
    assert "clients" in s["settings_mismatch"] and s["claims"]["1_sound"] is False


def test_a_partial_window_is_not_a_scored_set():
    d = result()
    d["rows"].pop()
    with pytest.raises(SystemExit):
        ss.score(d)


def test_the_input_must_be_the_old_file():
    d = result()
    d["input_detail"]["sha256"] = "0" * 64
    assert ss.score(d)["claims"]["1_sound"] is False


def test_recorded_only_figures():
    s = score({(0, "cb1sleep", "engine"): {"resp": 983_040}})
    assert s["primary_engine_response_readings"] == ["undecided", "under", "under"]
    assert s["primary_engine_rtt_readings"] == ["under"] * 3
    assert s["cb1sleep_over_cb1conn"]["engine"]["loadgen_cores"] == [0.775] * 3
    assert s["max_behind_schedule_ms"]["cb1sleep"]["echo"] == [2.0] * 3


def test_build_then_check_round_trips(tmp_path):
    p, inp = tmp_path / "r.json", tmp_path / "flow_3m_24sym.bin"
    inp.write_bytes(bytes(48 * 24))
    p.write_text(json.dumps(result()))
    assert ss.main(["build", str(p), str(inp)]) == 0
    d = json.loads(p.read_text())
    assert d["scored"]["claims"]["1_sound"] is False  # not the 12-17 input
    assert ss.main(["check", str(p)]) == 0
    d2 = copy.deepcopy(d)
    d2["scored"]["claims"]["3_fair"] = True
    p.write_text(json.dumps(d2))
    assert ss.main(["check", str(p)]) == 1


def test_the_predictions_command_is_the_3_command():
    """The frozen Run blocks of both predictions name the same harness command."""

    def cmd(path):
        text = (REPO / path).read_text()
        block = text.split("```\n", 2)[1]
        return block.split("\npython3 scripts/m4_grpc_")[0]

    assert cmd(ss.PREDICTION) == cmd(ss.q.PREDICTION)
    assert (
        "python3 scripts/m4_grpc_sleep_score.py build RESULT.json"
        in (REPO / ss.PREDICTION).read_text()
    )


# Since the prediction's 2026-12-24 addendum (Verifier 2, round 1)

QUIET_SCORER_SHA256 = "65ea124c6ab5739348b52d3a423ab33a608c6969a7ef4a88e1be4e789a0f0bd2"


def test_the_imported_3_scorer_is_pinned_by_hash():
    """Claims 1 and 2 come from this file at run time: a change to it must show here."""
    b = (REPO / "scripts" / "m4_grpc_quiet_score.py").read_bytes()
    assert hashlib.sha256(b).hexdigest() == QUIET_SCORER_SHA256


def test_a_doubled_cell_stops_both_scorers_as_the_3_scorer_does():
    d = result()
    d["rows"].append(copy.deepcopy(d["rows"][0]))
    assert len(d["rows"]) == 13
    with pytest.raises(SystemExit, match="not a scored set"):
        ss.score(d)
    with pytest.raises(SystemExit, match="not a scored set"):
        ss.q.score(copy.deepcopy(d))


def test_median_ns_keeps_rtt_and_response_apart_and_is_a_median():
    figs = {}
    for b, (rtt, resp) in enumerate([(524_288, 950_272), (557_056, 917_504), (720_896, 655_360)]):
        figs[(b, "cb1sleep", "engine")] = {"rtt": rtt, "resp": resp}
    m = score(figs)["median_ns"]["cb1sleep"]["engine"]
    # medians 557,056 and 917,504; the means would be 600,746.67 and 841,045.33
    assert m == {"rtt_p99_ns": 557_056, "response_p99_ns": 917_504}


def test_max_behind_is_recorded_per_client_and_arm():
    def behind(b, c, a):
        return (1 + b) * 1_000_000 + (a == "echo") * 500_000 + (c == "cb1conn") * 100_000

    clients, arms = ("cb1sleep", "cb1conn"), ("engine", "echo")
    figs = {(b, c, a): {"behind": behind(b, c, a)} for b in range(3) for c in clients for a in arms}
    mb = score(figs)["max_behind_schedule_ms"]
    assert mb["cb1sleep"]["engine"] == [1.0, 2.0, 3.0]
    assert mb["cb1sleep"]["echo"] == [1.5, 2.5, 3.5]
    assert mb["cb1conn"]["engine"] == [1.1, 2.1, 3.1]
    assert mb["cb1conn"]["echo"] == [1.6, 2.6, 3.6]


def test_unquiet_runs_name_each_run_that_failed_the_quiet_record():
    s = score(over={(1, "cb1conn", "engine"): {"spotlight": 0.298},
                    (2, "cb1sleep", "echo"): {"foreign": 1.01}})  # fmt: skip
    assert s["unquiet_runs"] == [[1, "cb1conn", "engine"], [2, "cb1sleep", "echo"]]
    assert score()["unquiet_runs"] == []


U4, U4B, U5, U6 = (
    "4_engine_response_p99_under_1ms_every_run",
    "4b_engine_rtt_p99_under_1ms_every_run",
    "5_echo_response_p99_under_1ms_every_run",
    "6_fewer_loadgen_cores_every_block_and_arm",
)


def test_unvoided_case_sleep_above_spin_and_over_the_bound_reads_not_met():
    k = (0, "cb1sleep", "engine")
    s = score({k: {"resp": 1_114_112}, (0, "cb1conn", "engine"): {"resp": 1_048_576}})
    assert s["status"][K4] == "void (claim 3)" and s["claims"][K4] is False
    u = s["unvoided_reading"]
    assert u[U4] is False and u["held"]["3_fair"] is False
    assert u["readings"]["4_engine_response_p99"][0] == [0, 1_114_112, "over"]


def test_unvoided_case_both_under_with_sleep_one_bucket_higher_reads_met():
    k = (2, "cb1sleep", "engine")
    s = score({k: {"resp": 950_272}, (2, "cb1conn", "engine"): {"resp": 917_504}})
    assert s["status"][K4] == "void (claim 3)" and s["claims"][K4] is False
    u = s["unvoided_reading"]
    assert u[U4] is True and u[U4B] is True and u[U5] is True and u[U6] is True
    assert u["label"].endswith("not the verdict")


def test_the_unvoided_reading_ignores_claims_1_and_2_but_says_which_held():
    s = score(over={(1, "cb1conn", "engine"): {"spotlight": 0.298}})
    assert s["status"][K4] == "not scored (needs 2)"
    u = s["unvoided_reading"]
    assert u["held"] == {"1_sound": True, "2_quiet": False, "3_fair": False}
    assert u[U4] and u[U4B] and u[U5] and u[U6]


@pytest.mark.parametrize("block", [0, 1, 2])
def test_the_unvoided_reading_reads_each_bound_at_its_edge(block):
    def u(figs):
        return score(figs)["unvoided_reading"]

    assert u({(block, "cb1sleep", "engine"): {"resp": 983_040}})[U4] is False
    assert u({(block, "cb1sleep", "engine"): {"rtt": 983_040}})[U4B] is False
    assert u({(block, "cb1sleep", "echo"): {"resp": 983_040}})[U5] is False
    assert u({(block, "cb1sleep", "echo"): {"cores": 4.0}})[U6] is False
    r = u({(block, "cb1sleep", "engine"): {"rtt": 983_040}})["readings"]["4b_engine_rtt_p99"]
    assert r[block] == [block, 983_040, "undecided"]


def test_tails_record_p999_and_max_for_both_clients_in_run_order():
    d = result()
    for i, r in enumerate(d["rows"]):
        for m, base in (("rtt", 1_000), ("response_time", 2_000)):
            r["loadgen"][m]["p999_ns"] = base * 1_000 + i
            r["loadgen"][m]["max_ns"] = base * 10_000 + i
    t = ss.score(d)["tails"]
    assert len(t) == 12
    assert [[x["block"], x["client"], x["arm"]] for x in t] == [
        [r["block"], r["client"], r["arm"]] for r in d["rows"]
    ]
    for i, x in enumerate(t):
        assert (x["rtt_p999_ns"], x["rtt_max_ns"]) == (1_000_000 + i, 10_000_000 + i)
        resp = (x["response_time_p999_ns"], x["response_time_max_ns"])
        assert resp == (2_000_000 + i, 20_000_000 + i)
        want = SLEEP if x["client"] == "cb1sleep" else CONN
        assert (x["rtt_p99_ns"], x["response_time_p99_ns"]) == (want["rtt"], want["resp"])


def test_tonights_record_under_this_scorer_as_the_addendum_quotes_it():
    """bench/results/m4-3shard-grpc-quiet-20261224.json (PR 187): not a result."""
    path = REPO / "bench" / "results" / "m4-3shard-grpc-quiet-20261224.json"
    if not path.exists():
        pytest.skip("the #3 result file is not on this branch")
    s = ss.score(json.loads(path.read_text()))
    assert s["status"]["2_quiet"] == "not met"
    assert s["fair_parts"] == {"rate_kept": True, "response_at_most_reference": True}
    u = s["unvoided_reading"]
    assert [x[1:] for x in u["readings"]["4_engine_response_p99"]] == [
        [1_048_576, "over"], [983_040, "undecided"], [1_114_112, "over"]]  # fmt: skip
    assert (u[U4], u[U4B], u[U5], u[U6]) == (False, True, True, True)


# Round 3 (Verifier 2, round 2)


@pytest.mark.parametrize(
    "over",
    [
        {(1, "cb1sleep", "engine"): {"errors": 3}},  # unanswered requests
        {(0, "cb1conn", "echo"): {"failed": True}},
    ],
)
def test_an_unsound_run_draws_no_plain_reading(over):
    s = score(over=over)
    u = s["unvoided_reading"]
    assert s["claims"]["1_sound"] is False
    assert u["held"]["1_sound"] is False
    assert u["plain_reading"] == "none: from an unsound run, figures as recorded"
    assert u[U4] is None and u[U4B] is None and u[U5] is None and u[U6] is None
    # the figures stay as recorded, with no under/over word
    r = u["readings"]["4_engine_response_p99"]
    assert [x[1] for x in r] == [SLEEP["resp"]] * 3
    assert [x[2] for x in r] == [None] * 3


def test_a_wrong_input_is_unsound_for_the_unvoided_reading_too():
    d = result()
    d["input_detail"]["sha256"] = "0" * 64
    u = ss.score(d)["unvoided_reading"]
    assert u["held"]["1_sound"] is False and u[U4] is None


def test_a_sound_run_draws_the_reading():
    u = score()["unvoided_reading"]
    assert u["held"]["1_sound"] is True and u["plain_reading"] == "drawn"
    assert u[U4] is True


def test_claim_5_readings_come_from_the_echo_arm():
    figs = {(b, "cb1sleep", "echo"): {"resp": 655_360 + b * 32_768} for b in range(3)}
    figs[(1, "cb1sleep", "echo")] = {"resp": 1_048_576}
    r = score(figs)["unvoided_reading"]["readings"]["5_echo_response_p99"]
    assert r == [[0, 655_360, "under"], [1, 1_048_576, "over"], [2, 720_896, "under"]]
    e = score(figs)["unvoided_reading"]["readings"]["4_engine_response_p99"]
    assert [x[1] for x in e] == [SLEEP["resp"]] * 3


def test_check_prints_status_on_the_claims_line_and_the_label_on_the_unvoided_line(
    tmp_path, capsys
):
    p, inp = tmp_path / "r.json", tmp_path / "flow_3m_24sym.bin"
    inp.write_bytes(bytes(48 * 24))
    p.write_text(json.dumps(result()))
    assert ss.main(["build", str(p), str(inp)]) == 0
    capsys.readouterr()
    assert ss.main(["check", str(p)]) == 0
    lines = capsys.readouterr().out.splitlines()
    s = json.loads(p.read_text())["scored"]
    assert lines[0] == f"claims {s['status']}"
    assert lines[1].startswith("median (ns) ")
    assert lines[2].startswith("unvoided reading (the addendum's, not the verdict) {")
    assert "unvoided" not in lines[0] and "4_engine_response" not in lines[0]
    u = {k: v for k, v in s["unvoided_reading"].items() if k[0] in "456"}
    assert lines[2] == f"unvoided reading (the addendum's, not the verdict) {u}"


# The scored run, 2026-12-27: the outcome addendum, its correction and the README quote it


RECORD_1227 = REPO / "bench" / "results" / "m4-3shard-grpc-sleep-20261227.json"
VERDICT_1227 = (
    "Not decided: the Mac was not quiet in 1 of 12 runs "
    "(a system indexing process over its 0.25-core limit)"
)


def test_the_scored_run_is_not_decided_and_quotes_its_figures():
    d = json.loads(RECORD_1227.read_text())
    s = ss.score(d)
    assert s == d["scored"]  # check: the committed verdict is the scorer's
    assert s["status"]["1_sound"] == "met"
    assert s["status"]["2_quiet"] == "not met"
    later = [k for k in s["status"] if k[0] in "3456"]
    assert len(later) == 5
    assert {s["status"][k] for k in later} == {"not scored (needs 2)"}
    assert s["unquiet_runs"] == [[1, "cb1conn", "engine"]]
    assert s["fair_parts"] == {"rate_kept": True, "response_at_most_reference": True}
    u = s["unvoided_reading"]
    assert u["plain_reading"] == "drawn"
    assert [x[1:] for x in u["readings"]["4_engine_response_p99"]] == [
        [819_200, "under"], [851_968, "under"], [819_200, "under"]]  # fmt: skip
    assert [x[1:] for x in u["readings"]["4b_engine_rtt_p99"]] == [
        [688_128, "under"], [688_128, "under"], [655_360, "under"]]  # fmt: skip
    assert [x[1:] for x in u["readings"]["5_echo_response_p99"]] == [
        [655_360, "under"], [655_360, "under"], [720_896, "under"]]  # fmt: skip
    assert (u[U4], u[U4B], u[U5], u[U6]) == (True, True, True, True)
    ratios = s["cb1sleep_over_cb1conn"]
    cores = [x for arm in ("engine", "echo") for x in ratios[arm]["loadgen_cores"]]
    assert (min(cores), max(cores)) == (0.7438, 0.7887)  # README: 0.74 to 0.79
    # the reference client's engine runs against the bound (the correction)
    conn = [r for r in s["runs"] if r["client"] == "cb1conn" and r["arm"] == "engine"]
    assert [r["block"] for r in conn] == [0, 1, 2]
    resp = [r["response_p99_ns"] for r in conn]
    assert resp == [1_703_936, 1_835_008, 1_572_864]
    assert [ss.q.reading(x) for x in resp] == ["over", "over", "over"]
    assert [r["rtt_p99_ns"] for r in conn] == [1_048_576, 1_048_576, 983_040]
    assert [r["rtt_p99_reading"] for r in conn] == ["over", "over", "undecided"]


def test_the_readme_gives_the_scored_runs_verdict_and_readings():
    text = " ".join((REPO / "README.md").read_text().split())
    assert text.count(VERDICT_1227) == 2  # the row and the bullet
    row = (
        "over the bound in 3 of 3 (1.77, 1.91 and 1.64 ms) and RTT p99 over, over and "
        "undecided (1.12, 1.12 and 1.02 ms; the bucket from 983,040 ns straddles 1 ms)"
    )
    # the row and the bullet, both at bucket upper edges (ruling 12-30; the bullet reads
    # the headline's edge since the body-equals-headline change)
    assert text.count(row) == 2
    assert "lower edges" not in text[text.index(row) : text.index(row) + 400]
    assert (
        "engine response p99 was under the 950,272 ns bound in 3 of 3 runs, 852.0, 884.8 and "
        "852.0 µs, and its RTT p99 720.9, 720.9 and 688.2 µs (bucket upper edges);"
    ) in text
