"""bench/predictions/2026-12-25-multihost-connect-first.md: scripts/multihost_connect_score.py
(one edge per bound, claim 6's three values, claims 2 to 6 need claim 1, the stopping
rule) and the harness parts it reads: multihost_cell's steady-window rule, per-second
sends and lateness, per-Unix-second figures, the clock exchange, the diagnostic rows
(shard trace and samplers there and nowhere else), and the workflow's flags."""

from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import os
import re
import socket
import struct
import subprocess
import sys
import time
import types
from pathlib import Path

import exchange_sdk.ports as sdk_ports
import pytest

from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
LOADGEN = BUILD / "src" / "server" / "loadgen"
needs_build = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


cs = load("multihost_connect_score")
cell = load("multihost_cell")
probe = sys.modules["multihost_probe"]

MS = 1_000_000
S = 1_000_000_000
U0 = 1_766_620_800  # a Unix second: the first send of every row in these fixtures
IDLE100 = {"n": 100, "p50_ms": 37.0, "p99_ms": 38.0, "max_ms": 38.0}
PROBE = {"sent": 3000, "received": 3000, "settle_s": 0.5, "rtt": {"p99_ns": 37_500_000}}
WHOLE = 13  # 2,000,000 / 150,000 = 13.3 s: seconds 0..12 whole


def sends(over=None):
    over = over or {}
    return [{"second": k, "sends": over.get(k, 150_000), "max_late_ns": 1 * MS}
            for k in range(WHOLE + 1)]  # fmt: skip


def row(block, arm, *, p99=41.0, steady=39.0, first=40.0, c_run=38.0, c_steady=38.0,
        c_first=38.5, diag=False, spikes=None, **kw):  # fmt: skip
    """One remote row. Diagnostic rows carry per-Unix-second figures: orders at 39 ms
    and the probe at 38 ms in every second, residence 40 us, except `spikes`
    {unix_s: (order_ms, probe_ms)}."""
    r = {
        "block": block,
        "where": kw.get("where", "remote"),
        "arm": arm,
        "rc": kw.get("rc", 0),
        "loadgen": {
            "errors": kw.get("errors", 0),
            "achieved_rate": kw.get("achieved", 148_790.0),
            "messages": 2_000_000,
            "rtt": {"p99_ns": 41_943_040, "count": 1_970_000},
            "connect_ns": kw.get("connect_ns", 1_100_000_000),
            "max_behind_schedule_ns": kw.get("behind", int(12 * MS)),
        },
        "logs_replay_identical": kw.get("replay", [True] * 3) if arm == "engine" else None,
        "tunnel_before": dict(IDLE100),
        "tunnel_after": dict(IDLE100),
        "probe_idle_before": dict(PROBE),
        "probe_idle_after": dict(PROBE),
        "trace": {
            "histogram_count_agrees": kw.get("count_agrees", True),
            "histogram_bucket_agrees": {"p99": True},
            "rtt": {"p99_ns": int(p99 * MS)},
            "steady_rtt": {"p99_ns": int(steady * MS)} if steady is not None else {"count": 0},
            "first_rtt": {"p99_ns": int(first * MS)},
            "steady_from_s_effective": kw.get("k", 2),
            "late_limit_ms": 50.0,
            "whole_seconds": WHOLE,
            "sends_per_second": sends(kw.get("sends")),
        },
        "probe_concurrent": {
            "probe": {"sent": 14000, "received": 14000},
            "covers_run": kw.get("covers", True),
            "run": {"p99_ns": int(c_run * MS)},
            "steady": {"p99_ns": int(c_steady * MS)},
            "first": {"p99_ns": int(c_first * MS), "count": kw.get("first_count", 2000)},
        },
    }
    if diag:
        r["diag"] = True
        spikes = spikes or {}
        secs = range(U0, U0 + WHOLE + 1)
        tr, pc = r["trace"], r["probe_concurrent"]
        tr["t0_unix_ns"] = U0 * S
        tr["last_send_unix_ns"] = (U0 + WHOLE) * S + S // 3
        tr["per_unix_second"] = [
            {"unix_s": u, "p99_ns": int(spikes.get(u, (39.0, 38.0))[0] * MS), "count": 150_000}
            for u in secs
        ]
        pc["per_unix_second"] = [
            {"unix_s": u, "p99_ns": int(spikes.get(u, (39.0, 38.0))[1] * MS),
             "count": kw.get("probe_counts", {}).get(u, 1000)}
            for u in secs
        ]  # fmt: skip
        res = kw.get("res", {})
        r["residence"] = {
            "shards": 3,
            "dropped": kw.get("dropped", 0),
            "per_shard": [{"requests": 700_000}, {"requests": 650_000}, {"requests": 650_000}],
            "residence": {"p99_ns": 40_000},
            "per_second": [
                {"unix_s": u, "p99_ns": int(res.get(u, 0.04) * MS)}
                for u in range(U0 - 1, U0 + WHOLE + 2)
                if u not in kw.get("res_missing", ())
            ],
        }
        r["path_client"] = {"rc": 0, "per_second": []}
        r["path_shards"] = {"rc": 0, "per_second": []}
    return r


def result(over=None, diag_over=None, clock=None):
    over, diag_over = over or {}, diag_over or {}
    rows = [row(b, a, **over.get((b, a), {})) for b, _, a in cell.remote_order(3)]
    rows += [row(b, a, diag=True, **diag_over.get((b, a), {})) for b, _, a in cell.remote_order(2)]
    return {
        "role": "client",
        "run_id": "2000",
        "rate": 150000,
        "warmup": 30000,
        "input": "flow_2m_24sym.bin",
        "input_detail": {"bytes": 96_000_000, "sha256": cs.INPUT_SHA256},
        "instrument": {
            "rows": "remote",
            "trace": True,
            "steady_from_s": 2.0,
            "probe_hz": 1000,
            "steady_late_ms": 50.0,
            "diag_blocks": 2,
        },  # fmt: skip
        "rows": rows,
        "clock_offset": clock
        or {
            "before": {"offset_ns": 3 * MS, "bound_ns": 20 * MS, "n": 5},
            "after": {"offset_ns": -2 * MS, "bound_ns": 21 * MS, "n": 5},
        },  # fmt: skip
        "tunnel": {"nat": {"mode": "both"}},
        "client_machine": {"cloud": "azure", "region": "westus3", "cpu_model": "x"},
        "shard_machine": {"cloud": "azure", "region": "eastus", "cpu_model": "y"},
    }


SPIKE = {(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}}}


def score(over=None, diag_over=None, clock=None):
    return cs.score(result(over, diag_over, clock))


def claims(over=None, diag_over=None, clock=None):
    return score(over, diag_over, clock)["claims"]


N = cs.NAMES

# ---------------------------------------------------------------- claims 1 to 5


def test_every_claim_holds_on_the_expected_shape_with_one_spike_outside_the_shard():
    s = score(diag_over=SPIKE)
    assert s["claims"] == dict.fromkeys(N, True)
    assert s["claim6"]["reason"] == "held"
    assert [x["unix_s"] for x in s["claim6"]["spikes"]] == [U0 + 5]
    assert s["claim6"]["spikes"][0]["residence_p99_ms"] == [0.04, 0.04, 0.04]
    # steady seconds: U0 + 2 .. U0 + 12 (whole and inside [t0 + 2 s, last send]), 4 rows
    assert s["claim6"]["steady_seconds"] == 4 * 11 and s["claim6"]["unresolved_seconds"] == 0


@pytest.mark.parametrize(("key", "field"), [
    ("b1_idle100", "p99"), ("b2_concurrent", "p99"), ("b3_steady", "steady")])  # fmt: skip
def test_b_edges(key, field):
    idx = {"b1_idle100": 1, "b2_concurrent": 2, "b3_steady": 3}[key]
    base = {"b1_idle100": 38.0, "b2_concurrent": 38.0, "b3_steady": 38.0}[key]
    on = claims({(1, "echo"): {field: base + 5.0}})
    off = claims({(1, "echo"): {field: base + 5.000001}})
    assert on[N[idx]] is True and off[N[idx]] is False


def test_b1_reads_the_larger_100_ping_p99():
    r = result({(0, "engine"): {"p99": 44.0}})
    r["rows"][0]["tunnel_after"]["p99_ms"] = 39.0
    assert cs.score(r)["claims"][N[1]] is True  # 44 - 39 = 5
    r["rows"][0]["tunnel_after"]["p99_ms"] = 38.999
    assert cs.score(r)["claims"][N[1]] is False


def test_b3_reads_the_probe_s_steady_p99_not_its_run_p99():
    c = claims({(0, "engine"): {"steady": 45.0, "c_steady": 40.0, "c_run": 38.0}})
    assert c[N[3]] is True  # 45 - 40 = 5; against the run p99 it would be 7
    c = claims({(0, "engine"): {"steady": 45.0, "c_steady": 39.0, "c_run": 41.0}})
    assert c[N[3]] is False  # 45 - 39 = 6; against the run p99 it would be 4


def test_a_row_with_no_steady_window_fails_b3_only():
    c = claims({(2, "engine"): {"steady": None, "k": None}})
    assert c[N[0]] is True and c[N[3]] is False and c[N[1]] is True


@pytest.mark.parametrize(("kw", "holds"), [
    ({"behind": 50 * MS}, True), ({"behind": 50 * MS + 1}, False),
    ({"first": 43.5}, True), ({"first": 43.500001}, False),
    ({"first_count": 1900}, True), ({"first_count": 1899}, False),
    ({"sends": {0: 142_500, 12: 157_500}}, True), ({"sends": {0: 142_499}}, False),
    ({"sends": {12: 157_501}}, False), ({"sends": {6: 120_000}}, False),
    ({"sends": {13: 40_000}}, True),  # the last, partial second is not judged
])  # fmt: skip
def test_claim_5_edges(kw, holds):
    c = claims({(1, "engine"): kw})
    assert c[N[4]] is holds and c[N[0]] is True


def test_claim_5_needs_every_whole_second():
    r = result()
    del r["rows"][3]["trace"]["sends_per_second"][7]
    assert cs.score(r)["claims"][N[4]] is False
    r = result()
    r["rows"][3]["trace"]["whole_seconds"] = 0
    assert cs.score(r)["claims"][N[4]] is False


def unsound(mutate) -> bool:
    r = result(diag_over=SPIKE)
    mutate(r)
    c = cs.score(r)["claims"]
    return c[N[0]] is False and not any(c[n] for n in N[1:5]) and c[N[5]] is None


def first_scored(r):
    return r["rows"][0]


@pytest.mark.parametrize("mutate", [
    lambda r: first_scored(r).update(rc=1),
    lambda r: first_scored(r)["loadgen"].update(errors=1),
    lambda r: first_scored(r)["loadgen"].update(achieved_rate=148_499.0),
    lambda r: first_scored(r)["loadgen"].update(messages=1_999_999),
    lambda r: first_scored(r)["loadgen"].pop("messages"),
    lambda r: first_scored(r).update(logs_replay_identical=[True, False, True]),
    lambda r: first_scored(r).update(logs_replay_identical=[True, True]),
    lambda r: first_scored(r)["trace"].update(histogram_count_agrees=False),
    lambda r: first_scored(r)["probe_concurrent"].update(covers_run=False),
    lambda r: first_scored(r)["probe_concurrent"]["probe"].update(received=13999),
    lambda r: first_scored(r)["probe_idle_after"].update(received=2999),
    lambda r: first_scored(r)["probe_idle_before"].update(sent=0, received=0),
    lambda r: first_scored(r)["tunnel_before"].update(n=99),
    lambda r: first_scored(r)["loadgen"].pop("connect_ns"),
    lambda r: first_scored(r)["loadgen"].update(connect_ns=-1),
    lambda r: first_scored(r)["loadgen"].update(connect_ns=0),
    lambda r: first_scored(r).update(probe_idle_before={}),
    lambda r: first_scored(r)["trace"].pop("steady_from_s_effective"),
    lambda r: first_scored(r)["trace"].update(late_limit_ms=100.0),
    lambda r: first_scored(r).update(residence={"shards": 3}),
    lambda r: first_scored(r).update(path_client={"rc": 0}),
    lambda r: first_scored(r).update(path_shards={"rc": 0}),
    lambda r: first_scored(r).update(residence_error="x"),
    lambda r: r["rows"].pop(5),
    lambda r: r["rows"].append(copy.deepcopy(r["rows"][0])),
    lambda r: r["rows"][1].update(block=3),
    lambda r: r["rows"].append({**copy.deepcopy(r["rows"][0]), "where": "local"}),
])  # fmt: skip
def test_soundness_needs_each_check(mutate):
    assert unsound(mutate)


def test_a_probe_of_one_sent_and_back_is_sound():
    r = result()
    r["rows"][0]["probe_idle_after"].update(sent=1, received=1)
    assert cs.score(r)["claims"][N[0]] is True


def test_a_missing_100_ping_p99_fails_b1_and_records_no_reference():
    r = result()
    r["rows"][2]["tunnel_after"].pop("p99_ms")
    s = cs.score(r)
    assert s["claims"][N[0]] is True and s["claims"][N[1]] is False
    assert s["rows"][2]["idle100_p99_ms"] is None and s["rows"][2]["added_ms"]["b1_idle100"] is None


def test_the_reported_send_range_covers_the_whole_seconds():
    s = score({(1, "engine"): {"sends": {0: 142_500, 12: 157_500, 13: 1}}})
    assert s["rows"][3]["sends_whole_seconds"] == [142_500, 157_500]
    r = result()
    r["rows"][3]["trace"]["sends_per_second"][4]["sends"] = None
    assert cs.score(r)["rows"][3]["sends_whole_seconds"] is None


def test_a_run_with_one_whole_second_is_judged_on_it():
    r = result()
    tr = r["rows"][0]["trace"]
    tr["whole_seconds"], tr["sends_per_second"] = 1, [{"second": 0, "sends": 150_000}]
    assert cs.sends_in_band(tr) is True
    tr["sends_per_second"][0]["sends"] = 142_499
    assert cs.sends_in_band(tr) is False


def test_the_99_percent_edge():
    assert claims({(0, "echo"): {"achieved": 148_500.0}})[N[0]] is True
    assert claims({(0, "echo"): {"achieved": 148_499.99}})[N[0]] is False


def test_engine_rows_need_three_replays_and_echo_rows_none():
    assert claims({(0, "echo"): {"replay": [False] * 3}})[N[0]] is True  # echo ignores it


@pytest.mark.parametrize("key", list(cs.CONFIG))
def test_claim_1_needs_the_predicted_configuration(key):
    r = result(diag_over=SPIKE)
    *head, last = key.split(".")
    d = r
    for k in head:
        d = d[k]
    d[last] = "other"
    s = cs.score(r)
    assert s["config_mismatch"] == [key] and s["claims"][N[0]] is False
    d.pop(last)
    assert cs.score(r)["config_mismatch"] == [key]


def test_the_scorer_s_constants_restate_the_prediction():
    """Each bound is written in the prediction as the scorer holds it, so neither can
    move without the other (and this test) changing."""
    text = " ".join((REPO / cs.PREDICTION).read_text().split())
    needles = {
        "behind": f"`max_behind_schedule_ns` is at most {cs.BEHIND_LIMIT_MS:.0f} ms",
        "late rule": f"at most {cs.BEHIND_LIMIT_MS:.0f} ms after its intended time",
        "late flag": f"--steady-late-ms {cs.BEHIND_LIMIT_MS:.0f}",
        "late config": f"`steady_late_ms` {cs.BEHIND_LIMIT_MS:.0f}",
        "diag flag": f"--diag-blocks {len(cs.DIAG_BLOCKS)}",
        "diag config": f"`diag_blocks` {len(cs.DIAG_BLOCKS)}",
        "diag rows": f"the {len(cs.DIAG_BLOCKS) * len(cs.ARMS)} rows (blocks 0 and 1",
        "scored rows": f"the {len(cs.BLOCKS) * len(cs.ARMS)} scored remote rows",
        "residence": f"is under {cs.RESIDENCE_LIMIT_MS:.0f} ms in each of the shard-clock",
        "clock": f"is over {cs.CLOCK_LIMIT_NS // 1_000_000_000} s at either reading",
        "spike": f"by more than {cs.SPIKE_MS:.0f} ms",
        "probe second": f"fewer than {cs.PROBE_SECOND_MIN} samples is unresolved",
        "probe first": f"at least {cs.FIRST_PROBE_MIN:,} probe samples",
        "band": f"number {cs.SENDS_BAND[0]:,} to {cs.SENDS_BAND[1]:,}",
        "added": f"is at most {cs.ADDED_LIMIT_MS:.0f} ms",
        "share": f"at least {cs.SOUND_SHARE:.0%} of {cs.RATE:,}/s",
        "messages": f"all {cs.MESSAGES:,} orders sent",
        "attempts": f"at most {cs.MAX_ATTEMPTS} (the first dispatch and at most "
                    f"{cs.MAX_ATTEMPTS - 1} redispatches)",
        "input": f"`{cs.INPUT_SHA256[:16]}...`",
    }  # fmt: skip
    missing = {k: v for k, v in needles.items() if v not in text}
    assert not missing, missing
    assert (cs.BEHIND_LIMIT_MS, cs.RESIDENCE_LIMIT_MS, cs.CLOCK_LIMIT_NS) == (50.0, 1.0, S)
    assert cs.DIAG_BLOCKS == (0, 1) and cs.SPIKE_MS == 10.0


def test_the_configuration_is_the_prediction_s():
    text = (REPO / cs.PREDICTION).read_text()
    for needle in ("150,000", "30,000", "50 ms", "1,900", "142,500", "157,500", "10 ms",
                   "900", "1 ms", cs.INPUT_SHA256[:16], "--diag-blocks 2",
                   "--steady-late-ms 50"):  # fmt: skip
        assert needle in text, needle
    assert cs.CONFIG["instrument.diag_blocks"] == 2 and cs.BLOCKS == (0, 1, 2)


def test_the_configuration_checks_every_predicted_key():
    """The key set itself is pinned: the parametrized test above runs over whatever
    CONFIG holds, so a dropped key would drop its own check."""
    assert set(cs.CONFIG) == {
        "rate", "warmup", "instrument.rows", "instrument.trace", "instrument.steady_from_s",
        "instrument.probe_hz", "instrument.steady_late_ms", "instrument.diag_blocks", "input",
        "input_detail.bytes", "input_detail.sha256",
    }  # fmt: skip
    assert cs.CONFIG["instrument.steady_late_ms"] == 50.0
    assert cs.CONFIG["input_detail.sha256"] == cs.INPUT_SHA256


def test_only_a_client_result_is_scored():
    with pytest.raises(SystemExit):
        cs.score({**result(), "role": "shards"})
    with pytest.raises(SystemExit):
        cs.score({**result(), "rows": []})


def test_a_run_with_no_tunnel_is_not_measured():
    s = cs.score({"role": "client", "tunnel_error": "OSError: x", "tunnel": {"nat": "y"}})
    assert s["measured"] is False
    assert s["claims"] == {**dict.fromkeys(N[:5], False), N[5]: None}


# ---------------------------------------------------------------- claim 6


def c6(diag_over=None, clock=None, over=None):
    return score(over, diag_over, clock)["claim6"]


def test_no_spike_is_void_not_held():
    x = c6()
    assert x["value"] is None and x["reason"] == "void: no spike was drawn"


def test_the_spike_edge_is_more_than_10_ms_over_the_probe():
    at = c6({(1, "echo"): {"spikes": {U0 + 4: (48.0, 38.0)}}})
    over = c6({(1, "echo"): {"spikes": {U0 + 4: (48.001, 38.0)}}})
    assert at["value"] is None and over["value"] is True


@pytest.mark.parametrize("u", [U0 + 4, U0 + 5, U0 + 6])
def test_residence_is_read_over_the_second_before_and_after(u):
    x = c6({(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}, "res": {u: 1.0}}})
    assert x["value"] is False and x["reason"] == "not held"
    y = c6({(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}, "res": {u: 0.999}}})
    assert y["value"] is True
    z = c6({(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}, "res": {U0 + 3: 5.0}}})
    assert z["value"] is True  # two seconds away: not in the window


def test_a_missing_residence_second_is_not_held():
    x = c6({(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}, "res_missing": (U0 + 6,)}})
    assert x["value"] is False


def test_every_spike_must_be_outside():
    x = c6({(0, "engine"): {"spikes": {U0 + 5: (60.0, 38.0)}},
            (1, "echo"): {"spikes": {U0 + 9: (60.0, 38.0)}, "res": {U0 + 10: 2.0}}})  # fmt: skip
    assert x["value"] is False and len(x["spikes"]) == 2


def test_a_second_the_probe_cannot_resolve_is_not_a_spike():
    kw = {"spikes": {U0 + 5: (60.0, 38.0)}}
    x = c6({(0, "engine"): {**kw, "probe_counts": {U0 + 5: 899}}})
    assert x["value"] is None and x["unresolved_seconds"] == 1
    # listed, as the prediction says, not only counted
    assert x["unresolved"] == [{"block": 0, "arm": "engine", "unix_s": U0 + 5, "probe_count": 899}]
    y = c6({(0, "engine"): {**kw, "probe_counts": {U0 + 5: 900}}})
    assert y["value"] is True and y["unresolved"] == []


@pytest.mark.parametrize(("u", "counted"), [(U0 + 1, False), (U0 + 2, True), (U0 + 12, True),
                                            (U0 + 13, False)])  # fmt: skip
def test_only_whole_seconds_inside_the_steady_window_count(u, counted):
    x = c6({(0, "echo"): {"spikes": {u: (60.0, 38.0)}}})
    assert (x["value"] is True) is counted


def test_the_steady_window_follows_the_rule_s_second():
    x = c6({(0, "echo"): {"spikes": {U0 + 2: (60.0, 38.0)}, "k": 3}})
    assert x["value"] is None  # the window opens at U0 + 3
    y = c6({(0, "echo"): {"spikes": {U0 + 2: (60.0, 38.0)}, "k": None}})
    assert y["value"] is None and y["steady_seconds"] == 33 and y["unresolved_seconds"] == 0


@pytest.mark.parametrize("clock", [
    {"before": {"offset_ns": 990 * MS, "bound_ns": 10 * MS + 1, "n": 5},
     "after": {"offset_ns": 0, "bound_ns": MS, "n": 5}},
    {"before": {"offset_ns": 0, "bound_ns": MS, "n": 5},
     "after": {"offset_ns": -999 * MS, "bound_ns": MS + 1, "n": 5}},
    {"before": {"offset_ns": 0, "bound_ns": MS, "n": 5}},
])  # fmt: skip
def test_clocks_over_1_s_apart_or_unrecorded_void_claim_6(clock):
    x = c6(SPIKE, clock)
    assert x["value"] is None and x["reason"].startswith("void: clock")


def test_a_clock_bound_of_exactly_1_s_is_allowed():
    clock = {"before": {"offset_ns": 990 * MS, "bound_ns": 10 * MS, "n": 5},
             "after": {"offset_ns": 0, "bound_ns": MS, "n": 5}}  # fmt: skip
    assert c6(SPIKE, clock)["value"] is True


def diag_rows(r):
    return [x for x in r["rows"] if x.get("diag")]


@pytest.mark.parametrize("mutate", [
    lambda r: diag_rows(r)[0].update(rc=1),
    lambda r: diag_rows(r)[0]["loadgen"].update(errors=1),
    lambda r: diag_rows(r)[0]["loadgen"].update(achieved_rate=140_000.0),
    lambda r: diag_rows(r)[0]["loadgen"].update(messages=1_999_999),
    lambda r: diag_rows(r)[0].update(logs_replay_identical=[False] * 3),
    lambda r: diag_rows(r)[0]["trace"].update(histogram_count_agrees=False),
    lambda r: diag_rows(r)[0]["probe_concurrent"].update(covers_run=False),
    lambda r: diag_rows(r)[0]["residence"].update(dropped=1),
    lambda r: diag_rows(r)[0]["residence"].update(shards=2),
    lambda r: diag_rows(r)[0]["residence"]["per_shard"][0].update(requests=699_999),
    lambda r: diag_rows(r)[0].pop("residence"),
    lambda r: diag_rows(r)[0]["trace"].pop("per_unix_second"),
    lambda r: diag_rows(r)[0]["probe_concurrent"].pop("per_unix_second"),
    lambda r: diag_rows(r)[0]["trace"].pop("t0_unix_ns"),
    lambda r: r["rows"].remove(diag_rows(r)[3]),
    lambda r: diag_rows(r)[1].update(block=5),
    lambda r: r["rows"].append(copy.deepcopy(diag_rows(r)[0])),
])  # fmt: skip
def test_unsound_diagnostic_rows_void_claim_6_and_nothing_else(mutate):
    r = result(diag_over=SPIKE)
    mutate(r)
    s = cs.score(r)
    assert s["claim6"]["reason"] == "void: diagnostic rows unsound"
    assert s["claims"] == {**dict.fromkeys(N[:5], True), N[5]: None}


def test_a_dry_diagnostic_row_cannot_score_held():
    """A short row (loadgen --count, as a dry run would use) with its own counts
    consistent and a spike drawn: void, never held."""
    r = result(diag_over=SPIKE)
    d = diag_rows(r)[0]
    d["loadgen"]["messages"] = 20_000
    d["residence"]["per_shard"] = [{"requests": 7_000}, {"requests": 7_000}, {"requests": 6_000}]
    s = cs.score(r)
    assert s["claims"][N[5]] is None and s["claim6"]["reason"] == "void: diagnostic rows unsound"


def test_a_shard_entry_with_no_request_count_counts_none():
    r = result(diag_over=SPIKE)
    diag_rows(r)[0]["residence"]["per_shard"] = [{"requests": 1_999_999}, {}]
    assert cs.score(r)["claim6"]["reason"] == "void: diagnostic rows unsound"


def test_a_partial_diagnostic_row_cannot_score_held():
    """Residence from fewer requests than were sent (a shard whose trace stopped early):
    void, never held, even with every recorded second under 1 ms."""
    r = result(diag_over=SPIKE)
    diag_rows(r)[0]["residence"]["per_shard"][2]["requests"] = 600_000
    assert cs.score(r)["claim6"]["reason"] == "void: diagnostic rows unsound"


def test_claim_6_needs_claim_1():
    r = result(diag_over=SPIKE)
    r["rows"][0]["rc"] = 1
    x = cs.score(r)["claim6"]
    assert x["value"] is None and x["reason"] == "void: claim 1 not met"


def test_samplers_are_not_read_by_any_claim():
    r = result(diag_over=SPIKE)
    for x in diag_rows(r):
        x["path_client"] = {"error": "OSError", "rc": 1}
        x.pop("path_shards")
    assert cs.score(r)["claims"] == dict.fromkeys(N, True)


def test_a_local_diagnostic_row_fails_claim_1_first():
    r = result(diag_over=SPIKE)
    diag_rows(r)[0]["where"] = "local"
    s = cs.score(r)
    assert s["claims"][N[0]] is False and s["claim6"]["reason"] == "void: claim 1 not met"


def test_a_last_send_on_a_second_boundary_keeps_that_second():
    r = result(diag_over={(0, "echo"): {"spikes": {U0 + 12: (60.0, 38.0)}}})
    d = next(x for x in diag_rows(r) if (x["block"], x["arm"]) == (0, "echo"))
    d["trace"]["last_send_unix_ns"] = (U0 + 13) * S
    assert cs.score(r)["claim6"]["value"] is True
    d["trace"]["last_send_unix_ns"] = (U0 + 13) * S - 1
    assert cs.score(r)["claim6"]["value"] is None


def test_a_probe_second_with_no_record_or_no_p99_is_unresolved():
    r = result(diag_over=SPIKE)
    d = diag_rows(r)[0]
    d["probe_concurrent"]["per_unix_second"] = [
        x for x in d["probe_concurrent"]["per_unix_second"] if x["unix_s"] != U0 + 5
    ]
    x = cs.score(r)["claim6"]
    assert x["value"] is None and x["unresolved_seconds"] == 1
    assert [(y["unix_s"], y["probe_count"]) for y in x["unresolved"]] == [(U0 + 5, None)]
    r = result(diag_over=SPIKE)
    d = diag_rows(r)[0]
    next(y for y in d["probe_concurrent"]["per_unix_second"] if y["unix_s"] == U0 + 5).pop("p99_ns")
    x = cs.score(r)["claim6"]
    assert x["value"] is None and x["unresolved_seconds"] == 1
    assert [(y["block"], y["arm"], y["unix_s"]) for y in x["unresolved"]] == [
        (d["block"], d["arm"], U0 + 5)]  # fmt: skip


def test_an_order_second_with_no_p99_is_not_a_spike():
    r = result(diag_over=SPIKE)
    d = diag_rows(r)[0]
    next(y for y in d["trace"]["per_unix_second"] if y["unix_s"] == U0 + 5).pop("p99_ns")
    x = cs.score(r)["claim6"]
    assert x["value"] is None and x["unresolved_seconds"] == 0


def test_a_clock_reading_with_no_bound_voids_claim_6():
    clock = {"before": {"offset_ns": 0, "n": 5}, "after": {"offset_ns": 0, "bound_ns": 1, "n": 5}}
    assert c6(SPIKE, clock)["reason"].startswith("void: clock")


def test_the_pair_and_the_ranges_are_reported():
    s = score({(0, "engine"): {"behind": 12_345_678}, (2, "echo"): {"behind": 3_000_001}})
    assert s["pair"]["nat"] == {"mode": "both"}
    assert s["pair"]["shards"]["region"] == "eastus"
    assert s["ranges_ms"]["max_behind"] == [3.0, 12.346]
    assert s["ranges_ms"]["added_b1_idle100"] == [3.0, 3.0]
    r = result()
    for x in r["rows"]:
        x["loadgen"].pop("connect_ns")
    assert cs.score(r)["ranges_ms"]["connect"] is None


@pytest.mark.parametrize("argv", [[], ["build"], ["nope", "x"], ["outcome", "nope", "x"],
                                  ["outcome", "build"], ["check", "a", "b"]])  # fmt: skip
def test_main_prints_usage_and_returns_2_on_bad_arguments(argv, capsys):
    assert cs.main(argv) == 2
    assert "multihost_connect_score.py build RESULT.json" in capsys.readouterr().err


def test_the_script_runs_as_a_command(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(result(diag_over=SPIKE)))
    script = str(REPO / "scripts" / "multihost_connect_score.py")
    b = subprocess.run([sys.executable, "-I", script, "build", str(p)], capture_output=True,
                       text=True)  # fmt: skip
    assert b.returncode == 0 and p.read_text().startswith('{\n "')
    c = subprocess.run([sys.executable, "-I", script, "check", str(p)], capture_output=True,
                       text=True)  # fmt: skip
    assert c.returncode == 0 and "matches" in c.stdout
    q = tmp_path / "a.json"
    q.write_text(json.dumps({"attempts": [{"run_id": 3, "no_tunnel_report": "x"}]}))
    o = subprocess.run([sys.executable, "-I", script, "outcome", "build", str(q)],
                       capture_output=True, text=True)  # fmt: skip
    assert o.returncode == 0 and q.read_text().startswith('{\n "')


def test_build_then_check_round_trips(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(result(diag_over=SPIKE)))
    assert cs.main(["build", str(p)]) == 0
    assert cs.main(["check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["scored"]["claims"][N[5]] = None
    p.write_text(json.dumps(d))
    assert cs.main(["check", str(p)]) == 1


# ---------------------------------------------------------------- the stopping rule


def attempts(tmp_path, entries):
    for e in entries:
        if "result" in e:
            (tmp_path / e["result"]).write_text(json.dumps(e.pop("_doc")))
    p = tmp_path / "attempts.json"
    p.write_text(json.dumps({"attempts": entries}))
    return p


def no_tunnel(run_id):
    return {"role": "client", "run_id": run_id, "tunnel_error": "x", "tunnel": {}, "rows": []}


def test_outcome_the_first_tunnel_up_attempt_is_scored(tmp_path):
    ok = {**result(diag_over=SPIKE), "run_id": "12"}
    p = attempts(tmp_path, [
        {"run_id": 11, "result": "a.json", "_doc": no_tunnel("11")},
        {"run_id": 12, "result": "b.json", "_doc": ok},
    ])  # fmt: skip
    o = cs.outcome(json.loads(p.read_text()), tmp_path)
    assert o["verdict"] == "scored" and o["scored"]["run_id"] == 12
    assert o["scored"]["claims"] == dict.fromkeys(N, True)


def test_outcome_tunnel_up_with_no_result_scores_1_to_5_false_and_6_void(tmp_path):
    p = attempts(tmp_path, [{"run_id": 5, "tunnel_up_no_result": "client died"}])
    o = cs.outcome(json.loads(p.read_text()), tmp_path)
    assert o["scored"]["claims"] == {**dict.fromkeys(N[:5], False), N[5]: None}


@pytest.mark.parametrize("bad", [
    [],
    [{"run_id": i, "no_tunnel_report": "x"} for i in range(5)],
    [{"run_id": 2, "no_tunnel_report": "x"}, {"run_id": 1, "no_tunnel_report": "x"}],
    [{"run_id": 1, "no_tunnel_report": "x"}, {"run_id": 1, "no_tunnel_report": "x"}],
    [{"run_id": 1, "no_tunnel_report": "x", "tunnel_up_no_result": "y"}],
    [{"run_id": 1, "tunnel_up_no_result": "y"}, {"run_id": 2, "no_tunnel_report": "x"}],
])  # fmt: skip
def test_outcome_refuses_a_bad_list(tmp_path, bad):
    with pytest.raises(SystemExit):
        cs.outcome({"attempts": bad}, tmp_path)


def test_outcome_counts_every_attempt(tmp_path):
    entries = [{"run_id": i, "no_tunnel_report": "x"} for i in range(1, 4)]
    assert cs.outcome({"attempts": entries}, tmp_path)["verdict"].startswith("incomplete: 3")
    entries.append({"run_id": 4, "no_tunnel_report": "x"})
    assert cs.outcome({"attempts": entries}, tmp_path)["verdict"] == (
        "not measured: rig unavailable"
    )


def test_outcome_refuses_a_result_from_another_run(tmp_path):
    p = attempts(tmp_path, [{"run_id": 7, "result": "a.json", "_doc": no_tunnel("8")}])
    with pytest.raises(SystemExit):
        cs.outcome(json.loads(p.read_text()), tmp_path)


def test_outcome_build_then_check(tmp_path):
    p = attempts(tmp_path, [{"run_id": 7, "result": "a.json", "_doc": no_tunnel("7")}])
    assert cs.main(["outcome", "build", str(p)]) == 0
    assert cs.main(["outcome", "check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["outcome"]["verdict"] = "scored"
    p.write_text(json.dumps(d))
    assert cs.main(["outcome", "check", str(p)]) == 1


# ---------------------------------------------------------------- the harness


def write_trace(path: Path, recs, warm: int):
    head = struct.pack("<4Q", cell.TRACE_MAGIC, 32, len(recs), warm)
    path.write_bytes(head + b"".join(cell.TRACE_REC.pack(*r) for r in recs))


@pytest.mark.parametrize(("late", "whole", "want"), [
    ({0: 0, 1: 0, 2: 0}, 3, 2),
    ({1: 51 * MS, 2: 0}, 3, 3),
    ({1: 50 * MS, 2: 0}, 3, 2),
    ({1: 99 * MS, 2: 99 * MS, 3: 0}, 5, 4),
    ({1: 99 * MS, 2: 99 * MS}, 3, None),
    ({0: 0, 2: 0}, 4, 3),  # second 1 sent nothing: not on schedule
    ({1: 0}, 1, None),  # the run ends before second 2
])  # fmt: skip
def test_steady_start(late, whole, want):
    assert cell.steady_start(late, 2.0, whole, 50 * MS) == want


def sched(start=10 * S, rate=1000.0):
    return {"start_steady_ns": start, "start_unix_ns": U0 * S + 250_000_000,
            "per_connection_rate": rate, "late_limit_ms": 50.0}  # fmt: skip


def test_trace_summary_with_the_rule_cuts_steady_at_the_first_on_schedule_second(tmp_path):
    """2 connections at 1,000/s each for 4.5 s; connection 0's orders in [1.2, 2.2) s
    go out 60 ms late (over the 50 ms limit): seconds 1 and 2 hold late sends, second
    3 none, so the window opens at t0 + 4 s (k = 2 and 3 look at seconds 1 and 2)."""
    start = 10 * S
    recs = []
    for sym in (0, 1):
        for seq in range(4500):
            due = start + seq * MS
            sent = due + (60 * MS if sym == 0 and 1200 <= seq < 2200 else 0)
            recs.append((sym, 0, seq, sent, sent + 40 * MS + seq))
    p = tmp_path / "t.trace"
    write_trace(p, recs, warm=100)
    out = cell.trace_summary(p, 2.0, None, sched(start))
    assert out["t0_ns"] == start and out["whole_seconds"] == 4
    assert out["steady_from_s_effective"] == 4
    assert out["max_late_ns"] == 60 * MS
    lates = {x["second"]: x["max_late_ns"] for x in out["sends_per_second"]}
    assert lates == {0: 0, 1: 60 * MS, 2: 60 * MS, 3: 0, 4: 0}
    # every send counted, warmup included: seconds by send time, the late ones shifted
    assert sum(x["sends"] for x in out["sends_per_second"]) == 9000
    assert out["sends_per_second"][0]["sends"] == 2000
    # steady = measured orders sent at or after t0 + 4 s; first = before t0 + 2 s
    assert out["steady_rtt"]["count"] == 1000
    # connection 0's sequences 1940..1999 left at 2.000 s or later
    assert out["first_rtt"]["count"] == 2 * 2000 - 200 - 60
    assert out["t0_unix_ns"] == U0 * S + 250_000_000
    us = {x["unix_s"]: x["count"] for x in out["per_unix_second"]}
    assert min(us) == U0 and sum(us.values()) == 9000 - 200
    assert us[U0] == 2 * 750 - 200  # t0 is 0.25 s into the Unix second


def test_trace_summary_without_the_rule_is_unchanged(tmp_path):
    recs = [(0, 0, i, 10 * S + i * 10 * MS, 10 * S + i * 10 * MS + MS) for i in range(500)]
    p = tmp_path / "t.trace"
    write_trace(p, recs, warm=0)
    out = cell.trace_summary(p, 2.0)
    assert "steady_from_s_effective" not in out and "per_unix_second" not in out
    assert out["steady_rtt"]["count"] == 300 and out["first_rtt"]["count"] == 200


def test_no_on_schedule_second_leaves_no_steady_orders(tmp_path):
    start = 10 * S
    recs = [(0, 0, i, start + i * MS + 70 * MS, start + i * MS + 110 * MS) for i in range(3500)]
    p = tmp_path / "t.trace"
    write_trace(p, recs, warm=0)
    out = cell.trace_summary(p, 2.0, None, sched(start))
    assert out["steady_from_s_effective"] is None and out["steady_rtt"] == {"count": 0}
    assert out["first_rtt"]["count"] == 2000


def test_lateness_uses_loadgen_s_intended_time():
    """loadgen's shared client: message i of a connection at start + i * 1e9 / (rate /
    workers), truncated to ns as its int64 cast does (loadgen_main.cpp send_one)."""
    src = (REPO / "src" / "server" / "loadgen_main.cpp").read_text()
    assert "static_cast<double>(slot) * 1e9 / rate))" in src
    assert "per_thread_rate = a.rate > 0 ? a.rate / static_cast<double>(workers)" in src
    assert int(7 * 1e9 / (150000 / 24)) == 7 * 160_000


def test_probe_per_unix_second():
    pr = cell.Prober.__new__(cell.Prober)
    pr.samples = [(t, 30 * MS + t % 7) for t in range(S - 2, 3 * S, MS // 2)]
    out = pr.per_unix_second(S, 3 * S - 1, U0 * S)
    assert [x["unix_s"] for x in out] == [U0 + 1, U0 + 2]
    assert all(x["count"] == 2000 for x in out)


def test_clock_offset_keeps_the_shortest_round_trip(monkeypatch):
    times = iter([0, 40, 100, 110, 200, 260])  # round trips 40, 10, 60 ns
    shard = iter([{"unix_ns": 1000}, {"unix_ns": 2105}, {"unix_ns": 3000}])
    monkeypatch.setattr(cell.time, "time_ns", lambda: next(times))
    sent = []
    monkeypatch.setattr(cell, "send", lambda c, obj: sent.append(obj))
    out = cell.clock_offset(None, shard, n=3)
    assert out == {"offset_ns": 2105 - 105, "bound_ns": 5, "n": 3}
    assert sent == [{"cmd": "clock"}] * 3


class FakeProber(cell.Prober):
    def __init__(self, ip, port, hz):
        self.start_ns = T0 - S
        self.samples = [(k, 38 * MS) for k in range(T0 - S, T0 + 4 * S, MS)]
        self.sent = len(self.samples)

    def stop(self, drain_s=5.0):
        return {"sent": self.sent, "received": len(self.samples)}


class FakeSampler:
    made: list = []

    def __init__(self, work, name, ports, local):
        self.name, self.local = name, local
        FakeSampler.made.append(self)
        self.stopped = False

    def stop(self):
        self.stopped = True
        return {"rc": 0, "per_second": [], "side": "local" if self.local else "remote"}


T0 = 10**12


def fake_client(monkeypatch, tmp_path, diag_blocks=2):
    FakeSampler.made = []
    sent: list[dict] = []
    replies = [{"machine": {"cloud": "azure", "region": "r", "cpu_model": "m"}}]

    def clock_replies():
        return [{"unix_ns": 5}] * 5

    if diag_blocks:
        replies += clock_replies()
    for i in range(6 + 2 * diag_blocks):
        stop = {"load_1m": 0.2, "logs_replay_identical": [True] * 3}
        if i >= 6:
            stop.update(residence={"shards": 3}, path_shards={"rc": 0})
        replies += [{"ok": True, "ports": [1, 2, 3], "load_1m": 0.1}, stop]
    if diag_blocks:
        replies += clock_replies()
    work = tmp_path / "work"
    work.mkdir()

    def fake_loadgen(build, ip, ports, a, js, trace):
        start = T0
        recs = [(s, 0, i, start + i * 4 * MS, start + i * 4 * MS + 40 * MS)
                for s in range(2) for i in range(1000)]  # fmt: skip
        write_trace(trace, recs, warm=10)
        return {"rc": 0, "wall_s": 4.0,
                "loadgen": {"errors": 0, "achieved_rate": 149_000.0, "workers": 2,
                            "start_steady_ns": start, "start_unix_ns": U0 * S,
                            "rtt": {"count": 1980}, "connect_ns": 5}}  # fmt: skip

    monkeypatch.setattr(probe, "connect", lambda *a, **k: None)
    monkeypatch.setattr(cell, "control_channel", lambda *a, **k: None)
    monkeypatch.setattr(cell, "lines", lambda c: iter(replies))
    monkeypatch.setattr(cell, "send", lambda c, obj: sent.append(obj))
    monkeypatch.setattr(cell, "pingpong", lambda ip, port: dict(IDLE100))
    monkeypatch.setattr(cell, "idle_probe", lambda *a: dict(PROBE))
    monkeypatch.setattr(cell, "Prober", FakeProber)
    monkeypatch.setattr(cell, "Sampler", FakeSampler)
    monkeypatch.setattr(cell, "loadgen", fake_loadgen)
    monkeypatch.setattr(cell, "machine", lambda: {"cloud": "azure"})
    monkeypatch.setattr(cell, "time", types.SimpleNamespace(sleep=lambda s: None,
                                                            time_ns=time.time_ns))  # fmt: skip
    inp = tmp_path / "in.bin"
    inp.write_bytes(b"abc")
    a = argparse.Namespace(blocks=3, rows="remote", probe_hz=1000, trace=True,
                           steady_from_s=2.0, idle_probe_s=3, build=tmp_path, rate=500.0,
                           warmup=20, symbols=2, input=inp, out=tmp_path / "c.json",
                           prediction=cs.PREDICTION, steady_late_ms=50.0,
                           diag_blocks=diag_blocks)  # fmt: skip
    d = cell.client_role(a, work, {})
    assert not list(work.glob("*.trace"))
    return d, sent


def test_client_role_runs_the_diagnostic_rows_after_the_scored_ones(monkeypatch, tmp_path):
    d, sent = fake_client(monkeypatch, tmp_path)
    rows = d["rows"]
    assert len(rows) == 10
    assert [r.get("diag", False) for r in rows] == [False] * 6 + [True] * 4
    assert [(r["block"], r["arm"]) for r in rows[6:]] == [
        (0, "engine"), (0, "echo"), (1, "echo"), (1, "engine")]  # fmt: skip
    starts = [m for m in sent if m.get("cmd") == "start"]
    assert [m.get("diag", False) for m in starts] == [False] * 6 + [True] * 4
    assert [m["name"] for m in starts[6:]] == ["diag-engine-0", "diag-echo-0", "diag-echo-1",
                                               "diag-engine-1"]  # fmt: skip
    # client samplers only beside diagnostic rows, each stopped, remote ports
    assert [s.name for s in FakeSampler.made] == [m["name"] for m in starts[6:]]
    assert all(s.stopped and not s.local for s in FakeSampler.made)
    assert all("path_client" not in r and "residence" not in r for r in rows[:6])
    assert all(r["path_client"]["side"] == "remote" and "residence" in r for r in rows[6:])
    # the clock was compared before the first row and after the last
    clocks = [i for i, m in enumerate(sent) if m.get("cmd") == "clock"]
    assert len(clocks) == 10 and clocks[:5] == list(range(5))
    assert sent[-1] == {"cmd": "bye"} and clocks[-1] == len(sent) - 2
    assert set(d["clock_offset"]) == {"before", "after"}
    assert d["instrument"]["diag_blocks"] == 2 and d["instrument"]["steady_late_ms"] == 50.0


def test_client_role_applies_the_rule_and_cuts_the_probe_by_it(monkeypatch, tmp_path):
    d, _ = fake_client(monkeypatch, tmp_path)
    r = d["rows"][0]
    tr, pc = r["trace"], r["probe_concurrent"]
    # 1,000 sends per connection at 250/s: 4 s, on schedule, so the window opens at 2 s
    assert tr["steady_from_s_effective"] == 2 and tr["whole_seconds"] == 3
    assert pc["steady"]["count"] == pc["run"]["count"] - 2000
    assert pc["first"]["count"] == 2000
    assert [x["unix_s"] for x in pc["per_unix_second"]] == [U0, U0 + 1, U0 + 2, U0 + 3]
    assert [x["unix_s"] for x in tr["per_unix_second"]] == [U0, U0 + 1, U0 + 2, U0 + 3]


def test_the_probe_s_steady_window_opens_at_the_rule_s_second(monkeypatch, tmp_path):
    """With the rule's second at 3 (not steady_from_s's 2), the probe's steady window
    opens at t0 + 3 s with the orders'."""
    monkeypatch.setattr(cell, "steady_start", lambda *a: 3)
    d, _ = fake_client(monkeypatch, tmp_path)
    r = d["rows"][0]
    assert r["trace"]["steady_from_s_effective"] == 3
    pc = r["probe_concurrent"]
    assert pc["steady"]["count"] == pc["run"]["count"] - 3000
    assert pc["first"]["count"] == 2000  # the first window stays t0 to t0 + 2 s


def test_without_diagnostic_blocks_there_is_no_clock_exchange(monkeypatch, tmp_path):
    d, sent = fake_client(monkeypatch, tmp_path, diag_blocks=0)
    assert len(d["rows"]) == 6 and "clock_offset" not in d
    assert not [m for m in sent if m.get("cmd") == "clock"]


def test_shard_role_traces_and_samples_only_diagnostic_rows(monkeypatch, tmp_path):
    made = []

    class FakeShards:
        def __init__(self, build, work, name, arm, ports, symbols, trace=False):
            self.trace, self.bports = trace, [7, 8, 9]
            made.append(self)

        def stop(self):
            return {"shard_cores": [0.5] * 3, **({"residence": {"shards": 3}} if self.trace
                                                 else {})}  # fmt: skip

    msgs = [{"cmd": "clock"}, {"cmd": "start", "name": "remote-engine-0", "arm": "engine"},
            {"cmd": "stop", "name": "remote-engine-0"},
            {"cmd": "start", "name": "diag-echo-0", "arm": "echo", "diag": True},
            {"cmd": "stop", "name": "diag-echo-0"}, {"cmd": "bye"}]  # fmt: skip
    out: list[dict] = []
    FakeSampler.made = []
    monkeypatch.setattr(cell, "echo_server", lambda ip, port: None)
    listener = types.SimpleNamespace(settimeout=lambda t: None, accept=lambda: (None, None))
    monkeypatch.setattr(cell.socket, "create_server", lambda addr: listener)
    monkeypatch.setattr(cell, "lines", lambda c: iter(msgs))
    monkeypatch.setattr(cell, "send", lambda c, obj: out.append(obj))
    monkeypatch.setattr(cell, "Shards", FakeShards)
    monkeypatch.setattr(cell, "Sampler", FakeSampler)
    monkeypatch.setattr(cell, "machine", lambda: {})
    a = argparse.Namespace(build=tmp_path, symbols=24, peer_wait_s=1)
    assert cell.shard_role(a, tmp_path) == {"served": ["remote-engine-0", "diag-echo-0"]}
    assert [s.trace for s in made] == [False, True]
    assert [(s.name, s.local, s.stopped) for s in FakeSampler.made] == [("diag-echo-0", True,
                                                                         True)]  # fmt: skip
    assert isinstance(out[1]["unix_ns"], int)
    assert "path_shards" not in out[3] and "residence" not in out[3]
    assert out[5]["path_shards"]["side"] == "local" and out[5]["residence"] == {"shards": 3}


def test_the_sampler_runs_and_leaves_only_its_summary(tmp_path):
    s = cell.Sampler(tmp_path, "diag-echo-0", [65000], local=False)
    time.sleep(1.5)
    d = s.stop()
    assert d["rc"] == 0 and d["ports"] == 1 and d["wg"] is True
    assert isinstance(d["per_second"], list) and d["per_second"]
    assert not list(tmp_path.iterdir())  # its file is read and removed


def test_the_workflow_runs_the_predicted_design():
    wf = (REPO / ".github/workflows/multihost.yml").read_text()
    flags = " ".join(wf.split("CELL_FLAGS: >-", 1)[1].split("steps:", 1)[0].split())
    assert flags == (
        "--rows remote --trace --probe-hz 1000 --idle-probe-s 3 --steady-from-s 2 "
        "--steady-late-ms 50 --diag-blocks 2 "
        "--prediction bench/predictions/2026-12-25-multihost-connect-first.md"
    )
    assert cs.PREDICTION == "bench/predictions/2026-12-25-multihost-connect-first.md"


def shard_ports() -> dict:
    """Ports for the cell's 3 shards: each its own exchange_sdk.ports.free_port() (below
    the kernel's ephemeral range, checked by binding it, never given twice), not a base
    whose base + 1 and + 2 nobody checked (issue 225)."""
    return {kind: [sdk_ports.free_port() for _ in range(3)] for kind in ("grpc", "binary")}


def hold(port: int) -> socket.socket | None:
    """A listening socket on 0.0.0.0:port (the address a shard binds), or None if taken."""
    h = socket.socket()
    try:
        h.bind(("0.0.0.0", port))
        h.listen(1)
        return h
    except OSError:
        h.close()
        return None


def test_shard_ports_are_each_checked_free_never_a_base_plus_i(monkeypatch, tmp_path):
    """Forcing (issue 225): 6 ports from the port source, each with the 2 ports above it
    held by this test (the base + 1 and + 2 a base-plus-i allocation would hand a shard).
    Every port the shards get must be one the source gave, and must bind now."""
    given, held = [], []
    try:
        for _ in range(200):
            if len(given) == 6:
                break
            q = sdk_ports.free_port()
            hs = [hold(q + 1), hold(q + 2)]
            if all(hs) and q not in given and q + 1 not in given and q + 2 not in given:
                held += hs
                given.append(q)
            else:
                for h in hs:
                    if h:
                        h.close()
        assert len(given) == 6, "no 6 ports with both neighbours free"
        it = iter(given)
        monkeypatch.setattr(sdk_ports, "free_port", lambda: next(it))
        argv = []  # the ports Shards passes to its 3 exchange_servers, none started

        class FakeProc:
            pid = 0

            def __init__(self, args, **_):
                argv.append(args)

        monkeypatch.setattr(cell.subprocess, "Popen", FakeProc)
        monkeypatch.setattr(cell, "wait_port", lambda *_: None)
        monkeypatch.setattr(cell, "cpu_s", lambda pid: 0.0)
        cell.Shards(BUILD, tmp_path, "forcing", "echo", shard_ports(), 24)
        used = [int(a[a.index(f) + 1]) for a in argv for f in ("--port", "--binary-port")]
        assert len(argv) == 3 and sorted(used) == sorted(given), used
        for p in used:
            h = hold(p)
            assert h is not None, f"port {p} given to a shard is taken"
            h.close()
    finally:
        for h in held:
            h.close()


def test_three_ports_takes_a_base_or_three_distinct_ports():
    assert cell.three_ports(50051) == [50051, 50052, 50053]
    assert cell.three_ports([7, 3, 9]) == [7, 3, 9]
    for bad in ([1, 2], [1, 1, 2]):
        with pytest.raises(ValueError):
            cell.three_ports(bad)


@needs_build
@pytest.mark.parametrize("arm", ["engine", "echo"])
def test_traced_shards_give_residence_for_every_request(tmp_path, arm, monkeypatch):
    """The cell's own Shards with trace=True: 3 shards, a shared binary loadgen run,
    and the per-second residence summary from their order traces (main's Batch
    records, PR 186), both arms."""
    if not Path("/proc/self/stat").exists():  # the cell's CPU figures read /proc (Linux)
        monkeypatch.setattr(cell, "cpu_s", lambda pid: 0.0)
    sh = cell.Shards(BUILD, tmp_path, f"diag-{arm}-0", arm, shard_ports(), 24,
                     trace=True)  # fmt: skip
    try:
        r = subprocess.run(
            [str(LOADGEN), "--targets", ",".join(f"127.0.0.1:{p}" for p in sh.bports),
             "--input", str(REPO / "fixtures" / "flow_20k.bin"), "--count", "6000",
             "--mode", "binary", "--binary-client", "shared", "--rate", "6000",
             "--warmup", "0", "--json", str(tmp_path / "lg.json")],
            capture_output=True, text=True, timeout=120,
        )  # fmt: skip
    finally:
        out = sh.stop()
    assert r.returncode == 0, r.stderr[-2000:]
    res = out["residence"]
    assert res["shards"] == 3 and res["dropped"] == 0
    assert sum(s["requests"] for s in res["per_shard"]) == 6000
    # Batch records, one per read: a shard that answered requests has them (the fixture's
    # symbols need not reach all 3 shards)
    assert all(s["serve_records"] > 0 for s in res["per_shard"] if s["requests"])
    assert any(s["requests"] for s in res["per_shard"])
    assert res["per_second"] and all("p99_ns" in s for s in res["per_second"])
    assert not list(tmp_path.glob(f"diag-{arm}-0-s*"))  # the trace files went with the dirs


def test_the_workflow_runs_only_on_its_own_branch_or_by_hand():
    text = (REPO / ".github" / "workflows" / "multihost.yml").read_text()
    after = text.split("\non:\n", 1)[1].splitlines()
    on = "\n".join(x for x in after[: next(i for i, x in enumerate(after) if x[:1].isalpha())])
    assert re.findall(r"^\s*branches:\s*\[(.*)\]\s*$", on, re.M) == ["claude/multihost-run"]
    keys = re.findall(r"^  (\w+):", on, re.M)
    assert keys == ["push", "workflow_dispatch"]


def test_ci_runs_this_file_in_the_grpc_job():
    text = (REPO / ".github" / "workflows" / "ci.yml").read_text()
    lines = [x for x in text.splitlines() if "tests/test_connect_first.py" in x]
    assert len(lines) == 1 and "tests/test_multihost_connect.py" in lines[0].split()


# Outcome (2026-12-25): the scored run 51816551771 at multihost-connect-first-pin

RESULTS = REPO / "bench" / "results"
OUT_RESULT = RESULTS / "multihost-connect-gha-51816551771-20261225.json"
OUT_ATTEMPTS = RESULTS / "multihost-connect-attempts-20261225.json"
SCORED_CLAIMS = {
    "1_sound": True,
    "2_b1_idle100_le_5ms": False,
    "3_b2_concurrent_le_5ms": True,
    "4_b3_steady_le_5ms": True,
    "5_connect_fix_works": False,
    "6_diagnostic_spikes_outside_the_shard": None,
}


def test_outcome_records_the_scored_run_claim_for_claim():
    lst = json.loads(OUT_ATTEMPTS.read_text())
    o = cs.outcome(lst, RESULTS)
    assert o["verdict"] == "scored" and o["scored"]["run_id"] == 51816551771
    assert o["scored"]["claims"] == SCORED_CLAIMS
    assert [a["kind"] for a in o["attempts"]] == ["result"]  # one dispatch, nothing after it
    assert lst["outcome"] == json.loads(json.dumps(o))
    d = json.loads(OUT_RESULT.read_text())
    assert d["scored"] == json.loads(json.dumps(cs.score(d)))
    assert d["scored"]["claims"] == SCORED_CLAIMS and d["scored"]["config_mismatch"] == []
    assert d["run_id"] == "51816551771"
    assert d["commit"] == "d2f3e1d83fdcbabb8d3de7499af993d38b77dc53"  # the tag's commit


def test_the_committed_result_is_the_download_plus_build_s_score():
    """Without "scored", the file is the client job's artifact byte for byte."""
    import hashlib

    d = json.loads(OUT_RESULT.read_text())
    d.pop("scored")
    raw = (json.dumps(d, indent=1) + "\n").encode()
    want = "d5dd7d0f6be6fefa473adc48b0cc28bd00d490878cd00f9a00819eeb04813063"
    assert hashlib.sha256(raw).hexdigest() == want


def test_claim_6_is_void_because_the_diagnostic_rows_never_came():
    d = json.loads(OUT_RESULT.read_text())
    assert len(d["rows"]) == 6 and not any(r.get("diag") for r in d["rows"])
    assert "clock_offset" not in d  # written only after the last row; the client timed out
    assert d["scored"]["claim6"]["value"] is None
    assert d["scored"]["claim6"]["reason"] == "void: diagnostic rows unsound"


def _readme_prose() -> str:
    return re.sub(r"\s+", " ", (REPO / "README.md").read_text())


def test_the_readme_s_per_row_figures_are_the_result_s():
    s = json.loads(OUT_RESULT.read_text())["scored"]
    text = _readme_prose()
    b1 = [r["added_ms"]["b1_idle100"] for r in s["rows"]]
    for r, v in zip(s["rows"], b1, strict=True):
        # engine rows round up; the echo rows are the control and round down
        tag = "high" if r["arm"] == "echo" else "low"
        assert f"block {r['block']} {r['arm']} {fmt(v, 2, tag)} ms" in text
    over = [r for r, v in zip(s["rows"], b1, strict=True) if v > cs.ADDED_LIMIT_MS]
    assert len(over) == 5 and "over 5 ms in 5 of 6 runs" in text
    assert [(r["block"], r["arm"]) for r in s["rows"] if r not in over] == [(0, "echo")]
    late = [r for r in s["rows"] if r["max_behind_ms"] > cs.BEHIND_LIMIT_MS]
    assert len(late) == 4 and "over 50 ms in 4 of 6 rows" in text
    for r in late:
        tag = "high" if r["arm"] == "echo" else "low"
        assert f"block {r['block']} {r['arm']} {fmt(r['max_behind_ms'], 1, tag)} ms" in text
    assert "**B1 MISSED**" in text and "B1 MISSED.**" in text  # the row and the section lead


def test_the_readme_s_sound_figures_hold_in_every_row():
    d = json.loads(OUT_RESULT.read_text())
    assert all(r["loadgen"]["errors"] == 0 for r in d["rows"])
    assert all(r["loadgen"]["messages"] == 2_000_000 for r in d["rows"])
    engine = [r["logs_replay_identical"] for r in d["rows"] if r["arm"] == "engine"]
    assert len(engine) == 3 and all(x == [True, True, True] for x in engine)
    assert "0 errors, all 2,000,000 orders sent in each" in _readme_prose()


def test_the_readme_gives_each_claim_s_forecast_as_the_prediction_does():
    pred = re.sub(r"\s+", " ", (REPO / cs.PREDICTION).read_text())
    for line in (
        "Claim 1: about 80%",
        "Claim 2: **about 30%** (25 to 35%)",
        "Claim 3: about 35%",
        "Claim 4: about 55%",
        "Claim 5: about 55%",
        "Claim 6: about 45% held, 25% not held, 30% void",
    ):
        assert line in pred
    text = (REPO / "README.md").read_text()
    for line in (
        "1_sound                                 met       forecast about 80%",
        "2_b1_idle100_le_5ms (primary)           MISSED    forecast about 30% (25 to 35%)",
        "3_b2_concurrent_le_5ms                  met       forecast about 35%",
        "4_b3_steady_le_5ms                      met       forecast about 55%",
        "5_connect_fix_works                     MISSED    forecast about 55%",
        "6_diagnostic_spikes_outside_the_shard   void      forecast 45% held, 25% not held, "
        "30% void",
    ):
        assert line in text


def test_the_prediction_s_pushed_text_is_a_byte_prefix_and_the_outcome_follows():
    """The text as pushed and cleared (sha256 e20f1281..., 18,601 bytes) stays a byte
    prefix; the dated outcome is appended after it, never above."""
    import hashlib

    raw = (REPO / cs.PREDICTION).read_bytes()
    pushed, rest = raw[:18_601], raw[18_601:].decode()
    want = "e20f128116673c8a8886cd2c5eb924d7f874fd5640d2df6fdbcea3e335927838"
    assert hashlib.sha256(pushed).hexdigest() == want
    # the outcome as pushed at 66f25ec (23,202 bytes) is frozen too; notes go below it
    with_outcome = "8968ff031e75b4c84ab9d5817fb2f41a28d961ce6090187614cd25b279bb612f"
    assert hashlib.sha256(raw[:23_202]).hexdigest() == with_outcome
    assert (
        raw[23_202:]
        .decode()
        .startswith("\n## Note 2026-12-25: on the claim 5 reading quoted in the outcome\n")
    )
    assert rest.startswith("\n## Outcome 2026-12-25: run 51816551771\n")
    assert "claim 2 (B1, primary) MISSED" in rest and "### Claim 6: void" in rest
    assert "d2f3e1d83fdcbabb8d3de7499af993d38b77dc53" in rest
    s = json.loads(OUT_RESULT.read_text())["scored"]
    for r in s["rows"]:
        a = r["added_ms"]
        assert (
            f"| block {r['block']} {r['arm']} | {a['b1_idle100']:.2f} | {a['b2_concurrent']:.2f} "
            f"| {a['b3_steady']:.2f} | {a['first']:.2f} | {r['max_behind_ms']:.1f} |"
        ) in rest


def test_the_note_on_the_claim_5_reading_is_derived_from_the_result():
    """B2 met in every row, and B1's two largest excesses sit in the two rows least behind
    schedule: the README and the prediction's note give the same two rows as the file."""
    s = json.loads(OUT_RESULT.read_text())["scored"]
    rows = s["rows"]
    assert all(r["added_ms"]["b2_concurrent"] <= cs.ADDED_LIMIT_MS for r in rows)
    big = sorted(rows, key=lambda r: -r["added_ms"]["b1_idle100"])[:2]
    least = sorted(rows, key=lambda r: r["max_behind_ms"])[:2]
    assert {(r["block"], r["arm"]) for r in big} == {(r["block"], r["arm"]) for r in least}
    b1 = " and ".join(f"{r['added_ms']['b1_idle100']:.2f}" for r in big)
    behind = " and ".join(f"{r['max_behind_ms']:.1f}" for r in big)  # the same rows, same order
    sentence = (
        f"On this run's figures B2 was met in every row, and B1's two largest excesses "
        f"({b1} ms) were in the two rows least behind schedule ({behind} ms), so the second "
        f"half of that reading is not borne out here."
    )
    readme = re.sub(r"\s+", " ", (REPO / "README.md").read_text())
    note = (REPO / cs.PREDICTION).read_bytes()[23_202:].decode()
    assert sentence in readme and sentence in re.sub(r"\s+", " ", note)
