"""scripts/itch_t2t_score.py: void rules, claim bands per order group, model gate."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "itch_t2t_score", REPO / "scripts" / "itch_t2t_score.py"
)
ts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ts)

SHA, SIZE = ts.INPUT_SHA256, ts.INPUT_BYTES


def stats(p50, p99, count=1_000_000):
    return {"count": count, "p50": p50, "p90": p50, "p99": p99, "p999": p99, "max": p99}


def arm(s2e_p50, s2e_p99, send=2_000, wire=20_000):
    return {
        "start_to_encoded": stats(s2e_p50, s2e_p99),
        "packet_to_encoded": stats(s2e_p50 + 50, s2e_p99 + 50),
        "book_to_decision": stats(10, 30),
        "send": stats(send, send * 3),
        "wire": stats(wire, wire * 3),
    }


def group():
    return {
        "inline": arm(150, 900),
        "ring": arm(600, 3_000),
        "per_message_inline": stats(60, 400, count=100_000_000),
    }


def passes():
    out = []
    for p in [("inline", -2)] + [("inline", -1)] * 2:
        out.append(p)
    for r in range(ts.ROUNDS):
        seq = ["inline", "ring", "ring", "inline"]
        if r % 2:
            seq = ["ring", "inline", "inline", "ring"]
        out += [(a, r) for a in seq]
    return [
        {
            "arm": a,
            "round": r,
            "inline_first": r % 2 == 0,
            "wall_s": 13.0,
            "packets_sent": ts.INPUT_PACKETS,
            "packets_received": ts.INPUT_PACKETS,
            "messages": ts.INPUT_MESSAGES,
            "gaps": 0,
            "late_packets": 100,
            "orders": ts.ORDERS_PER_PASS,
            "orders_back": ts.ORDERS_PER_PASS,
            "ring_full_spins": 0,
            "pins_failed": 0,
            "growths": 0,
            "unknown_refs": 0,
            "rcvbuf": 16_777_216,
        }
        for a, r in out
    ]


def good():
    return {
        "tool": "itch_t2t",
        "blind": False,
        "complete": True,
        "input": {
            "name": ts.INPUT_NAME,
            "messages": ts.INPUT_MESSAGES,
            "packets": ts.INPUT_PACKETS,
        },
        "config": {"rounds": ts.ROUNDS, "gap_us": ts.GAP_US, "payload": ts.PAYLOAD},
        "host": {
            "cpu_model": ts.PRIMARY_MODEL,
            "constant_tsc": True,
            "nonstop_tsc": True,
            "tsc_known_freq": True,
            "thread_siblings": ["0-1", "0-1", "2-3", "2-3"],
        },
        "tsc": {"source": "rdtsc", "ticks_per_ns": 2.79, "residual": 0.0001},
        "placement": {"ok": True, "handler": 0, "strategy": 2, "sender": 1, "pinned": True},
        "passes": passes(),
        "aa": {"first": arm(150, 900), "second": arm(160, 950)},
        "pooled": {"inline_first": group(), "ring_first": group()},
    }


def test_a_sound_run_scores_every_claim():
    s = ts.score(good(), SHA, SIZE)
    assert s["status"] == "scored"
    assert s["held_count"] == 4
    assert s["aa_ratio"] == pytest.approx(160 / 150, abs=1e-3)
    assert s["figures"]["inline_first"]["ratio_p50"] == 4.0


def test_wrong_model_is_not_scored_and_says_which():
    r = good()
    r["host"]["cpu_model"] = "AMD EPYC 7763 64-Core Processor"
    assert ts.score(r, SHA, SIZE) == {
        "status": "wrong_model",
        "cpu_model": "AMD EPYC 7763 64-Core Processor",
    }


def edit(path, value):
    def f(r):
        d = r
        for k in path[:-1]:
            d = d[k]
        d[path[-1]] = value

    return f


def every_pass(key, value, which=None):
    def f(r):
        for i, p in enumerate(r["passes"]):
            if which is None or i == which:
                p[key] = value

    return f


VOIDS = {
    "bad sha": (lambda r: None, "0" * 64, SIZE),
    "bad size": (lambda r: None, SHA, SIZE - 1),
    "no sha line": (lambda r: None, None, SIZE),
    "other input": (edit(["input", "name"], "x.gz"), SHA, SIZE),
    "short input": (edit(["input", "messages"], 5), SHA, SIZE),
    "other packets": (edit(["input", "packets"], 5), SHA, SIZE),
    "rounds": (edit(["config", "rounds"], 2), SHA, SIZE),
    "gap": (edit(["config", "gap_us"], 10), SHA, SIZE),
    "payload": (edit(["config", "payload"], 1000), SHA, SIZE),
    "blind": (edit(["blind"], True), SHA, SIZE),
    "incomplete": (edit(["complete"], False), SHA, SIZE),
    "no constant_tsc": (edit(["host", "constant_tsc"], False), SHA, SIZE),
    "no nonstop_tsc": (edit(["host", "nonstop_tsc"], False), SHA, SIZE),
    "not rdtsc": (edit(["tsc", "source"], "steady_clock"), SHA, SIZE),
    "residual": (edit(["tsc", "residual"], 0.0021), SHA, SIZE),
    "placement": (edit(["placement", "ok"], False), SHA, SIZE),
    "unpinned": (edit(["placement", "pinned"], False), SHA, SIZE),
    "strategy on handler core": (edit(["placement", "strategy"], 1), SHA, SIZE),
    "sender off sibling": (edit(["placement", "sender"], 3), SHA, SIZE),
    "sender is handler": (edit(["placement", "sender"], 0), SHA, SIZE),
    "a gap": (every_pass("gaps", 1, 7), SHA, SIZE),
    "a lost packet": (every_pass("packets_received", ts.INPUT_PACKETS - 1, 0), SHA, SIZE),
    "packets sent": (every_pass("packets_sent", ts.INPUT_PACKETS - 1, 4), SHA, SIZE),
    "messages": (every_pass("messages", ts.INPUT_MESSAGES - 1, 9), SHA, SIZE),
    "unknown refs": (every_pass("unknown_refs", 1, 12), SHA, SIZE),
    "orders": (every_pass("orders", ts.ORDERS_PER_PASS - 1, 5), SHA, SIZE),
    "orders back": (every_pass("orders_back", ts.ORDERS_PER_PASS - 1, 6), SHA, SIZE),
    "pin failed": (every_pass("pins_failed", 1, 2), SHA, SIZE),
    "growth": (every_pass("growths", 1, 1), SHA, SIZE),
    "late": (every_pass("late_packets", 6_233, 20), SHA, SIZE),
    "pass count": (lambda r: r["passes"].pop(), SHA, SIZE),
    "aa high": (edit(["aa", "second", "start_to_encoded", "p50"], 188), SHA, SIZE),
    "aa low": (edit(["aa", "second", "start_to_encoded", "p50"], 119), SHA, SIZE),
    "aa zero": (edit(["aa", "first", "start_to_encoded", "p50"], 0), SHA, SIZE),
    "few orders": (
        edit(["pooled", "ring_first", "ring", "start_to_encoded", "count"], 99_999),
        SHA,
        SIZE,
    ),
}


@pytest.mark.parametrize("name", sorted(VOIDS))
def test_each_void_rule_fires_alone(name):
    f, sha, size = VOIDS[name]
    r = good()
    f(r)
    s = ts.score(r, sha, size)
    assert s["status"] == "void", name
    assert len(s["why"]) == 1, s["why"]


@pytest.mark.parametrize("drop", ["aa", "pooled", "both"])
def test_a_blind_or_cut_short_file_is_void_not_a_crash(drop):
    r = good()
    r["complete"] = False
    for k in ("aa", "pooled") if drop == "both" else (drop,):
        del r[k]
    assert ts.score(r, SHA, SIZE) == {"status": "void", "why": ["blind or incomplete"]}
    r = good()
    r["blind"] = True
    del r["aa"], r["pooled"]
    assert ts.score(r, SHA, SIZE)["why"] == ["blind or incomplete"]


def test_boundaries_that_still_score():
    r = good()
    r["tsc"]["residual"] = ts.TSC_RESIDUAL_MAX
    r["aa"]["second"]["start_to_encoded"]["p50"] = 187  # 1.2467
    r["passes"][0]["late_packets"] = 10**6  # warm-up and A/A passes are not held to it
    r["passes"][20]["late_packets"] = 6_232  # just under 1% of 623,271
    r["pooled"]["inline_first"]["ring"]["start_to_encoded"]["count"] = 100_000
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    r["aa"]["second"]["start_to_encoded"]["p50"] = 120  # 0.8 exactly
    assert ts.score(r, SHA, SIZE)["status"] == "scored"


def set_group(r, g, **kv):
    pg = r["pooled"][g]
    m = {
        "pm50": (pg["per_message_inline"], "p50"),
        "pm99": (pg["per_message_inline"], "p99"),
        "i50": (pg["inline"]["start_to_encoded"], "p50"),
        "i99": (pg["inline"]["start_to_encoded"], "p99"),
        "r50": (pg["ring"]["start_to_encoded"], "p50"),
        "r99": (pg["ring"]["start_to_encoded"], "p99"),
        "send": (pg["inline"]["send"], "p50"),
        "wire": (pg["inline"]["wire"], "p50"),
    }
    for k, v in kv.items():
        d, key = m[k]
        d[key] = v


# (edits to one group, the claim that must fail; the other claims still hold)
FAILS = [
    ({"pm50": 19}, "1_per_message_handler_cost"),
    ({"pm50": 251}, "1_per_message_handler_cost"),
    ({"pm99": 2_001}, "1_per_message_handler_cost"),
    ({"i50": 39, "r50": 156}, "2_inline_start_to_encoded"),
    ({"i50": 601, "r50": 2_404, "r99": 5_000}, "2_inline_start_to_encoded"),
    ({"i99": 5_001, "r99": 5_002}, "2_inline_start_to_encoded"),
    ({"r50": 224}, "3_ring_over_inline"),
    ({"r50": 3_001}, "3_ring_over_inline"),
    ({"r99": 899}, "3_ring_over_inline"),
    ({"r99": 27_001}, "3_ring_over_inline"),
    ({"send": 499}, "4_kernel_context"),
    ({"send": 20_001}, "4_kernel_context"),
    ({"wire": 2_999}, "4_kernel_context"),
    ({"wire": 200_001}, "4_kernel_context"),
    ({"wire": 750}, "4_kernel_context"),
]


@pytest.mark.parametrize("g", ts.GROUPS)
@pytest.mark.parametrize("edits,claim", FAILS)
def test_a_claim_fails_if_it_fails_in_either_order_group(g, edits, claim):
    r = good()
    set_group(r, g, **edits)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "scored"
    assert s["held"][claim] is False
    assert s["held_count"] == 3, s["held"]
    other = [x for x in ts.GROUPS if x != g][0]
    assert s["held_by_group"][other][claim] is True


def test_claim_bands_inclusive_edges_hold():
    r = good()
    set_group(r, "inline_first", pm50=20, pm99=2_000, i50=40, i99=5_000, r50=60, r99=5_000)
    set_group(r, "ring_first", pm50=250, i50=600, i99=1_000, r50=12_000, r99=30_000)
    for g in ts.GROUPS:
        set_group(r, g, send=500, wire=3_001 if g == "inline_first" else 200_000)
    s = ts.score(r, SHA, SIZE)
    assert s["held_count"] == 4, s["held_by_group"]
    # claim 4's last part: in-process under a fifth of the loopback figure
    set_group(r, "inline_first", wire=3_000, i50=600)
    assert ts.score(r, SHA, SIZE)["held"]["4_kernel_context"] is False


def log_text(res, sha=SHA, size=SIZE):
    return (
        f"noise\nSHA256: {sha}\nBYTES: {size}\n==T2T_JSON_BEGIN\n"
        + json.dumps(res, indent=1)
        + "\n==T2T_JSON_END\nmore\n"
    )


def test_build_and_check_round_trip(tmp_path):
    d = tmp_path / "r" / "123" / "x"
    d.mkdir(parents=True)
    log = d / "offload.log"
    log.write_text(log_text(good()))
    out = tmp_path / "out.json"
    assert ts.main(["build", str(out), "abc", str(log)]) == 0
    doc = json.loads(out.read_text())
    assert doc["run"] == "123"
    assert doc["scored"]["held_count"] == 4
    assert doc["input_check"] == {"sha256": SHA, "bytes": SIZE}
    assert ts.main(["check", str(out)]) == 0
    doc2 = copy.deepcopy(doc)
    doc2["scored"]["held_count"] = 3
    out.write_text(json.dumps(doc2))
    assert ts.main(["check", str(out)]) == 1
    doc3 = copy.deepcopy(doc)
    doc3["input_check"]["sha256"] = "0" * 64
    out.write_text(json.dumps(doc3))
    assert ts.main(["check", str(out)]) == 1


def test_log_without_markers_or_sha_lines():
    with pytest.raises(SystemExit):
        ts.parse_log("no json here")
    res, sha, size = ts.parse_log("==T2T_JSON_BEGIN\n{}\n==T2T_JSON_END\n")
    assert (res, sha, size) == ({}, None, None)


def test_siblings_parse():
    r = good()
    r["host"]["thread_siblings"] = ["0,2", "1,3", "0,2", "1,3"]
    assert ts.siblings(r, 0) == {0, 2}
    assert ts.siblings(r, 3) == {1, 3}
