"""scripts/itch_t2t_score_3.py: the third prediction's scorer. A copy of the second
scorer's tests (test_itch_t2t_score_2.py) adjusted to this prediction's rules (the
ring_send arm, 7 claims), then tests of what it adds: the 2 x 2 placement with the send
thread on the strategy core's sibling, claims 3 (on the changed arm), 5, 6 and 7, the
send_queue and feed_wait counts, the per-thread switch fields and the threads block."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "itch_t2t_score_3", REPO / "scripts" / "itch_t2t_score_3.py"
)
ts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ts)

SHA, SIZE = ts.INPUT_SHA256, ts.INPUT_BYTES


COMMIT = "270801090915d497aae6a503965468202dd8755c"
OFF = "INTEL(R) XEON(R) PLATINUM 8573C"  # a model outside the set


def stats(p50, p99, count=ts.ORDER_SAMPLES):
    return {"count": count, "p50": p50, "p90": p50, "p99": p99, "p999": p99, "max": p99}


def arm(s2e_p50, s2e_p99, send=2_000, wire=20_000, queue=(0, 0)):
    return {
        "start_to_encoded": stats(s2e_p50, s2e_p99),
        "packet_to_encoded": stats(s2e_p50 + 50, s2e_p99 + 50),
        "book_to_decision": stats(10, 30),
        "send": stats(send, send * 3),
        "wire": stats(wire, wire * 3),
        "send_queue": stats(*queue),
        "feed_wait": stats(wire * 9 // 10, wire * 27 // 10),
    }


def group():
    return {
        "inline": arm(150, 900),
        "ring_send": arm(600, 3_000, queue=(5_000, 100_000)),
        "per_message_inline": stats(60, 400, count=ts.MESSAGE_SAMPLES),
    }


def passes():
    out = []
    for p in [("inline", -2)] + [("inline", -1)] * 2:
        out.append(p)
    for r in range(ts.ROUNDS):
        seq = ["inline", "ring_send", "ring_send", "inline"]
        if r % 2:
            seq = ["ring_send", "inline", "inline", "ring_send"]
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
            "reanchors": 0,
            "reanchor_ns": 0,
            "reanchor_max_ns": 0,
            "reanchor_held": 0,
            "late_under": 90,
            "send_ring_full_spins": 0,
            **{f"{t}_{k}": 0 for t in ts.THREADS for k in ("nvcsw", "nivcsw")},
            **dict(zip(ts.PARK, (9, 2, 6, 7) if a == "ring_send" else (0, 0, 0, 0), strict=True)),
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
        "config": {
            "rounds": ts.ROUNDS,
            "gap_us": ts.GAP_US,
            "payload": ts.PAYLOAD,
            "reanchor_gaps": 50,
            "drop_warmup": 0,
            "ring_arm": "ring_send",
        },
        "host": {
            "cpu_model": ts.MODELS[0],
            "nproc": 4,
            "constant_tsc": True,
            "nonstop_tsc": True,
            "tsc_known_freq": True,
            "thread_siblings": ["0-1", "0-1", "2-3", "2-3"],
        },
        "tsc": {"source": "rdtsc", "ticks_per_ns": 2.79, "residual": 0.0001},
        "placement": {
            "ok": True,
            "handler": 0,
            "strategy": 2,
            "sender": 1,
            "send": 3,
            "send_ok": True,
            "pinned": True,
        },
        "passes": passes(),
        "aa": {"first": arm(150, 900), "second": arm(160, 950)},
        "pooled": {"inline_first": group(), "ring_first": group()},
    }


def test_a_sound_run_scores_every_claim():
    s = ts.score(good(), SHA, SIZE)
    assert s["status"] == "scored"
    assert s["held_count"] == 7
    assert s["aa_ratio"] == pytest.approx(160 / 150, abs=1e-3)
    assert s["figures"]["inline_first"]["ratio_p50"] == 4.0


@pytest.mark.parametrize("model", ts.MODELS)
def test_each_dry_run_model_scores(model):
    r = good()
    r["host"]["cpu_model"] = model
    assert ts.score(r, SHA, SIZE)["status"] == "scored"


def test_the_set_is_the_first_three_plus_the_epyc_7763_and_9v74():
    assert ts.MODELS == (
        "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
        "AMD EPYC 9V45 96-Core Processor",
        "Intel(R) Xeon(R) 6975P-C",
        "AMD EPYC 7763 64-Core Processor",
        "AMD EPYC 9V74 80-Core Processor",
    )
    assert ts.MAX_ATTEMPTS == 3


@pytest.mark.parametrize(
    "model",
    [
        "INTEL(R) XEON(R) PLATINUM 8573C",
        "Intel(R) Xeon(R) 6973P-C",
        "AMD EPYC 7763 64-Core",
        "Intel(R) Xeon(R) 6975P",
        "intel(r) xeon(r) 6975p-c",
    ],
)
def test_a_model_outside_the_set_is_not_scored_and_says_which(model):
    r = good()
    r["host"]["cpu_model"] = model
    assert ts.score(r, SHA, SIZE) == {"status": "wrong_model", "cpu_model": model}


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
    "strategy on handler core": (
        lambda r: r["placement"].update(strategy=1, send=0),
        SHA,
        SIZE,
    ),
    "send off strategy sibling": (edit(["placement", "send"], 1), SHA, SIZE),
    "send is strategy": (edit(["placement", "send"], 2), SHA, SIZE),
    "send not ok": (edit(["placement", "send_ok"], False), SHA, SIZE),
    "no send_ok": (lambda r: r["placement"].pop("send_ok"), SHA, SIZE),
    "no send cpu": (lambda r: r["placement"].pop("send"), SHA, SIZE),
    "nproc 8": (edit(["host", "nproc"], 8), SHA, SIZE),
    "no nproc": (lambda r: r["host"].pop("nproc"), SHA, SIZE),
    "ring arm ring": (edit(["config", "ring_arm"], "ring"), SHA, SIZE),
    "no ring arm": (lambda r: r["config"].pop("ring_arm"), SHA, SIZE),
    "an old ring pass": (every_pass("arm", "ring", 5), SHA, SIZE),
    "a ring_send pass in the A/A": (every_pass("arm", "ring_send", 1), SHA, SIZE),
    "no strategy switches": (lambda r: r["passes"][7].pop("strategy_nivcsw"), SHA, SIZE),
    "no send switches": (lambda r: r["passes"][2].pop("send_nvcsw"), SHA, SIZE),
    "no park counts": (lambda r: r["passes"][4].pop("send_parks"), SHA, SIZE),
    "no wakes": (lambda r: r["passes"][1].pop("send_wakes"), SHA, SIZE),
    "attempts over": (every_pass("send_park_attempts", 10, 5), SHA, SIZE),
    "attempts under": (every_pass("send_park_attempts", 8, 5), SHA, SIZE),
    "waits over wakes": (every_pass("send_parks", 8, 4), SHA, SIZE),
    "sender off sibling": (edit(["placement", "sender"], 3), SHA, SIZE),
    "sender is handler": (edit(["placement", "sender"], 0), SHA, SIZE),
    "a gap": (every_pass("gaps", 1, 7), SHA, SIZE),
    "a lost packet": (every_pass("packets_received", ts.INPUT_PACKETS - 1, 1), SHA, SIZE),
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
    "residual nan": (edit(["tsc", "residual"], float("nan")), SHA, SIZE),
    "more passes": (lambda r: r["passes"].append(dict(r["passes"][-1])), SHA, SIZE),
    "orders and back both short": (
        lambda r: r["passes"][9].update(orders=211_220, orders_back=211_220),
        SHA,
        SIZE,
    ),
    "late in round 0": (every_pass("late_packets", 6_233, 3), SHA, SIZE),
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
    r["passes"][1]["late_packets"] = 7_000  # an A/A pass: the late rule skips it
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    r["aa"]["second"]["start_to_encoded"]["p50"] = 120  # 0.8 exactly
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    r["aa"]["second"]["start_to_encoded"]["p50"] = 187.5  # 1.25 exactly
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    r["aa"]["second"]["start_to_encoded"]["p50"] = 187.6
    assert ts.score(r, SHA, SIZE)["status"] == "void"


def test_counts_are_six_whole_passes():
    assert ts.ORDER_SAMPLES == 1_267_326
    assert ts.MESSAGE_SAMPLES == 174_940_542


@pytest.mark.parametrize("g", ts.GROUPS)
@pytest.mark.parametrize("arm_", ["inline", "ring_send"])
@pytest.mark.parametrize("k", ["start_to_encoded", "send", "wire", "send_queue", "feed_wait"])
@pytest.mark.parametrize("delta", [-1, 1])
def test_every_order_sample_count_must_be_whole(g, arm_, k, delta):
    r = good()
    r["pooled"][g][arm_][k]["count"] = ts.ORDER_SAMPLES + delta
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void"
    assert s["why"] == [f"{g} {arm_} {k}: not 1,267,326 samples"]


@pytest.mark.parametrize("g", ts.GROUPS)
@pytest.mark.parametrize("n", [1, ts.MESSAGE_SAMPLES - 1, ts.MESSAGE_SAMPLES + 1])
def test_per_message_count_must_be_whole(g, n):
    r = good()
    r["pooled"][g]["per_message_inline"]["count"] = n
    assert ts.score(r, SHA, SIZE)["why"] == [f"{g} per_message_inline: not 174,940,542 samples"]


def test_a_loopback_count_of_one_voids():  # the verifier's probe
    r = good()
    for g in ts.GROUPS:
        r["pooled"][g]["inline"]["wire"]["count"] = 1
    assert ts.score(r, SHA, SIZE)["status"] == "void"


def test_the_reported_ring_p99_is_the_p99():
    r = good()
    r["pooled"]["inline_first"]["ring_send"]["start_to_encoded"]["p999"] = 9_999
    f = ts.score(r, SHA, SIZE)["figures"]["inline_first"]
    assert f["ring_send_p99"] == 3_000
    assert f["inline_p99"] == 900


def set_group(r, g, **kv):
    pg = r["pooled"][g]
    m = {
        "pm50": (pg["per_message_inline"], "p50"),
        "pm99": (pg["per_message_inline"], "p99"),
        "i50": (pg["inline"]["start_to_encoded"], "p50"),
        "i99": (pg["inline"]["start_to_encoded"], "p99"),
        "r50": (pg["ring_send"]["start_to_encoded"], "p50"),
        "r99": (pg["ring_send"]["start_to_encoded"], "p99"),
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
    ({"r50": 224}, "3_ring_send_over_inline"),
    ({"r50": 3_001}, "3_ring_send_over_inline"),
    ({"r99": 899}, "3_ring_send_over_inline"),
    ({"r99": 27_001}, "3_ring_send_over_inline"),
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
    assert s["held_count"] == 6, s["held"]
    other = [x for x in ts.GROUPS if x != g][0]
    assert s["held_by_group"][other][claim] is True


def test_claim_bands_inclusive_edges_hold():
    r = good()
    set_group(r, "inline_first", pm50=20, pm99=2_000, i50=40, i99=5_000, r50=60, r99=5_000)
    set_group(r, "ring_first", pm50=250, i50=600, i99=1_000, r50=12_000, r99=30_000)
    for g in ts.GROUPS:
        set_group(r, g, send=500, wire=3_001 if g == "inline_first" else 200_000)
    s = ts.score(r, SHA, SIZE)
    assert s["held_count"] == 7, s["held_by_group"]
    r2 = good()
    for g in ts.GROUPS:
        set_group(r2, g, send=20_000, wire=3_000, i50=150, r50=600)
    s2 = ts.score(r2, SHA, SIZE)
    assert s2["held"]["4_kernel_context"] is True  # 150 < 0.2 x 3,000 = 600
    # claim 4's last part: in-process under a fifth of the loopback figure
    set_group(r, "inline_first", wire=3_000, i50=600)
    assert ts.score(r, SHA, SIZE)["held"]["4_kernel_context"] is False


def log_text(res, sha=SHA, size=SIZE, model=None, rc=0, commit=COMMIT):
    model = model or (res["host"]["cpu_model"] if res else ts.MODELS[0])
    body = (
        "==T2T_JSON_BEGIN\n" + json.dumps(res, indent=1) + "\n==T2T_JSON_END\n"
        if res is not None
        else "sha256 differs; harness not run\n"
    )
    tail = f"--- rc={rc} seconds=400\n" if rc is not None else ""
    return (
        f"repo Savi-Swar/exchange-engine commit {commit}\nrunner x86_64 nproc 4 mem 15G\n"
        f"noise\nMODEL: {model}\nSHA256: {sha}\nBYTES: {size}\n{body}more\n{tail}"
    )


def write_log(tmp_path, run, text):
    d = tmp_path / "r" / str(run) / "x"
    d.mkdir(parents=True)
    log = d / "offload.log"
    log.write_text(text)
    return str(log)


def wrong_model_run():
    r = good()
    r["host"]["cpu_model"] = OFF
    return r


def void_run():
    r = good()
    r["passes"][5]["gaps"] = 1
    return r


def build(tmp_path, texts):
    logs = [write_log(tmp_path, 100 + i, t) for i, t in enumerate(texts)]
    out = tmp_path / "out.json"
    assert ts.main(["build", str(out), COMMIT, *logs]) == 0
    return out, json.loads(out.read_text())


def test_build_and_check_round_trip_one_attempt(tmp_path):
    out, doc = build(tmp_path, [log_text(good())])
    assert doc["outcome"] == {"status": "scored", "attempt": 1, "cpu_model": ts.MODELS[0]}
    a = doc["attempts"][0]
    assert a["run"] == "100"
    assert a["scored"]["held_count"] == 7
    assert a["input_check"] == {"sha256": SHA, "bytes": SIZE}
    assert ts.main(["check", str(out)]) == 0
    doc2 = copy.deepcopy(doc)
    doc2["attempts"][0]["scored"]["held_count"] = 6
    out.write_text(json.dumps(doc2))
    assert ts.main(["check", str(out)]) == 1
    doc3 = copy.deepcopy(doc)
    doc3["attempts"][0]["input_check"]["sha256"] = "0" * 64
    out.write_text(json.dumps(doc3))
    assert ts.main(["check", str(out)]) == 1
    doc4 = copy.deepcopy(doc)
    doc4["outcome"]["attempt"] = 2
    out.write_text(json.dumps(doc4))
    assert ts.main(["check", str(out)]) == 1


def test_wrong_model_and_void_each_use_an_attempt_and_are_recorded(tmp_path):
    r = good()
    r["host"]["cpu_model"] = ts.MODELS[2]
    out, doc = build(tmp_path, [log_text(wrong_model_run()), log_text(void_run()), log_text(r)])
    assert doc["outcome"] == {"status": "scored", "attempt": 3, "cpu_model": ts.MODELS[2]}
    st = [a["scored"]["status"] for a in doc["attempts"]]
    assert st == ["wrong_model", "void", "scored"]
    assert doc["attempts"][0]["cpu_model"] == OFF
    assert doc["attempts"][1]["scored"]["why"] == [
        "ring_send round 0: packets lost or the book diverged"
    ]
    assert ts.main(["check", str(out)]) == 0


def test_three_attempts_without_a_score_is_not_measured(tmp_path):
    texts = [log_text(void_run()), log_text(None), log_text(wrong_model_run())]
    out, doc = build(tmp_path, texts)
    assert doc["outcome"] == {"status": "not_measured", "attempt": None, "cpu_model": None}
    a = doc["attempts"][1]
    assert a["result"] is None
    assert a["cpu_model"] == ts.MODELS[0]
    assert a["scored"] == {"status": "void", "why": ["no result JSON in the log"]}
    assert ts.main(["check", str(out)]) == 0


def test_fewer_than_three_without_a_score_asks_for_a_redispatch(tmp_path):
    _, doc = build(tmp_path, [log_text(void_run())])
    assert doc["outcome"]["status"] == "redispatch"


def test_a_log_without_json_on_another_model_is_a_wrong_model(tmp_path):
    _, doc = build(tmp_path, [log_text(None, model=OFF)])
    assert doc["attempts"][0]["scored"] == {
        "status": "wrong_model",
        "cpu_model": OFF,
    }


@pytest.mark.parametrize(
    "text",
    [
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n",  # empty after offload's header
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\napt: E: failed\n--- rc=100 s\n",
    ],
)
def test_a_log_that_stops_before_the_model_line_is_no_model_line(tmp_path, text):
    _, doc = build(tmp_path, [text])
    a = doc["attempts"][0]
    assert a["scored"] == {"status": "no_model_line"}
    assert a["cpu_model"] is None
    assert doc["outcome"]["status"] == "redispatch"  # it used an attempt


def test_two_unscored_attempts_ask_for_a_redispatch(tmp_path):
    _, doc = build(tmp_path, [log_text(void_run()), log_text(wrong_model_run())])
    assert doc["outcome"] == {"status": "redispatch", "attempt": None, "cpu_model": None}


def test_check_fails_if_any_one_attempt_differs(tmp_path):
    out, doc = build(tmp_path, [log_text(void_run()), log_text(good())])
    assert ts.main(["check", str(out)]) == 0
    for i in range(2):
        d = copy.deepcopy(doc)
        d["attempts"][i]["scored"]["status"] = "x"
        out.write_text(json.dumps(d))
        assert ts.main(["check", str(out)]) == 1, i


@pytest.mark.parametrize("rc", [1, 137, None])
def test_a_nonzero_or_missing_rc_voids_a_complete_result(tmp_path, rc):
    out, doc = build(tmp_path, [log_text(good(), rc=rc)])
    a = doc["attempts"][0]
    assert a["rc"] == rc
    assert a["scored"]["status"] == "void"
    want = f"offload rc {rc}" if rc is not None else "no rc line in the log"
    assert a["scored"]["why"] == [want]
    assert doc["outcome"]["status"] == "redispatch"
    assert ts.main(["check", str(out)]) == 0
    d = copy.deepcopy(doc)
    d["attempts"][0]["rc"] = 0
    out.write_text(json.dumps(d))
    assert ts.main(["check", str(out)]) == 1


def test_rc_is_read_and_a_wrong_model_stays_a_wrong_model(tmp_path):
    _, doc = build(tmp_path, [log_text(good(), rc=0)])
    assert doc["attempts"][0]["rc"] == 0
    assert doc["attempts"][0]["commit"] == COMMIT
    _, doc = build(tmp_path / "b", [log_text(wrong_model_run(), rc=1)])
    assert doc["attempts"][0]["scored"]["status"] == "wrong_model"


def test_a_log_of_another_commit_is_refused(tmp_path):
    other = "0" * 40
    log = write_log(tmp_path, 300, log_text(good(), commit=other))
    with pytest.raises(ValueError, match="is not"):
        ts.main(["build", str(tmp_path / "o.json"), COMMIT, log])
    log2 = write_log(tmp_path, 301, "no offload header\n" + log_text(good()))
    with pytest.raises(ValueError, match="is not"):
        ts.main(["build", str(tmp_path / "o.json"), COMMIT, log2])


def test_check_refuses_a_commit_or_run_id_edit(tmp_path):
    out, doc = build(tmp_path, [log_text(void_run()), log_text(good())])
    d = copy.deepcopy(doc)
    d["commit"] = "1" * 40
    out.write_text(json.dumps(d))
    with pytest.raises(ValueError):
        ts.main(["check", str(out)])
    d = copy.deepcopy(doc)
    d["attempts"][1]["run"] = d["attempts"][0]["run"]
    out.write_text(json.dumps(d))
    with pytest.raises(ValueError):
        ts.main(["check", str(out)])


def test_the_same_log_twice_or_one_run_id_twice_is_refused(tmp_path):
    log = write_log(tmp_path, 400, log_text(void_run()))
    with pytest.raises(ValueError, match="twice"):
        ts.main(["build", str(tmp_path / "o.json"), COMMIT, log, log])
    a = write_log(tmp_path / "a", 401, log_text(void_run()))
    b = write_log(tmp_path / "b", 401, log_text(good()))
    with pytest.raises(ValueError, match="twice"):
        ts.main(["build", str(tmp_path / "o.json"), COMMIT, a, b])


def test_offload_header_and_rc_parse():
    t = f"repo Savi-Swar/exchange-engine commit {COMMIT}\nx\n--- rc=0 seconds=5\n"
    assert ts.parse_offload(t) == (COMMIT, 0)
    assert ts.parse_offload("x\n--- rc=-9 seconds=1\n") == (None, -9)
    assert ts.parse_offload("") == (None, None)


def test_no_dispatch_after_a_result_and_at_most_three(tmp_path):
    logs = [write_log(tmp_path, 200 + i, log_text(good())) for i in range(4)]
    out = tmp_path / "o.json"
    with pytest.raises(ValueError, match="follows a scored one"):
        ts.main(["build", str(out), COMMIT, logs[0], logs[1]])
    with pytest.raises(ValueError, match="at most 3"):
        ts.outcome([{"scored": {"status": "void"}}] * 4)
    assert ts.main(["build", str(out), COMMIT, *logs]) == 2  # four logs: refused


def test_log_parsing_without_markers_or_lines():
    assert ts.parse_log("no json here") == (None, None, None, None)
    assert ts.parse_log("==T2T_JSON_BEGIN\n{}\n==T2T_JSON_END\n") == ({}, None, None, None)
    torn = 'MODEL: x\n==T2T_JSON_BEGIN\n{"a": \n==T2T_JSON_END\n'
    assert ts.parse_log(torn) == (None, None, None, "x")


def test_siblings_parse():
    r = good()
    r["host"]["thread_siblings"] = ["0,2", "1,3", "0,2", "1,3"]
    assert ts.siblings(r, 0) == {0, 2}
    assert ts.siblings(r, 3) == {1, 3}


def test_a_wrong_model_that_is_also_void_is_labelled_wrong_model():
    r = void_run()
    r["host"]["cpu_model"] = OFF
    assert ts.score(r, SHA, SIZE)["status"] == "wrong_model"


def test_sha_and_bytes_are_read_from_their_own_lines(tmp_path):
    # The command prints HEAD_BYTES before BYTES; only the BYTES line is the file's size.
    text = log_text(good(), size=5).replace("BYTES: 5\n", f"HEAD_BYTES: {SIZE}\nBYTES: 5\n")
    text = text.replace("noise\n", f"noise: expected SHA256: {SHA}\n")
    t2 = text.replace(f"SHA256: {SHA}\nHEAD", f"SHA256: {'0' * 64}\nHEAD")
    _, doc = build(tmp_path, [t2])
    a = doc["attempts"][0]
    assert a["input_check"] == {"sha256": "0" * 64, "bytes": 5}
    assert a["scored"]["why"] == ["input sha256 or size differs from the Mac copy"]


def test_the_model_recorded_is_the_results_not_the_echoed_line(tmp_path):
    _, doc = build(tmp_path, [log_text(good(), model="something else")])
    assert doc["attempts"][0]["cpu_model"] == ts.MODELS[0]
    assert doc["outcome"]["cpu_model"] == ts.MODELS[0]


# ---------------------------------------------------------------- this prediction's rules


def lose(p: dict, n: int) -> None:
    """What a pass that lost n packets records: a gap, fewer packets and messages, refs to
    orders it never saw, a different order count."""
    p["packets_received"] = ts.INPUT_PACKETS - n
    p["gaps"] = 1 if n else 0
    p["messages"] = ts.INPUT_MESSAGES - 50 * n
    p["unknown_refs"] = 17 * n
    p["orders"] = p["orders_back"] = ts.ORDERS_PER_PASS - 3 * n


def test_constants_are_the_predictions():
    assert ts.WARMUP_LOSS_MAX == 6  # 0.001% of 623,271 = 6.2
    assert int(0.00001 * ts.INPUT_PACKETS) == ts.WARMUP_LOSS_MAX
    assert ts.REANCHOR_GAPS == 50
    assert ts.REANCHORS_MAX == 10
    assert ts.HELD_MAX == 623  # 0.1% of 623,271 = 623.3
    assert int(0.001 * ts.INPUT_PACKETS) == ts.HELD_MAX


@pytest.mark.parametrize("n", [1, 3, 6])
def test_a_warm_up_loss_within_the_bound_is_recorded_not_void(n):
    r = good()
    lose(r["passes"][0], n)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "scored", s
    assert s["sender"]["warmup"]["packets_lost"] == n


def test_a_warm_up_loss_over_the_bound_voids():
    r = good()
    lose(r["passes"][0], 7)
    s = ts.score(r, SHA, SIZE)
    assert s == {"status": "void", "why": ["inline round -2: warm-up lost more than 6 packets"]}


@pytest.mark.parametrize("which", [1, 2, 3, 26])
def test_one_lost_packet_in_an_aa_or_scored_pass_voids(which):
    r = good()
    lose(r["passes"][which], 1)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void"
    assert any("packets lost or the book diverged" in w for w in s["why"])


def test_a_warm_up_that_received_more_than_it_sent_voids():
    r = good()
    r["passes"][0]["packets_received"] = ts.INPUT_PACKETS + 1
    assert ts.score(r, SHA, SIZE)["status"] == "void"


def test_a_warm_up_still_needs_every_packet_sent_and_every_order_back():
    for key, value in (("packets_sent", ts.INPUT_PACKETS - 1), ("orders_back", 5)):
        r = good()
        r["passes"][0][key] = value
        assert ts.score(r, SHA, SIZE)["status"] == "void", key


def test_a_warm_up_pool_growth_or_failed_pin_still_voids():
    for key in ("growths", "pins_failed"):
        r = good()
        r["passes"][0][key] = 1
        assert ts.score(r, SHA, SIZE)["status"] == "void", key


@pytest.mark.parametrize("which", [1, 2, 3, 14, 26])
@pytest.mark.parametrize(("key", "ok", "bad"), [("reanchor_held", 623, 624), ("reanchors", 10, 11)])
def test_the_caps_edges_in_aa_and_scored_passes(which, key, ok, bad):
    r = good()
    r["passes"][which][key] = ok
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    r["passes"][which][key] = bad
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void"
    assert len(s["why"]) == 1 and ("re-anchors" in s["why"][0] or "re-timed" in s["why"][0])


def test_the_warm_up_over_both_caps_is_recorded_not_void():
    r = good()
    w = r["passes"][0]
    w.update(reanchors=40, reanchor_held=14_000, reanchor_ns=300_000_000)
    w.update(reanchor_max_ns=90_000_000, late_packets=14_561, late_under=500)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "scored"
    assert s["sender"]["warmup"] == {
        "packets_lost": 0,
        "late_packets": 14_561,
        "reanchors": 40,
        "reanchor_ns": 300_000_000,
        "reanchor_max_ns": 90_000_000,
        "reanchor_held": 14_000,
        "late_under": 500,
    }


def test_the_late_rule_still_applies_on_top_of_the_caps():
    r = good()
    r["passes"][5]["late_packets"] = 6_233
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void" and any("1% of packets" in w for w in s["why"])


def test_the_sender_block_totals_the_aa_and_scored_passes():
    r = good()
    r["passes"][1].update(reanchors=2, reanchor_ns=3_000_000, reanchor_max_ns=2_000_000)
    r["passes"][1]["reanchor_held"] = 150
    r["passes"][20].update(reanchors=1, reanchor_ns=1_500_000, reanchor_max_ns=1_500_000)
    r["passes"][20].update(reanchor_held=75, late_packets=400)
    r["passes"][0].update(reanchors=9, reanchor_ns=9_000_000, reanchor_max_ns=8_000_000)
    s = ts.score(r, SHA, SIZE)["sender"]["aa_and_scored"]
    assert s == {
        "passes": 26,
        "reanchors": 3,
        "reanchor_ns": 4_500_000,
        "reanchor_max_ns": 2_000_000,  # the warm-up's 8 ms is not in it
        "reanchor_held": 225,
        "reanchor_held_max_pass": 150,
        "late_under": 26 * 90,
        "late_packets_max_pass": 400,
    }


def test_a_run_with_no_reanchor_comes_out_zero_not_missing():
    s = ts.score(good(), SHA, SIZE)["sender"]["aa_and_scored"]
    assert (s["reanchors"], s["reanchor_ns"], s["reanchor_held"]) == (0, 0, 0)


@pytest.mark.parametrize(
    "change",
    [
        edit(["config", "drop_warmup"], 1),
        edit(["config", "reanchor_gaps"], 40),
        lambda r: r["config"].pop("drop_warmup"),
        lambda r: r["config"].pop("reanchor_gaps"),
    ],
    ids=["drop_warmup 1", "threshold 40", "no drop_warmup", "no threshold"],
)
def test_config_rules(change):
    r = good()
    change(r)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void" and len(s["why"]) == 1


@pytest.mark.parametrize("key", ts.SENDER_KEYS)
def test_a_pass_without_a_reanchor_field_is_void_not_a_crash(key):
    r = good()
    del r["passes"][9][key]
    s = ts.score(r, SHA, SIZE)
    assert s == {"status": "void", "why": ["inline round 1: no re-anchor fields"]}


def test_the_warm_up_must_be_the_one_first_pass():
    r = good()
    r["passes"][0], r["passes"][1] = r["passes"][1], r["passes"][0]
    assert ts.score(r, SHA, SIZE)["status"] == "void"
    r = good()
    r["passes"][5]["round"] = -2
    assert ts.score(r, SHA, SIZE)["status"] == "void"


def test_the_first_predictions_record_is_not_this_scorers_input():
    """The first prediction's results predate the re-anchor fields: given to this scorer
    they would be void, never scored (they are not given to it)."""
    r = good()
    for p in r["passes"]:
        for k in ts.SENDER_KEYS:
            del p[k]
    del r["config"]["reanchor_gaps"], r["config"]["drop_warmup"]
    assert ts.score(r, SHA, SIZE)["status"] == "void"


# ---------------------------------------------------------------- what prediction 3 adds


def test_the_ring_arm_is_ring_send_and_the_claims_are_seven():
    assert ts.RING == "ring_send"
    assert ts.ARMS == ("inline", "ring_send")
    assert ts.SEND_QUEUE_P99_BAND == (20_000, 300_000)  # the addendum's band
    assert ts.FEED_SHARE_MIN == 0.6
    assert ts.PRIMARY == ("5_send_backlog_moved", "6_end_to_end_no_worse")
    assert ts.CPUS == 4
    assert set(ts.score(good(), SHA, SIZE)["held"]) == {
        "1_per_message_handler_cost",
        "2_inline_start_to_encoded",
        "3_ring_send_over_inline",
        "4_kernel_context",
        "5_send_backlog_moved",
        "6_end_to_end_no_worse",
        "7_inline_tail_in_the_feed",
    }


@pytest.mark.parametrize(
    "sib",
    [
        ["0,2", "1,3", "0,2", "1,3"],  # the other numbering the dry runs saw
    ],
)
def test_the_other_sibling_numbering_scores_with_its_own_cpus(sib):
    r = good()
    r["host"]["thread_siblings"] = sib
    r["placement"].update(handler=0, strategy=1, sender=2, send=3)
    assert ts.score(r, SHA, SIZE)["status"] == "scored"


@pytest.mark.parametrize(
    "sib",
    [
        ["0", "1", "2", "3"],  # 4 cores, no SMT
        ["0-3", "0-3", "0-3", "0-3"],  # one core of 4 threads
        ["0-1", "0-1", "2", "3"],  # a core of 2 and two single cores
        ["0-1", "0-1", "2-3"],  # 3 entries for 4 CPUs
        ["0-1", "1-2", "2-3", "0,3"],  # four overlapping pairs: not 2 cores
        ["0", "1-3", "1-3", "1-3"],  # 2 cores, of 1 and 3 threads
        ["0-1", "0-1", "4-5", "4-5"],  # 2 cores of 2, but not CPUs 0 to 3
    ],
)
def test_anything_but_two_cores_of_two_threads_voids(sib):
    r = good()
    r["host"]["thread_siblings"] = sib
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "void"
    assert "not 2 physical cores x 2 SMT threads" in s["why"]


def set_p99(r, g, arm_, key, v):
    r["pooled"][g][arm_][key]["p99"] = v


# (arm, key, value that fails, claim); the default good() holds every claim
NEW_FAILS = [
    ("ring_send", "send_queue", 19_999, "5_send_backlog_moved"),
    ("ring_send", "send_queue", 300_001, "5_send_backlog_moved"),
    ("ring_send", "send_queue", 1_000_000, "5_send_backlog_moved"),  # a 1 ms backlog
    ("ring_send", "send_queue", 5_000_000, "5_send_backlog_moved"),  # the old edge
    ("ring_send", "send_queue", 0, "5_send_backlog_moved"),
    ("ring_send", "wire", 60_001, "6_end_to_end_no_worse"),
    ("inline", "feed_wait", 35_999, "7_inline_tail_in_the_feed"),
]


@pytest.mark.parametrize("g", ts.GROUPS)
@pytest.mark.parametrize("arm_,key,v,claim", NEW_FAILS)
def test_each_new_claim_fails_alone_in_either_group(g, arm_, key, v, claim):
    r = good()
    set_p99(r, g, arm_, key, v)
    s = ts.score(r, SHA, SIZE)
    assert s["status"] == "scored"
    assert s["held"][claim] is False
    assert s["held_count"] == 6, s["held"]
    other = [x for x in ts.GROUPS if x != g][0]
    assert s["held_by_group"][other][claim] is True


def test_the_new_claims_inclusive_edges_hold():
    r = good()
    set_p99(r, "inline_first", "ring_send", "send_queue", 20_000)
    set_p99(r, "ring_first", "ring_send", "send_queue", 300_000)
    for g in ts.GROUPS:
        set_p99(r, g, "ring_send", "wire", 60_000)  # equal to inline's p99
        set_p99(r, g, "inline", "feed_wait", 36_000)  # exactly 0.6 x 60,000
    s = ts.score(r, SHA, SIZE)
    assert s["held_count"] == 7, s["held_by_group"]


def test_claim_6_reads_p99_not_p50_and_claim_7_reads_the_inline_arm():
    r = good()
    for g in ts.GROUPS:
        r["pooled"][g]["ring_send"]["wire"]["p50"] = 10**9  # p50 not read by claim 6
        r["pooled"][g]["ring_send"]["feed_wait"]["p99"] = 1  # claim 7 reads inline's
        r["pooled"][g]["inline"]["send_queue"]["p99"] = 10**9  # claim 5 reads ring_send's
    s = ts.score(r, SHA, SIZE)
    assert s["held_count"] == 7, s["held_by_group"]


def test_the_figures_carry_the_new_fields():
    f = ts.score(good(), SHA, SIZE)["figures"]["inline_first"]
    assert f["ring_send_send_queue_p50"] == 5_000
    assert f["ring_send_send_queue_p99"] == 100_000
    assert f["ring_send_wire_p99"] == 60_000
    assert f["inline_wire_p99"] == 60_000
    assert f["inline_feed_wait_p99"] == 54_000
    assert f["ring_send_feed_wait_p99"] == 54_000
    assert f["ring_send_send_p50"] == 2_000
    assert f["ring_send_book_to_decision_p99"] == 30


def test_the_threads_block_totals_aa_and_scored_passes_per_arm():
    r = good()
    r["passes"][0]["strategy_nivcsw"] = 1_000  # the warm-up is not in it
    r["passes"][1]["receiver_nivcsw"] = 7  # A/A, inline
    r["passes"][4]["send_nivcsw"] = 3  # round 0, ring_send
    r["passes"][5]["send_nivcsw"] = 4  # round 0, ring_send
    r["passes"][6]["sender_nvcsw"] = 2  # round 0, inline
    t = ts.score(r, SHA, SIZE)["threads"]
    assert t["inline"]["passes"] == 2 + 12 and t["ring_send"]["passes"] == 12
    assert t["inline"]["receiver_nivcsw"] == 7
    assert t["inline"]["sender_nvcsw"] == 2
    assert t["ring_send"]["send_nivcsw"] == 7
    assert t["inline"]["strategy_nivcsw"] == 0 and t["ring_send"]["strategy_nivcsw"] == 0


def test_prediction_2s_record_is_void_here():
    """Prediction 2's record (the old ring arm) given to this scorer: void, never scored."""
    rec = json.loads((REPO / "bench" / "results" / "itch-t2t-bx-2-20261224.json").read_text())
    a = rec["attempts"][0]
    s = ts.score(a["result"], a["input_check"]["sha256"], a["input_check"]["bytes"])
    assert s["status"] == "void"
    assert "ring arm missing or not ring_send" in s["why"]


def test_the_primary_is_claims_5_and_6_together():
    s = ts.score(good(), SHA, SIZE)
    assert s["primary"] == ["5_send_backlog_moved", "6_end_to_end_no_worse"]
    assert s["primary_held"] is True


@pytest.mark.parametrize(
    "arm_,key,v",
    [("ring_send", "send_queue", 19_999), ("ring_send", "wire", 60_001)],
)
def test_the_primary_fails_if_claim_5_or_6_fails_in_one_group(arm_, key, v):
    r = good()
    set_p99(r, "ring_first", arm_, key, v)
    s = ts.score(r, SHA, SIZE)
    assert s["primary_held"] is False


@pytest.mark.parametrize(
    "edits",
    [{"r99": 27_001}, {"i50": 39, "r50": 156}, {"pm99": 2_001}, {"send": 499}],
)
def test_claims_1_to_4_do_not_move_the_primary(edits):
    r = good()
    set_group(r, "inline_first", **edits)
    s = ts.score(r, SHA, SIZE)
    assert s["held_count"] == 6 and s["primary_held"] is True


def test_claim_7_does_not_move_the_primary():
    r = good()
    set_p99(r, "inline_first", "inline", "feed_wait", 35_999)
    s = ts.score(r, SHA, SIZE)
    assert s["held"]["7_inline_tail_in_the_feed"] is False and s["primary_held"] is True


@pytest.mark.parametrize("arm_", ["inline", "ring_send"])
@pytest.mark.parametrize("key", ["send_queue", "feed_wait"])
def test_a_missing_new_interval_is_void_not_a_crash(arm_, key):
    r = good()
    del r["pooled"]["ring_first"][arm_][key]
    s = ts.score(r, SHA, SIZE)
    assert s == {"status": "void", "why": [f"ring_first {arm_} {key}: not 1,267,326 samples"]}


def test_park_counts_balance_at_their_edges():
    """attempts == cancels + wakes exactly, and waits may equal wakes: neither voids."""
    r = good()
    p = r["passes"][4]
    p.update(send_park_attempts=7, send_park_cancels=0, send_parks=7, send_wakes=7)
    assert ts.score(r, SHA, SIZE)["status"] == "scored"
    p.update(send_parks=8)
    assert ts.score(r, SHA, SIZE)["why"] == ["ring_send round 0: park counts do not balance"]


def test_the_threads_block_totals_the_park_counts():
    t = ts.score(good(), SHA, SIZE)["threads"]
    assert t["ring_send"]["send_parks"] == 6 * 12 and t["ring_send"]["send_wakes"] == 7 * 12
    assert t["inline"]["send_park_attempts"] == 0
