"""scripts/auction_faults_score.py: the log table read from a hand-written exchange log,
and the claims' verdicts on a made-up runner result in the scored configuration: each
claim holds on it, holds at its bound and fails one unit past it in every phase it reads,
fails when its figure is missing, and every bound is the number the prediction states
(bench/predictions/2026-12-23-auction-faults.md), so a changed constant fails here."""

from __future__ import annotations

import copy
import importlib.util
import json
import struct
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


sc = load("auction_faults_score")


def reg(adv: int, budget: int) -> bytes:
    return b"R" + struct.pack("<Iq", adv, budget)


def auction(seq: int, bids: list[tuple[int, int]], sold: int, winner: int, price: int) -> bytes:
    body = struct.pack("<QqI", seq, 200_000, len(bids))
    body += b"".join(struct.pack("<Iq", a, p) for a, p in bids)
    return b"A" + body + struct.pack("<BIq", sold, winner, price)


def test_log_table_reads_spend_per_day_and_first_bids(tmp_path):
    log = tmp_path / "auctions.bin"
    data = reg(0, 100) + reg(1, 200)
    data += auction(1, [(0, 50), (1, 40)], 1, 0, 40)  # day 0
    data += auction(2, [(0, 30)], 1, 0, 25)  # day 0
    data += auction(3, [(0, 30), (1, 60)], 1, 1, 30)  # day 1
    data += auction(4, [], 0, 0, 0)  # day 1, unsold
    data += auction(5, [(1, 70)], 1, 1, 20)  # day 2
    log.write_bytes(data)
    t = sc.log_table(log, day=2, anchors=[1, 3])
    assert t["auctions"] == 5 and t["seqs_in_order"] is True
    assert t["advertisers"] == [0, 1] and t["budgets"] == [100, 200]
    assert t["auctions_per_day"] == [2, 2, 1]
    assert t["spend"] == [[65, 0], [0, 30], [0, 20]]
    # From seq 1 (exclusive): advertiser 0 bids at seq 2, advertiser 1 at seq 3.
    assert t["first_bid_after"]["1"] == {"0": 1, "1": 2}
    assert t["first_bid_after"]["3"] == {"0": None, "1": 2}
    assert len(t["sha256"]) == 64


def test_log_table_flags_a_gap_in_seqs(tmp_path):
    log = tmp_path / "auctions.bin"
    log.write_bytes(reg(0, 100) + auction(1, [], 0, 0, 0) + auction(3, [], 0, 0, 0))
    assert sc.log_table(log, day=10, anchors=[])["seqs_in_order"] is False


RATE, DAY, TMAX = 2000, 400_000, 50
ADVS = list(range(8))
BUDGET = 1_000_000
BEFORE, AFTER = 240_000, 160_000  # fault_end x DAY, the rest of the day

COMMIT = "0123456789abcdef0123456789abcdef01234567"  # the scored commit, given to build

# The prediction's numbers, typed here from its text (not read from the scorer): the
# harness's whole args dict for `--mode week` with its defaults on an offload runner.
PREDICTION_CONFIG = {
    "build": "/home/runner/work/offload/offload/build",
    "mode": "week",
    "rate": 2000,
    "day": 400_000,
    "days": 7,
    "calib": 100_000,
    "fractions": "0.5,0.4,0.4,0.5",
    "local_fraction": 0.5,
    "faults": True,
    "fault_at": 0.4,
    "fault_end": 0.6,
    "flaky_drop": 0.05,
    "slow_ms": 80,
    "tmax_ms": 50,
    "pacing_interval": 1000,
    "breaker_failures": 5,
    "breaker_ms": 1000,
    "threads": 512,
    "schedule": "even",
    "burst_day": 5,
    "burst_threads": 64,
    "rates": [2000, 5000, 10000, 20000],
    "seconds": 5.0,
    "repeat": 1,
    "keep_log": False,
    "timeout": 1800.0,
}
NAMES = ["d0", "d1-before", "d1-after", "d2", "d3-before", "d3-after", "d4", "d5", "d6"]
EVEN = [i for i, n in enumerate(NAMES) if n != "d5"]
BURST = NAMES.index("d5")


def test_bounds_are_the_numbers_the_prediction_states():
    assert sc.SCORED_CONFIG == PREDICTION_CONFIG
    assert [n for n, _ in sc.PHASES] == NAMES
    assert [k for _, k in sc.PHASES] == ["burst" if n == "d5" else "even" for n in NAMES]
    assert sc.RTT_P999_US_MAX == 54_525
    assert sc.RTT_MAX_US_MAX == 70_000
    assert (sc.FAULT_FACTOR, sc.FAULT_SLACK, sc.STALL_SKIP_MIN) == (1.5, 10, 0.9)
    assert sc.RECOVERY_S == 2.5
    assert sc.HEALTHY_FAIL_MAX == 0.001
    assert sc.FLAKY_BAND == (0.045, 0.055) and sc.FLAKY_SKIP_MAX == 0.05
    assert sc.BURST_SKIP_MIN == 0.05
    assert sc.PACING_DEV_MAX == 0.01 and sc.PACING_DEV_PCT == 1
    assert sc.RUNNERS == 3
    assert sc.KEEP_UP == 0.98
    assert (sc.B0, sc.B1, sc.B2, sc.B3) == (4, 5, 6, 7)


def phase_row(i, count, deltas):
    name = NAMES[i]
    return {
        "phase": name,
        "day": int(name[1]),
        "count": count,
        "offered_per_s": RATE,
        "schedule": "burst" if i == BURST else "even",
        "rc": 0,
        "loadgen": {
            "ok": count,
            "errors": 0,
            "auctions_per_s": RATE * 0.999,
            "rtt_us": {"p999": 50_331, "max": 55_000},
        },
        "delta": deltas,
        # The server's own counters, deliberately off (90% of budget): claim 10 must read
        # spend from the log, never from these.
        "stats": {
            "bidders": {str(a): {"spent": int(0.9 * BUDGET), "budget": BUDGET} for a in ADVS}
        },
    }


def healthy(req):
    d = {
        str(a): {"req": req, "timeouts": 0, "errors": 0, "skipped": 0, "spent": int(0.9 * BUDGET)}
        for a in (sc.B0, sc.B1, sc.B2)
    }
    d[str(sc.B1)]["timeouts"] = req // 20
    return d


def made_up() -> dict:
    rows, recov, seq = [], [], 0
    for i, name in enumerate(NAMES):
        count = BEFORE if name.endswith("before") else AFTER if name.endswith("after") else DAY
        dl = healthy(count)
        if name == "d1-before":
            dl[str(sc.B2)].update(timeouts=150, skipped=79_000, req=count - 79_000)
        if name == "d3-before":
            dl[str(sc.B2)].update(errors=60, skipped=79_000, req=count - 79_000)
        if i == BURST:
            dl[str(sc.B1)].update(skipped=DAY // 5, req=DAY - DAY // 5)
        if name.endswith("after"):
            recov.append({"phase": name, "seq_start": seq})
        rows.append(phase_row(i, count, dl))
        seq += count
    spend = [[int(BUDGET * 0.998)] * 7 + [0] for _ in range(7)]
    first = {str(r["seq_start"]): {str(a): 100 for a in ADVS} for r in recov}
    return {
        "args": json.loads(json.dumps(PREDICTION_CONFIG)),
        "commit": COMMIT,
        "cpu_model": "made up",
        "disks": ["nvme0n1 made up 150G 0"],
        "work_device": "/dev/nvme0n1p1",
        "partial": False,
        "rounds": [{"phase": "calib"}] + rows,
        "recovery": recov,
        "log_replay": {"identical": True},
        "log_table": {
            "auctions": 7 * DAY,
            "seqs_in_order": True,
            "advertisers": ADVS,
            "budgets": [BUDGET] * 8,
            "spend": spend,
            "first_bid_after": first,
        },
    }


def row(raw, i):
    return raw["rounds"][1 + i]


def claims(raw, commit=COMMIT):
    return sc.claims_for(sc.summarize(raw, commit))


def edit(fn):
    raw = made_up()
    fn(raw)
    return claims(raw)


def test_made_up_result_holds_every_claim():
    c = claims(made_up())
    assert sorted(c, key=int) == [str(k) for k in range(1, 12)]
    assert all(c.values()), c


def test_config_dependent_bounds_come_from_the_scored_config():
    s = sc.summarize(made_up(), COMMIT)
    assert s["fault_bound"] == 215  # 1.5 x 2,000 x 55 ms + 40 s / 1 s + 10
    assert s["fault_expected_auctions"] == pytest.approx(80_000)
    assert s["recovery_bound"] == 5_000  # 2,000/s x 2.5 s
    assert s["expected"] == 2_800_000


@pytest.mark.parametrize("key", sorted(PREDICTION_CONFIG))
def test_another_config_is_not_the_scored_run(key):
    v = PREDICTION_CONFIG[key]
    if isinstance(v, bool):
        other = not v
    elif isinstance(v, str):
        other = v + "x"
    elif isinstance(v, list):
        other = v + [1]
    else:
        other = v * 2
    assert not any(edit(lambda r: r["args"].update({key: other})).values())
    assert not any(edit(lambda r: r["args"].pop(key)).values())


@pytest.mark.parametrize(
    ("key", "other"),
    [("faults", 1), ("rate", 2000.0), ("day", 400_000.0), ("timeout", 1800), ("seconds", 5)],
)
def test_the_same_value_of_another_type_is_another_config(key, other):
    assert other == PREDICTION_CONFIG[key]  # equal in Python, not the same args
    assert not any(edit(lambda r: r["args"].update({key: other})).values())


@pytest.mark.parametrize("extra", ["foo", "keep_log2", "out"])
def test_an_extra_arg_is_another_config(extra):
    assert not any(edit(lambda r: r["args"].update({extra: None})).values())


def test_args_that_are_not_a_dict_fail_every_claim():
    assert not any(edit(lambda r: r.update(args=list(PREDICTION_CONFIG.items()))).values())


def test_another_commit_fails_every_claim():
    assert not any(claims(made_up(), "0967a6f55d1a4edd9c2b1c6907ca4cab76a09553").values())
    assert not any(claims(made_up(), None).values())
    assert not any(edit(lambda r: r.pop("commit")).values())
    # No scored commit given and none recorded is not a match.
    raw = made_up()
    raw.pop("commit")
    assert not any(claims(raw, None).values())


def test_a_partial_result_fails_every_claim():
    assert not any(edit(lambda r: r.update(partial=True)).values())
    assert not any(edit(lambda r: r.pop("partial")).values())
    assert not any(edit(lambda r: r.update(partial=None)).values())


@pytest.mark.parametrize("i", range(len(NAMES)))
def test_a_dropped_phase_fails_every_claim(i):
    assert not any(edit(lambda r: r["rounds"].pop(1 + i)).values())


@pytest.mark.parametrize("i", range(len(NAMES) - 1))
def test_phases_out_of_order_fail_every_claim(i):
    def swap(r):
        a, b = r["rounds"][1 + i], r["rounds"][2 + i]
        r["rounds"][1 + i], r["rounds"][2 + i] = b, a

    assert not any(edit(swap).values())


def test_a_run_killed_in_d6_fails_every_claim():
    # The harness writes after every phase; a runner lost in d6 leaves 8 phases, partial.
    assert not any(edit(lambda r: r["rounds"].pop()).values())


def test_claims_2_3_11_need_figures_when_the_gates_pass():
    s = sc.summarize(made_up(), COMMIT)
    for key, claim in (("rtt_p999_us_even", "2"), ("rtt_max_us_even", "3"), ("keep_up", "11")):
        t = dict(s, **{key: []})
        assert not sc.claims_for(t)[claim]
        assert sc.claims_for(s)[claim]


def test_the_summary_records_commit_and_disks():
    s = sc.summarize(made_up(), COMMIT)
    assert s["commit"] == COMMIT and s["commit_ok"] is True
    assert s["disks"] == ["nvme0n1 made up 150G 0"] and s["work_device"] == "/dev/nvme0n1p1"


def test_claim_1_needs_every_phase_answered_logged_and_replayed():
    assert not edit(lambda r: row(r, 3)["loadgen"].update(errors=1))["1"]
    assert not edit(lambda r: row(r, 2).update(rc=1))["1"]
    assert not edit(lambda r: r["log_table"].update(auctions=7 * DAY - 1))["1"]
    assert not edit(lambda r: r["log_table"].update(seqs_in_order=False))["1"]
    assert not edit(lambda r: r["log_replay"].update(identical=False))["1"]
    assert not edit(lambda r: r.update(partial=True))["1"]
    assert not edit(lambda r: r.pop("partial"))["1"]
    assert not edit(lambda r: row(r, 4)["loadgen"].update(ok=BEFORE - 1))["1"]


@pytest.mark.parametrize("i", range(len(NAMES)))
def test_claim_1_needs_every_phase_in_order(i):
    assert not edit(lambda r: r["rounds"].pop(1 + i))["1"]
    assert not edit(lambda r: row(r, i).update(phase="x"))["1"]
    flip = "even" if i == BURST else "burst"
    assert not edit(lambda r: row(r, i).update(schedule=flip))["1"]


@pytest.mark.parametrize("i", EVEN)
def test_claim_2_p999_in_every_even_phase(i):
    assert edit(lambda r: row(r, i)["loadgen"]["rtt_us"].update(p999=54_525))["2"]
    assert not edit(lambda r: row(r, i)["loadgen"]["rtt_us"].update(p999=54_526))["2"]
    assert not edit(lambda r: row(r, i)["loadgen"]["rtt_us"].pop("p999"))["2"]


@pytest.mark.parametrize("i", EVEN)
def test_claim_3_largest_rtt_in_every_even_phase(i):
    assert edit(lambda r: row(r, i)["loadgen"]["rtt_us"].update(max=70_000))["3"]
    assert not edit(lambda r: row(r, i)["loadgen"]["rtt_us"].update(max=70_001))["3"]


def test_claims_2_and_3_skip_the_burst_day():
    c = edit(lambda r: row(r, BURST)["loadgen"]["rtt_us"].update(p999=99_000, max=99_000))
    assert c["2"] and c["3"]


@pytest.mark.parametrize(
    ("claim", "name", "key"), [("4", "d1-before", "timeouts"), ("5", "d3-before", "errors")]
)
def test_claims_4_and_5_fault_failures_and_skips(claim, name, key):
    i = NAMES.index(name)

    def b2(r):
        return row(r, i)["delta"][str(sc.B2)]

    assert edit(lambda r: b2(r).update({key: 215}))[claim]
    assert not edit(lambda r: b2(r).update({key: 216}))[claim]
    assert edit(lambda r: b2(r).update(skipped=72_000))[claim]
    assert not edit(lambda r: b2(r).update(skipped=71_999))[claim]
    assert not edit(lambda r: b2(r).pop(key))[claim]
    assert not edit(lambda r: row(r, i)["delta"].pop(str(sc.B2)))[claim]


@pytest.mark.parametrize("k", [0, 1])
def test_claim_6_recovery_after_each_fault(k):
    def b2(r, v):
        seq0 = str(r["recovery"][k]["seq_start"])
        r["log_table"]["first_bid_after"][seq0][str(sc.B2)] = v

    assert edit(lambda r: b2(r, 5_000))["6"]
    assert not edit(lambda r: b2(r, 5_001))["6"]
    assert not edit(lambda r: b2(r, None))["6"]
    assert not edit(lambda r: r["recovery"].pop(k))["6"]


@pytest.mark.parametrize("i", EVEN)
@pytest.mark.parametrize("key", ["timeouts", "errors"])
def test_claim_7_healthy_bidder_in_every_even_phase(i, key):
    # B0 requests over the even phases: 6 days x 400,000; 0.1% = 2,400.
    assert edit(lambda r: row(r, i)["delta"][str(sc.B0)].update({key: 2_400}))["7"]
    assert not edit(lambda r: row(r, i)["delta"][str(sc.B0)].update({key: 2_401}))["7"]


def test_claim_7_reads_requests_not_auctions():
    # Real runs ask a bidder on fewer auctions than were run (req = auctions - skipped).
    # B0 asked on 300,000 of each even day's auctions (pro rata in the split days): the
    # share's denominator is its requests, 6 x 300,000 = 1,800,000; 0.1% = 1,800.
    def fewer(r):
        for i in EVEN:
            d = row(r, i)["delta"][str(sc.B0)]
            d["req"] = d["req"] * 3 // 4
            d["skipped"] = row(r, i)["count"] - d["req"]

    def put(n):
        def f(r):
            fewer(r)
            row(r, 0)["delta"][str(sc.B0)]["timeouts"] = n

        return f

    assert edit(put(1_800))["7"]
    assert not edit(put(1_801))["7"]


def test_claim_7_skips_the_burst_day():
    assert edit(lambda r: row(r, BURST)["delta"][str(sc.B0)].update(timeouts=10_000))["7"]


def set_b1_share(r, k):
    for i in EVEN:
        d = row(r, i)["delta"][str(sc.B1)]
        d["timeouts"] = round(d["req"] * k)


@pytest.mark.parametrize("i", EVEN)
def test_claim_8_flaky_band_edges_in_every_even_phase(i):
    def at(k, nudge):
        def f(r):
            set_b1_share(r, k)
            row(r, i)["delta"][str(sc.B1)]["timeouts"] += nudge

        return f

    assert edit(at(0.045, 0))["8"]
    assert not edit(at(0.045, -1))["8"]
    assert edit(at(0.055, 0))["8"]
    assert not edit(at(0.055, 1))["8"]


@pytest.mark.parametrize("i", EVEN)
def test_claim_8_flaky_skips_in_every_even_phase(i):
    # Even-phase auctions: 2,400,000; 5% = 120,000.
    assert edit(lambda r: row(r, i)["delta"][str(sc.B1)].update(skipped=120_000))["8"]
    assert not edit(lambda r: row(r, i)["delta"][str(sc.B1)].update(skipped=120_001))["8"]


@pytest.mark.parametrize(
    ("k", "nudge", "holds"),
    [(0.045, 0, True), (0.045, -1, False), (0.055, 0, True), (0.055, 1, False)],
)
def test_claim_8_reads_requests_not_auctions(k, nudge, holds):
    # B1 skipped on 4% of each even phase's auctions, asked on the rest: its timeout share
    # is over those requests (an auctions denominator would put 4.5% of requests at 4.32%).
    def f(r):
        for i in EVEN:
            d = row(r, i)["delta"][str(sc.B1)]
            d["skipped"] = row(r, i)["count"] // 25
            d["req"] = row(r, i)["count"] - d["skipped"]
        set_b1_share(r, k)
        row(r, 0)["delta"][str(sc.B1)]["timeouts"] += nudge

    assert edit(f)["8"] is holds


def test_claim_8_skips_the_burst_day():
    assert edit(lambda r: row(r, BURST)["delta"][str(sc.B1)].update(skipped=300_000))["8"]


def test_claim_9_the_burst_day_shows_the_breakers_limit():
    assert edit(lambda r: row(r, BURST)["delta"][str(sc.B1)].update(skipped=20_000))["9"]
    assert not edit(lambda r: row(r, BURST)["delta"][str(sc.B1)].update(skipped=19_999))["9"]
    assert not edit(lambda r: row(r, BURST)["delta"].pop(str(sc.B1)))["9"]


@pytest.mark.parametrize("day", range(7))
@pytest.mark.parametrize("adv", [0, 1, 2, 3, 4, 5, 6])
def test_claim_10_every_advertiser_day_from_the_log(day, adv):
    def put(v):
        return lambda r: r["log_table"]["spend"][day].__setitem__(adv, v)

    assert edit(put(990_000))["10"]  # exactly 1%, compared in integers
    assert not edit(put(989_999))["10"]
    assert edit(put(1_000_000))["10"]
    assert not edit(put(1_000_001))["10"]  # over budget


def test_claim_10_needs_integer_micros_from_the_log():
    assert not edit(lambda r: r["log_table"]["spend"][2].__setitem__(0, 998_000.0))["10"]
    assert not edit(lambda r: r["log_table"]["budgets"].__setitem__(0, 1_000_000.0))["10"]
    assert not edit(lambda r: r["log_table"]["budgets"].__setitem__(1, 0))["10"]


def test_claim_10_excludes_b3_only_and_needs_every_day():
    assert edit(lambda r: [d.__setitem__(sc.B3, 0) for d in r["log_table"]["spend"]])["10"]
    assert not edit(lambda r: r["log_table"]["spend"].pop())["10"]
    assert not edit(lambda r: r.pop("log_table"))["10"]


def test_claim_10_ignores_the_servers_spend_counters():
    def counters_right(r):
        for x in r["rounds"][1:]:
            for d in x["delta"].values():
                d["spent"] = BUDGET
            for b in x["stats"]["bidders"].values():
                b["spent"] = BUDGET

    def log_wrong(r):
        counters_right(r)
        r["log_table"]["spend"][3][sc.B0] = int(0.95 * BUDGET)

    assert not edit(log_wrong)["10"]


@pytest.mark.parametrize("i", range(len(NAMES)))
def test_claim_11_every_phase_keeps_up_against_the_configs_rate(i):
    assert edit(lambda r: row(r, i)["loadgen"].update(auctions_per_s=1_960))["11"]
    assert not edit(lambda r: row(r, i)["loadgen"].update(auctions_per_s=1_959.9))["11"]
    # The bound is 0.98 x the config's R, not x what the phase says it offered.
    assert not edit(
        lambda r: (
            row(r, i).update(offered_per_s=1_000),
            row(r, i)["loadgen"].update(auctions_per_s=1_500),
        )
    )["11"]


def build_doc(tmp_path, raws, commit=COMMIT):
    specs = []
    for k, (run, raw) in enumerate(raws):
        path = tmp_path / f"raw{k}.json"
        if raw is not None:
            path.write_text(raw if isinstance(raw, str) else json.dumps(raw))
        specs.append(f"{run}={path}")
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--commit", commit, *specs]) == 0
    return out, json.loads(out.read_text())


def three():
    return [("a", made_up()), ("b", made_up()), ("c", made_up())]


def test_three_good_runners_hold_every_claim(tmp_path):
    out, doc = build_doc(tmp_path, three())
    assert doc["runners_ok"] is True and all(doc["claims"].values())
    assert sorted(doc["claims"], key=int) == [str(k) for k in range(1, 12)]
    assert sc.main(["check", str(out)]) == 0


@pytest.mark.parametrize(
    "runs", [["a"], ["a", "b"], ["a", "b", "b"], ["a", "b", "c", "c"], ["a", "b", "c", "d"]]
)
def test_exactly_three_distinct_runners(tmp_path, runs):
    _, doc = build_doc(tmp_path, [(r, made_up()) for r in runs])
    assert doc["runners_ok"] is False
    assert not any(doc["claims"].values())
    assert all(all(p["claims"].values()) for p in doc["runners"])


def test_build_needs_the_commit(tmp_path):
    raw = tmp_path / "raw.json"
    raw.write_text(json.dumps(made_up()))
    assert sc.main(["build", str(tmp_path / "o.json"), f"a={raw}"]) == 2


def test_a_foreign_commit_fails_that_runner(tmp_path):
    raws = three()
    raws[1][1]["commit"] = "0967a6f55d1a4edd9c2b1c6907ca4cab76a09553"
    _, doc = build_doc(tmp_path, raws)
    assert not any(doc["runners"][1]["claims"].values())
    assert not any(doc["claims"].values())
    _, doc = build_doc(tmp_path, three(), commit="0967a6f55d1a4edd9c2b1c6907ca4cab76a09553")
    assert not any(doc["claims"].values())


@pytest.mark.parametrize(
    "bad", [None, "", '{"args": {"mode": "we', "[1, 2]", '"text"', "null", "\xff"]
)
def test_a_missing_empty_truncated_or_non_object_raw_scores_as_empty(tmp_path, bad):
    raws = three()
    raws[2] = ("c", bad)
    out, doc = build_doc(tmp_path, raws)
    assert doc["raw"][2]["raw"] == {}
    assert not any(doc["runners"][2]["claims"].values())
    assert not any(doc["claims"].values())
    assert sc.main(["check", str(out)]) == 0


def test_check_catches_an_edited_raw_result(tmp_path):
    out, doc = build_doc(tmp_path, three())
    bad = copy.deepcopy(doc)
    bad["raw"][0]["raw"]["log_table"]["spend"][0][0] = 0
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1


def test_check_catches_a_summary_figure_that_leaves_the_verdicts(tmp_path):
    out, doc = build_doc(tmp_path, three())
    bad = copy.deepcopy(doc)
    assert bad["runners"][0]["summary"]["stall_b2_timeouts"] == 150
    bad["runners"][0]["summary"]["stall_b2_timeouts"] = 151
    assert sc.claims_for(bad["runners"][0]["summary"]) == doc["runners"][0]["claims"]
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1


@pytest.mark.parametrize(("key", "value"), [("commit", "x"), ("runners_ok", False), ("claims", {})])
def test_check_catches_an_edited_top_level_field(tmp_path, key, value):
    out, doc = build_doc(tmp_path, three())
    doc[key] = value
    out.write_text(json.dumps(doc))
    assert sc.main(["check", str(out)]) == 1


def test_check_catches_edited_disks(tmp_path):
    out, doc = build_doc(tmp_path, three())
    doc["runners"][1]["summary"]["disks"] = ["sda Virtual Disk 150G 1"]
    out.write_text(json.dumps(doc))
    assert sc.main(["check", str(out)]) == 1


def test_a_claim_holds_only_if_it_holds_on_every_runner():
    raws = three()
    raws[1][1]["log_replay"]["identical"] = False
    s = sc.score([{"run": r, "raw": x} for r, x in raws], COMMIT)
    assert s["claims"]["1"] is False
    assert all(v for k, v in s["claims"].items() if k != "1")
