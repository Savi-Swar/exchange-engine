"""scripts/auction_faults_score.py: the log table read from a hand-written exchange log,
and the claims' verdicts on a made-up runner result: each claim holds on it, fails just
past its bound, fails when its figure is missing, and `check` catches an edited result."""

from __future__ import annotations

import copy
import importlib.util
import json
import struct
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sc = load("auction_faults_score")

RATE, DAY, TMAX, WINDOW_MS = 2000, 100_000, 50, 1000
ADVS = list(range(8))
BUDGET = 1_000_000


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


def phase_row(name, day, count, schedule="even", deltas=None, p999=50_331, rate=RATE):
    return {
        "phase": name,
        "day": day,
        "count": count,
        "offered_per_s": rate,
        "schedule": schedule,
        "rc": 0,
        "loadgen": {
            "ok": count,
            "errors": 0,
            "auctions_per_s": rate * 0.999,
            "rtt_us": {"p999": p999, "max": 55_000},
        },
        "delta": deltas or {},
    }


def healthy(req):
    return {
        str(sc.B0): {"req": req, "timeouts": 0, "errors": 0, "skipped": 0},
        str(sc.B1): {"req": req, "timeouts": req // 20, "errors": 0, "skipped": 0},
        str(sc.B2): {"req": req, "timeouts": 0, "errors": 0, "skipped": 0},
    }


def made_up() -> dict:
    cut = int(0.6 * DAY)
    rows = []
    seq = 0
    recov = []
    for d in range(7):
        if d in (1, 3):
            dl = healthy(cut)
            if d == 1:
                dl[str(sc.B2)] = {"req": cut, "timeouts": 150, "errors": 0, "skipped": 19_000}
            else:
                dl[str(sc.B2)] = {"req": cut, "timeouts": 0, "errors": 40, "skipped": 19_000}
            rows.append(phase_row(f"d{d}-before", d, cut, deltas=dl))
            seq += cut
            rows.append(phase_row(f"d{d}-after", d, DAY - cut, deltas=healthy(DAY - cut)))
            recov.append({"phase": f"d{d}-after", "seq_start": seq})
            seq += DAY - cut
        else:
            sched = "burst" if d == 5 else "even"
            dl = healthy(DAY)
            if d == 5:
                dl[str(sc.B1)]["skipped"] = DAY // 10
            rows.append(phase_row(f"d{d}", d, DAY, schedule=sched, deltas=dl))
            seq += DAY
    spend = [[int(BUDGET * 0.998)] * 7 + [0] for _ in range(7)]
    first = {str(r["seq_start"]): {str(a): 100 for a in ADVS} for r in recov}
    return {
        "args": {
            "rate": RATE,
            "tmax_ms": TMAX,
            "breaker_ms": WINDOW_MS,
            "day": DAY,
            "days": 7,
            "fault_at": 0.4,
            "fault_end": 0.6,
        },
        "cpu_model": "made up",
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


def claims(raw):
    return sc.claims_for(sc.summarize(raw))


def test_made_up_result_holds_every_claim():
    assert all(claims(made_up()).values()), claims(made_up())


def edit(path_fn):
    raw = made_up()
    path_fn(raw)
    return claims(raw)


def test_claim_1_needs_every_auction_answered_logged_and_replayed():
    assert not edit(lambda r: r["rounds"][3]["loadgen"].update(errors=1))["1"]
    assert not edit(lambda r: r["log_table"].update(auctions=7 * DAY - 1))["1"]
    assert not edit(lambda r: r["log_table"].update(seqs_in_order=False))["1"]
    assert not edit(lambda r: r["log_replay"].update(identical=False))["1"]
    assert not edit(lambda r: r["rounds"][2].update(rc=1))["1"]


def burst_index():
    return next(i for i, x in enumerate(made_up()["rounds"]) if x.get("schedule") == "burst")


def test_claim_2_reads_every_even_phase_but_not_the_burst_day():
    over = sc.RTT_P999_US_MAX + 1
    assert edit(lambda r: r["rounds"][1]["loadgen"]["rtt_us"].update(p999=sc.RTT_P999_US_MAX))["2"]
    assert not edit(lambda r: r["rounds"][1]["loadgen"]["rtt_us"].update(p999=over))["2"]
    assert edit(lambda r: r["rounds"][burst_index()]["loadgen"]["rtt_us"].update(p999=over))["2"]
    assert not edit(lambda r: r["rounds"][1]["loadgen"]["rtt_us"].pop("p999"))["2"]


def test_claim_3_largest_rtt_of_even_phases():
    over = sc.RTT_MAX_US_MAX + 1
    assert edit(lambda r: r["rounds"][2]["loadgen"]["rtt_us"].update(max=sc.RTT_MAX_US_MAX))["3"]
    assert not edit(lambda r: r["rounds"][2]["loadgen"]["rtt_us"].update(max=over))["3"]
    assert edit(lambda r: r["rounds"][burst_index()]["loadgen"]["rtt_us"].update(max=over))["3"]


def stall(raw):
    return next(x for x in raw["rounds"] if x.get("phase") == "d1-before")


def kill(raw):
    return next(x for x in raw["rounds"] if x.get("phase") == "d3-before")


def test_claims_4_and_5_bound_the_fault_failures_and_need_the_skips():
    s = sc.summarize(made_up())
    bound = s["fault_bound"]
    assert bound == (
        sc.FAULT_FACTOR * RATE * (TMAX + 5) / 1000 + 0.2 * DAY / RATE / 1 + sc.FAULT_SLACK
    )
    at = int(bound)
    few = int(sc.STALL_SKIP_MIN * 0.2 * DAY) - 1
    for claim, which, key in (("4", stall, "timeouts"), ("5", kill, "errors")):
        assert edit(lambda r, w=which, k=key: w(r)["delta"][str(sc.B2)].update({k: at}))[claim]
        assert not edit(lambda r, w=which, k=key: w(r)["delta"][str(sc.B2)].update({k: at + 1}))[
            claim
        ]
        assert not edit(lambda r, w=which: w(r)["delta"][str(sc.B2)].update(skipped=few))[claim]
        assert not edit(lambda r, w=which: w(r)["delta"].pop(str(sc.B2)))[claim]


def test_claim_6_recovery_within_rate_times_the_bound_in_auctions():
    seq0 = str(made_up()["recovery"][0]["seq_start"])
    lim = int(RATE * sc.RECOVERY_S)
    assert edit(lambda r: r["log_table"]["first_bid_after"][seq0].update({str(sc.B2): lim}))["6"]
    assert not edit(
        lambda r: r["log_table"]["first_bid_after"][seq0].update({str(sc.B2): lim + 1})
    )["6"]
    assert not edit(lambda r: r["log_table"]["first_bid_after"][seq0].update({str(sc.B2): None}))[
        "6"
    ]


def test_claim_7_healthy_bidder_failures_share():
    def put(n):
        def f(r):
            r["rounds"][1]["delta"][str(sc.B0)]["timeouts"] = n

        return f

    req = sum(
        x["delta"][str(sc.B0)]["req"] for x in made_up()["rounds"][1:] if x["schedule"] == "even"
    )
    assert edit(put(int(sc.HEALTHY_FAIL_MAX * req)))["7"]
    assert not edit(put(int(sc.HEALTHY_FAIL_MAX * req) + 1))["7"]


def test_claim_8_flaky_band_and_skips_on_even_days_only():
    def share(k):
        def f(r):
            for x in r["rounds"][1:]:
                d = x["delta"][str(sc.B1)]
                d["timeouts"] = int(d["req"] * k)

        return f

    assert not edit(share(sc.FLAKY_BAND[0] - 0.002))["8"]
    assert not edit(share(sc.FLAKY_BAND[1] + 0.002))["8"]
    many = int(sc.FLAKY_SKIP_MAX * 7 * DAY) + 1
    assert not edit(lambda r: r["rounds"][1]["delta"][str(sc.B1)].update(skipped=many))["8"]
    assert edit(lambda r: r["rounds"][burst_index()]["delta"][str(sc.B1)].update(skipped=many))["8"]


def test_claim_9_the_burst_day_shows_the_breakers_limit():
    lo = int(sc.BURST_SKIP_MIN * DAY)
    i = burst_index()
    assert edit(lambda r: r["rounds"][i]["delta"][str(sc.B1)].update(skipped=lo))["9"]
    assert not edit(lambda r: r["rounds"][i]["delta"][str(sc.B1)].update(skipped=lo - 1))["9"]
    assert not edit(lambda r: r["rounds"][i].update(schedule="even"))["9"]


def test_claim_10_every_advertiser_day_but_b3_within_bound():
    lo = int(BUDGET * (1 - sc.PACING_DEV_MAX)) - 1
    assert not edit(lambda r: r["log_table"]["spend"][2].__setitem__(sc.B2, lo))["10"]
    assert not edit(lambda r: r["log_table"]["spend"][2].__setitem__(0, BUDGET + 1))["10"]
    assert edit(lambda r: r["log_table"]["spend"][2].__setitem__(sc.B3, 0))["10"]
    assert not edit(lambda r: r["log_table"]["spend"].pop())["10"]


def test_claim_11_every_phase_keeps_up():
    assert not edit(lambda r: r["rounds"][4]["loadgen"].update(auctions_per_s=RATE * 0.97))["11"]


def test_check_catches_an_edited_result(tmp_path):
    raw = tmp_path / "raw.json"
    raw.write_text(json.dumps(made_up()))
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), f"1={raw}"]) == 0
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    bad = copy.deepcopy(doc)
    bad["raw"][0]["raw"]["log_table"]["spend"][0][0] = 0
    out.write_text(json.dumps(bad))
    assert sc.main(["check", str(out)]) == 1


def test_a_claim_holds_only_if_it_holds_on_every_runner():
    good = {"run": "a", "raw": made_up()}
    bad_raw = made_up()
    bad_raw["log_replay"]["identical"] = False
    s = sc.score([good, {"run": "b", "raw": bad_raw}])
    assert s["claims"]["1"] is False
    assert all(v for k, v in s["claims"].items() if k != "1")
