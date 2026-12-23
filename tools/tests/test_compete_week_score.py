"""scripts/compete_week_score.py: the 100M-New-order week's scorer
(bench/predictions/2026-12-23-compete-100m-orders.md). A synthetic artifact tree in
the layout `gh run download` writes holds every field the claims read; each test bends
one of them. The bounds are pinned to the numbers in the prediction."""

from __future__ import annotations

import copy
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "compete_week_score.py"
spec = importlib.util.spec_from_file_location("compete_week_score", SCRIPT)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

SHA = "52187af0123456789abcdef0123456789abcdef0"
RUN = "51400000000"
CARRY = 6100
P0_MSGS = 11_270_000
LOGROOT = "/tmp/compete"
SERVER = "exchange_server"
# The scored run's API record, the fields the gate reads (gh api returns ~13 KB more).
META = {
    "id": int(RUN),
    "run_attempt": 1,
    "head_sha": SHA,
    "path": ".github/workflows/compete-week.yml",
    "head_branch": "profile/try-compete-100m-week",
    "event": "workflow_dispatch",
    "conclusion": "success",
}


def part(d: int, k: int) -> dict:
    """One part's result as compete-week writes it, the fields the scorer reads."""
    new_day = 7_142_600 if k == 0 else 7_142_857
    top = new_day + (288 if k == 0 else 0)  # the sizing probes run in part 0 only
    msgs = P0_MSGS if k == 0 else 11_280_000
    split = (4_400_000, 4_300_000, P0_MSGS - 8_700_000)
    return {
        "commit": SHA[:7],
        "runner": {"GITHUB_RUN_ID": RUN},
        "config": sc.SCORED_PART_CONFIG
        | {"part": k, "day_index": d, "think_ms_reason": "prose, not gated"},
        "new_orders": top,
        "messages": msgs,
        "population": dict(sc.POPULATION),
        "sizing": {"requested": 200, "running": 200, "host_impl": "cpp"},
        "incidents": [],
        "carry": {"bytes": 330_000, "open_orders": CARRY, "accounts": 140} if k == 0 else None,
        "check": {
            "logs_replay_identically": True,
            "mismatches": [],
            "harness_failures": [],
            "reconciled_accounts": 184 if k == 0 else 176,
            "part_end_mismatches": [],
            "adopt_mismatches": None if k == 0 else [],
            "adopt_checked_accounts": None if k == 0 else 148,
            "badfix_unanswered": 0,
        },
        "days": [
            {
                "day": d,
                "part": k,
                "ended_by": "new-order target",
                "wall_s": 12_420.0,
                "new_orders": new_day,
                "cpu_busy": {"median": 2.22, "over_limit": False},
                "adopted_orders": 0 if k == 0 else CARRY,
                "resumed": None
                if k == 0
                else {
                    "seconds": 6.5,
                    "shards": [
                        f"{SERVER}: resumed {m} messages, {m + 9} events from {LOGROOT}/shard{i}"
                        for i, m in enumerate(split)
                    ],
                },
                "barrier": {
                    "go_after_s": 1.5,
                    "processes": 36 if k == 0 else 28,
                    "signalled": 28,
                    "drain_after_s": 2.0,
                },
            }
        ],
    }


def sync_text(k: int) -> str:
    ready = 36 if k == 0 else 28
    lines = [f"ready.{1000 + i} 100.{i:03d}" for i in range(ready)]
    lines += ["go 101.000"]
    lines += [f"stopped.{1000 + i} 200.{i:03d}" for i in range(28)]
    lines += ["drain 201.000"]
    return "\n".join(lines) + "\n"


def first_day(p: dict) -> dict:
    d = p.get("days")
    return d[0] if isinstance(d, list) and d and isinstance(d[0], dict) else {}


def week(parts: list[dict]) -> dict:
    return {
        "commits": [SHA[:7]],
        "jobs": [
            {
                "day": first_day(p).get("day"),
                "part": first_day(p).get("part"),
                "commit": p["commit"],
                "runner": p["runner"],
            }
            for p in parts
        ],
        "target": 100_000_000,
        "target_unit": "new_orders",
        "days_expected": 7,
        "missing_days": [],
        "parts_per_day": {str(d): 2 for d in range(7)},
        "new_orders": sum(p["new_orders"] for p in parts),
        "messages": sum(p["messages"] for p in parts),
        "target_met": True,
        "incidents": [],
        "incident_free": True,
        "check": {
            "logs_replay_identically": True,
            "reconciled_account_days": sum(
                p["check"]["reconciled_accounts"] for p in parts if isinstance(p.get("check"), dict)
            ),
        },
    }


def tree(tmp: Path, bend=None) -> Path:
    """The artifacts of a week where every claim holds; `bend(parts, sync, timings)` may
    change any of them first (dicts keyed (day, part); a value of None leaves it out)."""
    parts = {(d, k): part(d, k) for d in range(7) for k in range(2)}
    sync = {(d, k): sync_text(k) for d in range(7) for k in range(2)}
    timings = {(d, k): {"total_s": 12_560} for d in range(7) for k in range(2)}
    wk = None
    if bend:
        wk = bend(parts, sync, timings)
    art = tmp / "art"
    for (d, k), r in parts.items():
        n = f"day-{d}" + ("-part1" if k else "")
        (art / n / "dbg").mkdir(parents=True, exist_ok=True)
        if r is not None:
            (art / n / f"{n}.json").write_text(json.dumps(r))
        if sync[(d, k)] is not None:
            (art / n / "dbg" / f"sync-part{k}.mtimes").write_text(sync[(d, k)])
        job = "day2" if k else "day"
        if timings[(d, k)] is not None:
            (art / f"timings-{job}-{d}").mkdir(parents=True, exist_ok=True)
            (art / f"timings-{job}-{d}" / f"timings-{job}-{d}.json").write_text(
                json.dumps(timings[(d, k)])
            )
    if wk != "omit":
        (art / "compete-week").mkdir(parents=True, exist_ok=True)
        w = wk if isinstance(wk, dict) else week([r for r in parts.values() if r])
        (art / "compete-week" / "compete-week-20261224T000000Z.json").write_text(json.dumps(w))
    return art


def meta_file(art: Path, meta=None) -> Path:
    """The run's API record beside (never inside) the artifacts; a str is written as is."""
    m = art.parent / "run.json"
    m.write_text(meta if isinstance(meta, str) else json.dumps(META if meta is None else meta))
    return m


def collect(art: Path, meta=None) -> dict:
    return sc.collect(art, meta_file(art, meta))


def scored(tmp: Path, bend=None, commit: str = SHA, run: str = RUN, meta=None) -> dict:
    return sc.score(collect(tree(tmp, bend), meta), commit, run)


def held(res: dict) -> set[str]:
    return {k for k, v in res["claims"].items() if v}


def test_a_week_as_predicted_holds_every_claim(tmp_path):
    res = scored(tmp_path)
    assert res["summary"]["gate"] == []
    assert held(res) == set(sc.CLAIMS)
    assert res["summary"]["week"]["probe_orders"] == 7 * 288


def test_each_jobs_timings_go_to_its_own_part(tmp_path):
    def distinct(P, S, T):
        for d in range(7):
            for k in range(2):
                T[(d, k)] = {"total_s": 12_000 + 10 * d + k}

    parts = scored(tmp_path, distinct)["summary"]["parts"]
    assert {k: p["job_total_s"] for k, p in parts.items()} == {
        f"{d}-{k}": 12_000 + 10 * d + k for d in range(7) for k in range(2)
    }


def test_bounds_are_the_predictions():
    assert (sc.DAYS, sc.PARTS, sc.TARGET, sc.DAY_ORDERS) == (7, 2, 100_000_000, 14_285_715)
    assert sc.DAY_ORDERS * 7 - sc.TARGET == 5  # the headroom
    assert sc.ENDED_BY == "new-order target"
    assert (sc.RECONCILED_PART0, sc.RECONCILED_PART1_MIN, sc.ADOPT_ACCOUNTS) == (184, 176, 148)
    assert sc.RESUME_S_MAX == 60.0
    assert sc.NEW_PER_S == (500.0, 680.0)
    assert sc.CPU_MEDIAN == (1.3, 3.4)
    assert sc.JOB_S_MAX == 17_850 == int(0.85 * 21_000)
    assert sc.SCORED_PART_CONFIG["day_seconds"] == 18000.0
    assert sc.SCORED_PART_CONFIG["day_orders"] == sc.SCORED_PART_CONFIG["day_messages"]
    assert sc.PREDICTION == "bench/predictions/2026-12-23-compete-100m-orders.md"


GATES = {
    "another commit": lambda P, S, T: P[(3, 1)].update(commit="1182ea1"),
    "another run": lambda P, S, T: P[(0, 0)]["runner"].update(GITHUB_RUN_ID="1"),
    "another config": lambda P, S, T: P[(5, 0)]["config"].update(day_seconds=600.0),
    "another think time": lambda P, S, T: P[(2, 1)]["config"].update(
        think_ms={**sc.SCORED_PART_CONFIG["think_ms"], "mm": 120}
    ),
    "one part only": lambda P, S, T: P[(4, 1)]["config"].update(parts=1),
    "a missing part": lambda P, S, T: P.update({(6, 1): None}),
    "a part from another day": lambda P, S, T: P[(1, 0)]["config"].update(day_index=2),
    "a part named as another": lambda P, S, T: P[(1, 1)]["days"][0].update(part=0),
    "no merged week": lambda P, S, T: "omit",
    "a week of another target": lambda P, S, T: week([r for r in P.values()]) | {"target": 10},
    "a week counted in messages": lambda P, S, T: (
        week([r for r in P.values()]) | {"target_unit": "messages"}
    ),
    "a week with a missing day": lambda P, S, T: (
        week([r for r in P.values()]) | {"missing_days": [6]}
    ),
    "a week of six days": lambda P, S, T: week([r for r in P.values()]) | {"days_expected": 6},
    "a week of one part a day": lambda P, S, T: (
        week([r for r in P.values()]) | {"parts_per_day": {str(d): 1 for d in range(7)}}
    ),
    "a week at two commits": lambda P, S, T: (
        week([r for r in P.values()]) | {"commits": [SHA[:7], "1182ea1"]}
    ),
}


@pytest.mark.parametrize("why", sorted(GATES))
def test_anything_but_the_scored_week_fails_every_claim(tmp_path, why):
    res = scored(tmp_path, GATES[why])
    assert res["summary"]["gate"], why
    assert held(res) == set(), why


def test_another_scored_commit_or_run_fails_every_claim(tmp_path):
    assert held(scored(tmp_path / "a", commit="1182ea1" + SHA[7:])) == set()
    assert held(scored(tmp_path / "b", run="51400000001")) == set()


def test_an_extra_result_fails_every_claim(tmp_path):
    art = tree(tmp_path)
    (art / "day-7").mkdir()
    res = sc.score(collect(art), SHA, RUN)
    assert res["summary"]["gate"] and held(res) == set()


def day(P, d, k):
    return P[(d, k)]["days"][0]


def chk(P, d, k):
    return P[(d, k)]["check"]


# Each bend breaks exactly one claim (the others must still hold).
ONE = {
    "1_target_met": [
        # 7 x 288 probe orders short of the day line's 14,285,457 a day: the week misses
        lambda P, S, T: [
            P[(d, 1)].update(new_orders=P[(d, 1)]["new_orders"] - 300) for d in range(7)
        ],
        # the merged figure is not the sum of the parts
        lambda P, S, T: week([r for r in P.values()]) | {"new_orders": 100_000_001},
        # the merge's own verdict says no
        lambda P, S, T: week([r for r in P.values()]) | {"target_met": False},
    ],
    "2_every_part_ended_by_its_new_order_target": [
        lambda P, S, T: day(P, 4, 1).update(ended_by="time cap"),
    ],
    "3_incident_free": [
        lambda P, S, T: P[(2, 0)].update(incidents=["1003 exited without stopped.<pid>"]),
        lambda P, S, T: week([r for r in P.values()]) | {"incident_free": False},
        lambda P, S, T: week([r for r in P.values()]) | {"incidents": ["day 3: no result"]},
    ],
    "4_logs_replay_identically": [
        lambda P, S, T: (
            week([r for r in P.values()])
            | {
                "check": {
                    **week([r for r in P.values()])["check"],
                    "logs_replay_identically": False,
                }
            }
        ),
        lambda P, S, T: chk(P, 6, 1).update(logs_replay_identically=False),
    ],
    "5_every_account_reconciled": [
        lambda P, S, T: chk(P, 3, 0).update(mismatches=[{"account": 1003}]),
        lambda P, S, T: chk(P, 3, 0).update(reconciled_accounts=183),
        lambda P, S, T: chk(P, 3, 0).update(reconciled_accounts=185),
        lambda P, S, T: (
            week([r for r in P.values()])
            | {
                "check": {
                    **week([r for r in P.values()])["check"],
                    "reconciled_account_days": 14 * 180 + 1,
                }
            }
        ),
        lambda P, S, T: chk(P, 3, 1).update(reconciled_accounts=175),
        lambda P, S, T: chk(P, 0, 1).update(harness_failures=["shard1 hung"]),
    ],
    "6_part_end_and_adopt_mismatches_zero": [
        lambda P, S, T: chk(P, 1, 0).update(part_end_mismatches=[{"account": 7}]),
        lambda P, S, T: chk(P, 1, 1).update(adopt_mismatches=[{"account": 7}]),
        lambda P, S, T: chk(P, 1, 1).update(adopt_checked_accounts=147),
        lambda P, S, T: chk(P, 1, 0).update(part_end_mismatches=None),
        lambda P, S, T: day(P, 1, 0).update(adopted_orders=5),
    ],
    "7_barrier_files_complete_and_ordered": [
        lambda P, S, T: S.update({(2, 1): S[(2, 1)].replace("stopped.1027 200.027\n", "")}),
        lambda P, S, T: S.update(
            {(2, 0): S[(2, 0)].replace("ready.1000 100.000", "ready.1000 101.5")}
        ),
        lambda P, S, T: S.update(
            {(2, 0): S[(2, 0)].replace("stopped.1000 200.000", "stopped.1000 202")}
        ),
        lambda P, S, T: S.update({(5, 1): None}),
        lambda P, S, T: S.update({(5, 0): S[(5, 0)].replace("ready.1035 100.035\n", "")}),
        lambda P, S, T: S.update({(5, 0): S[(5, 0)].replace("drain 201.000\n", "")}),
    ],
    "8_part_1_resumes_exactly_part_0": [
        lambda P, S, T: day(P, 3, 1)["resumed"].update(
            shards=day(P, 3, 1)["resumed"]["shards"][:2]
        ),
        lambda P, S, T: day(P, 3, 1)["resumed"].update(seconds=61),
        lambda P, S, T: day(P, 3, 1).update(adopted_orders=CARRY - 1),
        # the same messages, but one shard named twice and one not at all
        lambda P, S, T: day(P, 3, 1)["resumed"].update(
            shards=[s.replace("shard2", "shard1") for s in day(P, 3, 1)["resumed"]["shards"]]
        ),
        # no carry and no adopted count: nothing to compare is not a match
        lambda P, S, T: (P[(3, 0)].update(carry=None), day(P, 3, 1).update(adopted_orders=None)),
        lambda P, S, T: day(P, 3, 1)["resumed"].update(
            shards=[
                s.replace("resumed 4400000", "resumed 4399999")
                for s in day(P, 3, 1)["resumed"]["shards"]
            ]
        ),
    ],
    "9_new_orders_per_s_in_band": [
        lambda P, S, T: day(P, 0, 0).update(wall_s=7_142_600 / 499.9),
        lambda P, S, T: day(P, 0, 1).update(wall_s=7_142_857 / 680.1),
    ],
    "10_busy_cpu_median_in_band": [
        lambda P, S, T: day(P, 5, 1)["cpu_busy"].update(median=3.41),
        lambda P, S, T: day(P, 5, 1)["cpu_busy"].update(median=1.29),
        lambda P, S, T: day(P, 5, 1)["cpu_busy"].update(over_limit=True),
    ],
    "11_badfix_answered": [
        lambda P, S, T: chk(P, 6, 0).update(badfix_unanswered=1),
    ],
    "12_job_time_under_0_85_of_timeout": [
        lambda P, S, T: T.update({(6, 1): {"total_s": 17_851}}),
        lambda P, S, T: T.update({(6, 1): None}),
    ],
}


@pytest.mark.parametrize(
    "claim,i", [(c, i) for c, bends in sorted(ONE.items()) for i in range(len(bends))]
)
def test_each_bend_breaks_its_claim_and_only_it(tmp_path, claim, i):
    res = scored(tmp_path, ONE[claim][i])
    assert res["summary"]["gate"] == []
    assert held(res) == set(sc.CLAIMS) - {claim}


def test_the_edges_of_each_band_hold(tmp_path):
    def edges(P, S, T):
        # the day line, not the top-level figure with part 0's probes, is the rate
        day(P, 0, 0).update(wall_s=7_142_600 / 680.0)
        day(P, 0, 1).update(wall_s=7_142_857 / 500.0)
        day(P, 1, 0)["cpu_busy"].update(median=3.4)
        day(P, 1, 1)["cpu_busy"].update(median=1.3)
        day(P, 2, 1)["resumed"].update(seconds=sc.RESUME_S_MAX)
        # the week lands on the target exactly (7 x 14,285,745 less 215)
        P[(6, 1)].update(new_orders=P[(6, 1)]["new_orders"] - 215)
        # a barrier file written in the same ns as go or drain is not after it
        S.update({(2, 0): S[(2, 0)].replace("ready.1035 100.035", "ready.1035 101.000")})
        S.update({(2, 1): S[(2, 1)].replace("stopped.1027 200.027", "stopped.1027 201.000")})
        T.update({(3, 0): {"total_s": 17_850}})
        chk(P, 4, 1).update(reconciled_accounts=176)

    res = scored(tmp_path, edges)
    assert held(res) == set(sc.CLAIMS)


def test_check_recomputes_and_refuses_an_edited_verdict(tmp_path):
    art = tree(tmp_path)
    out = tmp_path / "out.json"
    run = [sys.executable, "-I", str(SCRIPT)]
    r = subprocess.run(
        [*run, "build", str(out), "--commit", SHA, "--run", RUN,
         "--run-meta", str(meta_file(art)), str(art)],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip
    assert r.returncode == 0 and "12 of 12 claims hold" in r.stdout, r.stderr
    ok = subprocess.run([*run, "check", str(out)], capture_output=True, text=True, timeout=60)
    assert ok.returncode == 0, ok.stdout
    kept = json.loads(out.read_text())
    for edit in (
        lambda k: k["claims"].update({"9_new_orders_per_s_in_band": False}),
        lambda k: k["raw"]["parts"]["2-1"]["days"][0].update(ended_by="time cap"),
        lambda k: k.update(commit="1182ea1" + SHA[7:]),
        lambda k: k["raw"]["week"].update(messages=1),  # a summary figure, no verdict
        lambda k: k.update(prediction="bench/predictions/another.md"),
        lambda k: k["raw"]["run_meta"].update(run_attempt=2),
    ):
        bad = copy.deepcopy(kept)
        edit(bad)
        out.write_text(json.dumps(bad))
        r = subprocess.run([*run, "check", str(out)], capture_output=True, text=True, timeout=60)
        assert r.returncode == 1, r.stdout


@pytest.mark.parametrize(
    "commit",
    [SHA[:7], SHA[:39], SHA.upper(), "", "g" * 40, SHA + "0", "1182ea1" + SHA[7:]],
)
def test_the_scored_commit_must_be_the_full_sha_the_parts_name(tmp_path, commit):
    assert held(scored(tmp_path, commit=commit)) == set()
    # even when the run record agrees with it
    meta = META | {"head_sha": commit}
    assert held(scored(tmp_path / "m", commit=commit, meta=meta)) == set()


@pytest.mark.parametrize("recorded", ["", None, 52187, SHA[:6], "52187ag"])
def test_a_part_must_record_a_prefix_of_the_scored_commit(tmp_path, recorded):
    res = scored(tmp_path, lambda P, S, T: P[(2, 0)].update(commit=recorded))
    assert held(res) == set(), recorded


def part_only(edit):
    """Bend a part's own file only: the week (and its jobs) keep the right figures."""

    def bend(P, S, T):
        w = week([copy.deepcopy(r) for r in P.values()])
        edit(P)
        return w

    return bend


@pytest.mark.parametrize(
    "edit",
    [
        lambda P: P[(2, 0)].update(commit=""),
        lambda P: P[(2, 0)].update(commit="1182ea1"),
        lambda P: P[(2, 0)]["runner"].update(GITHUB_RUN_ID="1"),
        lambda P: P[(2, 0)]["runner"].update(GITHUB_RUN_ID=int(RUN)),
    ],
)
def test_each_part_file_must_name_the_scored_commit_and_run(tmp_path, edit):
    assert held(scored(tmp_path, part_only(edit))) == set()


def test_a_longer_prefix_of_the_scored_commit_is_the_same_commit(tmp_path):
    def longer(P, S, T):
        P[(2, 0)].update(commit=SHA[:12])
        return week([r for r in P.values()]) | {"commits": [SHA[:7]]}

    assert held(scored(tmp_path, longer)) == set(sc.CLAIMS)


@pytest.mark.parametrize(
    "bend",
    [
        lambda P, S, T: P[(1, 1)]["runner"].update(GITHUB_RUN_ID=int(RUN)),
        lambda P, S, T: P[(1, 1)].update(runner=None),
        lambda P, S, T: (
            week([r for r in P.values()]) | {"jobs": week([r for r in P.values()])["jobs"][:13]}
        ),
        lambda P, S, T: week(
            [r | {"runner": {"GITHUB_RUN_ID": "1"}} if r is P[(4, 0)] else r for r in P.values()]
        ),
        lambda P, S, T: week([r | {"commit": ""} if r is P[(4, 1)] else r for r in P.values()]),
    ],
)
def test_every_artifact_must_name_the_scored_run_and_commit(tmp_path, bend):
    assert held(scored(tmp_path, bend)) == set()


def test_the_run_id_must_be_a_run_id(tmp_path):
    assert held(scored(tmp_path / "a", run="")) == set()
    assert held(scored(tmp_path / "b", run=" " + RUN)) == set()

    def everywhere(P, S, T):  # every artifact agrees on an id that is not a run id
        for r in P.values():
            r["runner"]["GITHUB_RUN_ID"] = "x" + RUN
        return week(list(P.values()))

    assert held(scored(tmp_path / "c", everywhere, run="x" + RUN)) == set()

    def negative(P, S, T):  # the run record agrees too: an int id, but not a run id
        for r in P.values():
            r["runner"]["GITHUB_RUN_ID"] = "-" + RUN
        return week(list(P.values()))

    meta = META | {"id": -int(RUN)}
    assert held(scored(tmp_path / "d", negative, run="-" + RUN, meta=meta)) == set()


MALFORMED = ["", "{", '{"days": [', "[]", "7", "null", '"x"']


@pytest.mark.parametrize("text", MALFORMED)
def test_a_malformed_part_file_scores_all_false(tmp_path, text):
    art = tree(tmp_path)
    (art / "day-3-part1" / "day-3-part1.json").write_text(text)
    res = sc.score(collect(art), SHA, RUN)
    assert res["summary"]["gate"] and held(res) == set()


@pytest.mark.parametrize("text", MALFORMED)
def test_a_malformed_week_file_scores_all_false(tmp_path, text):
    art = tree(tmp_path)
    next((art / "compete-week").glob("*.json")).write_text(text)
    res = sc.score(collect(art), SHA, RUN)
    assert res["summary"]["gate"] and held(res) == set()


@pytest.mark.parametrize(
    "bend",
    [
        lambda P, S, T: P[(0, 0)].update(days="x"),
        lambda P, S, T: P[(0, 0)].update(days=[]),
        lambda P, S, T: P[(0, 0)].update(check=[]),
        lambda P, S, T: P[(0, 0)].update(runner="x"),
        lambda P, S, T: day(P, 0, 1).update(resumed={"shards": "x", "seconds": 1}),
        lambda P, S, T: day(P, 0, 0).update(wall_s="x"),
        lambda P, S, T: S.update({(0, 0): "go not-a-number\n"}),
        lambda P, S, T: week([r for r in P.values()]) | {"jobs": ["x"] * 14},
        lambda P, S, T: week([r for r in P.values()]) | {"check": []},
    ],
)
def test_a_field_of_the_wrong_type_is_never_a_crash(tmp_path, bend):
    res = scored(tmp_path, bend)  # no exception, and the week is not scored as held
    assert held(res) != set(sc.CLAIMS)


def test_a_figure_of_the_wrong_type_fails_only_its_claim(tmp_path):
    res = scored(tmp_path, lambda P, S, T: day(P, 2, 1).update(barrier="x"))
    assert res["summary"]["gate"] == []
    assert held(res) == set(sc.CLAIMS) - {"7_barrier_files_complete_and_ordered"}
    res = scored(tmp_path / "t", lambda P, S, T: T.update({(2, 1): None}))
    assert held(res) == set(sc.CLAIMS) - {"12_job_time_under_0_85_of_timeout"}


def test_the_population_and_host_are_the_frozen_ones():
    assert sum(sc.POPULATION.values()) == 200
    mix = sc.SCORED_PART_CONFIG["mix"]
    assert {k: round(200 * v) for k, v in mix.items()} == sc.POPULATION
    assert sc.HOST_IMPL == "cpp"
    assert sc.RUN_META == {
        "run_attempt": 1,
        "path": ".github/workflows/compete-week.yml",
        "head_branch": "profile/try-compete-100m-week",
    }


@pytest.mark.parametrize(
    "bend",
    [
        lambda P, S, T: P[(3, 0)].update(population=None),
        lambda P, S, T: P[(3, 0)].update(population=sc.POPULATION | {"mm": 39}),
        lambda P, S, T: P[(3, 1)].update(population=sc.POPULATION | {"mm": 39, "noise": 41}),
        lambda P, S, T: P[(3, 1)].update(population=sc.POPULATION | {"extra": 0}),
        lambda P, S, T: P[(5, 1)]["sizing"].update(host_impl="python"),
        lambda P, S, T: P[(5, 0)].update(sizing=None),
        lambda P, S, T: P[(5, 0)]["sizing"].pop("host_impl"),
    ],
)
def test_another_population_or_host_fails_every_claim(tmp_path, bend):
    res = scored(tmp_path, bend)
    assert res["summary"]["gate"] and held(res) == set()


@pytest.mark.parametrize(
    "meta",
    [
        META | {"run_attempt": 2},
        META | {"run_attempt": True},
        META | {"run_attempt": "1"},
        META | {"id": 1},
        META | {"id": RUN},
        META | {"head_sha": SHA[:7]},
        META | {"head_sha": "1182ea1" + SHA[7:]},
        META | {"path": ".github/workflows/ci.yml"},
        META | {"head_branch": "profile/try-compete-parts"},
        {k: v for k, v in META.items() if k != "run_attempt"},
        {k: v for k, v in META.items() if k != "head_sha"},
        {k: v for k, v in META.items() if k != "path"},
        {k: v for k, v in META.items() if k != "head_branch"},
        {k: v for k, v in META.items() if k != "id"},
    ],
)
def test_the_run_record_must_be_the_scored_runs_first_attempt(tmp_path, meta):
    res = scored(tmp_path, meta=meta)
    assert res["summary"]["gate"] and held(res) == set()


@pytest.mark.parametrize("text", MALFORMED)
def test_a_missing_or_malformed_run_record_scores_all_false(tmp_path, text):
    res = scored(tmp_path, meta=text)
    assert res["summary"]["gate"] and held(res) == set()
    art = tree(tmp_path / "none")
    res = sc.score(sc.collect(art, art.parent / "no-such-run.json"), SHA, RUN)
    assert res["summary"]["gate"] and held(res) == set()


def test_build_needs_the_run_record(tmp_path):
    art = tree(tmp_path)
    run = [sys.executable, "-I", str(SCRIPT), "build", str(tmp_path / "o.json")]
    r = subprocess.run(
        [*run, "--commit", SHA, "--run", RUN, str(art)],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip
    assert r.returncode == 2 and not (tmp_path / "o.json").exists()


@pytest.mark.parametrize("top", [None, "x", "absent"])
def test_a_part_without_an_int_new_order_figure_fails_claim_1_only(tmp_path, top):
    def bend(P, S, T):
        w = week([copy.deepcopy(r) for r in P.values()])
        if top == "absent":
            del P[(2, 0)]["new_orders"]
        else:
            P[(2, 0)]["new_orders"] = top
        return w

    res = scored(tmp_path, bend)  # no exception from the week summary's sums
    assert res["summary"]["gate"] == []
    assert held(res) == set(sc.CLAIMS) - {"1_target_met"}
    assert res["summary"]["week"]["probe_orders"] == 6 * 288
