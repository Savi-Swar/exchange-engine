"""Merging one-day matrix jobs into a competition week."""

import json

import pytest

from exchange_sdk.compete_merge import merge


def job(day, msgs, rows, incidents=(), replay=True, mismatches=(), harness=()):
    return {
        "config": {"day_index": day, "day_messages": 100, "shards": 3},
        "commit": "abc1234",
        "cpus": 4,
        "platform": "Linux",
        "sizing": {"requested": 200, "running": 200},
        "population": {"mm": 2},
        "messages": msgs,
        "new_orders": msgs // 2,
        "trades": msgs // 10,
        "days": [{"day": day, "messages": msgs, "wall_s": 10.0, "ended_by": "message target"}],
        "incidents": [*incidents, *harness],
        "check": {
            "logs_replay_identically": replay,
            "mismatches": list(mismatches),
            "reconciled_accounts": len(rows),
            "fix_gateway": {"rpc_errors": 0, "drop_copy_fills": 5},
            "harness_failures": list(harness),
        },
        "adversarial": {"badfix": [], "slowws": [], "flood": []},
        "leaderboard": rows,
        "machine_before": {},
        "machine_after": {},
    }


def row(acct, pnl, kind="mm", fills=1):
    return {
        "account": acct,
        "pnl": pnl,
        "orders": 10,
        "accepted": 10,
        "rejected": 0,
        "fills": fills,
        "volume": 5,
        "kind": kind,
    }


def test_week_sums_days_and_ranks_by_total_pnl():
    w = merge(
        [
            job(1, 300, [row(1000, 50), row(1001, -10, "noise")]),
            job(0, 200, [row(1000, -20), row(1001, 40, "noise")]),
        ],
        target=400,
    )
    assert [d["day"] for d in w["days"]] == [0, 1]
    assert w["messages"] == 500 and w["target_met"] and w["incident_free"]
    top = w["leaderboard"]
    # equal totals rank by account number
    assert [(r["account"], r["pnl"], r["days"], r["fills"]) for r in top] == [
        (1000, 30, 2, 2),
        (1001, 30, 2, 2),
    ]
    assert all(r["rank"] == i + 1 for i, r in enumerate(top))
    assert w["daily_winners"][0]["account"] == 1001 and w["daily_winners"][1]["account"] == 1000
    assert w["check"]["logs_replay_identically"] and w["check"]["drop_copy_fills"] == 10


def test_any_incident_or_replay_difference_fails_the_week():
    w = merge([job(0, 10, [row(1, 1)], incidents=["x"]), job(1, 10, [row(1, 1)])], target=1)
    assert not w["incident_free"] and w["incidents"] == ["day 0: x"]
    w = merge([job(0, 10, [row(1, 1)], replay=False)], target=1)
    assert not w["incident_free"] and not w["check"]["logs_replay_identically"]
    w = merge([job(0, 10, [row(1, 1)], mismatches=[{"account": 1}])], target=1)
    assert not w["incident_free"]


def test_a_job_that_missed_its_message_target_is_not_an_incident_but_the_week_target_is_checked():
    w = merge([job(0, 10, [row(1, 1)]), job(1, 10, [row(1, 1)])], target=100)
    assert w["incident_free"] and not w["target_met"] and w["messages"] == 20


def test_missing_days_are_reported():
    w = merge([job(0, 10, [row(1, 1)]), job(2, 10, [row(1, 1)])], target=1, days=3)
    assert w["missing_days"] == [1] and not w["incident_free"]


def test_the_week_reports_the_old_double_counting_beside_the_corrected_count():
    j = job(0, 10, [row(1, 1)], incidents=["badfix 7 raised FixTimeout()"])
    j["counted_twice_before"] = ["FIX gateway did not serve a clean session after malformed ones"]
    w = merge([j, job(1, 10, [row(1, 1)])], target=1)
    assert w["incidents"] == ["day 0: badfix 7 raised FixTimeout()"]
    assert w["counted_twice_before"] == [
        "day 0: FIX gateway did not serve a clean session after malformed ones"
    ]
    assert w["incidents_old_counting"] == 2 and not w["incident_free"]


def test_a_line_that_already_names_its_day_is_not_prefixed_again():
    # compete-week writes "day N: ..." itself; run 48212054141 merged "day 5: day 5: ..."
    line = "day 5: FIX gateway did not serve a clean session after malformed ones"
    j = job(5, 10, [row(1, 1)], incidents=[line], harness=["day 5: bot 3 hung"])
    j["counted_twice_before"] = [line]
    w = merge([j], target=1)
    assert w["incidents"] == [line, "day 5: bot 3 hung"]
    assert w["counted_twice_before"] == [line]
    # a line naming another day is still this day's, and says so
    other = merge([job(2, 10, [row(1, 1)], incidents=["day 1: x"])], target=1)
    assert other["incidents"] == ["day 2: day 1: x"]


def test_incidents_fail_the_run_unless_it_is_a_diagnostic_one(capsys):
    from exchange_sdk.compete_merge import exit_status

    clean = merge([job(0, 10, [row(1, 1)])], target=1)
    assert exit_status(clean, False) == 0 and exit_status(clean, True) == 0
    bad = merge([job(0, 10, [row(1, 1)], incidents=["a", "b"])], target=1)
    assert exit_status(bad, False) == 1
    assert capsys.readouterr().out == ""
    assert exit_status(bad, True) == 0
    assert capsys.readouterr().out.startswith("::warning::2 incidents; ")


def test_a_diagnostic_run_still_fails_on_a_missing_day_a_replay_or_a_reconcile_difference(capsys):
    from exchange_sdk.compete_merge import exit_status, hard_failures

    rows = [row(1, 1)]
    missing = merge([job(0, 10, rows), job(2, 10, rows)], target=1, days=3)
    replay = merge([job(0, 10, rows, replay=False)], target=1)
    recon = merge([job(0, 10, rows, mismatches=[{"account": 1}])], target=1)
    for week, what in (
        (missing, "1 days without a result"),
        (replay, "logs did not replay identically"),
        (recon, "1 accounts did not reconcile"),
    ):
        assert hard_failures(week) == [what]
        assert exit_status(week, True) == 1
        assert capsys.readouterr().out == f"::error::--incidents-ok does not cover: {what}\n"
    # a day's own result (compete-week) has the same check block and no missing_days
    day = job(0, 10, rows, incidents=["x"], replay=False) | {"incident_free": False}
    assert exit_status(day, True) == 1
    assert hard_failures(job(0, 10, rows, incidents=["x"])) == []


def test_a_harness_failure_fails_a_result_that_calls_itself_incident_free(capsys):
    """The harness lines are in `incidents` too only because every call site adds them
    to both lists. A result where one did not (incident_free still true) must fail."""
    from exchange_sdk.compete_merge import exit_status

    line = "day 0: shard 1 exited -11"
    day = job(0, 10, [row(1, 1)]) | {"incident_free": True}
    day["check"]["harness_failures"] = [line]
    assert day["incidents"] == []
    want = f"1 harness failures (first: {line})"
    assert exit_status(day, True) == 1
    assert capsys.readouterr().out == f"::error::--incidents-ok does not cover: {want}\n"
    assert exit_status(day, False) == 1
    assert capsys.readouterr().out == f"::error::hard failures: {want}\n"


HARNESS_LINES = [
    "shard 1 exited -11",
    "FIX gateway did not stop within 10 s and was killed",
    "websocket gateway exited 1",
    "mm 1001 hung past the day and was killed",
    "fix 1101 exited -9 without a result",
]


@pytest.mark.parametrize("line", HARNESS_LINES)
def test_a_harness_failure_is_a_hard_failure_in_a_day_and_in_the_week(line, capsys):
    from exchange_sdk.compete_merge import exit_status, hard_failures

    rows = [row(1, 1)]
    day = job(0, 10, rows, harness=[f"day 0: {line}"]) | {"incident_free": False}
    want = f"1 harness failures (first: day 0: {line})"
    assert hard_failures(day) == [want]
    assert exit_status(day, True) == 1
    assert capsys.readouterr().out == f"::error::--incidents-ok does not cover: {want}\n"
    # the merge prefixes each job's lines with its day, as it does incidents
    week = merge([job(0, 10, rows), job(1, 10, rows, harness=[line])], target=1)
    assert week["check"]["harness_failures"] == [f"day 1: {line}"]
    assert f"day 1: {line}" in week["incidents"] and not week["incident_free"]
    assert hard_failures(week) == [f"1 harness failures (first: day 1: {line})"]
    assert exit_status(week, True) == 1
    assert capsys.readouterr().out.startswith("::error::")


def test_the_merge_adds_its_own_harness_failures_duplicate_days_and_populations(capsys):
    from exchange_sdk.compete_merge import exit_status, hard_failures

    rows = [row(1, 1)]
    other = job(1, 10, rows) | {"population": {"mm": 3}}
    week = merge([job(0, 10, rows), job(0, 10, rows), other], target=1)
    assert week["check"]["harness_failures"] == [
        "day 0: more than one result",
        "days ran different populations",
    ]
    assert hard_failures(week) == ["2 harness failures (first: day 0: more than one result)"]
    assert exit_status(week, True) == 1
    assert "2 harness failures" in capsys.readouterr().out
    # a clean week has none, and a job written before the key existed counts as none
    old = job(0, 10, rows)
    del old["check"]["harness_failures"]
    assert merge([old], target=1)["check"]["harness_failures"] == []


def test_a_bot_that_raised_stays_an_incident_a_diagnostic_may_measure(capsys):
    from exchange_sdk.compete_merge import exit_status, hard_failures

    week = merge([job(0, 10, [row(1, 1)], incidents=["mm 1001 raised RpcError()"])], target=1)
    assert week["check"]["harness_failures"] == [] and hard_failures(week) == []
    assert exit_status(week, True) == 0
    assert capsys.readouterr().out.startswith("::warning::1 incidents; ")


def _jobs(tmp_path, **kw):
    p = tmp_path / "day0.json"
    p.write_text(json.dumps(job(0, 10, [row(1, 1)], **kw)))
    return [str(p), "--target", "1", "--out", str(tmp_path / "week.json")]


def test_main_exits_1_with_incidents_and_0_with_incidents_ok(tmp_path, capsys):
    from exchange_sdk.compete_merge import main

    assert main(_jobs(tmp_path)) == 0
    argv = _jobs(tmp_path, incidents=["badfix 7 unhealthy"])
    assert main(argv) == 1
    assert json.loads((tmp_path / "week.json").read_text())["incidents"] == [
        "day 0: badfix 7 unhealthy"
    ]
    capsys.readouterr()
    assert main([*argv, "--incidents-ok"]) == 0
    assert "::warning::1 incidents; " in capsys.readouterr().out
    assert main([*_jobs(tmp_path, replay=False), "--incidents-ok"]) == 1


def test_the_week_sums_each_days_unanswered_badfix_cases():
    def unanswered(day, n):
        j = job(
            day, 10, [row(1, 1)], incidents=[f"FIX gateway left {n} cases unanswered"] * (n > 0)
        )
        j["check"]["badfix_unanswered"] = n
        j["adversarial"]["badfix"] = [{"day": day, "unanswered": ["oversized"] * n}]
        return j

    w = merge([unanswered(0, 3), unanswered(1, 0), unanswered(2, 1)], target=1)
    assert w["check"]["badfix_unanswered"] == 4 and not w["incident_free"]
    assert [b["unanswered"] for b in w["adversarial"]["badfix"]] == [
        ["oversized"] * 3,
        [],
        ["oversized"],
    ]
    clean = merge([unanswered(0, 0), unanswered(1, 0)], target=1)
    assert clean["check"]["badfix_unanswered"] == 0 and clean["incident_free"]
    # A day recorded before the count existed adds nothing.
    old = job(3, 10, [row(1, 1)])
    assert merge([unanswered(0, 2), old], target=1)["check"]["badfix_unanswered"] == 2


def test_an_unanswered_case_is_an_incident_a_diagnostic_run_may_measure(capsys):
    # A gateway too loaded to answer in time is what a diagnostic day measures, like a
    # late health check; it is not a harness that failed to finish or a venue that is wrong.
    from exchange_sdk.compete_merge import exit_status, hard_failures
    from exchange_sdk.compete_week import badfix_day

    cases = {"missing_symbol": "ignored", "seq_too_low": "logout"}
    _, lines, _ = badfix_day(0, {"cases": cases, "healthy_after": True})
    j = job(0, 10, [row(1, 1)], incidents=lines)
    j["check"]["badfix_unanswered"] = 1
    w = merge([j], target=1)
    assert not w["incident_free"] and hard_failures(w) == []
    assert exit_status(w, False) == 1 and exit_status(w, True) == 0
    capsys.readouterr()


def test_the_week_lists_every_day_run_over_the_cpu_limit():
    a, b, old = job(0, 10, [row(1, 1)]), job(1, 10, [row(1, 1)]), job(2, 10, [row(1, 1)])
    a["cpu_over_limit_days"], b["cpu_over_limit_days"] = [0], []
    w = merge([b, old, a], target=1)
    assert w["cpu_over_limit_days"] == [0] and w["incident_free"]  # data, not an incident
    assert [j["cpu_over_limit_days"] for j in w["jobs"]] == [[0], [], None]
    b["cpu_over_limit_days"] = [1]
    assert merge([a, b], target=1)["cpu_over_limit_days"] == [0, 1]


def test_days_recorded_under_the_load_gate_keep_their_own_list():
    # Before 2026-12-08 a job flagged days by 1-min load median; the week keeps that
    # list apart, and does not count those days as over the CPU limit.
    a, old = job(0, 10, [row(1, 1)]), job(1, 10, [row(1, 1)])
    a["cpu_over_limit_days"], old["load_over_limit_days"] = [0], [1]
    w = merge([a, old], target=1)
    assert w["load_over_limit_days"] == [1] and w["cpu_over_limit_days"] == [0]
    assert [j["load_over_limit_days"] for j in w["jobs"]] == [None, [1]]
    assert [j["cpu_over_limit_days"] for j in w["jobs"]] == [[0], None]
