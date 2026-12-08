"""Merging one-day matrix jobs into a competition week."""

import json

from exchange_sdk.compete_merge import merge


def job(day, msgs, rows, incidents=(), replay=True, mismatches=()):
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
        "incidents": list(incidents),
        "check": {
            "logs_replay_identically": replay,
            "mismatches": list(mismatches),
            "reconciled_accounts": len(rows),
            "fix_gateway": {"rpc_errors": 0, "drop_copy_fills": 5},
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
