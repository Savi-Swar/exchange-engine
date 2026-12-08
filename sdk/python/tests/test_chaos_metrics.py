"""Failover and term metrics of the chaos harness, on synthetic timelines."""

from exchange_sdk.chaos import extra_elections, failover_ms, raft_fsync_flag


def test_ack_from_the_old_leader_is_not_a_failover():
    # A call started before the kill and acknowledged just after it was committed
    # by the old leader; the outage ends with the first call started after the kill.
    starts = [0.0, 0.990, 1.001, 1.004]
    ends = [0.002, 1.0003, 1.003, 1.085]  # the second-to-last call failed fast, retried
    ok = [True, True, False, True]
    assert failover_ms(starts, ends, ok, t_kill=1.0) == 85.0


def test_no_success_after_kill_is_none():
    assert failover_ms([0.0, 1.5], [0.1, 1.6], [True, False], t_kill=1.0) is None


def test_extra_elections_counts_term_growth_between_kills():
    fos = [
        {"term_before": 1, "term_after": 2},
        {"term_before": 2, "term_after": 3},
        {"term_before": 8, "term_after": 9},  # 5 elections nobody asked for
        {"term_before": 9, "term_after": 11},  # a split vote inside one failover
    ]
    assert extra_elections(fos) == {"between_kills": 5, "within_failovers": 1}


def test_a_run_recorded_with_fsync_true_still_syncs_on_the_raft_loop():
    # "fsync": true in every committed result means fsync on the loop. The server's
    # --raft-fsync stopped meaning that, so the harness names the old behaviour.
    assert raft_fsync_flag(True) == ["--raft-fsync-on-loop"]
    assert raft_fsync_flag("async") == ["--raft-fsync"]
    assert raft_fsync_flag(False) == []
