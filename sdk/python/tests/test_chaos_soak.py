"""Client-side availability and the seeded fault plan of the chaos soak."""

from pathlib import Path

from exchange_sdk.chaos_soak import (
    ALL_FAULTS,
    availability,
    available_faults,
    converge,
    isolation,
    isolation_summary,
    merge_segments,
    plan,
)


def test_every_window_with_a_fast_success_is_up():
    starts = [0.1 * i for i in range(100)]  # one call every 100 ms for 10 s
    ends = [s + 0.01 for s in starts]
    a = availability(starts, ends, [True] * 100, 0.0, 10.0)
    assert a["windows"] == 10 and a["windows_down"] == 0 and a["availability"] == 1.0
    assert a["outages"] == 0 and a["call_success_ratio"] == 1.0


def test_an_outage_takes_down_the_windows_it_covers_and_is_listed():
    # calls every 100 ms; those starting in [3.0, 6.0) fail
    starts = [0.1 * i for i in range(100)]
    ends = [s + 0.01 for s in starts]
    oks = [not (3.0 <= s < 6.0) for s in starts]
    a = availability(starts, ends, oks, 0.0, 10.0)
    assert a["windows_down"] == 3 and a["availability"] == 0.7
    assert a["outages"] == 1 and 3.0 <= a["outage_s_longest"] <= 3.2
    assert a["outages_longest_10"][0]["at_s"] == 2.9


def test_a_slow_success_does_not_count_as_up():
    # one call per second; the call starting at 4 s takes 2.5 s to succeed
    starts = [float(i) for i in range(10) if i not in (5, 6)]
    ends = [s + (2.5 if s == 4.0 else 0.01) for s in starts]
    a = availability(starts, ends, [True] * len(starts), 0.0, 10.0)
    assert a["windows_down"] == 3  # windows 4, 5, 6


def test_the_plan_is_reproducible_and_kills_target_by_role():
    p1 = plan(list(ALL_FAULTS), 7, 50, 3)
    assert p1 == plan(list(ALL_FAULTS), 7, 50, 3) and p1 != plan(list(ALL_FAULTS), 8, 50, 3)
    assert {f for f, _w, _h in p1} == set(ALL_FAULTS)
    for f, who, hold in p1:
        assert (who == -1) == f.startswith("kill_")
        assert 0.5 <= hold <= 8.0


def test_root_only_faults_are_skipped_with_a_reason_off_linux_or_without_root(tmp_path: Path):
    got = available_faults(list(ALL_FAULTS), None, tmp_path, 3)
    assert {"kill_leader", "kill_follower", "pause"} <= set(got["used"])
    assert set(got["skipped"]) <= {"partition", "disk"}
    assert all(got["skipped"].values())


def seg(k, windows, down, incidents=(), lost=0):
    return {
        "config": {"segment": k, "seed": k + 1},
        "wall_s": 3600.0,
        "faults": {"used": ["pause"], "skipped": {}},
        "fault_count": 10,
        "by_fault": {"pause": {"count": 10, "on_leader": 3}},
        "availability": {
            "windows": windows,
            "windows_down": down,
            "calls": 100,
            "calls_ok": 99,
            "outages": 1,
            "outage_s_total": 2.0,
            "outage_s_longest": 2.0,
        },
        "check": {
            "acknowledged": 50,
            "lost_acknowledged": lost,
            "duplicate_accepts": 0,
            "events_identical_across_replicas": True,
            "logs_replay_identically": True,
        },
        "incidents": list(incidents),
        "incident_free": not incidents,
    }


def test_segments_pool_windows_and_any_incident_fails_the_soak():
    m = merge_segments([seg(1, 3600, 36), seg(0, 3600, 0)])
    assert m["hours"] == 2.0 and m["fault_count"] == 20 and m["by_fault"]["pause"]["on_leader"] == 6
    assert m["availability"]["availability"] == 0.995 and m["incident_free"]
    m = merge_segments([seg(0, 10, 0), seg(1, 10, 0, incidents=["x"], lost=1)])
    assert (
        not m["incident_free"]
        and m["incidents"] == ["segment 1: x"]
        and m["lost_acknowledged"] == 1
    )
    assert m["anomalies"] == []  # segments from before the tracer have no anomalies key


def test_merged_result_keeps_each_segments_traced_ids():
    a, b = seg(0, 10, 0), seg(1, 10, 0, incidents=["x"])
    traced = {"anomaly": "duplicate_accept", "order_id": 7, "accepted_seqs": [3, 9]}
    b["check"]["anomalies"] = [traced]
    a["check"]["anomalies"] = []
    m = merge_segments([b, a])
    assert m["anomalies"] == [
        {"segment": 1, "anomaly": "duplicate_accept", "order_id": 7, "accepted_seqs": [3, 9]}
    ]


class _Info:
    def __init__(self, commit_index):
        self.commit_index = commit_index


class _LoadedGroup:
    """Replica 0 commits 5 entries per poll; followers trail it by `lag` polls (None: stuck)."""

    def __init__(self, lags):
        self.n = 1 + len(lags)
        self.lags = lags
        self.history = [100]
        self.polls = 0

    def info(self, i):
        if i == 0:
            self.polls += 1
            self.history.append(self.history[-1] + 5)
            return _Info(self.history[-1])
        lag = self.lags[i - 1]
        if lag is None:
            return _Info(100)
        return _Info(self.history[max(0, len(self.history) - 1 - lag)])


def test_converge_under_load_waits_for_the_target_not_equal_indexes():
    # The indexes are never equal at one instant (the leader keeps committing), yet the
    # followers do catch up with where the leader was: that is convergence.
    g = _LoadedGroup([1, 3])
    assert converge(g, timeout=2.0) is not None
    assert converge(_LoadedGroup([1, 3]), timeout=0.3, equal=True) is None


def test_converge_reports_a_follower_that_never_catches_up():
    assert converge(_LoadedGroup([1, None]), timeout=0.3) is None


class _StaticGroup:
    """Fixed commit indexes; None never answers. `late` answers only from its second poll on."""

    def __init__(self, indexes, late=None):
        self.indexes = indexes
        self.n = len(indexes)
        self.late = late
        self.asked = [0] * self.n

    def info(self, i):
        self.asked[i] += 1
        if self.indexes[i] is None or (i == self.late and self.asked[i] == 1):
            return None
        return _Info(self.indexes[i])


def test_converge_needs_every_replica_at_the_target_exactly():
    assert converge(_StaticGroup([105, 104, 105]), timeout=0.3) is None
    assert converge(_StaticGroup([105, 105, 105]), timeout=0.3) is not None


def test_converge_waits_for_a_replica_that_does_not_answer():
    assert converge(_StaticGroup([105, 105, None]), timeout=0.3) is None


def test_a_leader_answering_late_still_sets_the_target():
    # The leader (500) misses the first poll; the followers at 100 must not count as
    # caught up when it answers.
    assert converge(_StaticGroup([500, 100, 100], late=0), timeout=0.3) is None
    assert converge(_StaticGroup([500, 500, 500], late=0), timeout=0.3) is not None


def test_latency_summary_counts_the_slow_ones_and_uses_nearest_rank():
    from exchange_sdk.chaos_soak import latency_summary

    assert latency_summary([]) == {"n": 0}
    s = latency_summary([1.0] * 97 + [20.0, 60.0, 80.0])
    assert (s["n"], s["p50_ms"], s["p99_ms"], s["max_ms"]) == (100, 1.0, 80.0, 80.0)
    assert (s["over_10ms"], s["over_50ms"]) == (3, 2)


def test_fsync_latencies_times_n_writes_and_leaves_no_file(tmp_path: Path):
    from exchange_sdk.chaos_soak import fsync_latencies

    ms = fsync_latencies(tmp_path, n=5)
    assert len(ms) == 5 and all(m > 0 for m in ms)
    assert list(tmp_path.iterdir()) == []


def test_the_disk_probe_samples_until_halted_and_reports_slow_ones(tmp_path: Path):
    import time

    from exchange_sdk.chaos_soak import DiskProbe

    p = DiskProbe(tmp_path, time.monotonic(), interval=0.001)
    p.start()
    deadline = time.monotonic() + 10
    while len(p.samples) < 5 and time.monotonic() < deadline:
        time.sleep(0.005)
    p.halt.set()
    p.join(timeout=10)
    assert not p.is_alive() and len(p.samples) >= 5
    assert list(tmp_path.iterdir()) == []  # its file is removed
    p.samples = [(0.5, 1.0), (1.5, 75.0), (2.5, 2.0)]
    r = p.result()
    assert (r["n"], r["over_50ms"], r["max_ms"]) == (3, 1, 75.0)
    assert r["over_50ms_samples"] == [{"at_s": 1.5, "ms": 75.0}]


def test_a_counter_delta_treats_a_smaller_value_as_a_restart():
    from exchange_sdk.chaos_soak import counter_delta

    before = [{"dropped_ticks": 10}, {"dropped_ticks": 50}, None, {"dropped_ticks": 3}]
    after = [{"dropped_ticks": 17}, {"dropped_ticks": 4}, {"dropped_ticks": 1}, None]
    assert counter_delta(before, after, "dropped_ticks") == [7, 4, None, None]


def _quiet(from_s, to_s, leader, term_delta, dropped):
    return {
        "quiet_before": {
            "from_s": from_s,
            "to_s": to_s,
            "leader": leader,
            "term_delta": term_delta,
            "dropped_ticks": dropped,
            "pre_vote_rounds": [0, 0, 0],
        }
    }


def test_quiet_periods_line_elections_up_with_late_loops_and_slow_fsyncs():
    from exchange_sdk.chaos_soak import LOOP_LATE_TICKS, quiet_summary

    late = LOOP_LATE_TICKS
    events = [
        {"n": 1},  # the first fault has no quiet period before it
        _quiet(10, 12, 0, 2, [late, 0, 0]),  # election, the leader's loop late
        _quiet(20, 23, 1, 1, [0, 0, late]),  # election, a follower's loop late, slow fsync
        _quiet(30, 31, 2, 1, [0, 0, 0]),  # election, nothing seen
        _quiet(40, 45, 0, 0, [late - 1, None, 0]),  # no election; 5 ticks is not late
        _quiet(50, 52, 0, 0, [late, 0, 0]),  # no election although the leader was late
        _quiet(60, 61, None, None, [0, 0, 0]),  # a replica did not answer: term unknown
        # the leader is not replica 0 in these two: its own entry is the one that counts
        _quiet(70, 72, 2, 1, [0, 0, late]),  # election, the leader (replica 2) late
        _quiet(80, 81, 1, 0, [late, 0, 0]),  # no election; a follower late, the leader not
    ]
    q = quiet_summary(events, slow_fsync_at=[21.5, 99.0])
    assert (q["periods"], q["seconds"], q["elections"]) == (8, 17.0, 5)
    assert q["periods_with_election"] == 4
    assert q["with_election"] == {
        "loop_late": 3,
        "leader_loop_late": 2,
        "slow_fsync": 1,
        "neither": 1,
    }
    assert q["without_election"] == {
        "periods": 3,
        "loop_late": 2,
        "leader_loop_late": 1,
        "slow_fsync": 0,
    }
    assert q["dropped_ticks_by_replica"] == [4 * late - 1, 0, 2 * late]
    assert quiet_summary([], [])["periods"] == 0


def test_outages_are_attributed_to_the_fault_they_began_in_or_to_quiet():
    from exchange_sdk.chaos_soak import attribute_outages

    events = [
        {"n": 1, "fault": "disk", "target_was_leader": True, "at_s": 10.0, "end_s": 15.0},
        {"n": 2, "fault": "none", "error": "no leader"},  # no span: skipped
        {"n": 3, "fault": "pause", "target_was_leader": False, "at_s": 20.0, "end_s": 22.0},
    ]
    out = attribute_outages([(5.0, 1.2), (12.0, 4.5), (17.0, 2.0), (22.0, 1.1)], events)
    assert [(o["during"], o["fault_n"], o["last_fault"]) for o in out] == [
        ("quiet", None, None),
        ("disk", 1, "disk"),
        ("quiet", 1, "disk"),
        ("pause", 3, "pause"),
    ]
    assert out[1]["s_after_fault_start"] == 2.0 and out[1]["target_was_leader"] is True
    assert out[2]["s_after_fault_start"] == 7.0


def test_availability_lists_every_gap_for_attribution():
    a = availability([0.1, 3.0], [0.2, 3.1], [True, True], 0.0, 4.0)
    assert [(round(s, 1), round(g, 1)) for s, g in a["gaps"]] == [(0.2, 2.9)]


def test_merge_reports_downtime_by_segment_and_by_cause():
    def seg(i, down, attributed, quiet):
        return {
            "config": {"segment": i, "seed": i + 1},
            "wall_s": 3600.0,
            "faults": {"used": ["pause"], "skipped": {}},
            "fault_count": 10,
            "by_fault": {"pause": {"count": 10, "on_leader": 3}},
            "availability": {
                "windows": 3600,
                "windows_down": down,
                "calls": 100,
                "calls_ok": 100,
                "outages": len(attributed),
                "outage_s_total": sum(o["s"] for o in attributed),
                "outage_s_longest": max((o["s"] for o in attributed), default=0.0),
                "outages_attributed": attributed,
            },
            "quiet": quiet,
            "fsync_probe": {
                "replica_dirs_before": [{"n": 200, "max_ms": 3.0}],
                "during": {"dir": "/mnt", "n": 9, "max_ms": 70.0, "over_50ms_samples": [1]},
            },
            "check": {
                "acknowledged": 50,
                "lost_acknowledged": 0,
                "duplicate_accepts": 0,
                "events_identical_across_replicas": True,
                "logs_replay_identically": True,
            },
            "incidents": [],
            "incident_free": True,
        }

    m = merge_segments(
        [
            seg(0, 0, [], {"definition": "x", "elections": 0}),
            seg(
                1,
                4,
                [
                    {"during": "quiet", "s": 2.5},
                    {"during": "disk", "s": 4.0},
                    {"during": "quiet", "s": 1.5},
                ],
                {"definition": "x", "elections": 900},
            ),
        ]
    )
    assert m["outages_by_cause"] == {
        "quiet": {"outages": 2, "s_total": 4.0, "s_longest": 2.5},
        "disk": {"outages": 1, "s_total": 4.0, "s_longest": 4.0},
    }
    rows = m["by_segment"]
    assert [(r["segment"], r["windows_down"], r["quiet"]) for r in rows] == [
        (0, 0, {"elections": 0}),
        (1, 4, {"elections": 900}),
    ]
    assert rows[1]["fsync_during"] == {"n": 9, "max_ms": 70.0}
    assert rows[1]["fsync_replica_dirs_before"] == [{"n": 200, "max_ms": 3.0}]


def _half(segment, fsync, down, elections, quiet_s=1800.0):
    quiet = {"seconds": quiet_s, "elections": elections, "dropped_ticks_by_replica": [1, 2, 3]}
    probe = {"n": 10, "p50_ms": 1.0, "p99_ms": 60.0, "max_ms": 90.0, "over_50ms": 2}
    return {
        "commit": "abc",
        "config": {"segment": segment, "fsync": fsync},
        "availability": {
            "windows": 1800,
            "windows_down": down,
            "outages": down,
            "outage_s_longest": 2.5 if down else 0.0,
        },
        "quiet": quiet,
        "fsync_probe": {"during": probe},
        "incidents": [],
    }


def test_an_ab_compares_the_two_halves_of_each_runner_only():
    from exchange_sdk.chaos_soak import ab_summary

    m = ab_summary(
        [
            _half(0, True, 9, 300),  # a churning runner: sync
            _half(0, "async", 0, 0),  # the same runner: async
            _half(1, "async", 0, 0),
            _half(1, True, 0, 0),  # a quiet runner: no difference to see
            _half(2, True, 5, 100),  # only one half arrived: left out
            _half(3, False, 7, 50),  # a half without fsync is not the sync mode
            _half(3, "async", 0, 0),
        ]
    )
    assert m["runners"] == 2 and m["unpaired_segments"] == [2, 3]
    assert m["segments_with_a_half_without_fsync"] == [3]
    assert m["sync"]["windows"] == m["async"]["windows"] == 3600
    assert m["sync"]["windows_down"] == 9 and m["async"]["windows_down"] == 0
    assert m["sync"]["availability"] == 0.9975 and m["async"]["availability"] == 1.0
    assert m["sync"]["quiet_elections"] == 300 and m["sync"]["runners_with_a_quiet_election"] == 1
    assert m["quiet_elections_by_runner"] == {"async_fewer": 1, "equal": 1, "async_more": 0}
    r0 = m["by_runner"][0]
    assert r0["segment"] == 0 and r0["sync"]["quiet_elections_per_hour"] == 600.0
    assert r0["sync"]["dropped_ticks"] == 6 and r0["async"]["fsync_probe"]["over_50ms"] == 2


class _Info:
    def __init__(self, commit_index: int, term: int = 3):
        self.commit_index, self.term = commit_index, term


def test_a_partition_that_holds_moves_nothing_on_the_cut_off_replica():
    x = isolation(_Info(50), _Info(50), [_Info(50), _Info(49)], [_Info(90), _Info(90)])
    assert x == {
        "observed": True,
        "others_advanced": True,
        "commit_delta": 0,
        "term_delta": 0,
        "leaked": False,
    }


def test_a_commit_on_the_cut_off_replica_is_a_leak():
    # legacy partition: the new leader's appends reach it over Raft TCP
    x = isolation(_Info(50, 3), _Info(51, 4), [_Info(50)], [_Info(60)])
    assert x["leaked"] and x["commit_delta"] == 1 and x["term_delta"] == 1


def test_an_unobserved_partition_is_no_check_and_no_leak():
    x = isolation(None, _Info(70), [_Info(50)], [_Info(60)])
    assert not x["observed"] and not x["leaked"] and x["commit_delta"] is None
    x = isolation(_Info(50), _Info(50), [_Info(50), None], [None, _Info(50)])
    assert x["observed"] and not x["others_advanced"]  # nothing committed meanwhile


def test_isolation_summary_counts_checked_and_leaked_partitions():
    evs = [
        {"fault": "partition", "isolation": isolation(_Info(1), _Info(1), [_Info(1)], [_Info(5)])},
        {"fault": "partition", "isolation": isolation(_Info(1), _Info(2), [_Info(1)], [_Info(5)])},
        {"fault": "partition", "isolation": isolation(_Info(1), _Info(1), [_Info(1)], [_Info(1)])},
        {"fault": "partition", "isolation": isolation(None, None, [_Info(1)], [_Info(5)])},
        {"fault": "pause"},
    ]
    s = isolation_summary(evs)
    assert s == {
        "rules": "full",
        "dropped": "gRPC and Raft TCP ports, and every packet the replica sends",
        "partitions": 4,
        "observed": 3,
        "checked": 2,
        "leaked": 1,
        "term_moved": 0,
    }
    assert isolation_summary([], "leaky")["dropped"].startswith("gRPC port only")


class _G:
    ports, tcp_ports, users = [5001, 5002], [6001, 6002], ["u0", "u1"]


def _partition_rules(kind: str) -> list[list[str]]:
    from exchange_sdk import chaos_soak

    n = chaos_soak.Nemesis.__new__(chaos_soak.Nemesis)
    n.g, n.rules_kind, n.rules, n.observers = _G(), kind, [], []
    got: list[list[str]] = []
    n._ipt = lambda op, r: got.append([op, *r])  # type: ignore[method-assign]
    n.partition(1)
    return got


def test_each_partition_rule_set_drops_what_it_says():
    full, legacy, leaky = (_partition_rules(k) for k in ("full", "legacy", "leaky"))
    drop_tcp = ["-I", "INPUT", "-p", "tcp", "--dport", "6002", "-j", "DROP"]
    drop_out = ["-I", "OUTPUT", "-m", "owner", "--uid-owner", "u1", "-j", "DROP"]
    drop_grpc = ["-I", "INPUT", "-p", "tcp", "--dport", "5002", "-j", "DROP"]
    assert drop_tcp in full and drop_out in full and drop_grpc in full
    assert drop_tcp not in legacy and drop_out in legacy and drop_grpc in legacy
    assert drop_tcp not in leaky and drop_out not in leaky and drop_grpc in leaky
    for r in (full, legacy, leaky):  # the observer's ACCEPTs are inserted last: first
        assert r[-2][1:4] == ["INPUT", "-d", "127.0.0.2"] and r[-2][-1] == "ACCEPT"
        assert r[-1][1:4] == ["OUTPUT", "-s", "127.0.0.2"] and r[-1][-1] == "ACCEPT"
