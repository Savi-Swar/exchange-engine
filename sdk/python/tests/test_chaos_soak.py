"""Client-side availability and the seeded fault plan of the chaos soak."""

from pathlib import Path

from exchange_sdk.chaos_soak import (
    ALL_FAULTS,
    availability,
    available_faults,
    converge,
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
