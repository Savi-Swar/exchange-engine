"""Gap and evidence analysis of the kind zone-loss run (exchange_sdk.zoneloss)."""

from exchange_sdk.client import ExchangeClient
from exchange_sdk.zoneloss import (
    dns_timeline,
    errors_in,
    gap_after,
    lines_about,
    longest_silence,
    silence_span,
    summary,
    window_counts,
)


def test_gap_ignores_calls_in_flight_at_the_delete():
    # call 0 started before t=10 and was acked by the old leader at 10.2: not a failover
    starts = [9.9, 10.1, 10.5, 11.0]
    ends = [10.2, 10.4, 10.9, 11.3]
    oks = [True, False, False, True]
    assert gap_after(starts, ends, oks, 10.0) == 1300.0


def test_gap_is_to_the_first_success_after_the_delete_not_the_last():
    assert gap_after([10.1, 10.5], [10.4, 10.9], [True, True], 10.0) == 400.0


def test_gap_none_when_nothing_succeeds_after():
    assert gap_after([1.0, 2.0], [1.5, 2.5], [True, False], 1.2) is None


def test_longest_silence_counts_both_edges():
    ends = [10.1, 12.0, 12.1]
    assert longest_silence(ends, [True, True, True], 10.0, 15.0) == 2900.0  # 12.1 -> 15.0
    assert longest_silence(ends, [False, True, True], 10.0, 12.5) == 2000.0  # 10.0 -> 12.0


def test_silence_span_says_where():
    ends = [10.1, 10.2, 13.2, 13.3]
    s = silence_span(ends, [True] * 4, 10.0, 14.0)
    assert s == {"ms": 3000.0, "from_s": 0.2, "to_s": 3.2}
    assert silence_span(ends, [True] * 4, 5.0, 5.0) is None


def test_longest_silence_ignores_successes_outside_the_window():
    # 5.0 is before the window and 20.0 after it: only 11.0 breaks the silence
    assert longest_silence([5.0, 11.0, 20.0], [True, True, True], 10.0, 15.0) == 4000.0


def test_window_counts():
    starts = [0.5, 1.0, 1.5, 2.0]
    ends = [0.6, 1.1, 1.6, 2.1]
    oks = [True, False, True, True]
    assert window_counts(starts, ends, oks, 1.0, 2.0) == {"calls": 2, "ok": 1, "failed": 1}


def test_errors_in_counts_by_target_and_keeps_the_first():
    errs = [
        [9.0, "a:1", "UNAVAILABLE"],
        [10.5, "a:1", "UNAVAILABLE"],
        [10.7, "a:1", "UNAVAILABLE"],
        [11.0, "b:1", "DEADLINE_EXCEEDED"],
        [20.0, "b:1", "UNAVAILABLE"],
    ]
    r = errors_in(errs, 10.0, 15.0, cap=2)
    assert r["n"] == 3
    assert r["by_target_status"] == {"a:1 UNAVAILABLE": 2, "b:1 DEADLINE_EXCEEDED": 1}
    assert r["first"] == [[0.5, "a:1", "UNAVAILABLE"], [0.7, "a:1", "UNAVAILABLE"]]


def test_dns_timeline():
    lines = [
        "99.0 10.0.0.1      shard0-1.shard0.default.svc.cluster.local",
        "100.0 ",
        "101.5 10.0.0.9      shard0-1.shard0.default.svc.cluster.local",
        "garbage",
    ]
    d = dns_timeline(lines, 100.5, new_ip="10.0.0.9", old_ip="10.0.0.1")
    assert d["samples"] == [[-1.5, "10.0.0.1"], [-0.5, None], [1.0, "10.0.0.9"]]
    assert d["first_new_ip_s"] == 1.0
    assert d["old_ip_samples"] == 1
    assert d["no_answer_samples"] == 1


def test_lines_about_keeps_head_and_tail():
    text = "\n".join(f"line {i} shard0-2" if i % 2 else f"line {i} other" for i in range(20))
    r = lines_about(text, ["shard0-2", ""], keep=4)
    assert r["n"] == 10
    assert r["lines"] == [
        "line 1 shard0-2",
        "line 3 shard0-2",
        "...",
        "line 17 shard0-2",
        "line 19 shard0-2",
    ]


def test_client_reports_each_failed_attempt():
    """on_error sees every failed attempt with the replica it went to."""
    import grpc

    class Down(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.UNAVAILABLE

        def trailing_metadata(self):
            return ()

    class Stub:
        def __init__(self, fail: int):
            self.fail = fail

        def Submit(self, req, timeout=None):
            if self.fail:
                self.fail -= 1
                raise Down()

            class R:
                events = []

            return R()

    c = ExchangeClient(["a:1|b:1"], account=7, timeout=2.0)
    c._shard_stubs = [[Stub(2), Stub(0)]]
    c._stubs = [c._shard_stubs[0][0]]
    seen = []
    c.on_error = lambda target, code: seen.append((target, code))
    c.new(0, 0, 1, 100)
    assert seen and seen[0] == ("a:1", "UNAVAILABLE")
    assert all(code == "UNAVAILABLE" for _t, code in seen)


def test_summary():
    want = {"n": 3, "missing": 1, "median": 2.0, "max": 3.0, "min": 1.0}
    assert summary([None, 3.0, 1.0, 2.0]) == want
    assert summary([None]) == {"n": 0, "missing": 1}


def test_election_from_watch_needs_a_newer_term_and_both_survivors():
    from exchange_sdk.zoneloss import REPLICAS, election_from_watch

    old, new = REPLICAS[0], REPLICAS[1]
    rows = [
        # victim 0 gone; replica 1 still says leader in the OLD term (stale): not an election
        [100.00, [None, ["leader", 5, old, 9], ["follower", 5, old, 9]]],
        [100.05, [None, ["candidate", 6, "", 9], ["follower", 5, old, 9]]],
        [100.10, [None, ["leader", 6, new, 9], ["follower", 5, old, 9]]],  # elected
        [100.15, [None, ["leader", 6, new, 10], ["follower", 6, new, 10]]],  # both name it
    ]
    e = election_from_watch(rows, 100.0, victim=0, term_before=5)
    assert e["new_leader"] == "shard0-1"
    assert e["leader_after_s"] == 0.1
    assert e["both_survivors_name_it_after_s"] == 0.15
    assert e["samples"] == 4 and e["median_interval_ms"] == 50.0
    assert [x[1] for x in e["transitions"]["shard0-1"]] == ["leader", "candidate", "leader"]
