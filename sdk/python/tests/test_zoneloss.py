"""Gap analysis of the kind zone-loss run (exchange_sdk.zoneloss)."""

from exchange_sdk.zoneloss import gap_after, longest_silence, summary, window_counts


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


def test_longest_silence_ignores_successes_outside_the_window():
    # 5.0 is before the window and 20.0 after it: only 11.0 breaks the silence
    assert longest_silence([5.0, 11.0, 20.0], [True, True, True], 10.0, 15.0) == 4000.0


def test_window_counts():
    starts = [0.5, 1.0, 1.5, 2.0]
    ends = [0.6, 1.1, 1.6, 2.1]
    oks = [True, False, True, True]
    assert window_counts(starts, ends, oks, 1.0, 2.0) == {"calls": 2, "ok": 1, "failed": 1}


def test_summary():
    want = {"n": 3, "missing": 1, "median": 2.0, "max": 3.0, "min": 1.0}
    assert summary([None, 3.0, 1.0, 2.0]) == want
    assert summary([None]) == {"n": 0, "missing": 1}
