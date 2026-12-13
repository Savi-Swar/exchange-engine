"""The binary chaos client's timing contract (no processes)."""

from exchange_sdk import chaos
from exchange_sdk.chaos_binary import ANSWER_WAIT_S, RESEND_LIMIT_S


def test_resends_stay_inside_the_engine_retry_window():
    # A resend after the window could be accepted as a new order (a duplicate accept
    # caused by the harness, not the engine).
    assert RESEND_LIMIT_S < chaos.RETRY_WINDOW_S
    chaos.check_retry_contract(RESEND_LIMIT_S)


def test_a_live_connection_gets_longer_than_the_server_commit_timeout():
    # exchange_server's --binary-commit-timeout-ms defaults to 2000: the server answers
    # Timeout before the client gives up on the connection.
    assert ANSWER_WAIT_S > 2.0


def test_a_window_of_leader_unknown_answers_redirects_once_and_at_once():
    # Offload 49079118908: a follower answered NotLeader(-1) (no leader known yet) to
    # all 256 requests in flight; the client slept 2 ms and moved its target once per
    # answer, so it reached the new leader ~512 ms after the election.
    import time as _time

    from exchange_sdk import binentry as be
    from exchange_sdk.chaos_binary import BinarySubmitter, _Op

    sub = BinarySubmitter([1, 2, 3], symbols=2, order_for=None, cancel_lag=10, window=256)
    sub.target = sub._conn_target = 2
    t0 = _time.monotonic()
    for k in range(256):
        sub._answer(_Op("new", k + 1, 0, 0, 100, t0), be.Status(be.NOT_LEADER, -1))
    took = _time.monotonic() - t0
    assert took < 0.05, took
    assert sub.counts["not_leader"] == 256
    assert sub.next_target() == 0  # one replica on from the one that answered (2)


def test_a_long_client_timeline_keeps_its_start_and_its_end():
    class Sub:
        events = [(10.0 + k / 1000, "connect", f"r{k % 3}") for k in range(100)]

    tl = chaos.client_timeline(Sub(), 10.0, 200.0, cap=10)
    assert len(tl) == 11 and tl[5] == ["...", 90]
    assert tl[0][0] == 0.0 and tl[-1][0] == 99.0
