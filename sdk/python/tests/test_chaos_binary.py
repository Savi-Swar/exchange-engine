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
