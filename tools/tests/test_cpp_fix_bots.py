"""The compiled FIX participants (sdk_bot_host kinds `fix` and `badfix`) against a real
venue: a shard, the FIX gateway and the websocket gateway.

The C++ FixTrader (sdk/cpp/include/exchange_sdk/fix_bot.h) is a port of botproc.py's;
compete-week reconciles each trader's own accepted and fill counts against the shard
log, exactly, so this runs that reconciliation on a short session. The C++ badfix must
see the gateway do what the Python one sees, case for case.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess

import pytest
from exchange_sdk.botproc import run_badfix, unanswered_cases
from exchange_sdk.compete import free_ports
from exchange_sdk.compete_week import reconcile
from exchange_sdk.leaderboard import compute
from test_fix_gateway_shutdown import BUILD, GATEWAY, SERVER, shard, wait_port

HOST = BUILD / "sdk" / "cpp" / "sdk_bot_host"
WSGW = BUILD / "src" / "server" / "md_ws_gateway"

pytestmark = pytest.mark.skipif(
    not all(p.is_file() for p in (SERVER, GATEWAY, HOST, WSGW)),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

TRADERS = [1101, 1102, 1103, 1104]
SLOW, SLOW_TICK_MS = 1104, 300  # its own think time (group "tick_ms") against the host's 20 ms
BADFIX = 1110
BADFIX_DELAY_S = 1.0  # the host's badfix waits this long; the Python one below half as long


def stop(p: subprocess.Popen) -> None:
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def test_compiled_fix_bots_reconcile_with_the_log_and_badfix_matches_python(tmp_path):
    sp, gp, wp = free_ports(3)
    logdir = tmp_path / "s0"
    srv = shard(sp, logdir)  # one shard, two symbols
    target = f"127.0.0.1:{sp}"
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", target, "--symbols", "2"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    ws = subprocess.Popen(
        [str(WSGW), "--port", str(wp), "--targets", target, "--symbols", "2"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    out = tmp_path / "host"
    out.mkdir()
    group = [{"kind": "fix", "account": a, "seed": a} for a in TRADERS]
    group[TRADERS.index(SLOW)]["tick_ms"] = SLOW_TICK_MS
    group.append({"kind": "badfix", "account": BADFIX, "seed": 1})
    try:
        wait_port(gp)
        wait_port(wp)
        r = subprocess.run(
            [
                str(HOST),
                "--targets",
                target,
                "--symbols",
                "2",
                "--seconds",
                "6",
                "--day",
                "0",
                "--md",
                "ws",
                "--ws",
                f"ws://127.0.0.1:{wp}/",
                "--fix",
                f"127.0.0.1:{gp}",
                "--tick-ms",
                "20",
                "--badfix-delay-s",
                str(BADFIX_DELAY_S),
                "--group",
                json.dumps(group),
                "--out",
                str(out),
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert r.returncode == 0, r.stderr
        res = {g["account"]: json.loads((out / f"{g['account']}.json").read_text()) for g in group}
        py_bad = run_badfix("127.0.0.1", gp, BADFIX + 1, 1.0, delay_s=BADFIX_DELAY_S / 2)
    finally:
        stop(gw)
        stop(ws)
        stop(srv)

    rows = {}
    for a in TRADERS:
        t = res[a]
        assert t["error"] is None, t
        assert (t["front"], t["md"], t["kind"], t["host_impl"]) == ("fix", "ws", "fix", "cpp")
        assert t["md_updates"] > 0 and not t["md_dropped"]
        row = t["row"]
        assert row["throttled"] == 0 and row["open_orders"] == 0, row  # all cancelled at the close
        assert t["inflight_at_end"] == 0, t  # every request answered before logout
        rows[a] = {"accepted": row["accepted"], "fills": row["fills"]}
    # A member's own think time wins over the host's --tick-ms. Ticks are counted, so
    # the check does not lean on how many orders a tick sent: the slow member cannot
    # tick more often than its period on any machine (and sends at most an order and
    # a cancel per tick), and the others only have to beat that budget, which holds
    # until the machine cannot run 4 ticks a second.
    ticks = {a: res[a]["ticks"] for a in TRADERS}
    budget = 6000 // SLOW_TICK_MS + 2
    assert res[SLOW]["tick_ms"] == SLOW_TICK_MS and 0 < ticks[SLOW] <= budget, ticks
    assert res[SLOW]["row"]["sent"] <= 2 * ticks[SLOW], res[SLOW]["row"]
    assert min(v for a, v in ticks.items() if a != SLOW) > budget, ticks
    assert sum(r["fills"] for r in rows.values()) > 0, rows  # the traders crossed each other
    assert all(r["accepted"] > 0 for r in rows.values()), rows

    log_rows = {r["account"]: r for r in compute([logdir])["rows"]}
    assert reconcile(rows, log_rows, vanished=set()) == [], (rows, log_rows)

    bad = res[BADFIX]
    assert bad["error"] is None and bad["row"] is None and bad["md"] is None, bad
    assert bad["healthy_after"] and py_bad["healthy_after"]
    assert bad["cases"] == py_bad["cases"], (bad["cases"], py_bad["cases"])
    assert len(bad["cases"]) == 6
    # on an unloaded gateway every case is answered within its wait
    assert unanswered_cases(bad["cases"]) == [], bad["cases"]
    # Each says when its cases started and how long the clean session's order took.
    assert bad["badfix_delay_s"] == BADFIX_DELAY_S and bad["cases_at_s"] >= BADFIX_DELAY_S, bad
    assert py_bad["badfix_delay_s"] == BADFIX_DELAY_S / 2, py_bad
    # no upper bound on when: a loaded machine is late
    assert py_bad["cases_at_s"] >= BADFIX_DELAY_S / 2, py_bad
    for b in (bad, py_bad):
        # healthy_after was asserted above, and healthy means answered within 1.5 s
        assert isinstance(b["health_ms"], int) and 0 <= b["health_ms"] <= 1500, b


SLOW_SUBMIT_MS = 2000  # every gateway Submit takes this long: past the 1.5 s health deadline
# The gateway's own Submit deadline (default 2000 ms) is set before the test delay, so at
# the default it would already have passed when the Submit is sent and the answer would
# be a PendingNew (150=A). 5 s lets the Submit finish: the answer timed is the order's
# real execution report, 2 s late.
SUBMIT_DEADLINE_MS = 5000


def test_a_health_answer_after_the_deadline_is_unhealthy_with_its_time_in_both_hosts(tmp_path):
    """The clean session's order is executed, but late. Both badfix implementations
    wait for its execution report (up to 10 s), report how long it took and count it
    unhealthy."""
    sp, gp = free_ports(2)
    srv = shard(sp, tmp_path / "s0")
    target = f"127.0.0.1:{sp}"
    gw_out = tmp_path / "gateway.out"
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", target, "--symbols", "2"]
        + ["--submit-deadline-ms", str(SUBMIT_DEADLINE_MS)],
        stdout=gw_out.open("w"),
        stderr=subprocess.DEVNULL,
        env=os.environ | {"FIX_GATEWAY_TEST_SUBMIT_DELAY_MS": str(SLOW_SUBMIT_MS)},
    )
    out = tmp_path / "host"
    out.mkdir()
    try:
        wait_port(gp)
        r = subprocess.run(
            [
                str(HOST),
                "--targets",
                target,
                "--symbols",
                "2",
                "--seconds",
                "2",
                "--day",
                "0",
                "--md",
                "grpc",
                "--fix",
                f"127.0.0.1:{gp}",
                "--group",
                json.dumps([{"kind": "badfix", "account": BADFIX, "seed": 1}]),
                "--out",
                str(out),
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert r.returncode == 0, r.stderr
        cpp = json.loads((out / f"{BADFIX}.json").read_text())
        py = run_badfix("127.0.0.1", gp, BADFIX + 1, 2.0)
    finally:
        stop(gw)
        stop(srv)
    # The gateway's stats line (printed at shutdown): every Submit, the two health orders
    # included, finished inside its deadline, so no answer was a PendingNew.
    stats = json.loads(gw_out.read_text().strip().splitlines()[-1])
    assert stats["submits"] >= 2 and stats["ambiguous_submits"] == 0, stats
    for b in (cpp, py):
        assert b.get("error") is None, b
        assert b["healthy_after"] is False, b
        # the execution report came after the Submit's 2 s, not at a deadline
        assert isinstance(b["health_ms"], int) and SLOW_SUBMIT_MS <= b["health_ms"] < 10_000, b
        # The gateway drops a session on a bad checksum (fix_message.h parse() is
        # Malformed, fix_session.h on_bytes() disconnects), so the order after it is
        # never read.
        assert b["cases"]["bad_checksum"] == "closed", b["cases"]
        assert b["cases"]["valid_after_bad_checksum"] == "closed", b["cases"]
        # The 1 MB order declares a BodyLength over the gateway's --max-msg-bytes
        # (64 KiB), so its session ends at the header, before any Submit: answered
        # even with every Submit slowed past the case's 1.5 s wait. (Before the limit
        # it was a valid order whose answer waited for that Submit, the one case left
        # unanswered here.) The order without a Symbol is rejected before any Submit,
        # and the low MsgSeqNum gets a Logout. compete-week counts the compiled host's
        # cases with the same function.
        assert unanswered_cases(b["cases"]) == [], b["cases"]
        assert b["cases"]["oversized"] == "closed", b["cases"]
        assert b["cases"]["missing_symbol"] == "exec_report", b["cases"]
        assert b["cases"]["seq_too_low"] == "logout", b["cases"]
