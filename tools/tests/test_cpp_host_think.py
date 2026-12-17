"""The compiled bot host gives each gRPC strategy member its own think time.

compete-week sends a per-kind think time as each group member's "tick_ms"; it must win
over the host's --tick-ms. Two noise traders (they act on a share of every tick; a market maker only
requotes when the book moves) share one host at --tick-ms 20; one has
its own 300 ms. Over 4 s it ticks at most 15 times and the other one more (the host
reports each member's tick count, so the check does not depend on how many
orders a tick happened to send).

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import subprocess

import pytest
from exchange_sdk.compete import free_ports
from test_fix_gateway_shutdown import BUILD, SERVER, shard, wait_port

from exchange_tools.procstop import stop

HOST = BUILD / "sdk" / "cpp" / "sdk_bot_host"

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and HOST.is_file()),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

FAST, SLOW, SLOW_TICK_MS, SECONDS = 1001, 1002, 300, 4


def test_a_member_think_time_overrides_the_host_tick(tmp_path):
    (sp,) = free_ports(1)
    srv = shard(sp, tmp_path / "s0")
    out = tmp_path / "host"
    out.mkdir()
    group = [
        {"kind": "noise", "account": FAST, "seed": 1},
        {"kind": "noise", "account": SLOW, "seed": 2, "tick_ms": SLOW_TICK_MS},
    ]
    try:
        wait_port(sp)
        r = subprocess.run(
            [
                str(HOST), "--targets", f"127.0.0.1:{sp}", "--symbols", "2",
                "--seconds", str(SECONDS), "--day", "0", "--md", "grpc", "--tick-ms", "20",
                "--group", json.dumps(group), "--out", str(out),
            ],
            capture_output=True, text=True, timeout=60, check=False,
        )  # fmt: skip
        assert r.returncode == 0, r.stderr
    finally:
        killed = stop([("exchange_server", srv)], 10)
    assert not killed, killed
    rows = {a: json.loads((out / f"{a}.json").read_text())["row"] for a in (FAST, SLOW)}
    assert (rows[FAST]["tick_ms"], rows[SLOW]["tick_ms"]) == (20, SLOW_TICK_MS), rows
    # Ticks are scheduled at start + k * period, so a member never ticks more often
    # than its period allows, and a loaded machine only makes it tick less. The run
    # can be longer than SECONDS, though: the host looks for the stop every 100 ms.
    # The + 2 allows a stop up to 0.5 s late.
    budget = SECONDS * 1000 // SLOW_TICK_MS + 2
    assert 0 < rows[SLOW]["ticks"] <= budget, rows
    # The other member keeps the host's 20 ms: 200 ticks in 4 s on an idle machine.
    # It has to beat only what a 300 ms period could give, so this holds until the
    # machine is too loaded to run 4 ticks a second.
    assert rows[FAST]["ticks"] > budget, rows
