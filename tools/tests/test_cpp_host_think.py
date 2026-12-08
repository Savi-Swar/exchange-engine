"""The compiled bot host gives each gRPC strategy member its own think time.

compete-week sends a per-kind think time as each group member's "tick_ms"; it must win
over the host's --tick-ms. Two noise traders (they act on a share of every tick; a market maker only
requotes when the book moves) share one host at --tick-ms 20; one has
its own 300 ms. Over 4 s it sends far fewer orders.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import subprocess

import pytest
from exchange_sdk.compete import free_ports
from test_fix_gateway_shutdown import BUILD, SERVER, shard, wait_port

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
        srv.terminate()
        srv.wait(timeout=10)
    sent = {a: json.loads((out / f"{a}.json").read_text())["row"]["sent"] for a in (FAST, SLOW)}
    ticks = SECONDS * 1000 // SLOW_TICK_MS
    assert sent[SLOW] > 0, sent
    assert sent[FAST] > 3 * sent[SLOW], sent  # 15x the ticks; quotes are not sent every tick
    assert sent[SLOW] <= 4 * (ticks + 2), sent  # a market maker sends a few orders per tick
