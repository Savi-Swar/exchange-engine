"""A fill from another front end is reported before our own cancel of that order.

Regression for a lost fill found by the compete-week CI smoke (account 1000: self
fills 1182 vs log 1183). A FIX order resting on the book is hit by a gRPC client;
that fill reaches the gateway on the drop copy (async). The FIX session then
cancels; the Cancelled event comes back in the Submit response (sync) and erased
the order before the drop copy delivered the fill, so the fill was never reported.
The gateway now waits for the drop copy to reach the cancel's seq first. The test
hook FIX_GATEWAY_TEST_DROP_COPY_DELAY_MS delays drop-copy batches with a trade to open the
window every time.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import subprocess

import pytest
from test_fix_gateway_shutdown import GATEWAY, SERVER, free_port, shard, wait_port

from exchange_tools.fixclient import FixClient, fields
from exchange_tools.procstop import stop

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

LAG_MS = 100  # the trade batch only; well inside the gateway's 500 ms wait


def test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it(tmp_path):
    from exchange_sdk.client import BUY, IOC, ExchangeClient

    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "s")
    env = os.environ | {"FIX_GATEWAY_TEST_DROP_COPY_DELAY_MS": str(LAG_MS)}
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        wait_port(gp)
        c = FixClient("127.0.0.1", gp, sender="A4400")
        c.logon(reset=True)
        c.new_order("r1", "SYM1", "2", qty=5, price=90)  # sell 5 @ 90, rests
        c.expect("8", **{"39": "0"})
        taker = ExchangeClient([f"127.0.0.1:{sp}"], account=4401)
        taker.new(1, BUY, 2, 90, IOC)  # fills 2 over gRPC; drop copy is LAG_MS late
        c.cancel("k1", "r1", "SYM1", "2")  # overtakes the fill on the Submit path
        first = fields(c.expect("8", timeout=3))
        second = fields(c.expect("8", timeout=3))
        assert (first[150], first[32], first[14]) == ("F", "2", "2"), first
        assert (second[150], second[39], second[14]) == ("4", "4", "2"), second
        c.logout()
        c.close()
        killed = stop([("fix_gateway", gw)], 5)
        out, err = gw.communicate()
        assert not killed, (killed, err)
        stats = json.loads(out.strip().splitlines()[-1])
        assert stats["drop_copy_fills"] == 1 and stats["drop_copy_sync_timeouts"] == 0, (stats, err)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
