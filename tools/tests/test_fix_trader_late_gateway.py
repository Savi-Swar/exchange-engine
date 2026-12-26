"""FIX traders wait out a gateway that answers late at the end of a session.

At 200 bots the FIX gateway answered up to ~1.2 s late, and traders that stopped after
one quiet second logged out with reports still queued: their own accepted counts fell
short of the shard log. Both traders now read until nothing is in flight or resting,
for up to 10 s, before the quiet second. The unit tests in
sdk/python/tests/test_fix_trader_drain.py cover that loop; these cover the wiring, a
real session ending against a late gateway, for the compiled host and the Python bot.

The gateway is SIGSTOPped from just before the session ends until 3.5 s later, so the
end-of-day cancels and the last orders in flight are answered about 2.5 s late: past
a quiet second, well inside the 10 s limit. Each trader must end with nothing open or
in flight, and its own accepted and fill counts must equal the shard log's.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

import pytest
from exchange_sdk import botproc
from exchange_sdk.compete import free_ports
from exchange_sdk.compete_week import reconcile
from exchange_sdk.leaderboard import compute
from test_fix_gateway_shutdown import BUILD, GATEWAY, SERVER, shard, wait_port

from exchange_tools import procstop

HOST = BUILD / "sdk" / "cpp" / "sdk_bot_host"
WSGW = BUILD / "src" / "server" / "md_ws_gateway"

pytestmark = pytest.mark.skipif(
    not all(p.is_file() for p in (SERVER, GATEWAY, HOST, WSGW)),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

SESSION_S = 3.0
STALL_FROM_S = SESSION_S - 0.5  # after the traders start; covers their end of session
STALL_S = 3.5


def stop(p: subprocess.Popen) -> None:
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


class Venue:
    def __init__(self, tmp: Path) -> None:
        sp, self.gp, self.wp = free_ports(3)
        self.logdir = tmp / "s0"
        self.srv = shard(sp, self.logdir)
        self.target = f"127.0.0.1:{sp}"
        self.gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(self.gp), "--targets", self.target, "--symbols", "2"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.ws = subprocess.Popen(
            [str(WSGW), "--port", str(self.wp), "--targets", self.target, "--symbols", "2"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_port(self.gp)
        wait_port(self.wp)

    def stall_gateway_later(self) -> threading.Thread:
        def run() -> None:
            time.sleep(STALL_FROM_S)
            procstop.sigstop(self.gw)  # the stall is STALL_S of a stopped gateway
            time.sleep(STALL_S)
            os.kill(self.gw.pid, signal.SIGCONT)

        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t

    def close(self) -> None:
        os.kill(self.gw.pid, signal.SIGCONT)  # never leave it stopped
        stop(self.gw)
        stop(self.ws)
        stop(self.srv)

    def log_rows(self) -> dict[int, dict]:
        return {r["account"]: r for r in compute([self.logdir])["rows"]}


def check(rows: dict[int, dict], open_or_inflight: dict[int, int], v: Venue) -> None:
    assert all(n == 0 for n in open_or_inflight.values()), open_or_inflight
    assert all(r["accepted"] > 0 for r in rows.values()), rows
    assert reconcile(rows, v.log_rows(), vanished=set()) == [], (rows, v.log_rows())


def test_compiled_fix_traders_wait_out_a_late_gateway(tmp_path):
    accounts = [1201, 1202]
    v = Venue(tmp_path)
    out = tmp_path / "host"
    out.mkdir()
    group = [{"kind": "fix", "account": a, "seed": a} for a in accounts]
    try:
        staller = v.stall_gateway_later()
        r = subprocess.run(
            [str(HOST), "--targets", v.target, "--symbols", "2", "--seconds", str(SESSION_S)]
            + ["--day", "0", "--md", "ws", "--ws", f"ws://127.0.0.1:{v.wp}/"]
            + ["--fix", f"127.0.0.1:{v.gp}", "--tick-ms", "20"]
            + ["--group", json.dumps(group), "--out", str(out)],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        staller.join()
        assert r.returncode == 0, r.stderr
        res = {a: json.loads((out / f"{a}.json").read_text()) for a in accounts}
    finally:
        v.close()
    for a in accounts:
        assert res[a]["error"] is None, res[a]
    rows = {
        a: {"accepted": res[a]["row"]["accepted"], "fills": res[a]["row"]["fills"]}
        for a in accounts
    }
    left = {a: res[a]["row"]["open_orders"] + res[a]["inflight_at_end"] for a in accounts}
    check(rows, left, v)


def test_python_fix_traders_wait_out_a_late_gateway(tmp_path):
    accounts = [1211, 1212]
    v = Venue(tmp_path)
    results: dict[int, dict] = {}
    traders: dict[int, botproc.FixTrader] = {}
    try:
        for a in accounts:
            traders[a] = botproc.FixTrader("127.0.0.1", v.gp, a, 2, seed=a)

        def run(a: int) -> None:
            results[a] = traders[a].run(SESSION_S, f"ws://127.0.0.1:{v.wp}/", tick_s=0.02)

        ts = [threading.Thread(target=run, args=(a,)) for a in accounts]
        staller = v.stall_gateway_later()
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=60)
        staller.join()
    finally:
        v.close()
    assert set(results) == set(accounts), "a trader did not finish"
    rows = {
        a: {"accepted": results[a]["row"]["accepted"], "fills": results[a]["row"]["fills"]}
        for a in accounts
    }
    left = {a: results[a]["row"]["open_orders"] + len(traders[a].inflight) for a in accounts}
    check(rows, left, v)
