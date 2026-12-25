"""scripts/multihost_cell.py's control channel: the client waits a bounded, generous time
for each shard reply. A traced diagnostic stop (the shards' --order-trace write, 3 log
replays and the residence summary) took longer than the 5 s socket limit the channel used
to inherit from multihost_probe.connect, and run 51816551771's client timed out on it."""

from __future__ import annotations

import importlib.util
import json
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


cell = load("multihost_cell")
probe = sys.modules["multihost_probe"]
SLOW_S = 8.0  # longer than the old 5 s limit


def slow_shard(delay_s: float) -> tuple[int, threading.Thread]:
    """A loopback stand-in for shard_role's control loop: greets, then answers a stop
    after delay_s."""
    ls = socket.create_server(("127.0.0.1", 0))
    port = ls.getsockname()[1]

    def serve() -> None:
        c, _ = ls.accept()
        with c, ls:
            cell.send(c, {"machine": {"cloud": "test"}})
            for msg in cell.lines(c):
                if msg["cmd"] == "stop":
                    time.sleep(delay_s)
                    cell.send(c, {"load_1m": 0.1, "logs_replay_identical": [True] * 3})
                elif msg["cmd"] == "bye":
                    cell.send(c, {"ok": True})
                    return

    t = threading.Thread(target=serve, daemon=True)
    t.start()
    return port, t


def test_a_slow_stop_reply_no_longer_times_out():
    port, t = slow_shard(SLOW_S)
    c = cell.control_channel("127.0.0.1", port, wait_s=10)
    with c:
        inbox = cell.lines(c)
        assert next(inbox)["machine"] == {"cloud": "test"}
        t0 = time.monotonic()
        cell.send(c, {"cmd": "stop", "name": "diag-engine-0"})
        reply = next(inbox)
        assert time.monotonic() - t0 >= SLOW_S
        assert reply["logs_replay_identical"] == [True, True, True]
        cell.send(c, {"cmd": "bye"})
        assert next(inbox) == {"ok": True}
    t.join(5)


def test_the_old_channel_times_out_on_the_same_reply():
    """Without the bound, the channel keeps multihost_probe.connect's 5 s limit."""
    port, _ = slow_shard(SLOW_S)
    c = probe.connect("127.0.0.1", port, wait_s=10)
    with c:
        inbox = cell.lines(c)
        next(inbox)
        cell.send(c, {"cmd": "stop", "name": "diag-engine-0"})
        with pytest.raises(TimeoutError):
            next(inbox)


def test_the_reply_wait_is_generous_and_bounded():
    assert 60 <= cell.CONTROL_REPLY_S <= 600  # minutes, never forever
    port, t = slow_shard(0)
    c = cell.control_channel("127.0.0.1", port, wait_s=10)
    with c:
        assert c.gettimeout() == cell.CONTROL_REPLY_S
        cell.send(c, {"cmd": "bye"})
        assert json.loads(c.makefile().readline())["machine"] == {"cloud": "test"}
    t.join(5)


def test_client_role_opens_the_control_channel_with_the_bound(monkeypatch):
    seen = []

    def fake_channel(ip, port, wait_s=120):
        seen.append((ip, port, wait_s))
        raise RuntimeError("stop here")

    monkeypatch.setattr(cell, "control_channel", fake_channel)
    monkeypatch.setattr(probe, "connect", lambda *a, **k: pytest.fail("not via control_channel"))
    with pytest.raises(RuntimeError, match="stop here"):
        cell.client_role(None, Path("."), {})
    assert seen == [(cell.SHARD_IP, cell.CONTROL_PORT, 120)]
