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


class SlowShard:
    """A loopback stand-in for shard_role's control loop: greets, then answers a stop
    after delay_s. close() wakes a pending stop early (no reply is sent then), joins the
    thread and says whether it ended, so no test leaves it writing to a closed socket."""

    def __init__(self, delay_s: float) -> None:
        self.delay_s = delay_s
        self.wake = threading.Event()
        self.stop_replies = 0
        self.ls = socket.create_server(("127.0.0.1", 0))
        self.ls.settimeout(30)  # a test that never connects still ends the thread
        self.port = self.ls.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self) -> None:
        try:
            c, _ = self.ls.accept()
        except TimeoutError:
            return
        finally:
            self.ls.close()
        with c:
            cell.send(c, {"machine": {"cloud": "test"}})
            for msg in cell.lines(c):
                if msg["cmd"] == "stop":
                    if self.wake.wait(self.delay_s):
                        return
                    cell.send(c, {"load_1m": 0.1, "logs_replay_identical": [True] * 3})
                    self.stop_replies += 1
                elif msg["cmd"] == "bye":
                    cell.send(c, {"ok": True})
                    return

    def close(self) -> bool:
        self.wake.set()
        self.thread.join(5)
        return not self.thread.is_alive()


@pytest.fixture
def slow_shard():
    """Starts SlowShard servers for one test; on teardown wakes and joins every one and
    checks that no thread the test started is still running."""
    before = set(threading.enumerate())
    started: list[SlowShard] = []

    def start(delay_s: float) -> SlowShard:
        started.append(SlowShard(delay_s))
        return started[-1]

    yield start
    ended = [s.close() for s in started]
    assert all(ended), "a shard thread outlived its test"
    assert set(threading.enumerate()) <= before


def test_a_slow_stop_reply_no_longer_times_out(slow_shard):
    shard = slow_shard(SLOW_S)
    c = cell.control_channel("127.0.0.1", shard.port, wait_s=10)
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


def test_the_old_channel_times_out_on_the_same_reply(slow_shard):
    """Without the bound, the channel keeps multihost_probe.connect's 5 s limit. The
    shard thread is then woken before its reply is due and joined; it writes nothing."""
    shard = slow_shard(SLOW_S)
    c = probe.connect("127.0.0.1", shard.port, wait_s=10)
    with c:
        inbox = cell.lines(c)
        next(inbox)
        cell.send(c, {"cmd": "stop", "name": "diag-engine-0"})
        with pytest.raises(TimeoutError):
            next(inbox)
    assert shard.close()  # woken before its reply was due, and joined
    assert shard.stop_replies == 0  # nothing written to the closed socket


def test_the_reply_wait_is_generous_and_bounded(slow_shard):
    assert 60 <= cell.CONTROL_REPLY_S <= 600  # minutes, never forever
    shard = slow_shard(0)
    c = cell.control_channel("127.0.0.1", shard.port, wait_s=10)
    with c:
        assert c.gettimeout() == cell.CONTROL_REPLY_S
        cell.send(c, {"cmd": "bye"})
        assert json.loads(c.makefile().readline())["machine"] == {"cloud": "test"}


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
