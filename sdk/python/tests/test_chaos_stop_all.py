"""chaos.Group.stop_all on real child processes: a replica that ignores SIGTERM is SIGKILLed after
the grace and recorded; one that stops on SIGTERM is not; nothing outlives the call."""

from __future__ import annotations

import os
import subprocess
import sys
import time

from exchange_sdk import chaos

IGNORES_TERM = (
    "import signal, sys, time\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "print('ready', flush=True)\n"
    "time.sleep(120)\n"
)
STOPS_ON_TERM = "import sys, time\nprint('ready', flush=True)\ntime.sleep(120)\n"


def child(code: str) -> subprocess.Popen:
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
    assert p.stdout is not None and p.stdout.readline().strip() == "ready"  # handler installed
    return p


def gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def group_of(procs: list[subprocess.Popen | None]) -> chaos.Group:
    g = chaos.Group.__new__(chaos.Group)  # stop_all needs only the process list
    g.procs = list(procs)
    g.stop_sigkill = []
    return g


def test_a_replica_that_ignores_sigterm_is_killed_after_the_grace_and_recorded():
    stubborn, polite = child(IGNORES_TERM), child(STOPS_ON_TERM)
    try:
        g = group_of([polite, None, stubborn])
        t0 = time.monotonic()
        killed = g.stop_all(grace_s=0.5)
        took = time.monotonic() - t0
        assert killed == [
            {"replica": 2, "pid": stubborn.pid, "signal": "SIGKILL", "after_s": 0.5, "rc": -9}
        ]
        assert g.stop_sigkill == killed
        assert 0.5 <= took < 5
        assert polite.returncode == -15 and stubborn.returncode == -9
        assert g.procs == [None, None, None]
        assert gone(polite.pid) and gone(stubborn.pid)
    finally:
        for p in (stubborn, polite):
            if p.poll() is None:
                p.kill()
                p.wait()


def test_replicas_that_stop_on_sigterm_are_not_recorded_and_the_default_grace_is_10_s():
    ps = [child(STOPS_ON_TERM) for _ in range(3)]
    try:
        g = group_of(ps)
        assert g.stop_all() == [] and g.stop_sigkill == []
        assert all(p.returncode == -15 and gone(p.pid) for p in ps)
        assert chaos.STOP_GRACE_S == 10.0
        assert chaos.Group.stop_all.__defaults__ == (10.0,)
    finally:
        for p in ps:
            if p.poll() is None:
                p.kill()
                p.wait()
