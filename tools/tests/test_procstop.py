"""procstop.stop: a child that ignores SIGTERM is killed and named, not left running."""

from __future__ import annotations

import os
import subprocess
import sys
import time

from exchange_tools.procstop import stop

IGNORES_TERM = (
    "import signal, sys, time\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "print('ready', flush=True)\n"
    "time.sleep(60)\n"
)


def child(code: str) -> subprocess.Popen:
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline() == "ready\n"  # the handler is installed before we signal
    return p


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_a_child_that_ignores_sigterm_is_killed_and_named():
    stuck = child(IGNORES_TERM)
    clean = child("print('ready', flush=True)\nimport time\ntime.sleep(60)\n")
    t0 = time.monotonic()
    killed = stop([("stuck", stuck), ("clean", clean)], timeout=0.5)
    assert time.monotonic() - t0 < 3  # the 0.5 s wait, then the kill: not the child's 60 s
    assert killed == [
        f"stuck (pid {stuck.pid}) was still running 0.5 s after SIGTERM and was killed"
    ]
    assert stuck.returncode == -9 and clean.returncode == -15
    assert not alive(stuck.pid) and not alive(clean.pid)  # both reaped, neither left behind


def test_every_process_is_stopped_even_after_one_needs_the_kill():
    first, second = child(IGNORES_TERM), child(IGNORES_TERM)
    killed = stop([("first", first), ("second", second)], timeout=0.2)
    assert [k.split(" ")[0] for k in killed] == ["first", "second"]
    assert first.returncode == second.returncode == -9


def test_an_exited_process_is_not_signalled_and_not_reported():
    done = subprocess.Popen([sys.executable, "-c", "pass"])
    done.wait()
    assert stop([("done", done)], timeout=0.2) == []
    assert done.returncode == 0
