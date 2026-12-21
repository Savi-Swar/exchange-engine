import contextlib
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]

# getpriority(PRIO_DARWIN_PROCESS, 0) is 1 when this process (or a parent) runs at
# background QoS, as `taskpolicy -b` and ~/Projects/bin/guarded run it. Background
# QoS coalesces timers (a 5 ms sleep wakes at a median of about 73 ms), so a test that
# asserts a latency bound measures the coalescing, not the code. Those tests carry
# @pytest.mark.timing and are checked where timers are not coalesced: Actions, or a
# local run with GUARDED_NO_BG=1 when no bench lock is held.
_PRIO_DARWIN_PROCESS = 4


def background_qos() -> bool:
    if sys.platform != "darwin":
        return False
    try:
        return os.getpriority(_PRIO_DARWIN_PROCESS, 0) == 1
    except OSError:
        return False


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "timing: asserts latency bounds; skipped under macOS background QoS"
    )


def pytest_collection_modifyitems(config, items):
    if not background_qos():
        return
    skip = pytest.mark.skip(
        reason="background QoS (taskpolicy -b) coalesces timers; latency bounds are "
        "checked on Actions or with GUARDED_NO_BG=1"
    )
    for item in items:
        if "timing" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def replay_bin() -> Path:
    env = os.environ.get("EXCHANGE_REPLAY")
    cands = [Path(env)] if env else []
    cands += [REPO / "build" / "src" / "replay" / "replay", REPO / "build" / "replay"]
    for c in cands:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    found = shutil.which("replay")
    if found:
        return Path(found)
    pytest.skip("replay binary not built (set EXCHANGE_REPLAY or build into ./build)")


@pytest.fixture
def cells():
    """Starts scripts/ten_shards_cell.py processes: cells(cmd, work) -> Popen. At teardown
    every cell still running is stopped (SIGTERM, 2 s, SIGKILL), then every shard and
    loadgen the cells recorded in <work>/server.pids that is still running (the same, by
    pid; they are the cells' children, so the session check below never sees them). The
    test fails if any process had to be killed or outlived its cell."""
    from exchange_tools import procstop

    started: list[tuple[str, subprocess.Popen]] = []
    works: list[Path] = []

    def start(cmd: list[str], work: Path, **kw) -> subprocess.Popen:
        p = subprocess.Popen(cmd, **kw)
        started.append((f"cell {len(started)}", p))
        works.append(Path(work))
        return p

    yield start
    left = procstop.reap_cells(started, works, 2.0)
    if left:
        pytest.fail("processes outlived their cells:\n" + "\n".join(left))


# A fixture that forgets to stop a server leaves it running after the run, and every
# test still passes. So after the last teardown any direct child of this process that
# is still running is killed and fails the run, named by pid and command line. Not
# counted: a zombie (exited, not waited for), a child that was there before the first
# test, and the `ps` that lists them.
_children_at_start: set[int] = set()
_EXIT_GRACE_S = 2.0  # a child signalled in the last teardown may still be exiting


def _running_children() -> dict[int, str] | None:
    """pid -> command line of each direct child still running; None if ps did not run."""
    try:
        ps = subprocess.Popen(
            ["ps", "-A", "-o", "pid=,ppid=,stat=,args="], stdout=subprocess.PIPE, text=True
        )
    except OSError:
        return None
    out, _ = ps.communicate()
    if ps.returncode != 0:
        return None
    me, found = str(os.getpid()), {}
    for line in out.splitlines():
        f = line.split(None, 3)
        if len(f) == 4 and f[1] == me and int(f[0]) != ps.pid and not f[2].startswith("Z"):
            found[int(f[0])] = f[3]
    return found


def pytest_sessionstart(session):
    _children_at_start.update(_running_children() or {})


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session, exitstatus):
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")

    def say(title: str, lines: list[str]) -> None:
        if reporter is None:
            print(title, *lines, sep="\n", file=sys.stderr)
            return
        reporter.ensure_newline()
        reporter.write_sep("=", title, red=True, bold=True)
        for line in lines:
            reporter.write_line(line)

    end = time.monotonic() + _EXIT_GRACE_S
    while True:
        now = _running_children()
        if now is None:
            say("child processes left running: not checked, ps did not run", [])
            return
        left = {pid: cmd for pid, cmd in now.items() if pid not in _children_at_start}
        if not left or time.monotonic() >= end:
            break
        time.sleep(0.1)
    if not left:
        return
    for pid in left:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
        with contextlib.suppress(ChildProcessError):
            os.waitpid(pid, 0)
    say(
        "child processes still running after the last teardown (killed)",
        [f"pid {pid}: {cmd}" for pid, cmd in sorted(left.items())],
    )
    if session.exitstatus in (pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED):
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
