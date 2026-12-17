"""conftest.py's end-of-run check: a child process still running after the last
teardown is killed and fails the run by pid and command; a run that stops what it
starts, or leaves only a zombie, still exits 0; a run where ps cannot start says it
did not check and keeps its exit status.

Each case runs pytest in a subprocess on a one-test file next to a copy of this
directory's conftest.py, so the check under test is the one every run here uses.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

LEFT_BY_A_FIXTURE = """
import pathlib, subprocess
import pytest

@pytest.fixture(scope="module")
def server():
    p = subprocess.Popen(["sleep", "60"])
    pathlib.Path(__file__).with_name("pid").write_text(str(p.pid))
    yield p  # and never stops it

def test_passes(server):
    assert server.poll() is None
"""

STOPPED = """
import pathlib, subprocess

def test_passes():
    p = subprocess.Popen(["sleep", "60"])
    pathlib.Path(__file__).with_name("pid").write_text(str(p.pid))
    p.terminate()
    p.wait(timeout=10)
"""

KILLED_NOT_WAITED_FOR = """
import pathlib, subprocess

kept = []  # so the Popen object, and with it the zombie, lasts to the end of the run

def test_passes():
    p = subprocess.Popen(["sleep", "60"])
    pathlib.Path(__file__).with_name("pid").write_text(str(p.pid))
    p.kill()
    kept.append(p)
"""

SIGNALLED_NOT_WAITED_FOR = '''
import pathlib, subprocess, sys

LATE = """
import signal, sys, time
signal.signal(signal.SIGTERM, lambda *a: (time.sleep(0.5), sys.exit(0)))
print("ready", flush=True)
time.sleep(60)
"""

def test_passes():
    p = subprocess.Popen([sys.executable, "-c", LATE], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "ready"
    pathlib.Path(__file__).with_name("pid").write_text(str(p.pid))
    p.terminate()  # it exits half a second from now
'''

# Appended to the copy of conftest.py: a child that is there before the first test.
STARTED_BY_CONFTEST = """
_before = subprocess.Popen(["sleep", "60"])
Path(__file__).with_name("before.pid").write_text(str(_before.pid))
"""

TITLE = "child processes still running after the last teardown"


def run(
    tmp_path: Path, source: str, conftest_tail: str = "", env: dict[str, str] | None = None
) -> tuple[subprocess.CompletedProcess, int]:
    """pytest on `source` under a copy of conftest.py: (the finished run, the child's pid)."""
    conftest = Path(__file__).with_name("conftest.py").read_text()
    (tmp_path / "conftest.py").write_text(conftest + conftest_tail)
    (tmp_path / "test_inner.py").write_text(source)
    t0 = time.monotonic()
    r = subprocess.run(
        [sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", "test_inner.py"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    # every child here lasts 60 s: a run that waited for one instead of killing it shows
    assert time.monotonic() - t0 < 30, r.stdout + r.stderr
    return r, int((tmp_path / "pid").read_text())


def gone(pid: int, timeout: float = 5.0) -> bool:
    """No process has this pid. A zombie whose parent has exited takes a moment to be
    reaped, so this waits up to `timeout`."""
    end = time.monotonic() + timeout
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        if time.monotonic() >= end:
            return False
        time.sleep(0.05)


def test_a_child_a_fixture_never_stopped_fails_the_run_and_is_killed(tmp_path):
    r, pid = run(tmp_path, LEFT_BY_A_FIXTURE)
    assert "1 passed" in r.stdout, r.stdout + r.stderr  # no test failed: only the check
    assert r.returncode == 1, r.stdout + r.stderr
    assert TITLE in r.stdout and f"pid {pid}: sleep 60" in r.stdout, r.stdout
    assert gone(pid)


def test_a_run_that_stops_its_child_exits_0(tmp_path):
    r, pid = run(tmp_path, STOPPED)
    assert r.returncode == 0 and "1 passed" in r.stdout, r.stdout + r.stderr
    assert TITLE not in r.stdout
    assert gone(pid)


def test_a_zombie_is_not_counted(tmp_path):
    r, pid = run(tmp_path, KILLED_NOT_WAITED_FOR)
    assert r.returncode == 0 and "1 passed" in r.stdout, r.stdout + r.stderr
    assert TITLE not in r.stdout
    assert gone(pid)


def test_a_child_still_exiting_from_a_signal_in_the_last_teardown_is_not_counted(tmp_path):
    r, pid = run(tmp_path, SIGNALLED_NOT_WAITED_FOR)
    assert r.returncode == 0 and "1 passed" in r.stdout, r.stdout + r.stderr
    assert TITLE not in r.stdout
    assert gone(pid)


def test_a_child_that_was_there_before_the_first_test_is_left_alone(tmp_path):
    r, _ = run(tmp_path, STOPPED, conftest_tail=STARTED_BY_CONFTEST)
    before = int((tmp_path / "before.pid").read_text())
    try:
        assert r.returncode == 0 and "1 passed" in r.stdout, r.stdout + r.stderr
        assert TITLE not in r.stdout
        assert not gone(before, timeout=0)  # not the check's to kill
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(before, signal.SIGKILL)
    assert gone(before)


def test_a_run_where_ps_cannot_run_says_it_did_not_check(tmp_path):
    # PATH holds sleep and nothing else, so the check's ps cannot start. The run says
    # so and keeps its own exit status: a machine without ps is not a failed run, and
    # CI's runners have ps (the other cases here run it). The leftover is not killed.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "sleep").symlink_to(shutil.which("sleep"))
    env = {**os.environ, "PATH": str(bin_dir)}
    work = tmp_path / "w"
    work.mkdir()
    r, pid = run(work, LEFT_BY_A_FIXTURE, env=env)
    try:
        assert "child processes left running: not checked, ps did not run" in r.stdout, (
            r.stdout + r.stderr
        )
        assert r.returncode == 0 and "1 passed" in r.stdout, r.stdout + r.stderr
        assert TITLE not in r.stdout
        assert not gone(pid, timeout=0)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    assert gone(pid)
