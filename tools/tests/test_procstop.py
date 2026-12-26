"""procstop.stop: a child that ignores SIGTERM is killed and named, not left running."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from exchange_tools import procstop
from exchange_tools.procstop import reap_cells, stop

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


# -- reap_cells: a shard the cell left behind is stopped by pid ----------------------------

FAKE_CELL = (
    "import subprocess, sys, time\n"
    "work, argv0, exe = sys.argv[1], sys.argv[2], sys.argv[3:]\n"
    "py = exe[1:2] == ['-c']  # a Python stand-in says ready once its handler is set\n"
    "tail = [argv0] if py else []  # a framework Python resets argv[0] when it re-execs\n"
    "srv = subprocess.Popen([argv0, *exe[1:], *tail], executable=exe[0],\n"
    "                       stdout=subprocess.PIPE if py else None, text=True)\n"
    "assert not py or srv.stdout.readline() == 'ready\\n'\n"
    "open(work + '/server.pids', 'a').write(f'exchange_server {srv.pid}\\n')\n"
    "print('ready', flush=True)\n"
    "time.sleep(60)\n"
)


def fake_cell(work, *exe: str) -> tuple[subprocess.Popen, int]:
    """A 'cell' that starts a stand-in shard named exchange_server (argv[0]) and records it,
    as scripts/ten_shards_cell.py does; returns the cell and the shard's pid."""
    cell = subprocess.Popen(
        [sys.executable, "-c", FAKE_CELL, str(work), "exchange_server", *exe],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert cell.stdout.readline() == "ready\n"
    line = (work / "server.pids").read_text().split()
    srv = int(line[1])
    # stop_pids leaves alone a pid whose args do not name it (a reused pid); a stand-in
    # that hides the name would make every test here read as "nothing left behind"
    cmd = procstop._command(srv)
    if cmd is None or "exchange_server" not in cmd:
        cell.kill()  # the failing test leaves neither process behind
        cell.wait()
        with contextlib.suppress(ProcessLookupError):
            os.kill(srv, signal.SIGKILL)
        raise AssertionError(
            f"the stand-in shard's args do not name exchange_server, so stop_pids skips it "
            f"as a reused pid: {cmd!r}. A macOS framework Python's launcher re-execs "
            f"Python.app with argv[0] reset (CPython Mac/Tools/pythonw.c, argv[0] = "
            f"exec_path), so the name must also be in the arguments"
        )
    return cell, srv


def gone_within(pid: int, s: float) -> bool:
    end = time.monotonic() + s
    while time.monotonic() < end:
        r = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True)
        if r.returncode != 0 or not r.stdout.strip() or r.stdout.strip().startswith("Z"):
            return True
        time.sleep(0.05)
    return False


def test_a_shard_left_by_a_killed_cell_is_stopped_by_pid_and_named(tmp_path):
    cell, srv = fake_cell(tmp_path, "/bin/sleep", "60")
    cell.kill()  # the cell dies without stopping its shard, as a SIGKILL or a timeout does
    cell.wait()
    assert not gone_within(srv, 0.3)  # re-parented, still running: what leaked pid 42561
    left = reap_cells([("cell 0", cell)], [tmp_path], 0.5)
    assert len(left) == 1 and f"exchange_server (pid {srv}) outlived its cell" in left[0]
    assert "stopped by SIGTERM" in left[0]
    assert gone_within(srv, 2)


def test_a_shard_that_ignores_sigterm_is_killed(tmp_path):
    cell, srv = fake_cell(tmp_path, sys.executable, "-c", IGNORES_TERM)
    cell.kill()
    cell.wait()
    t0 = time.monotonic()
    left = reap_cells([("cell 0", cell)], [tmp_path], 0.5)
    assert time.monotonic() - t0 < 3
    assert len(left) == 1 and "still running 0.5 s after SIGTERM, killed" in left[0]
    assert gone_within(srv, 2)


def test_a_reused_pid_is_left_alone_and_a_clean_cell_reports_nothing(tmp_path):
    other = subprocess.Popen(["/bin/sleep", "60"])  # not named exchange_server
    (tmp_path / "server.pids").write_text(f"exchange_server {other.pid}\n")
    try:
        assert reap_cells([], [tmp_path], 0.5) == []
        assert other.poll() is None
    finally:
        stop([("sleep", other)], 1)
    done = subprocess.Popen([sys.executable, "-c", "pass"])
    done.wait()
    assert reap_cells([("cell 0", done)], [tmp_path / "none"], 0.5) == []


INNER_TEST = """
import subprocess, sys
from pathlib import Path

import pytest

FAKE_CELL = {fake!r}


def test_{name}(tmp_path, cells):
    work = tmp_path / "w0"
    work.mkdir()
    p = cells([sys.executable, "-c", FAKE_CELL, str(work), "exchange_server", "/bin/sleep", "60"],
              work, stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline() == "ready\\n"
    if {leak!r}:
        p.kill()  # the cell dies and its shard runs on
        p.wait()
    else:  # a cell that stops its own shard
        srv = int((work / "server.pids").read_text().split()[1])
        subprocess.run(["kill", str(srv)])
        p.kill()
        p.wait()
"""


def run_inner(tmp_path, name: str, leak: bool) -> subprocess.CompletedProcess:
    """Runs one test that uses the `cells` fixture in its own pytest, with this conftest."""
    d = tmp_path / name
    d.mkdir()
    (d / "conftest.py").write_text((Path(__file__).parent / "conftest.py").read_text())
    (d / f"test_{name}.py").write_text(INNER_TEST.format(fake=FAKE_CELL, name=name, leak=leak))
    return subprocess.run(
        [sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", str(d)],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=d,
    )


def test_the_cells_fixture_fails_a_test_whose_shard_outlives_its_cell(tmp_path):
    r = run_inner(tmp_path, "leaks", leak=True)
    assert r.returncode != 0, r.stdout
    assert "processes outlived their cells" in r.stdout
    assert "exchange_server (pid" in r.stdout and "1 passed, 1 error" in r.stdout
    clean = run_inner(tmp_path, "clean", leak=False)
    assert clean.returncode == 0, clean.stdout


SLOW_TERM = (
    "import signal, sys, time\n"
    "def bye(*_):\n"
    "    time.sleep(0.3)  # a shard flushing its logs before it exits\n"
    "    sys.exit(0)\n"
    "signal.signal(signal.SIGTERM, bye)\n"
    "print('ready', flush=True)\n"
    "time.sleep(60)\n"
)


def test_a_live_cell_is_stopped_and_its_shard_after_it(tmp_path):
    cell, srv = fake_cell(tmp_path, "/bin/sleep", "60")
    left = reap_cells([("cell 0", cell)], [tmp_path], 0.5)
    assert cell.returncode == -15  # the cell itself got SIGTERM and has exited
    assert len(left) == 1 and f"exchange_server (pid {srv}) outlived its cell" in left[0]
    assert gone_within(srv, 2)


def test_a_shard_that_takes_a_moment_to_stop_gets_the_grace_not_the_kill(tmp_path):
    cell, srv = fake_cell(tmp_path, sys.executable, "-c", SLOW_TERM)
    cell.kill()
    cell.wait()
    left = reap_cells([("cell 0", cell)], [tmp_path], 2.0)
    assert len(left) == 1 and ": stopped by SIGTERM: " in left[0], left
    assert gone_within(srv, 2)


def test_a_zombie_counts_as_gone(tmp_path):
    exe = tmp_path / "exchange_server"
    exe.symlink_to("/usr/bin/true" if Path("/usr/bin/true").exists() else "/bin/true")
    z = subprocess.Popen([str(exe)])  # exits at once; not waited on, so a zombie
    try:
        end = time.monotonic() + 5
        while time.monotonic() < end:
            r = subprocess.run(
                ["ps", "-o", "stat=", "-p", str(z.pid)], capture_output=True, text=True
            )
            if r.stdout.strip().startswith("Z"):
                break
            time.sleep(0.02)
        else:
            raise AssertionError("the child never became a zombie")
        assert procstop._command(z.pid) is None
        assert procstop.stop_pids([("exchange_server", z.pid)], 0.5) == []
    finally:
        z.wait()


def test_a_name_past_column_80_is_still_seen(tmp_path):
    """procps ps cuts args to 80 columns with no terminal (Linux CI, offload): a shard
    started from a long path was then not recognised and left running (Verifier 2, PR 144)."""
    pad = "p" * 100
    p = subprocess.Popen(
        [sys.executable, "-c", "print('ready', flush=True)\nimport time\ntime.sleep(60)\n",
         pad, "exchange_server"],
        stdout=subprocess.PIPE,
        text=True,
    )  # fmt: skip
    try:
        assert p.stdout.readline() == "ready\n"
        cmd = procstop._command(p.pid)
        assert cmd is not None and cmd.index("exchange_server") > 80
        left = procstop.stop_pids([("exchange_server", p.pid)], 1.0)
        assert len(left) == 1 and ": stopped by SIGTERM: " in left[0], left
        assert p.wait(timeout=5) == -15
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()


BUSY_THREADS = (
    "import os, sys, threading\n"
    "out = open(sys.argv[1], 'ab', buffering=0)\n"
    "def spin():\n"
    "    while True:\n"
    "        out.write(b'x')\n"
    "for _ in range(4):\n"
    "    threading.Thread(target=spin, daemon=True).start()\n"
    "print('ready', flush=True)\n"
    "threading.Event().wait()\n"
)


def test_sigstop_returns_once_the_child_has_stopped_and_it_writes_nothing_after(tmp_path):
    """procstop.sigstop: kill(SIGSTOP) returns before the process stops, so the
    helper waits until every thread is stopped. A child of four threads that write
    without pause: running before, stopped (and writing nothing) once sigstop()
    returned, running again after SIGCONT."""
    f = tmp_path / "w"
    p = subprocess.Popen(
        [sys.executable, "-c", BUSY_THREADS, str(f)], stdout=subprocess.PIPE, text=True
    )
    try:
        assert p.stdout.readline() == "ready\n"
        assert not procstop.is_stopped(p.pid), "a running child read as stopped"
        procstop.sigstop(p)
        assert procstop.is_stopped(p.pid)
        size = f.stat().st_size
        time.sleep(0.2)
        assert f.stat().st_size == size, "the child wrote after sigstop() returned"
        p.send_signal(signal.SIGCONT)
        end = time.monotonic() + 5
        while procstop.is_stopped(p.pid) or f.stat().st_size == size:
            assert time.monotonic() < end, "the child did not run again after SIGCONT"
            time.sleep(0.01)
    finally:
        p.send_signal(signal.SIGCONT)
        p.kill()
        p.wait()


def test_sigstop_fails_on_a_process_that_does_not_stop(tmp_path, monkeypatch):
    """A stop that never takes effect fails loudly after the timeout instead of
    letting the test go on with the process running."""
    p = subprocess.Popen(
        [sys.executable, "-c", "print('ready', flush=True)\nimport time\ntime.sleep(60)\n"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert p.stdout.readline() == "ready\n"
        monkeypatch.setattr(procstop, "is_stopped", lambda pid: False)
        monkeypatch.setattr(procstop, "thread_states", lambda pid: {"R": 2, "S": 3})
        t0 = time.monotonic()
        try:
            procstop.sigstop(p, timeout=0.2)
        except AssertionError as e:
            assert str(e) == (
                f"pid {p.pid} not stopped 0.2 s after SIGSTOP: thread states {{'R': 2, 'S': 3}}"
            )
        else:
            raise AssertionError("sigstop returned for a process that never read as stopped")
        assert time.monotonic() - t0 < 3
    finally:
        p.send_signal(signal.SIGCONT)
        p.kill()
        p.wait()


def test_thread_states_reads_a_real_child_running_then_stopped():
    """thread_states() on a real child: no T while it runs; only T once stopped
    (on Linux one count per thread, elsewhere the process state)."""
    p = subprocess.Popen(
        [sys.executable, "-c", "print('ready', flush=True)\nimport time\ntime.sleep(60)\n"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert p.stdout.readline() == "ready\n"
        running = procstop.thread_states(p.pid)
        assert running and "T" not in running, running
        procstop.sigstop(p)
        stopped = procstop.thread_states(p.pid)
        assert stopped and set(stopped) <= {"T", "t"}, stopped
    finally:
        p.send_signal(signal.SIGCONT)
        p.kill()
        p.wait()


def test_is_stopped_needs_every_thread_stopped(monkeypatch):
    """A process with one thread still running is not stopped, however many others
    are: the property sigstop() waits for (Verifier 3, PR 220: p4 survived)."""
    for states, want in (({"T": 3, "R": 1}, False), ({"T": 3, "t": 1}, True), ({}, False)):
        monkeypatch.setattr(procstop, "thread_states", lambda pid, s=states: s)
        assert procstop.is_stopped(12345) is want, states


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="Linux /proc per-thread states")
def test_thread_states_counts_every_thread_of_a_running_and_a_stopped_child(tmp_path):
    """On Linux thread_states() reads every task, not only the first: the BUSY_THREADS
    child has its main thread and four writers, running and stopped (Verifier 3,
    PR 220: p7 survived)."""
    p = subprocess.Popen(
        [sys.executable, "-c", BUSY_THREADS, str(tmp_path / "w")], stdout=subprocess.PIPE, text=True
    )
    try:
        assert p.stdout.readline() == "ready\n"
        running = procstop.thread_states(p.pid)
        assert sum(running.values()) >= 5, running
        procstop.sigstop(p)
        stopped = procstop.thread_states(p.pid)
        assert sum(stopped.values()) >= 5 and set(stopped) <= {"T", "t"}, stopped
    finally:
        p.send_signal(signal.SIGCONT)
        p.kill()
        p.wait()
