"""Stop child processes so that none outlives its caller."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import time
from collections.abc import Sequence
from pathlib import Path


def stop(named: Sequence[tuple[str, subprocess.Popen]], timeout: float = 5.0) -> list[str]:
    """SIGTERM every process still running, wait up to `timeout` s for each, then
    SIGKILL and reap any still running.

    Returns a line for each process that needed the kill, so a caller can fail on a
    process that ignores SIGTERM instead of leaving it behind; empty when every
    process stopped on its own."""
    for _, p in named:
        if p.poll() is None:
            p.terminate()
    killed = []
    for name, p in named:
        try:
            p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            killed.append(
                f"{name} (pid {p.pid}) was still running {timeout:g} s after SIGTERM and was killed"
            )
    return killed


def is_stopped(pid: int) -> bool:
    """True when the process is in a job-control stop: on Linux every thread of it
    (state T or t in /proc/<pid>/task/*/stat), elsewhere the process state ps reads
    (macOS suspends the whole task). False while any thread still runs."""
    task = Path(f"/proc/{pid}/task")
    if task.is_dir():
        try:
            for t in task.iterdir():
                s = (t / "stat").read_text()
                if s[s.rindex(")") + 2] not in "Tt":
                    return False
        except (OSError, ValueError):  # a thread came or went: read again
            return False
        return True
    r = subprocess.run(["ps", "-o", "state=", "-p", str(pid)], capture_output=True, text=True)
    return r.stdout.strip().startswith("T")


def sigstop(p: subprocess.Popen, timeout: float = 5.0) -> None:
    """SIGSTOP `p` and return once it has stopped. kill() returns before that: on
    Linux one thread is woken and the group stop begins only when it runs, so the
    process's other threads can go on (receive, write, answer) for as long as that
    takes on a busy machine. A test that relies on the process doing nothing waits
    here."""
    p.send_signal(signal.SIGSTOP)
    end = time.monotonic() + timeout
    while not is_stopped(p.pid):
        if time.monotonic() > end:
            raise AssertionError(f"pid {p.pid} not stopped {timeout:g} s after SIGSTOP")
        time.sleep(0.001)


# -- processes that are not our children ------------------------------------------------
# scripts/ten_shards_cell.py starts exchange_server and loadgen itself and records each one
# in <work>/server.pids ("<name> <pid>" per line) as it starts it. If the cell dies
# without stopping them (SIGKILL, a test that gave up on it), they are re-parented to
# launchd and no wait() of ours can reap them; reap_cells finds them by pid.

PIDS_FILE = "server.pids"


def _command(pid: int) -> str | None:
    """The command line of a live (not zombie) process; None if it is gone."""
    # -ww: procps ps cuts args to 80 columns with no terminal, which hid a name past
    # column 80 (a long work path) and left that shard running as "a reused pid"
    r = subprocess.run(
        ["ps", "-ww", "-o", "stat=,args=", "-p", str(pid)], capture_output=True, text=True
    )
    line = r.stdout.strip()
    if r.returncode != 0 or not line:
        return None
    stat, _, args = line.partition(" ")
    return None if stat.startswith("Z") else args.strip()


def recorded(work_dirs: Sequence[Path]) -> list[tuple[str, int]]:
    """(name, pid) for every process a cell recorded under these work dirs."""
    out = []
    for w in work_dirs:
        f = Path(w) / PIDS_FILE
        if f.exists():
            for line in f.read_text().splitlines():
                name, _, pid = line.partition(" ")
                if pid.strip().isdigit():
                    out.append((name, int(pid)))
    return out


def stop_pids(named: Sequence[tuple[str, int]], timeout: float = 2.0) -> list[str]:
    """SIGTERM each recorded process still running (its command line must name it, so a
    reused pid is left alone), wait up to `timeout` s, then SIGKILL any still running.
    Returns a line for each that was running: each outlived the cell that started it."""
    live = [(n, p, c) for n, p in named if (c := _command(p)) is not None and n in c]
    for _, p, _ in live:
        with contextlib.suppress(ProcessLookupError):
            os.kill(p, signal.SIGTERM)
    end = time.monotonic() + timeout
    while time.monotonic() < end and any(_command(p) is not None for _, p, _ in live):
        time.sleep(0.05)
    lines = []
    for n, p, c in live:
        how = "stopped by SIGTERM"
        if _command(p) is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(p, signal.SIGKILL)
            how = f"still running {timeout:g} s after SIGTERM, killed"
        lines.append(f"{n} (pid {p}) outlived its cell: {how}: {c[:200]}")
    return lines


def reap_cells(
    cells: Sequence[tuple[str, subprocess.Popen]], work_dirs: Sequence[Path], timeout: float = 2.0
) -> list[str]:
    """Stop the cell processes (SIGTERM, `timeout` s, SIGKILL), then every server or loadgen
    they recorded that is still running. Returns a line for each process that had to be
    killed or that outlived its cell; empty when everything had stopped on its own."""
    return stop(cells, timeout) + stop_pids(recorded(work_dirs), timeout)
