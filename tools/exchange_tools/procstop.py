"""Stop child processes so that none outlives its caller."""

from __future__ import annotations

import subprocess
from collections.abc import Sequence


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
