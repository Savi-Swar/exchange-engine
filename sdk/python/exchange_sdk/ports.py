"""Ports for local servers that tests, chaos runs, competitions and benchmarks start.

Binding port 0, reading the port the OS chose, closing the socket and letting
the server bind it later hands out a port from the kernel's ephemeral range,
the same range outbound connections draw their local port from. In the gap a
connection to some other port (a readiness probe, a gRPC client, a peer of a
restarted replica) can be given it, and the server then fails with "Address
already in use"; a probe to that very port can even connect to itself. That is
the inferred cause of fix_gateway's failure in CI run 47817884062 (consistent
with its log, which does not print the port).

free_port() picks below the ephemeral range instead, where the kernel never
assigns a local port, checks the port is free by binding it, and never hands
out the same port twice in one process. On a host with no room below the range
it falls back to os_assigned_port(), which keeps the old race.
"""

from __future__ import annotations

import random
import socket
import subprocess
import sys
from pathlib import Path

LOWEST = 10000
_given: set[int] = set()
_rng = random.Random()


def ephemeral_range() -> tuple[int, int]:
    """The kernel's range for automatically assigned local ports."""
    try:
        lo, hi = Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split()
        return int(lo), int(hi)
    except (OSError, ValueError):
        pass
    if sys.platform == "darwin":
        try:
            out = subprocess.run(
                ["sysctl", "-n", "net.inet.ip.portrange.first", "net.inet.ip.portrange.last"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.split()
            return int(out[0]), int(out[1])
        except (OSError, subprocess.CalledProcessError, ValueError, IndexError):
            return 49152, 65535
    return 32768, 65535


def os_assigned_port() -> int:
    """The old way: a port the OS picks from the ephemeral range, released at once.
    Open to the race above; used only when there is no room below the range."""
    for _ in range(100):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port not in _given:
            _given.add(port)
            return port
    raise RuntimeError("the OS kept assigning ports already handed out")


def free_port() -> int:
    """A port below the ephemeral range that nothing listens on now.

    A host that widens the ephemeral range (1024-65535 or 10000-65535 is common on
    busy servers and some container hosts) leaves no room below it; then, and if
    no free port turns up below it, this falls back to os_assigned_port(), which
    works as before #41 but keeps that race."""
    lo, _ = ephemeral_range()
    if lo > LOWEST + 1000:
        for _ in range(1000):
            port = _rng.randrange(LOWEST, lo)
            if port in _given:
                continue
            with socket.socket() as s:
                try:
                    s.bind(("0.0.0.0", port))
                except OSError:
                    continue
            _given.add(port)
            return port
    return os_assigned_port()
