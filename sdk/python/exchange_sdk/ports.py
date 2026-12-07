"""Ports for local servers that tests, chaos runs, competitions and benchmarks start.

Binding port 0, reading the port the OS chose, closing the socket and letting
the server bind it later hands out a port from the kernel's ephemeral range,
the same range outbound connections draw their local port from. In the gap a
connection to some other port (a readiness probe, a gRPC client, a peer of a
restarted replica) can be given it, and the server then fails with "Address
already in use"; a probe to that very port can even connect to itself. That is
what fix_gateway hit in CI run 47817884062.

free_port() picks below the ephemeral range instead, where the kernel never
assigns a local port, checks the port is free by binding it, and never hands
out the same port twice in one process.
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


def free_port() -> int:
    """A port below the ephemeral range that nothing listens on now."""
    lo, _ = ephemeral_range()
    if lo <= LOWEST + 1000:
        raise RuntimeError(f"ephemeral range starts at {lo}: no room below it for test ports")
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
    raise RuntimeError(f"no free port found in [{LOWEST}, {lo})")
