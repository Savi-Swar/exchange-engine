"""scripts/e2e_profile.py --replicas: no replica's gRPC port is another's binary port."""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("e2e_profile", REPO / "scripts" / "e2e_profile.py")
ep = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ep)


def test_replica_port_ranges_are_disjoint():
    for n in (1, 3, 5, 7):
        g, b = ep.replica_ports(n)
        assert len(set(g) | set(b)) == 2 * n
