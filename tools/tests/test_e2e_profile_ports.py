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


def test_a_replicated_arm_with_no_raft_files_flag_is_pinned_to_v1(tmp_path):
    """Every replicated result committed before 2026-12-24 ran v1, the server's default
    then: an arm naming no --raft-files gets v1, one naming it keeps its own, and a
    binary from before the flag gets nothing (it runs v1 and would refuse the flag)."""
    new, old = tmp_path / "new", tmp_path / "old"
    new.write_bytes(b"\x7fELF ... [--raft-files v1|v2 (default v2)] ...")
    old.write_bytes(b"\x7fELF ... [--raft-rename-over] ...")
    assert ep.pinned_raft_files(new, []) == ["--raft-files", "v1"]
    assert ep.pinned_raft_files(new, ["--raft-fsync"]) == ["--raft-files", "v1"]
    assert ep.pinned_raft_files(new, ["--raft-files", "v2"]) == []
    assert ep.pinned_raft_files(old, []) == []
