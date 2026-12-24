"""Where the server's default (--raft-files v2 since #173) is not what a path runs.

Every reproduce path keeps --raft-files v1, the arm of every replicated result
committed before 2026-12-24, so a rerun of one keeps its arm; one CI chaos smoke
runs v1 so the old files keep an end-to-end run, and the binary chaos smoke runs
v2, the default. This file reads each of those pins, so a flip of one fails here.
The chaos harnesses' own defaults are pinned in sdk/python/tests/
test_raft_files_default.py and e2e_profile's in test_e2e_profile_ports.py."""

from __future__ import annotations

import re
from pathlib import Path

import yaml
from test_replication import V1_FILES

REPO = Path(__file__).resolve().parents[2]


def text(rel: str) -> str:
    return (REPO / rel).read_text()


def flags(line: str) -> list[str]:
    """Every value passed to --raft-files on one line."""
    return re.findall(r"--raft-files[ =]\"?([^\s\"]+)", line)


def test_the_server_default_is_v2_and_v1_files_are_v1():
    assert re.search(r"^  int raft_files = 2;$", text("src/server/server_main.cpp"), re.M)
    assert V1_FILES == ["--raft-files", "v1"]


def test_soaks_yml_defaults_and_falls_back_to_v1():
    wf = yaml.safe_load(text(".github/workflows/soaks.yml"))
    on = wf.get("on", wf.get(True))  # yaml 1.1 reads a bare `on` as True
    assert on["workflow_dispatch"]["inputs"]["raft_files"]["default"] == "v1"
    src = text(".github/workflows/soaks.yml")
    lines = [
        ln
        for ln in src.splitlines()
        if "--raft-files" in ln and not ln.strip().startswith("description:")
    ]
    assert len(lines) == 2, lines
    for ln in lines:
        assert ln.strip().startswith("--raft-files \"${{ inputs.raft_files || 'v1' }}\""), ln
    jobs = {
        name: "\n".join(str(s.get("run", "")) for s in job.get("steps", []))
        for name, job in wf["jobs"].items()
    }
    passing = sorted(name for name, run in jobs.items() if "--raft-files" in run)
    assert passing == ["chaos", "kills"], passing  # chaos48 and kills1000


def test_the_k8s_replicas_run_v1():
    src = text("k8s/replicated.yaml")
    lines = [
        ln for ln in src.splitlines() if "--raft-files" in ln and not ln.strip().startswith("#")
    ]
    assert len(lines) == 1, lines
    assert "--replica-id" in lines[0] and flags(lines[0]) == ["v1"], lines


def test_pause_rejoin_runs_its_cluster_on_v1():
    src = text("scripts/pause_rejoin.py")
    assert src.count("t.Cluster(") == 1
    assert "c = t.Cluster(root, extra=[*t.V1_FILES, *extra])" in src


def test_submit_stall_probe_passes_v1_to_a_replicated_shard():
    src = text("scripts/submit_stall_probe.py")
    assert (
        '        if replicated and b"--raft-files" in server.read_bytes():\n'
        '            extra += ["--raft-files", "v1"]\n'
    ) in src
    assert len(re.findall(r"--raft-files", src)) == 2


def chaos_smokes(src: str) -> dict[str, list[str]]:
    """The --raft-files values of each `uv run chaos` line, by client."""
    out: dict[str, list[str]] = {}
    for ln in src.splitlines():
        if "uv run chaos " in ln:
            key = "binary" if "--client binary" in ln else "default"
            assert key not in out, ln
            out[key] = flags(ln)
    return out


def test_ci_keeps_one_chaos_smoke_on_v1_and_the_binary_smoke_on_v2():
    for rel in (".github/workflows/ci.yml", "scripts/ci-local.sh"):
        assert chaos_smokes(text(rel)) == {"default": ["v1"], "binary": ["v2"]}, rel


def test_design_names_the_smokes_files_and_the_upgrade_tests():
    design = re.sub(r"\s+", " ", text("DESIGN.md"))
    smokes = chaos_smokes(text(".github/workflows/ci.yml"))
    assert (
        f"CI's chaos smoke passes {smokes['default'][0]}, so v1 keeps an end-to-end run, and "
        f"its binary chaos smoke {smokes['binary'][0]}. `test_raft_files_pins.py` reads each "
        "of these pins."
    ) in design
    tests = text("tools/tests/test_replication.py")
    gtests = text("tests/raft_files_v2_test.cpp")
    for name in (
        "test_a_lone_v1_replica_rejoins_a_running_v2_group",
        "test_a_rolling_upgrade_one_replica_at_a_time_under_load",
    ):
        assert f"def {name}(" in tests and f"`{name}`" in design, name
    assert "TEST(RaftFilesV2Convert, " in gtests and "(`RaftFilesV2Convert`)" in design
