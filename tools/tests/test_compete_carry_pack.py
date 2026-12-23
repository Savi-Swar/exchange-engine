"""scripts/compete_carry_pack.sh: the carry between a day's parts, packed by part 0's
job and unpacked by part 1's. These tests run the same script the compete-week
workflow calls, and check that the workflow's pack and unpack steps call it and
nothing else. Run 51250573655 lost part 0's logs to an inline pack step: its glob
matched in the wrong directory and tar's failure vanished into a pipe."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "compete_carry_pack.sh"
WORKFLOW = ROOT / ".github" / "workflows" / "compete-week.yml"
needs_zstd = pytest.mark.skipif(shutil.which("zstd") is None, reason="zstd CLI not found")


def run(*args: str | Path, cwd: Path | None = None, env: dict | None = None):
    return subprocess.run(
        ["bash", str(SCRIPT), *map(str, args)],
        capture_output=True, text=True, timeout=120, check=False, cwd=cwd, env=env,
    )  # fmt: skip


def logroot(d: Path, shards: int = 3) -> dict[str, bytes]:
    """A part 0's logroot: carry.json and each shard's logs, with distinct bytes, plus
    files the carry must not take (the day's bot results, stderr)."""
    files = {"carry.json": b'{"day": 0, "part": 0}'}
    for i in range(shards):
        files[f"shard{i}/input.bin"] = bytes([i]) * 48 * (100 + i)
        files[f"shard{i}/events.bin"] = bytes([0x80 | i]) * 48 * (130 + i)
        files[f"shard{i}/shard.meta"] = f"shards=3 shard={i}\n".encode()
    for name, data in files.items():
        (d / name).parent.mkdir(parents=True, exist_ok=True)
        (d / name).write_bytes(data)
    (d / "day0-part0").mkdir()
    (d / "day0-part0" / "1000.json").write_text("{}")
    (d / "shard0.err").write_text("resumed\n")
    return files


@needs_zstd
def test_a_packed_carry_unpacks_byte_for_byte_elsewhere(tmp_path):
    files = logroot(tmp_path / "part0")
    # run from another directory: the names must resolve inside the logroot
    r = run("pack", tmp_path / "part0", tmp_path / "carry", 3, cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    assert '"files": 10' in (tmp_path / "carry" / "pack.json").read_text()
    r = run("unpack", tmp_path / "carry", tmp_path / "part1", cwd=ROOT)
    assert r.returncode == 0, r.stderr
    got = {
        str(p.relative_to(tmp_path / "part1")): p.read_bytes()
        for p in (tmp_path / "part1").rglob("*")
        if p.is_file()
    }
    assert got == files  # every shard log, nothing else


@needs_zstd
def test_a_missing_shard_file_fails_the_pack(tmp_path):
    logroot(tmp_path / "part0")
    (tmp_path / "part0" / "shard2" / "events.bin").unlink()
    r = run("pack", tmp_path / "part0", tmp_path / "carry", 3, cwd=tmp_path)
    assert r.returncode != 0 and "has no shard2/events.bin" in r.stderr


@needs_zstd
def test_tar_failing_inside_the_pipe_fails_the_pack(tmp_path):
    # run 51250573655's failure: tar writes a partial archive and exits 2, zstd
    # compresses it and exits 0. Only the pipe's status can catch it (every file is
    # there and readable, so nothing after the pipe fails).
    logroot(tmp_path / "part0")
    shim = tmp_path / "bin"
    shim.mkdir()
    (shim / "tar").write_text(f'#!/bin/sh\n{shutil.which("tar")} "$@"\nexit 2\n')
    (shim / "tar").chmod(0o755)
    env = os.environ | {"PATH": f"{shim}{os.pathsep}{os.environ['PATH']}"}
    r = run("pack", tmp_path / "part0", tmp_path / "carry", 3, cwd=tmp_path, env=env)
    assert r.returncode != 0, r.stdout
    assert not (tmp_path / "carry" / "pack.json").exists()


@needs_zstd
def test_a_changed_byte_fails_the_unpack(tmp_path):
    logroot(tmp_path / "part0")
    assert run("pack", tmp_path / "part0", tmp_path / "carry", 3).returncode == 0
    # an archive that zstd and tar read fine, holding one changed byte
    ev = bytearray((tmp_path / "part0" / "shard1" / "events.bin").read_bytes())
    ev[-8] ^= 1
    (tmp_path / "part0" / "shard1" / "events.bin").write_bytes(bytes(ev))
    sums = (tmp_path / "carry" / "sha256.txt").read_bytes()
    assert run("pack", tmp_path / "part0", tmp_path / "carry", 3).returncode == 0
    (tmp_path / "carry" / "sha256.txt").write_bytes(sums)  # part 0's true checksums
    r = run("unpack", tmp_path / "carry", tmp_path / "part1")
    assert r.returncode != 0
    assert "shard1/events.bin" in r.stdout + r.stderr


PACK = "Pack the carry for part 1 (shard logs, carry.json)"
UNPACK = "Unpack the carry (checksums of part 0's logs)"


def workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text())


def all_steps(wf: dict) -> list[dict]:
    return [s for job in wf["jobs"].values() for s in job.get("steps", [])]


def test_the_workflow_packs_and_unpacks_with_the_script_and_nothing_else():
    wf = workflow()
    st = all_steps(wf)
    pack = [s for s in st if s.get("name") == PACK]
    unpack = [s for s in st if s.get("name") == UNPACK]
    assert len(pack) == 1 and len(unpack) == 1
    assert pack[0]["run"].strip() == "scripts/compete_carry_pack.sh pack /tmp/compete carry 3"
    assert unpack[0]["run"].strip() == "scripts/compete_carry_pack.sh unpack carry /tmp/compete"
    # no other step touches the archive or the checksums inline
    for s in st:
        if s.get("name") not in (PACK, UNPACK):
            run = s.get("run", "")
            assert "carry.tar.zst" not in run and "sha256.txt" not in run, s.get("name")
    # the pack names 3 shards because the compete runs start 3
    assert all("--shards 3" in s["run"] for s in st if "uv run compete-week" in s.get("run", ""))


def test_every_workflow_step_runs_bash_with_pipefail():
    # an explicit `shell: bash` is bash --noprofile --norc -eo pipefail; the implicit
    # default is bash -e, under which a failing stage before the last of a pipe is lost
    wf = workflow()
    assert wf["defaults"]["run"]["shell"] == "bash"
    for job in wf["jobs"].values():
        assert job.get("defaults", {}).get("run", {}).get("shell", "bash") == "bash"
    for s in all_steps(wf):
        assert s.get("shell", "bash") == "bash", s.get("name")
    text = SCRIPT.read_text()
    assert text.splitlines()[0] == "#!/usr/bin/env bash"
    assert "set -euo pipefail" in text
    assert os.access(SCRIPT, os.X_OK)
