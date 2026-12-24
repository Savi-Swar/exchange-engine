"""The chaos harnesses always pass exchange_server --raft-files, so a run never rests
on the server's default (v2 since 2026-12-24). Their own default stays v1, the arm of
every chaos and soak result committed before then, so a rerun of one keeps its arm;
--raft-files v2 runs the server's default store."""

import inspect

import pytest

from exchange_sdk import chaos, chaos_soak


class Captured(Exception):
    pass


def test_the_group_and_run_default_to_v1():
    assert inspect.signature(chaos.Group).parameters["raft_files"].default == "v1"
    assert inspect.signature(chaos.run).parameters["raft_files"].default == "v1"


@pytest.mark.parametrize(("argv", "want"), [([], "v1"), (["--raft-files", "v2"], "v2")])
def test_the_chaos_command_passes_v1_unless_told_v2(monkeypatch, tmp_path, argv, want):
    seen = {}

    def fake_run(*args, **kwargs):
        seen.update(kwargs)
        raise Captured

    monkeypatch.setattr(chaos, "run", fake_run)
    with pytest.raises(Captured):
        chaos.main(["--logs", str(tmp_path), *argv])
    assert seen["raft_files"] == want


@pytest.mark.parametrize(("argv", "want"), [([], "v1"), (["--raft-files", "v2"], "v2")])
def test_the_soak_command_passes_v1_unless_told_v2(monkeypatch, tmp_path, argv, want):
    seen = {}

    def fake_run(a):
        seen["raft_files"] = a.raft_files
        raise Captured

    monkeypatch.setattr(chaos_soak, "run", fake_run)
    with pytest.raises(Captured):
        chaos_soak.main(["--out", str(tmp_path / "soak.json"), *argv])
    assert seen["raft_files"] == want


def test_a_group_always_names_its_files(tmp_path, monkeypatch):
    """Group.start puts --raft-files on every replica's command line, whatever it is."""
    seen = []
    real = chaos.subprocess.Popen

    def popen(cmd, *args, **kw):
        if str(cmd[0]).endswith("exchange_server"):
            seen.append(cmd)
            return None
        return real(cmd, *args, **kw)

    monkeypatch.setattr(chaos.subprocess, "Popen", popen)
    for files in ("v1", "v2"):
        seen.clear()
        g = chaos.Group(tmp_path / "exchange_server", 3, 2, tmp_path / files, 5, True)
        g.raft_files = files
        g.start(0)
        cmd = seen[0]
        assert cmd[cmd.index("--raft-files") + 1] == files
