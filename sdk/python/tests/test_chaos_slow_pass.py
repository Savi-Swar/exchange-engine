"""chaos.slow_passes and passes_for_kill: the replica's raft-slow-pass lines parsed,
and each survivor's kept for a kill from SLOW_PASS_BEFORE_MS before it to its failover."""

from __future__ import annotations

import pytest

from exchange_sdk import chaos

LINE = (
    "raft-slow-pass replica=1 t_ns={t} late_us=3000 pass_us=50000 step_us=100 meta_us=0 "
    "snapshot_us=0 rewrite_us=0 append_us=45000 send_us=200 restore_us=0 apply_us=700 "
    "image_us=0 cpu_us=900 vcsw=3 ivcsw=1 role={role} term=7\n"
)


def test_lines_parse_and_other_lines_are_skipped(tmp_path):
    f = tmp_path / "stderr.log"
    f.write_text(
        "exchange_server shard 0/1 ... callback API only\n"
        + LINE.format(t=1_000_000_000, role="F")
        + "replica 1: image at index 40 verified\n"
        + LINE.format(t=2_000_000_000, role="L")
    )
    ps = chaos.slow_passes(f)
    assert [p["t_ns"] for p in ps] == [1_000_000_000, 2_000_000_000]
    assert [p["role"] for p in ps] == ["F", "L"]
    p = ps[0]
    assert (p["replica"], p["late_us"], p["pass_us"], p["append_us"], p["term"]) == (
        1,
        3000,
        50000,
        45000,
        7,
    )
    assert p["other_us"] == 50000 - (100 + 45000 + 200 + 700)
    assert chaos.slow_passes(tmp_path / "missing.log") == []


def test_a_kill_keeps_survivors_passes_inside_its_window_only():
    t = 10_000_000_000
    ms = 1_000_000

    def p(at):
        return {"t_ns": at, "pass_us": 1}

    passes = {
        "0": [p(t - 501 * ms), p(t - 500 * ms), p(t + 80 * ms), p(t + 101 * ms)],
        "1": [p(t)],  # the killed replica
        "2": [p(t + 100 * ms)],
    }
    out = chaos.passes_for_kill(passes, killed=1, t_kill_ns=t, failover_ms=100.0)
    assert set(out) == {"0", "2"}
    assert [x["t_ms"] for x in out["0"]] == [-500.0, 80.0]
    assert [x["t_ms"] for x in out["2"]] == [100.0]
    assert "t_ns" not in out["0"][0]
    # No failover: kept up to SLOW_PASS_WINDOW_AFTER_S.
    out = chaos.passes_for_kill(passes, killed=1, t_kill_ns=t, failover_ms=None)
    assert [x["t_ms"] for x in out["0"]] == [-500.0, 80.0, 101.0]


def test_a_kill_with_no_failover_keeps_passes_up_to_the_window_after_it():
    t = 10_000_000_000
    ms = 1_000_000
    after = chaos.SLOW_PASS_WINDOW_AFTER_S * 1000
    passes = {"0": [{"t_ns": t + at * ms, "pass_us": 1} for at in (5000, after, after + 1)]}
    out = chaos.passes_for_kill(passes, killed=1, t_kill_ns=t, failover_ms=None)
    assert [x["t_ms"] for x in out["0"]] == [5000.0, float(after)]
    assert after == 10_000  # 10 s: the window chaos documents


def test_slow_pass_ms_reaches_every_replica_through_its_environment(tmp_path, monkeypatch):
    env = chaos.replica_env(7.5)
    assert env[chaos.SLOW_PASS_ENV] == "7.5"
    assert env["PATH"] == chaos.os.environ["PATH"]  # this process's environment plus it
    assert chaos.replica_env(None) is None
    seen = []

    class FakePopen:
        def __init__(self, cmd, **kw):
            seen.append(kw)

    g = chaos.Group(tmp_path / "exchange_server", 3, 2, tmp_path, 5, False, env=env)
    monkeypatch.setattr(chaos.subprocess, "Popen", FakePopen)
    for i in range(3):
        g.start(i)
    assert [kw["env"] for kw in seen] == [env] * 3


def test_steady_ns_reads_the_clock_of_the_servers_steady_clock(monkeypatch):
    calls = []
    monkeypatch.setattr(chaos.time, "clock_gettime_ns", lambda clk: calls.append(clk) or 11)
    monkeypatch.setattr(chaos.time, "monotonic_ns", lambda: 22)
    monkeypatch.setattr(chaos.sys, "platform", "darwin")
    assert chaos.steady_ns() == 11  # libc++ steady_clock: CLOCK_MONOTONIC_RAW
    assert calls == [chaos.time.CLOCK_MONOTONIC_RAW]
    monkeypatch.setattr(chaos.sys, "platform", "linux")
    assert chaos.steady_ns() == 22  # libstdc++: CLOCK_MONOTONIC, which time.monotonic reads


def test_run_hands_the_slow_pass_environment_to_the_group(tmp_path, monkeypatch):
    server = tmp_path / "src" / "server" / "exchange_server"
    server.parent.mkdir(parents=True)
    server.write_text("")
    got = []

    class Stop(Exception):
        pass

    def fake_group(*args, **kw):
        got.append(kw.get("env"))
        raise Stop

    monkeypatch.setattr(chaos, "Group", fake_group)
    for ms, want in ((20, "20"), (None, None)):
        with pytest.raises(Stop):  # run() got as far as building the group
            chaos.run(tmp_path, 3, 1, 0.1, 0.1, 2, tmp_path / "r", 5, False, slow_pass_ms=ms)
        env = got.pop()
        assert (env or {}).get(chaos.SLOW_PASS_ENV) == want, env
