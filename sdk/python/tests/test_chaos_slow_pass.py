"""chaos.slow_passes and passes_for_kill: the replica's raft-slow-pass lines parsed,
and each survivor's kept for a kill from SLOW_PASS_BEFORE_MS before it to its failover."""

from __future__ import annotations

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
