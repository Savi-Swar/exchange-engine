"""Pure parts of the simulated competition: who takes part, and the reconciliation."""

import json
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import pytest

from exchange_sdk.compete_week import (
    MIX,
    cpu_summary,
    parse_cputime,
    population,
    proc_cpu_s,
    reconcile,
)


def test_population_has_every_kind_and_unique_accounts():
    pop = population(200, seed=1)
    kinds = Counter(p["kind"] for p in pop)
    assert len(pop) == 200 and set(kinds) == set(MIX)
    assert len({p["account"] for p in pop}) == 200
    assert kinds["mm"] == 40 and kinds["fix"] == 28 and kinds["flood"] == 4
    # FIX traders and slow consumers read the websocket feed; a third of the rest do.
    assert all(p["md"] == "ws" for p in pop if p["kind"] in ("fix", "slowws"))
    grpc_kinds = ("mm", "noise", "momo", "meanrev", "arb", "vanish")
    grpc_traders = [p for p in pop if p["kind"] in grpc_kinds]
    ws = sum(p["md"] == "ws" for p in grpc_traders)
    assert abs(ws - len(grpc_traders) / 3) <= 1


def test_population_is_deterministic_and_small_fields_keep_one_of_each():
    assert population(50, seed=3) == population(50, seed=3)
    small = Counter(p["kind"] for p in population(10, seed=1))
    assert sum(small.values()) == 10 and set(small) == set(MIX)
    assert sum(1 for _ in population(3, seed=1)) == 3


def test_reconcile_requires_exact_counts_except_late_fills_of_vanished_bots():
    log = {
        1: {"accepted": 10, "fills": 4},
        2: {"accepted": 5, "fills": 7},
        3: {"accepted": 5, "fills": 3},
    }
    mine = {
        1: {"accepted": 10, "fills": 4},  # exact
        2: {"accepted": 5, "fills": 6},  # vanished: a fill after it left is fine
        3: {"accepted": 6, "fills": 3},  # acknowledged an order the log lacks: lost
    }
    bad = reconcile(mine, log, vanished={2})
    assert [b["account"] for b in bad] == [3]
    bad = reconcile(mine, log, vanished=set())
    assert [b["account"] for b in bad] == [2, 3]


def test_parse_cputime_reads_every_ps_format():
    assert parse_cputime("0:01.23") == 1.23  # macOS
    assert parse_cputime("00:02:05") == 125  # Linux procps
    assert parse_cputime("1-00:00:01") == 86401
    assert parse_cputime(" 12:00 ") == 720


def test_proc_cpu_s_measures_this_process_and_none_for_a_dead_pid():
    t = proc_cpu_s(os.getpid())
    assert t is not None and t >= 0
    assert proc_cpu_s(2**22 + 12345) is None


def test_cpu_summary_names_the_busiest_process_per_day():
    s = cpu_summary(
        {"shard0": 10.0, "fix_gateway": 5.0, "ws_gateway": None},
        {"shard0": 70.0, "fix_gateway": 245.0, "ws_gateway": 3.0},
        {"host-grpc-0": 90.0, "host-fix-0": 30.0, "host-fix-1": 30.0},
        [("flood", 50.0), ("flood", 20.0), ("slowws", 1.0)],
        wall=100.0,
    )
    assert s["venue"] == {
        "shard0": {"cpu_s": 60.0, "cores": 0.6},
        "fix_gateway": {"cpu_s": 240.0, "cores": 2.4},
    }  # a process with no sample at the start has no day figure
    assert s["venue_cores"] == 3.0
    assert s["host_groups_cores"] == {"fix": 0.6, "grpc": 0.9}
    assert s["singles_by_kind"]["flood"] == {
        "procs": 2,
        "cpu_s": 70.0,
        "max_cpu_s": 50.0,
        "cores": 0.7,
    }
    assert s["hot_spot"] == "fix_gateway" and s["hot_spot_cores"] == 2.4


def test_a_badfix_that_died_before_its_health_check_is_one_incident_not_two():
    from exchange_sdk.compete_week import badfix_health_incidents

    line = "day 3: FIX gateway did not serve a clean session after malformed ones"
    # Raised before the health check: its error is the incident; this line was a second count.
    assert badfix_health_incidents(3, {"row": None, "error": "FixTimeout()"}) == ([], [line])
    # The health check ran and failed: still an incident.
    assert badfix_health_incidents(3, {"cases": {}, "healthy_after": False}) == ([line], [])
    assert badfix_health_incidents(3, {"cases": {}, "healthy_after": True}) == ([], [])
    # No result fields and no error: never drop it silently.
    assert badfix_health_incidents(3, {}) == ([line], [])


# What the gateway answered in the two diagnostic days of 2026-12-08 (runs 48094686850
# and 48094703273): every case answered, and the three that log on first left waiting.
ANSWERED = {
    "garbage_before_logon": "closed",
    "bad_checksum": "closed",
    "valid_after_bad_checksum": "closed",
    "missing_symbol": "exec_report",
    "seq_too_low": "logout",
    "oversized": "exec_report",
}
LEFT_WAITING = ANSWERED | {k: "ignored" for k in ("missing_symbol", "seq_too_low", "oversized")}


def test_only_a_case_with_no_answer_in_its_wait_is_unanswered():
    from exchange_sdk.botproc import UNANSWERED, unanswered_cases

    assert UNANSWERED == "ignored"  # the outcome string both hosts write, kept for old results
    assert unanswered_cases(ANSWERED) == []
    assert unanswered_cases(LEFT_WAITING) == ["missing_symbol", "seq_too_low", "oversized"]
    # A close is the answer to garbage and to a bad checksum; a close where a reply was
    # due is an answer too (a wrong one is not this count's business).
    assert unanswered_cases(ANSWERED | {"missing_symbol": "closed"}) == []
    # Any case can be unanswered, the ones that expect a close included.
    assert unanswered_cases(ANSWERED | {"bad_checksum": "ignored"}) == ["bad_checksum"]
    assert unanswered_cases({}) == []


def test_a_day_with_an_unanswered_case_fails_on_a_line_of_its_own():
    from exchange_sdk.compete_week import badfix_day, unanswered_total

    ok = {"cases": ANSWERED, "healthy_after": True, "cases_at_s": 60.0, "health_ms": 1100}
    entry, inc, twice = badfix_day(2, ok)
    assert entry["unanswered"] == [] and inc == [] and twice == []
    assert entry["cases"] == ANSWERED and entry["health_ms"] == 1100 and entry["day"] == 2

    late = ok | {"cases": LEFT_WAITING}
    entry, inc, twice = badfix_day(2, late)
    assert entry["unanswered"] == ["missing_symbol", "seq_too_low", "oversized"]
    assert inc == [
        "day 2: FIX gateway left 3 malformed-FIX cases unanswered within the wait "
        "(missing_symbol, seq_too_low, oversized)"
    ]
    assert twice == []
    # Both failures at once are two lines, the health check's first, told apart by text.
    entry, inc, _ = badfix_day(2, late | {"healthy_after": False, "health_ms": 2070})
    assert inc == [
        "day 2: FIX gateway did not serve a clean session after malformed ones",
        "day 2: FIX gateway left 3 malformed-FIX cases unanswered within the wait "
        "(missing_symbol, seq_too_low, oversized)",
    ]
    # A participant that raised before its cases: its error is the incident.
    entry, inc, twice = badfix_day(2, {"row": None, "error": "FixTimeout()"})
    assert entry["unanswered"] == [] and entry["cases"] is None and inc == [] and len(twice) == 1

    one = badfix_day(2, ok | {"cases": ANSWERED | {"bad_checksum": "ignored"}})[0]
    assert unanswered_total([badfix_day(2, late)[0], badfix_day(2, ok)[0], one]) == 4
    assert unanswered_total([]) == 0
    assert unanswered_total([{"day": 0, "cases": LEFT_WAITING}]) == 0  # counted per entry only


def test_think_times_parse_per_kind_and_fall_back_to_the_tick():
    from exchange_sdk.compete_week import parse_think, think_ms

    think = parse_think("mm=100, fix=150,flood=200")
    assert think == {"mm": 100, "fix": 150, "flood": 200}
    assert think_ms("mm", think, 50) == 100
    assert think_ms("noise", think, 50) == 50  # no entry: --tick-ms
    assert think_ms("flood", {}, 50) == 0  # a flooder without an entry keeps its own tick
    assert parse_think("") == {}
    for bad in ("mm", "mm=0", "mm=-5", "mm=x", "badfix=100", "probe=10"):
        with pytest.raises(ValueError):
            parse_think(bad)


def test_the_python_host_gives_each_member_its_own_think_time(monkeypatch):
    import argparse

    from exchange_sdk import botproc

    added = []

    class Runner:
        def __init__(self, *args, **kw):
            pass

        def add(self, bot):
            added.append(bot)

        def stop(self):
            pass

        def run(self, seconds):
            raise RuntimeError("built")  # the bots are built; nothing to run

    monkeypatch.setattr(botproc, "BotRunner", Runner)
    monkeypatch.setattr(botproc, "_stop_hooks", [])
    group = [
        {"kind": "mm", "account": 1001, "seed": 1, "tick_ms": 120},
        {"kind": "noise", "account": 1002, "seed": 2},
    ]
    a = argparse.Namespace(
        group=json.dumps(group), md="grpc", ws="", targets="127.0.0.1:1", symbols=2,
        rate_limit=100, day=0, tick_ms=70, seconds=1,
    )  # fmt: skip
    with pytest.raises(RuntimeError, match="built"):
        botproc.run_host(a)
    assert [b.tick_ms for b in added] == [120, 70]


def test_flood_burst_and_tick_reach_the_flooder(monkeypatch):
    import argparse

    from exchange_sdk import botproc

    built = []

    class Runner:
        def __init__(self, *args, **kw):
            pass

        def add(self, bot):
            built.append(bot)

        def stop(self):
            pass

        def run(self, seconds):
            raise RuntimeError("built")

    monkeypatch.setattr(botproc, "BotRunner", Runner)
    monkeypatch.setattr(botproc, "_stop_hooks", [])
    a = argparse.Namespace(
        kind="flood", account=1201, symbols=2, seed=1, md="grpc", ws="", targets="127.0.0.1:1",
        rate_limit=100, day=0, tick_ms=200, flood_burst=5, seconds=1, vanish_after=0,
    )  # fmt: skip
    with pytest.raises(RuntimeError, match="built"):
        botproc.run_grpc(a)
    assert (built[0].tick_ms, built[0].burst) == (200, 5)


def test_badfix_delay_reaches_run_badfix_and_is_passed_only_when_set(monkeypatch, tmp_path):
    from exchange_sdk import botproc
    from exchange_sdk.compete_week import badfix_delay_args

    # compete-ab runs the base build's sdk_bot_host, which may not know the flag
    assert badfix_delay_args(0) == [] and badfix_delay_args(0.0) == []
    assert badfix_delay_args(45.0) == ["--badfix-delay-s", "45.0"]

    seen = {}

    def fake(host, port, account, seconds, delay_s=0.0):
        seen.update(host=host, port=port, account=account, seconds=seconds, delay_s=delay_s)
        return {"row": None}

    monkeypatch.setattr(botproc, "run_badfix", fake)
    out = tmp_path / "r.json"
    argv = ["--kind", "badfix", "--account", "7", "--fix", "127.0.0.1:9", "--seconds", "30"]
    assert botproc.main([*argv, "--badfix-delay-s", "45", "--out", str(out)]) == 0
    assert seen == {"host": "127.0.0.1", "port": 9, "account": 7, "seconds": 30.0, "delay_s": 45.0}
    assert json.loads(out.read_text())["error"] is None


def test_think_times_flood_burst_and_badfix_delay_reach_every_command_and_the_config():
    import argparse

    from exchange_sdk.compete_week import bot_cmd, day_config, host_cmd, host_spec

    think = {"mm": 100, "fix": 150, "flood": 200}
    a = argparse.Namespace(
        symbols=8, rate_limit=1000, tick_ms=50, flood_burst=5, badfix_delay_s=60.0,
        host_impl="cpp", build="/b", shards=3, days=1, day_seconds=600.0, seed=1,
        day_index=0, think_reason="why", fix_max_msg_rate=1000, fix_msg_burst=200,
        max_open_orders=500,
    )  # fmt: skip
    venue = ("127.0.0.1:1,127.0.0.1:2", "ws://127.0.0.1:3/", 4)

    def flag(argv, name):
        return argv[argv.index(name) + 1]

    out = Path("/o")
    flood = bot_cmd(
        a, think, venue, {"kind": "flood", "account": 7, "seed": 1, "md": "grpc"}, 2, 9, out
    )
    assert flag(flood, "--tick-ms") == "200" and flag(flood, "--flood-burst") == "5"
    assert flag(flood, "--badfix-delay-s") == "60.0" and flag(flood, "--seed") == "12"
    momo = bot_cmd(
        a, think, venue, {"kind": "momo", "account": 8, "seed": 1, "md": "ws"}, 0, 9, out
    )
    assert flag(momo, "--tick-ms") == "50"  # no think time for the kind: the tick

    grp = [{"kind": "mm", "account": 1, "seed": 3}, {"kind": "fix", "account": 2, "seed": 4}]
    spec = host_spec(grp, 1, think, a.tick_ms)
    assert [(m["tick_ms"], m["seed"]) for m in spec] == [(100, 31), (150, 41)]
    cpp = host_cmd(a, think, venue, "ws", spec, 1, 9, out)
    assert json.loads(flag(cpp, "--group")) == spec and flag(cpp, "--badfix-delay-s") == "60.0"
    a.host_impl = "python"
    py = host_cmd(a, think, venue, "grpc", spec, 1, 9, out)
    assert json.loads(flag(py, "--group")) == spec and flag(py, "--kind") == "host"

    a.badfix_delay_s = 0.0  # unset: no flag, so a base build's host still parses its argv
    assert "--badfix-delay-s" not in host_cmd(a, think, venue, "ws", spec, 1, 9, out)

    cfg = day_config(a, think, 1000)
    assert cfg["think_ms"] == think and cfg["think_ms_reason"] == "why"
    assert cfg["flood_burst"] == 5 and cfg["badfix_delay_s"] == 0.0 and cfg["day_messages"] == 1000


def _day_result(incidents, replay=True):
    return {
        "messages": 10,
        "trades": 1,
        "sizing": {},
        "incidents": incidents,
        "incident_free": not incidents,
        "check": {"logs_replay_identically": replay, "mismatches": []},
    }


def test_main_exits_1_with_incidents_and_0_with_incidents_ok(monkeypatch, tmp_path, capsys):
    from exchange_sdk import compete_week

    res = {}
    monkeypatch.setattr(compete_week, "run", lambda a: res["day"])
    out = tmp_path / "day.json"
    argv = ["--build", "/b", "--out", str(out)]
    res["day"] = _day_result([])
    assert compete_week.main(argv) == 0
    res["day"] = _day_result(["day 0: badfix 7 unhealthy"])
    assert compete_week.main(argv) == 1
    assert json.loads(out.read_text())["incidents"] == ["day 0: badfix 7 unhealthy"]
    capsys.readouterr()
    assert compete_week.main([*argv, "--incidents-ok"]) == 0
    assert "::warning::1 incidents; " in capsys.readouterr().out
    # a venue whose log does not replay is not a diagnostic finding
    res["day"] = _day_result(["shard0: replay differs from the live event log"], replay=False)
    assert compete_week.main([*argv, "--incidents-ok"]) == 1
    assert "::error::--incidents-ok does not cover: logs did not replay" in capsys.readouterr().out


@pytest.mark.parametrize("bad", ["nan", "inf", "-inf", "-1", "soon"])
def test_a_badfix_delay_must_be_a_finite_time_of_zero_or_more(bad, tmp_path, capsys):
    from exchange_sdk import botproc, compete_week

    assert botproc.seconds_arg("0") == 0.0 and botproc.seconds_arg("60.5") == 60.5
    week = ["--build", "/b", "--out", str(tmp_path / "d.json"), f"--badfix-delay-s={bad}"]
    with pytest.raises(SystemExit) as e:
        compete_week.main(week)
    assert e.value.code == 2 and "--badfix-delay-s" in capsys.readouterr().err
    bot = ["--kind", "badfix", "--account", "7", "--seconds", "1", "--fix", "127.0.0.1:9"]
    with pytest.raises(SystemExit) as e:
        botproc.main([*bot, f"--badfix-delay-s={bad}", "--out", str(tmp_path / "b.json")])
    assert e.value.code == 2


def test_main_fails_a_diagnostic_run_on_a_harness_failure(monkeypatch, tmp_path, capsys):
    from exchange_sdk import compete_week

    res = _day_result(["shard 0 exited -11"])
    res["check"]["harness_failures"] = ["shard 0 exited -11"]
    monkeypatch.setattr(compete_week, "run", lambda a: res)
    argv = ["--build", "/b", "--out", str(tmp_path / "day.json"), "--incidents-ok"]
    assert compete_week.main(argv) == 1
    want = "::error::--incidents-ok does not cover: 1 harness failures (first: shard 0 exited -11)"
    assert want in capsys.readouterr().out


def _ready(cmd: list[str]) -> subprocess.Popen:
    """Start cmd and wait for its first line, so its signal handling is in place."""
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline() == "ready\n"
    return p


def test_stop_processes_reports_a_bad_exit_and_kills_what_ignores_sigterm():
    from exchange_sdk.compete_week import stop_processes

    code = (
        "import signal, sys, time; signal.signal(signal.SIGTERM, lambda *a: sys.exit(0)); "
        "print('ready', flush=True); time.sleep(30)"
    )
    clean = _ready([sys.executable, "-c", code])
    by_term = subprocess.Popen(["sleep", "30"])  # dies by the SIGTERM itself: also clean
    bad = _ready(["sh", "-c", "trap 'exit 3' TERM; echo ready; while :; do sleep 0.1; done"])
    stuck = _ready(["sh", "-c", "trap '' TERM; echo ready; exec sleep 30"])
    # a crash during the day: dead of a signal that is not the SIGTERM, before the stop
    crashed = _ready(["sh", "-c", "echo ready; kill -SEGV $$"])
    assert crashed.wait(timeout=10) == -signal.SIGSEGV
    t0 = time.monotonic()
    named = [
        ("clean", clean),
        ("by_term", by_term),
        ("shard 1", bad),
        ("shard 2", crashed),
        ("stuck", stuck),
    ]
    lines = stop_processes(named, 1)
    assert lines == [
        "shard 1 exited 3",
        f"shard 2 exited {-signal.SIGSEGV}",
        "stuck did not stop within 1 s and was killed",
    ]
    assert clean.returncode == 0 and by_term.returncode == -signal.SIGTERM
    assert stuck.returncode == -signal.SIGKILL
    assert time.monotonic() - t0 < 10
    # a process that had already exited cleanly is not reported again
    assert stop_processes([("clean", clean)], 1) == []


def test_kill_hung_kills_a_process_still_running_after_the_close(tmp_path):
    from exchange_sdk.compete_week import kill_hung

    hung = subprocess.Popen(["sleep", "30"])
    done = subprocess.Popen(["true"])
    done.wait()
    host = subprocess.Popen(["sleep", "30"])  # two members of one host share it
    procs = [
        ({"kind": "mm", "account": 1001}, tmp_path / "1001.json", hung),
        ({"kind": "noise", "account": 1002}, tmp_path / "1002.json", done),
        ({"kind": "fix", "account": 1101}, tmp_path / "1101.json", host),
        ({"kind": "fix", "account": 1102}, tmp_path / "1102.json", host),
    ]
    assert kill_hung(3, procs) == [
        "day 3: mm 1001 hung past the day and was killed",
        "day 3: fix 1101 hung past the day and was killed",
    ]
    assert hung.poll() is not None and host.poll() is not None


def test_load_summary_is_data_only_and_never_gates_a_day():
    from exchange_sdk.compete_week import load_summary

    s = load_summary([1.6, 3.0, 30.0, 40.0, 45.0, 46.0, 47.0, 50.0, 51.0, 67.9], cores=4)
    assert (s["cores"], s["samples"], s["median"], s["p90"], s["max"]) == (4, 10, 46.0, 67.9, 67.9)
    assert "over_limit" not in s and "limit" not in s
    empty = load_summary([], cores=4)
    assert empty["median"] is None and empty["samples"] == 0


# /proc/stat aggregate lines: user nice system idle iowait irq softirq steal guest guest_nice
STAT0 = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 25 0 12 200 12 0 0 0 0 0\nintr 1 2 3\n"


def stat(user=100, system=50, idle=800, iowait=50, steal=0, guest=0):
    return f"cpu  {user} 0 {system} {idle} {iowait} 0 0 {steal} {guest} 0\nintr 1\n"


def test_proc_stat_jiffies_counts_idle_and_iowait_as_free_and_steal_as_busy():
    from exchange_sdk.compete_week import proc_stat_jiffies

    assert proc_stat_jiffies(STAT0) == (150, 1000)  # the per-cpu line is not read
    assert proc_stat_jiffies(stat(steal=40)) == (190, 1040)  # a stolen CPU is not ours
    # guest time is already inside user: counting it again would overstate busy
    assert proc_stat_jiffies(stat(guest=30)) == (150, 1000)
    assert proc_stat_jiffies("intr 1 2 3\n") is None
    assert proc_stat_jiffies("") is None


def test_busy_cores_is_the_busy_share_of_the_interval_times_the_cpu_count():
    from exchange_sdk.compete_week import busy_cores, proc_stat_jiffies

    a = proc_stat_jiffies(stat())
    # 300 more busy jiffies and 100 more idle in 400: 3 of 4 cores busy
    b = proc_stat_jiffies(stat(user=300, system=150, idle=900))
    assert busy_cores(a, b, 4) == 3.0
    # only iowait moves: nothing busy
    assert busy_cores(a, proc_stat_jiffies(stat(iowait=450)), 4) == 0.0
    # no interval, or no /proc/stat (macOS): no sample
    assert busy_cores(a, a, 4) is None
    assert busy_cores(None, a, 4) is None and busy_cores(a, None, 4) is None


def test_cpu_sampler_measures_each_interval_not_the_time_since_the_first_read():
    from exchange_sdk.compete_week import CpuSampler

    s = CpuSampler(cores=4, read=lambda: None)
    assert s.observe(stat()) is None  # the first read only starts an interval
    # +300 busy, +100 free: 3 of 4 cores; then +100 busy, +300 free: 1 of 4
    assert s.observe(stat(user=300, system=150, idle=900)) == 3.0
    assert s.observe(stat(user=400, system=150, idle=1200)) == 1.0
    # an average since the first read would give 2.0 here
    assert s.samples == [3.0, 1.0]
    # a failed read ends the interval; the next read starts a new one
    assert s.observe(None) is None
    assert s.observe(stat(user=500, system=150, idle=1200)) is None
    assert s.observe(stat(user=900, system=150, idle=1200)) == 4.0
    assert s.samples == [3.0, 1.0, 4.0]


def test_cpu_over_limit_days_reads_the_cpu_gate_not_the_load():
    from exchange_sdk.compete_week import cpu_over_limit_days

    days = [
        {"day": 0, "cpu_busy": {"over_limit": False}, "load_1m": {"median": 40.0}},
        {"day": 1, "cpu_busy": {"over_limit": True}, "load_1m": {"median": 1.0}},
        {"day": 2, "cpu_busy": {"over_limit": False}, "load_1m": {"median": 9.0}},
    ]
    assert cpu_over_limit_days(days) == [1]
    assert cpu_over_limit_days([]) == []


def test_cpu_sampler_poll_reads_through_its_reader():
    from exchange_sdk.compete_week import CpuSampler

    snaps = iter([stat(), stat(user=200, idle=1100), None])
    s = CpuSampler(cores=2, read=lambda: next(snaps))
    assert s.poll() is None and s.poll() == 0.5 and s.poll() is None
    assert s.samples == [0.5]


def test_cpu_busy_summary_flags_a_day_whose_median_busy_cores_pass_the_limit():
    from exchange_sdk.compete_week import CPU_BUSY_LIMIT_SHARE, cpu_busy_summary

    assert CPU_BUSY_LIMIT_SHARE == 0.9
    # a start-up spike, then a saturated day
    busy = [1.0, 2.0, 3.7, 3.8, 3.8, 3.9, 3.9, 4.0, 4.0, 4.0]
    s = cpu_busy_summary(busy, cores=4)
    assert (s["cores"], s["samples"], s["median"], s["p90"], s["max"]) == (4, 10, 3.9, 4.0, 4.0)
    assert s["source"] == "/proc/stat" and s["limit_share"] == 0.9 and s["limit"] == 3.6
    assert s["over_limit"] is True and s["share_over_limit"] == 0.8
    # a start-up spike alone does not flag the day; the median does
    calm = [4.0, 1.3, 1.2, 1.2, 1.1, 1.2, 1.3]
    s = cpu_busy_summary(calm, cores=4)
    assert s["median"] == 1.2 and s["max"] == 4.0 and s["over_limit"] is False
    assert s["share_over_limit"] == round(1 / 7, 3)
    # exactly at the limit is not over it; the limit scales with the CPU count
    assert cpu_busy_summary([3.6, 3.6, 3.6], cores=4)["over_limit"] is False
    # a sample at the limit is not over it in the share either
    assert cpu_busy_summary([3.6, 3.6, 3.7, 1.0], cores=4)["share_over_limit"] == 0.25
    assert cpu_busy_summary([3.61, 3.61, 3.61], cores=4)["over_limit"] is True
    assert cpu_busy_summary([3.7], cores=8)["limit"] == 7.2
    assert cpu_busy_summary([3.7], cores=8)["over_limit"] is False
    assert cpu_busy_summary([3.7], cores=4, limit_share=0.95)["over_limit"] is False
    # no samples (no /proc/stat): not over, and says so
    empty = cpu_busy_summary([], cores=4)
    assert empty["over_limit"] is False and empty["median"] is None and empty["samples"] == 0
    assert empty["source"] is None
