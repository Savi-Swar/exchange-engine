import json
from pathlib import Path

import pytest

from exchange_tools.mdfanout import markdown


def result() -> dict:
    run = {
        "subscribers": 1000,
        "channels": 10,
        "offered_rate": 1000,
        "orders": 20000,
        "errors": 0,
        "deliveries": 26_000_000,
        "latency_us": {"p50": 410.2, "p99": 1830.5, "p999": 2600.0, "max": 9100.0},
        "skew_us": {"p50": 300.0, "p99": 1500.0, "max": 8000.0},
        "dropped_subscribers": 0,
    }
    return {
        "utc": "2026-12-04T05:00:00+00:00",
        "commit": "abcdef0123",
        "machine": {
            "cpu": "Apple M4",
            "cores": 10,
            "load_avg_1m": 1.4,
            "state": {"swap_used_mb": 900.0, "heavy_processes": []},
        },
        "symbols": 4,
        "channels": 10,
        "offered_rate": 1000,
        "seconds": 20.0,
        "runs": [
            {**run, "subscribers": 100, "latency_us": {**run["latency_us"], "p99": 85.25}},
            run,
        ],
    }


def test_markdown_has_one_row_per_subscriber_count():
    md = markdown(result())
    assert "commit `abcdef0`" in md and "0 other process(es)" in md
    assert "swap in use 900.0 MiB, 0 other process(es) above half a core or 1 GiB." in md
    assert (
        "| 1,000 | 26,000,000 | 411 µs | 1,831 µs | 2,600 µs | 9,100 µs | 1,500 µs | 0 | 0 |" in md
    )
    assert "| 100 | 26,000,000 | 411 µs | 85.3 µs |" in md  # latencies round up (410.2, 85.25)


def _run(variant: str, n: int, p99: float, complete: bool = True, rate: int = 1000) -> dict:
    return {
        "variant": variant,
        "subscribers": n,
        "offered_rate": rate,
        "drive_s": 20.5,
        "deliveries": 1,
        "errors": 0,
        "dropped_subscribers": 0 if complete else 3,
        "complete": complete,
        "expected_updates_per_subscriber": 30000,
        "min_updates_per_subscriber": 30000 if complete else 29000,
        "latency_us": {"p50": p99 / 4, "p99": p99, "p999": p99 * 2, "max": p99 * 3},
    }


def test_summary_ranges_per_variant_and_count():
    from exchange_tools.mdfanout import summarize

    s = summarize(
        [
            _run("base", 1000, 2500.0),
            _run("change", 1000, 900.0),
            _run("base", 1000, 2100.0),
            _run("change", 1000, 1500.0),
        ]
    )
    by = {x["variant"]: x for x in s}
    assert by["base"]["p99_us"] == [2100.0, 2500.0] and by["base"]["repeats"] == 2
    assert not by["base"]["meets_target"]
    assert by["change"]["p99_us"] == [900.0, 1500.0] and by["change"]["meets_target"]


def test_incomplete_feed_never_meets_target():
    from exchange_tools.mdfanout import summarize

    s = summarize([_run("x", 1000, 100.0), _run("x", 1000, 100.0, complete=False)])[0]
    assert not s["complete"] and not s["meets_target"] and s["dropped_subscribers"] == 3
    assert s["min_updates_per_subscriber"] == [30000, 29000]


def test_one_slow_repeat_fails_the_target():
    from exchange_tools.mdfanout import summarize

    s = summarize([_run("x", 1000, 1000.0), _run("x", 1000, 2000.0)])[0]
    assert not s["meets_target"]  # the worst repeat decides; 2,000 is not under 2 ms


def test_rows_are_per_offered_rate():
    from exchange_tools.mdfanout import summarize

    s = summarize([_run("x", 1000, 900.0, rate=10), _run("x", 1000, 90000.0, rate=1000)])
    by = {r["offered_rate"]: r for r in s}
    assert by[10]["meets_target"] and not by[1000]["meets_target"]
    assert by[10]["p99_us"] == [900.0, 900.0] and by[10]["drive_s"] == [20.5, 20.5]


def test_highest_rate_needs_complete_rows_and_shows_gaps():
    from exchange_tools.mdfanout import highest_rate_meeting_target, summarize

    runs = [
        _run("base", 1000, 1500.0, rate=10),
        _run("base", 1000, 2500.0, rate=100),
        _run("base", 1000, 1900.0, rate=300),  # passes above a failing rate: listed, not hidden
        _run("base", 1000, 100.0, complete=False, rate=1000),  # fast but dropped streams
        _run("change", 1000, 3000.0, rate=10),
        _run("base", 100, 100.0, rate=1000),  # another subscriber count: ignored
    ]
    h = highest_rate_meeting_target(summarize(runs), 1000)
    assert h["base"] == {"highest": 300, "rates_meeting": [10, 300], "rates": [10, 100, 300, 1000]}
    assert h["change"]["highest"] is None and h["change"]["rates_meeting"] == []


def test_dropped_stream_fails_the_row_even_if_marked_complete():
    from exchange_tools.mdfanout import summarize

    r = _run("x", 1000, 100.0)
    r["dropped_subscribers"] = 1
    assert not summarize([r])[0]["meets_target"]


def test_pid_stat_fields_counted_from_the_last_paren():
    from exchange_tools.mdfanout import parse_proc_pid_stat

    # comm with spaces and a ')' inside; utime 300, stime 45, threads 977
    rest = "S 1 2 3 4 5 6 7 8 9 10 300 45 0 0 20 0 977 0 12345"
    assert parse_proc_pid_stat("4242 (md fan) out) " + rest) == (345, 977)


def test_iowait_counts_as_idle():
    from exchange_tools.mdfanout import parse_proc_stat

    # user nice system idle iowait irq softirq steal
    text = "cpu  100 0 50 400 200 5 5 0\ncpu0 1 2 3 4 5\n"
    busy, total = parse_proc_stat(text)
    assert total == 760 and busy == 760 - 400 - 200


def _samples() -> list[dict]:
    # 1 s apart; the drive is (10, 14]: server busy there, idle before and after
    out = []
    for i in range(20):
        mono = 5.0 + i
        inside = 10.0 < mono <= 14.0
        out.append(
            {
                "mono_start": mono - 1.0,
                "mono": mono,
                "server_cores": 3.0 if inside else 0.1,
                "client_cores": 1.0 if inside else 0.0,
                "machine_cores": 4.0 if inside else 0.2,
                "server_threads": 900 if inside else 10,
            }
        )
    return out


def test_cpu_window_is_exactly_the_drive():
    from exchange_tools.mdfanout import cpu_window

    w = cpu_window(_samples(), 10.0, 14.0, 4)
    assert w["samples"] == 4 and w["window_s"] == 4.0 and w["cores"] == 4
    assert w["server_cores"] == 3.0 and w["machine_cores"] == 4.0 and w["client_cores"] == 1.0
    assert w["server_threads_max"] == 900


def test_cpu_window_with_no_samples_is_none_not_everything():
    from exchange_tools.mdfanout import cpu_window

    assert cpu_window(_samples(), 100.0, 110.0, 4) is None


def test_summary_uses_the_drive_stamps_over_the_tail_window():
    from exchange_tools.mdfanout import Sampler

    s = Sampler.__new__(Sampler)  # no thread: feed samples directly
    s.samples, s._cores = _samples(), 4
    w = s.summary({"drive_s": 4.0, "drive_t0_mono_s": 10.0, "drive_t1_mono_s": 14.0})
    assert w["window"] == "drive" and w["server_cores"] == 3.0
    # without stamps: drive_s before the last sample's 1 s drain, here (19, 23]: idle tail
    w = s.summary({"drive_s": 4.0})
    assert w["window"] == "drive_s before the drain" and w["server_cores"] == 0.1


def _stat(user: int, idle: int, iowait: int = 0) -> str:
    # /proc/stat's first line: user nice system idle iowait irq softirq steal
    return f"cpu  {user} 0 0 {idle} {iowait} 0 0 0\ncpu0 0 0 0 0 0\n"


def _pid(ticks: int) -> str:
    # /proc/<pid>/stat: utime = ticks, stime 0, 7 threads
    return f"99 (srv) S 1 2 3 4 5 6 7 8 9 10 {ticks} 0 0 0 20 0 7 0 1"


def test_sampler_cpu_is_the_drive_not_the_idle_tail_or_the_whole_run():
    from exchange_tools.mdfanout import Sampler

    # 4 cores, 100 ticks/s, a snapshot every 1 s for 60 s. The drive is the first
    # 40 s with the machine and the server fully busy; the last 20 s are idle.
    s = Sampler(1, 2, hz=100, cores=4, start=False)
    user = idle = srv = 0
    for i in range(61):
        s.observe(1000.0 + i, {"server": _pid(srv), "client": None}, _stat(user, idle))
        if i < 40:
            user, srv = user + 400, srv + 400
        else:
            idle += 400
    w = s.summary({"drive_s": 40.0, "drive_t0_mono_s": 1000.0, "drive_t1_mono_s": 1040.0})
    assert w["samples"] == 40 and w["window_s"] == 40.0
    # the whole run would average 4 * 40 / 60 = 2.667; the last 20 s alone, 0
    assert w["machine_cores"] == 4.0 and w["server_cores"] == 4.0


def test_sampler_counts_iowait_as_idle():
    from exchange_tools.mdfanout import Sampler

    # between the two snapshots only iowait moves: no core was busy
    s = Sampler(1, 2, hz=100, cores=4, start=False)
    s.observe(10.0, {"server": None, "client": None}, _stat(1000, 5000, 300))
    s.observe(11.0, {"server": None, "client": None}, _stat(1000, 5000, 700))
    assert s.samples[-1]["machine_cores"] == 0.0


def test_cpu_window_drops_samples_that_began_before_the_drive_or_end_after_it():
    from exchange_tools.mdfanout import Sampler

    # Snapshots every 0.5 s from 9.7; the drive is [10.0, 12.0]. Before it the server
    # alone is busy (subscribers connecting) while the machine counter has barely
    # moved, the mix that put machine_cores below server + client in a sample that
    # straddled the drive start.
    s = Sampler(1, 2, hz=100, cores=4, start=False)
    user = idle = srv = 0
    for i in range(6):
        now = 9.7 + 0.5 * i
        s.observe(now, {"server": _pid(srv), "client": None}, _stat(user, idle))
        if now < 10.0:
            srv, idle = srv + 150, idle + 200  # server 3 cores, machine idle
        else:
            srv, user, idle = srv + 50, user + 50, idle + 150  # server 1 core, machine 1 core
    w = s.summary({"drive_s": 2.0, "drive_t0_mono_s": 10.0, "drive_t1_mono_s": 12.0})
    # (9.7, 10.2] began before the drive, (11.7, 12.2] ends after it: three samples left
    assert w["samples"] == 3
    assert w["server_cores"] == 1.0 and w["machine_cores"] == 1.0
    assert w["machine_cores"] >= w["server_cores"]


def test_variant_order_alternates_by_repeat():
    from exchange_tools.mdfanout import variant_order

    v = [("base", "b"), ("change", "c")]
    names = [[n for n, _ in variant_order(v, rep)] for rep in range(4)]
    assert names == [["base", "change"], ["change", "base"]] * 2
    assert [n for n, _ in variant_order([("only", "x")], 1)] == ["only"]


def test_main_alternates_variants_within_each_cell_and_records_the_order(tmp_path, monkeypatch):
    from exchange_tools import mdfanout

    calls = []

    def fake_run_one(server, fanout, n, rate, a, client_args=None):
        calls.append((server.name, n, rate))
        drive = 40.0 if server.name == "base" else 20.5  # base sends 500/s: saturated
        run = {**_run("?", n, 1000.0, rate=rate), "orders": 20000, "drive_s": drive}
        return {**run, "skew_us": {"p99": 1.0}}, ""

    monkeypatch.setattr(mdfanout, "run_one", fake_run_one)
    monkeypatch.setattr(mdfanout, "machine_info", lambda: {"cores": 4, "state": {}})
    monkeypatch.setattr(mdfanout, "git_commit", lambda _: "abcdef0")
    out = tmp_path / "ab.json"
    rc = mdfanout.main(
        [
            "--server",
            "base=/x/base",
            "--server",
            "change=/x/change",
            "--subscribers",
            "10,100",
            "--repeat",
            "3",
            "--out",
            str(out),
        ]
    )
    assert rc == 0
    # every cell runs both variants back to back; repeat 1 runs change first
    assert calls == [
        ("base", 10, 1000),
        ("change", 10, 1000),
        ("base", 100, 1000),
        ("change", 100, 1000),
        ("change", 10, 1000),
        ("base", 10, 1000),
        ("change", 100, 1000),
        ("base", 100, 1000),
        ("base", 10, 1000),
        ("change", 10, 1000),
        ("base", 100, 1000),
        ("change", 100, 1000),
    ]
    import json

    d = json.loads(out.read_text())
    assert d["variant_order"] == [["base", "change"], ["change", "base"], ["base", "change"]]
    for r in d["runs"]:  # written per run, not only recomputed later
        assert r["sender_saturated"] == (r["variant"] == "base")
        assert r["achieved_rate"] == (500.0 if r["variant"] == "base" else 20000 / 20.5)
    got = [(r["repeat"], r["variant"], r["position"]) for r in d["runs"] if r["subscribers"] == 10]
    assert got == [
        (0, "base", 0),
        (0, "change", 1),
        (1, "change", 0),
        (1, "base", 1),
        (2, "base", 0),
        (2, "change", 1),
    ]


def test_a_sender_short_of_the_offered_rate_is_saturated_not_a_latency_result():
    from exchange_tools.mdfanout import markdown, summarize

    kept = {**_run("x", 1000, 900.0), "orders": 20000, "drive_s": 20.0}  # 1,000/s
    behind = {**_run("x", 1000, 900.0), "orders": 20000, "drive_s": 31.4}  # 637/s
    s = summarize([kept, behind])[0]
    assert s["sender_saturated"] and not s["meets_target"]  # p99 under 2 ms does not count
    assert s["achieved_rate"] == [636.9, 1000.0]
    assert summarize([kept])[0]["meets_target"]
    d = result()
    d["summary"] = [s]
    assert "| sender-saturated |" in markdown(d) and "636 to 1,000" in markdown(
        d
    )  # sent rate rounds down


def test_saturation_starts_below_95_percent_of_the_offered_rate():
    from exchange_tools.mdfanout import sender_saturated

    at = {"offered_rate": 1000, "drive_s": 20.0}
    assert not sender_saturated({**at, "orders": 19000})  # exactly 95%
    assert sender_saturated({**at, "orders": 18980})  # 949/s
    assert not sender_saturated({"offered_rate": 1000, "drive_s": 20.0})  # no order count


def test_client_variants_alternate_against_one_server_with_their_args(tmp_path, monkeypatch):
    from exchange_tools import mdfanout

    calls = []

    def fake_run_one(server, fanout, n, rate, a, client_args=None):
        calls.append((server.name, n, tuple(client_args or ())))
        args = list(client_args or ())
        client = args[args.index("--client") + 1]
        ran = {"client": client, "cq_threads": 1 if client == "cq" else 0}
        return {**_run("?", n, 1000.0, rate=rate), "skew_us": {"p99": 1.0}, **ran}, ""

    monkeypatch.setattr(mdfanout, "run_one", fake_run_one)
    monkeypatch.setattr(mdfanout, "machine_info", lambda: {"cores": 4, "state": {}})
    monkeypatch.setattr(mdfanout, "git_commit", lambda _: "abcdef0")
    out = tmp_path / "c.json"
    argv = ["--server", "s=/x/srv", "--subscribers", "10", "--repeat", "2", "--out", str(out)]
    argv += ["--client-variant", "callback=--client callback"]
    argv += ["--client-variant", "cq1=--client cq --cq-threads 1"]
    assert mdfanout.main(argv) == 0
    cb, cq = ("--client", "callback"), ("--client", "cq", "--cq-threads", "1")
    assert calls == [("srv", 10, cb), ("srv", 10, cq), ("srv", 10, cq), ("srv", 10, cb)]
    d = json.loads(out.read_text())
    assert [v["client_args"] for v in d["variants"]] == [list(cb), list(cq)]
    assert {r["variant"] for r in d["runs"]} == {"callback", "cq1"}


def test_client_variants_refuse_two_servers():
    from exchange_tools import mdfanout

    argv = ["--server", "a=/x/a", "--server", "b=/x/b", "--client-variant", "c=--client cq"]
    with pytest.raises(SystemExit) as ei:
        mdfanout.main(argv)
    assert ei.value.code == 2


def test_a_variant_whose_md_fanout_ran_another_client_is_not_recorded(tmp_path, monkeypatch):
    from exchange_tools import mdfanout

    def fake_run_one(server, fanout, n, rate, a, client_args=None):  # args ignored
        ran = {"client": "callback", "cq_threads": 0, "skew_us": {"p99": 1.0}}
        return {**_run("?", n, 1000.0, rate=rate), **ran}, ""

    monkeypatch.setattr(mdfanout, "run_one", fake_run_one)
    monkeypatch.setattr(mdfanout, "machine_info", lambda: {"cores": 4, "state": {}})
    monkeypatch.setattr(mdfanout, "git_commit", lambda _: "abcdef0")
    out = tmp_path / "c.json"
    argv = ["--server", "s=/x/srv", "--subscribers", "10", "--out", str(out)]
    argv += ["--client-variant", "callback=--client callback"]
    argv += ["--client-variant", "cq2=--client cq --cq-threads 2"]
    assert mdfanout.main(argv) != 0
    assert {r["variant"] for r in json.loads(out.read_text())["runs"]} == {"callback"}


def test_client_mismatch_reads_the_variant_args():
    from exchange_tools.mdfanout import client_mismatch

    assert client_mismatch({}, []) is None  # server variants: nothing to check
    assert (
        client_mismatch({"client": "callback", "cq_threads": 0}, ["--client", "callback"]) is None
    )
    assert client_mismatch({"client": "cq", "cq_threads": 1}, ["--client", "cq"]) is None
    assert client_mismatch({"client": "cq", "cq_threads": 2}, ["--client", "cq"]) is not None
    assert client_mismatch({"client": "callback"}, ["--client", "cq", "--cq-threads", "2"])
    assert client_mismatch({"client": "cq", "cq_threads": 1}, ["--client", "callback"])


def test_fanout_cmd_passes_the_variant_args_to_md_fanout(tmp_path):
    import argparse

    from exchange_tools.mdfanout import fanout_cmd

    a = argparse.Namespace(port=5, channels=10, seconds=20, symbols=4)
    cmd = fanout_cmd(Path("/b/md_fanout"), 1000, 100, a, tmp_path / "o.json", ["--client", "cq"])
    assert cmd[-2:] == ["--client", "cq"]
    assert cmd[cmd.index("--subscribers") + 1] == "1000"
    assert cmd[cmd.index("--rate") + 1] == "100"


def test_run_one_hands_the_variant_args_to_md_fanout(tmp_path, monkeypatch):
    import argparse
    import sys

    from exchange_tools import mdfanout

    fake = tmp_path / "md_fanout"  # writes the args it got into its --json
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        "a = sys.argv[1:]\n"
        "json.dump({'argv': a}, open(a[a.index('--json') + 1], 'w'))\n"
    )
    fake.chmod(0o755)

    class NoSampler:
        def __init__(self, *_):
            pass

        def stop(self):
            pass

        def summary(self, _):
            return {}

    monkeypatch.setattr(mdfanout, "start_shards", lambda *_: [argparse.Namespace(pid=0)])
    monkeypatch.setattr(mdfanout, "stop_shards", lambda _: None)
    monkeypatch.setattr(mdfanout, "Sampler", NoSampler)
    a = argparse.Namespace(port=5, channels=10, seconds=1, symbols=4)
    args = ["--client", "cq", "--cq-threads", "2"]
    r, _ = mdfanout.run_one(Path("/x/srv"), fake, 10, 100, a, args)
    assert r is not None and r["argv"][-4:] == args


def test_a_udp_variant_makes_the_shard_publish_to_its_group():
    from exchange_tools.mdfanout import server_args_for

    assert server_args_for(["--client", "udp", "--udp", "239.255.0.7:30711"]) == [
        "--md-udp",
        "239.255.0.7:30711",
    ]
    assert server_args_for(["--client", "cq"]) == []
    assert server_args_for(None) == []


def test_client_mismatch_checks_the_udp_reader_threads():
    from exchange_tools.mdfanout import client_mismatch

    args = ["--client", "udp", "--udp", "239.255.0.7:1"]
    assert client_mismatch({"client": "udp", "udp_threads": 1}, args) is None
    assert client_mismatch({"client": "udp", "udp_threads": 2}, args) is not None
    two = [*args, "--udp-threads", "2"]
    assert client_mismatch({"client": "udp", "udp_threads": 2}, two) is None
    assert client_mismatch({"client": "callback"}, args) is not None


def test_run_one_starts_the_shard_with_the_udp_feed(tmp_path, monkeypatch):
    import argparse
    import sys

    from exchange_tools import mdfanout

    fake = tmp_path / "md_fanout"
    fake.write_text(
        f"#!{sys.executable}\nimport json, sys\na = sys.argv[1:]\n"
        "json.dump({'argv': a}, open(a[a.index('--json') + 1], 'w'))\n"
    )
    fake.chmod(0o755)
    started = []

    class NoSampler:
        def __init__(self, *_):
            pass

        def stop(self):
            pass

        def summary(self, _):
            return {}

    def fake_start(*args):
        started.append(args)
        return [argparse.Namespace(pid=0)]

    monkeypatch.setattr(mdfanout, "start_shards", fake_start)
    monkeypatch.setattr(mdfanout, "stop_shards", lambda _: None)
    monkeypatch.setattr(mdfanout, "Sampler", NoSampler)
    a = argparse.Namespace(port=5, channels=10, seconds=1, symbols=4)
    mdfanout.run_one(Path("/x/srv"), fake, 10, 100, a, ["--client", "udp", "--udp", "239.1.2.3:9"])
    assert started[0][-1] == ["--md-udp", "239.1.2.3:9"]


def test_a_ws_variant_starts_a_gateway_on_its_port():
    from exchange_tools.mdfanout import server_args_for, ws_gateway_port

    args = ["--client", "ws", "--ws", "127.0.0.1:30811", "--ws-threads", "2"]
    assert ws_gateway_port(args) == 30811
    assert server_args_for(args) == []  # the shard needs no flag: the gateway reads gRPC
    assert ws_gateway_port(["--client", "udp", "--udp", "239.1.1.1:5"]) is None
    assert ws_gateway_port(None) is None


def test_client_mismatch_checks_the_ws_reader_threads():
    from exchange_tools.mdfanout import client_mismatch

    args = ["--client", "ws", "--ws", "127.0.0.1:1"]
    assert client_mismatch({"client": "ws", "ws_threads": 1}, args) is None
    assert client_mismatch({"client": "ws", "ws_threads": 3}, args) is not None
    three = [*args, "--ws-threads", "3"]
    assert client_mismatch({"client": "ws", "ws_threads": 3}, three) is None
    assert client_mismatch({"client": "udp", "udp_threads": 3}, three) is not None


def test_gateway_counts_reads_the_exit_line():
    from exchange_tools.mdfanout import gateway_counts

    line = (
        "md_ws_gateway: ws://0.0.0.0:1/?symbols=... from 1 shard(s), 4 symbols\n"
        "md_ws_gateway: 196 updates received, 3260 frames sent, 21 clients served, "
        "0 dropped (slow)\n"
    )
    assert gateway_counts(line) == {
        "updates": 196,
        "frames_sent": 3260,
        "clients_served": 21,
        "dropped_slow": 0,
    }
    assert gateway_counts("crashed") is None


def test_gateway_writers_go_to_the_gateway_not_md_fanout():
    from exchange_tools.mdfanout import split_gateway_args

    args = ["--client", "ws", "--ws", "127.0.0.1:1", "--gateway-writers", "4", "--ws-threads", "3"]
    fanout, gw = split_gateway_args(args)
    assert fanout == ["--client", "ws", "--ws", "127.0.0.1:1", "--ws-threads", "3"]
    assert gw == ["--writers", "4"]
    assert split_gateway_args(None) == ([], [])


def test_client_mismatch_checks_the_gateway_writer_count():
    from exchange_tools.mdfanout import client_mismatch

    args = ["--client", "ws", "--ws", "127.0.0.1:1", "--gateway-writers", "2"]
    ok = {"client": "ws", "ws_threads": 1, "ws_gateway": {"writers": 2}}
    assert client_mismatch(ok, args) is None
    assert client_mismatch({**ok, "ws_gateway": {"writers": 1}}, args) is not None
    assert client_mismatch({**ok, "ws_gateway": None}, args) is not None


def test_gateway_counts_reads_the_writer_count():
    from exchange_tools.mdfanout import gateway_counts

    line = (
        "md_ws_gateway: 5 updates received, 9 frames sent, 3 clients served, "
        "0 dropped (slow), 4 writer(s)\n"
    )
    assert gateway_counts(line)["writers"] == 4


def test_gateway_wait_and_write_go_to_the_gateway():
    from exchange_tools.mdfanout import split_gateway_args

    args = ["--client", "ws", "--gateway-wait", "epoll", "--ws-threads", "2"]
    args += ["--gateway-write", "shared", "--gateway-writers", "3"]
    fanout, gw = split_gateway_args(args)
    assert fanout == ["--client", "ws", "--ws-threads", "2"]
    assert gw == ["--writer-wait", "epoll", "--write-mode", "shared", "--writers", "3"]


GW_LOG = (
    "md_ws_gateway: 5 updates received, 9 frames sent, 3 clients served, "
    "0 dropped (slow), 2 writer(s), wait epoll, write shared\n"
    "md_ws_gateway: clients per writer: 2,1\n"
    "md_ws_gateway: writer 0 passes 300 sampled 300 pass_us p50 812.5 p99 1500.2 max 2100.0 "
    "cpu_us p50 700.0 p99 1400.0 first_write_us p50 1.8 p99 8.0 queue_wake_us p50 10.0 "
    "p99 109.6 loop_us p50 0.4 p99 1.4 writes 4610 short 146\n"
    "md_ws_gateway: writer 1 passes 299 sampled 299 pass_us p50 1.0 p99 2.0 max 3.0 "
    "cpu_us p50 4.0 p99 5.0 first_write_us p50 6.0 p99 7.0 queue_wake_us p50 8.0 "
    "p99 9.0 loop_us p50 10.0 p99 11.0 writes 12 short 0\n"
)


def test_gateway_counts_reads_the_path_and_each_writers_pass_stats():
    from exchange_tools.mdfanout import gateway_counts

    g = gateway_counts(GW_LOG)
    assert (g["writers"], g["wait"], g["write"]) == (2, "epoll", "shared")
    w0, w1 = g["writer_stats"]
    assert w0 == {
        "writer": 0,
        "passes": 300,
        "sampled": 300,
        "writes": 4610,
        "short": 146,
        "pass_p50_us": 812.5,
        "pass_p99_us": 1500.2,
        "pass_max_us": 2100.0,
        "cpu_p50_us": 700.0,
        "cpu_p99_us": 1400.0,
        "first_write_p50_us": 1.8,
        "first_write_p99_us": 8.0,
        "queue_wake_p50_us": 10.0,
        "queue_wake_p99_us": 109.6,
        "loop_p50_us": 0.4,
        "loop_p99_us": 1.4,
    }
    assert (w1["writer"], w1["passes"], w1["loop_p99_us"], w1["short"]) == (1, 299, 11.0, 0)
    # an older gateway's line has neither
    old = gateway_counts(GW_LOG.splitlines()[0].split(", wait")[0] + "\n")
    assert "wait" not in old and "writer_stats" not in old


def test_client_mismatch_checks_the_gateway_wait_and_write():
    from exchange_tools.mdfanout import client_mismatch

    args = ["--client", "ws", "--gateway-wait", "epoll", "--gateway-write", "shared"]
    ok = {"client": "ws", "ws_threads": 1, "ws_gateway": {"wait": "epoll", "write": "shared"}}
    assert client_mismatch(ok, args) is None
    assert client_mismatch({**ok, "ws_gateway": {"wait": "poll", "write": "shared"}}, args)
    assert client_mismatch({**ok, "ws_gateway": {"wait": "epoll", "write": "copy"}}, args)
    assert client_mismatch({**ok, "ws_gateway": {"writers": 1}}, args)  # an older gateway


def test_main_writes_the_json_after_every_run(tmp_path, monkeypatch):
    """A job killed mid-sweep keeps every finished run: --out is rewritten after each."""
    import json

    from exchange_tools import mdfanout

    out = tmp_path / "r.json"
    seen = []

    def fake_run_one(server, fanout, n, rate, a, client_args=None):
        seen.append(len(json.loads(out.read_text())["runs"]) if out.exists() else 0)
        run = {**_run("?", n, 1000.0, rate=rate), "orders": 20000, "drive_s": 20.0}
        return {**run, "skew_us": {"p99": 1.0}}, ""

    monkeypatch.setattr(mdfanout, "run_one", fake_run_one)
    monkeypatch.setattr(mdfanout, "machine_info", lambda: {"cores": 4, "state": {}})
    monkeypatch.setattr(mdfanout, "git_commit", lambda _: "abcdef0")
    rc = mdfanout.main(["--subscribers", "10", "--repeat", "3", "--out", str(out)])
    assert rc == 0
    assert seen == [0, 1, 2]
    assert len(json.loads(out.read_text())["runs"]) == 3
