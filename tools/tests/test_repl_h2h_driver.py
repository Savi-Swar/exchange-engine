"""scripts/repl_h2h.py and the load client (src/h2h/repl_client_main.cpp), locally: the etcd arm
against a stand-in KV server written here (etcd itself only ever runs on a runner), this
repo's arms against three real replicas, the ladder driven by simulated rungs, and what a
blind stage lets out. Nothing here is a measurement. Skipped unless the gRPC build exists."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import random
import socket
import subprocess
import sys
import threading
from concurrent import futures
from pathlib import Path

import grpc
import pytest

from exchange_tools import histogram_edges as he

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
CLIENT = BUILD / "src" / "server" / "repl_h2h_client"
MS = 1_000_000

needs_build = pytest.mark.skipif(
    not (SERVER.is_file() and CLIENT.is_file()), reason="gRPC build not found"
)


def load(name: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


R = load("repl_h2h_rules")
H = load("repl_h2h")


# ---------------------------------------------------------------- the stand-in KV server


def decode_put(raw: bytes) -> dict[int, bytes]:
    """A protobuf message of length-delimited fields only, by hand: {field: bytes}."""
    out: dict[int, bytes] = {}
    i = 0
    while i < len(raw):
        tag = raw[i]
        assert tag & 7 == 2 and tag < 0x80, f"field with wire type {tag & 7}"
        n = raw[i + 1]
        assert n < 0x80
        assert (tag >> 3) not in out, "a field twice"
        out[tag >> 3] = raw[i + 2 : i + 2 + n]
        assert len(out[tag >> 3]) == n, "truncated field"
        i += 2 + n
    return out


class StandInKV:
    """Answers /etcdserverpb.KV/Put as etcd's wire format reads: field 1 the key, field 2 the
    value, nothing else. Keeps what it was sent."""

    def __init__(self):
        self.store: dict[bytes, bytes] = {}
        self.puts = 0
        self.fail_keys: set[bytes] = set()
        self.lock = threading.Lock()
        method = grpc.unary_unary_rpc_method_handler(self.put)
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
        self.server.add_generic_rpc_handlers(
            (grpc.method_handlers_generic_handler("etcdserverpb.KV", {"Put": method}),)
        )
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        self.server.start()

    def put(self, request: bytes, context) -> bytes:
        f = decode_put(request)
        assert set(f) == {1, 2}, f"fields {sorted(f)}"
        if f[1] in self.fail_keys:
            context.abort(grpc.StatusCode.UNAVAILABLE, "refused by the stand-in")
        with self.lock:
            self.store[f[1]] = f[2]
            self.puts += 1
        return b""  # an empty PutResponse

    def close(self):
        self.server.stop(0)


def run_client(tmp: Path, *args: str) -> dict:
    out = tmp / "client.json"
    out.unlink(missing_ok=True)
    r = subprocess.run([str(CLIENT), *args, "--json", str(out)], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    return json.loads(out.read_text())


@needs_build
def test_the_etcd_arm_writes_the_generators_pairs_to_the_stand_in(tmp_path):
    kv = StandInKV()
    try:
        target = f"127.0.0.1:{kv.port}"
        got = run_client(
            tmp_path, "--arm", "etcd", "--target", target, "--conns", "4", "--closed", "600",
            "--inflight", "16",
        )  # fmt: skip
        assert (got["mode"], got["acked"], got["errors"], got["finished"]) == (
            "closed",
            600,
            0,
            True,
        )
        assert got["request_bytes"] == {"min": 52, "max": 52, "mean": 52.0, "of": 10000}
        want = {R.put_key(i).encode(): R.put_value(i).encode() for i in range(600)}
        assert kv.store == want and kv.puts == 600
        assert all(len(k) == R.KEY_BYTES and len(v) == R.VALUE_BYTES for k, v in want.items())
        # Another seed: the same keys, other values. --first moves the window of the flow.
        run_client(
            tmp_path, "--arm", "etcd", "--target", target, "--conns", "4", "--closed", "10",
            "--first", "600", "--seed", "9",
        )  # fmt: skip
        assert kv.store[R.put_key(605).encode()] == R.put_value(605, 9).encode()
        assert len(kv.store) == 610
    finally:
        kv.close()


@needs_build
def test_the_open_loop_counts_every_request_and_errors_against_the_stand_in(tmp_path):
    kv = StandInKV()
    try:
        target = f"127.0.0.1:{kv.port}"
        args = ["--arm", "etcd", "--target", target, "--conns", "4", "--rate", "200"]
        args += ["--warm-s", "1", "--window-s", "2", "--drain-s", "10"]
        got = run_client(tmp_path, *args)
        assert (got["offered"], got["acked"], got["warm_acked"]) == (400, 400, 200)
        assert got["errors"] + got["shed"] + got["unanswered"] + got["warm_errors"] == 0
        assert got["quiet"] is True and got["cap"] == 200
        assert sum(c for _, c in got["response_hist"]) == 400
        assert sum(c for _, c in got["send_lag_hist"]) == 400
        assert all(0 <= b < he.BUCKETS for b, _ in got["response_hist"])
        assert len(kv.store) == 600
        assert R.passes({"client": got, "leader_stable": True}, "etcd", 300) in (True, False)
        # Keys the server refuses are errors, in the warm-up and in the window apart.
        kv.fail_keys = {R.put_key(i).encode() for i in (5, 250, 251, 599)}
        got = run_client(tmp_path, *args)
        assert (got["errors"], got["warm_errors"], got["acked"], got["warm_acked"]) == (
            3,
            1,
            397,
            199,
        )
        assert R.why_fails({"client": got, "leader_stable": True}, "etcd", 300) == "errors"
    finally:
        kv.close()


@needs_build
def test_the_client_says_when_it_cannot_connect(tmp_path):
    # A port that is bound and never listens refuses every connection, and stays ours for the
    # whole test (a port released first could be taken by another test's server).
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        for arm in ("etcd", "ours-binary"):
            r = subprocess.run(
                [str(CLIENT), "--arm", arm, "--target", f"127.0.0.1:{port}", "--conns", "2"]
                + ["--closed", "1", "--connect-s", "1", "--json", str(tmp_path / "x.json")],
                capture_output=True,
                text=True,
            )
            assert r.returncode == 3 and "could not connect" in r.stderr
            assert not (tmp_path / "x.json").exists()
    r = subprocess.run([str(CLIENT), "--arm", "etcd"], capture_output=True, text=True)
    assert r.returncode == 2


# ---------------------------------------------------------------- this repo's arms, three replicas


def driver(tmp: Path, stage: str = "scored", dispatch: int = 1):
    a = argparse.Namespace(
        stage=stage, build=str(BUILD), etcd_dir=None, tool=None, work=str(tmp / "work"),
        out=str(tmp / "out"), dispatch=dispatch, commit="c" * 40, etcd_reported="", budget_s=1e9,
    )  # fmt: skip
    (tmp / "work").mkdir(exist_ok=True)
    (tmp / "out").mkdir(exist_ok=True)
    return H.Driver(a)


def free_base() -> int:
    """A port p with p..p+2, p+100..p+102 and p+1000..p+1002 free right now."""
    rng = random.Random()
    for _ in range(200):
        p = rng.randrange(20000, 40000)
        ok = True
        for q in [p + d + i for d in (0, 100, 1000) for i in range(3)]:
            with socket.socket() as s:
                ok &= s.connect_ex(("127.0.0.1", q)) != 0
        if ok:
            return p
    raise AssertionError("no free ports")


@needs_build
@pytest.mark.parametrize("system", ["ours_grpc", "ours_binary"])
def test_a_rung_on_three_replicas_holds_its_check(tmp_path, monkeypatch, system):
    base = free_base()
    monkeypatch.setattr(H, "OURS_PORT", base)
    monkeypatch.setattr(H, "OURS_BPORT", base + 100)
    monkeypatch.setattr(R, "WARM_S", 1)
    d = driver(tmp_path)
    rec = d.rung(system, 300, 1, 2, kind="smoke")
    assert "error" not in rec, rec
    c = rec["client"]
    assert (c["offered"], c["acked"], c["warm_acked"], c["errors"]) == (600, 600, 300, 0)
    assert rec["check"] is None and rec["leader_stable"] is True and rec["members_alive"] is True
    assert rec["state"]["applied"] == [900] * 3
    assert rec["state"]["rejected"] == 0 and rec["state"]["logs_equal"] is True
    # fsync on: every member's own sync counter moved.
    assert all(s > 0 for s in rec["syncs"]), rec["syncs"]
    # The request on the wire: 15 to 21 bytes of protobuf over gRPC (etcd's is 52), a 64-byte
    # frame over binary. A property of the flow, quoted in the prediction.
    if system == "ours_binary":
        assert c["request_bytes"]["min"] == c["request_bytes"]["max"] == 64
    else:
        assert c["request_bytes"] == {"min": 15, "max": 21, "mean": 19.12, "of": 10000}
    # Nothing of the cluster is left: its folder is gone and no process of ours runs.
    assert not (tmp_path / "work" / "cluster").exists()
    assert d.procs.live == [] and (tmp_path / "work" / "pids").read_text() == ""
    # The record is in the raw file as well as on stdout.
    raw = json.loads((tmp_path / "out" / "repl-h2h-scored.json").read_text())
    assert raw["records"][-1]["client"]["acked"] == 600
    assert raw["flags"]["ours"] == ["--raft-tick-ms", "50", "--symbols", "8", "--raft-fsync-async"]
    assert raw["flags"]["etcd"] == ["--quota-backend-bytes", "8589934592"]


@needs_build
def test_without_fsync_no_sync_is_counted(tmp_path, monkeypatch):
    """The negative control's mechanism: the same replicas without --raft-fsync-async answer
    every write and their sync counters stay where they were."""
    base = free_base()
    monkeypatch.setattr(H, "OURS_PORT", base)
    monkeypatch.setattr(H, "OURS_BPORT", base + 100)
    d = driver(tmp_path)
    root = d.fresh_root()
    for durable in (False, True):
        c = H.OursCluster(BUILD, root / str(durable), d.procs, durable=durable)
        try:
            (root / str(durable)).mkdir()
            c.start()
            leader = c.leader()
            before = c.counters()
            got = d.client("ours_grpc", c.target("ours_grpc", leader), ["--closed", "200"], 120)
            after = c.counters()
        finally:
            d.procs.stop()
        syncs = [y["syncs"] - x["syncs"] for x, y in zip(before, after, strict=True)]
        assert got["acked"] == 200
        if durable:  # one write in flight: each needs two members' own sync
            assert sum(syncs) >= 400, syncs
        else:
            assert sum(syncs) == 0, syncs
    assert not R.serial_ok(R.SERIAL_WRITES, 0, 0)
    assert R.serial_ok(R.SERIAL_WRITES, 4000, 4000)
    assert not R.serial_ok(R.SERIAL_WRITES, 4000, 3999)
    assert not R.serial_ok(R.SERIAL_WRITES, 3999, 4000)
    assert not R.serial_ok(R.SERIAL_WRITES - 1, 9000, 9000)


# ---------------------------------------------------------------- the job, on simulated rungs


def fake_client(
    rate: int, window_s: int, p99_ms: float, conns: int = 100, lag_ms: float = 0.05
) -> dict:
    offered = rate * window_s
    return {
        "mode": "open", "rate": rate, "warm_s": 3, "window_s": window_s, "offered": offered,
        "drain_s": 5, "cap": rate, "conns": conns, "pacers": 2, "seed": 1, "first": 0,
        "acked": offered, "errors": 0, "shed": 0, "unanswered": 0, "warm_acked": rate * 3,
        "warm_errors": 0, "warm_shed": 0, "quiet": True,
        "request_bytes": {"min": 52, "max": 52, "mean": 52.0, "of": 10000},
        "response_hist": [[he.bucket(int(p99_ms * MS)), offered]],
        "send_lag_hist": [[he.bucket(int(lag_ms * MS)), offered]],
    }  # fmt: skip


class Sim:
    """Stands in for the clusters: a system passes at 300 ms below its capacity, and at 20 ms
    only below a fifth of it. `capacity` is {system: rate} or a function of (system, block,
    window_s) (block None for a sustain rung). `flaky` (system, rate) pairs fail their first
    attempt at every bound. `tool_per_s`: what etcd's own tool reports (or {pair: figure}).
    `lag_ms(system, rate)`: how late the client hands requests over (default 0.05 ms).
    `check(system, rate, attempt, kind)`: the per-rung check's finding (default None).
    `fault(system, rate, attempt, kind)`: fields that replace the attempt's own, for a member
    that died or a leader that changed (default None: every member alive, the leader stable)."""

    def __init__(
        self,
        d,
        capacity,
        flaky: set = frozenset(),
        tool_per_s: float = 4321.5,
        lag_ms=None,
        check=None,
        fault=None,
    ):
        self.d, self.capacity, self.flaky, self.tool_per_s = d, capacity, flaky, tool_per_s
        self.lag_ms = lag_ms or (lambda system, rate: 0.05)
        self.check = check or (lambda system, rate, attempt, kind: None)
        self.fault = fault or (lambda system, rate, attempt, kind: None)
        self.calls: list[tuple] = []

    def rung(self, system, named_rate, attempt, window_s, **tags):
        rate = R.BLIND_RATE if self.d.blind else named_rate
        self.calls.append((tags["kind"], system, named_rate, rate, attempt, window_s))
        if callable(self.capacity):
            cap = self.capacity(system, tags.get("block"), window_s)
        else:
            cap = self.capacity[system]
        ms = 5 if rate < cap / 5 else 50 if rate < cap else 900
        if (system, named_rate) in self.flaky and attempt == 1:
            ms = 900
        rec = {"system": system, "named_rate": named_rate, "rate": rate, "attempt": attempt, **tags}
        conns = R.BINARY_CONNS if system == R.OURS_BINARY else R.GRPC_CONNS
        rec |= {"client": fake_client(rate, window_s, ms, conns, self.lag_ms(system, rate))}
        rec |= {"leader_stable": True}
        rec |= {"check": self.check(system, named_rate, attempt, tags["kind"])}
        rec |= {"syncs": [9, 9, 9], "members_alive": True, "probe": {"n": 32, "median_us": 900}}
        rec |= self.fault(system, named_rate, attempt, tags["kind"]) or {}
        return self.d.emit(rec)

    def tool(self, pair):
        self.calls.append(("tool", pair))
        per_s = self.tool_per_s[pair] if isinstance(self.tool_per_s, dict) else self.tool_per_s
        rec = {"kind": "tool", "pair": pair, "requests_per_s": per_s, "ok": True}
        rec |= {"total": R.TOOL_TOTAL, "conns": R.TOOL_CONNS, "clients": R.TOOL_CLIENTS}
        rec |= {"key_space": R.TOOL_TOTAL}
        return self.d.emit(rec)

    def serial(self, system, durable):
        self.calls.append(("serial", system, durable))
        rec = {
            "kind": "serial",
            "system": system,
            "durable": durable,
            "writes": 2000,
            "acked": 2000,
        }
        rec |= {"counter_syncs": [2000, 2000, 2000], "strace_syncs": [2001, 2000, 2003], "ok": True}
        return self.d.emit(rec | {"errors": 0, "expect_ok": durable})


def simulated(tmp, monkeypatch, stage, dispatch, capacity, **kw):
    d = driver(tmp, stage, dispatch)
    sim = Sim(d, capacity, **kw)
    for name in ("rung", "tool", "serial"):
        monkeypatch.setattr(d, name, getattr(sim, name))
    return d, sim


def printed_during_the_stage(d, monkeypatch, capsys) -> list[str]:
    """What the driver had printed when its stage returned, before run() goes on."""
    seen: list[str] = []
    inner = d.stage_job

    def stage() -> bool:
        ok = inner()
        seen.append(capsys.readouterr().out)
        return ok

    monkeypatch.setattr(d, "stage_job", stage)
    return seen


def test_a_scored_job_walks_six_blocks_in_a_mirror(tmp_path, monkeypatch, capsys):
    cap = {"ours_grpc": 21_000.0, "etcd": 6_500.0, "ours_binary": 70_000.0}
    d, sim = simulated(tmp_path, monkeypatch, "scored", 2, cap, flaky={("etcd", 4000)})
    during = printed_during_the_stage(d, monkeypatch, capsys)
    assert d.run() == 0
    raw = json.loads((tmp_path / "out" / "repl-h2h-scored.json").read_text())
    assert raw["complete"] is True and raw["order"] == list(R.block_order(2))
    recs = raw["records"]
    assert [r["seq"] for r in recs] == list(range(1, len(recs) + 1))
    # The durability checks come first, then the blocks in the dispatch's order.
    assert sim.calls[:2] == [("serial", "ours_grpc", True), ("serial", "etcd", True)]
    blocks = [r for r in recs if r["kind"] == "block"]
    assert [(b["block"], b["system"], b["pair"]) for b in blocks] == [
        (i, s, i // 3) for i, s in enumerate(R.block_order(2))
    ]
    # etcd's own tool once per half, right after etcd's block.
    order = [r["kind"] + ":" + str(r.get("system", r.get("pair"))) for r in recs]
    for i, k in enumerate(order):
        if k == "block:etcd":
            assert order[i + 1].startswith("tool:")
    assert [r["pair"] for r in recs if r["kind"] == "tool"] == [0, 1]
    # Each block's rates are the ladder's, and the scorer's replay of them agrees.
    for b in blocks:
        mine = [r for r in recs if r["kind"] == "ladder" and r["block"] == b["block"]]
        rates: dict[int, list[dict]] = {}
        for r in mine:
            rates.setdefault(r["named_rate"], []).append(r)
        done = []
        for rate, attempts in rates.items():
            assert R.next_rate(b["system"], done) == rate
            assert [a["attempt"] for a in attempts] == list(range(1, len(attempts) + 1))
            # A second attempt exactly when the first fails at the tightest bound.
            assert (len(attempts) == 2) == R.needs_second(attempts[0], b["system"])
            done.append((rate, R.rate_passes(attempts, b["system"], 300)))
        assert R.next_rate(b["system"], done) is None
        br = R.bracket(b["system"], list(rates.items()), 300)
        if b["system"] != "ours_binary":
            assert br["floor"] < cap[b["system"]] <= br["ceiling"]
            assert br["ceiling"] / br["floor"] < 1.045
        else:
            assert (br["floor"], br["ceiling"]) == (64000, 128000)
        if b["system"] == "etcd":  # 4,000 passed on its second attempt only
            assert br["retried"] == 1 and not br["floor_retried"]
    # One sustain rate per gRPC system, at its highest passing rate, 60 s, same attempt rule.
    sus = [c for c in sim.calls if c[0] == "sustain"]
    assert [c[1] for c in sus if c[4] == 1] == ["etcd", "ours_grpc"]  # dispatch 2: etcd first
    for c in sus:
        assert c[5] == 60 and c[2] == c[3]
        ladder = [x for x in sim.calls if x[0] == "ladder" and x[1] == c[1]]
        assert c[2] == max(x[2] for x in ladder if x[2] < cap[c[1]])
    # Every record went to stdout as it was made.
    lines = [x for x in during[0].splitlines() if x.startswith("RUNG_JSON ")]
    assert len(lines) == len(recs)
    assert "RUNG_JSON" not in capsys.readouterr().out  # none again at the end
    assert json.loads(lines[-1].split(" ", 1)[1])["seq"] == recs[-1]["seq"]


def test_a_job_stops_and_is_incomplete_when_an_attempt_cannot_run(tmp_path, monkeypatch):
    d, sim = simulated(
        tmp_path, monkeypatch, "scored", 1, {"ours_grpc": 5e3, "etcd": 5e3, "ours_binary": 5e3}
    )
    real = sim.rung

    def broken(system, named_rate, attempt, window_s, **tags):
        if system == "etcd" and named_rate == 4000:
            return d.emit(
                {"system": system, "named_rate": named_rate, "error": "Harness: x", **tags}
            )
        return real(system, named_rate, attempt, window_s, **tags)

    monkeypatch.setattr(d, "rung", broken)
    assert d.run() == 1
    raw = json.loads((tmp_path / "out" / "repl-h2h-scored.json").read_text())
    assert raw["complete"] is False
    assert raw["records"][-1]["error"] == "Harness: x"  # nothing ran after it
    # And when the durability check does not hold, no block runs at all.
    d, sim = simulated(
        tmp_path, monkeypatch, "scored", 1, {"ours_grpc": 5e3, "etcd": 5e3, "ours_binary": 5e3}
    )
    monkeypatch.setattr(
        d,
        "serial",
        lambda system, durable: d.emit({"kind": "serial", "system": system, "ok": False}),
    )
    assert d.run() == 1
    assert [c for c in sim.calls if c[0] == "ladder"] == []


BLIND_KEYS = {
    "kind", "seq", "system", "block", "pair", "named_rate", "rate", "attempt", "durable", "error",
    "all_acked", "no_errors", "client_quiet", "client_limited", "request_bytes", "leader_stable",
    "verdict", "ok",
    "finished", "members_alive", "mem_ok", "held", "check_ok", "syncs_moved", "ran",
    # the serial phase's fixed 2,000 writes: counts, nothing timed
    "writes", "acked", "errors", "counter_syncs", "strace_syncs", "expect_ok", "keys", "values_ok",
}  # fmt: skip


def test_a_blind_job_runs_the_whole_path_and_lets_no_figure_out(tmp_path, monkeypatch, capsys):
    """Real capacities far apart from the made-up ones: the blind job must not follow them."""
    cap = {"ours_grpc": 1e9, "etcd": 1.0, "ours_binary": 1e9}
    d, sim = simulated(tmp_path, monkeypatch, "blind", 1, cap)
    during = printed_during_the_stage(d, monkeypatch, capsys)
    assert d.run() == 0
    ladder = [c for c in sim.calls if c[0] in ("ladder", "sustain")]
    assert {c[3] for c in ladder} == {2000}  # every timed rung at the lowest rate
    for system in R.ARMS:
        named = [c[2] for c in ladder if c[0] == "ladder" and c[1] == system]
        done = []
        while (r := R.next_rate(system, done)) is not None:
            done.append((r, R.blind_verdict(system, r)))
        per_block = [
            r for r, ok in done for _ in range(1 if ok else 2)
        ]  # a scripted fail is retried
        assert named == per_block * 2  # two blocks per system
    out = capsys.readouterr().out
    public = json.loads((tmp_path / "out" / "repl-h2h-blind.json").read_text())
    full = json.loads((tmp_path / "work" / "full.json").read_text())
    assert len(public["records"]) == len(full["records"]) > 60
    # A public log stamps each line with its arrival time, so a blind stage prints no record
    # while it runs (the time between two lines is a step's length): all of them at its end.
    assert "RUNG_JSON" not in during[0]
    lines = [x for x in out.splitlines() if x.startswith("RUNG_JSON ")]
    assert [json.loads(x.split(" ", 1)[1]) for x in lines] == public["records"]
    assert any("client" in r for r in full["records"])
    for rec in public["records"]:
        assert set(rec) <= BLIND_KEYS, set(rec) - BLIND_KEYS
        for k, v in rec.items():
            if k in (
                "all_acked",
                "no_errors",
                "client_quiet",
                "leader_stable",
                "check_ok",
                "syncs_moved",
            ):
                assert isinstance(v, bool)
            if k == "client_limited":  # the instrument: was the client on time, per bound
                assert v == {"300": False, "100": False, "20": False}
        if rec["kind"] == "tool":
            assert rec == {
                "kind": "tool",
                "pair": rec["pair"],
                "seq": rec["seq"],
                "ok": True,
                "ran": True,
            }
    # No histogram, no probe, no tool figure, no time on stdout or in the uploaded file.
    text = out + (tmp_path / "out" / "repl-h2h-blind.json").read_text()
    for word in ("hist", "probe", "requests_per_s", "4321", "at_s", "median_us"):
        assert word not in text, word


def test_blind_reduction_of_a_rung_keeps_booleans_only(tmp_path):
    d = driver(tmp_path, "blind")
    rec = {
        "kind": "ladder", "seq": 3, "at_s": 12.5, "system": "etcd", "block": 1, "pair": 0,
        "named_rate": 8000, "rate": 2000, "attempt": 2, "client": fake_client(2000, 15, 7.0),
        "leader_stable": True, "check": "member hashes differ", "syncs": [5, 0, 7],
        "probe": {"n": 32, "median_us": 800, "max_us": 4000}, "mem_available_low_kb": 123,
        "after": [{"syncs": 5}], "state": {"keys": [1, 2, 3]}, "members_alive": True,
    }  # fmt: skip
    assert d.public(rec) == {
        "kind": "ladder", "seq": 3, "system": "etcd", "block": 1, "pair": 0, "named_rate": 8000,
        "rate": 2000, "attempt": 2, "all_acked": True, "no_errors": True, "client_quiet": True,
        "client_limited": {"300": False, "100": False, "20": False},
        "request_bytes": {"min": 52, "max": 52, "mean": 52.0, "of": 10000}, "leader_stable": True,
        "members_alive": True, "check_ok": False, "syncs_moved": False,
    }  # fmt: skip
    # Scored: the record as it is.
    assert driver(tmp_path, "scored").public(rec) is rec


STAND_IN_ETCDCTL = r"""
import json, sys
a = sys.argv[1:]
fmt = a[a.index("-w") + 1]
eps = a[a.index("--endpoints") + 1].split(",")
counts = json.load(open(__file__ + ".counts"))
if "get" in a and "--count-only" in a:
    if fmt != "fields":  # etcdctl 3.7: get_command.go:106 at the pinned commit
        print("Error: --count-only is only for `--write-out=fields`", file=sys.stderr)
        sys.exit(128)
    assert len(eps) == 1 and "--prefix" in a and "--consistency=s" in a
    print('"ClusterID" : 1470\n"MemberID" : 99\n"Revision" : 7\n"RaftTerm" : 2')
    print('"More" : false')
    for line in counts[eps[0]]:
        print(line)
elif a[-2:] == ["endpoint", "hashkv"] and fmt == "json":
    print(json.dumps([{"Endpoint": e, "HashKV": {"hash": 5, "hash_revision": 7}} for e in eps]))
else:
    sys.exit(2)
"""


def stand_in_etcdctl(tmp: Path, lines_by_member: list[list[str]]):
    """An EtcdCluster whose etcdctl is a script of this test's: it refuses what etcdctl 3.7
    refuses and prints the count the way etcdctl's fields printer does."""
    tool = tmp / "etcdctl"
    tool.write_text(f"#!{sys.executable}\n{STAND_IN_ETCDCTL}")
    tool.chmod(0o755)
    c = H.EtcdCluster(tmp, tmp / "root", H.Procs(tmp / "pids"))
    Path(f"{tool}.counts").write_text(json.dumps(dict(zip(c.urls, lines_by_member, strict=True))))
    return c


def test_etcd_key_counts_are_read_from_the_fields_output(tmp_path):
    c = stand_in_etcdctl(tmp_path, [['"Count" : 200000'], ['"Count" : 199999'], ['"Count" : 0']])
    assert c.state() == {"keys": [200000, 199999, 0], "hashes": ["5@7"] * 3}
    # Asking for the count as JSON is what etcdctl 3.7 refuses (the unit stage's first run).
    with pytest.raises(H.Harness, match="rc 128"):
        c.ctl("get", "", "--prefix", "--count-only", "--consistency=s", endpoints=c.urls[:1])


@pytest.mark.parametrize("lines", [[], ['"Count" : 3', '"Count" : 4'], ['"Count" : x']])
def test_an_etcd_key_count_that_is_missing_or_double_is_an_error_not_zero(tmp_path, lines):
    c = stand_in_etcdctl(tmp_path, [lines] * 3)
    with pytest.raises(H.Harness, match="no one count"):
        c.state()


def test_the_job_prints_no_time_of_a_server_log_line():
    """On a failed unit step the job prints the servers' last lines into a public log. The
    time each was written is cut: when a step ended is not for that log."""
    job = (Path(H.__file__).parent / "repl_h2h_job.sh").read_text()
    cut = [x.strip() for x in job.splitlines() if x.strip().startswith('sed -E \'s/"ts"')]
    assert len(cut) == 1
    expr = cut[0].split("'")[1]
    lines = [
        '{"level":"info","ts":"2026-12-31T08:18:44.429830Z","caller":"embed/etcd.go:622","msg":"x"}',
        "2026-12-31T08:18:44.429830Z replica 1: stopped",
        "2026-12-31 08:18:44.429 replica 1: stopped",
        "no time here",
    ]
    r = subprocess.run(
        ["sed", "-E", expr], input="\n".join(lines) + "\n", capture_output=True, text=True
    )
    assert r.returncode == 0
    assert r.stdout.splitlines() == [
        '{"level":"info","caller":"embed/etcd.go:622","msg":"x"}',
        "replica 1: stopped",
        "replica 1: stopped",
        "no time here",
    ]


ENGINE_CHECK = Path(H.__file__).parent / "repl_h2h_engine_check.sh"


def engine_repo(tmp: Path):
    """A small repository with an engine folder and a file beside it, and a git that sees
    only it."""
    repo = tmp / "repo"
    (repo / "src").mkdir(parents=True)
    (repo / "src" / "a.cpp").write_text("int a;\n")
    (repo / "CMakeLists.txt").write_text("project(x)\n")
    (repo / "README.md").write_text("words\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env |= {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}

    def git(*args: str) -> str:
        ident = ["-c", "user.name=t", "-c", "user.email=t@example.invalid"]
        r = subprocess.run(
            ["git", *ident, *args], cwd=repo, env=env, capture_output=True, text=True, check=True
        )
        return r.stdout.strip()

    def check(manifest: str) -> subprocess.CompletedProcess:
        (tmp / "m").write_text(manifest)
        return subprocess.run(
            ["bash", str(ENGINE_CHECK), str(tmp / "m")],
            cwd=repo, env=env, capture_output=True, text=True,
        )  # fmt: skip

    git("init", "-q")
    git("add", ".")
    git("commit", "-q", "-m", "one")
    return repo, git, check


def test_the_job_runs_only_on_the_engine_the_prediction_names(tmp_path):
    repo, git, check = engine_repo(tmp_path)
    ids = {p: git("rev-parse", f"HEAD:{p}") for p in ("src", "CMakeLists.txt")}
    manifest = "# a comment\n\n" + "".join(f"{i} {p}\n" for p, i in ids.items())
    r = check(manifest)
    assert r.returncode == 0 and "2 paths are the prediction's" in r.stdout, r.stdout + r.stderr
    # One path that is not in the commit is enough to refuse, whatever else matches.
    r = check(manifest + "0" * 40 + " nowhere\n")
    assert r.returncode == 1 and "nowhere is not in this commit" in r.stdout, r.stdout
    assert "paths are the prediction's" not in r.stdout
    # A change outside the named paths leaves the engine what it was.
    (repo / "README.md").write_text("other words\n")
    git("commit", "-q", "-am", "docs")
    assert check(manifest).returncode == 0
    # A change inside one is another engine: refused, and the line says which path.
    (repo / "src" / "a.cpp").write_text("int a = 1;\n")
    git("commit", "-q", "-am", "engine")
    r = check(manifest)
    assert r.returncode == 1 and r.stdout.startswith("engine: src is "), r.stdout
    assert f"the prediction names {ids['src']}" in r.stdout


@pytest.mark.parametrize(
    ("manifest", "says"),
    [
        ("", "names no path"),
        ("# only a comment\n", "names no path"),
        ("0" * 40 + " nowhere\n", "nowhere is not in this commit"),
        ("abc src\n", "bad manifest line"),
        ("0" * 40 + "\n", "bad manifest line"),
        ("0" * 40 + " src extra\n", "bad manifest line"),
    ],
)
def test_an_engine_manifest_that_names_nothing_or_is_malformed_is_refused(tmp_path, manifest, says):
    _, _, check = engine_repo(tmp_path)
    r = check(manifest)
    assert r.returncode == 1 and says in r.stdout, r.stdout + r.stderr


def test_the_job_checks_the_engine_before_it_fetches_or_builds():
    job = (Path(H.__file__).parent / "repl_h2h_job.sh").read_text()
    at = job.index("scripts/repl_h2h_engine_check.sh bench/h2h/repl-h2h-engine.trees ||")
    assert "why=engine_tree" in job[at : at + 200]
    for later in ("apt-get", "curl ", "cmake -S", "mktemp"):
        assert at < job.index(later), later
    names = [
        x.split()[1]
        for x in (REPO / "bench/h2h/repl-h2h-engine.trees").read_text().splitlines()
        if x and not x.startswith("#")
    ]
    # What the build's dependency records name for exchange_server and repl_h2h_client. A
    # folder neither is built from (src/itch, say) is not held: main changes those often.
    assert names == [
        "src/exchange",
        "src/raft",
        "src/rkv",
        "src/server",
        "src/h2h/repl_client.h",
        "src/h2h/repl_client_main.cpp",
        "proto",
        "cmake",
        "CMakeLists.txt",
    ]


def test_strace_lines_are_counted_inside_the_phase(tmp_path):
    f = tmp_path / "strace.0"
    f.write_text(
        "101 1767100000.100000 fdatasync(7) = 0\n"
        "101 1767100001.000000 fdatasync(7 <unfinished ...>\n"
        "102 1767100001.000100 fsync(9) = 0\n"
        "101 1767100001.000200 <... fdatasync resumed>) = 0\n"
        "103 1767100001.500000 +++ exited with 0 +++\n"
        "101 1767100002.000001 fdatasync(7) = 0\n"
    )
    assert H.strace_count(f, 1767100001.0, 1767100002.0) == 2  # a resumed line is not a second call
    assert H.strace_count(f, 0.0, 2e9) == 4
    assert H.strace_count(f, 1767100003.0, 1767100004.0) == 0


def test_work_must_not_be_inside_out(tmp_path):
    with pytest.raises(SystemExit):
        H.main(
            [
                "--stage",
                "blind",
                "--build",
                "b",
                "--work",
                str(tmp_path / "o" / "w"),
                "--out",
                str(tmp_path / "o"),
            ]
        )
