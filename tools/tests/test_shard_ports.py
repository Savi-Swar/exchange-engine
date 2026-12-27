"""Ports for the shards e2e and soak start, and for the shards of two benchmark scripts
(scripts/m4_3shard.py, scripts/trace_cost_ab.py): issue 225's leftovers.

A port handed out by binding port 0 and closing the socket comes from the kernel's ephemeral
range and is free only until something else takes it; a fixed default block (e2e 50051+i,
soak 50061+i) fails as soon as anything holds one of its ports. Each now takes
exchange_sdk.ports.free_port() per shard, and an explicit --base-port has its whole block
checked free before any shard starts. No build needed: the shard start is replaced.
"""

from __future__ import annotations

import importlib.util
import socket
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest
from exchange_sdk import ports as sdk_ports

from exchange_tools import e2e, soak

REPO = Path(__file__).resolve().parents[2]
OLD_DEFAULTS = {"e2e": 50051, "soak": 50061}


class Started(Exception):
    """Raised by the fake start_shards: the run stops once its ports are known."""


@contextmanager
def held(port: int):
    """A listening socket on port (any address), as a running server would hold it. If
    something already holds the port, it is held anyway and nothing is opened."""
    s = socket.socket()
    try:
        try:
            s.bind(("0.0.0.0", port))
            s.listen()
        except OSError:
            pass  # held by someone else: just as good
        yield
    finally:
        s.close()


def below_ephemeral(ports: list[int]) -> None:
    lo, _ = sdk_ports.ephemeral_range()
    if lo > sdk_ports.LOWEST + 1000:  # room below the range: free_port() stays there
        assert all(sdk_ports.LOWEST <= p < lo for p in ports), (ports, lo)


def capture(monkeypatch, mod) -> list:
    seen = []

    def fake(server, shards, symbols, ports, *rest, **kw):
        seen.append(ports)
        raise Started

    monkeypatch.setattr(mod, "start_shards", fake)
    return seen


def fake_build(tmp_path: Path) -> Path:
    for rel in ("src/server/exchange_server", "src/server/loadgen", "src/replay/replay"):
        p = tmp_path / "build" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("")
    return tmp_path / "build"


def e2e_main(tmp_path: Path, *extra: str) -> None:
    tmp_path.mkdir(parents=True, exist_ok=True)
    flow = tmp_path / "flow.bin"
    flow.write_bytes(b"\0" * 48)
    e2e.main(["--build-dir", str(fake_build(tmp_path)), "--input", str(flow), "--shards", "3",
              "--symbols", "6", "--repeat", "1", *extra])  # fmt: skip


def soak_main(tmp_path: Path, monkeypatch, *extra: str) -> None:
    monkeypatch.setattr(soak, "machine_info", lambda: {})
    tmp_path.mkdir(parents=True, exist_ok=True)
    flow = tmp_path / "flow.bin"
    flow.write_bytes(b"\0" * 48)
    soak.main(["--build", str(fake_build(tmp_path)), "--input", str(flow), "--shards", "3",
               "--logs", str(tmp_path / "logs"), *extra])  # fmt: skip


def test_without_a_base_each_shard_takes_its_own_free_port(tmp_path, monkeypatch):
    """The old default block's first port is held (as another run's shard would hold it):
    e2e and soak start their shards on free_port() ports instead, distinct, below the
    ephemeral range, and give loadgen exactly those."""
    for name, run in (("e2e", lambda: e2e_main(tmp_path / "e")),
                      ("soak", lambda: soak_main(tmp_path / "s", monkeypatch))):  # fmt: skip
        mod = e2e if name == "e2e" else soak
        seen = capture(monkeypatch, mod)
        with held(OLD_DEFAULTS[name]), pytest.raises(Started):
            run()
        (got,) = seen
        assert isinstance(got, list) and len(set(got)) == 3, (name, got)
        assert OLD_DEFAULTS[name] not in got, (name, got)
        below_ephemeral(got)


def test_shard_ports_checks_every_port_of_a_base_block():
    """A block whose third port is held is refused by name, before any shard starts; a
    check of the base alone would let the third shard fail to bind after two started."""
    p = sdk_ports.free_port()
    base = p - 2
    with held(p), pytest.raises(SystemExit, match=rf"\[{p}\]"):
        e2e.shard_ports(3, base)
    assert e2e.shard_ports(3, base) == [base, base + 1, p]  # free again: the block itself


def test_a_held_port_in_an_explicit_block_stops_e2e_and_soak_before_any_shard(
    tmp_path, monkeypatch
):
    p = sdk_ports.free_port()
    for name, run in (("e2e", lambda: e2e_main(tmp_path / "e", "--base-port", str(p - 1))),
                      ("soak", lambda: soak_main(tmp_path / "s", monkeypatch, "--base-port",
                                                  str(p - 1)))):  # fmt: skip
        mod = e2e if name == "e2e" else soak
        seen = capture(monkeypatch, mod)
        with held(p), pytest.raises(SystemExit, match=rf"\[{p}\]"):
            run()
        assert seen == [], name
        with pytest.raises(Started):  # nothing held: the block as asked
            run()
        assert seen == [[p - 1, p, p + 1]], (name, seen)


FAKE_SERVER = """\
import signal, socket, sys, time
argv = sys.argv[1:]
port, log_dir = int(argv[argv.index("--port") + 1]), argv[argv.index("--log-dir") + 1]
s = socket.socket()
s.bind(("127.0.0.1", port))
s.listen()
open(log_dir + "/port", "w").write(str(port))
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
time.sleep(30)  # ends by itself if a failed start never stops it
"""


def test_start_shards_puts_shard_i_on_ports_i(tmp_path):
    """A real process per shard: each is told its own port from the list (not ports[0] + i)
    and start_shards waits for each on that port."""
    server = tmp_path / "fake_server"
    server.write_text(f"#!{sys.executable}\n" + FAKE_SERVER)
    server.chmod(0o755)
    ports = [sdk_ports.free_port() for _ in range(3)]
    while ports[1] == ports[0] + 1 or ports[2] == ports[0] + 2:
        ports = [sdk_ports.free_port() for _ in range(3)]
    procs = e2e.start_shards(server, 3, 6, ports, tmp_path / "logs", "fast", False)
    try:
        got = [int((tmp_path / "logs" / f"shard{i}" / "port").read_text()) for i in range(3)]
        assert got == ports
    finally:
        e2e.stop_shards(procs)


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_m4_3shard_ports_come_from_exchange_sdk_ports(monkeypatch):
    """m4_3shard's free_port() goes through auction_ceiling to exchange_sdk.ports.free_port()
    (below the ephemeral range, never repeated), not a released port-0 bind."""
    m4 = load("m4_3shard")
    got = [m4.free_port() for _ in range(20)]
    assert len(set(got)) == 20
    below_ephemeral(got)


def test_trace_cost_ab_ports_come_from_exchange_sdk_ports():
    pytest.importorskip("numpy")
    tc = load("trace_cost_ab")
    got = tc.free_ports(3) + tc.free_ports(3)
    assert len(set(got)) == 6
    below_ephemeral(got)
