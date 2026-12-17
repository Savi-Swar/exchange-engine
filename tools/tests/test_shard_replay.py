"""A shard's log replays under the server's ownership rule, and a taken port is refused.

exchange_server answers an order for a symbol another shard serves with
Rejected(UnknownSymbol) and logs both. Replaying that log as if the shard owned
every symbol accepts the order instead, so the replay check reports a
divergence that is only a missing flag (it broke the compete smoke on Actions,
run 47574195996). Two servers on one port is how such orders arrive: gRPC sets
SO_REUSEPORT on Linux, so the second server shared the port and took some of
the other shard's connections. The server now writes its layout to
<log-dir>/shard.meta and replay reads it, so the log cannot be replayed wrongly.
The meta also records the id history N (--id-history): a book forgets an order
id after N newer ones, so a log replays identically only under the same N.
"""

from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop, wire
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
REPLAY = BUILD / "src" / "replay" / "replay"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


_started: list[subprocess.Popen] = []


@pytest.fixture(autouse=True)
def _reap() -> Iterator[None]:
    """Kill any server a test started and did not stop (an assert failed midway)."""
    yield
    while _started:
        p = _started.pop()
        if p.poll() is None:
            p.kill()
            p.wait(timeout=10)


def start(port: int, logdir: Path, shard: int, shards: int, *extra: str) -> subprocess.Popen:
    logdir.mkdir(parents=True, exist_ok=True)
    err = (logdir / "server.err").open("wb")
    p = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shard", str(shard), "--shards", str(shards),
         "--symbols", "4", "--log-dir", str(logdir), *extra],
        stderr=err,
    )  # fmt: skip
    err.close()  # the child holds its own descriptor
    _started.append(p)
    end = time.time() + 10
    while time.time() < end and p.poll() is None:
        if b"listening on" in (logdir / "server.err").read_bytes():
            return p
        time.sleep(0.05)
    return p


def stop(p: subprocess.Popen) -> list[str]:
    """Stops the server; a line for it if it needed the kill (procstop.stop)."""
    return procstop.stop([("exchange_server", p)], 10)


def events(path: Path) -> list[tuple[int, int, int]]:
    return [(e[0], e[1], e[3]) for e in wire.iter_events(path.read_bytes())]  # type, aux, symbol


def replay(inp: Path, *flags: str) -> list[tuple[int, int, int]]:
    out = inp.parent / f"re{len(flags)}.bin"
    subprocess.run(
        [str(REPLAY), str(inp), "--out", str(out), *flags], check=True, capture_output=True
    )
    return events(out)


def test_a_foreign_symbol_replays_under_the_logged_layout(tmp_path: Path) -> None:
    import grpc

    port, d = free_port(), tmp_path / "shard0"
    s = start(port, d, shard=0, shards=2)
    try:
        assert s.poll() is None, (d / "server.err").read_text()
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            stub = rpc.ExchangeStub(ch)
            for sym, oid in ((0, 1), (1, 2), (2, 3), (3, 4), (5, 5)):  # 1, 3: shard 1's; 5: none
                stub.Submit(
                    pb.OrderRequest(
                        kind=pb.OrderRequest.NEW, symbol=sym, order_id=oid, account=7,
                        side=pb.OrderRequest.BUY, price=100, qty=1,
                    ),
                    timeout=5,
                )  # fmt: skip
    finally:
        killed = stop(s)
    assert not killed, killed
    live = events(d / "events.bin")
    unknown = int(wire.R_UNKNOWN_SYMBOL)
    assert [(t, a, sym) for t, a, sym in live if t == wire.REJECTED] == [
        (wire.REJECTED, unknown, 1),
        (wire.REJECTED, unknown, 3),
        (wire.REJECTED, unknown, 5),
    ]
    assert (d / "shard.meta").read_text() == (
        f"exchange-shard-meta 2\nshard 0\nshards 2\nsymbols 4\nid_history {wire.ID_HISTORY}\n"
    )
    assert replay(d / "input.bin") == live  # layout read from shard.meta
    assert replay(d / "input.bin", "--shard", "0", "--shards", "2", "--symbols", "4") == live
    for flags in (["--shard", "1", "--shards", "2"], ["--shards", "3"], ["--symbols", "8"]):
        r = subprocess.run([str(REPLAY), str(d / "input.bin"), *flags], capture_output=True)
        assert r.returncode == 2 and b"shard.meta says" in r.stderr, flags
    # The input alone, without its meta file: replay cannot know the layout, and
    # treating the shard as owning every symbol accepts shard 1's orders.
    bare = tmp_path / "bare"
    bare.mkdir()
    (bare / "input.bin").write_bytes((d / "input.bin").read_bytes())
    r = subprocess.run([str(REPLAY), str(bare / "input.bin")], capture_output=True)
    assert r.returncode == 2 and b"looks like a server log" in r.stderr  # no layout: refused
    (bare / "input.7.bin").write_bytes((d / "input.bin").read_bytes())  # a kept segment's name
    r = subprocess.run([str(REPLAY), str(bare / "input.7.bin")], capture_output=True)
    assert r.returncode == 2 and b"looks like a server log" in r.stderr
    # Treating the shard as owning every symbol would accept shard 1's orders.
    assert replay(bare / "input.bin", "--symbols", "8", "--shard", "0", "--shards", "1") != live
    # Generated flows are single-shard by construction: any other name replays as before.
    (bare / "flow.bin").write_bytes((d / "input.bin").read_bytes())
    assert replay(bare / "flow.bin", "--symbols", "8") != live
    assert replay(bare / "input.bin", "--symbols", "4", "--shard", "0", "--shards", "2") == live


def test_a_log_dir_written_under_another_layout_is_refused(tmp_path: Path) -> None:
    d = tmp_path / "s"
    first = start(free_port(), d, shard=0, shards=2)
    killed = stop(first)
    assert not killed, killed
    again = start(free_port(), d, shard=0, shards=2)  # same layout: fine
    try:
        assert again.poll() is None, (d / "server.err").read_text()
    finally:
        killed = stop(again)
    assert not killed, killed
    other = start(free_port(), d, shard=1, shards=2)
    assert other.wait(timeout=10) == 2
    assert b"holds logs of shard 0 of 2, 4 symbols" in (d / "server.err").read_bytes()
    n = start(free_port(), d, 0, 2, "--id-history", str(2 * wire.ID_HISTORY))  # another N
    assert n.wait(timeout=10) == 2
    assert b"this server is shard 0 of 2, 4 symbols, id history" in (d / "server.err").read_bytes()
    # A version 1 meta did not record N: appending under any N could not be replayed as one log.
    (d / "shard.meta").write_text("exchange-shard-meta 1\nshard 0\nshards 2\nsymbols 4\n")
    v1 = start(free_port(), d, shard=0, shards=2)
    assert v1.wait(timeout=10) == 2
    assert b"id history not recorded" in (d / "server.err").read_bytes()
    (d / "shard.meta").write_text("not a meta file\n")
    broken = start(free_port(), d, shard=0, shards=2)
    assert broken.wait(timeout=10) == 2


def test_replay_refuses_a_shard_outside_the_count_or_a_broken_meta(tmp_path: Path) -> None:
    (tmp_path / "input.bin").write_bytes(b"")
    for flags in (["--shard", "2", "--shards", "2"], ["--shards", "0"]):
        r = subprocess.run([str(REPLAY), str(tmp_path / "input.bin"), *flags], capture_output=True)
        assert r.returncode == 2, flags
    for bad in (
        "exchange-shard-meta 1\nshard 2\nshards 2\nsymbols 4\n",  # shard outside the count
        "exchange-shard-meta 2\nshard 0\nshards 2\nsymbols 4\n",  # version 2 without N
        "exchange-shard-meta 2\nshard 0\nshards 2\nsymbols 4\nid_history 0\n",
        "exchange-shard-meta 1\nshard 0\nshards 2\nsymbols 4\nid_history 8\n",  # N in a v1 file
        "exchange-shard-meta 3\nshard 0\nshards 2\nsymbols 4\nid_history 8\n",
    ):
        (tmp_path / "shard.meta").write_text(bad)
        r = subprocess.run([str(REPLAY), str(tmp_path / "input.bin")], capture_output=True)
        assert r.returncode == 2 and b"not a valid shard meta file" in r.stderr, bad
    (tmp_path / "shard.meta").write_text(
        "exchange-shard-meta 2\nshard 0\nshards 2\nsymbols 4\nid_history 1073741825\n"
    )
    r = subprocess.run([str(REPLAY), str(tmp_path / "input.bin")], capture_output=True)
    assert r.returncode == 2 and b"above the largest N" in r.stderr
    # A version 1 meta (written before N was recorded) still replays, with N from the flag.
    (tmp_path / "shard.meta").write_text("exchange-shard-meta 1\nshard 0\nshards 2\nsymbols 4\n")
    r = subprocess.run(
        [str(REPLAY), str(tmp_path / "input.bin"), "--id-history", "8"], capture_output=True
    )
    assert r.returncode == 0, r.stderr


def test_replay_refuses_an_id_history_outside_its_bounds(tmp_path: Path) -> None:
    flow = tmp_path / "flow.bin"  # a generated flow: no meta, so only the flag sets N
    flow.write_bytes(b"")
    for n in ("0", "1073741825"):  # 1..2^30, as the server
        r = subprocess.run([str(REPLAY), str(flow), "--id-history", n], capture_output=True)
        assert r.returncode == 2 and b"usage" in r.stderr, n
    r = subprocess.run([str(REPLAY), str(flow), "--id-history", "8"], capture_output=True)
    assert r.returncode == 0, r.stderr


def test_a_log_replays_under_the_id_history_it_was_written_with(tmp_path: Path) -> None:
    import grpc

    # N = 2 (allowed by a 1 id/s rate over a 1 s window): ids 1-2 fill one
    # generation, 3-4 the next, and 5 drops the first, so the last id 1 is new
    # again. Under the default N it is still a duplicate.
    port, d = free_port(), tmp_path / "n2"
    n2 = ("--id-history", "2", "--peak-new-rate", "1", "--retry-window-ms", "1000")
    s = start(port, d, 0, 1, *n2)
    try:
        assert s.poll() is None, (d / "server.err").read_text()
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            stub = rpc.ExchangeStub(ch)
            for oid in (1, 2, 3, 4, 1, 5, 1):
                stub.Submit(
                    pb.OrderRequest(
                        kind=pb.OrderRequest.NEW, symbol=0, order_id=oid, account=7,
                        side=pb.OrderRequest.SELL, tif=pb.OrderRequest.IOC, price=101, qty=1,
                    ),
                    timeout=5,
                )  # fmt: skip
    finally:
        killed = stop(s)
    assert not killed, killed
    live = events(d / "events.bin")
    assert [t for t, _, _ in live].count(wire.REJECTED) == 1  # only the first repeat of id 1
    assert "id_history 2\n" in (d / "shard.meta").read_text()
    assert replay(d / "input.bin") == live  # N read from shard.meta
    assert replay(d / "input.bin", "--id-history", "2") == live
    r = subprocess.run(
        [str(REPLAY), str(d / "input.bin"), "--id-history", "3"], capture_output=True
    )
    assert r.returncode == 2 and b"shard.meta says" in r.stderr
    # Without the meta, the default N remembers id 1 and the replay diverges.
    bare = tmp_path / "bare"
    bare.mkdir()
    (bare / "flow.bin").write_bytes((d / "input.bin").read_bytes())
    assert replay(bare / "flow.bin", "--symbols", "4") != live


def test_a_second_server_on_a_taken_port_exits(tmp_path: Path) -> None:
    port = free_port()
    first = start(port, tmp_path / "a", shard=0, shards=2)
    killed: list[str] = []
    try:
        assert first.poll() is None, (tmp_path / "a" / "server.err").read_text()
        second = start(port, tmp_path / "b", shard=1, shards=2)
        try:
            assert second.wait(timeout=10) != 0
            assert b"failed to bind" in (tmp_path / "b" / "server.err").read_bytes()
        finally:
            killed += stop(second)
    finally:
        killed += stop(first)
    assert not killed, killed
