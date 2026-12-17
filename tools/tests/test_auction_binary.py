"""Binary auction entry (EBA1, src/auction/auction_entry.h) on auction_server --binary-port.

Two shards with in-process bidders driven by auction_loadgen --mode binary: every
auction answered once, in order, and each shard's answers equal its log replayed
(--verify-log --responses). A raw pipelined client, a malformed frame, the refused
remote bidders, and a server killed under load. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools.pb import auction_pb2 as pb
from exchange_tools.pb import auction_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
BIN = BUILD / "src" / "server"
SERVER, LOADGEN = BIN / "auction_server", BIN / "auction_loadgen"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

REQ = struct.Struct("<IHHQqIIIIHHI")  # header + 32-byte body: 48 bytes
RESP = struct.Struct("<IHHQQqqIHHHHB3s")  # header + 40-byte body: 56 bytes
assert REQ.size == 48 and RESP.size == 56


def request(tag: int, floor: int = 200_000, reserved: int = 0) -> bytes:
    return REQ.pack(44, 4, 0, tag, floor, 0, tag % 8, 1, 7, 300, 250, reserved)


def read_answers(sock: socket.socket, n: int) -> list[tuple]:
    buf = b""
    sock.settimeout(10)
    while len(buf) < n * RESP.size:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
    return [RESP.unpack_from(buf, i * RESP.size) for i in range(len(buf) // RESP.size)]


class Shard:
    def __init__(self, tmp: Path, name: str, seed: int, extra: list[str] | None = None):
        self.dir = tmp / name
        self.dir.mkdir()
        self.port, self.bport, self.seed = free_port(), free_port(), seed
        self.err_path = self.dir / "server.err"
        self.err = open(self.err_path, "w")  # noqa: SIM115 (closed in stop)
        self.proc = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.port),
                "--local-bidders",
                "20",
                "--log-dir",
                str(self.dir),
                "--seed",
                str(seed),
                "--binary-port",
                str(self.bport),
                *(extra or []),
            ],
            stderr=self.err,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.bport), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        raise AssertionError(f"binary port {self.bport} never opened")

    def stop(self) -> str:
        killed = stop([(f"auction_server {self.dir.name}", self.proc)])
        self.err.close()
        assert not killed, killed
        return self.err_path.read_text()

    def counters(self) -> dict:
        return json.loads((self.dir / "counters.json").read_text())


@pytest.fixture
def shards(tmp_path):
    made: list[Shard] = []

    def make(name: str, seed: int, extra: list[str] | None = None) -> Shard:
        made.append(Shard(tmp_path, name, seed, extra))
        return made[-1]

    yield make
    for s in made:
        if s.proc.poll() is None:
            s.proc.kill()
            s.proc.wait()


def test_two_shards_answer_every_auction_once_and_answers_match_the_logs(tmp_path, shards):
    a, b = shards("s0", 11), shards("s1", 12)
    out = tmp_path / "load.json"
    resp_dir = tmp_path / "resp"
    resp_dir.mkdir()
    count = 60_000
    lg = subprocess.run(
        [
            str(LOADGEN),
            "--mode",
            "binary",
            "--targets",
            f"127.0.0.1:{a.bport},127.0.0.1:{b.bport}",
            "--rate",
            "20000",
            "--count",
            str(count),
            "--responses-dir",
            str(resp_dir),
            "--json",
            str(out),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert lg.returncode == 0, lg.stdout + lg.stderr
    r = json.loads(out.read_text())
    assert r["answered"] == count and r["errors"] == 0
    assert r["order_errors"] == 0 and r["malformed"] == 0
    assert r["per_target_answered"] == [count // 2, count // 2]
    assert 0 < r["rtt_ns"]["p50"] <= r["response_ns"]["p99"]
    for i, s in enumerate((a, b)):
        err = s.stop()
        # The readiness probe is a connection too.
        assert "binary 2 connections, 30000 requests, 0 malformed" in err, err
        assert s.counters() == {
            "auctions": count // 2,
            "binary_requests": count // 2,
            "binary_settled": count // 2,
            "binary_responses": count // 2,
        }
        v = subprocess.run(
            [
                str(LOADGEN),
                "--verify-log",
                str(s.dir / "auctions.bin"),
                "--responses",
                str(resp_dir / f"responses-{i}.bin"),
                "--seed",
                str(s.seed),
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert v.returncode == 0, v.stdout + v.stderr
        assert f"{count // 2} answers checked against the log, 0 differ: identical" in v.stdout
    # The other shard's answers are not this shard's: the check can fail.
    v = subprocess.run(
        [
            str(LOADGEN),
            "--verify-log",
            str(a.dir / "auctions.bin"),
            "--responses",
            str(resp_dir / "responses-1.bin"),
            "--seed",
            str(a.seed),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert v.returncode == 1 and "DIFFERENT" in v.stdout


def test_pipelined_requests_are_answered_in_order_and_a_bad_frame_ends_only_its_connection(shards):
    s = shards("s0", 5)
    with socket.create_connection(("127.0.0.1", s.bport)) as c:
        c.sendall(b"".join(request(tag) for tag in (900, 901, 902)))
        got = read_answers(c, 3)
    assert [g[3] for g in got] == [900, 901, 902]  # client tags echoed, in order
    assert [g[4] for g in got] == [1, 2, 3]  # seqs
    for g in got:
        assert g[0] == 52 and g[1] == 5 and g[2] == 0
        assert g[8] == 20  # bidders asked: the 20 in-process bidders
        assert g[11] <= g[9] <= g[8]  # admitted <= received <= asked
        assert g[12] in (0, 1) and g[13] == b"\0\0\0"
        if g[12]:
            assert g[5] >= 200_000 and g[6] >= g[5]  # clearing >= floor, winning bid >= clearing
    with socket.create_connection(("127.0.0.1", s.bport)) as bad:
        bad.sendall(request(1) + request(2, reserved=7))
        got = read_answers(bad, 2)
    assert [g[3] for g in got] == [1]  # the good frame before it is answered, then the close
    with socket.create_connection(("127.0.0.1", s.bport)) as c:
        c.sendall(request(77))
        got = read_answers(c, 1)
    assert [(g[3], g[4]) for g in got] == [(77, 5)]
    err = s.stop()
    # The readiness probe is a connection; the bad frame is not a request.
    assert "binary 4 connections, 5 requests, 1 malformed" in err, err


def test_remote_bidders_are_refused_while_binary_is_on(tmp_path, shards):
    p = subprocess.run(
        [
            str(SERVER),
            "--port",
            str(free_port()),
            "--bidders",
            "127.0.0.1:1",
            "--binary-port",
            str(free_port()),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert p.returncode == 2 and "in-process bidders only" in p.stderr
    s = shards("s0", 3)
    with grpc.insecure_channel(f"127.0.0.1:{s.port}") as ch:
        grpc.channel_ready_future(ch).result(timeout=10)
        with pytest.raises(grpc.RpcError) as e:
            rpc.AuctionStub(ch).RegisterBidder(pb.RegisterRequest(address="127.0.0.1:1"), timeout=5)
        assert e.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    s.stop()


def test_loadgen_fails_when_the_server_dies_under_load(tmp_path, shards):
    s = shards("s0", 9)
    out = tmp_path / "load.json"
    lg = subprocess.Popen(
        [
            str(LOADGEN),
            "--mode",
            "binary",
            "--targets",
            f"127.0.0.1:{s.bport}",
            "--rate",
            "20000",
            "--count",
            "400000",
            "--json",
            str(out),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    time.sleep(1.0)
    s.proc.kill()
    s.proc.wait()
    s.err.close()
    text, _ = lg.communicate(timeout=30)
    assert lg.returncode == 1, text
    r = json.loads(out.read_text())
    assert 0 < r["answered"] < 400_000 and r["errors"] == 400_000 - r["answered"]
