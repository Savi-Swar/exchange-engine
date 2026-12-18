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
import threading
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


# -- the client's own checks, against a scripted EBA1 server --------------------------
class FakeServer:
    """One-connection EBA1 server in a thread. Answers every request in arrival order
    with seqs 1, 2, 3, ..., except where `fault` says otherwise:
    skip_seq    answer 5 carries seq 7 and later seqs follow it; tags stay in order
    swap_tags   requests 4 and 5 are answered in swapped order, with seqs 4 and 5
    hold_first  the first answer waits `hold_s` (later ones queue behind it)
    after_eof   reads every request, then `hold_s` after the client's EOF answers them all
    reset       after the first read, closes with SO_LINGER 0 (a reset), answering none"""

    def __init__(self, fault: str = "", hold_s: float = 0.0):
        self.fault, self.hold_s = fault, hold_s
        self.lsock = socket.create_server(("127.0.0.1", 0))
        self.port = self.lsock.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    @staticmethod
    def answer(tag: int, seq: int) -> bytes:
        return RESP.pack(52, 5, 0, tag, seq, 300_000, 400_000, 3, 20, 20, 0, 20, 1, b"\0\0\0")

    def serve(self) -> None:
        conn, _ = self.lsock.accept()
        with conn:
            buf, pending, done = b"", [], 0  # done: answers sent so far
            held = self.fault == "hold_first"
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                if self.fault == "reset":
                    conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    return
                buf += chunk
                while len(buf) >= REQ.size:
                    pending.append(REQ.unpack_from(buf)[3])
                    buf = buf[REQ.size :]
                if self.fault == "after_eof":
                    continue
                out = []
                while pending:
                    if self.fault == "swap_tags" and done == 3:
                        if len(pending) < 2:
                            break  # wait until both are in
                        out += [(pending[1], 4), (pending[0], 5)]
                        pending, done = pending[2:], done + 2
                        continue
                    seq = done + 1 + (2 if self.fault == "skip_seq" and done >= 4 else 0)
                    out.append((pending.pop(0), seq))
                    done += 1
                if out and held:
                    time.sleep(self.hold_s)
                    held = False
                conn.sendall(b"".join(self.answer(t, q) for t, q in out))
            if self.fault == "after_eof":
                time.sleep(self.hold_s)
                conn.sendall(b"".join(self.answer(t, i + 1) for i, t in enumerate(pending)))

    def close(self) -> None:
        self.lsock.close()
        self.thread.join(timeout=10)


def fake_run(tmp: Path, fake: FakeServer, count: int, *extra: str):
    out = tmp / "fake.json"
    lg = subprocess.run(
        [
            str(LOADGEN),
            "--mode",
            "binary",
            "--targets",
            f"127.0.0.1:{fake.port}",
            "--rate",
            "1000",
            "--count",
            str(count),
            "--json",
            str(out),
            *extra,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    fake.close()
    return lg, json.loads(out.read_text())


@pytest.mark.parametrize("fault", ["skip_seq", "swap_tags"])
def test_loadgen_counts_an_answer_out_of_order_and_exits_1(tmp_path, fault):
    # skip_seq keeps every tag in order (only the seq check sees it); swap_tags keeps
    # the seqs in order (only the tag check sees it).
    lg, r = fake_run(tmp_path, FakeServer(fault), 40)
    assert r["answered"] == 40 and r["errors"] == 0 and r["malformed"] == 0, r
    assert r["order_errors"] > 0, r
    assert lg.returncode == 1, lg.stdout + lg.stderr


def test_loadgen_clean_against_the_fake_server(tmp_path):
    lg, r = fake_run(tmp_path, FakeServer(), 40)
    assert lg.returncode == 0, lg.stdout + lg.stderr
    assert r["answered"] == 40 and r["order_errors"] == 0 and r["errors"] == 0


def test_aggregate_window_starts_at_the_first_intended_send(tmp_path):
    # 20 requests at 1,000/s are all due within 19 ms; the first answer is held 0.5 s.
    # The window runs from the first intended send to the last answer, so it covers
    # the hold: about 0.5 s, not the 19 ms between the first and last answers.
    lg, r = fake_run(tmp_path, FakeServer("hold_first", hold_s=0.5), 20)
    assert lg.returncode == 0, lg.stdout + lg.stderr
    assert r["first_answer_s"] >= 0.5, r
    assert r["seconds"] >= 0.5, r
    assert r["auctions_per_s"] <= 20 / 0.5, r


def test_response_time_runs_from_the_intended_send_not_the_send_call(tmp_path):
    # With a 20 ms tick a request waits for its tick: up to 20 ms between its intended
    # send and the send call, about 10 ms at the median, while the fake answers within
    # a millisecond. Response time includes that wait; RTT does not.
    lg, r = fake_run(tmp_path, FakeServer(), 400, "--tick-us", "20000")
    assert lg.returncode == 0, lg.stdout + lg.stderr
    rtt, resp = r["rtt_ns"]["p50"], r["response_ns"]["p50"]
    assert resp >= 4_000_000, r
    assert resp >= 4 * rtt, r


def test_verify_refuses_a_changed_seq_or_an_extra_answer(tmp_path, shards):
    s = shards("s0", 21)
    resp_dir = tmp_path / "resp"
    resp_dir.mkdir()
    lg = subprocess.run(
        [
            str(LOADGEN),
            "--mode",
            "binary",
            "--targets",
            f"127.0.0.1:{s.bport}",
            "--rate",
            "20000",
            "--count",
            "2000",
            "--responses-dir",
            str(resp_dir),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert lg.returncode == 0, lg.stdout + lg.stderr
    s.stop()
    good = (resp_dir / "responses-0.bin").read_bytes()
    rec = 8 + 1 + 4 + 8  # seq, sold, winner, clearing
    assert len(good) == 2000 * rec

    def verify(data: bytes) -> subprocess.CompletedProcess:
        f = tmp_path / "tampered.bin"
        f.write_bytes(data)
        args = ["--verify-log", str(s.dir / "auctions.bin"), "--responses", str(f)]
        cmd = [str(LOADGEN), *args, "--seed", str(s.seed)]
        return subprocess.run(cmd, capture_output=True, text=True, timeout=60)

    v = verify(good)
    assert (
        v.returncode == 0
        and "2000 answers checked against the log, 0 differ: identical" in v.stdout
    )
    # Answer 6's seq alone changed: sold, winner and price still match the log at seq 6.
    at = 5 * rec
    bad_seq = good[:at] + struct.pack("<Q", 999_999) + good[at + 8 :]
    v = verify(bad_seq)
    assert v.returncode == 1 and "1 differ" in v.stdout and "DIFFERENT" in v.stdout, v.stdout
    # One answer more than the log has.
    v = verify(good + good[-rec:])
    assert v.returncode == 1, v.stdout
    assert "responses longer than the log: DIFFERENT" in v.stdout, v.stdout


def test_loadgen_fails_loudly_when_a_server_stops_reading(tmp_path):
    # The server accepts and never reads. Once the socket buffers fill, a send moves
    # no bytes; with --stall-timeout-ms 500 the loadgen must name the target, give
    # up and exit 1, not hang in send() until the harness kills it.
    lsock = socket.create_server(("127.0.0.1", 0))
    port = lsock.getsockname()[1]
    held: list[socket.socket] = []
    t = threading.Thread(target=lambda: held.append(lsock.accept()[0]), daemon=True)
    t.start()
    out = tmp_path / "stall.json"
    began = time.monotonic()
    try:
        lg = subprocess.run(
            [
                str(LOADGEN),
                "--mode",
                "binary",
                "--targets",
                f"127.0.0.1:{port}",
                "--rate",
                "1000000",
                "--count",
                "5000000",
                "--stall-timeout-ms",
                "500",
                "--json",
                str(out),
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        for c in held:
            c.close()
        lsock.close()
    took = time.monotonic() - began
    assert lg.returncode == 1, lg.stdout + lg.stderr
    assert f"send to 127.0.0.1:{port} moved no bytes for 500 ms" in lg.stderr, lg.stderr
    r = json.loads(out.read_text())
    assert r["send_stalled"] is True and r["send_failed"] is True, r
    assert r["stall_timeout_ms"] == 500, r
    assert r["answered"] == 0 and r["errors"] == 5_000_000, r
    # 0.5 s to stall the send, 0.5 s for the reader, plus start-up: well under the 10 s
    # the reader waited before the stall timeout existed
    assert took < 8, took


def test_loadgen_names_a_reset_connection_and_does_not_call_it_a_stall(tmp_path):
    # The server reads once, then resets. The sender's next send fails with a reset
    # or a broken pipe, not a timeout: exit 1, the "failed" line, send_stalled false.
    fake = FakeServer("reset")
    lg, r = fake_run(tmp_path, fake, 5000, "--stall-timeout-ms", "500")
    assert lg.returncode == 1, lg.stdout + lg.stderr
    assert f"send to 127.0.0.1:{fake.port} failed:" in lg.stderr, lg.stderr
    assert f"127.0.0.1:{fake.port} closed the connection after 0 answers" in lg.stderr, lg.stderr
    assert "moved no bytes" not in lg.stderr, lg.stderr
    assert r["send_failed"] is True and r["send_stalled"] is False and r["answered"] == 0, r


def test_reader_waits_the_stall_timeout_from_the_end_of_sending(tmp_path):
    # Sending takes 1.5 s, longer than the 1 s stall timeout, and every answer comes
    # 0.4 s after the client's EOF. The reader's wait runs from the end of sending,
    # not from its last answer (it has none yet), so it takes them all.
    fake = FakeServer("after_eof", hold_s=0.4)
    lg, r = fake_run(tmp_path, fake, 1500, "--stall-timeout-ms", "1000")
    assert lg.returncode == 0, lg.stdout + lg.stderr
    assert r["answered"] == 1500 and r["errors"] == 0 and r["order_errors"] == 0, r
    assert r["send_failed"] is False and r["send_stalled"] is False, r


def test_loadgen_refuses_a_zero_stall_timeout():
    # 0 would mean no send timeout and a reader that quits when sending ends.
    lg = subprocess.run(
        [
            str(LOADGEN),
            "--mode",
            "binary",
            "--targets",
            "127.0.0.1:1",
            "--count",
            "1",
            "--stall-timeout-ms",
            "0",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert lg.returncode == 2, lg.stdout + lg.stderr
    assert "--stall-timeout-ms" in lg.stderr
