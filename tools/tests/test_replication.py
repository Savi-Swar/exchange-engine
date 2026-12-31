"""Replicated shard (3 replicas, Raft): leader election, follower redirect, identical logs,
leader kill with no lost acknowledged order, restarted replica catches up.

Skipped unless the gRPC build exists. The long-running chaos harness is `uv run chaos`
in sdk/python; this is its CI-sized cousin.
"""

from __future__ import annotations

import contextlib
import json
import os
import queue
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import types
import uuid
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
REPLAY = BUILD / "src" / "replay" / "replay"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

# EXCHANGE_TEST_STORE=rkv://host:port,host:port[?cluster=N]: every Cluster keeps
# its Raft state in that rkv cluster (exchange_server --store), under a fresh
# namespace per Cluster. Tests about the file format (they read or damage
# raft.log/raft.snap bytes, or need --raft-fsync*) are skipped then.
STORE = os.environ.get("EXCHANGE_TEST_STORE", "")
FILE_ONLY = pytest.mark.skipif(bool(STORE), reason="file backend only")


def store_url(ns: str) -> str:
    head, _, query = STORE.partition("?")
    return f"{head.rstrip('/')}/{ns}" + (f"?{query}" if query else "")


# A channel whose connects failed while its replica was down waits out gRPC's
# reconnect backoff (1 s, x1.6 per attempt, to 120 s) before it tries again: after
# 25 s down it answered 13.7 s after the restarted replica was listening, past
# wait_converged's 15 s under a loaded machine. A client that follows failovers
# caps the backoff; so do the tests.
RECONNECT = [("grpc.initial_reconnect_backoff_ms", 100), ("grpc.max_reconnect_backoff_ms", 1000)]
RECORD = 48  # bytes per input message and per event in input.bin / events.bin
FRESH = [("grpc.use_local_subchannel_pool", 1)]
# Replicas replicate pipelined by default (server/replica.h): each peer is sent
# only what is new, on one stream, without waiting for the last answer. With
# --raft-stop-and-wait they make one unary call at a time, as before 2026-12-14.
STOP_AND_WAIT = ["--raft-stop-and-wait"]
# Pipelined, a replica sends its Raft messages over plain TCP by default
# (server/raft_tcp.h; the Cluster gives every replica --raft-tcp with free ports),
# or with --raft-transport grpc on the Raft.Pipe stream, the default before
# 2026-12-16. Every replica listens on its TCP address whichever way it sends.
TCP: list[str] = []
GRPC = ["--raft-transport", "grpc"]
REPLICATION_PATHS = pytest.mark.parametrize(
    "path",
    [
        pytest.param(TCP, id="tcp"),
        pytest.param(GRPC, id="grpc"),
        pytest.param(STOP_AND_WAIT, id="stop-and-wait"),
    ],
)
# The two pipelined transports, for tests of what a stopped or silent peer does.
TRANSPORTS = pytest.mark.parametrize(
    "transport", [pytest.param(GRPC, id="grpc"), pytest.param(TCP, id="tcp")]
)


def over_tcp(args: list[str]) -> bool:
    """Whether a replica started with `args` sends its Raft messages over TCP."""
    return "--raft-stop-and-wait" not in args and "grpc" not in args


class Cluster:
    def __init__(
        self,
        root: Path,
        n: int = 3,
        extra: list[str] | None = None,
        env=None,
        raft_tcp: bool = True,
    ):
        self.root, self.n, self.extra = root, n, extra or []
        self.raft_tcp = raft_tcp  # False: each replica derives its own (port + 1000)
        self.env = env  # replica index -> extra environment for that replica
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.tcp_ports = [free_port() for _ in range(n)]  # --raft-tcp
        self.procs: list[subprocess.Popen | None] = [None] * n
        self.stubs = [rpc.ExchangeStub(grpc.insecure_channel(a, RECONNECT)) for a in self.addrs]
        self.store = ["--store", store_url(f"t{uuid.uuid4().hex[:16]}")] if STORE else []

    def start(self, i: int) -> None:
        d = self.root / f"r{i}"
        d.mkdir(exist_ok=True)
        self.procs[i] = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.ports[i]),
                "--shard",
                "0",
                "--shards",
                "1",
                "--symbols",
                "2",
                "--log-dir",
                str(d),
                "--replicas",
                ",".join(self.addrs),
                "--replica-id",
                str(i),
                *self.extra,
                *(
                    []
                    if "--raft-tcp" in self.extra or not self.raft_tcp
                    else ["--raft-tcp", ",".join(f"127.0.0.1:{p}" for p in self.tcp_ports)]
                ),
                *self.store,
            ],
            stderr=(d / "stderr.log").open("ab"),  # kept for failure messages (tail)
            env={**os.environ, **self.env(i)} if self.env else None,
        )

    def info(self, i: int):
        try:
            return self.stubs[i].Info(pb.InfoRequest(), timeout=0.3)
        except grpc.RpcError:
            return None

    def answer(self, i: int, timeout: float = 5.0):
        """Info from replica i, which the caller knows is up. One Info call may take
        longer than info()'s 0.3 s on a loaded machine; that is not a failure, so wait
        for an answer up to `timeout` and fail only if none comes."""
        end = time.time() + timeout
        while (x := self.info(i)) is None:
            assert time.time() < end, f"replica {i} did not answer Info\n{self.diagnose()}"
            time.sleep(0.01)
        return x

    def leader(self, timeout: float = 5.0) -> int:
        end = time.time() + timeout
        while time.time() < end:
            infos = [self.info(i) for i in range(self.n)]
            ls = [i for i, x in enumerate(infos) if x is not None and x.role == "leader"]
            if len(ls) == 1:
                return ls[0]
            time.sleep(0.01)
        raise AssertionError(f"no single leader\n{self.diagnose()}")

    def kill(self, i: int) -> None:
        self.procs[i].send_signal(signal.SIGKILL)
        self.procs[i].wait()
        self.procs[i] = None

    def stop(self) -> list[str]:
        """SIGTERMs every replica still up and kills any still running 10 s later.
        Returns a line for each replica that needed the kill (procstop.stop), so the
        caller can fail on it: after its try statement when this runs in a finally."""
        named = [(f"replica {i}", p) for i, p in enumerate(self.procs) if p is not None]
        return procstop.stop(named, 10)

    def wait_converged(self, timeout: float = 10.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            infos = [self.info(i) for i in range(self.n)]
            if all(x is not None for x in infos) and len({x.commit_index for x in infos}) == 1:
                time.sleep(0.3)  # log flush interval
                return
            time.sleep(0.02)
        infos = [self.info(i) for i in range(self.n)]
        state = [None if x is None else (x.role, x.commit_index, x.snapshot_index) for x in infos]
        raise AssertionError(
            f"replicas did not converge: (role, commit, snapshot) {state}\n{self.diagnose()}"
        )

    def diagnose(self) -> str:
        """Each replica's exit status (None = running) and the end of its stderr."""
        out = []
        for i in range(self.n):
            p = self.procs[i]
            rc = "stopped by the test" if p is None else p.poll()
            f = self.root / f"r{i}" / "stderr.log"
            tail = f.read_text(errors="replace").splitlines()[-4:] if f.exists() else []
            out.append(f"r{i}: exit {rc}; stderr tail {tail}")
            # The same Info over a new channel: answers here and not above means the
            # test's own channel is the one not reconnecting (backoff), not the replica.
            # Its own subchannel pool: by default gRPC shares subchannels between
            # channels with the same target and arguments, backoff state included.
            try:
                with grpc.insecure_channel(self.addrs[i], FRESH) as ch:
                    x = rpc.ExchangeStub(ch).Info(pb.InfoRequest(), timeout=2.0)
                out.append(
                    f"r{i}: new channel: {x.role} commit {x.commit_index} snapshot_index "
                    f"{x.snapshot_index} snapshots_taken {x.snapshots_taken} "
                    f"snapshots_installed {x.snapshots_installed}"
                )
            except grpc.RpcError as e:
                out.append(f"r{i}: new channel: {e.code().name}")
        return "\n".join(out)

    def logs(self, name: str) -> list[bytes]:
        return [(self.root / f"r{i}" / name).read_bytes() for i in range(self.n)]

    def committed_logs_agree(self, timeout: float = 10.0) -> None:
        """Live replicas agree byte for byte on every log record all of them applied.

        Once commit indexes agree, the records every replica has applied (the least
        Info.messages and Info.events among them) must be on disk in each replica's
        input.bin and events.bin, identical across replicas. A replica that applied
        more may hold more. A server flushes its logs every 200 ms from a sleeping
        loop, so a file may trail what its replica applied: that is waited for, up to
        `timeout`, and a stuck flush fails as such, never as a divergence. Any
        difference inside the common applied range is a divergence of the replicated
        log and fails naming the first differing record. Info.messages and
        Info.events count records from the first, so this holds only while no
        replica has compacted its logs (no snapshot installed or taken); use it in
        tests that take none."""
        end = time.time() + timeout
        while True:
            infos = [self.info(i) for i in range(self.n)]
            if all(x is not None for x in infos) and len({x.commit_index for x in infos}) == 1:
                break
            if time.time() > end:
                st = [None if x is None else x.commit_index for x in infos]
                raise AssertionError(f"commit indexes never agreed: {st}\n{self.explain()}")
            time.sleep(0.02)
        for name, field in (("input.bin", "messages"), ("events.bin", "events")):
            applied = [getattr(x, field) for x in infos]
            common = min(applied)
            n = common * RECORD
            paths = [self.root / f"r{i}" / name for i in range(self.n)]
            while True:
                on_disk = [p.stat().st_size // RECORD if p.exists() else 0 for p in paths]
                if min(on_disk) >= common:
                    break
                if time.time() > end:
                    st = [
                        f"r{i}: {d} on disk of {a} applied"
                        for i, (d, a) in enumerate(zip(on_disk, applied, strict=True))
                    ]
                    raise AssertionError(f"{name} flush stuck: {st}\n{self.explain()}")
                time.sleep(0.02)
            heads = [b[:n] for b in self.logs(name)]
            if len(set(heads)) == 1:
                continue
            off = next(
                o for o in range(0, n, RECORD) if len({h[o : o + RECORD] for h in heads}) != 1
            )
            recs = [f"r{i}: {h[off : off + RECORD].hex()}" for i, h in enumerate(heads)]
            raise AssertionError(
                f"{name} DIVERGES at record {off // RECORD} of {common} applied by all "
                f"(applied {applied}, on disk {on_disk}):\n"
                + "\n".join(recs)
                + "\n"
                + self.explain()
            )

    def explain(self, commits: list[int] | None = None, n: int = 6) -> str:
        """What a log-compare failure needs to be read from CI output alone: each
        replica's commit index (`commits`, read before a stop, else asked live), its
        input/event record counts and the last `n` raft.log entries (index, term,
        payload head), then raft.log classified against the least commit index:
        identical, a tail only some replicas hold, a CONFLICT past it (legal: an
        uncommitted entry a later leader replaced) or a CONFLICT at or below it
        (UNSAFE), and input.bin/events.bin as same, prefix or diverging."""
        if commits is None:
            infos = [self.info(i) for i in range(self.n)]
            commits = [None if x is None else x.commit_index for x in infos]
        out = [f"commit indexes {commits}"]
        logs = []
        for i in range(self.n):
            d = self.root / f"r{i}"
            sizes = [
                (d / f).stat().st_size // RECORD if (d / f).exists() else None
                for f in ("input.bin", "events.bin")
            ]
            base, e = raft_entries(d / "raft.log") if (d / "raft.log").exists() else (0, [])
            logs.append((base, e))
            last = [
                f"({base + j + 1}, t{t}, {pl[:24].hex() or 'no-op'})"
                for j, (t, pl) in list(enumerate(e))[-n:]
            ]
            out.append(
                f"r{i}: input {sizes[0]} events {sizes[1]} records; raft.log base {base} "
                f"last {base + len(e)}: " + " ".join(last)
            )
        lo, kind, _, _ = classify_raft_logs(logs, commits)
        out.append(f"raft.log from index {lo}: {kind}")
        for i in range(self.n):
            err = self.root / f"r{i}" / "stderr.log"
            lines = err.read_text(errors="replace").splitlines()[-5:] if err.exists() else []
            out += [f"r{i} stderr: {x}" for x in lines]
        for k, name in enumerate(("input.bin", "events.bin")):
            out.append(f"{name}: " + self._segments_agree(name, k))
        return "\n".join(out)

    def _segments_agree(self, name: str, which: int) -> str:
        """input.bin (which=0) or events.bin (1) across replicas, each placed at its
        logs.base (a replica that installed a leader's image starts a new segment
        there): same, a difference in record counts only, or DIVERGES at the first
        absolute record where two replicas holding it differ."""
        segs = []
        for i in range(self.n):
            d = self.root / f"r{i}"
            b = (d / name).read_bytes() if (d / name).exists() else b""
            segs.append((log_base(d)[which], b[: len(b) // RECORD * RECORD]))
        top = max(base + len(b) // RECORD for base, b in segs)
        for r in range(min(base for base, _ in segs), top):
            held = {
                b[(r - base) * RECORD : (r - base + 1) * RECORD]
                for base, b in segs
                if base <= r < base + len(b) // RECORD
            }
            if len(held) > 1:
                return f"DIVERGES at record {r}"
        spans = [(base, base + len(b) // RECORD) for base, b in segs]
        if len(set(spans)) == 1:
            return "same"
        if max(b for b, _ in spans) >= min(e for _, e in spans):
            return f"no record all replicas hold; [base, end) records per replica {spans}"
        return f"agree where they overlap; [base, end) records per replica {spans}"

    def committed_raft_logs_agree(self, commits: list[int]) -> None:
        """No replica's raft.log contradicts a committed entry (`commits`: commit
        indexes read from the replicas before they were stopped). Past a replica's own
        commit index its log may differ: an entry only some replicas hold, or a stale
        entry a later leader replaced elsewhere, is legal Raft until it is truncated.
        See classify_raft_logs for the rule."""
        logs = [raft_entries(self.root / f"r{i}" / "raft.log") for i in range(self.n)]
        _, kind, at, unsafe = classify_raft_logs(logs, commits)
        if not unsafe:
            return

        def tails(at: int) -> str:
            out = []
            for i, (base, e) in enumerate(logs):
                lo = max(at - 2, base + 1)
                rows = [
                    f"({x}, term {e[x - base - 1][0]}, {e[x - base - 1][1][:24].hex()})"
                    for x in range(lo, min(base + len(e), at + 3) + 1)
                ]
                out.append(f"r{i} (base {base}, last {base + len(e)}): " + " ".join(rows))
            return "\n".join(out)

        raise AssertionError(
            f"raft.log {kind} (commits {commits}):\n" + tails(at) + "\n" + self.explain(commits)
        )


def _crc32c_table() -> list[int]:
    t = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        t.append(c)
    return t


_CRC32C = _crc32c_table()


def crc32c(data: bytes, crc: int = 0) -> int:
    """CRC32C (Castagnoli), chained like raft::crc32c in src/raft/raft_log.h."""
    crc ^= 0xFFFFFFFF
    for b in data:
        crc = _CRC32C[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def raft_record(term: int, payload: bytes) -> bytes:
    """One raft.log record as raft::append_entry writes it."""
    head = struct.pack("<QI", term, len(payload))
    return head + struct.pack("<I", crc32c(payload, crc32c(head))) + payload


# --raft-files (server/replica.h): v2 the default since 2026-12-24, v1 behind the flag.
V1_FILES = ["--raft-files", "v1"]
V2_FILES = ["--raft-files", "v2"]
# Both stores: v1 by its flag, v2 as the default (no flag), so these tests also run
# whatever the default is.
FILES = pytest.mark.parametrize(
    "files", [pytest.param(V1_FILES, id="v1"), pytest.param([], id="v2-default")]
)


def on_v2(files: list[str]) -> bool:
    """A FILES case runs the v2 store: every case but an explicit --raft-files v1."""
    return files != V1_FILES


LOG_MAGIC = b"EXRLOG02"  # raft.log v2 (raft/raft_log.h): a 4096-byte header, then records
LOG_HEADER = 4096
META_MAGIC = b"EXRMETA2"  # raft.meta v2 (raft/raft_meta.h): two 4096-byte slots
META_SLOT = 4096


def raft_log_v2(
    base: int, base_term: int, entries: list[tuple[int, bytes]], room: int = 0
) -> bytes:
    """A raft.log v2 file as raft::write_log_file writes it: the header (magic, 16, the
    v1-kind checksum inverted, version 2, base index and term, CRC32C of those 36
    bytes, zeros to 4096), the records, then `room` zero bytes."""
    h = bytearray(LOG_HEADER)
    h[0:8] = LOG_MAGIC
    h[8:12] = struct.pack("<I", 16)
    h[16:36] = struct.pack("<IQQ", 2, base, base_term)
    v1 = crc32c(bytes(h[16:32]), crc32c(bytes(h[0:12])))
    h[12:16] = struct.pack("<I", v1 ^ 0xFFFFFFFF)
    h[36:40] = struct.pack("<I", crc32c(bytes(h[0:36])))
    return bytes(h) + b"".join(raft_record(t, p) for t, p in entries) + bytes(room)


def raft_log_v1(base: int, base_term: int, entries: list[tuple[int, bytes]]) -> bytes:
    """A raft.log v1 file as builds before v2 wrote it: a base record of term 0 (index,
    term) first when base > 0, then the records."""
    head = raft_record(0, struct.pack("<QQ", base, base_term)) if base else b""
    return head + b"".join(raft_record(t, p) for t, p in entries)


def raft_log_scan(path: Path) -> tuple[int, list[tuple[int, bytes]], int]:
    """raft.log as (base index, [(term, payload)], data end), read the way
    raft::read_log reads it, both versions. v2: the header, then records from byte
    4096 until a 16-byte record header of zeros (the end of the data) or a bad record.
    v1: records from byte 0, the first one of term 0 and 16 bytes the base header.
    Records are term u64, len u32, crc32c u32, payload; reading stops at a short
    record or a bad checksum (the server drops a torn tail and refuses a corrupt
    middle). Entry j has index base + j + 1."""
    b = path.read_bytes()
    v2 = b[:8] == LOG_MAGIC
    out, o = [], LOG_HEADER if v2 else 0
    while o + 16 <= len(b):
        term, n, crc = struct.unpack_from("<QII", b, o)
        if v2 and (term, n, crc) == (0, 0, 0):
            break
        if o + 16 + n > len(b) or (v2 and term == 0):
            break
        payload = b[o + 16 : o + 16 + n]
        if crc != crc32c(payload, crc32c(b[o : o + 12])):
            break
        out.append((term, payload))
        o += 16 + n
    if v2:
        return struct.unpack_from("<Q", b, 20)[0], out, o
    base = 0
    if out and out[0][0] == 0 and len(out[0][1]) == 16:
        base = struct.unpack_from("<Q", out[0][1])[0]
        out = out[1:]
    return base, out, o


def raft_entries(path: Path) -> tuple[int, list[tuple[int, bytes]]]:
    """raft.log as (base index, [(term, payload)]): raft_log_scan without the data end."""
    base, out, _ = raft_log_scan(path)
    return base, out


def raft_meta(path: Path) -> tuple[int, int]:
    """raft.meta as (term, votedFor + 1): v2, the valid slot with the highest seq
    (magic, version 2, seq, term, voted, crc32c over the 32 bytes before it); v1,
    term u64 | voted u32."""
    b = path.read_bytes()
    if len(b) != 2 * META_SLOT:
        return struct.unpack_from("<QI", b) if len(b) >= 12 else (0, 0)
    best = None
    for at in (0, META_SLOT):
        s = b[at : at + 36]
        if s[:8] != META_MAGIC or struct.unpack_from("<I", s, 32)[0] != crc32c(s[:32]):
            continue
        version, seq, term, voted = struct.unpack_from("<IQQI", s, 8)
        if version == 2 and (best is None or seq > best[0]):
            best = (seq, term, voted)
    assert best is not None, f"{path}: neither slot is valid"
    return best[1], best[2]


def to_v1(d: Path) -> None:
    """Rewrites a stopped replica's raft.log and raft.meta in the v1 formats, holding
    the same state: what an old build would have left in the directory."""
    base, entries = raft_entries(d / "raft.log")
    base_term = struct.unpack_from("<Q", (d / "raft.log").read_bytes(), 28)[0]
    (d / "raft.log").write_bytes(raft_log_v1(base, base_term, entries))
    term, voted = raft_meta(d / "raft.meta")
    (d / "raft.meta").write_bytes(struct.pack("<QI", term, voted))


def snapshot_file_index(path: Path) -> int:
    """raft.snap's index (magic | index | term | len, u64 each; raft/raft_log.h), 0
    when there is none."""
    if not path.exists():
        return 0
    magic, index = struct.unpack_from("<QQ", path.read_bytes())
    assert magic == 0x31504E5354464152, path  # "RAFTSNP1"
    return index


def test_snapshot_file_index_reads_the_header(tmp_path):
    p = tmp_path / "raft.snap"
    assert snapshot_file_index(p) == 0
    p.write_bytes(struct.pack("<QQQQI", 0x31504E5354464152, 493, 5, 0, 0))
    assert snapshot_file_index(p) == 493


def classify_raft_logs(
    logs: list[tuple[int, list[tuple[int, bytes]]]], commits: list[int | None]
) -> tuple[int, str, int, bool]:
    """Classify replicas' raft logs against each replica's own commit index.

    At each index, the replicas whose commit index reaches it have committed it. It is
    UNSAFE if one of them does not hold it, if they hold different entries, or if
    fewer than a majority hold the committed entry. A difference at an index some
    replica holds but has not committed is legal Raft (a stale entry a later leader
    replaced, which is truncated when that replica catches up). Returns (first index
    compared, label, index the label is about, unsafe). A commit of None is unknown
    and counts as 0. Indexes at or below the highest base (compacted on some replica)
    are not compared."""
    lo = max(b for b, _ in logs) + 1
    ends = [b + len(e) for b, e in logs]
    known = [c for c in commits if c is not None]
    top = max(ends + known)
    need = len(logs) // 2 + 1
    legal = None
    for idx in range(lo, top + 1):
        held = {i: e[idx - b - 1] for i, (b, e) in enumerate(logs) if b < idx <= b + len(e)}
        com = [i for i, c in enumerate(commits) if c is not None and c >= idx]
        for i in com:
            if i not in held:
                return (
                    lo,
                    f"r{i} lacks committed entry {idx} (its commit {commits[i]}, its log ends "
                    f"at {ends[i]}): UNSAFE (committed entry lost)",
                    idx,
                    True,
                )
        who = ", ".join(f"r{i} t{held[i][0]}" for i in sorted(held))
        if len({held[i] for i in com}) > 1:
            return (
                lo,
                f"DIVERGES at committed index {idx}: replicas that committed it hold "
                f"different entries ({who}): UNSAFE",
                idx,
                True,
            )
        names = ", ".join(f"r{i}" for i in com)
        if com:
            v = held[com[0]]
            have = sum(held.get(i) == v for i in range(len(logs)))
            if have < need:
                return (
                    lo,
                    f"DIVERGES at committed index {idx}: committed by "
                    f"{names} but held by {have} of {len(logs)}: UNSAFE",
                    idx,
                    True,
                )
        if legal is None and len(set(held.values())) > 1:
            by = names or "no replica"
            legal = (
                idx,
                f"CONFLICT at index {idx} ({who}), committed by {by}; the differing "
                "entries are uncommitted on their replicas: legal",
            )
    if legal:
        return lo, legal[1], legal[0], False
    hi = min(ends)
    if hi == max(ends):
        return lo, "identical", hi, False
    return lo, f"tail only some hold (past index {hi})", hi, False


def submit(stub, k: int, timeout: float = 1.0):
    return stub.Submit(
        pb.OrderRequest(kind=0, side=k % 2, symbol=k % 2, order_id=k, account=1, price=100, qty=1),
        timeout=timeout,
    ).events


ACCEPTED, REJECTED, CANCELLED = 0, 1, 3  # EventType
UNKNOWN_ORDER, DUPLICATE_ORDER = 1, 2  # RejectReason


def not_leader_hint(e: grpc.RpcError) -> str | None:
    """The leader hint of a follower's not-leader answer ("" if it knows none), or
    None if the error is not one. The server attaches `leader` to every not-leader
    UNAVAILABLE, so a request answered that way was almost always not entered. An
    UNAVAILABLE without it is the transport: refused before sending (safe), or
    dropped mid-request, when the request may have been applied. A client cannot
    tell those two apart, so it must treat both as maybe applied.

    Residual, not handled: a former leader that proposed the request, fell far
    behind and then installed a snapshot past the proposal's index answers
    not-leader with a hint (replica.h, the pending proposals at or below the
    image), though a new leader may have committed and applied the entry. A
    retry would then see DuplicateOrder or UnknownOrder and fail the test. It
    needs a leader to lose its seat and a whole snapshot interval while one
    request waits, so it is not modelled. (An entry a new leader commits that
    reaches the old leader as a log entry answers applied, so that path is
    fine.)"""
    if e.code() != grpc.StatusCode.UNAVAILABLE:
        return None
    md = dict(e.trailing_metadata() or ())
    return md.get("leader")


def submit_following_leader(
    c: Cluster, k: int, timeout: float = 5.0, trace: list | None = None, start: int = 0
):
    """What a client does: try replicas, follow the leader hint, until one answers.

    A Submit that timed out, or whose connection failed, may still have been
    applied. The retry reuses the id, so if the first attempt landed the retry is
    Rejected(DuplicateOrder): these orders never cross, so the first attempt's order
    is resting and its Accepted stands. The retry is then reported as accepted
    (events None), and the input log holds the id twice: count Accepted events, not
    input records, when checking for doubles.
    `trace` collects (replica, status, seconds) per failed attempt for the assertion
    message. `start` is the replica tried first; a test that has stopped a replica
    starts at the leader, or every call waits out the stopped one first."""
    end = time.time() + timeout
    i, maybe_applied = start, False
    while time.time() < end:
        t = time.time()
        try:
            ev = submit(c.stubs[i], k)
        except grpc.RpcError as e:
            if trace is not None:
                trace.append((i, e.code().name, round(time.time() - t, 3)))
            hint = not_leader_hint(e)
            if hint is None:  # timed out, or the connection failed: it may have landed
                maybe_applied = True
            i = (
                c.addrs.index(hint)
                if hint in c.addrs and c.addrs.index(hint) != i
                else (i + 1) % c.n
            )
            time.sleep(0.005)
            continue
        if maybe_applied and ev[0].type == REJECTED and ev[0].aux == DUPLICATE_ORDER:
            return i, None
        return i, ev
    raise AssertionError(f"no replica accepted order {k} within {timeout}s: {trace}")


def accepted_counts(events: bytes, event_type: int = ACCEPTED) -> dict[int, int]:
    """Events of one type (Accepted by default) per order id in an events.bin
    (48-byte Event records)."""
    n: dict[int, int] = {}
    for o in range(0, len(events), 48):
        if events[o] == event_type:
            k = int.from_bytes(events[o + 16 : o + 24], "little")
            n[k] = n.get(k, 0) + 1
    return n


def call_following_leader(c: Cluster, req, timeout: float = 5.0):
    """A cancel sent to whichever replica leads, retried only on UNAVAILABLE.

    A not-leader answer means the cancel was not entered, so the retry is safe. A
    connection failure may have applied it; the retry is then Rejected(UnknownOrder)
    and this returns None, and the caller checks the event log for exactly one
    Cancelled. DEADLINE_EXCEEDED is raised, not retried: a cancel that timed out may
    have applied, and the test would rather fail on a failover slower than the 1 s
    deadline than guess. Waiting out the first election (c.leader()) before the
    cancels keeps that to a real stall."""
    end = time.time() + timeout
    i, maybe_applied = c.leader(), False
    while True:
        try:
            ev = c.stubs[i].Submit(req, timeout=1.0).events
        except grpc.RpcError as e:
            hint = not_leader_hint(e)
            if e.code() != grpc.StatusCode.UNAVAILABLE or time.time() > end:
                raise
            if hint is None:
                maybe_applied = True
            i = c.addrs.index(hint) if hint in c.addrs else (i + 1) % c.n
            time.sleep(0.005)
            continue
        if maybe_applied and ev[0].type == REJECTED and ev[0].aux == UNKNOWN_ORDER:
            return None
        return ev


@FILE_ONLY
def test_the_committed_log_check_finds_a_divergence(tmp_path):
    """committed_logs_agree is the safety check on live replicas: one byte changed in
    one replica's applied range must fail it, naming the record."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        c.committed_logs_agree()
        f = tmp_path / "r1" / "input.bin"
        with f.open("r+b") as fh:  # flip a byte of record 3
            fh.seek(3 * RECORD + 9)
            b = fh.read(1)
            fh.seek(3 * RECORD + 9)
            fh.write(bytes([b[0] ^ 0xFF]))
        with pytest.raises(AssertionError, match="input.bin DIVERGES at record 3") as ei:
            c.committed_logs_agree()
        assert "input.bin: DIVERGES at record 3" in str(ei.value)  # the explain() part
        assert "raft.log from index 1: identical" in str(ei.value)
    finally:
        killed = c.stop()
    assert not killed, killed


def test_the_committed_log_check_waits_for_a_trailing_file(tmp_path):
    """A replica's log file that trails what it applied (not yet flushed) is waited
    for, not reported: here one file is cut back two records and restored 0.5 s later."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        c.committed_logs_agree()
        f = tmp_path / "r2" / "input.bin"
        full = f.read_bytes()
        f.write_bytes(full[: len(full) - 2 * RECORD])
        # left trailing, it fails as a stuck flush naming the counts, not as a divergence
        with pytest.raises(AssertionError, match=r"input\.bin flush stuck: .*r2: \d+ on disk"):
            c.committed_logs_agree(timeout=0.3)

        def restore() -> None:
            time.sleep(0.5)
            f.write_bytes(full)

        t = threading.Thread(target=restore)
        t.start()
        t0 = time.time()
        c.committed_logs_agree()
        t.join()
        assert time.time() - t0 >= 0.4  # it did wait
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_the_committed_raft_log_check_allows_only_an_uncommitted_tail(tmp_path):
    """An entry past the commit index on one replica passes; one byte changed in a
    committed entry fails, naming its index."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        c.committed_raft_logs_agree(commits)
        # The live logs need not be identical: replicas stop one by one, and the two
        # left after the leader stops may elect one of them, whose no-op past these
        # commit indexes is legal (a flake under load, 2026-12-10). The cases below
        # are built by hand, so start them from the common committed prefix.
        lo = min(commits)
        for i in range(3):
            g = tmp_path / f"r{i}" / "raft.log"
            base, e = raft_entries(g)
            assert base == 0 and len(e) >= lo, (i, base, len(e), lo)
            g.write_bytes(b"".join(raft_record(t, p) for t, p in e[:lo]))
        commits = [lo] * 3
        assert ": identical\n" in c.explain(commits)
        f = tmp_path / "r1" / "raft.log"
        with f.open("ab") as out:  # an uncommitted no-op of a later term
            out.write(raft_record(99, b""))
        c.committed_raft_logs_agree(commits)
        assert ": tail only some hold" in c.explain(commits)
        with (tmp_path / "r0" / "raft.log").open("ab") as out:  # another, same index
            out.write(raft_record(98, b""))
        c.committed_raft_logs_agree(commits)
        assert "committed by no replica; the differing entries are uncommitted" in c.explain(
            commits
        )
        base, e = raft_entries(f)
        assert base == 0  # no snapshot in this test
        good = f.read_bytes()
        # a committed entry rewritten with a valid checksum: a divergence
        t4, p4 = e[3]
        e[3] = (t4, p4[:5] + bytes([p4[5] ^ 0x01]) + p4[6:])
        f.write_bytes(b"".join(raft_record(t, p) for t, p in e))
        with pytest.raises(AssertionError, match="raft.log DIVERGES at committed index 4: ") as ei:
            c.committed_raft_logs_agree(commits)
        assert "replicas that committed it hold different entries" in str(ei.value)
        assert "UNSAFE" in str(ei.value)
        # the same byte flipped in place fails its checksum: the reader stops there, as
        # the server's does, and the committed entries after it are missing
        b = bytearray(good)
        b[sum(16 + len(p) for _, p in e[:3]) + 16 + 5] ^= 0x01
        f.write_bytes(bytes(b))
        with pytest.raises(AssertionError, match="raft.log r1 lacks committed entry 4 "):
            c.committed_raft_logs_agree(commits)
    finally:
        killed = c.stop()
    assert not killed, killed


def _entries(n: int) -> list[tuple[int, bytes]]:
    return [(1, b"e%02d" % i) for i in range(1, n + 1)]


_E = _entries(12)

# (case, [(base, entries)] per replica, commits, unsafe, text the label must contain)
RAFT_CASES = [
    ("identical", [(0, _E[:10])] * 3, [10, 10, 10], False, "identical"),
    (
        "a tail only one holds",
        [(0, _E[:10]), (0, _E[:11]), (0, _E[:10])],
        [10, 10, 10],
        False,
        "tail only some hold (past index 10)",
    ),
    (
        "a conflict past every commit",
        [(0, _E[:10] + [(2, b"A")]), (0, _E[:10] + [(3, b"B")]), (0, _E[:10])],
        [10, 10, 10],
        False,
        "CONFLICT at index 11 (r0 t2, r1 t3), committed by no replica",
    ),
    (
        "a conflict at the commit index",
        [(0, _E[:10]), (0, _E[:9] + [(1, b"zz")]), (0, _E[:10])],
        [10, 10, 10],
        True,
        "DIVERGES at committed index 10: replicas that committed it",
    ),
    (
        "two replicas committed an index and differ while the third lags",
        [(0, _E[:10] + [(2, b"X")]), (0, _E[:10] + [(2, b"Y")]), (0, _E[:10] + [(2, b"Z")])],
        [10, 11, 11],
        True,
        "DIVERGES at committed index 11: replicas that committed it",
    ),
    (
        "a stale entry on a replica that has not committed its index",
        [(0, _E[:10] + [(1, b"old")]), (0, _E[:11]), (0, _E[:11])],
        [10, 11, 11],
        False,
        "committed by r1, r2; the differing entries are uncommitted on their replicas: legal",
    ),
    (
        "a committed entry held by a minority",
        [(0, _E[:10] + [(2, b"Y")]), (0, _E[:10] + [(3, b"Z")]), (0, _E[:10] + [(3, b"Z")])],
        [11, 10, 10],
        True,
        "DIVERGES at committed index 11: committed by r0 but held by 1 of 3",
    ),
    (
        "a log that ends below its own commit",
        [(0, _E[:10]), (0, _E[:7]), (0, _E[:10])],
        [5, 9, 9],
        True,
        "r1 lacks committed entry 8 (its commit 9, its log ends at 7)",
    ),
    (
        "a committed index past every log's end",
        [(0, _E[:10])] * 3,
        [12, 12, 12],
        True,
        "r0 lacks committed entry 11 (its commit 12, its log ends at 10)",
    ),
    (
        "a conflict at the first index compared",
        [(0, [(1, b"x")] + _E[1:10]), (0, _E[:10]), (0, _E[:10])],
        [10, 10, 10],
        True,
        "DIVERGES at committed index 1:",
    ),
    (
        "an unknown commit counts as none",
        [(0, _E[:10] + [(2, b"A")]), (0, _E[:11]), (0, _E[:11])],
        [None, 10, 10],
        False,
        "CONFLICT at index 11 (r0 t2, r1 t1, r2 t1), committed by no replica",
    ),
    ("a compacted replica", [(0, _E), (0, _E), (5, _E[5:])], [12, 12, 12], False, "identical"),
    (
        "a conflict after a compacted base",
        [(0, _E), (0, _E[:8] + [(1, b"bad")] + _E[9:]), (5, _E[5:])],
        [12, 12, 12],
        True,
        "DIVERGES at committed index 9",
    ),
]


@FILE_ONLY
@pytest.mark.parametrize(
    ("logs", "commits", "unsafe", "label"),
    [c[1:] for c in RAFT_CASES],
    ids=[c[0] for c in RAFT_CASES],
)
def test_raft_log_classification(tmp_path, logs, commits, unsafe, label):
    """Server-free: raft.log files written as the server writes them (with a base
    header after compaction), read back by raft_entries, labelled by explain() and
    judged by committed_raft_logs_agree against each replica's own commit index."""
    for i, (base, entries) in enumerate(logs):
        d = tmp_path / f"r{i}"
        d.mkdir()
        head = raft_record(0, struct.pack("<QQ", base, 1)) if base else b""
        (d / "raft.log").write_bytes(head + b"".join(raft_record(t, p) for t, p in entries))
    for i, (base, entries) in enumerate(logs):
        assert raft_entries(tmp_path / f"r{i}" / "raft.log") == (base, entries)
    c = Cluster(tmp_path)
    assert label in c.explain(commits)
    assert ("UNSAFE" in c.explain(commits)) == unsafe
    if unsafe:
        with pytest.raises(AssertionError, match="UNSAFE"):
            c.committed_raft_logs_agree(commits)
    else:
        c.committed_raft_logs_agree(commits)


def test_explain_places_each_log_segment_at_its_base(tmp_path):
    """Server-free: a replica that installed an image holds input/event segments that
    start at logs.base. explain() compares them at their absolute record numbers,
    so the shape of stress run 47633860218's iteration 62 (two suffix segments) is
    not a divergence, and a changed record inside the overlap is."""
    recs = [bytes([k]) * RECORD for k in range(1, 11)]

    def lay(spans: list[tuple[int, int, int]], flip: tuple[int, str, int] | None = None) -> str:
        """spans: per replica (input base, events base, end); flip: (replica, file, record)."""
        for i, (bi, be, end) in enumerate(spans):
            d = tmp_path / f"r{i}"
            d.mkdir(exist_ok=True)
            for name, base in (("input.bin", bi), ("events.bin", be)):
                seg = list(recs[base:end])
                if flip and flip[:2] == (i, name):
                    seg[flip[2] - base] = b"\xff" * RECORD
                (d / name).write_bytes(b"".join(seg))
            if bi or be:
                (d / "logs.base").write_bytes(struct.pack("<QQ", bi, be))
            elif (d / "logs.base").exists():
                (d / "logs.base").unlink()
        return Cluster(tmp_path).explain([0, 0, 0])

    full = (0, 0, 10)
    assert "input.bin: same" in lay([full] * 3)
    out = lay([full, (8, 8, 10), (2, 2, 10)])
    assert "input.bin: agree where they overlap" in out and "DIVERGES" not in out
    assert "events.bin: DIVERGES at record 5" in lay(
        [full, (8, 8, 10), (2, 2, 10)], flip=(2, "events.bin", 5)
    )
    # each file is placed at its own base: input at logs.base[0], events at [1]
    out = lay([full, (8, 5, 10), full], flip=(1, "events.bin", 6))
    assert "events.bin: DIVERGES at record 6" in out and "input.bin: agree" in out
    # a replica one record behind (the flush race's shape) is no divergence
    out = lay([full, (0, 0, 9), full])
    assert "input.bin: agree where they overlap" in out and "DIVERGES" not in out
    # the last record is compared
    assert "input.bin: DIVERGES at record 9" in lay([full, full, full], flip=(2, "input.bin", 9))
    # segments with no record in common say so
    assert "input.bin: no record all replicas hold" in lay([(0, 0, 3), (5, 5, 10), full])
    # adjacent segments: one ends where the next begins, so no record is shared
    assert "input.bin: no record all replicas hold" in lay([(0, 0, 5), (5, 5, 10), full])


@FILE_ONLY
def test_raft_entries_stops_at_a_bad_checksum(tmp_path):
    """A full-length record whose checksum fails ends the log, as in raft::read_log."""
    f = tmp_path / "raft.log"
    good = b"".join(raft_record(t, p) for t, p in _E[:4])
    f.write_bytes(good + struct.pack("<QII", 2, 4, 0) + b"junk")
    assert raft_entries(f) == (0, _E[:4])
    bad = bytearray(good)
    bad[16 + 2] ^= 0x01  # a payload byte of the first entry
    f.write_bytes(bytes(bad))
    assert raft_entries(f) == (0, [])


@REPLICATION_PATHS
def test_replicated_shard_survives_leader_kill(tmp_path, path):
    c = Cluster(tmp_path, extra=path)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        follower = (leader + 1) % 3
        # A follower redirects. (A transport-level UNAVAILABLE while the channel is
        # still connecting carries no metadata; retry briefly until the venue answers.)
        hint = None
        end = time.time() + 3
        while hint is None and time.time() < end:
            with pytest.raises(grpc.RpcError) as ei:
                submit(c.stubs[follower], 1)
            assert ei.value.code() == grpc.StatusCode.UNAVAILABLE
            # '' = the follower has not heard from a leader yet: same as no hint
            hint = dict(ei.value.trailing_metadata()).get("leader") or None
            if hint is None:
                time.sleep(0.05)
        assert hint == c.addrs[leader]

        # Leadership can move on a loaded machine (CI); follow it, as a client would.
        acked = []
        for k in range(1, 201):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
            acked.append(k)
        c.wait_converged()
        c.committed_logs_agree()  # live replicas: compare what all have applied
        leader = c.leader()  # the replica to kill is whichever leads now

        c.kill(leader)
        t0 = time.time()
        trace: list = []
        new_leader, _ = submit_following_leader(c, 1001, trace=trace)
        first_ok = time.time() - t0
        acked.append(1001)
        assert new_leader != leader
        assert first_ok < 2.0, f"failover took {first_ok:.3f}s; failed attempts {trace}"
        for k in range(1002, 1200):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
            acked.append(k)

        c.start(leader)  # restart the killed replica: must catch up from its Raft log + leader
        for k2 in range(5000, 5100):
            submit_following_leader(c, k2)
            acked.append(k2)
        c.wait_converged()
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        inputs = c.logs("input.bin")
        events = c.logs("events.bin")
        assert len(set(inputs)) == 1, "input logs differ across replicas\n" + c.explain(commits)
        assert len(set(events)) == 1, "event logs differ across replicas\n" + c.explain(commits)
        ids = [
            int.from_bytes(inputs[0][o + 8 : o + 16], "little")
            for o in range(0, len(inputs[0]), 48)
        ]
        assert set(acked) <= set(ids), "an acknowledged order is missing from the log"
        accepted = accepted_counts(events[0])
        assert all(accepted.get(k) == 1 for k in acked), "an order missing or applied twice"
        assert max(accepted.values()) == 1
        if REPLAY.is_file():
            out = tmp_path / "re.bin"
            subprocess.run(
                [
                    str(REPLAY),
                    str(tmp_path / "r0" / "input.bin"),
                    "--symbols",
                    "2",
                    "--out",
                    str(out),
                ],
                check=True,
                capture_output=True,
            )
            assert out.read_bytes() == events[0]
    finally:
        killed = c.stop()
    assert not killed, killed


def test_restarted_follower_does_not_bump_the_term(tmp_path):
    """Pre-vote: a follower that comes back after a crash times out before it hears
    the leader (its gRPC channels are still connecting), but it may only campaign
    after a quorum grants it a pre-vote, which the leader's live followers refuse.
    So the leader keeps its term and its seat."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 51):
            submit(c.stubs[leader], k)
        c.wait_converged()
        term = c.answer(leader).term
        for round_ in range(3):
            follower = (leader + 1 + round_ % 2) % 3
            c.kill(follower)
            time.sleep(0.3)  # 60 ticks: the follower would have timed out several times
            c.start(follower)
            for k in range(100 * (round_ + 1), 100 * (round_ + 1) + 20):
                _, ev = submit_following_leader(c, k)
                assert ev is None or ev[0].type == ACCEPTED, ev
            c.wait_converged()
            infos = answered(c)
            seen = [(x.role, x.term) for x in infos]
            assert c.leader() == leader, f"restart {round_} moved the leader from {leader}: {seen}"
            assert {x.term for x in infos} == {term}, (
                f"restart {round_} bumped the term: {[x.term for x in infos]} vs {term}"
            )
    finally:
        killed = c.stop()
    assert not killed, killed


def test_a_replica_restarted_alone_still_knows_its_term(tmp_path):
    """The term and the vote are stored before anything leaves the node. A replica
    killed and restarted with no peer up cannot learn the term from anyone, and
    with pre-vote it cannot raise it alone, so the term it reports is the one it
    stored. A replica that forgot it could vote a second time in the same term."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.kill(c.leader())  # a second election, so the term is not the first one
        leader = c.leader()
        submit(c.stubs[leader], 1, timeout=5.0)
        term = c.answer(leader).term
        assert term >= 2, term
        follower = next(i for i in range(3) if c.procs[i] is not None and i != leader)
        end = time.time() + 5
        while (x := c.info(follower)) is None or x.term != term:
            assert time.time() < end, f"the follower never reached term {term}: {x}"
            time.sleep(0.01)
        c.kill(leader)
        c.kill(follower)
        c.start(follower)  # alone: one of three
        end = time.time() + 5
        while (x := c.info(follower)) is None:
            assert time.time() < end, f"replica {follower} did not come back\n{c.diagnose()}"
            time.sleep(0.01)
        assert x.term == term, f"restarted alone at term {x.term}, stored {term}"
        time.sleep(0.5)  # several election timeouts with nobody to grant a pre-vote
        x = c.answer(follower)
        assert x.term == term and x.role != "leader", x
    finally:
        killed = c.stop()
    assert not killed, killed


RAFT_HOLD_MS = 5000  # --test-delay-before-raft-start-ms below


def test_info_reports_the_stored_term_before_the_raft_host_starts(tmp_path):
    """exchange_server answers gRPC before its Raft host starts, and the loop refreshes
    what Info reports only at the end of each pass (issue 214). A restarted replica
    held in that window (--test-delay-before-raft-start-ms) must report the term and
    role it restored, not zeros, and as commit index the snapshot index it restored
    (Node's commit index after load): an Info read there made
    test_a_replica_restarted_alone_still_knows_its_term flaky. The answer counts only
    if, after it came, the replica's Raft TCP port still refuses connections (the
    listener binds in host->start()) and its stderr shows the hold still running."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "20"])
    for i in range(3):
        c.start(i)
    try:
        c.kill(c.leader())  # a second election, so the term is not the first one
        leader = c.leader()
        for k in range(1, 31):  # past --snapshot-every, so the restart restores a snapshot
            submit(c.stubs[leader], k, timeout=5.0)
        term = c.answer(leader).term
        assert term >= 2, term
        follower = next(i for i in range(3) if c.procs[i] is not None and i != leader)
        end = time.time() + 5
        while (x := c.info(follower)) is None or x.term != term or x.snapshot_index == 0:
            assert time.time() < end, f"the follower never reached term {term} with a snapshot: {x}"
            time.sleep(0.01)
        c.kill(leader)
        c.kill(follower)
        err = tmp_path / f"r{follower}" / "stderr.log"
        before = err.read_text(errors="replace").count("Raft host starting")
        c.extra = [*c.extra, "--test-delay-before-raft-start-ms", str(RAFT_HOLD_MS)]
        c.start(follower)
        x = c.answer(follower, timeout=RAFT_HOLD_MS / 1000)
        with pytest.raises(ConnectionRefusedError):  # host->start() has not run
            socket.create_connection(("127.0.0.1", c.tcp_ports[follower]), timeout=1).close()
        text = err.read_text(errors="replace")
        assert text.count(f"{RAFT_HOLD_MS} ms before the Raft host starts") >= 1, text[-2000:]
        assert text.count("Raft host starting") == before, (
            f"Info answered only after the hold ended: not the window under test\n{c.diagnose()}"
        )
        assert x.term == term, f"Info before the Raft host started: term {x.term}, stored {term}"
        assert x.role == "follower", x.role
        assert x.snapshot_index > 0 and x.commit_index == x.snapshot_index, (
            f"Info before the Raft host started: commit {x.commit_index}, "
            f"restored snapshot {x.snapshot_index}"
        )
        end = time.time() + RAFT_HOLD_MS / 1000 + 10
        while err.read_text(errors="replace").count("Raft host starting") == before:
            assert time.time() < end, f"the hold never ended\n{c.diagnose()}"
            time.sleep(0.05)
        x = c.answer(follower)
        assert x.term == term and x.role != "leader", x
    finally:
        killed = c.stop()
    assert not killed, killed


def test_the_raft_start_hold_is_off_unless_a_test_sets_it():
    """--test-delay-before-raft-start-ms is test only: it defaults to 0 (no hold), is
    left out of usage(), needs --replicas, and only the test above sets it."""
    main = (REPO / "src/server/server_main.cpp").read_text()
    assert "int test_delay_before_raft_start_ms = 0;" in main
    assert "if (host && a.test_delay_before_raft_start_ms > 0) {" in main
    # the hold runs before the host starts: the window the test above reads Info in
    assert main.index("if (host && a.test_delay_before_raft_start_ms > 0) {") < main.index(
        "  if (host) host->start();"
    )
    assert "(a.test_delay_before_raft_start_ms > 0 && !a.replicated())" in main
    usage = main[main.index("[[noreturn]] void usage()") :]
    usage = usage[: usage.index("\n}\n")]
    assert "test-delay-before-raft-start" not in usage, "the test-only hold is in usage()"
    users = subprocess.run(
        ["git", "grep", "-l", "test-delay-before-raft-start-ms"],
        cwd=REPO,
        capture_output=True,
        text=True,
    ).stdout.split()
    assert sorted(users) == ["src/server/server_main.cpp", "tools/tests/test_replication.py"], users
    unreplicated = subprocess.run(
        [str(SERVER), "--port", "1", "--test-delay-before-raft-start-ms", "10"],
        capture_output=True,
        timeout=10,
    )
    assert unreplicated.returncode != 0 and b"usage" in unreplicated.stderr


@FILE_ONLY
@FILES
def test_torn_raft_log_tail_survives_two_restarts(tmp_path, files):
    """A crash mid-append leaves a torn last record in raft.log (v2: inside the written
    zeros past the data). Recovery must drop it and cut it off the file (v2: zero its
    bytes) before the next append; appending behind it loses everything written after
    the first restart when the replica restarts again."""
    c = Cluster(tmp_path, extra=files)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 41):
            submit_following_leader(c, k)
        c.wait_converged()
        follower = (c.leader() + 1) % 3
        c.kill(follower)
        log = tmp_path / f"r{follower}" / "raft.log"
        torn = (99).to_bytes(8, "little") + (64).to_bytes(4, "little") + b"torn!"
        if on_v2(files):  # v2: in the zeros at the data end, 64 bytes promised and 5 there
            _, _, end = raft_log_scan(log)
            with log.open("r+b") as f:
                f.seek(end)
                f.write(torn)
        else:  # v1: a record header promising 64 bytes, then 5
            with log.open("ab") as f:
                f.write(torn)
        c.start(follower)  # restart 1: drops the torn tail (v1 truncates, v2 zeroes)
        for k in range(100, 140):
            submit_following_leader(c, k)
        c.wait_converged()
        c.kill(follower)
        c.start(follower)  # restart 2: must read back everything appended after restart 1
        for k in range(200, 220):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        assert len(set(c.logs("input.bin"))) == 1, "input logs differ\n" + c.explain(commits)
        assert len(set(c.logs("events.bin"))) == 1, "event logs differ\n" + c.explain(commits)
        # Not the whole files: an election while the replicas shut down can leave an
        # entry (a new leader's no-op) on some of them only. Committed entries must match.
        c.committed_raft_logs_agree(commits)
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
@FILES
def test_corrupt_raft_log_refuses_to_start(tmp_path, files):
    """A record failing its checksum with good records after it is corruption, not a torn
    write: the replica exits (code 3) instead of dropping entries a quorum may have
    counted, and the other two keep serving."""
    c = Cluster(tmp_path, extra=files)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 31):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        follower = (leader + 1) % 3
        c.kill(follower)
        log = tmp_path / f"r{follower}" / "raft.log"
        data = bytearray(log.read_bytes())
        at = LOG_HEADER if on_v2(files) else 0  # v2: the first record after the header
        assert (data[:8] == LOG_MAGIC) == on_v2(files)
        data[at + 16 + 1] ^= 0x01  # first record's payload (or its first byte if empty)
        data[at + 2] ^= 0x01  # and its term, so even an empty no-op record fails
        log.write_bytes(bytes(data))
        c.start(follower)
        assert c.procs[follower].wait(timeout=10) == 3
        c.procs[follower] = None
        for k in range(100, 120):
            _, ev = submit_following_leader(c, k)
            assert ev is None or ev[0].type == ACCEPTED, ev
    finally:
        killed = c.stop()
    assert not killed, killed


@pytest.mark.skipif(os.geteuid() == 0, reason="root can open a read-only file for append")
@FILE_ONLY
@FILES
def test_a_raft_log_that_cannot_be_opened_for_append_stops_the_replica(tmp_path, files):
    """Without the file nothing is appended, and the replica used to run on and acknowledge
    entries that were in no log. It aborts on start instead."""
    c = Cluster(tmp_path, extra=["--raft-fsync", *files])
    d = tmp_path / "r0"
    d.mkdir()
    if on_v2(files):
        (d / "raft.log").write_bytes(raft_log_v2(0, 0, [], room=8192))  # a valid empty v2 log
        (d / "raft.log").chmod(0o444)
    else:
        (d / "raft.log").touch(mode=0o444)
    c.start(0)
    try:
        assert c.procs[0].wait(timeout=10) == -signal.SIGABRT
        c.procs[0] = None
        assert b"open raft.log for append" in (d / "stderr.log").read_bytes()
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_the_v2_file_helpers_read_what_the_server_wrote(tmp_path):
    """Server-free halves first: a v1 file and a v2 file of the same entries read back
    the same, zeros after the data are no entry, and to_v1 keeps the state. Then the
    server's own files after a short run: v2, their entries readable, raft.meta 8192
    bytes whose newest slot holds the term Info reports.

    raft.log's preallocation: two log steps (4 MiB each) past the header on a replica
    that never rewrote its log. A rewrite (a leader change that cut a follower's
    uncommitted tail) sizes the next step from the interval since the last one, down
    to 256 KiB (#169), so that replica's file holds at least two of those past its
    data. The old check asked every replica for two 4 MiB steps and failed grpc-build
    twice when one had rewritten (runs 51566325938 and 51566569562: 532,480 bytes, the
    data and two 256 KiB steps). The preallocation past the first room is the
    extender thread's; it builds raft.log.spare only once the live file has it, so
    the run waits for every spare before it stops."""
    es = _E[:5]
    f = tmp_path / "x.log"
    f.write_bytes(raft_log_v1(0, 0, es))
    assert raft_log_scan(f)[:2] == (0, es)
    f.write_bytes(raft_log_v2(7, 2, es, room=65536))
    base, got, end = raft_log_scan(f)
    assert (base, got) == (7, es) and end == LOG_HEADER + sum(16 + len(p) for _, p in es)
    c = Cluster(tmp_path, extra=["--raft-fsync", *V2_FILES])
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 21):
            submit_following_leader(c, k)
        c.wait_converged()
        spares = [tmp_path / f"r{i}" / "raft.log.spare" for i in range(3)]
        wait_for(lambda: all(p.exists() for p in spares), "the extenders never finished", c, 30)
        infos = answered(c)
        terms = [x.term for x in infos]
        commits = [x.commit_index for x in infos]
        rewrites = [stage_of(x, "rewrite").count for x in infos]
    finally:
        killed = c.stop()
    assert not killed, killed
    for i in range(3):
        d = tmp_path / f"r{i}"
        b = (d / "raft.log").read_bytes()
        end = raft_log_scan(d / "raft.log")[2]
        # Not a store invariant: appends after a rewrite may use up headroom before
        # the extender acts. It holds here because these orders (~1.3 KB) fit in the
        # page rounding of the rewrite's target (Verifier 2 on PR 175).
        assert b[:8] == LOG_MAGIC and len(b) >= end + 2 * 256 * 1024, (i, len(b), end)
        if not rewrites[i]:
            assert len(b) >= LOG_HEADER + 2 * 4 * 1024 * 1024, (i, len(b), rewrites)
        assert (d / "raft.meta").stat().st_size == 2 * META_SLOT, i
        assert raft_meta(d / "raft.meta")[0] >= terms[i], i
        assert len(raft_entries(d / "raft.log")[1]) >= commits[i], i
        before = raft_entries(d / "raft.log")
        to_v1(d)
        assert (d / "raft.log").read_bytes()[:8] != LOG_MAGIC
        assert raft_entries(d / "raft.log") == before
        assert len((d / "raft.meta").read_bytes()) == 12


# Each write point of the v2 files (raft/file_log_store.h kill_point_names), by its
# kind: which event in the run reaches it.
KILL_POINTS = [
    ("meta-before-write", "meta"),
    ("meta-half-slot", "meta"),
    ("meta-before-sync", "meta"),
    ("log-header-only", "log"),
    ("log-half-payload", "log"),
    ("log-before-sync", "log"),
    ("extend-mid", "extend"),
    ("convert-log-before-rename", "convert"),
    ("convert-between", "convert"),
    ("convert-meta-before-rename", "convert"),
]
KILL = "EXCHANGE_TEST_KILL_POINT"
SMALL_STEP = {"EXCHANGE_TEST_LOG_STEP_BYTES": "16384"}  # extensions every few hundred orders


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(["v3"], id="v3"),
        pytest.param(["V2"], id="upper"),
        pytest.param(["2"], id="digit"),
        pytest.param([""], id="empty"),
        pytest.param([], id="no-value"),
    ],
)
def test_a_bad_raft_files_value_is_a_usage_error(tmp_path, value):
    """--raft-files takes v1 or v2 only: anything else (or none) is a usage error
    (exit 2) before the server binds or writes a file, never the default store."""
    reps = "127.0.0.1:50991,127.0.0.1:50992,127.0.0.1:50993"
    p = subprocess.run(
        [str(SERVER), "--port", "50991", "--shard", "0", "--shards", "1", "--symbols", "2",
         "--log-dir", str(tmp_path), "--replicas", reps, "--replica-id", "0",
         "--raft-files", *value],
        capture_output=True, text=True, timeout=10,
    )  # fmt: skip
    assert p.returncode == 2, p.stderr[-500:]
    assert "usage: exchange_server" in p.stderr
    assert not (tmp_path / "raft.log").exists()


@FILE_ONLY
def test_v2_converts_a_v1_group_forward_and_v1_refuses_it_after(tmp_path):
    """--raft-files: a group run on --raft-files v1, stopped, and started again on the
    default (v2 since 2026-12-24, no flag), which is what an upgrade does to a v1 data
    dir: each replica converts its files forward on start and keeps every order
    (input.bin and events.bin identical, more orders taken). A replica then started
    with --raft-files v1 again refuses its v2 files: exit 3, naming the file and the
    flag; nothing converts back."""
    c = Cluster(tmp_path, extra=["--raft-fsync", *V1_FILES])
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 31):
            submit_following_leader(c, k)
        c.wait_converged()
        killed = c.stop()
        assert not killed, killed
        for i in range(3):
            d = tmp_path / f"r{i}"
            assert (d / "raft.log").read_bytes()[:8] != LOG_MAGIC, i
            assert (d / "raft.meta").stat().st_size == 12, i
        c.extra = ["--raft-fsync"]  # the default: v2
        for i in range(3):
            c.start(i)
        c.leader()
        for k in range(31, 61):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        assert len(set(c.logs("input.bin"))) == 1, "input logs differ\n" + c.explain(commits)
        assert len(set(c.logs("events.bin"))) == 1, "event logs differ\n" + c.explain(commits)
        for i in range(3):
            d = tmp_path / f"r{i}"
            assert (d / "raft.log").read_bytes()[:8] == LOG_MAGIC, i
            assert (d / "raft.meta").stat().st_size == 2 * META_SLOT, i
            assert b"converting" in (d / "stderr.log").read_bytes().lower(), i
        c.extra = ["--raft-fsync", *V1_FILES]
        c.start(0)
        assert c.procs[0].wait(timeout=10) == 3
        c.procs[0] = None
        err = (tmp_path / "r0" / "stderr.log").read_text()
        assert "raft.log is a v2 file (written by --raft-files v2)" in err, err[-2000:]
        assert (tmp_path / "r0" / "raft.log").read_bytes()[:8] == LOG_MAGIC
    finally:
        killed = c.stop()
    assert not killed, killed


def raft_log_base_term(path: Path) -> int:
    """The term of raft.log's base: v2 from its header, v1 from its base record."""
    b = path.read_bytes()
    if b[:8] == LOG_MAGIC:
        return struct.unpack_from("<Q", b, 28)[0]
    term, n, _ = struct.unpack_from("<QII", b, 0)
    return struct.unpack_from("<Q", b, 24)[0] if term == 0 and n == 16 else 0


@FILE_ONLY
def test_a_v1_data_dir_restarted_on_the_default_converts_and_keeps_every_entry(tmp_path):
    """The upgrade the default switch makes: a group runs on --raft-files v1 (with
    images, so the log has a base) and stops, and replica 0 restarts on the default
    (no flag, v2 since 2026-12-24) over its v1 data dir. It never reads the v1 files as
    v2 and loses nothing: it converts them on start and says so, and its v2 raft.log
    holds the v1 log's base index, base term and every entry byte for byte, its
    raft.meta the same term and vote. Then the group runs mixed (replica 0 on v2, 1 and
    2 still on v1), takes more orders, stops and starts again mixed (a second load of
    the converted files); every replica's input.bin and events.bin agree, and committed
    entries agree across the logs."""
    v1 = ["--raft-fsync", "--snapshot-every", "20", *V1_FILES]
    c = Cluster(tmp_path, extra=v1)
    d0 = tmp_path / "r0"
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 51):
            submit_following_leader(c, k)
        c.wait_converged()
        killed = c.stop()
        assert not killed, killed
        assert (d0 / "raft.log").read_bytes()[:8] != LOG_MAGIC
        assert (d0 / "raft.meta").stat().st_size == 12
        base, entries = raft_entries(d0 / "raft.log")
        base_term = raft_log_base_term(d0 / "raft.log")
        meta = raft_meta(d0 / "raft.meta")
        assert base > 0 and base_term > 0 and entries, (base, base_term, len(entries))
        c.extra = ["--raft-fsync", "--snapshot-every", "20"]  # the default: v2
        c.start(0)  # alone: no leader, so nothing is appended or voted after the load
        wait_for(
            lambda: b"converting raft.meta" in (d0 / "stderr.log").read_bytes(),
            "replica 0 never converted its v1 files",
            c,
        )
        time.sleep(0.5)
        assert c.procs[0].poll() is None, (d0 / "stderr.log").read_text()[-2000:]
        killed = c.stop()
        assert not killed, killed
        err = (d0 / "stderr.log").read_text()
        assert f"converting raft.log from v1 to v2 (base {base}, {len(entries)} entries)" in err
        assert (d0 / "raft.log").read_bytes()[:8] == LOG_MAGIC
        assert (d0 / "raft.meta").stat().st_size == 2 * META_SLOT
        assert raft_entries(d0 / "raft.log") == (base, entries)
        assert raft_log_base_term(d0 / "raft.log") == base_term
        assert raft_meta(d0 / "raft.meta") == meta
        c.start(0)  # still the default
        c.extra = v1
        c.start(1)
        c.start(2)
        c.leader()
        for k in range(51, 81):
            submit_following_leader(c, k)
        c.wait_converged()
        killed = c.stop()  # the whole group, converged: no replica needs an image install
        assert not killed, killed
        c.extra = ["--raft-fsync", "--snapshot-every", "20"]
        c.start(0)  # a second load of the converted files
        c.extra = v1
        c.start(1)
        c.start(2)
        c.leader()
        for k in range(81, 101):
            submit_following_leader(c, k)
        c.wait_converged()
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        assert (d0 / "raft.log").read_bytes()[:8] == LOG_MAGIC
        assert (tmp_path / "r1" / "raft.log").read_bytes()[:8] != LOG_MAGIC
        assert len(set(c.logs("input.bin"))) == 1, "input logs differ\n" + c.explain(commits)
        assert len(set(c.logs("events.bin"))) == 1, "event logs differ\n" + c.explain(commits)
        c.committed_raft_logs_agree(commits)
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
@pytest.mark.parametrize(
    "fsync", [pytest.param(["--raft-fsync"], id="fsync"), pytest.param([], id="no-fsync")]
)
def test_the_default_raft_files_are_v2(tmp_path, fsync):
    """No --raft-files: the v2 store since 2026-12-24. Each replica writes a v2 raft.log
    (magic, preallocated past the data) and a two-slot raft.meta, and its extender
    makes raft.log.spare, which only v2 has. --raft-files v1 on the same group shape
    still writes the v1 files and no spare, so the checks tell the two stores apart."""
    for files in ([], V1_FILES):
        root = tmp_path / ("default" if not files else "v1")
        root.mkdir()
        c = Cluster(root, extra=[*fsync, *files])
        for i in range(3):
            c.start(i)
        try:
            c.leader()
            for k in range(1, 21):
                submit_following_leader(c, k)
            c.wait_converged()
            spares = [root / f"r{i}" / "raft.log.spare" for i in range(3)]
            if not files:
                wait_for(lambda s=spares: all(p.exists() for p in s), "no raft.log.spare", c)
        finally:
            killed = c.stop()
        assert not killed, killed
        for i in range(3):
            d = root / f"r{i}"
            log = (d / "raft.log").read_bytes()
            assert (log[:8] == LOG_MAGIC) == (not files), (files, i)
            assert (d / "raft.meta").stat().st_size == (12 if files else 2 * META_SLOT), i
            assert (d / "raft.log.spare").exists() == (not files), (files, i)
            if not files:
                _, entries, end = raft_log_scan(d / "raft.log")
                assert len(entries) >= 20 and len(log) > end, (i, len(entries), end, len(log))


# A rolling upgrade to the default (written by Verifier 2 on #173): a lone v1 replica
# rejoining a running v2 group, with and without the group compacting past it, and
# one replica at a time under load. The end state is checked segment by segment from
# each replica's logs.base (an installed image starts a replica's input.bin and
# events.bin there), so a snapshot install is allowed, never required.
ROLL_V1 = ["--raft-fsync", "--snapshot-every", "20", "--keep-history", *V1_FILES]
ROLL_V2 = ["--raft-fsync", "--snapshot-every", "20", "--keep-history"]  # the default store


def check_rolled(c: Cluster, acked: list[int], commits: list[int], converted: list[int]) -> None:
    """Each replica's logs are the same history from its own base, every acknowledged
    order applied once (on a replica with the whole history), committed entries
    agree, every replica is on v2 files with no conversion temp file left, and each
    replica in `converted` logged both conversions."""
    root = c.root
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    bases = [log_base(root / f"r{i}") for i in range(c.n)]
    ref = min(range(c.n), key=lambda i: bases[i])
    for i in range(c.n):
        di, de = bases[i][0] - bases[ref][0], bases[i][1] - bases[ref][1]
        assert di >= 0 and de >= 0, (i, bases)
        assert inputs[ref][di * 48 :] == inputs[i], (i, bases, c.explain(commits))
        assert events[ref][de * 48 :] == events[i], (i, bases, c.explain(commits))
    if bases[ref] == (0, 0):
        accepted = accepted_counts(events[ref])
        missing = [k for k in acked if accepted.get(k) != 1]
        assert not missing, f"acknowledged orders missing or applied twice: {missing[:10]}"
    c.committed_raft_logs_agree(commits)
    for i in range(c.n):
        d = root / f"r{i}"
        assert (d / "raft.log").read_bytes()[:8] == LOG_MAGIC, i
        assert (d / "raft.meta").stat().st_size == 2 * META_SLOT, i
        assert not (d / "raft.log.tmp").exists(), i
        assert not (d / "raft.meta.v2tmp").exists(), i
    for i in converted:
        err = (root / f"r{i}" / "stderr.log").read_bytes()
        assert b"converting raft.log from v1 to v2" in err, i
        assert b"converting raft.meta from v1 to v2" in err, i


def rolled_v1_group(tmp_path: Path, n_orders: int) -> tuple[Cluster, list[int]]:
    c = Cluster(tmp_path, extra=list(ROLL_V1))
    for i in range(3):
        c.start(i)
    c.leader()
    acked = []
    for k in range(1, n_orders + 1):
        submit_following_leader(c, k)
        acked.append(k)
    c.wait_converged()
    return c, acked


@FILE_ONLY
@pytest.mark.parametrize("compact_past", [False, True], ids=["small-lag", "compacted-past"])
def test_a_lone_v1_replica_rejoins_a_running_v2_group(tmp_path, compact_past):
    """A v1 group stops; replicas 1 and 2 restart on the default (converting) and take
    more orders, past replica 0's last entry and a compaction or not; replica 0 then
    restarts on the default over its v1 dir and rejoins (an image install when the
    group compacted past it). Then the whole group restarts on v2."""
    c, acked = rolled_v1_group(tmp_path, 50)
    try:
        killed = c.stop()
        assert not killed, killed
        c.procs = [None] * 3
        base0, entries0 = raft_entries(tmp_path / "r0" / "raft.log")
        last0 = base0 + len(entries0)
        c.extra = list(ROLL_V2)
        c.start(1)
        c.start(2)
        leader = c.leader()
        for k in range(1001, 1001 + (150 if compact_past else 3)):
            submit_following_leader(c, k, start=leader)
            acked.append(k)
        if compact_past:
            wait_for(
                lambda: c.answer(c.leader()).snapshot_index > last0, "no compaction past r0", c
            )
        c.start(0)  # its v1 data dir, on the default
        c.wait_converged(timeout=20.0)
        for k in range(2001, 2031):
            submit_following_leader(c, k)
            acked.append(k)
        c.wait_converged(timeout=20.0)
        installed = c.answer(0).snapshots_installed
        commits = [c.answer(i).commit_index for i in range(3)]
        if compact_past:
            assert installed >= 1, installed
        killed = c.stop()
        assert not killed, killed
        check_rolled(c, acked, commits, [0, 1, 2])
        c.procs = [None] * 3
        for i in range(3):  # every replica loads what it has, on v2
            c.start(i)
        c.leader()
        for k in range(3001, 3011):
            submit_following_leader(c, k)
            acked.append(k)
        c.wait_converged(timeout=20.0)
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        check_rolled(c, acked, commits, [])
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_a_rolling_upgrade_one_replica_at_a_time_under_load(tmp_path):
    """A running v1 group: each replica in turn is killed, orders go on without it,
    and it restarts on the default over its v1 dir, until all three are on v2."""
    c, acked = rolled_v1_group(tmp_path, 30)
    try:
        k = 100
        for i in range(3):
            c.kill(i)
            for _ in range(10):
                submit_following_leader(c, k)
                acked.append(k)
                k += 1
            c.extra = list(ROLL_V2)
            c.start(i)
            c.wait_converged(timeout=20.0)
        for _ in range(20):
            submit_following_leader(c, k)
            acked.append(k)
            k += 1
        c.wait_converged(timeout=20.0)
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        check_rolled(c, acked, commits, [0, 1, 2])
    finally:
        killed = c.stop()
    assert not killed, killed


def wait_killed_at(c: Cluster, i: int, point: str, timeout: float = 20.0) -> None:
    """Replica i ends in abort() at the kill point, saying so on stderr."""
    try:
        rc = c.procs[i].wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise AssertionError(f"replica {i} never reached {point}\n{c.diagnose()}") from None
    c.procs[i] = None
    err = (c.root / f"r{i}" / "stderr.log").read_text(errors="replace")
    assert rc == -signal.SIGABRT, (rc, err[-500:])
    assert f"test kill point {point}" in err, err[-500:]


@FILE_ONLY
@pytest.mark.parametrize(("point", "kind"), KILL_POINTS, ids=[p for p, _ in KILL_POINTS])
def test_a_kill_at_each_raft_file_write_point_loses_no_acknowledged_order(tmp_path, point, kind):
    """kill -9 at each write point of raft.meta / raft.log v2, by a test hook
    (EXCHANGE_TEST_KILL_POINT names the point; the store calls abort() there), on one
    replica of three with --raft-fsync, while the group runs:

    - meta: a follower restarted with the hook; the leader is killed, so the follower
      saves a term or vote in the election and dies inside that save;
    - log: a follower restarted with the hook dies in its 5th append;
    - extend: with a 16 KiB step, a follower restarted with the hook dies in its first
      extension;
    - convert: the group stopped, one replica's files rewritten as v1 (what an old build
      leaves), and that replica dies at the conversion step on start.

    The dead replica (and the killed leader) restart without the hook, the group takes
    more orders, and then: every acknowledged order is in the log once, every replica's
    input.bin and events.bin are identical, and replaying input.bin gives events.bin."""
    envs: dict[int, dict] = {i: dict(SMALL_STEP) if kind == "extend" else {} for i in range(3)}
    c = Cluster(tmp_path, extra=["--raft-fsync", *V2_FILES], env=lambda i: envs[i])
    for i in range(3):
        c.start(i)
    acked: list[int] = []
    try:
        c.leader()
        for k in range(1, 41):
            submit_following_leader(c, k)
            acked.append(k)
        c.wait_converged()
        leader = c.leader()
        victim = (leader + 1) % 3
        if kind == "convert":
            killed = c.stop()
            assert not killed, killed
            c.procs = [None] * 3
            to_v1(tmp_path / f"r{victim}")
            envs[victim] = {KILL: f"{point}:1"}
            c.start(victim)
            wait_killed_at(c, victim, point)
            envs[victim] = {}
            for i in range(3):
                c.start(i)
        else:
            c.kill(victim)
            envs[victim] = {**envs[victim], KILL: f"{point}:{5 if kind == 'log' else 1}"}
            c.start(victim)
            if kind == "meta":
                c.wait_converged()
                c.kill(leader)  # the election makes the victim save a term or vote
                wait_killed_at(c, victim, point)
                envs[victim] = {}
                c.start(leader)
                c.start(victim)
            else:
                k = 100
                while c.procs[victim].poll() is None and k < 3000:
                    submit_following_leader(c, k, start=leader)
                    acked.append(k)
                    k += 1
                wait_killed_at(c, victim, point)
                envs[victim] = {k2: v for k2, v in envs[victim].items() if k2 != KILL}
                c.start(victim)
        for k in range(5000, 5060):
            submit_following_leader(c, k)
            acked.append(k)
        c.wait_converged(timeout=20.0)
        commits = [c.answer(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        inputs, events = c.logs("input.bin"), c.logs("events.bin")
        assert len(set(inputs)) == 1, "input logs differ\n" + c.explain(commits)
        assert len(set(events)) == 1, "event logs differ\n" + c.explain(commits)
        accepted = accepted_counts(events[0])
        missing = [k for k in acked if accepted.get(k) != 1]
        assert not missing, f"acknowledged orders missing or applied twice: {missing[:10]}"
        c.committed_raft_logs_agree(commits)
        if REPLAY.is_file():
            out = tmp_path / "re.bin"
            subprocess.run(
                [str(REPLAY), str(tmp_path / "r0" / "input.bin")]
                + ["--symbols", "2", "--out", str(out)],
                check=True,
                capture_output=True,
            )
            assert out.read_bytes() == events[0], "replay differs"
        for i in range(3):  # every replica runs on v2 files now
            assert (tmp_path / f"r{i}" / "raft.log").read_bytes()[:8] == LOG_MAGIC, i
            assert (tmp_path / f"r{i}" / "raft.meta").stat().st_size == 2 * META_SLOT, i
    finally:
        killed = c.stop()
    assert not killed, killed


def stage_of(x, name: str):
    return next((s for s in x.raft_stages if s.name == name), None)


@FILE_ONLY
def test_info_counts_fdatasyncs_and_extension_stalls(tmp_path):
    """Info raft_stages carries the store's syncs and extensions (raft::StoreSyncStats):
    with --raft-fsync, a 16 KiB step and each extension sleeping 30 ms inside the append
    lock (EXCHANGE_TEST_EXTEND_DELAY_MS), orders make fdatasyncs (appends and the term
    save), extensions, and appends that waited for one: extension stalls, whose time the
    slow-pass line reports as extend_us, out of the append's. Without --raft-fsync, no
    fdatasync at all."""
    from exchange_sdk.chaos import slow_passes

    env = {
        **SMALL_STEP,
        "EXCHANGE_TEST_EXTEND_DELAY_MS": "30",
        "EXCHANGE_RAFT_SLOW_PASS_MS": "10",
    }
    (tmp_path / "on").mkdir()
    on = ["--raft-fsync", "--raft-tick-ms", "10", *V2_FILES]
    c = Cluster(tmp_path / "on", extra=on, env=lambda i: env)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        k = 1
        while k < 4000:
            submit_following_leader(c, k, start=leader)
            k += 1
            if k % 200 == 0:
                infos = answered(c)
                if all(stage_of(x, "extension_stalls").count > 0 for x in infos):
                    break
        infos = answered(c)
    finally:
        killed = c.stop()
    assert not killed, killed
    for i, x in enumerate(infos):
        for name in ("fdatasyncs", "extensions", "extension_stalls"):
            st = stage_of(x, name)
            assert st is not None and len(st.hist) == 24, (i, name)
        assert stage_of(x, "fdatasyncs").count > 0, i
        assert stage_of(x, "extensions").count > 0, i
    stalled = [i for i, x in enumerate(infos) if stage_of(x, "extension_stalls").count > 0]
    assert stalled, [stage_of(x, "extension_stalls") for x in infos]
    # A stall waits for the rest of a 30 ms extension, so it can be short; the slow-pass
    # line (10 ms here) shows the long ones, as extend_us outside append_us, and never
    # more extend time than the replica's stalls add up to.
    logged = 0
    for i in stalled:
        st = stage_of(infos[i], "extension_stalls")
        passes = slow_passes(tmp_path / "on" / f"r{i}" / "stderr.log")
        assert all("extend_us" in p and p["extend_us"] <= p["pass_us"] for p in passes), passes
        assert sum(p["extend_us"] for p in passes) * 1000 <= st.sum_ns + 1_000_000, (i, st)
        logged += sum(p["extend_us"] >= 10_000 and p["append_us"] < 10_000 for p in passes)
    assert logged, [stage_of(x, "extension_stalls") for x in infos]
    (tmp_path / "off").mkdir()
    off = Cluster(tmp_path / "off", extra=V2_FILES)
    for i in range(3):
        off.start(i)
    try:
        leader = off.leader()
        for k in range(1, 101):
            submit_following_leader(off, k, start=leader)
        infos = answered(off)
    finally:
        killed = off.stop()
    assert not killed, killed
    for i, x in enumerate(infos):
        assert stage_of(x, "fdatasyncs").count == 0, i
        assert stage_of(x, "extensions") is not None, i


# The loop-time test's limits, from offload runs of this build and of the hand
# mutant that writes the whole preallocation on the loop again (runs 51290167255
# and 51293105389, PR 163 body; the env var overrides the threshold for a
# measurement). The build's longest rewrite took 99.5 ms on a runner disk that also
# stalls single fsyncs 90 to 150 ms, so "no slow pass" is no bound.
LOOP_SLOW_PASS_MS = int(os.environ.get("EXCHANGE_TEST_LOOP_SLOW_PASS_MS", "20"))
# Per replica, of about 20 rewrites: the passes of 20 ms or more whose largest named
# part is rewrite_us (`slow_rewrite_dominant`, asserted below). Those runs logged
# passes from 5 ms; counted at 20 ms:
# - 51290167255 (every pass listed): this build 0 per replica, the mutant 9 to 13;
# - 51293105389 (lists cut at 60 passes, so these are lower bounds): this build 0 to
#   1, the mutant 7 to 16.
# Verifier 2's own runs of this build had 0 to 1. A bound of 5 leaves room for a
# slower disk and still fails the mutant on its own. The median bound below is a
# second guard: the mutant's median bucket was never recorded, only its rewrite mean
# (17.7 to 51 ms per replica), so it is not known to fail the mutant by itself.
LOOP_MAX_REWRITE_PASSES = 5
LOOP_MEDIAN_REWRITE_US = 8192  # the median rewrite's histogram bucket, at most


def _stage_max_us(st) -> int:
    """The upper bound of the highest nonempty bucket of a raft stage (stage_stats.h:
    bucket b holds [2^(b-1), 2^b) us)."""
    top = max((b for b, n in enumerate(st.hist) if n), default=0)
    return 1 << top


def _stage_median_us(st) -> int:
    """The upper bound of the bucket that holds a raft stage's median sample."""
    seen = 0
    for b, n in enumerate(st.hist):
        seen += n
        if seen * 2 >= st.count and st.count:
            return 1 << b
    return 0


@FILE_ONLY
def test_a_log_rewrite_leaves_the_zeros_to_the_extender(tmp_path):
    """What a log rewrite costs the Raft loop, at the default 4 MiB step with
    --raft-fsync and a rewrite every 40 entries (--snapshot-every 40). The extender
    thread writes raft.log.spare (zeros to the next preallocation goal) off the loop;
    the rewrite fills it with the data, fdatasyncs and renames it into place. With no
    spare ready the loop writes the data and one 256 KiB chunk, and the extender
    grows the file in 256 KiB chunks, each under the append lock alone: an append
    that meets one waits (an extension stall, extend_us in the slow-pass line).

    Asserted on every replica: at least 5 rewrites; at most LOOP_MAX_REWRITE_PASSES
    Raft loop passes of EXCHANGE_RAFT_SLOW_PASS_MS = LOOP_SLOW_PASS_MS or more whose
    largest part is the rewrite; and the median rewrite in a histogram bucket of at
    most LOOP_MEDIAN_REWRITE_US. Each run's numbers (rewrite mean, median bucket and
    max, extensions, extension stalls with their mean and largest bucket, the slow
    passes) go to the file EXCHANGE_TEST_LOOP_TIME_OUT names, one JSON line per run,
    if set."""
    from exchange_sdk.chaos import slow_passes

    c = Cluster(
        tmp_path,
        extra=["--raft-fsync", "--snapshot-every", "40", "--raft-tick-ms", "10", *V2_FILES],
        env=lambda i: {"EXCHANGE_RAFT_SLOW_PASS_MS": str(LOOP_SLOW_PASS_MS)},
    )
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 801):
            submit_following_leader(c, k, start=leader)
        c.wait_converged()
        infos = answered(c)
    finally:
        killed = c.stop()
    assert not killed, killed
    rows = []
    for i, x in enumerate(infos):
        rw = stage_of(x, "rewrite")
        st = stage_of(x, "extension_stalls")
        passes = slow_passes(tmp_path / f"r{i}" / "stderr.log")
        named = [
            {
                k: v
                for k, v in p.items()
                if k.endswith("_us") and k not in ("late_us", "pass_us", "cpu_us", "other_us")
            }
            for p in passes
        ]
        rows.append(
            {
                "replica": i,
                "rewrites": rw.count,
                "rewrite_mean_us": rw.sum_ns // max(rw.count, 1) // 1000,
                "rewrite_max_us": x.log_rewrite_max_us,
                "rewrite_median_bucket_us": _stage_median_us(rw),
                "extensions": stage_of(x, "extensions").count,
                "stalls": st.count,
                "stall_mean_us": st.sum_ns // max(st.count, 1) // 1000,
                "stall_max_bucket_us": _stage_max_us(st),
                "slow_passes": len(passes),
                "slow_rewrite_dominant": sum(
                    1 for n in named if n and max(n, key=n.get) == "rewrite_us"
                ),
                "slow_rewrite_us": sorted((p["rewrite_us"] for p in passes), reverse=True)[:5],
                "slow_extend_us": sorted((p["extend_us"] for p in passes), reverse=True)[:5],
                "slow": [  # every slow pass, not a prefix
                    [p["pass_us"], max(n, key=n.get) if n else ""]
                    for p, n in zip(passes, named, strict=True)
                ],
            }
        )
    out = os.environ.get("EXCHANGE_TEST_LOOP_TIME_OUT")
    if out:
        with open(out, "a") as f:
            f.write(json.dumps({"slow_pass_ms": LOOP_SLOW_PASS_MS, "replicas": rows}) + "\n")
    for r in rows:
        assert r["rewrites"] >= 5, rows
        assert r["slow_rewrite_dominant"] <= LOOP_MAX_REWRITE_PASSES, rows
        assert r["rewrite_median_bucket_us"] <= LOOP_MEDIAN_REWRITE_US, rows


def log_base(d: Path) -> tuple[int, int]:
    p = d / "logs.base"
    return struct.unpack("<QQ", p.read_bytes()[:16]) if p.is_file() else (0, 0)


# The snapshot tests run with the log fsynced by another thread too
# (--raft-fsync-async): a compaction and an installed image both replace
# raft.log, which is where the host has to forget what it knew about syncs of the
# old file (raft::SyncLedger). Nothing here cuts the power, so these show that the
# path runs and converges, not that it is durable.
#
# Without fsync the file store puts a new raft.snap or raft.log in place with no
# sync and no rename over the old file (raft/file_log_store.h); with
# --raft-rename-over it keeps the earlier path, which --raft-fsync always runs.
FSYNC_MODES = pytest.mark.parametrize(
    "fsync",
    [
        pytest.param([], id="no-fsync"),
        pytest.param(["--raft-fsync-async"], id="fsync-off-loop", marks=FILE_ONLY),
        pytest.param(["--raft-rename-over"], id="rename-over", marks=FILE_ONLY),
        # not fsync settings: the earlier ways of replicating (the default, Raft
        # over TCP, sends images by the unary Step call)
        pytest.param(STOP_AND_WAIT, id="stop-and-wait"),
        pytest.param(GRPC, id="grpc"),
    ],
)
SYNCS_AND_RENAMES = {"--raft-fsync-async", "--raft-rename-over"}
RENAME_PATHS = pytest.mark.parametrize(
    "rename",
    [
        pytest.param([], id="swap"),
        pytest.param(["--raft-rename-over"], id="rename-over"),
        pytest.param(["--raft-stop-and-wait"], id="stop-and-wait"),
    ],
)


def old_files(tmp_path: Path) -> list[str]:
    """Files the store renamed aside and has not unlinked yet, over the 3 replicas."""
    return [
        str(p)
        for i in range(3)
        for pattern in ("raft.snap.old", "raft.log.old.*")
        for p in (tmp_path / f"r{i}").glob(pattern)
    ]


# Where the image is made (replica.h): by the image thread from a second copy of
# the state (the default), with every image it hands over checked against the live
# state (EXCHANGE_TEST_IMAGE_VERIFY), or on the Raft loop (--image-on-loop).
IMAGE_PATHS = pytest.mark.parametrize(
    "image",
    [pytest.param([], id="image-thread"), pytest.param(["--image-on-loop"], id="image-on-loop")],
)
VERIFY_IMAGES = {"EXCHANGE_TEST_IMAGE_VERIFY": "1"}


def image_cluster(tmp_path: Path, extra: list[str], image: list[str]) -> Cluster:
    return Cluster(tmp_path, extra=[*extra, *image], env=lambda i: VERIFY_IMAGES)


def wait_for(ok, what: str, c: Cluster, timeout: float = 10.0) -> None:
    """The image thread hands images over a little after the entries they cover."""
    end = time.time() + timeout
    while not ok():
        assert time.time() < end, f"{what}\n{c.diagnose()}"
        time.sleep(0.02)


def holds_an_image(x, every: int) -> bool:
    """Replica Info x holds a state image, and one this replica took itself unless its
    image came from the leader (InstallSnapshot). On the loop path a replica compacts
    only once it has applied `every` entries past its image (replica.h:751-752), so a
    replica sent an image near the last entry has none of its own due until more
    entries come: it passes only while commit < snapshot_index + every."""
    if x.snapshot_index == 0:
        return False
    if x.snapshots_installed == 0:
        return x.snapshots_taken >= 1
    return x.commit_index < x.snapshot_index + every


SWAP_PARTS = ("rewrite_create", "rewrite_write", "rewrite_flush", "rewrite_aside", "rewrite_rename")
# The least share of a rewrite step's active time (wall less run-queue wait) that its
# timed parts must cover: NUM / DEN. Measured per replica-run (offload 51345281060,
# AMD EPYC 9V45): 0.923 to 0.963 on an idle runner (36), at least 0.829 with 4 busy
# loops on its 4 vCPUs (96), where the wall-time share broke its old 25% bound in 16.
# The rest is the call around the parts: two clock reads and the thread's usage.
REWRITE_COVER_NUM, REWRITE_COVER_DEN = 7, 10


def rewrite_counts_settled(xs: list, rename: bool) -> bool:
    """No log rewrite is in flight in any replica's Info. The store counts each part as
    it ends (`close` near the start of replace_log, `open` and `cpu` at its end,
    raft/file_log_store.h), and the loop counts `rewrite` only once replace_log has
    returned (stat(Stage::Rewrite) in server/replica.h), so an Info read while a
    rewrite runs shows `close` at rewrite + 1 (PR CI 52932505268: close 3, rewrite 2)."""
    parts = ("rewrite_close", "rewrite_write", "rewrite_open", "rewrite_cpu")
    for x in xs:
        st = {s.name: s for s in x.raft_stages}
        n = st["rewrite"].count
        if any(st[p].count != n for p in parts + (() if rename else SWAP_PARTS)):
            return False
    return True


def settled_rewrite_infos(c: Cluster, rename: bool, timeout: float = 10.0) -> list:
    """Every replica's Info, read again until no rewrite is in flight in any of them, or
    the last read once `timeout` has passed: the caller's assertions then fail on it
    as they would have, so a part that never matches `rewrite` is still caught."""
    end = time.time() + timeout
    xs = answered(c)
    while not rewrite_counts_settled(xs, rename) and time.time() < end:
        time.sleep(0.02)
        xs = answered(c)
    return xs


def test_rewrite_infos_are_read_again_while_a_rewrite_is_in_flight():
    """settled_rewrite_infos reads again while any part's count differs from rewrite's
    in any replica (close at rewrite + 1: a rewrite in flight), and after its timeout
    hands back the last read, so a part that never matches still fails the caller's
    assertions."""

    def info(rewrite: int = 2, swap: int | None = None, **part: int):
        counts = {p: rewrite if swap is None else swap for p in SWAP_PARTS}
        counts.update(rewrite_close=rewrite, rewrite_write=rewrite)
        counts.update(rewrite_open=rewrite, rewrite_cpu=rewrite, rewrite=rewrite)
        counts.update(part)
        return types.SimpleNamespace(
            raft_stages=[types.SimpleNamespace(name=k, count=v) for k, v in counts.items()]
        )

    class Replies:  # a Cluster as answered() uses it: each read is one round of replies,
        def __init__(self, *rounds):  # one per replica; the last round repeats
            self.rounds, self.reads = [list(r) for r in rounds], 0
            self.n = len(self.rounds[0])

        def answer(self, i: int, timeout: float = 5.0):
            if i == 0:
                self.reads += 1
                if self.reads > 1 and len(self.rounds) > 1:
                    self.rounds.pop(0)
            return self.rounds[0][i]

    def counts(xs, name):
        return [next(s.count for s in x.raft_stages if s.name == name) for x in xs]

    # close at rewrite + 1 in the only replica: read until it settles
    r = Replies([info(rewrite_close=3)], [info(rewrite_close=3)], [info()])
    assert counts(settled_rewrite_infos(r, False), "rewrite_close") == [2] and r.reads == 3
    # each other part counted ahead of rewrite holds it too
    for name in ("rewrite_write", "rewrite_open", "rewrite_cpu", *SWAP_PARTS):
        r = Replies([info(**{name: 3})], [info()])
        assert counts(settled_rewrite_infos(r, False), name) == [2] and r.reads == 2, name
    # only the second replica in flight (the CI failure was replica 1)
    r = Replies([info(), info(rewrite_close=3)], [info(), info()])
    assert counts(settled_rewrite_infos(r, False), "rewrite_close") == [2, 2] and r.reads == 2
    r = Replies([info()])
    assert counts(settled_rewrite_infos(r, False), "rewrite_close") == [2] and r.reads == 1
    stuck = Replies([info(), info(rewrite_close=3)])
    t0 = time.time()
    assert counts(settled_rewrite_infos(stuck, False, timeout=0.2), "rewrite_close") == [2, 3]
    assert time.time() - t0 >= 0.2 and stuck.reads > 2
    # --raft-rename-over counts none of the swap's own parts: 0 there is settled
    r = Replies([info(swap=0)])
    assert counts(settled_rewrite_infos(r, True), "rewrite_close") == [2] and r.reads == 1
    r = Replies([info(swap=0)])
    assert counts(settled_rewrite_infos(r, False, timeout=0.1), "rewrite_close") == [2]
    assert r.reads > 1


def schedstat_off() -> bool:
    """Linux keeping no scheduler info: /proc/thread-self/schedstat reads zeros."""
    try:
        return all(v == "0" for v in Path("/proc/thread-self/schedstat").read_text().split())
    except OSError:
        return False


@pytest.mark.parametrize(
    "rename", [pytest.param([], id="swap"), pytest.param(["--raft-rename-over"], id="rename-over")]
)
@FILES
@pytest.mark.skipif(
    bool(STORE),
    reason="times the file store's log rewrite (raft/rewrite_profile.h: rewrite_close, "
    "rewrite_write, ...); the rkv store keeps no rewrite profile",
)
def test_info_times_each_part_of_every_log_rewrite(tmp_path, rename, files):
    """--snapshot-every 40: each image is followed by a rewrite of the log (the
    loop's `rewrite` step). The store times its parts (raft/rewrite_profile.h):
    each rewrite closes, writes and opens once, and its thread's CPU time is taken
    once; on the default path (the swap) it also creates, flushes and renames twice
    and counts what it wrote. The parts lie inside the loop's own time for the step,
    and cover most of it once the loop's run-queue wait is taken out."""
    c = image_cluster(tmp_path, ["--snapshot-every", "40", *rename, *files], [])
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        # What is timed here does not need a steady leader, and 200 orders on a
        # loaded runner can outlast one (a leader quiet for the 50 ms minimum
        # election timeout loses its seat): the orders follow it.
        run_orders(c, c.leader(), 1, 200, follow=True)
        wait_for(lambda: all(x.snapshots_taken >= 1 for x in answered(c)), "no image", c)
        # One read of all three with no rewrite in flight: a part counted before the
        # loop counts its step is not a part counted twice.
        for i, x in enumerate(settled_rewrite_infos(c, bool(rename))):
            st = {s.name: s for s in x.raft_stages}
            n = st["rewrite"].count
            assert n >= 1, (i, n)
            for name in ("rewrite_close", "rewrite_write", "rewrite_open", "rewrite_cpu"):
                assert st[name].count == n, (i, name, st[name].count, n)
            if rename:  # the whole write is one part, and nothing is counted
                parts = ("rewrite_close", "rewrite_write", "rewrite_open")
                assert all(st[p].count == 0 for p in SWAP_PARTS if p != "rewrite_write"), i
                assert x.rewrite_entries == 0 and x.rewrite_bytes == 0, i
            else:
                parts = ("rewrite_close", "rewrite_open", *SWAP_PARTS)
                assert all(st[p].count == n for p in SWAP_PARTS), i
                # Every rewrite starts its file with the image's 32-byte header.
                assert x.rewrite_bytes >= 32 * n, (i, x.rewrite_bytes, n)
            # The parts lie inside the loop's step, so their wall time is at most its.
            timed, loop = sum(st[p].sum_ns for p in parts), st["rewrite"].sum_ns
            assert timed <= loop, (i, parts, timed, loop)
            # And they are the store's whole rewrite: they cover most of the step's
            # time on the CPU or blocked, which is its wall time less its run-queue
            # wait (`rewrite_queued`, read around each step on Linux). Untimed work in
            # the rewrite, computing or blocking (a sleep, an fsync), lowers the
            # share; a preemption of the loop, inside the parts or out, is not in the
            # active time at all. The wall time alone was not enough: a millisecond
            # preemption outside the parts of a 60 to 100 us rewrite broke a 25% share
            # (PR CI 51325868704; 20 of 72 replica-runs with 4 busy loops, offload
            # 51341292376).
            queued = st["rewrite_queued"]
            if queued.count == n:
                active = loop - queued.sum_ns
                assert active * REWRITE_COVER_NUM <= timed * REWRITE_COVER_DEN, (
                    i,
                    parts,
                    timed,
                    loop,
                    queued.sum_ns,
                )
            else:
                # No reading: never for some steps only, and on Linux only where the
                # kernel keeps no scheduler info (its schedstat reads zeros).
                assert queued.count == 0, (i, queued.count, n)
                linux = sys.platform.startswith("linux")
                assert not linux or schedstat_off(), (i, "no run-queue reading on Linux")
                assert loop // 4 <= timed, (
                    i,
                    parts,
                    timed,
                    loop,
                    "no run-queue reading (off Linux, or schedstat reads zeros): "
                    "the wall-time share's old 1/4 bound",
                )
            # The thread's own CPU time: some, and never more than the wall time.
            cpu = st["rewrite_cpu"].sum_ns
            assert 0 < cpu <= loop + n * 100_000, (i, cpu, loop)
    finally:
        killed = c.stop()
    assert not killed, killed


def check_image_path(tmp_path: Path, image: list[str]) -> None:
    """Every replica ran the path the test asked for; on the image thread at least
    one image was checked against the live state, and none failed (a failure stops
    the replica with exit code 3)."""
    logs = "".join((tmp_path / f"r{i}" / "stderr.log").read_text() for i in range(3))
    assert "image verify FAILED" not in logs
    if image:
        assert "verified" not in logs
    else:
        assert " verified (" in logs, logs[-2000:]


def restored_from_store(tmp_path: Path, since: list[int]) -> tuple[list[int], list[int]]:
    """Each replica's last log index and snapshot index as its store held them, read
    back by its own load() at the restart that began at byte `since[i]` of its stderr
    ("restored term T, snapshot at S, K log entries after it": entries S+1..S+K,
    raft.h PersistentState). For the rkv store, whose state is not in files."""
    last, snaps = [], []
    for i in range(3):
        text = (tmp_path / f"r{i}" / "stderr.log").read_bytes()[since[i] :].decode(errors="replace")
        m = re.search(r"restored term \d+, snapshot at (\d+), (\d+) log entries after it", text)
        assert m, f"r{i}: no restored line after the restart: {text[-1000:]}"
        snaps.append(int(m.group(1)))
        last.append(int(m.group(1)) + int(m.group(2)))
    return last, snaps


@IMAGE_PATHS
@FSYNC_MODES
def test_snapshots_compact_install_and_restore(tmp_path, fsync, image):
    """--snapshot-every 40: after 200 orders every replica holds a state image. Each
    replica that was sent no image compacted its Raft log into one of its own; a
    replica whose image came from the leader (a lagging live follower can be sent
    one) passes only while its commit index is under that image's index + 40, where
    the loop path has no image of its own due yet (replica.h:751-752; holds_an_image).
    A follower that is down while the leader compacts past it gets the image
    (InstallSnapshot), restores the books from it, and from then on applies the
    same entries with the same results: its log segment (starting at logs.base)
    matches the leader's logs at that offset. A full restart then restores every
    replica from its own image and replays only the entries after it, keeping the
    log files byte for byte."""
    every = 40
    c = image_cluster(tmp_path, ["--snapshot-every", str(every), "--keep-history", *fsync], image)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        assert all(x.image_on_loop == bool(image) for x in answered(c))
        over = bool(SYNCS_AND_RENAMES & set(fsync))
        assert all(x.raft_rename_over == over for x in answered(c)), fsync
        assert all(x.raft_pipeline == (fsync != STOP_AND_WAIT) for x in answered(c)), fsync
        # symbol k % 2 with side k % 2: buys rest on symbol 0, sells on symbol 1,
        # so the books (and the image) grow; cancels below exercise the restored ids.
        # Leadership can move on a loaded machine (CI run 47419423000 failed here
        # with "not leader"); follow it, as a client would.
        for k in range(1, 201):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        # Not "every replica took an image": a replica sent the leader's image near the
        # last entry has none of its own due (CI run 51796430124 failed this wait at
        # 8ca9afd under the old condition; its diagnose() did not print which replica).
        wait_for(
            lambda: all(holds_an_image(x, every) for x in answered(c)),
            "a replica holds no image, or none of its own when one was due",
            c,
        )
        # The old raft.snap and raft.log are unlinked a little after the swap.
        wait_for(lambda: not old_files(tmp_path), "old files were left behind", c)
        follower = (leader + 1) % 3
        behind = c.answer(follower).commit_index
        c.kill(follower)
        for k in range(201, 401):
            submit_following_leader(c, k)
        # The follower's next entry is gone from the leader's log.
        wait_for(lambda: c.answer(c.leader()).snapshot_index > behind, "no compaction", c)
        c.start(follower)
        c.wait_converged(timeout=15)
        assert c.answer(follower).snapshots_installed >= 1
        if over_tcp(fsync):  # the image went by Step, everything else by TCP
            xs = answered(c)
            assert sum(x.step_calls for x in xs) >= 1, c.diagnose()
            assert all(x.pipe_opens == 0 for x in xs), c.diagnose()
            assert c.answer(follower).raft_tcp_accepted >= 1, c.diagnose()
        # Cancels of orders placed before the image: the restored books know them.
        for k in range(1, 41):
            cancel = pb.OrderRequest(kind=1, symbol=k % 2, order_id=k, account=1)
            ev = call_following_leader(c, cancel)
            assert ev is None or ev[0].type == CANCELLED, f"cancel {k}: {ev}"
        for k in range(401, 451):
            submit_following_leader(c, k)
        c.wait_converged()
        follower_info = c.answer(follower)
        assert follower_info.snapshots_installed >= 1
    finally:
        killed = c.stop()
    assert not killed, killed
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    bases = [log_base(tmp_path / f"r{i}") for i in range(3)]
    assert bases[follower] != (0, 0)
    # A replica that never installed an image holds the full logs; every other one's
    # segment must match them from its own base. Not only the killed follower may
    # install one: under load a lagging live follower can be sent an image too
    # (stress run 47633860218, whole-module iteration 62: r2, never restarted).
    full = [i for i in range(3) if bases[i] == (0, 0)]
    assert full, c.explain()
    ref_in, ref_ev = inputs[full[0]], events[full[0]]
    for i in range(3):
        assert ref_in[bases[i][0] * 48 :] == inputs[i], c.explain()
        assert ref_ev[bases[i][1] * 48 :] == events[i], c.explain()
    cancelled = accepted_counts(ref_ev, CANCELLED)
    assert all(cancelled.get(k) == 1 for k in range(1, 41)), cancelled
    bm, be = bases[follower]
    # With --keep-history the history it had before the install is kept, not
    # truncated: the segment from 0 (its first) sits under its own base and
    # matches the others there.
    fd = tmp_path / f"r{follower}"
    kept_in, kept_ev = (fd / "input.0.bin").read_bytes(), (fd / "events.0.bin").read_bytes()
    assert 0 < len(kept_in) <= bm * 48 and ref_in[: len(kept_in)] == kept_in
    assert 0 < len(kept_ev) <= be * 48 and ref_ev[: len(kept_ev)] == kept_ev
    out = tmp_path / "re.bin"
    subprocess.run(
        [
            str(REPLAY),
            str(tmp_path / f"r{full[0]}" / "input.bin"),
            "--symbols",
            "2",
            "--out",
            str(out),
        ],
        check=True,
        capture_output=True,
    )
    assert out.read_bytes() == ref_ev
    # What each replica holds at the stop: its last raft.log index and its image's.
    if not STORE:
        last = [
            len(e) + b for b, e in (raft_entries(tmp_path / f"r{i}" / "raft.log") for i in range(3))
        ]
        snaps = [snapshot_file_index(tmp_path / f"r{i}" / "raft.snap") for i in range(3)]
    else:  # the rkv store: the same two numbers, as each replica's load() reads them back
        since = [(tmp_path / f"r{i}" / "stderr.log").stat().st_size for i in range(3)]
    # Restart everyone: each restores its own image and replays only the tail.
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        c.wait_converged()
        assert all(c.answer(i).snapshot_index > 0 for i in range(3))
        if STORE:
            last, snaps = restored_from_store(tmp_path, since)
    finally:
        killed = c.stop()
    assert not killed, killed
    # Every replica keeps its log files byte for byte, but one case: a replica that
    # stopped without entries another replica's image already covers can only be
    # sent that image (CI run 49835060980: r2 stopped with entries to 492, r1
    # restored its image at 493 and led). That one's new segment is the logs from
    # its new base.
    after_in, after_ev = c.logs("input.bin"), c.logs("events.bin")
    after = [log_base(tmp_path / f"r{i}") for i in range(3)]
    for i in range(3):
        if after[i] == bases[i]:
            assert after_in[i] == inputs[i] and after_ev[i] == events[i], c.explain()
            continue
        behind = [j for j in range(3) if j != i and last[i] < snaps[j]]
        assert behind, (i, bases, after, last, snaps, c.explain())
        assert ref_in[after[i][0] * 48 :] == after_in[i], c.explain()
        assert ref_ev[after[i][1] * 48 :] == after_ev[i], c.explain()
    check_image_path(tmp_path, image)


@pytest.mark.parametrize(
    "phase,want",
    [
        pytest.param([], [0, 13, 26], id="staggered"),
        pytest.param(["--image-phase", "0"], [0, 0, 0], id="phase-0"),
    ],
)
def test_replicas_take_their_images_at_their_own_phase(tmp_path, phase, want):
    """--snapshot-every 40 on the image thread: replica i of 3 takes its images at
    the indexes congruent to i * 40 // 3 modulo 40, so no two replicas work on an
    image at the same index. --image-phase 0 on every replica puts them all back at
    the multiples of 40. Every image is still checked against the live state."""
    c = image_cluster(tmp_path, ["--snapshot-every", "40", *phase], [])
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        assert [c.answer(i).image_phase for i in range(3)] == want
        for k in range(1, 161):
            submit_following_leader(c, k)
        c.wait_converged()
        wait_for(
            lambda: all(x.snapshots_taken >= 2 for x in answered(c)),
            "a replica took fewer than 2 images",
            c,
        )
        own = 0
        for i in range(3):
            x = c.answer(i)
            if x.snapshots_installed:  # then its image may be the leader's
                continue
            assert x.snapshot_index % 40 == want[i], f"replica {i}: {x.snapshot_index}"
            own += 1
        assert own >= 2  # the leader, at least, installs nothing
    finally:
        killed = c.stop()
    assert not killed, killed
    check_image_path(tmp_path, [])


@FILE_ONLY
@RENAME_PATHS
def test_a_stop_right_after_an_image_is_stored_keeps_the_logs_it_covers(tmp_path, rename):
    """The image thread stores raft.snap itself, so a replica can stop with the image
    stored and nothing else done about it. A restart from an image keeps the prefix
    of input.bin and events.bin the image covers, and starts a new segment
    (logs.base) if the files are shorter: so that prefix is flushed before the image
    is stored. EXCHANGE_TEST_EXIT_AFTER_PUBLISH stops replica 1 with _Exit, which
    flushes nothing, right after its first image (index 13 of every 40) is stored.
    Restarted, it has its whole history, and it takes no image until its next
    scheduled index. Both ways of storing the image: unsynced into a free name, and
    synced and renamed over (--raft-rename-over); and both ways of replicating."""
    stop_at_image = {**VERIFY_IMAGES, "EXCHANGE_TEST_EXIT_AFTER_PUBLISH": "1"}
    c = Cluster(
        tmp_path,
        extra=["--snapshot-every", "40", *rename],
        env=lambda i: stop_at_image if i == 1 else VERIFY_IMAGES,
    )
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        assert c.answer(1).image_phase == 13
        k = 0
        while c.procs[1].poll() is None:
            assert k < 20, f"replica 1 stored no image in {k} orders\n{c.diagnose()}"
            k += 1
            submit_following_leader(c, k)
            if k >= 11:  # index 13 is near: the image is stored a little after it
                with contextlib.suppress(subprocess.TimeoutExpired):
                    c.procs[1].wait(timeout=0.5)
        assert c.procs[1].returncode == 5, c.diagnose()
        c.procs[1] = None
        d = tmp_path / "r1"
        assert (d / "raft.snap").is_file()
        assert not list(d.glob("raft.snap.*.staged"))
        assert not (d / "raft.snap.old").exists()

        c.env = lambda i: VERIFY_IMAGES
        c.start(1)
        for j in range(k + 1, k + 5):
            submit_following_leader(c, j)
        c.wait_converged()
        x = c.answer(1)
        assert x.snapshots_installed == 0, c.diagnose()
        assert log_base(d) == (0, 0), "replica 1 lost the history before its image"
        # restored at 13, its next image is due at 53: none yet, and none off phase
        assert (x.snapshot_index, x.snapshots_taken) == (13, 0), c.diagnose()
        assert x.messages >= k + 4  # counted from the first record, like the files
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_the_old_log_is_unlinked_when_nothing_follows_the_image(tmp_path):
    """After an image the loop rewrites raft.log into a free name and leaves the old
    file to the image thread. That thread otherwise wakes for new entries, so the
    rewrite has to wake it: here replica 1's image (index 13 of every 40) is of the
    last entry the group commits, and nothing follows it."""
    c = image_cluster(tmp_path, ["--snapshot-every", "40"], [])
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        k = 0
        while True:
            wait_for(lambda: len({x.commit_index for x in answered(c)}) == 1, "no agreement", c)
            at = c.answer(1).commit_index
            if at % 40 == 13:
                break
            assert k < 100, f"the commit index never stood at replica 1's phase\n{c.diagnose()}"
            k += 1
            submit_following_leader(c, k)
        wait_for(lambda: c.answer(1).snapshot_index == at, "replica 1 took no image", c)
        d = tmp_path / "r1"
        wait_for(lambda: not list(d.glob("raft.log.old.*")), "the old log was left behind", c, 5.0)
        assert log_base(d) == (0, 0)
        assert c.answer(1).commit_index == at, "an entry followed the image"
    finally:
        killed = c.stop()
    assert not killed, killed


STAGES = [
    "pass",
    "step",
    "append",
    "rewrite",
    "send",
    "apply",
    "queue",
    "commit",
    "rewrite_queued",
    "hold",
    "call",
]
# A replica with a log directory also reports its store's parts of each rewrite.
REWRITE_PARTS = [
    f"rewrite_{p}" for p in ("close", "create", "write", "flush", "aside", "rename", "open", "cpu")
]
# and its syncs and raft.log extensions (raft::StoreSyncStats, raft/stage_stats.h)
STORE_PARTS = ["extensions", "extension_stalls", "fdatasyncs"]


@FILES
def test_info_reports_the_loops_time_per_step(tmp_path, files):
    """Info.raft_stages: each step of the Raft loop with a count, a total and a
    histogram. The per-proposal steps (queue, commit) count on the leader only, one
    per order it answered; every replica appended and applied the orders. The v2 file
    store adds its syncs and extensions."""
    c = Cluster(tmp_path, extra=files)
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        k = 25
        for j in range(1, k + 1):
            at, ev = submit_following_leader(c, j, start=lead)
            assert at == lead and ev is not None, c.diagnose()
        wait_for(lambda: len({x.commit_index for x in answered(c)}) == 1, "no agreement", c)
        wait_for(lambda: all(x.messages == k for x in answered(c)), "not all applied", c)
        for i in range(3):
            x = c.answer(i)
            st = {s.name: s for s in x.raft_stages}
            store = STORE_PARTS if on_v2(files) and not STORE else []
            if STORE:  # rkv: no rewrite profile (RkvLogStore::rewrite_profile() is null)
                assert [s.name for s in x.raft_stages] == STAGES
            else:
                assert [s.name for s in x.raft_stages] == STAGES + REWRITE_PARTS + store
            for s in x.raft_stages:
                assert len(s.hist) == 24 and sum(s.hist) == s.count, (i, s)
                assert (s.sum_ns > 0) == (s.count > 0), (i, s)
            # a pass in flight has counted its step and not yet itself
            assert 0 <= st["step"].count - st["pass"].count <= 1 and st["pass"].count > 0
            assert st["pass"].sum_ns >= st["append"].sum_ns + st["apply"].sum_ns
            assert 1 <= st["append"].count <= st["pass"].count
            assert 1 <= st["apply"].count <= st["pass"].count
            assert 1 <= st["send"].count <= st["pass"].count
            assert st["rewrite"].count == 0  # no image, no conflict
            assert st["rewrite_queued"].count == 0  # read around each rewrite only
            # every message a sender put on the wire waited once (hold). Over Raft TCP
            # (this cluster's transport) a sender sends its whole batch in one call,
            # and a batch can hold several messages: a heartbeat built before the
            # follower's answer does not merge into the append ahead of it
            # (raft/outbox.h), so calls count sends, not messages
            assert 0 < st["call"].count <= st["hold"].count
            assert x.appends_sent + x.appends_coalesced <= x.appends_built
            assert x.entries_sent <= x.entries_built
            if i == lead:
                # each order reaches each follower at least once
                assert x.entries_sent >= 2 * k and x.appends_sent >= 2
                assert st["queue"].count == st["commit"].count == k, (i, st)
                # an order waits at least as long for its commit as the leader's
                # own append of it took
                assert st["commit"].sum_ns > 0
            else:
                assert x.entries_built == 0  # a follower's AppendEntries carry nothing
                assert st["queue"].count == st["commit"].count == 0, (i, st)
    finally:
        killed = c.stop()
    assert not killed, killed


def run_orders(c: Cluster, lead: int, first: int, n: int, follow: bool = False) -> None:
    """n orders through the leader, which must keep its seat, then every replica
    has applied them and nothing is left to send. With follow, the orders follow
    the leader if it moves; a retry across the move can then log an order twice
    (the second Rejected as a duplicate, see submit_following_leader)."""
    for j in range(first, first + n):
        at, ev = submit_following_leader(c, j, start=lead)
        assert follow or (at == lead and ev is not None), c.diagnose()
        lead = at
    want = first + n - 1

    def applied(xs) -> bool:
        if not follow:
            return all(x.messages == want for x in xs)
        return len({x.messages for x in xs}) == 1 and xs[0].messages >= want

    wait_for(lambda: applied(answered(c)), "not all applied", c)
    wait_for(lambda: len({x.commit_index for x in answered(c)}) == 1, "no agreement", c)


def burst(c: Cluster, lead: int, first: int, n: int = 50) -> int:
    """n orders to the leader at once, so that several reach its loop in one pass.
    Returns the next unused order id."""
    reqs = [
        pb.OrderRequest(kind=0, side=k % 2, symbol=k % 2, order_id=k, account=1, price=100, qty=1)
        for k in range(first, first + n)
    ]
    futures = [c.stubs[lead].Submit.future(r, timeout=5.0) for r in reqs]
    for f in futures:
        assert f.result().events[0].type == ACCEPTED, c.diagnose()
    return first + n


@REPLICATION_PATHS
def test_info_reports_which_way_a_replica_replicates(tmp_path, path):
    """Pipelined, the leader copies each order into one AppendEntries per follower
    and sends it once: 2 entries per order, one at a time or 50 at once, and no
    unary call. Stop-and-wait copies the unanswered window again for every order
    and makes a unary call per message. Counted over a stretch in which no stream
    was opened and no send failed (the election before it has both)."""
    c = Cluster(tmp_path, extra=path)
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 20)
        before = answered(c)
        run_orders(c, lead, 21, 60)
        nxt = 81
        for _ in range(4):
            nxt = burst(c, lead, nxt)
        k = nxt - 21
        wait_for(lambda: all(x.messages == nxt - 1 for x in answered(c)), "not all applied", c)
        wait_for(lambda: len({x.commit_index for x in answered(c)}) == 1, "no agreement", c)
        after = answered(c)
        assert [x.raft_pipeline for x in after] == [path != STOP_AND_WAIT] * 3
        b, a = before[lead], after[lead]
        built, sent = a.entries_built - b.entries_built, a.entries_sent - b.entries_sent
        calls = [y.step_calls - x.step_calls for x, y in zip(before, after, strict=True)]
        if path == STOP_AND_WAIT:
            assert all(x.pipe_opens == 0 and x.answers_merged == 0 for x in after)
            assert built > 2 * k and sent >= 2 * k  # the bursts: windows copied again
            assert all(n > 0 for n in calls), calls
        else:
            assert calls == [0, 0, 0]
            if over_tcp(path):  # no stream; a connection to each peer instead
                assert all(x.pipe_opens == 0 for x in after)
                assert all(x.raft_tcp_connects >= 1 and x.raft_tcp_accepted >= 1 for x in after)
            else:
                assert all(x.pipe_opens >= 1 for x in after)  # at least the one to the leader
                assert all(x.raft_tcp_connects == 0 == x.raft_tcp_accepted for x in after)
            quiet = all(
                (y.pipe_opens, y.raft_tcp_connects, y.step_failures)
                == (x.pipe_opens, x.raft_tcp_connects, x.step_failures)
                for x, y in zip(before, after, strict=True)
            )
            if quiet:
                assert (built, sent) == (2 * k, 2 * k), c.diagnose()
            else:  # a stream was cut (a stalled machine): what it carried is sent again
                assert built >= 2 * k and sent >= 2 * k
            for i, x in enumerate(after):
                if i != lead:
                    assert x.entries_built == 0
    finally:
        killed = c.stop()
    assert not killed, killed


@TRANSPORTS
def test_a_sender_merges_the_answers_it_finds_queued(tmp_path, transport):
    """A follower answers each AppendEntries. Answers that wait together for its
    sender go out as one (Info.answers_merged). Bursts until one does: it takes two
    messages from the leader inside one pass of the follower's loop."""
    c = Cluster(tmp_path, extra=transport)
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        nxt = 1
        for _ in range(40):
            nxt = burst(c, lead, nxt)
            if sum(x.answers_merged for x in answered(c)) > 0:
                break
        assert sum(x.answers_merged for x in answered(c)) > 0, c.diagnose()
        wait_for(lambda: all(x.messages == nxt - 1 for x in answered(c)), "not all applied", c)
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def test_replicas_on_both_paths_form_one_group(tmp_path):
    """One replica on --raft-stop-and-wait with two pipelined ones: whichever leads,
    the others follow it, across a leader kill and its return."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.extra = STOP_AND_WAIT if i == 0 else []
        c.start(i)
    try:
        lead = c.leader()
        assert [x.raft_pipeline for x in answered(c)] == [False, True, True]
        for k in range(1, 101):
            submit_following_leader(c, k)
        c.wait_converged()
        lead = c.leader()
        c.kill(lead)
        for k in range(101, 201):
            submit_following_leader(c, k)
        c.extra = STOP_AND_WAIT if lead == 0 else []
        c.start(lead)
        for k in range(201, 251):
            submit_following_leader(c, k)
        c.wait_converged()
        assert all(x.messages == 250 for x in answered(c)), c.diagnose()
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def test_a_peer_without_the_stream_is_sent_unary_calls(tmp_path):
    """A build from before Raft.Pipe answers it UNIMPLEMENTED
    (EXCHANGE_TEST_NO_PIPE makes a replica do the same). A follower is restarted
    as one. The leader notices at its first write to it and sends it Step calls
    from then on, so it stops opening streams to it; the follower catches up from
    those calls. Its own messages go by stream: its peers have Pipe."""
    old: set[int] = set()
    c = Cluster(
        tmp_path, extra=GRPC, env=lambda i: {"EXCHANGE_TEST_NO_PIPE": "1"} if i in old else {}
    )
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 10)
        follower = (lead + 1) % 3
        c.kill(follower)
        old.add(follower)
        for j in range(11, 31):
            at, ev = submit_following_leader(c, j, start=lead)
            assert at == lead and ev is not None, c.diagnose()
        c.start(follower)
        wait_for(lambda: all(x.messages == 30 for x in answered(c)), "it did not catch up", c)
        before = answered(c)
        run_orders(c, lead, 31, 30)
        after = answered(c)
        # Each new entry went once to each follower, none failed, and no stream was
        # opened, so the old follower's 30 (it applied them: run_orders) went by
        # Step calls. Not one call per order: a sender merges the appends it finds
        # queued behind a call (26 calls carried them in a CI run).
        assert after[lead].entries_sent == before[lead].entries_sent + 2 * 30, c.diagnose()
        assert after[lead].step_calls > before[lead].step_calls, c.diagnose()
        assert after[lead].pipe_opens == before[lead].pipe_opens, c.diagnose()
        assert after[lead].step_failures == before[lead].step_failures, c.diagnose()
        assert after[follower].step_calls == 0, c.diagnose()
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def call_hist(x) -> list[int]:
    """Info's histogram of how long each send took (one stream write or one unary
    call): bucket b counts the ones of 2^(b-1) to 2^b us."""
    return list({s.name: s for s in x.raft_stages}["call"].hist)


HALF_SECOND = 20  # the first bucket whose sends all took 524 ms or longer


@TRANSPORTS
def test_a_stopped_follower_does_not_hold_the_others_and_catches_up(tmp_path, transport):
    """SIGSTOP a follower: its process reads nothing, so the leader's stream to it
    fills and a write stops (after about 1 KiB here, EXCHANGE_TEST_SMALL_WINDOWS;
    megabytes otherwise). The loop cancels a write that has not returned after
    100 ms, which counts as a failed send, and the leader keeps committing through
    the other follower. Running again, the follower catches up.

    Over TCP no write stops here: the pipeline window holds the unanswered
    entries to a few KiB, which the sockets take (the abort of a send that does
    not return is tested in tests/raft_tcp_test.cpp). The rest holds the same."""
    c = Cluster(tmp_path, extra=transport, env=lambda i: {"EXCHANGE_TEST_SMALL_WINDOWS": "1"})
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 20)
        stopped = (lead + 1) % 3
        failed = c.answer(lead).step_failures
        procstop.sigstop(c.procs[stopped])  # returns once it has stopped: kill() returns before
        try:
            nxt = 21
            for _ in range(6):
                nxt = burst(c, lead, nxt)
            if not over_tcp(transport):
                wait_for(
                    lambda: c.answer(lead).step_failures >= failed + 3,
                    "no stopped write was cancelled",
                    c,
                    5.0,
                )
            x = c.answer(lead)
            assert x.role == "leader", c.diagnose()
            assert sum(call_hist(x)[HALF_SECOND:]) == 0, call_hist(x)
        finally:
            c.procs[stopped].send_signal(signal.SIGCONT)
        wait_for(
            lambda: all(x.messages == nxt - 1 for x in answered(c)), "it did not catch up", c, 20.0
        )
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def silent_listener(port: int, rcvbuf: int = 0) -> socket.socket:
    """A socket listening on 127.0.0.1:port that never accepts: the kernel completes
    connections and takes bytes into their buffers (rcvbuf, if set, before listen),
    and nothing reads them."""
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.bind(("127.0.0.1", port))
    s.listen(64)
    return s


@pytest.mark.parametrize(
    "stuck_ms", [pytest.param(None, id="watchdog"), pytest.param(600000, id="stop")]
)
def test_a_tcp_peer_that_never_reads_holds_nothing(tmp_path, stuck_ms):
    """--raft-tcp, replica 2's addresses take connections and read nothing (small
    buffers on both ends). The leader's messages to it fill the connection until a
    send stops. With the loop's watchdog the stopped send is ended after 100 ms, a
    failed send, and the next one connects again: failures keep coming, no send
    takes half a second, and the two replicas commit. With the watchdog set to ten
    minutes the send stays stopped (Info.raft_send_busy_ms shows it), and told to
    stop the leader stops all the same: stop() aborts its senders' connections.
    (So does TCP_USER_TIMEOUT: on Linux a peer that reads nothing for its 2 s is
    dropped, so [stop] sets it to ten minutes too.)"""
    env = {"EXCHANGE_TEST_SMALL_WINDOWS": "1"}
    if stuck_ms:
        env["EXCHANGE_TEST_PIPE_STUCK_MS"] = str(stuck_ms)
        env["EXCHANGE_TEST_TCP_USER_TIMEOUT_MS"] = str(stuck_ms)
    c = Cluster(tmp_path, extra=TCP, env=lambda i: env)
    silent = [silent_listener(c.ports[2]), silent_listener(c.tcp_ports[2], 4096)]
    for i in (0, 1):
        c.start(i)
    try:
        end = time.time() + 10
        while True:
            roles = [c.answer(i).role for i in (0, 1)]
            if roles.count("leader") == 1:
                break
            assert time.time() < end, c.diagnose()
            time.sleep(0.02)
        lead = roles.index("leader")
        failed = c.answer(lead).step_failures
        nxt = 1
        t_end = time.time() + 6.0
        while time.time() < t_end:
            nxt = burst(c, lead, nxt, 20)
            time.sleep(0.05)
        if stuck_ms:  # until a send to replica 2 has been stopped for a second
            t_end = time.time() + 20.0
            while c.answer(lead).raft_send_busy_ms < 1000:
                assert time.time() < t_end, "no send stopped: " + c.diagnose()
                nxt = burst(c, lead, nxt, 50)
                time.sleep(0.05)
        x = c.answer(lead)
        assert x.role == "leader", c.diagnose()
        wait_for(lambda: c.answer(1 - lead).messages == nxt - 1, "the other is behind", c)
        if stuck_ms is None:
            assert x.step_failures >= failed + 2, c.diagnose()
            assert x.raft_tcp_connects >= 3, c.diagnose()  # one to 1 - lead, two or more to 2
            assert sum(call_hist(x)[HALF_SECOND:]) == 0, call_hist(x)
        else:
            assert x.step_failures == failed, c.diagnose()  # nothing ended the stopped send
            assert c.answer(lead).raft_send_busy_ms >= 1000, c.diagnose()  # still stopped
            t0 = time.time()
            c.procs[lead].send_signal(signal.SIGTERM)
            assert c.procs[lead].wait(timeout=10) == 0
            c.procs[lead] = None
            took = time.time() - t0
            assert took < 4.0, f"the leader took {took:.2f} s to stop"
    finally:
        killed = c.stop()
        for s in silent:
            s.close()
    assert not killed, killed


@pytest.mark.parametrize(
    "tcp,extra",
    [
        pytest.param("127.0.0.1:1,127.0.0.1:2", [], id="two-for-three"),
        pytest.param("127.0.0.1:1,127.0.0.1:2,127.0.0.1:3,127.0.0.1:4", [], id="four"),
        pytest.param(
            "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3",
            ["--raft-transport", "tcp", *STOP_AND_WAIT],
            id="tcp-stop-and-wait",
        ),
        pytest.param("127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", ["--raft-transport", "udp"], id="udp"),
        pytest.param("127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", ["--raft-transport"], id="no-value"),
    ],
)
def test_raft_tcp_needs_one_address_per_replica_and_the_pipelined_path(tmp_path, tcp, extra):
    """--raft-tcp takes one address per --replicas entry; --raft-transport is tcp or
    grpc, and tcp needs the pipelined path. Anything else is a usage error (exit 2)
    before the server binds."""
    reps = "127.0.0.1:50991,127.0.0.1:50992,127.0.0.1:50993"
    p = subprocess.run(
        [str(SERVER), "--port", "50991", "--shard", "0", "--shards", "1", "--symbols", "2",
         "--log-dir", str(tmp_path), "--replicas", reps, "--replica-id", "0",
         "--raft-tcp", tcp, *extra],
        capture_output=True, text=True, timeout=10,
    )  # fmt: skip
    assert p.returncode == 2, p.stderr[-500:]
    assert "usage: exchange_server" in p.stderr
    assert not (tmp_path / "raft.log").exists()


def test_stop_and_wait_is_still_allowed_with_raft_tcp_listening(tmp_path):
    """--raft-stop-and-wait with --raft-tcp (the Cluster passes it to every replica)
    starts: the replica listens on its TCP address and sends by unary calls."""
    c = Cluster(tmp_path, extra=STOP_AND_WAIT)
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 10)
        xs = answered(c)
        assert all(not x.raft_pipeline and x.raft_tcp_connects == 0 for x in xs), c.diagnose()
    finally:
        killed = c.stop()
    assert not killed, killed


@pytest.mark.parametrize("port", ["65000", "0"])
def test_without_raft_tcp_a_port_with_no_room_for_1000_more_is_refused(tmp_path, port):
    """Without --raft-tcp each replica's TCP port is its --replicas port + 1000; when
    that is past 65535 (or the port is not a number) the server says so and exits 2
    before it binds."""
    reps = f"127.0.0.1:{port},127.0.0.1:50992,127.0.0.1:50993"
    p = subprocess.run(
        [str(SERVER), "--port", "50991", "--shard", "0", "--shards", "1", "--symbols", "2",
         "--log-dir", str(tmp_path), "--replicas", reps, "--replica-id", "1"],
        capture_output=True, text=True, timeout=10,
    )  # fmt: skip
    assert p.returncode == 2, p.stderr[-500:]
    assert f"--replicas 127.0.0.1:{port}: no Raft TCP port" in p.stderr
    assert "give --raft-tcp" in p.stderr
    assert not (tmp_path / "raft.log").exists()


def ports_with_room(n: int) -> list[int]:
    """n free ports p whose p + 1000 is free too (the derived Raft TCP port)."""
    while True:
        ps = [free_port() for _ in range(n)]
        ok = True
        for p in ps:
            if p + 1000 > 65535:
                ok = False
                continue
            with socket.socket() as s:
                try:
                    s.bind(("127.0.0.1", p + 1000))
                except OSError:
                    ok = False
        if ok and len(set(ps) | {p + 1000 for p in ps}) == 2 * n:
            return ps


def test_without_raft_tcp_each_replica_listens_on_its_port_plus_1000(tmp_path):
    """The default: no --raft-tcp, so each replica derives its Raft TCP address from
    its --replicas address (port + 1000), sends over TCP and accepts its peers'
    connections there."""
    c = Cluster(tmp_path, raft_tcp=False)
    c.ports = ports_with_room(3)
    c.addrs = [f"127.0.0.1:{p}" for p in c.ports]
    c.stubs = [rpc.ExchangeStub(grpc.insecure_channel(a, RECONNECT)) for a in c.addrs]
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 20)
        wait_for(lambda: all(x.messages == 20 for x in answered(c)), "not all applied", c)
        xs = answered(c)
        assert all(x.raft_pipeline and x.pipe_opens == 0 for x in xs), c.diagnose()
        assert all(x.raft_tcp_connects >= 1 and x.raft_tcp_accepted >= 1 for x in xs), c.diagnose()
        for p in c.ports:  # each derived port is held by its replica
            with socket.socket() as s, pytest.raises(OSError):
                s.bind(("127.0.0.1", p + 1000))
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def test_replicas_on_both_transports_form_one_group(tmp_path):
    """One replica on --raft-transport grpc with two on TCP (a rolling change of
    the default): every replica listens on TCP and serves Raft.Pipe, so whichever
    leads, the others follow it, across a leader kill and its return."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.extra = GRPC if i == 0 else []
        c.start(i)
    try:
        c.leader()
        for k in range(1, 101):
            submit_following_leader(c, k)
        c.wait_converged()
        lead = c.leader()
        c.kill(lead)
        for k in range(101, 201):
            submit_following_leader(c, k)
        c.extra = GRPC if lead == 0 else []
        c.start(lead)
        for k in range(201, 251):
            submit_following_leader(c, k)
        c.wait_converged()
        xs = answered(c)
        assert all(x.messages == 250 for x in xs), c.diagnose()
        assert xs[0].raft_tcp_connects == 0, c.diagnose()  # it sent by stream only
        assert all(x.raft_tcp_connects >= 1 for x in xs[1:]), c.diagnose()
        assert xs[0].raft_tcp_accepted >= 1, c.diagnose()  # and took its peers' TCP
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def test_a_peer_that_never_answers_its_connection_holds_nothing(tmp_path):
    """Replica 2's address takes connections and says nothing (a listening socket
    nobody accepts on). A stream to it cannot open, and the write that waits for it
    does not return: for 1 s, the connection attempt's limit, without the loop's
    cancel after 100 ms. With it no send takes half a second, each cancelled one is
    a failed send, and the two replicas commit. (gRPC: the TCP case is
    test_a_tcp_peer_that_never_reads_holds_nothing.)"""
    c = Cluster(tmp_path, extra=GRPC)
    silent = socket.socket()
    silent.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    silent.bind(("127.0.0.1", c.ports[2]))
    silent.listen(64)
    for i in (0, 1):
        c.start(i)
    try:
        end = time.time() + 10
        while True:
            roles = [c.answer(i).role for i in (0, 1)]
            if roles.count("leader") == 1:
                break
            assert time.time() < end, c.diagnose()
            time.sleep(0.02)
        lead = roles.index("leader")
        failed = c.answer(lead).step_failures
        nxt = 1
        t_end = time.time() + 2.5  # more than two connection attempts
        while time.time() < t_end:
            nxt = burst(c, lead, nxt, 20)
            time.sleep(0.05)
        x = c.answer(lead)
        assert x.role == "leader", c.diagnose()
        assert x.step_failures >= failed + 5, c.diagnose()
        assert sum(call_hist(x)[HALF_SECOND:]) == 0, call_hist(x)
        wait_for(lambda: c.answer(1 - lead).messages == nxt - 1, "the other is behind", c)
    finally:
        killed = c.stop()
        silent.close()
    assert not killed, killed


@TRANSPORTS
def test_a_replica_stops_while_a_stream_write_is_stopped(tmp_path, transport):
    """The loop's cancel is set to ten minutes here (EXCHANGE_TEST_PIPE_STUCK_MS),
    so the leader's write to a stopped follower stays stopped. Told to stop, the
    leader stops all the same: stop() cancels its senders' streams. (It takes the
    server's 2 s shutdown deadline: the stopped follower's connection to it does
    not close.)"""
    c = Cluster(
        tmp_path,
        extra=transport,
        env=lambda i: {"EXCHANGE_TEST_SMALL_WINDOWS": "1", "EXCHANGE_TEST_PIPE_STUCK_MS": "600000"},
    )
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 20)
        stopped = (lead + 1) % 3
        failed = c.answer(lead).step_failures
        procstop.sigstop(c.procs[stopped])  # returns once it has stopped: kill() returns before
        try:
            nxt = 21
            for _ in range(3):
                nxt = burst(c, lead, nxt)  # each some KiB for a stream that takes 1
            time.sleep(0.5)
            x = c.answer(lead)
            assert x.role == "leader", c.diagnose()
            assert x.step_failures == failed, c.diagnose()  # nothing cancelled it
            t0 = time.time()
            c.procs[lead].send_signal(signal.SIGTERM)
            assert c.procs[lead].wait(timeout=10) == 0
            took = time.time() - t0
            c.procs[lead] = None
            assert took < 4.0, f"the leader took {took:.2f} s to stop"
        finally:
            c.procs[stopped].send_signal(signal.SIGCONT)
    finally:
        killed = c.stop()
    assert not killed, killed


@TRANSPORTS
def test_a_replica_stops_promptly_with_its_peers_streams_open(tmp_path, transport):
    """Each live peer holds a stream open to a replica. The replica ends them when
    it is told to stop; left alone they would hold the server's shutdown until
    its 2 s deadline."""
    c = Cluster(tmp_path, extra=transport)
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 10)
        follower = (lead + 1) % 3
        t0 = time.time()
        c.procs[follower].send_signal(signal.SIGTERM)
        assert c.procs[follower].wait(timeout=10) == 0
        took = time.time() - t0
        c.procs[follower] = None
        assert took < 1.5, f"a follower took {took:.2f} s to stop"
        run_orders_after = c.leader()
        submit_following_leader(c, 11, start=run_orders_after)
    finally:
        killed = c.stop()
    assert not killed, killed


def test_a_follower_sent_the_leaders_image_takes_its_own_after_snapshot_every_more(tmp_path):
    """The case holds_an_image allows, on the loop path: a follower down for orders
    1 to 200 comes back, is sent the leader's image (at 162 or later, since the leader
    compacts once it has applied 40 past its last image) and applies the rest, under
    40 entries: it has taken no image of its own and passes. 40 more orders take it
    past its image + 40, and it takes its own (replica.h:751-752)."""
    every = 40
    c = image_cluster(tmp_path, ["--snapshot-every", str(every)], ["--image-on-loop"])
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        follower = (lead + 1) % 3
        c.kill(follower)
        for k in range(1, 201):
            submit_following_leader(c, k)
        c.start(follower)
        c.wait_converged(timeout=15)
        f = c.answer(follower)
        assert (f.snapshots_installed, f.snapshots_taken) == (1, 0), c.diagnose()
        assert f.commit_index < f.snapshot_index + every, c.diagnose()
        assert all(holds_an_image(x, every) for x in answered(c)), c.diagnose()
        for k in range(201, 201 + every):
            submit_following_leader(c, k)
        wait_for(lambda: c.answer(follower).snapshots_taken >= 1, "no image of its own", c)
        assert all(holds_an_image(x, every) for x in answered(c)), c.diagnose()
    finally:
        killed = c.stop()
    assert not killed, killed


@IMAGE_PATHS
@FSYNC_MODES
def test_snapshot_install_drops_the_replaced_log_segment_by_default(tmp_path, fsync, image):
    """Without --keep-history a follower that installs the leader's image keeps
    only the segment after it, so disk stays bounded the way memory does; that
    segment still matches the full-history replicas at its base."""
    c = image_cluster(tmp_path, ["--snapshot-every", "40", *fsync], image)
    for i in range(3):
        c.start(i)
    try:
        c.leader()  # wait out the first election
        for k in range(1, 121):
            submit_following_leader(c, k)
        c.wait_converged()
        follower = (c.leader() + 1) % 3
        behind = c.answer(follower).commit_index
        c.kill(follower)
        for k in range(121, 241):
            submit_following_leader(c, k)
        wait_for(lambda: c.answer(c.leader()).snapshot_index > behind, "no compaction", c)
        c.start(follower)
        c.wait_converged(timeout=15)
        assert c.answer(follower).snapshots_installed >= 1
    finally:
        killed = c.stop()
    assert not killed, killed
    fd = tmp_path / f"r{follower}"
    assert not list(fd.glob("input.*.bin")) and not list(fd.glob("events.*.bin"))
    bm, be = log_base(fd)
    assert bm > 0
    full = next(i for i in range(3) if log_base(tmp_path / f"r{i}") == (0, 0))
    ref_in = (tmp_path / f"r{full}" / "input.bin").read_bytes()
    ref_ev = (tmp_path / f"r{full}" / "events.bin").read_bytes()
    assert ref_in[bm * 48 :] == (fd / "input.bin").read_bytes()
    assert ref_ev[be * 48 :] == (fd / "events.bin").read_bytes()
    check_image_path(tmp_path, image)


# -- fsync off the Raft loop (--raft-fsync-async) ---------------------------------


def fsync_cluster(tmp_path: Path, flag: str) -> Cluster:
    """Three replicas that fsync their Raft log, each with a file the test writes a
    number of milliseconds into to slow that replica's disk (replica.h,
    EXCHANGE_TEST_FSYNC_DELAY_FILE): every fsync of appended entries then takes that
    much longer."""
    return Cluster(
        tmp_path,
        extra=[flag],
        env=lambda i: {"EXCHANGE_TEST_FSYNC_DELAY_FILE": str(tmp_path / f"fsync-delay-{i}")},
    )


def slow_disk(c: Cluster, i: int, ms: int) -> None:
    f = c.root / f"fsync-delay-{i}"
    tmp = f.with_suffix(".tmp")
    tmp.write_text(str(ms))
    tmp.replace(f)  # the replica never reads half a number


def answered(c: Cluster, timeout: float = 5.0) -> list:
    """Every replica's Info, each waited for by Cluster.answer (one rule)."""
    return [c.answer(i, timeout) for i in range(c.n)]


SLOW_MS = 400  # several election timeouts (50 to 85 ms)


class DiskProbe:
    """The runner's disk as a v2 replica sees it, without the test's fsync delay: a
    thread that times a 4 KiB pwrite + fdatasync into a preallocated file beside the
    replicas' dirs (what a v2 append does, file size unchanged) every few ms. When
    one of its syncs takes 20 ms or more, the disk itself was slow, and a replica's
    disk-bound pass at that time says nothing about which replica's fsync was
    delayed. (Its syncs also stall at times no replica does, e.g. this thread waiting
    for the GIL; that only makes it explain more.)"""

    STALL_NS = 20_000_000  # the slow-pass threshold

    BLOCKS = 256

    def __init__(self, path: Path, period_s: float = 0.005):
        self.path, self.period_s = path, period_s
        # (start ns, duration ns) on chaos.steady_ns, the clock of the passes' t_ns: on
        # macOS time.monotonic_ns reads another clock (CLOCK_UPTIME_RAW), days apart.
        self.samples: list[tuple[int, int]] = []
        self._stop = threading.Event()
        self._sync = getattr(os, "fdatasync", os.fsync)  # macOS has no fdatasync

    def __enter__(self) -> DiskProbe:
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        os.pwrite(self.fd, bytes(4096 * self.BLOCKS), 0)
        os.fsync(self.fd)
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        return self

    def _run(self) -> None:
        from exchange_sdk.chaos import steady_ns

        buf, k = b"\x01" * 4096, 0
        while not self._stop.is_set():
            t = steady_ns()
            os.pwrite(self.fd, buf, 4096 * (k % self.BLOCKS))
            self._sync(self.fd)
            self.samples.append((t, steady_ns() - t))
            k += 1
            self._stop.wait(self.period_s)

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self.thread.join(timeout=10)
        os.close(self.fd)

    def stalled_during(self, t0_ns: int, t1_ns: int) -> bool:
        """One of its syncs of STALL_NS or more overlapped [t0, t1]."""
        return any(s < t1_ns and s + d > t0_ns and d >= self.STALL_NS for s, d in self.samples)

    def coverage(self, t0_ns: int, t1_ns: int, pass_ns: int = 50_000_000) -> float:
        """The share of [t0, t1] at which a pass of pass_ns would overlap a stall:
        the chance that a disk-bound pass at a random time is explained."""
        spans = sorted(
            (max(t0_ns, s - pass_ns), min(t1_ns, s + d))
            for s, d in self.samples
            if d >= self.STALL_NS and s - pass_ns < t1_ns and s + d > t0_ns
        )
        covered, end = 0, t0_ns
        for a, b in spans:
            a = max(a, end)
            if b > a:
                covered, end = covered + b - a, b
        return covered / max(1, t1_ns - t0_ns)

    def summary(self) -> dict:
        ds = sorted(d for _, d in self.samples)
        return {
            "syncs": len(ds),
            "p50_ms": round(ds[len(ds) // 2] / 1e6, 2) if ds else None,
            "max_ms": round(ds[-1] / 1e6, 2) if ds else None,
            "over_20ms": sum(d >= self.STALL_NS for d in ds),
        }


def _slow_follower_run(root: Path):
    """One cluster with --raft-fsync and a 10 ms tick: 5 orders, then one follower's fsync slowed to
    40 ms for 20 orders spaced 50 ms apart, with a DiskProbe running over that window.
    Returns each replica's slow passes, the slowed replica, the window [t0, t1] on
    chaos.steady_ns, and the probe."""
    from exchange_sdk.chaos import slow_passes, steady_ns

    root.mkdir()
    # A 10 ms tick (election timeout 100 to 170 ms, not 50 to 85) so neither the
    # 40 ms appends nor the runner's own fsync stalls of 90 to 150 ms usually trigger an
    # election: PR CI 51250405586 had leadership move in both runs at the 5 ms default.
    # A 40 ms pass still overruns the next deadline by at least 30 ms (late_after below).
    c = Cluster(
        root,
        extra=["--raft-fsync", "--raft-tick-ms", "10"],
        env=lambda i: {
            "EXCHANGE_TEST_FSYNC_DELAY_FILE": str(root / f"fsync-delay-{i}"),
            "EXCHANGE_RAFT_SLOW_PASS_MS": "20",
        },
    )
    for i in range(3):
        c.start(i)
    probe = DiskProbe(root / "disk-probe")
    try:
        leader = c.leader()
        for k in range(1, 6):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        # Never replica 0, so a server that logs replica=0 on every line fails the
        # replica checks below whichever replica leads (Verifier 2's P4).
        slow = 1 if leader != 1 else 2
        with probe:
            t0 = steady_ns()
            slow_disk(c, slow, 40)
            for k in range(6, 26):  # spaced, so the slow follower appends most of them apart
                submit_following_leader(c, k, start=leader)
                time.sleep(0.05)
            c.wait_converged()
            slow_disk(c, slow, 0)
            t1 = steady_ns()
    finally:
        killed = c.stop()
    assert not killed, killed
    passes = {i: slow_passes(root / f"r{i}" / "stderr.log") for i in range(3)}
    for i in range(3):  # each replica logs its own id
        assert all(p["replica"] == i for p in passes[i]), (i, passes[i][:3])
    return passes, slow, t0, t1, probe


def _disk_bound_in(passes, t0, t1):
    return [p for p in passes if p["append_us"] >= 40_000 and t0 <= p["t_ns"] <= t1]


def _follower_disk_bound_in(passes, t0, t1):
    return [p for p in _disk_bound_in(passes, t0, t1) if p["role"] == "F"]


# The most unexplained disk-bound passes a replica that was not slowed may log in the
# window (test_a_slow_disk_shows_as_slow_append_passes_of_that_replica_only).
OTHER_DISK_BOUND_MAX = 2


def test_the_disk_probe_times_its_syncs_on_the_passes_clock(tmp_path):
    """DiskProbe stamps its syncs on chaos.steady_ns, the clock of a slow pass's t_ns,
    so a stall it saw explains a pass at the same time. It stamped them with
    time.monotonic_ns, which on macOS is another clock (Verifier 1 on PR 177: 682,965 s
    apart on the Mac), so there it explained nothing and never skipped."""
    from exchange_sdk.chaos import steady_ns

    a = steady_ns()
    with DiskProbe(tmp_path / "probe") as probe:
        time.sleep(0.05)
    b = steady_ns()
    assert probe.samples and all(a <= s and s + d <= b for s, d in probe.samples), (a, b)
    s = probe.samples[len(probe.samples) // 2][0]
    probe.samples.append((s, DiskProbe.STALL_NS))  # a stall the disk had then
    assert probe.stalled_during(s - 1_000_000, s + 1_000_000)
    assert not probe.stalled_during(b + 10**9, b + 2 * 10**9)
    assert probe.coverage(a, b) > 0


@FILE_ONLY
def test_a_slow_disk_shows_as_slow_append_passes_of_that_replica_only(tmp_path):
    """EXCHANGE_RAFT_SLOW_PASS_MS (raft/slow_pass.h): with --raft-fsync and one
    follower's fsync slowed to 40 ms, that follower logs passes of at least 40 ms
    whose largest part is the append, as a follower (role F), timed on the clock the
    chaos harness reads (chaos.steady_ns), and the pass after each wakes late by about
    as much (late_us repeats the overrun; it does not add to it). While the disk is
    slow each other replica logs at most OTHER_DISK_BOUND_MAX (2) such passes that
    the runner's own disk does not explain.

    A DiskProbe in the test process syncs beside the replicas every 5 ms over the
    window. A pass during which one of its syncs took 20 ms or more is explained: the
    disk itself was slow then, and every replica's fsync with it. Such passes are not
    judged, on any replica. The old rule (at most one disk-bound pass per other
    replica, one retry on a fresh cluster) failed PR 174's grpc-build (run
    51564357852) on two runs in which the replicas that were not slowed logged
    passes of 60 and 67 ms, and it failed every attempt under a dd fdatasync loop
    (offload 51582396764: 15 of 15).

    A run is unusable when the slowed follower logged fewer than 5 follower passes
    (leadership moved early: under CI load it can win an election mid-window, PR CI
    51237848516, 51250405586; only its passes as a follower count), or when the
    probe's stalls cover over half the window (DiskProbe.coverage), so that a server
    charging the slowed disk to every replica would be explained away by chance. Up
    to 3 runs, each on a fresh cluster, until one is usable; the first usable run
    decides. If the only problem was the disk in all 3, the test is skipped with the
    probe's figures (no verdict, never a pass).

    In a usable run each other replica may log at most 2 unexplained disk-bound
    passes; the slowed follower logs 20 when all its appends are apart. The most on
    a replica that was not slowed in any usable run measured is 2: once in 210
    noise-free attempts (98 and 58 ms, offload 51576806142 to 51576919137, the probe
    quiet; its cause is not known) and once in Verifier 1's 40; none in the 180
    diagnostics runs of offload 51582396764. A server that charges the slow append
    to every replica (20 on each) fails; so does one that charges it to the other
    follower on 3 or more of the 20 orders, when the disk does not stall in the
    window. A pass during a probe stall is excused, so a leak's passes can be too:
    K=3 such orders passed 4 of 10 runs and 1 of 8 under stalls (offload 51591168917,
    Verifier 1's 51594649280), and K=5 was caught 16 of 16. A server that logs the
    slow append under another replica leaves the slowed follower without passes and
    fails; so does one that logs the wrong role or part."""
    tried, run = [], None
    for name in "abc":  # a fresh cluster until one run is usable (no verdict before)
        passes, slow, t0, t1, probe = _slow_follower_run(tmp_path / name)
        mine = _follower_disk_bound_in(passes[slow], t0, t1)
        cover = probe.coverage(t0, t1)
        tried.append({"follower_passes": len(mine), "cover": round(cover, 3), **probe.summary()})
        if len(mine) >= 5 and cover <= 0.5:
            run = (passes, slow, t0, t1, mine, probe)
            break
    if run is None:
        if any(x["follower_passes"] >= 5 for x in tried):
            pytest.skip(f"the runner's disk stalled over half the window in all 3 runs: {tried}")
        raise AssertionError(("fewer than 5 follower passes in the window in 3 runs", tried))
    for i, ps in _judge_slow_disk_run(*run).items():
        assert len(ps) <= OTHER_DISK_BOUND_MAX, (i, len(run[4]), ps, tried)


def _judge_slow_disk_run(passes, slow, t0, t1, mine, probe) -> dict:
    """Asserts on the slowed follower's passes; returns each other replica's
    disk-bound passes that the probe does not explain."""

    def explained(p):
        return probe.stalled_during(p["t_ns"], p["t_ns"] + 1000 * p["pass_us"])

    for p in mine:
        if explained(p):
            continue
        named = {
            k: v
            for k, v in p.items()
            if k.endswith("_us") and k not in ("late_us", "pass_us", "cpu_us")
        }
        assert max(named, key=named.get) == "append_us", p
        assert p["pass_us"] >= p["append_us"] and p["replica"] == slow, p
        assert p["cpu_us"] < p["append_us"] / 2, p  # the append waited (the hook sleeps)
    # The loop's next deadline falls within a tick of when the long pass began, so its
    # next wake is late by about that pass. Not every disk-bound pass is followed by a
    # logged one (a message can arrive just as it ends), hence at least half of them.
    ps = passes[slow]
    late_after = [
        ps[k + 1]["late_us"] >= p["append_us"] / 2
        for k, p in enumerate(ps[:-1])
        if p["append_us"] >= 40_000 and p["role"] == "F" and t0 <= p["t_ns"] <= t1
    ]
    assert sum(late_after) * 2 >= len(late_after) >= 4, (late_after, ps[:6])
    theirs = {
        i: [p for p in _disk_bound_in(passes[i], t0, t1) if not explained(p)]
        for i in range(3)
        if i != slow
    }
    return theirs


@FILE_ONLY
def test_a_leader_with_a_slow_disk_keeps_its_seat_with_fsync_off_the_loop(tmp_path):
    """--raft-fsync-async: the leader's loop writes an entry and sends it at once; a
    second thread syncs. So while the leader's fsync takes 400 ms its heartbeats keep
    their schedule, nobody campaigns, and orders commit through the two followers'
    disks without waiting for the leader's."""
    c = fsync_cluster(tmp_path, "--raft-fsync-async")
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        term = answered(c)[leader].term
        slow_disk(c, leader, SLOW_MS)
        t = time.monotonic()
        for k in range(11, 31):
            ev = submit(c.stubs[leader], k, timeout=5.0)  # the leader itself answers every one
            assert ev[0].type == ACCEPTED, ev
        took = time.monotonic() - t
        infos = answered(c)
        seen = [(x.role, x.term) for x in infos]
        assert infos[leader].role == "leader" and {x.term for x in infos} == {term}, seen
        # 20 orders, each written while the leader's last 400 ms fsync was still
        # running: waiting for that disk would take 8 s
        assert took < 20 * SLOW_MS / 1000 / 2, took
        slow_disk(c, leader, 0)
        c.wait_converged()
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_a_leader_with_a_slow_disk_loses_its_seat_with_fsync_on_the_loop(tmp_path):
    """The stall the flag above removes, so that test cannot pass by the hook doing
    nothing: with --raft-fsync the loop itself waits for the disk before anything
    leaves, the leader is silent for 400 ms, and the followers elect one of
    themselves. Orders still all commit (the client follows the leader)."""
    c = fsync_cluster(tmp_path, "--raft-fsync")
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        term = answered(c)[leader].term
        slow_disk(c, leader, SLOW_MS)
        moved = False
        for k in range(11, 41):
            submit_following_leader(c, k, timeout=10.0)
            if max(x.term for x in answered(c)) > term:
                moved = True
                break
        assert moved, f"30 orders through a leader with a {SLOW_MS} ms fsync and no election"
        slow_disk(c, leader, 0)
        c.wait_converged()
    finally:
        killed = c.stop()
    assert not killed, killed


@FILE_ONLY
def test_with_fsync_off_the_loop_an_order_still_waits_for_two_disks(tmp_path):
    """An entry is committed once two of the three replicas have it on disk, the
    leader's own disk counting like any other. With two slow disks, whichever two,
    an order takes at least one slow fsync; a follower that acknowledged what it
    had only written, or a leader that counted itself before its own fsync
    returned, would answer at once."""
    c = fsync_cluster(tmp_path, "--raft-fsync-async")
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        f1, f2 = [(leader + d) % 3 for d in (1, 2)]
        floor = 0.75 * SLOW_MS / 1000
        for slow, k in (((f1, f2), 11), ((leader, f2), 12), ((leader, f1), 13)):
            for i in range(3):
                slow_disk(c, i, SLOW_MS if i in slow else 0)
            time.sleep(0.05)  # an fsync already past its read of the file is a fast one
            t = time.monotonic()
            ev = submit(c.stubs[leader], k, timeout=10.0)
            took = time.monotonic() - t
            assert ev[0].type == ACCEPTED, ev
            assert took >= floor, f"slow disks {slow}: answered in {took:.3f} s"
        for i in range(3):
            slow_disk(c, i, 0)
        c.wait_converged()
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


def test_an_installed_image_ends_market_data_streams_with_the_dropped_flag(tmp_path):
    """A follower that installs the leader's image replaces the state its market-data
    streams were following (restore() resets the shared MdLog): each stream ends with
    the dropped flag instead of jumping to the new state, so its client resubscribes
    and gets a fresh snapshot. The follower is stopped (SIGSTOP, its stream stays
    connected) while the leader compacts past it, so it can only catch up by image:
    with a window of 8 the leader has sent it at most 8 of the entries it missed.
    (With the default window all 120 would be waiting in its socket.)"""
    c = Cluster(tmp_path, extra=["--snapshot-every", "40", "--raft-pipeline-window", "8"])
    for i in range(3):
        c.start(i)
    call = None
    try:
        leader = c.leader()
        follower = (leader + 1) % 3
        for k in range(1, 41):
            submit_following_leader(c, k)
        c.wait_converged()
        batches: list[tuple[int, int]] = []  # (flags, updates)
        ended = threading.Event()
        call = c.stubs[follower].SubscribeMarketData(pb.MarketDataRequest())

        def read() -> None:
            try:
                for b in call:
                    batches.append((b.flags, len(b.updates)))
            except grpc.RpcError:
                pass
            finally:
                ended.set()

        threading.Thread(target=read, daemon=True).start()
        end = time.time() + 5
        while not batches and time.time() < end:
            time.sleep(0.01)
        assert batches, "no snapshot from the follower"
        procstop.sigstop(c.procs[follower])  # returns once it has stopped: kill() returns before
        try:
            for k in range(41, 161):
                # from the leader: starting at the stopped follower cost each call
                # submit()'s 1 s deadline (124 s in 2 of 10 loaded runs, 2026-12-10)
                submit_following_leader(c, k, start=leader)
        finally:
            c.procs[follower].send_signal(signal.SIGCONT)
        c.wait_converged(timeout=15)
        assert c.answer(follower).snapshots_installed >= 1, c.diagnose()
        # The image went by a unary call: the only kind a pipelined group makes.
        assert sum(x.step_calls for x in answered(c)) >= 1, c.diagnose()
        assert ended.wait(5.0), f"the stream outlived the restore: {batches[-5:]}"
        assert batches[-1] == (1, 0), batches[-5:]
        assert all(f == 0 for f, _ in batches[:-1])
    finally:
        if call is not None:
            call.cancel()
        killed = c.stop()
    assert not killed, killed


def test_an_installed_image_ends_drop_copy_streams_with_the_dropped_flag(tmp_path):
    """The drop copy's twin of the market-data test above: restore() marks every
    SubscribeExecutions stream dropped, and the stream's last batch carries flags=1,
    then the stream ends (ExecStream finishes once that batch is written), so the
    client resubscribes instead of following a state that jumped."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "40", "--raft-pipeline-window", "8"])
    for i in range(3):
        c.start(i)
    call = None
    try:
        leader = c.leader()
        follower = (leader + 1) % 3
        for k in range(1, 41):
            submit_following_leader(c, k)
        c.wait_converged()
        batches: list[tuple[int, int]] = []  # (flags, events)
        ended = threading.Event()
        call = c.stubs[follower].SubscribeExecutions(pb.ExecutionRequest())

        def read() -> None:
            try:
                for b in call:
                    batches.append((b.flags, len(b.events)))
            except grpc.RpcError:
                pass
            finally:
                ended.set()

        threading.Thread(target=read, daemon=True).start()
        end = time.time() + 5
        while not batches and time.time() < end:  # the first heartbeat (200 ms idle)
            time.sleep(0.01)
        assert batches, "no heartbeat from the follower's drop copy"
        procstop.sigstop(c.procs[follower])  # returns once it has stopped: kill() returns before
        try:
            for k in range(41, 161):
                submit_following_leader(c, k, start=leader)
        finally:
            c.procs[follower].send_signal(signal.SIGCONT)
        c.wait_converged(timeout=15)
        assert c.answer(follower).snapshots_installed >= 1, c.diagnose()
        assert ended.wait(5.0), f"the stream outlived the restore: {batches[-5:]}"
        assert batches[-1] == (1, 0), batches[-5:]
        assert all(f == 0 for f, _ in batches[:-1]), batches[-5:]
    finally:
        if call is not None:
            call.cancel()
        killed = c.stop()
    assert not killed, killed


def test_a_minority_leader_times_out_a_submit_and_still_stops(tmp_path):
    """With both followers gone the leader stays leader (no check-quorum) and its
    entry never commits. Submit's handler returned at once, so only the Raft loop's
    deadline check can finish the call: with no client deadline the budget is 5 s,
    and the answer is the server's own DEADLINE_EXCEEDED. A second Submit still
    pending at SIGTERM is finished at shutdown and the leader exits."""
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        leader = c.leader()
        submit_following_leader(c, 1)
        c.wait_converged()
        for i in range(3):
            if i != leader:
                c.kill(i)
        req = pb.OrderRequest(kind=0, side=0, symbol=0, order_id=2, account=1, price=90, qty=1)
        t0 = time.monotonic()
        with pytest.raises(grpc.RpcError) as e:
            c.stubs[leader].Submit(req, timeout=20)  # longer than the server's 5 s budget
        took = time.monotonic() - t0
        assert e.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED, e.value
        assert e.value.details() == "not committed before deadline", e.value.details()
        assert 4.5 < took < 10, took

        done = threading.Event()

        def pending() -> None:
            req.order_id = 3
            with contextlib.suppress(grpc.RpcError):
                c.stubs[leader].Submit(req, timeout=20)
            done.set()

        threading.Thread(target=pending, daemon=True).start()
        time.sleep(0.5)  # the Submit is waiting on the Raft loop
        c.procs[leader].send_signal(signal.SIGTERM)
        c.procs[leader].wait(timeout=10)
        c.procs[leader] = None
        assert done.wait(5), "the pending Submit was never answered"
    finally:
        killed = c.stop()
    assert not killed, killed


# A replica stopped while its rkv store is down (src/rkv/rkv_log_store.h, Errors).
RKV_CLUSTER = os.environ.get("RKV_CLUSTER", "")
STORE_DOWN = pytest.mark.skipif(
    not (STORE.startswith("rkv://") and RKV_CLUSTER),
    reason="needs EXCHANGE_TEST_STORE=rkv://... and RKV_CLUSTER (the cluster script) to take "
    "the store down: rkv.yml's replication-on-rkv job",
)


def source_int(path: str, pattern: str) -> int:
    """An integer the C++ source sets, read from it so the bounds below follow it."""
    m = re.search(pattern, (REPO / path).read_text())
    assert m, f"{pattern!r} not found in {path}"
    return int(m.group(1))


STOP_GRACE_S = source_int("src/rkv/rkv_log_store.h", r"stop_grace\{(\d+)\}") / 1000
ATTEMPT_S = source_int("src/rkv/rkv_log_store.h", r"attempt_timeout\{(\d+)\}") / 1000
SHUTDOWN_S = source_int("src/server/server_main.cpp", r"kShutdownDeadline\{(\d+)\}")
EXIT_ABANDONED = source_int("src/server/server_main.cpp", r"kExitStopAbandonedWrite = (\d+);")
# A store write can start as late as the gRPC shutdown's deadline (open streams run
# until then, and the Raft loop with them); its first failing attempt runs to its own
# deadline, then the grace; then the process exits. Slack for the exit and a loaded
# runner.
ABANDON_WITHIN_S = SHUTDOWN_S + ATTEMPT_S + STOP_GRACE_S + 3.0
CLEAN_STOP_S = 1.0  # a stop with no store write pending: well under the grace
ABANDONED = "the pending write is abandoned"
# The abandon test's rkv request deadline (--test-rkv-attempt-ms): far above the grace,
# so a stop whose retries were not capped at the grace would run a whole attempt past
# it (8 s here), while the real one gives up at the grace. Connection refused does not
# end an attempt early: the client retries inside it until its deadline.
ABANDON_ATTEMPT_S = 10.0
# The abandon line's own measure (a steady clock in the process) is the grace: never
# less (the abandon waits for it), and over it only by the last capped request's return.
# A half or a double grace (1 s, 4 s) or an uncapped retry (~10 s) falls outside.
MEASURE_BELOW_S, MEASURE_ABOVE_S = 0.1, 0.7
# The test's own clock around the same span: the exit comes within this much of the
# write's start + one request + the grace, and of the logged figure + one request. On
# a runner it lands ~0.035 s after both, so a real grace outside about 1.5-2.5 s fails
# even with a line that prints the configured grace.
CLOCK_SLACK_S = 0.5
QUIET_TICK = ["--raft-tick-ms", "3000"]  # an election timeout of 30 s or more: never campaigns


class StoreDownCluster(Cluster):
    """Replica 0 leads; 1 and 2 never campaign (QUIET_TICK). The leader sends an entry
    before its own Put of it returns (the rkv store's writer thread), so while the store
    is down a follower sent an entry has its own write of it pending too."""

    def __init__(self, root: Path, more: list[str] | None = None):
        super().__init__(root)
        self.more = more or []
        self.since = [0] * self.n  # where each replica's current process starts in stderr.log

    def start(self, i: int) -> None:
        self.extra = [*self.more, *([] if i == 0 else QUIET_TICK)]
        f = self.root / f"r{i}" / "stderr.log"
        self.since[i] = f.stat().st_size if f.exists() else 0
        super().start(i)

    def stderr(self, i: int) -> str:
        """What replica i's latest process wrote to stderr (the file is appended to)."""
        b = (self.root / f"r{i}" / "stderr.log").read_bytes()
        return b[self.since[i] :].decode(errors="replace")

    def signal_and_wait(self, i: int, sig: int, within: float) -> tuple[int, float]:
        """Sends `sig` to replica i and waits up to `within` s for it to exit: (rc, s)."""
        p = self.procs[i]
        t0 = time.monotonic()
        p.send_signal(sig)
        try:
            rc = p.wait(timeout=within)
        except subprocess.TimeoutExpired:
            raise AssertionError(
                f"replica {i} still running {within} s after signal {sig}\n{self.diagnose()}"
            ) from None
        self.procs[i] = None
        return rc, time.monotonic() - t0


def restart_with_a_fresh_follower(c: StoreDownCluster, stopped: int) -> None:
    """Restart replica `stopped` (replica 0, the one that campaigns) after a clean stop
    of replica 1 (rc 0) and its restart. A QUIET_TICK follower that heard from a leader
    refuses pre-votes for its alive window (raft.cpp, handle_vote_request: 30 s at
    3000 ms ticks); a restarted one knows no leader and grants at once."""
    rc, took = c.signal_and_wait(1, signal.SIGTERM, ABANDON_WITHIN_S)
    assert rc == 0 and ABANDONED not in c.stderr(1), (rc, c.diagnose())
    assert took < CLEAN_STOP_S, f"replica 1 took {took:.2f} s to stop"
    c.start(stopped)
    c.start(1)


class RkvNodes:
    """The shared rkv cluster's nodes, taken down and brought back by the test; a node
    still down when the test ends is restarted, so the tests after it find the store."""

    def __init__(self) -> None:
        self.down: list[int] = []
        st = subprocess.run([RKV_CLUSTER, "addrs"], capture_output=True, text=True, check=True)
        self.n = len(st.stdout.strip().split(","))

    def kill_all(self) -> None:
        for k in range(1, self.n + 1):
            subprocess.run([RKV_CLUSTER, "kill", str(k)], capture_output=True, check=True)
            self.down.append(k)

    def restart_all(self) -> None:
        while self.down:
            subprocess.run(
                [RKV_CLUSTER, "restart", str(self.down[0])], capture_output=True, check=True
            )
            self.down.pop(0)


def ids_in(inputs: bytes) -> list[int]:
    return [int.from_bytes(inputs[o + 8 : o + 16], "little") for o in range(0, len(inputs), 48)]


def submit_in_background(c: Cluster, k: int, timeout: float) -> tuple[threading.Thread, dict]:
    out: dict = {}

    def run() -> None:
        try:
            out["events"] = submit(c.stubs[0], k, timeout=timeout)
        except grpc.RpcError as e:
            out["code"] = e.code().name

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t, out


def converged_and_replayed(c: Cluster, tmp_path: Path, must_hold: list[int]) -> list[int]:
    """Every replica up and at one commit index, then stopped (rc 0, the store up, each
    under CLEAN_STOP_S); their input and event logs identical, every order in
    `must_hold` accepted exactly once, and the event log what replaying the input
    gives. Returns the order ids in the input log."""
    c.leader(30)
    c.wait_converged(30)
    c.committed_logs_agree()
    for i in range(c.n):
        rc, took = c.signal_and_wait(i, signal.SIGTERM, ABANDON_WITHIN_S)
        assert rc == 0 and ABANDONED not in c.stderr(i), (i, rc, c.diagnose())
        assert took < CLEAN_STOP_S, f"replica {i}: a stop with the store up took {took:.2f} s"
    inputs, events = c.logs("input.bin"), c.logs("events.bin")
    assert len(set(inputs)) == 1 and len(set(events)) == 1, c.explain()
    accepted = accepted_counts(events[0])
    assert all(accepted.get(k) == 1 for k in must_hold), (must_hold, accepted)
    assert max(accepted.values()) == 1
    if REPLAY.is_file():
        out = tmp_path / "re.bin"
        subprocess.run(
            [str(REPLAY), str(tmp_path / "r0" / "input.bin"), "--symbols", "2", "--out", str(out)],
            check=True,
            capture_output=True,
        )
        assert out.read_bytes() == events[0]
    return ids_in(inputs[0])


@STORE_DOWN
@pytest.mark.parametrize("how", ["sigterm", "sigkill"])
def test_a_leader_stopped_with_the_store_down_abandons_its_write_as_a_crash(tmp_path, how):
    """The leader's store write never returns (every rkv node down), so the order is
    never acknowledged: an entry counts toward a commit only once a replica's Put of it
    is acknowledged, and an order is answered only once its entry commits (replica.h,
    the loop; raft::Config::durable_acks). SIGTERM then ends the leader within the
    grace bound, exit EXIT_ABANDONED. The leader sent the entry on at once (its Put is
    on the store's writer thread), so follower 1 is inside its own Put of it and its
    stop abandons that write the same way. SIGKILL is the control: after the store is
    back, both restart through load() and the group converges the same way, the
    unacknowledged order in every log or in none. The abandon line's measure (failed
    attempts after the stop request, up to the abandon) is the grace (the production
    default, 2 s), within MEASURE_BELOW_S/MEASURE_ABOVE_S; and the leader
    exits one request deadline + the grace after the write's start, within
    CLOCK_SLACK_S by the test's own clock: an uncapped retry would add a whole
    ABANDON_ATTEMPT_S, and a real grace off by 0.5 s or more falls outside."""
    c = StoreDownCluster(tmp_path, ["--test-rkv-attempt-ms", str(int(ABANDON_ATTEMPT_S * 1000))])
    store = RkvNodes()
    for i in range(3):
        c.start(i)
    try:
        assert c.leader(30) == 0
        submit_following_leader(c, 1)
        c.wait_converged(20)

        store.kill_all()
        t_write = time.monotonic()  # the leader's first attempt starts with this order
        with pytest.raises(grpc.RpcError) as ei:
            submit(c.stubs[0], 2, timeout=3.0)  # the leader is now inside that write
        assert ei.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED

        if how == "sigterm":
            within = SHUTDOWN_S + ABANDON_ATTEMPT_S + STOP_GRACE_S + 3.0
            rc, took = c.signal_and_wait(0, signal.SIGTERM, within)
            since_write = time.monotonic() - t_write
            assert rc == EXIT_ABANDONED, (rc, c.diagnose())
            m = re.search(r"abandoned after (\d+) ms of failed attempts", c.stderr(0))
            assert m, c.diagnose()
            measured = int(m.group(1)) / 1000
            # The retries after the first failure end at the grace (the last one's
            # deadline is capped to it), never sooner.
            low, high = STOP_GRACE_S - MEASURE_BELOW_S, STOP_GRACE_S + MEASURE_ABOVE_S
            assert low <= measured <= high, (
                measured,
                c.diagnose(),
            )
            # The test's own clock, which does not trust the logged figure. The write
            # starts with order 2 (t_write); its first attempt fails at its deadline,
            # ABANDON_ATTEMPT_S (10 s) later; the SIGTERM came 3 s in (the submit's
            # timeout). Capped: the retries end STOP_GRACE_S (2 s) after that failure,
            # so the exit is ~12 s after t_write and ~9 s after the SIGTERM. Uncapped:
            # the retry after the failure runs a whole attempt, exit ~20 s after
            # t_write and ~17 s after the SIGTERM. Bound: attempt + grace + 3 s = 15 s
            # from the SIGTERM.
            after_failure = since_write - ABANDON_ATTEMPT_S
            print(f"took={took:.3f} since_write={since_write:.3f} measured={measured:.3f}")
            assert took < ABANDON_ATTEMPT_S + STOP_GRACE_S + 3.0, (took, since_write)
            # The window, independent of the line: the exit comes one request + the
            # grace after t_write (12 s), within CLOCK_SLACK_S. A real grace of 1.5 s or
            # 2.5 s and beyond falls outside, whatever the line prints.
            expect = ABANDON_ATTEMPT_S + STOP_GRACE_S
            assert abs(since_write - expect) <= CLOCK_SLACK_S, (since_write, expect)
            # And the logged figure matches the clock: from the first failure (t_write
            # + the attempt) to the exit is the logged time, within CLOCK_SLACK_S.
            assert abs(after_failure - measured) <= CLOCK_SLACK_S, (after_failure, measured)
        else:
            rc, took = c.signal_and_wait(0, signal.SIGKILL, CLEAN_STOP_S)
            assert rc == -signal.SIGKILL
        # Stopped after the leader. The leader sent order 2 on before its own Put
        # (the writer thread), so this follower is inside its own write of it: one
        # attempt may still run to its deadline, then the grace.
        within1 = SHUTDOWN_S + ABANDON_ATTEMPT_S + STOP_GRACE_S + 3.0
        rc1, took1 = c.signal_and_wait(1, signal.SIGTERM, within1)
        assert rc1 == EXIT_ABANDONED and ABANDONED in c.stderr(1), (rc1, c.diagnose())

        store.restart_all()
        c.start(0)
        c.start(1)
        submit_following_leader(c, 3, timeout=30)
        ids = converged_and_replayed(c, tmp_path, [1, 3])
        assert ids.count(2) in (0, 1), ids
    finally:
        store.restart_all()
        killed = c.stop()
    assert not killed, killed


@STORE_DOWN
def test_a_store_back_within_the_grace_completes_the_write_and_stops_clean(tmp_path):
    """The store is down for under STOP_GRACE_S around a SIGTERM: the leader's write
    completes, the order commits, and the stop is clean (exit 0). Requests of 200 ms
    (--test-rkv-attempt-ms) end long before the store is back, so a leader that gave
    up at the first one ending after the stop (no grace) would exit EXIT_ABANDONED."""
    attempt_s = 0.2
    c = StoreDownCluster(tmp_path, ["--test-rkv-attempt-ms", str(int(attempt_s * 1000))])
    store = RkvNodes()
    for i in range(3):
        c.start(i)
    try:
        assert c.leader(30) == 0
        submit_following_leader(c, 1)
        c.wait_converged(20)

        store.kill_all()
        t, out = submit_in_background(c, 2, timeout=10.0)
        time.sleep(0.5)  # the leader is retrying the write, one request per 200 ms
        p = c.procs[0]
        p.send_signal(signal.SIGTERM)
        t_stop = time.monotonic()
        time.sleep(2.5 * attempt_s)  # a leader with no grace has given up by now
        store.restart_all()
        back = time.monotonic() - t_stop
        try:
            rc = p.wait(timeout=ABANDON_WITHIN_S)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"the leader is still running\n{c.diagnose()}") from None
        c.procs[0] = None
        why = f"store back {back:.2f} s after the stop; {c.diagnose()}"
        assert rc == 0 and ABANDONED not in c.stderr(0), (rc, why)
        # The blip was shorter than the grace with room to spare (checked after the
        # outcome, so a failure above is about the leader, not this test's timing).
        assert back < STOP_GRACE_S / 2, f"the store restart took until {back:.2f} s"
        t.join(15)

        restart_with_a_fresh_follower(c, 0)
        converged_and_replayed(c, tmp_path, [1, 2])
    finally:
        store.restart_all()
        killed = c.stop()
    assert not killed, killed


def test_the_abandon_exit_code_is_4_and_no_other_exit_uses_it():
    """kExitStopAbandonedWrite is 4 (DESIGN.md says so, and scripts may key on it), and
    no other exit of the server or its host uses 4. The taken codes are read from the
    source, so the regexes are checked against the ones known to be there."""
    assert EXIT_ABANDONED == 4
    taken: set[int] = set()
    for f in ("src/server/server_main.cpp", "src/server/replica.h"):
        text = (REPO / f).read_text()
        taken |= {int(x) for x in re.findall(r"std::_?[Ee]xit\((\d+)\)", text)}
        for a, b in re.findall(r"refuse = a\.resume \? (\d+) : (\d+);", text):
            taken |= {int(a), int(b)}
    assert {1, 2, 3, 5} <= taken, taken  # errors, usage, refused logs, a test-only crash
    assert EXIT_ABANDONED not in taken | {0}, taken


class OrderStreams:
    """`n` SubmitStream calls to one replica, each with one order in flight and paced to
    one order per `every_s`, until the call ends (a stop or a leader change ends it) or
    stop() closes them. Records each acknowledged order id and when (time.monotonic())."""

    def __init__(self, stub, n: int, first_id: int, every_s: float = 0.01) -> None:
        self.acked: list[tuple[int, float]] = []
        self.ended: list[tuple[str, float]] = []
        self.lock = threading.Lock()
        self.closing = threading.Event()
        self.every_s = every_s
        self.threads = [
            threading.Thread(target=self.run, args=(stub, first_id + j * 1_000_000), daemon=True)
            for j in range(n)
        ]
        for t in self.threads:
            t.start()

    def run(self, stub, base: int) -> None:
        q: queue.Queue = queue.Queue()

        def requests():
            while (k := q.get()) is not None:
                yield pb.OrderRequest(
                    kind=0, side=k % 2, symbol=k % 2, order_id=k, account=1, price=100, qty=1
                )

        k = base + 1
        q.put(k)
        sent = time.monotonic()
        try:
            for resp in stub.SubmitStream(requests(), timeout=120):
                if resp.events and resp.events[0].type == ACCEPTED:
                    with self.lock:
                        self.acked.append((k, time.monotonic()))
                if self.closing.is_set():
                    q.put(None)  # the client is done writing: the server finishes the call
                    continue
                k += 1
                time.sleep(max(0.0, sent + self.every_s - time.monotonic()))
                sent = time.monotonic()
                q.put(k)
            end = "OK"
        except grpc.RpcError as e:
            end = e.code().name
        finally:
            q.put(None)
        with self.lock:
            self.ended.append((end, time.monotonic()))

    def acked_between(self, t0: float, t1: float) -> list[float]:
        with self.lock:
            return [t for _, t in self.acked if t0 < t < t1]

    def stop(self, timeout: float) -> None:
        self.closing.set()
        for t in self.threads:
            t.join(timeout)
        assert not any(t.is_alive() for t in self.threads), "an order stream did not end"


STREAMS_GRACE_S = 0.3  # --test-rkv-stop-grace-ms in the streams test, well under SHUTDOWN_S
LATE_MARGIN_S = 0.5


@pytest.mark.skipif(not STORE.startswith("rkv://"), reason="the rkv store's stop grace")
@pytest.mark.parametrize("who", ["leader", "follower"])
def test_a_stop_with_the_store_up_and_streams_open_is_clean(tmp_path, who):
    """The rkv store's stop grace applies only to a store that fails: with the store
    up, a stop exits 0 however late its last write comes. A stop grace of 0.3 s
    (--test-rkv-stop-grace-ms) leaves a wide window, up to the gRPC shutdown's
    SHUTDOWN_S, in which the stopped replica still writes to a healthy store: the
    leader, whose shutdown lets the order streams to it run until then, or a follower
    held open until then by a market data stream while the leader's appends keep
    coming. Premise, asserted: an order acknowledged later than the grace + a margin
    after the SIGTERM and before the stopped replica exited. It exits 0 without the
    abandon line; on a follower stop the streams to the leader run on through it; and
    after restarts every acknowledged order is in every replica's logs exactly once.
    Replica 0 leads and the others never campaign, so the leader does not move."""
    c = StoreDownCluster(tmp_path, ["--test-rkv-stop-grace-ms", str(int(STREAMS_GRACE_S * 1000))])
    for i in range(3):
        c.start(i)
    md = None
    streams = None
    try:
        assert c.leader(30) == 0
        submit_following_leader(c, 1)
        c.wait_converged(20)
        target = 0 if who == "leader" else 1
        if who == "follower":  # held open until the follower's shutdown cancels it
            md = c.stubs[1].SubscribeMarketData(pb.MarketDataRequest(depth=10), timeout=120)
            next(md)  # the call is open: its first batch (the snapshot) came
        streams = OrderStreams(c.stubs[0], 4, 10_000)
        time.sleep(0.5)
        with streams.lock:
            assert streams.acked, f"no order acknowledged before the stop: {streams.ended}"
        t_stop = time.monotonic()
        rc, took = c.signal_and_wait(target, signal.SIGTERM, SHUTDOWN_S + ABANDON_WITHIN_S)
        t_exit = t_stop + took
        assert rc == 0 and ABANDONED not in c.stderr(target), (rc, round(took, 2), c.diagnose())
        late = streams.acked_between(t_stop + STREAMS_GRACE_S + LATE_MARGIN_S, t_exit)
        assert late, (
            f"premise: no order acknowledged between {STREAMS_GRACE_S + LATE_MARGIN_S} s "
            f"after the SIGTERM and the exit ({took:.2f} s); streams ended: {streams.ended}"
        )
        # The stopped replica's window really was open (a stop that cut the streams or
        # the market data call at once would leave none to write in).
        assert took >= SHUTDOWN_S - 0.2, f"stopped in {took:.2f} s: the window was not held open"
        if who == "follower":
            # The leader kept serving, and the follower kept receiving, through the window.
            assert streams.acked_between(t_stop + SHUTDOWN_S - 0.5, t_exit), (
                f"no order acknowledged in the last 0.5 s of the follower's window: {streams.ended}"
            )
            time.sleep(1.0)  # the leader goes on acknowledging with one follower
            with streams.lock:
                assert not streams.ended, f"streams to the leader ended: {streams.ended}"
            streams.stop(30)
            with streams.lock:
                assert all(e == "OK" for e, _ in streams.ended), streams.ended
            c.start(1)
        else:
            streams.stop(30)  # ended by the leader's shutdown
            restart_with_a_fresh_follower(c, 0)
        submit_following_leader(c, 2, timeout=30)
        with streams.lock:
            acked = [k for k, _ in streams.acked]
        # Paced: about 400 orders a second while the streams ran. A restarted replica
        # catches up on all of them.
        c.leader(30)
        c.wait_converged(30 + len(acked) / 500)
        c.committed_logs_agree()
        killed = c.stop()
        assert not killed, killed
        inputs, events = c.logs("input.bin"), c.logs("events.bin")
        assert len(set(inputs)) == 1 and len(set(events)) == 1, c.explain()
        accepted = accepted_counts(events[0])
        missing = [k for k in [1, 2, *acked] if accepted.get(k) != 1]
        assert not missing, f"acknowledged orders missing or doubled: {missing[:10]}"
    finally:
        if md is not None:
            md.cancel()
        if streams is not None:
            streams.closing.set()
        killed = c.stop()
    assert not killed, killed


def test_the_stop_grace_is_2_s_unless_a_test_flag_sets_it():
    """The production stop grace is RkvLogStore's default, 2 s (DESIGN.md); the server
    overrides it only from --test-rkv-stop-grace-ms, which defaults to 0 (unset), is
    left out of usage(), and is set by tests alone."""
    assert STOP_GRACE_S == 2.0
    main = (REPO / "src/server/server_main.cpp").read_text()
    assert "int test_rkv_stop_grace_ms = 0;" in main
    assert "if (a.test_rkv_stop_grace_ms > 0)" in main
    usage = main[main.index("[[noreturn]] void usage()") :]
    usage = usage[: usage.index("\n}\n")]
    assert "test-rkv" not in usage, "a test-only rkv flag is in usage()"
    users = subprocess.run(
        ["git", "grep", "-l", "test-rkv-stop-grace-ms"], cwd=REPO, capture_output=True, text=True
    ).stdout.split()
    assert sorted(users) == ["src/server/server_main.cpp", "tools/tests/test_replication.py"], users


@STORE_DOWN
def test_a_running_leader_rides_out_a_store_outage_longer_than_the_grace(tmp_path):
    """The grace is for a stop only: with no stop, an unavailable store is retried for
    as long as it takes. The store is down for longer than one request and the grace
    (200 ms requests, --test-rkv-attempt-ms); then it is back. The order sent during
    the outage commits, the leader is still the leader and takes a new order, and a
    stop afterwards is clean."""
    attempt_s = 0.2
    c = StoreDownCluster(tmp_path, ["--test-rkv-attempt-ms", str(int(attempt_s * 1000))])
    store = RkvNodes()
    for i in range(3):
        c.start(i)
    try:
        assert c.leader(30) == 0
        submit_following_leader(c, 1)
        c.wait_converged(20)

        store.kill_all()
        t, out = submit_in_background(c, 2, timeout=10.0)
        time.sleep(attempt_s + STOP_GRACE_S + 1.0)
        assert c.procs[0].poll() is None, c.diagnose()
        store.restart_all()
        for i in range(3):  # followers too: each holds order 2 and retries its Put
            assert c.procs[i].poll() is None, (i, c.diagnose())
        t.join(15)
        at, ev = submit_following_leader(c, 3, timeout=10)
        assert at == 0 and ev is not None and ev[0].type == ACCEPTED, (at, ev, c.diagnose())
        assert ABANDONED not in c.stderr(0), c.diagnose()
        converged_and_replayed(c, tmp_path, [1, 2, 3])
    finally:
        store.restart_all()
        killed = c.stop()
    assert not killed, killed


@STORE_DOWN
def test_every_replica_stopped_in_a_store_outage_exits_as_a_crash_and_keeps_its_acks(tmp_path):
    """The replicas share one rkv cluster, so one outage covers all three. With no stop
    it ends none of them: the leader sent order 2 before its own Put, so each replica
    holds it and retries its Put past one request and the grace. A stop of all three
    then ends each one as a crash, exit EXIT_ABANDONED. Order 1 was acknowledged
    before the outage, so it is in a majority's store (an entry counts toward a commit
    only once a replica's Put of it returned), and after the store and all three
    replicas are back it is accepted exactly once; order 2, never acknowledged, is in
    every log or in none."""
    attempt_s = 0.2
    c = StoreDownCluster(tmp_path, ["--test-rkv-attempt-ms", str(int(attempt_s * 1000))])
    store = RkvNodes()
    for i in range(3):
        c.start(i)
    try:
        assert c.leader(30) == 0
        submit_following_leader(c, 1)
        c.wait_converged(20)

        store.kill_all()
        with pytest.raises(grpc.RpcError) as ei:
            submit(c.stubs[0], 2, timeout=attempt_s + STOP_GRACE_S + 1.0)
        assert ei.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
        for i in range(3):
            assert c.procs[i].poll() is None, (i, c.diagnose())
            assert ABANDONED not in c.stderr(i), (i, c.diagnose())

        within = SHUTDOWN_S + attempt_s + STOP_GRACE_S + 3.0
        for i in range(3):
            rc, _ = c.signal_and_wait(i, signal.SIGTERM, within)
            assert rc == EXIT_ABANDONED and ABANDONED in c.stderr(i), (i, rc, c.diagnose())

        store.restart_all()
        for i in range(3):
            c.start(i)
        submit_following_leader(c, 3, timeout=30)
        ids = converged_and_replayed(c, tmp_path, [1, 3])
        assert ids.count(2) in (0, 1), ids
    finally:
        store.restart_all()
        killed = c.stop()
    assert not killed, killed


# -- the rkv store's writer thread (RkvLogStore, trailing durability) -------------

RKV_STORE = pytest.mark.skipif(not STORE.startswith("rkv://"), reason="the rkv store's writer")


def put_delay_cluster(tmp_path: Path) -> Cluster:
    """Three replicas on the rkv store, each with a file the test writes a number of
    milliseconds into to slow that replica's store (EXCHANGE_TEST_RKV_PUT_DELAY_FILE):
    every Put of an appended entry then waits that long first, on the store's writer."""
    return Cluster(
        tmp_path,
        env=lambda i: {"EXCHANGE_TEST_RKV_PUT_DELAY_FILE": str(tmp_path / f"put-delay-{i}")},
    )


def slow_store(c: Cluster, i: int, ms: int) -> None:
    f = c.root / f"put-delay-{i}"
    tmp = f.with_suffix(".tmp")
    tmp.write_text(str(ms))
    tmp.replace(f)  # the replica never reads half a number


@RKV_STORE
def test_a_leader_with_a_slow_rkv_store_keeps_its_seat(tmp_path):
    """The rkv store's twin of the --raft-fsync-async test: the leader's loop queues an
    entry's Put for the store's writer thread and sends the entry at once. So while
    each of the leader's Puts takes 400 ms its heartbeats keep their schedule, nobody
    campaigns, and orders commit through the two followers' Puts without waiting for
    the leader's. (When the loop waited for each Put before anything left the node, a
    Put this slow cost the leader its seat: main's rkv runs at 123edb8.)"""
    c = put_delay_cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        for k in range(1, 11):
            submit_following_leader(c, k)
        c.wait_converged()
        leader = c.leader()
        term = answered(c)[leader].term
        slow_store(c, leader, SLOW_MS)
        t = time.monotonic()
        for k in range(11, 31):
            ev = submit(c.stubs[leader], k, timeout=5.0)  # the leader itself answers every one
            assert ev[0].type == ACCEPTED, ev
        took = time.monotonic() - t
        infos = answered(c)
        seen = [(x.role, x.term) for x in infos]
        assert infos[leader].role == "leader" and {x.term for x in infos} == {term}, seen
        # 20 orders, each written while the leader's Puts took 400 ms apiece: waiting
        # for that store would take 8 s
        assert took < 20 * SLOW_MS / 1000 / 2, took
        slow_store(c, leader, 0)
        c.wait_converged(20)
        c.committed_logs_agree()
    finally:
        killed = c.stop()
    assert not killed, killed


OFF_LOOP_LINE = re.compile(
    r"replica (\d+): rkv store: (\d+) images published and (\d+) compactions off the loop; "
    r"the loop waited for (\d+) meta, (\d+) snapshot and (\d+) replace requests"
)


@RKV_STORE
def test_the_leaders_own_compactions_cost_its_loop_no_rkv_request(tmp_path):
    """Issue 213: on the rkv store the image thread publishes the leader's own image
    (chunks and manifest on the store's low queue) and the loop's share of the
    compaction is a save_snapshot() that sends nothing and a compact() it does not
    wait on; the covered entries are deleted on the low queue. So over several own
    compactions the leader's loop waits for no snapshot and no replace request (the
    store's counts, printed at exit: RkvLogStore::~RkvLogStore)."""
    c = Cluster(tmp_path, extra=["--snapshot-every", "20"])
    for i in range(3):
        c.start(i)
    try:
        lead = c.leader()
        run_orders(c, lead, 1, 90)
        c.wait_converged()
        lead = c.leader()
    finally:
        killed = c.stop()
    assert not killed, killed
    text = (tmp_path / f"r{lead}" / "stderr.log").read_text(errors="replace")
    got = [tuple(int(x) for x in m.groups()) for m in OFF_LOOP_LINE.finditer(text)]
    assert got, f"no store count line from the leader {lead}\n{text[-2000:]}"
    replica, images, compactions, _meta, snapshot, replace = got[-1]
    assert replica == lead
    assert images >= 3 and compactions >= 3, got[-1]  # 90 orders, an image every 20
    assert (snapshot, replace) == (0, 0), got[-1]


@RKV_STORE
def test_no_order_is_acknowledged_on_one_put_of_three_or_lost_with_the_leader(tmp_path):
    """The commit rule the writer thread rests on (raft::Config::durable_acks): an
    entry counts toward a commit on a replica only once that replica's Put of it is
    acknowledged, the leader's own included. The third replica is killed and the
    leader's Put of order 6 is held (10 minutes), so only the second replica stores
    it: one Put of three, and order 6 is not acknowledged. The leader is then killed
    before its Put, the second replica stopped (SIGSTOP), and the restarted leader and
    third replica, neither holding order 6, elect a leader that commits order 7 at
    its index; the second replica comes back and its order 6 is replaced. (Killed,
    not stopped: a stopped replica would read the old leader's order 6 from its
    socket when it resumed.) Every order the cluster acknowledged is in every replica's event log
    exactly once. A leader that counted itself before its Put (raft.cpp,
    advance_commit) would acknowledge order 6 on the second replica's Put alone, and
    that order would then be gone."""
    c = put_delay_cluster(tmp_path)
    for i in range(3):
        c.start(i)
    stopped: int | None = None
    acked = [1, 2, 3, 4, 5]
    try:
        c.leader()
        for k in acked:
            submit_following_leader(c, k)
        c.wait_converged()
        lead = c.leader()
        second, third = (lead + 1) % 3, (lead + 2) % 3
        c.kill(third)
        slow_store(c, lead, 600_000)  # the leader's next Put waits 10 minutes
        try:
            ev = submit(c.stubs[lead], 6, timeout=2.0)
            if ev[0].type == ACCEPTED:
                acked.append(6)
        except grpc.RpcError as e:
            assert e.code() == grpc.StatusCode.DEADLINE_EXCEEDED, e
        c.kill(lead)  # its Put of order 6 never went out
        slow_store(c, lead, 0)
        procstop.sigstop(c.procs[second])  # stopped before the others start: no vote, no reply
        stopped = second
        c.start(third)
        c.start(lead)
        _, ev = submit_following_leader(c, 7, timeout=30, start=third)
        assert ev is not None and ev[0].type == ACCEPTED, ev
        acked.append(7)
        c.procs[second].send_signal(signal.SIGCONT)
        stopped = None
        c.wait_converged(30)
        c.committed_logs_agree()
    finally:
        if stopped is not None:
            c.procs[stopped].send_signal(signal.SIGCONT)
        killed = c.stop()
    assert not killed, killed
    for i, events in enumerate(c.logs("events.bin")):
        got = accepted_counts(events)
        lost = [k for k in acked if got.get(k) != 1]
        assert not lost, f"replica {i}: acknowledged orders missing or doubled: {lost}"
    assert 6 not in acked, "order 6 was acknowledged on one replica's Put of three"
