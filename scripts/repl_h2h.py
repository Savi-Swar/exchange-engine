#!/usr/bin/env python3
"""The replication head-to-head on one runner (bench/predictions/2026-12-30-repl-h2h-etcd.md):
three etcd members and three of this repo's replicas, one after the other, on the same disk,
fsync on for both, driven by one client (src/h2h/repl_client.h). scripts/repl_h2h_job.sh
fetches etcd, builds and calls this; scripts/repl_h2h_rules.py holds every rule it follows.

    cd tools && uv run python ../scripts/repl_h2h.py --stage unit|fill|blind|scored \\
        --build ../build --etcd-dir DIR --tool PATH --work DIR --out DIR [--dispatch N]

unit    each system's durability check (2,000 writes one at a time: each must sync on two
        members) and the two negative controls that must FAIL it (etcd --unsafe-no-fsync,
        ours without fsync); the hand-written PutRequest against the real server (key
        count, values, member hashes); one short rung per arm at the lowest rate.
fill    the memory check: as many writes as the longest rung can offer at the top rate,
        loaded closed-loop, in a phase of fixed length. Booleans only.
blind   the scored job's whole path with every timed rung at the lowest rate and the ladder
        steered by a made-up capacity. Booleans only.
scored  the job. Only at the prediction's pin.

A fresh cluster for every rung. The raw record is rewritten after every rung, sustain
segment and tool run, and each is printed as a RUNG_JSON line, so a killed runner loses at
most the rung it was in. In the unit, fill and blind stages nothing that depends on how fast
either system is leaves the runner: the full records stay in --work, what is printed and
written to --out goes through public() below, and the RUNG_JSON lines are printed together
when the stage ends (a public log stamps each line with its arrival time; the file in
--out is still rewritten after every record).
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import repl_h2h_rules as R  # noqa: E402

OURS_PORT, OURS_BPORT = (50611, 50711)  # gRPC and binary order entry; Raft TCP is at gRPC + 1000
ETCD_CLIENT, ETCD_PEER = 23790, 23800
CLIENT_ARM = {R.OURS_GRPC: "ours-grpc", R.ETCD: "etcd", R.OURS_BINARY: "ours-binary"}
STRACE = ["strace", "-f", "-ttt", "-e", "trace=fsync,fdatasync"]
STRACE_LINE = re.compile(r"^\d+\s+(\d+\.\d+)\s+(?:fsync|fdatasync)\(")


class Harness(Exception):
    """The harness could not do its part (a cluster did not start, a tool failed). Never a
    pass or a fail of either system: the scorer voids a job that has one in a ladder."""


# ---------------------------------------------------------------- processes


def children_of(pid: int) -> list[int]:
    """Direct children of one process, by its pid (Linux /proc)."""
    out = []
    for p in Path("/proc").iterdir():
        if not p.name.isdigit():
            continue
        try:
            stat = (p / "stat").read_text()
        except OSError:
            continue
        if int(stat.rsplit(")", 1)[1].split()[1]) == pid:
            out.append(int(p.name))
    return out


class Procs:
    """The processes this driver started, by pid; stop() ends exactly those. The pid file
    is for the job script's trap, should this process die first."""

    def __init__(self, pidfile: Path):
        self.pidfile = pidfile
        self.live: list[tuple[subprocess.Popen, bool]] = []

    def start(self, cmd: list[str], err: Path, traced: Path | None = None) -> subprocess.Popen:
        full = [*STRACE, "-o", str(traced), "--", *cmd] if traced else cmd
        p = subprocess.Popen(full, stdout=subprocess.DEVNULL, stderr=err.open("wb"))
        self.live.append((p, traced is not None))
        if traced:  # strace ignores TERM when it writes to a file: the server is what gets stopped
            end = time.monotonic() + 5.0
            while not children_of(p.pid) and p.poll() is None and time.monotonic() < end:
                time.sleep(0.01)
        self._write()
        return p

    def pids(self) -> list[int]:
        """The servers themselves (strace's child when traced)."""
        out = []
        for p, traced in self.live:
            out += children_of(p.pid) if traced else [p.pid]
        return out

    def alive(self) -> bool:
        return all(p.poll() is None for p, _ in self.live)

    def stop(self) -> None:
        targets = [(p, self.pids_of(p, traced)) for p, traced in self.live]
        for _, pids in targets:
            for pid in pids:
                _kill(pid, signal.SIGTERM)
        end = time.monotonic() + 5.0
        for p, pids in targets:
            try:
                p.wait(timeout=max(0.1, end - time.monotonic()))
            except subprocess.TimeoutExpired:
                for pid in pids:
                    _kill(pid, signal.SIGKILL)
                _kill(p.pid, signal.SIGKILL)
                p.wait()
        self.live = []
        self._write()

    @staticmethod
    def pids_of(p: subprocess.Popen, traced: bool) -> list[int]:
        return children_of(p.pid) if traced else [p.pid]

    def _write(self) -> None:
        """Servers first, then their strace wrappers: the order the job's trap stops them in."""
        wrappers = [p.pid for p, traced in self.live if traced]
        self.pidfile.write_text("".join(f"{pid}\n" for pid in [*self.pids(), *wrappers]))


def _kill(pid: int, sig: int) -> None:
    with contextlib.suppress(ProcessLookupError):
        os.kill(pid, sig)


def wait_port(port: int, seconds: float = 20.0) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise Harness(f"nothing listening on port {port}")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------- this repo's three replicas


class OursCluster:
    """Three replicas of one shard. durable=True is the measured configuration:
    --raft-fsync-async (an answer needs the entry fdatasync'd on a majority; the leader counts
    itself only up to what its own disk holds). --raft-tick-ms 50 is the one other
    non-default flag, as every replicated latency row of this repo."""

    name = "ours"

    def __init__(
        self, build: Path, root: Path, procs: Procs, durable: bool = True, traced: bool = False
    ):
        self.server = build / "src" / "server" / "exchange_server"
        self.root, self.procs, self.durable, self.traced = root, procs, durable, traced
        self.dirs = [root / f"r{i}" for i in range(3)]

    def flags(self) -> list[str]:
        return ["--raft-tick-ms", "50", "--symbols", str(R.SYMBOLS)] + (
            ["--raft-fsync-async"] if self.durable else []
        )

    def start(self) -> None:
        replicas = ",".join(f"127.0.0.1:{OURS_PORT + i}" for i in range(3))
        for i, d in enumerate(self.dirs):
            d.mkdir(parents=True)
            cmd = [str(self.server), "--port", str(OURS_PORT + i), "--shard", "0", "--shards", "1"]
            cmd += ["--log-dir", str(d), "--replicas", replicas, "--replica-id", str(i)]
            cmd += ["--binary-port", str(OURS_BPORT + i), *self.flags()]
            self.procs.start(
                cmd, self.root / f"r{i}.err", self.root / f"strace.{i}" if self.traced else None
            )
        for i in range(3):
            wait_port(OURS_PORT + i)
            wait_port(OURS_BPORT + i)

    def info(self, i: int, timeout: float = 1.0):
        import grpc
        from exchange_sdk.pb import exchange_pb2 as pb
        from exchange_sdk.pb import exchange_pb2_grpc as rpc

        try:
            with grpc.insecure_channel(f"127.0.0.1:{OURS_PORT + i}") as ch:
                return rpc.ExchangeStub(ch).Info(pb.InfoRequest(), timeout=timeout)
        except grpc.RpcError:
            return None

    def leader(self, seconds: float = 20.0) -> int:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            xs = [self.info(i) for i in range(3)]
            ls = [i for i, x in enumerate(xs) if x is not None and x.role == "leader"]
            if len(ls) == 1 and all(x is not None for x in xs):
                return ls[0]
            time.sleep(0.05)
        raise Harness("ours: no single leader")

    def target(self, system: str, leader: int) -> str:
        return f"127.0.0.1:{(OURS_BPORT if system == R.OURS_BINARY else OURS_PORT) + leader}"

    def counters(self) -> list[dict]:
        out = []
        for i in range(3):
            x = self.info(i, timeout=5.0)
            if x is None:
                raise Harness(f"ours: replica {i} does not answer Info")
            stages = {s.name: s.count for s in x.raft_stages}
            out.append(
                {
                    "role": x.role,
                    "term": x.term,
                    "leader_changes": x.leader_changes,
                    "commit_index": x.commit_index,
                    "applied": x.messages,
                    "syncs": stages.get("fdatasyncs", 0),
                    "resting_orders": x.resting_orders,
                    "snapshots_taken": x.snapshots_taken,
                    "snapshots_installed": x.snapshots_installed,
                }
            )
        return out

    def converged(self, seconds: float = 30.0) -> bool:
        end = time.monotonic() + seconds
        last = None
        while time.monotonic() < end:
            try:
                c = self.counters()
            except Harness:
                return False
            now = [(x["commit_index"], x["applied"]) for x in c]
            if len(set(now)) == 1 and now == last:
                time.sleep(0.5)  # applied entries reach the log files (flushed every 200 ms)
                return True
            last = now
            time.sleep(0.2)
        return False

    def state(self) -> dict:
        """What the per-rung check reads; stops the replicas (their logs are compared once
        nothing writes them)."""
        c = self.counters()
        installed = sum(x["snapshots_installed"] for x in c)
        leader = next(i for i, x in enumerate(c) if x["role"] == "leader")
        self.procs.stop()
        rejected = 0
        with (self.dirs[leader] / "events.bin").open("rb") as f:
            while chunk := f.read(48 * 65536):
                rejected += chunk[0::48].count(1)  # Event.type, byte 0: Rejected = 1
        equal = None
        if installed == 0:  # a replica that restored an image starts a new log segment
            equal = all(
                len({sha256_file(d / name) for d in self.dirs}) == 1
                for name in ("input.bin", "events.bin")
            )
        return {"applied": [x["applied"] for x in c], "rejected": rejected, "logs_equal": equal}

    def check(self, client: dict, st: dict) -> str | None:
        return R.check_ours(client, st["applied"], st["rejected"], st["logs_equal"])


# ---------------------------------------------------------------- etcd's three members


class EtcdCluster:
    """Three etcd members with etcd's defaults, apart from the cluster's own addresses and
    --quota-backend-bytes at etcd's suggested maximum (8 GiB), so no rung ends in a space
    alarm. durable=False adds --unsafe-no-fsync: the durability check's negative control."""

    name = "etcd"

    def __init__(
        self, etcd_dir: Path, root: Path, procs: Procs, durable: bool = True, traced: bool = False
    ):
        self.etcd, self.etcdctl = etcd_dir / "etcd", etcd_dir / "etcdctl"
        self.root, self.procs, self.durable, self.traced = root, procs, durable, traced
        self.urls = [f"http://127.0.0.1:{ETCD_CLIENT + i}" for i in range(3)]

    def flags(self) -> list[str]:
        return ["--quota-backend-bytes", str(R.ETCD_QUOTA_BYTES)] + (
            [] if self.durable else ["--unsafe-no-fsync"]
        )

    def start(self) -> None:
        peers = [f"http://127.0.0.1:{ETCD_PEER + i}" for i in range(3)]
        cluster = ",".join(f"m{i}={peers[i]}" for i in range(3))
        for i in range(3):
            cmd = [str(self.etcd), "--name", f"m{i}", "--data-dir", str(self.root / f"m{i}")]
            cmd += ["--listen-client-urls", self.urls[i], "--advertise-client-urls", self.urls[i]]
            cmd += ["--listen-peer-urls", peers[i], "--initial-advertise-peer-urls", peers[i]]
            cmd += ["--initial-cluster", cluster, "--initial-cluster-state", "new"]
            cmd += ["--initial-cluster-token", "repl-h2h", *self.flags()]
            self.procs.start(
                cmd, self.root / f"m{i}.err", self.root / f"strace.{i}" if self.traced else None
            )
        for i in range(3):
            wait_port(ETCD_CLIENT + i)

    def ctl_text(
        self, fmt: str, *args: str, endpoints: list[str] | None = None, timeout: float = 20.0
    ) -> str:
        cmd = [str(self.etcdctl), "--endpoints", ",".join(endpoints or self.urls), "-w", fmt, *args]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            raise Harness(f"etcdctl {args[0]} failed: rc {r.returncode}")
        return r.stdout

    def ctl(self, *args: str, endpoints: list[str] | None = None, timeout: float = 20.0):
        out = self.ctl_text("json", *args, endpoints=endpoints, timeout=timeout)
        try:
            return json.loads(out)
        except json.JSONDecodeError:
            raise Harness(f"etcdctl {args[0]}: output is not JSON") from None

    def count(self, url: str) -> int:
        """Keys in one member's own store: a serializable read of that member alone. etcdctl
        3.7 takes --count-only with --write-out=fields and nothing else (rc 128 otherwise:
        etcdctl/ctlv3/command/get_command.go:106 at the pinned commit); the fields printer
        ends with a `"Count" : N` line (printer_fields.go:77)."""
        out = self.ctl_text(
            "fields", "get", "", "--prefix", "--count-only", "--consistency=s", endpoints=[url]
        )
        found = re.findall(r'^"Count" : (\d+)$', out, re.MULTILINE)
        if len(found) != 1:
            raise Harness("etcdctl get: its fields output names no one count")
        return int(found[0])

    def status(self) -> list[dict]:
        st = self.ctl("endpoint", "status")
        by = {x["Endpoint"]: x["Status"] for x in st}
        if set(by) != set(self.urls):
            raise Harness("etcd: endpoint status did not name every member")
        return [by[u] for u in self.urls]

    def leader(self, seconds: float = 30.0) -> int:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                st = self.status()
            except (Harness, subprocess.TimeoutExpired):
                time.sleep(0.2)
                continue
            leaders = {s.get("leader", 0) for s in st}
            mine = [i for i, s in enumerate(st) if s["header"]["member_id"] == s.get("leader", 0)]
            if len(leaders) == 1 and 0 not in leaders and len(mine) == 1:
                return mine[0]
            time.sleep(0.1)
        raise Harness("etcd: no single leader")

    def target(self, system: str, leader: int) -> str:
        return f"127.0.0.1:{ETCD_CLIENT + leader}"

    def metric(self, text: str, name: str) -> float:
        m = re.search(rf"^{re.escape(name)} (\S+)$", text, re.M)
        if not m:
            raise Harness(f"etcd: metric {name} not found")
        return float(m.group(1))

    def counters(self) -> list[dict]:
        st = self.status()
        out = []
        for i, s in enumerate(st):
            try:
                with urllib.request.urlopen(self.urls[i] + "/metrics", timeout=10) as f:
                    text = f.read().decode()
            except OSError:
                raise Harness(f"etcd: member {i} does not serve /metrics") from None
            out.append(
                {
                    "role": "leader"
                    if s["header"]["member_id"] == s.get("leader", 0)
                    else "follower",
                    "term": s.get("raftTerm", 0),
                    "leader_changes": int(
                        self.metric(text, "etcd_server_leader_changes_seen_total")
                    ),
                    "commit_index": s.get("raftIndex", 0),
                    "applied": s.get("raftAppliedIndex", 0),
                    "revision": s["header"].get("revision", 0),
                    "syncs": int(self.metric(text, "etcd_disk_wal_fsync_duration_seconds_count")),
                    "db_bytes": s.get("dbSize", 0),
                }
            )
        return out

    def converged(self, seconds: float = 30.0) -> bool:
        end = time.monotonic() + seconds
        last = None
        while time.monotonic() < end:
            try:
                c = self.counters()
            except (Harness, subprocess.TimeoutExpired):
                return False
            now = [(x["applied"], x["revision"]) for x in c]
            if len(set(now)) == 1 and now == last:
                return True
            last = now
            time.sleep(0.2)
        return False

    def state(self) -> dict:
        keys = [self.count(u) for u in self.urls]
        hk = self.ctl("endpoint", "hashkv")
        by = {x["Endpoint"]: x["HashKV"] for x in hk}
        hashes = [(by[u].get("hash", 0), by[u].get("hash_revision", 0)) for u in self.urls]
        self.procs.stop()
        return {"keys": keys, "hashes": [f"{h}@{rev}" for h, rev in hashes]}

    def check(self, client: dict, st: dict) -> str | None:
        return R.check_etcd(client, st["keys"], st["hashes"])


# ---------------------------------------------------------------- the host


def meminfo() -> dict[str, int]:
    out = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            out[k] = int(v.split()[0])  # kB
    except OSError:
        pass
    return out


def host_facts(work: Path) -> dict:
    models: list[str] = []
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                models.append(line.split(":", 1)[1].strip())
    except OSError:
        pass
    mount = None
    try:
        best = ""
        for line in Path("/proc/mounts").read_text().splitlines():
            dev, mp, fs, opts = line.split()[:4]
            if str(work.resolve()).startswith(mp) and len(mp) >= len(best):
                best, mount = (
                    mp,
                    {
                        "fs": fs,
                        "options": opts,
                        "device_kind": dev.rsplit("/", 1)[-1].rstrip("0123456789"),
                    },
                )
    except OSError:
        pass
    mem = meminfo()
    return {
        "cpu_models": sorted(set(models)),
        "cpus": os.cpu_count(),
        "mem_total_kb": mem.get("MemTotal"),
        "kernel": platform.release(),
        "work_mount": mount,
    }


def disk_probe(root: Path, n: int = 32) -> dict:
    """What a 4 KiB write + fdatasync costs on the work disk right now, n times. A covariate
    recorded beside each rung; no rule reads it."""
    path = root / "probe.bin"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
    try:
        os.pwrite(fd, b"\0" * (4096 * n), 0)
        os.fsync(fd)
        took = []
        for i in range(n):
            t = time.perf_counter_ns()
            os.pwrite(fd, b"\x01" * 4096, 4096 * i)
            os.fdatasync(fd) if hasattr(os, "fdatasync") else os.fsync(fd)
            took.append(time.perf_counter_ns() - t)
    finally:
        os.close(fd)
        path.unlink(missing_ok=True)
    took.sort()
    return {"n": n, "median_us": took[n // 2] // 1000, "max_us": took[-1] // 1000}


class MemWatch:
    """The lowest MemAvailable while a phase runs, sampled every second."""

    def __init__(self):
        self.low = None
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            v = meminfo().get("MemAvailable")
            if v is not None:
                self.low = v if self.low is None else min(self.low, v)
            self._stop.wait(1.0)

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._t.join()


# ---------------------------------------------------------------- the driver


class Driver:
    def __init__(self, a: argparse.Namespace):
        self.a = a
        self.blind = a.stage != "scored"
        self.work, self.out = Path(a.work), Path(a.out)
        self.client_bin = Path(a.build) / "src" / "server" / "repl_h2h_client"
        self.procs = Procs(self.work / "pids")
        self.t0 = time.monotonic()
        self.seq = 0
        self.held: list[str] = []  # RUNG_JSON lines of a stage that may not show its timing
        self.full: dict = {
            "schema": 1,
            "stage": a.stage,
            "dispatch": a.dispatch,
            "commit": a.commit,
            "blind": self.blind,
            "host": host_facts(self.work),
            "pins": {
                "etcd_version": R.ETCD_VERSION,
                "etcd_commit": R.ETCD_COMMIT,
                "etcd_sha256": R.ETCD_SHA256,
                "etcd_reported": a.etcd_reported,
            },
            "flags": {
                "ours": OursCluster(Path(a.build), self.work, self.procs).flags(),
                "etcd": EtcdCluster(Path(a.etcd_dir or "."), self.work, self.procs).flags(),
            },
            "order": list(R.block_order(a.dispatch)),
            "records": [],
            "complete": False,
        }

    # ---- what leaves the runner

    def public(self, rec: dict) -> dict:
        """A record as it may be printed and uploaded. Scored: whole. Otherwise only what
        was asked for and booleans: nothing that moves with either system's speed."""
        if not self.blind:
            return rec
        keep = (
            "kind",
            "seq",
            "system",
            "block",
            "pair",
            "named_rate",
            "rate",
            "attempt",
            "durable",
            "error",
        )
        out = {k: rec[k] for k in keep if k in rec}
        c = rec.get("client")
        if c is not None and c.get("mode") == "open":
            out["all_acked"] = c["acked"] == c["offered"]
            out["no_errors"] = c["errors"] == 0 and c["warm_errors"] == 0
            out["client_quiet"] = c["quiet"]
            # The instrument, not either system's speed: whether the client was on time.
            out["client_limited"] = {str(b): R.client_limited(rec, b) for b in R.BOUNDS_MS}
            out["request_bytes"] = c["request_bytes"]
        for k in (
            "leader_stable",
            "verdict",
            "ok",
            "finished",
            "all_acked",
            "members_alive",
            "mem_ok",
            "held",
        ):
            if k in rec:
                out[k] = rec[k]
        if "check" in rec:
            out["check_ok"] = rec["check"] is None
        if "syncs" in rec:
            out["syncs_moved"] = all(s > 0 for s in rec["syncs"])
        if rec.get("kind") in ("serial", "wire"):  # fixed write counts, nothing timed
            for k in (
                "writes",
                "acked",
                "errors",
                "counter_syncs",
                "strace_syncs",
                "expect_ok",
                "keys",
                "values_ok",
            ):
                if k in rec:
                    out[k] = rec[k]
        if rec.get("kind") == "tool":
            out["ran"] = rec.get("requests_per_s") is not None
        return out

    def emit(self, rec: dict) -> dict:
        self.seq += 1
        rec["seq"] = self.seq
        rec["at_s"] = round(time.monotonic() - self.t0, 1)
        self.full["records"].append(rec)
        self.write()
        line = "RUNG_JSON " + json.dumps(self.public(rec), separators=(",", ":"))
        if self.blind:
            # A public log stamps every line with the time it arrived, and the time between two
            # lines is how long a step took (the tool's 200,000 puts, the 2,000 serial writes).
            # So the lines wait for the end of the stage; --out has the record already.
            self.held.append(line)
        else:
            print(line, flush=True)
        return rec

    def write(self) -> None:
        for path, doc in (
            (self.work / "full.json", self.full),
            (self.out / f"repl-h2h-{self.a.stage}.json", self.public_doc()),
        ):
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(doc, indent=1) + "\n")
            tmp.replace(path)

    def public_doc(self) -> dict:
        if not self.blind:
            return self.full
        return self.full | {"records": [self.public(r) for r in self.full["records"]]}

    # ---- pieces

    def cluster(self, system: str, root: Path, **kw):
        if system == R.ETCD:
            return EtcdCluster(Path(self.a.etcd_dir), root, self.procs, **kw)
        return OursCluster(Path(self.a.build), root, self.procs, **kw)

    def fresh_root(self) -> Path:
        root = self.work / "cluster"
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        return root

    def client(self, system: str, target: str, mode: list[str], timeout: float) -> dict:
        path = self.work / "client.json"
        path.unlink(missing_ok=True)
        conns = R.BINARY_CONNS if system == R.OURS_BINARY else R.GRPC_CONNS
        cmd = [
            str(self.client_bin),
            "--arm",
            CLIENT_ARM[system],
            "--target",
            target,
            "--conns",
            str(conns),
        ]
        cmd += ["--pacers", str(R.PACERS), "--seed", str(R.SEED), "--json", str(path), *mode]
        with (self.work / "client.err").open("wb") as err:
            try:
                r = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=err, timeout=timeout)
            except subprocess.TimeoutExpired:
                raise Harness("client did not finish") from None
        if not path.is_file():
            raise Harness(f"client wrote no result (rc {r.returncode})")
        return json.loads(path.read_text())

    def rung(self, system: str, named_rate: int, attempt: int, window_s: int, **tags) -> dict:
        """One timed attempt at one rate on a fresh cluster."""
        rate = R.BLIND_RATE if self.blind else named_rate
        rec: dict = {
            "system": system,
            "named_rate": named_rate,
            "rate": rate,
            "attempt": attempt,
            **tags,
        }
        root = self.fresh_root()
        c = self.cluster(system, root)
        try:
            rec["probe"] = disk_probe(root)
            c.start()
            leader = c.leader()
            before = c.counters()
            mode = ["--rate", str(rate), "--warm-s", str(R.WARM_S), "--window-s", str(window_s)]
            mode += ["--drain-s", str(R.DRAIN_S)]
            with MemWatch() as mem:
                rec["client"] = self.client(
                    system, c.target(system, leader), mode, R.WARM_S + window_s + 90
                )
            alive = self.procs.alive()
            after = c.counters() if alive else None
            rec["members_alive"] = alive
            rec["mem_available_low_kb"] = mem.low
            rec["leader_stable"] = (
                alive
                and after[leader]["role"] == "leader"
                and [x["term"] for x in before] == [x["term"] for x in after]
                and [x["leader_changes"] for x in before] == [x["leader_changes"] for x in after]
            )
            if alive:
                rec["syncs"] = [y["syncs"] - x["syncs"] for x, y in zip(before, after, strict=True)]
                rec["after"] = after
                if c.converged():
                    rec["state"] = c.state()
                    rec["check"] = c.check(rec["client"], rec["state"])
                else:
                    rec["check"] = "not converged"
            else:
                rec["check"] = "a member died"
        except (Harness, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as e:
            rec["error"] = f"{type(e).__name__}: {e}" if not self.blind else type(e).__name__
            print(f"repl_h2h: rung error: {type(e).__name__}: {e}", file=sys.stderr)
        finally:
            self.procs.stop()
            self.keep_logs(root, rec)
            shutil.rmtree(root, ignore_errors=True)
            os.sync()
        return self.emit(rec)

    def keep_logs(self, root: Path, rec: dict) -> None:
        """After a rung that went wrong, the servers' last stderr lines stay in --work (never
        uploaded); the job prints them only in the unit stage."""
        if "error" not in rec and rec.get("check") is None:
            return
        dst = self.work / "errors" / f"{len(self.full['records']) + 1}"
        dst.mkdir(parents=True, exist_ok=True)
        for f in root.glob("*.err"):
            lines = f.read_text(errors="replace").splitlines()[-40:]
            (dst / f.name).write_text("\n".join(lines) + "\n")
        err = self.work / "client.err"
        if err.is_file():
            shutil.copy(err, dst / "client.err")

    def rate_attempts(
        self, system: str, named: int, window_s: int, **tags
    ) -> tuple[list[dict], bool]:
        """One rate under the attempt rule: a second attempt when the first fails at the
        tightest bound. Returns the attempts and whether the rate passes at the primary."""
        first = self.rung(system, named, 1, window_s, **tags)
        attempts = [first]
        if "error" in first:
            raise Harness("an attempt could not be run")
        again = (
            (not R.blind_verdict(system, named)) if self.blind else R.needs_second(first, system)
        )
        if again:
            attempts.append(self.rung(system, named, 2, window_s, **tags))
            if "error" in attempts[-1]:
                raise Harness("an attempt could not be run")
        ok = (
            R.blind_verdict(system, named)
            if self.blind
            else R.rate_passes(attempts, system, R.PRIMARY_MS)
        )
        return attempts, ok

    def ladder(self, system: str, block: int) -> list[tuple[int, bool]]:
        done: list[tuple[int, bool]] = []
        while (named := R.next_rate(system, done)) is not None:
            _, ok = self.rate_attempts(
                system, named, R.WINDOW_S, kind="ladder", block=block, pair=R.pair_of(block)
            )
            done.append((named, ok))
        self.emit(
            {
                "kind": "block",
                "system": system,
                "block": block,
                "pair": R.pair_of(block),
                "held": True,
            }
        )
        return done

    def tool(self, pair: int) -> dict:
        """etcd's own benchmark tool against the leader of a fresh cluster."""
        rec: dict = {
            "kind": "tool",
            "pair": pair,
            "total": R.TOOL_TOTAL,
            "conns": R.TOOL_CONNS,
            "clients": R.TOOL_CLIENTS,
            "key_space": R.TOOL_TOTAL,
        }
        root = self.fresh_root()
        c = self.cluster(R.ETCD, root)
        try:
            c.start()
            leader = c.leader()
            cmd = [str(self.a.tool), "--endpoints", c.urls[leader], "--conns", str(R.TOOL_CONNS)]
            cmd += ["--clients", str(R.TOOL_CLIENTS), "put", "--key-size", str(R.KEY_BYTES)]
            cmd += [
                "--val-size",
                str(R.VALUE_BYTES),
                "--total",
                str(R.TOOL_TOTAL),
                # The tool's default key space is 1: every put would overwrite one key.
                # Arm E writes a new key per request, so the tool does too.
                "--sequential-keys",
                "--key-space-size",
                str(R.TOOL_TOTAL),
            ]
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            m = re.search(r"Requests/sec:\s*([0-9.]+)", r.stdout)
            if r.returncode != 0 or not m:
                raise Harness(f"etcd's benchmark tool gave no figure (rc {r.returncode})")
            rec["requests_per_s"] = float(m.group(1))
            if not c.converged():
                raise Harness("etcd did not converge after its tool")
            st = c.state()
            rec["keys"] = st["keys"]
            rec["ok"] = st["keys"] == [R.TOOL_TOTAL] * 3 and len(set(st["hashes"])) == 1
        except (Harness, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as e:
            rec["error"] = f"{type(e).__name__}: {e}" if not self.blind else type(e).__name__
            print(f"repl_h2h: tool error: {type(e).__name__}: {e}", file=sys.stderr)
        finally:
            self.procs.stop()
            shutil.rmtree(root, ignore_errors=True)
            os.sync()
        return self.emit(rec)

    def serial(self, system: str, durable: bool) -> dict:
        """The durability check: SERIAL_WRITES writes with one in flight, the members under
        strace. Every answer needs two members to have synced it, so both counts reach
        2 x writes unless syncing is off (the negative controls: durable=False)."""
        rec: dict = {
            "kind": "serial",
            "system": system,
            "durable": durable,
            "writes": R.SERIAL_WRITES,
        }
        root = self.fresh_root()
        c = self.cluster(system, root, durable=durable, traced=True)
        try:
            c.start()
            leader = c.leader()
            before = c.counters()
            t0 = time.time()
            got = self.client(
                system,
                c.target(system, leader),
                ["--closed", str(R.SERIAL_WRITES), "--inflight", "1"],
                600,
            )
            t1 = time.time()
            after = c.counters()
            self.procs.stop()  # strace writes its last lines as the servers end
            rec["acked"], rec["errors"] = got["acked"], got["errors"]
            rec["counter_syncs"] = [
                y["syncs"] - x["syncs"] for x, y in zip(before, after, strict=True)
            ]
            rec["strace_syncs"] = [strace_count(root / f"strace.{i}", t0, t1) for i in range(3)]
            rec["ok"] = R.serial_ok(
                rec["acked"], sum(rec["counter_syncs"]), sum(rec["strace_syncs"])
            )
            rec["expect_ok"] = durable
        except (Harness, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as e:
            rec["error"] = f"{type(e).__name__}: {e}"
            print(f"repl_h2h: serial error: {type(e).__name__}: {e}", file=sys.stderr)
        finally:
            self.procs.stop()
            self.keep_logs(root, rec)
            shutil.rmtree(root, ignore_errors=True)
        return self.emit(rec)

    def wire(self) -> dict:
        """The hand-written PutRequest against the real server: every key the client wrote is
        there with its value, on every member."""
        n = 5000
        rec: dict = {"kind": "wire", "system": R.ETCD, "writes": n}
        root = self.fresh_root()
        c = self.cluster(R.ETCD, root)
        try:
            c.start()
            leader = c.leader()
            got = self.client(
                R.ETCD, c.target(R.ETCD, leader), ["--closed", str(n), "--inflight", "50"], 600
            )
            rec["acked"], rec["errors"] = got["acked"], got["errors"]
            if not c.converged():
                raise Harness("etcd did not converge")
            other = [c.urls[(leader + 1) % 3]]  # a member the client never spoke to
            got_kvs = c.ctl(
                "get", "", "--prefix", "--limit", "0", "--consistency=s", endpoints=other
            )
            pairs = {
                base64.b64decode(kv["key"]).decode(): base64.b64decode(kv.get("value", "")).decode()
                for kv in got_kvs.get("kvs", [])
            }
            rec["values_ok"] = pairs == {R.put_key(i): R.put_value(i) for i in range(n)}
            st = c.state()
            rec["keys"] = st["keys"]
            rec["ok"] = (
                got["acked"] == n
                and st["keys"] == [n] * 3
                and len(set(st["hashes"])) == 1
                and rec["values_ok"]
            )
        except (Harness, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as e:
            rec["error"] = f"{type(e).__name__}: {e}"
            print(f"repl_h2h: wire error: {type(e).__name__}: {e}", file=sys.stderr)
        finally:
            self.procs.stop()
            self.keep_logs(root, rec)
            shutil.rmtree(root, ignore_errors=True)
        return self.emit(rec)

    def fill(self, system: str) -> dict:
        """The memory check: FILL_WRITES writes, closed loop, in a phase that lasts
        FILL_BUDGET_S however fast the system is."""
        rec: dict = {"kind": "fill", "system": system, "writes": R.FILL_WRITES}
        root = self.fresh_root()
        c = self.cluster(system, root)
        end = time.monotonic() + R.FILL_BUDGET_S
        try:
            c.start()
            leader = c.leader()
            mode = [
                "--closed",
                str(R.FILL_WRITES),
                "--inflight",
                str(R.FILL_INFLIGHT),
                "--stall-s",
                "120",
            ]
            with MemWatch() as mem:
                try:
                    got = self.client(
                        system,
                        c.target(system, leader),
                        mode,
                        max(1.0, end - time.monotonic() - 60),
                    )
                except Harness:
                    got = None
                rec["finished"] = got is not None and got["finished"]
                rec["all_acked"] = got is not None and got["acked"] == R.FILL_WRITES
                rec["members_alive"] = self.procs.alive()
                if rec["members_alive"] and rec["finished"]:
                    c.converged(60)
            total = meminfo().get("MemTotal")
            rec["mem_ok"] = bool(
                total and mem.low is not None and mem.low * 100 >= R.MEM_MIN_PCT * total
            )
            rec["ok"] = (
                rec["finished"] and rec["all_acked"] and rec["members_alive"] and rec["mem_ok"]
            )
        except (Harness, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as e:
            rec["error"] = type(e).__name__
            print(f"repl_h2h: fill error: {type(e).__name__}: {e}", file=sys.stderr)
        finally:
            self.procs.stop()
            shutil.rmtree(root, ignore_errors=True)
            os.sync()
            time.sleep(max(0.0, end - time.monotonic()))  # the phase's length says nothing
        return self.emit(rec)

    # ---- stages

    def stage_unit(self) -> bool:
        ok = True
        for system, durable in (
            (R.OURS_GRPC, True),
            (R.ETCD, True),
            (R.OURS_GRPC, False),
            (R.ETCD, False),
        ):
            rec = self.serial(system, durable)
            ok &= "error" not in rec and rec["ok"] == durable
            if not durable and "error" not in rec:  # the control fails for the right reason
                ok &= rec["acked"] == R.SERIAL_WRITES
        w = self.wire()
        ok &= "error" not in w and w["ok"]
        for system in R.ARMS:
            rec = self.rung(system, R.COARSE[0], 1, 5, kind="smoke")
            ok &= "error" not in rec and rec["check"] is None and rec["leader_stable"]
            c = rec.get("client", {})
            ok &= c.get("acked") == c.get("offered") and c.get("errors") == 0
        t = self.tool(0)
        ok &= "error" not in t and t.get("ok") is True
        return ok

    def stage_fill(self) -> bool:
        """Our side only: New-only flow means our books and logs only grow for the length of a
        rung, so the longest rung at the top rate must fit in memory. etcd is not filled: whether
        it finishes this many writes inside the phase is a statement about its speed, which no
        run before the prediction may make."""
        return self.fill(R.OURS_BINARY).get("ok") is True

    def stage_job(self) -> bool:
        """The job: each system's durability check, six blocks in a mirror with etcd's own
        tool after its block in each half, then one sustain rung per gRPC system."""
        for system in (R.OURS_GRPC, R.ETCD):
            rec = self.serial(system, True)
            if "error" in rec or not rec["ok"]:
                print(
                    "repl_h2h: the durability check did not hold: the job is void", file=sys.stderr
                )
                return False
        order = R.block_order(self.a.dispatch)
        ladders: dict[str, list[list[tuple[int, bool]]]] = {s: [] for s in R.ARMS}
        try:
            for block, system in enumerate(order):
                if time.monotonic() - self.t0 > self.a.budget_s:
                    raise Harness("out of time")
                ladders[system].append(self.ladder(system, block))
                if system == R.ETCD and "error" in self.tool(R.pair_of(block)):
                    raise Harness("etcd's own tool did not run")
            for system in order[:2]:  # the two gRPC systems, in this job's order
                passing = [r for done in ladders[system] for r, ok in done if ok]
                if not passing:
                    self.emit(
                        {"kind": "sustain", "system": system, "named_rate": None, "held": True}
                    )
                    continue
                self.rate_attempts(system, max(passing), R.SUSTAIN_WINDOW_S, kind="sustain")
        except Harness as e:
            print(f"repl_h2h: stopped: {e}", file=sys.stderr)
            return False
        return True

    def run(self) -> int:
        self.write()
        stage = {
            "unit": self.stage_unit,
            "fill": self.stage_fill,
            "blind": self.stage_job,
            "scored": self.stage_job,
        }
        try:
            ok = stage[self.a.stage]()
        finally:
            self.procs.stop()
            for line in self.held:
                print(line)
            sys.stdout.flush()
        self.full["complete"] = bool(ok)
        self.write()
        n = len(self.full["records"])
        print(f"RESULT repl_h2h stage={self.a.stage} ok={int(bool(ok))} records={n}")
        return 0 if ok else 1


def strace_count(path: Path, t0: float, t1: float) -> int:
    """fsync and fdatasync calls that began in [t0, t1] (wall clock, as strace -ttt stamps)."""
    n = 0
    with path.open(errors="replace") as f:
        for line in f:
            m = STRACE_LINE.match(line)
            if m and t0 <= float(m.group(1)) <= t1:
                n += 1
    return n


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--stage", required=True, choices=("unit", "fill", "blind", "scored"))
    ap.add_argument("--build", required=True)
    ap.add_argument("--etcd-dir", help="folder holding the release's etcd and etcdctl")
    ap.add_argument("--tool", help="etcd's own benchmark tool, built from the release's commit")
    ap.add_argument(
        "--work", required=True, help="scratch folder on the disk under test; never uploaded"
    )
    ap.add_argument("--out", required=True, help="the folder that is uploaded")
    ap.add_argument(
        "--dispatch",
        type=int,
        default=1,
        help="which dispatch of the series (sets the block order)",
    )
    ap.add_argument("--commit", default="")
    ap.add_argument("--etcd-reported", default="", help="what `etcd --version` printed")
    ap.add_argument(
        "--budget-s", type=float, default=5400.0, help="no new block starts after this long"
    )
    a = ap.parse_args(argv)
    work, out = Path(a.work).resolve(), Path(a.out).resolve()
    if work == out or out in work.parents:
        raise SystemExit("--work must not be inside --out")
    work.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    return Driver(a).run()


if __name__ == "__main__":
    sys.exit(main())
