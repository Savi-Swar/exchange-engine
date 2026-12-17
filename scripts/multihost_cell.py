#!/usr/bin/env python3
"""3 shards on one GitHub runner, the client on another: the multi-host cell.

bench/predictions/2026-12-17-multihost-cell.md. Two jobs of .github/workflows/multihost.yml
run this, one per role:

  multihost_cell.py --role shards --build build --addr-out addr/a.json \\
      --peer-file peer/peer.json --out a.json
  multihost_cell.py --role client --build build --input flow.bin --addr-out addr/b.json \\
      --peer-file peer/peer.json --out result.json

Both open the tunnel as scripts/multihost_probe.py does: a UDP hole punch through each
runner's NAT, then kernel WireGuard on the punched port (keys made by root per run;
only public keys are exchanged). Then the client drives everything over a small TCP
control channel to the shard runner (10.99.0.1:40200). Each row is one loadgen run:

  remote  loadgen on the client runner, 3 shards on the shard runner, over the tunnel;
          100 48-byte TCP ping-pongs over the tunnel just before and just after
  local   loadgen and 3 shards on the client runner, over loopback

each with an engine arm and an echo arm (--echo), 3 blocks of 4 in rotated order.
Engine rows replay every shard's input log and compare it with the shard's events.
The client writes the result (rows, both runners' machine facts) to --out and prints
each row as a ROUND_JSON line. Linux only (reads /proc).
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("multihost_probe", HERE / "multihost_probe.py")
probe = importlib.util.module_from_spec(spec)
sys.modules["multihost_probe"] = probe
spec.loader.exec_module(probe)

SHARD_IP, CLIENT_IP = probe.TUNNEL["a"], probe.TUNNEL["b"]
CONTROL_PORT, ECHO_PORT = 40200, 40100
REMOTE_PORTS = {
    "grpc": 50051,
    "binary": 50061,
}  # shard i: base + i, on the shard runner
LOCAL_PORTS = {"grpc": 51051, "binary": 51061}  # on the client runner


def order(blocks: int) -> list[tuple[int, str, str]]:
    """(block, where, arm): block k runs the four cells rotated left by k."""
    cells = [
        ("remote", "engine"),
        ("local", "echo"),
        ("remote", "echo"),
        ("local", "engine"),
    ]
    return [(k, *cells[(k + i) % 4]) for k in range(blocks) for i in range(4)]


def machine() -> dict:
    model = ""
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            model = line.split(":", 1)[1].strip()
            break
    region = subprocess.run(
        [
            "curl",
            "-s",
            "-m",
            "3",
            "-H",
            "Metadata:true",
            "http://169.254.169.254/metadata/instance/compute/location?api-version=2021-02-01&format=text",
        ],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return {
        "cpu_model": model,
        "cpus": os.cpu_count(),
        "region": region or None,
        "platform": platform.platform(),
        "load_1m": round(os.getloadavg()[0], 2),
    }


def cpu_s(pid: int) -> float:
    """utime + stime of a process, in seconds, from /proc."""
    f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def wait_port(port: int, proc: subprocess.Popen, timeout: float = 20) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"shard exited rc={proc.returncode}: {proc.stderr.read()[-2000:]}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never opened")


class Shards:
    """3 exchange_server processes with fresh log directories."""

    def __init__(self, build: Path, work: Path, name: str, arm: str, ports: dict, symbols: int):
        self.build, self.arm, self.dirs, self.procs = build, arm, [], []
        self.bports = [ports["binary"] + i for i in range(3)]
        for i in range(3):
            d = work / f"{name}-s{i}"
            d.mkdir(parents=True)
            args = [
                str(build / "src/server/exchange_server"),
                "--port",
                str(ports["grpc"] + i),
                "--shard",
                str(i),
                "--shards",
                "3",
                "--symbols",
                str(symbols),
                "--log-dir",
                str(d),
                "--binary-port",
                str(self.bports[i]),
            ]
            if arm == "echo":
                args.append("--echo")
            p = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
            self.dirs.append(d)
            self.procs.append(p)
        for p, port in zip(self.procs, self.bports, strict=True):
            wait_port(port, p)
        self.t0, self.c0 = time.monotonic(), [cpu_s(p.pid) for p in self.procs]

    def stop(self) -> dict:
        el = time.monotonic() - self.t0
        cores = [
            round((cpu_s(p.pid) - c) / el, 3) for p, c in zip(self.procs, self.c0, strict=True)
        ]
        for p in self.procs:
            p.send_signal(signal.SIGTERM)
        for p in self.procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        out = {"shard_cores": cores, "logs_replay_identical": None}
        if self.arm == "engine":
            same = []
            for d in self.dirs:
                r = subprocess.run(
                    [
                        str(self.build / "src/replay/replay"),
                        str(d / "input.bin"),
                        "--out",
                        str(d / "replayed.bin"),
                    ],
                    capture_output=True,
                )
                same.append(
                    r.returncode == 0
                    and (d / "replayed.bin").read_bytes() == (d / "events.bin").read_bytes()
                )
            out["logs_replay_identical"] = same
        for d in self.dirs:
            shutil.rmtree(d, ignore_errors=True)
        return out


def echo_server(ip: str, port: int) -> None:
    """Echo 48-byte messages back, any number of connections (the tunnel ping-pong)."""
    ls = socket.create_server((ip, port))

    def serve(c: socket.socket) -> None:
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with c:
            while (d := c.recv(probe.MSG, socket.MSG_WAITALL)) and len(d) == probe.MSG:
                c.sendall(d)

    def loop() -> None:
        while True:
            c, _ = ls.accept()
            threading.Thread(target=serve, args=(c,), daemon=True).start()

    threading.Thread(target=loop, daemon=True).start()


def pingpong(ip: str, port: int, n: int = 100) -> dict:
    c = probe.connect(ip, port)
    c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    c.settimeout(10)
    msg, rtts = b"x" * probe.MSG, []
    with c:
        for _ in range(n):
            t = time.perf_counter()
            c.sendall(msg)
            c.recv(probe.MSG, socket.MSG_WAITALL)
            rtts.append((time.perf_counter() - t) * 1e3)
    q = sorted(rtts)
    return {
        "n": n,
        "p50_ms": round(statistics.median(q), 3),
        "p99_ms": round(q[min(n - 1, int(0.99 * n))], 3),
        "max_ms": round(q[-1], 3),
    }


def loadgen(build: Path, ip: str, ports: list[int], a, js: Path) -> dict:
    args = [
        str(build / "src/server/loadgen"),
        "--targets",
        ",".join(f"{ip}:{p}" for p in ports),
        "--input",
        str(a.input),
        "--rate",
        str(a.rate),
        "--warmup",
        str(a.warmup),
        "--mode",
        "binary",
        "--binary-client",
        "shared",
        "--json",
        str(js),
    ]
    t0 = time.monotonic()
    r = subprocess.run(args, capture_output=True, text=True)
    lg = json.loads(js.read_text()) if js.exists() else {}
    return {
        "rc": r.returncode,
        "wall_s": round(time.monotonic() - t0, 2),
        "loadgen": lg,
        "loadgen_tail": (r.stdout + r.stderr)[-1500:] if r.returncode else "",
    }


def tunnel(a, side: str) -> dict:
    """The probe's punch + WireGuard, then wait until the peer answers over the tunnel."""
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    u.bind(("0.0.0.0", a.udp_port))
    pub = probe.new_key()
    maps = [probe.stun(u, s) for s in probe.STUN_SERVERS]
    ports = {tuple(m["mapped"]) for m in maps if "mapped" in m}
    me = {
        "side": side,
        "stun": maps,
        "endpoint_independent_mapping": probe.eim(maps),
        "public_ip": next(iter(ports))[0] if ports else None,
        "mapped_port": next(iter(ports))[1] if len(ports) == 1 else None,
        "wg_pub": pub,
    }
    a.addr_out.parent.mkdir(parents=True, exist_ok=True)
    a.addr_out.write_text(json.dumps(me))
    t0 = time.monotonic()
    while not a.peer_file.exists():
        if time.monotonic() - t0 > a.peer_wait_s:
            raise RuntimeError("peer addresses never arrived")
        time.sleep(0.5)
    peer = json.loads(a.peer_file.read_text())
    if not (me["mapped_port"] and peer.get("mapped_port")):
        raise RuntimeError(f"no single mapped UDP port: me {maps}, peer {peer.get('stun')}")
    punched = probe.punch(u, (peer["public_ip"], peer["mapped_port"]), 10, side)
    u.close()
    probe.wg_up(side, a.udp_port, peer)
    other = probe.TUNNEL["b" if side == "a" else "a"]
    t0 = time.monotonic()
    while subprocess.run(["ping", "-c", "1", "-W", "1", other], capture_output=True).returncode:
        if time.monotonic() - t0 > 60:
            raise RuntimeError("no ping across the tunnel in 60 s")
    return {
        "punch": {k: v for k, v in punched.items() if k != "peer"},
        "tunnel_up_s": round(time.monotonic() - t0, 1),
    }


def send(c: socket.socket, obj: dict) -> None:
    c.sendall((json.dumps(obj) + "\n").encode())


def lines(c: socket.socket):
    buf = b""
    while True:
        d = c.recv(65536)
        if not d:
            return
        buf += d
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            yield json.loads(line)


def shard_role(a, work: Path) -> dict:
    echo_server(SHARD_IP, ECHO_PORT)
    ls = socket.create_server((SHARD_IP, CONTROL_PORT))
    ls.settimeout(a.peer_wait_s)
    c, _ = ls.accept()
    send(c, {"machine": machine()})
    current, served = None, []
    for msg in lines(c):
        if msg["cmd"] == "start":
            try:
                current = Shards(a.build, work, msg["name"], msg["arm"], REMOTE_PORTS, a.symbols)
                send(
                    c,
                    {
                        "ok": True,
                        "ports": current.bports,
                        "load_1m": round(os.getloadavg()[0], 2),
                    },
                )
            except RuntimeError as e:
                send(c, {"ok": False, "error": str(e)})
        elif msg["cmd"] == "stop":
            res = current.stop() if current else {"error": "no shards running"}
            res["load_1m"] = round(os.getloadavg()[0], 2)
            current = None
            served.append(msg["name"])
            send(c, res)
        elif msg["cmd"] == "bye":
            send(c, {"ok": True})
            break
    return {"served": served}


def client_role(a, work: Path, info: dict) -> dict:
    c = probe.connect(SHARD_IP, CONTROL_PORT, wait_s=120)
    inbox = lines(c)
    shard_machine = next(inbox)["machine"]
    me = machine()
    rows = []
    for block, where, arm in order(a.blocks):
        name = f"{where}-{arm}-{block}"
        js = work / f"{name}.json"
        row = {
            "block": block,
            "where": where,
            "arm": arm,
            "load_1m_before": round(os.getloadavg()[0], 2),
        }
        if where == "remote":
            row["tunnel_before"] = pingpong(SHARD_IP, ECHO_PORT)
            send(c, {"cmd": "start", "name": name, "arm": arm})
            started = next(inbox)
            if not started.get("ok"):
                raise RuntimeError(f"{name}: {started}")
            row["shard_load_1m_before"] = started["load_1m"]
            row.update(loadgen(a.build, SHARD_IP, started["ports"], a, js))
            send(c, {"cmd": "stop", "name": name})
            stopped = next(inbox)
            row["shard_load_1m_after"] = stopped.pop("load_1m")
            row.update(stopped)
            row["tunnel_after"] = pingpong(SHARD_IP, ECHO_PORT)
        else:
            sh = Shards(a.build, work, name, arm, LOCAL_PORTS, a.symbols)
            row.update(loadgen(a.build, "127.0.0.1", sh.bports, a, js))
            row.update(sh.stop())
        row["load_1m_after"] = round(os.getloadavg()[0], 2)
        rows.append(row)
        print("ROUND_JSON " + json.dumps(row), flush=True)
        a.out.write_text(json.dumps(doc(a, info, me, shard_machine, rows), indent=1) + "\n")
    send(c, {"cmd": "bye"})
    next(inbox, None)
    return doc(a, info, me, shard_machine, rows)


def doc(a, info: dict, me: dict, shard_machine: dict, rows: list) -> dict:
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout
    return {
        "prediction": "bench/predictions/2026-12-17-multihost-cell.md",
        "commit": commit.strip(),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "rate": a.rate,
        "warmup": a.warmup,
        "symbols": a.symbols,
        "shards": 3,
        "input": a.input.name if a.input else None,
        "blocks": a.blocks,
        "client_machine": me,
        "shard_machine": shard_machine,
        "tunnel": info,
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--role", choices=["shards", "client"], required=True)
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path)
    ap.add_argument("--addr-out", type=Path, required=True)
    ap.add_argument("--peer-file", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--blocks", type=int, default=3)
    ap.add_argument("--udp-port", type=int, default=40000)
    ap.add_argument("--peer-wait-s", type=float, default=1500)
    a = ap.parse_args(argv)
    if a.role == "client" and not a.input:
        ap.error("--input is required for the client")
    a.build = a.build.resolve()
    work = Path(tempfile.mkdtemp(prefix="multihost-"))
    side = "a" if a.role == "shards" else "b"
    try:
        info = tunnel(a, side)
        out = shard_role(a, work) if a.role == "shards" else client_role(a, work, info)
        out["tunnel"] = info
        a.out.write_text(json.dumps(out, indent=1) + "\n")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
