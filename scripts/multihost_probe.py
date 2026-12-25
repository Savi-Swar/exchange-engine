#!/usr/bin/env python3
"""Can two GitHub-hosted runners reach each other with no account, no spend and no relay?

One side per runner (.github/workflows/multihost-probe.yml runs two). Each side:
  1. binds UDP --udp-port and TCP --tcp-port (listening);
  2. asks two STUN servers (Google, Cloudflare) for its public UDP mapping from that
     socket: the same mapped port for both means the NAT maps per source port
     (endpoint-independent), the case where a UDP hole punch can work;
  3. writes its addresses to --addr-out and waits for the peer's at --peer-file;
  4. tries TCP to the peer's public and private IPs, then for --seconds sends a UDP
     ping every 100 ms to the peer's mapped address, answers the peer's pings, and
     times the pongs (round trip, runner to runner);
  5. writes everything to --out (JSON) and prints it as a PROBE_JSON line.

With --wg (needs wireguard-tools and sudo), after the punch each side closes its UDP
socket and brings up a kernel WireGuard interface on the same port, so the NAT mapping
the punch opened carries the tunnel (a: 10.99.0.1, b: 10.99.0.2, keys made per run).
Over the tunnel it measures ICMP ping, TCP ping-pong round trips of 48-byte messages
(b to a), and TCP bulk throughput of 48-byte messages for 10 s (b to a).

Standard library only. Exit 0 whatever the network allowed: the result is the data.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import statistics
import struct
import subprocess
import threading
import time
from pathlib import Path

MAGIC = 0x2112A442
STUN_SERVERS = (("stun.l.google.com", 19302), ("stun.cloudflare.com", 3478))


def stun_request(txid: bytes) -> bytes:
    return struct.pack("!HHI", 0x0001, 0, MAGIC) + txid


def parse_mapped(data: bytes, txid: bytes) -> tuple[str, int] | None:
    """XOR-MAPPED-ADDRESS (or MAPPED-ADDRESS) from a STUN binding success response."""
    if len(data) < 20 or data[8:20] != txid:
        return None
    mtype, length, cookie = struct.unpack("!HHI", data[:8])
    if mtype != 0x0101 or cookie != MAGIC:
        return None
    i, end, plain = 20, 20 + length, None
    while i + 4 <= min(end, len(data)):
        atype, alen = struct.unpack("!HH", data[i : i + 4])
        v = data[i + 4 : i + 4 + alen]
        if atype in (0x0020, 0x8020) and len(v) >= 8 and v[1] == 1:
            port = struct.unpack("!H", v[2:4])[0] ^ (MAGIC >> 16)
            ip = struct.unpack("!I", v[4:8])[0] ^ MAGIC
            return socket.inet_ntoa(struct.pack("!I", ip)), port
        if atype == 0x0001 and len(v) >= 8 and v[1] == 1:
            plain = socket.inet_ntoa(v[4:8]), struct.unpack("!H", v[2:4])[0]
        i += 4 + alen + (-alen % 4)
    return plain


def stun(sock: socket.socket, server: tuple[str, int], tries: int = 4) -> dict:
    try:
        addr = (socket.gethostbyname(server[0]), server[1])
    except OSError as e:
        return {"server": f"{server[0]}:{server[1]}", "error": f"resolve: {e}"}
    for _ in range(tries):
        txid = os.urandom(12)
        sock.sendto(stun_request(txid), addr)
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            sock.settimeout(max(0.01, deadline - time.monotonic()))
            try:
                data, src = sock.recvfrom(2048)
            except TimeoutError:
                break
            m = parse_mapped(data, txid) if src == addr else None
            if m:
                return {"server": f"{server[0]}:{server[1]}", "mapped": list(m)}
    return {"server": f"{server[0]}:{server[1]}", "error": "no answer"}


def eim(maps: list[dict]) -> bool | None:
    """True: two STUN servers saw the same public address and port from one socket
    (the NAT maps per source port, so a hole punch can work). False: they differed.
    None: fewer than two answers, so it is not known."""
    got = [tuple(m["mapped"]) for m in maps if "mapped" in m]
    return None if len(got) < 2 else len(set(got)) == 1


def private_ip() -> str | None:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 53))  # no packet is sent; picks the outbound interface
        return s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()


def tcp_try(ip: str | None, port: int, timeout: float = 3.0) -> dict:
    if not ip:
        return {"ip": None, "ok": False, "error": "no address"}
    t0 = time.monotonic()
    try:
        with socket.create_connection((ip, port), timeout=timeout) as c:
            c.sendall(b"hello\n")
            return {
                "ip": ip,
                "ok": True,
                "connect_ms": round((time.monotonic() - t0) * 1e3, 3),
            }
    except OSError as e:
        return {"ip": ip, "ok": False, "error": type(e).__name__ + ": " + str(e)}


def punch(sock: socket.socket, peer: tuple[str, int], seconds: float, side: str) -> dict:
    """Ping the peer's mapped address every 100 ms; answer its pings; time our pongs.

    The first ping from the peer names the address its NAT really used (`learned`). When
    that differs from `peer` (the peer's NAT maps per destination, so the port its STUN
    servers saw is not the one it uses for us), later pings go to the learned address."""
    sent = got_pings = 0
    rtts: list[float] = []
    first_rx = None
    learned = None
    t0 = time.monotonic()
    next_send = t0
    sock.setblocking(False)
    while (now := time.monotonic()) - t0 < seconds:
        if now >= next_send:
            sock.sendto(f"ping {side} {now:.9f}".encode(), peer)
            sent += 1
            next_send += 0.1
        try:
            data, src = sock.recvfrom(2048)
        except BlockingIOError:
            time.sleep(0.002)
            continue
        parts = data.decode(errors="replace").split()
        if len(parts) == 3 and parts[0] == "ping" and parts[1] != side:
            got_pings += 1
            first_rx = first_rx if first_rx is not None else round(now - t0, 3)
            if learned is None:
                learned = src
                peer = src
            sock.sendto(b"pong " + parts[1].encode() + b" " + parts[2].encode(), src)
        elif len(parts) == 3 and parts[0] == "pong" and parts[1] == side:
            rtts.append((time.monotonic() - float(parts[2])) * 1e3)
    out = {"peer": list(peer), "seconds": seconds, "pings_sent": sent,
           "pings_received": got_pings, "pongs": len(rtts), "first_rx_s": first_rx,
           "learned": list(learned) if learned else None}  # fmt: skip
    if rtts:
        q = sorted(rtts)
        out["rtt_ms"] = {"min": round(q[0], 3), "p50": round(statistics.median(q), 3),
                         "p99": round(q[min(len(q) - 1, int(0.99 * len(q)))], 3),
                         "max": round(q[-1], 3)}  # fmt: skip
    return out


def mapping(addr: dict) -> str:
    """A side's NAT mapping from its STUN answers: one public port for both servers is
    endpoint-independent (a hole punch can aim at it), two ports endpoint-dependent."""
    e = addr.get("endpoint_independent_mapping")
    if addr.get("mapped_port") is not None:
        return "endpoint-independent" if e is not False else "unknown"
    return "endpoint-dependent" if e is False else "unknown"


def plan(me: dict, peer: dict) -> dict:
    """How to punch, from both sides' addresses (2026-12-24, after an AWS-hosted runner
    with an endpoint-dependent NAT met an Azure one in run 51635944005):

      both     both endpoint-independent: each aims at the other's mapped port, and
               WireGuard on each side has a fixed endpoint (as before);
      to-peer  only the peer is: aim at its mapped port, fixed WireGuard endpoint;
      learn    only this side is: aim at the peer's public IP (the port its first STUN
               server saw, which opens an address filter on this side's NAT), answer
               whatever address the peer's pings come from, and give WireGuard that
               address, or no endpoint so it learns it from the first handshake
               (roaming). Works when this side's NAT filters by address or not at all;
      none     neither side has a usable mapping: no tunnel."""
    mine, theirs = me.get("mapped_port") is not None, peer.get("mapped_port") is not None
    if not peer.get("public_ip"):
        return {"mode": "none", "target": None}
    if theirs:
        return {"mode": "both" if mine else "to-peer",
                "target": [peer["public_ip"], peer["mapped_port"]]}  # fmt: skip
    if mine:
        ports = [m["mapped"][1] for m in peer.get("stun", []) if "mapped" in m]
        if ports:
            return {"mode": "learn", "target": [peer["public_ip"], ports[0]]}
    return {"mode": "none", "target": None}


def cloud_region() -> dict:
    """Which cloud this runner is on and its region, from the instance metadata service
    (Azure first, then AWS IMDSv2); None for what is not known."""
    az = subprocess.run(
        ["curl", "-s", "-m", "3", "-H", "Metadata:true",
         "http://169.254.169.254/metadata/instance/compute/location?api-version=2021-02-01&format=text"],
        capture_output=True, text=True,
    ).stdout.strip()  # fmt: skip
    if az and " " not in az and "<" not in az:
        return {"cloud": "azure", "region": az}
    tok = subprocess.run(
        ["curl", "-s", "-m", "3", "-X", "PUT", "http://169.254.169.254/latest/api/token",
         "-H", "X-aws-ec2-metadata-token-ttl-seconds: 60"],
        capture_output=True, text=True,
    ).stdout.strip()  # fmt: skip
    if tok and " " not in tok and "<" not in tok:
        reg = subprocess.run(
            ["curl", "-s", "-m", "3", "-H", f"X-aws-ec2-metadata-token: {tok}",
             "http://169.254.169.254/latest/meta-data/placement/region"],
            capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip
        return {"cloud": "aws", "region": reg if reg and " " not in reg else None}
    return {"cloud": None, "region": None}


def nat_pair(me: dict, peer: dict, plan_: dict) -> dict:
    """The NAT pair drawn, as data: each side's mapping type and cloud, and the plan."""
    return {
        "mode": plan_["mode"],
        "self": {"mapping": mapping(me), "cloud": (me.get("where") or {}).get("cloud")},
        "peer": {"mapping": mapping(peer), "cloud": (peer.get("where") or {}).get("cloud")},
    }


TUNNEL = {"a": "10.99.0.1", "b": "10.99.0.2"}
ECHO_PORT, SINK_PORT, MSG = 40100, 40101, 48


def sh(*cmd: str, inp: str | None = None) -> str:
    return subprocess.run(cmd, input=inp, capture_output=True, text=True, check=True).stdout.strip()


KEY_FILE = "/etc/wireguard/probe.key"


def new_key() -> str:
    """root makes the private key straight into a root-only file; this process only ever
    sees the public key (the repo and its logs are public)."""
    sh("sudo", "sh", "-c", f"umask 077; mkdir -p /etc/wireguard; wg genkey > {KEY_FILE}")
    return sh("sudo", "sh", "-c", f"wg pubkey < {KEY_FILE}")


def wg_up(side: str, port: int, peer: dict, endpoint: list | None = None) -> dict:
    """endpoint: [ip, port] the peer is reached at; None leaves WireGuard to learn it from
    the peer's first handshake (roaming). Before 2026-12-24 always the peer's mapped port."""
    other = "b" if side == "a" else "a"
    if endpoint is None and peer.get("mapped_port") is not None:
        endpoint = [peer["public_ip"], peer["mapped_port"]]
    ep = ["endpoint", f"{endpoint[0]}:{endpoint[1]}"] if endpoint else []
    sh("sudo", "ip", "link", "add", "wg0", "type", "wireguard")
    sh("sudo", "wg", "set", "wg0", "listen-port", str(port), "private-key", KEY_FILE,
       "peer", peer["wg_pub"], *ep,
       "allowed-ips", TUNNEL[other] + "/32", "persistent-keepalive", "1")  # fmt: skip
    sh("sudo", "ip", "addr", "add", TUNNEL[side] + "/24", "dev", "wg0")
    sh("sudo", "ip", "link", "set", "wg0", "up")
    return {"tunnel_ip": TUNNEL[side], "peer_tunnel_ip": TUNNEL[other], "endpoint": endpoint}


def ping(ip: str) -> dict:
    out = subprocess.run(["ping", "-c", "200", "-i", "0.05", "-q", ip],
                         capture_output=True, text=True).stdout  # fmt: skip
    res = {"raw": out.strip().splitlines()[-2:]}
    for line in out.splitlines():
        if "rtt" in line and "=" in line:
            mn, avg, mx, mdev = line.split("=")[1].split()[0].split("/")
            res.update(min_ms=float(mn), avg_ms=float(avg), max_ms=float(mx), mdev_ms=float(mdev))
    return res


def tcp_servers(ip: str, done: threading.Event, sink: dict) -> None:
    """a: echo every 48-byte message back (ping-pong), and count what the sink gets."""

    def echo() -> None:
        ls = socket.create_server((ip, ECHO_PORT))
        c, _ = ls.accept()
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while (d := c.recv(MSG, socket.MSG_WAITALL)) and len(d) == MSG:
            c.sendall(d)

    def drain() -> None:
        ls = socket.create_server((ip, SINK_PORT))
        c, _ = ls.accept()
        t0, n = time.monotonic(), 0
        while d := c.recv(1 << 20):
            n += len(d)
        sink.update(bytes=n, seconds=round(time.monotonic() - t0, 3))
        done.set()

    for f in (echo, drain):
        threading.Thread(target=f, daemon=True).start()


def connect(ip: str, port: int, wait_s: float = 60) -> socket.socket:
    t0 = time.monotonic()
    while True:
        try:
            return socket.create_connection((ip, port), timeout=5)
        except OSError:
            if time.monotonic() - t0 > wait_s:
                raise
            time.sleep(0.5)


def tcp_client(ip: str, n: int = 1000, bulk_s: float = 10) -> dict:
    """b: n ping-pongs of one 48-byte message, then 48-byte messages as fast as TCP
    takes them for bulk_s seconds."""
    c = connect(ip, ECHO_PORT)
    c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    c.settimeout(10)
    msg, rtts = b"x" * MSG, []
    for _ in range(n):
        t = time.perf_counter()
        c.sendall(msg)
        c.recv(MSG, socket.MSG_WAITALL)
        rtts.append((time.perf_counter() - t) * 1e3)
    c.close()
    q = sorted(rtts)
    out = {"pingpong": {"n": n, "p50_ms": round(statistics.median(q), 3),
                        "p99_ms": round(q[int(0.99 * len(q))], 3),
                        "min_ms": round(q[0], 3), "max_ms": round(q[-1], 3)}}  # fmt: skip
    s = connect(ip, SINK_PORT)
    block, sent, t0 = msg * 1024, 0, time.monotonic()
    while time.monotonic() - t0 < bulk_s:
        s.sendall(block)
        sent += len(block)
    s.shutdown(socket.SHUT_WR)
    s.recv(1)  # the sink closes after it has read everything
    el = time.monotonic() - t0
    out["bulk"] = {"bytes": sent, "seconds": round(el, 3), "mb_per_s": round(sent / el / 1e6, 2),
                   "msgs_per_s": round(sent / MSG / el)}  # fmt: skip
    return out


def wg(side: str, port: int, peer: dict, endpoint: list | None = None) -> dict:
    try:
        out = wg_up(side, port, peer, endpoint)
    except subprocess.CalledProcessError as e:
        diag = {  # the key file's mode and owner only, never its contents
            c: subprocess.run(["sudo", "sh", "-c", c], capture_output=True, text=True).stdout[-600:]
            for c in (f"stat -c '%A %U %G' {KEY_FILE}", "wg --version",
                      "dmesg | grep -i -E 'apparmor|denied' | tail -5")
        }  # fmt: skip
        return {"error": f"{e.cmd}: {e.stderr}", "diagnostics": diag}
    try:
        out["ping"] = ping(out["peer_tunnel_ip"])
        if side == "a":
            done, sink = threading.Event(), {}
            tcp_servers(out["tunnel_ip"], done, sink)
            out["sink_done"] = done.wait(180)
            out["sink"] = sink
        else:
            out.update(tcp_client(out["peer_tunnel_ip"]))
    except OSError as e:
        out["error"] = type(e).__name__ + ": " + str(e)
    out["wg_show"] = subprocess.run(["sudo", "wg", "show", "wg0", "transfer"],
                                    capture_output=True, text=True).stdout.strip()  # fmt: skip
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--side", required=True)
    ap.add_argument("--addr-out", type=Path, required=True)
    ap.add_argument("--peer-file", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--udp-port", type=int, default=40000)
    ap.add_argument("--tcp-port", type=int, default=40001)
    ap.add_argument("--seconds", type=float, default=60)
    ap.add_argument("--peer-wait-s", type=float, default=300)
    ap.add_argument("--wg", action="store_true", help="then a WireGuard tunnel over the punch")
    a = ap.parse_args(argv)
    pub = new_key() if a.wg else None

    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    u.bind(("0.0.0.0", a.udp_port))
    t = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    t.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    t.bind(("0.0.0.0", a.tcp_port))
    t.listen(8)
    accepted: list[str] = []

    def accept_all() -> None:  # records every TCP connection from the peer, all run long
        while True:
            try:
                c, src = t.accept()
            except OSError:
                return
            accepted.append(src[0])
            c.close()

    threading.Thread(target=accept_all, daemon=True).start()

    maps = [stun(u, s) for s in STUN_SERVERS]
    ports = {tuple(m["mapped"]) for m in maps if "mapped" in m}
    me = {"side": a.side, "hostname": socket.gethostname(), "private_ip": private_ip(),
          "udp_port": a.udp_port, "tcp_port": a.tcp_port, "stun": maps,
          "public_ip": next(iter(ports))[0] if ports else None,
          "mapped_port": next(iter(ports))[1] if len(ports) == 1 else None,
          "endpoint_independent_mapping": eim(maps),
          "where": cloud_region(),
          "wg_pub": pub}  # fmt: skip
    a.addr_out.parent.mkdir(parents=True, exist_ok=True)
    a.addr_out.write_text(json.dumps(me))

    t0 = time.monotonic()
    while not a.peer_file.exists() and time.monotonic() - t0 < a.peer_wait_s:
        time.sleep(0.5)
    result = {"me": me, "peer_wait_s": round(time.monotonic() - t0, 1)}
    if not a.peer_file.exists():
        result["error"] = "peer addresses never arrived"
    else:
        peer = json.loads(a.peer_file.read_text())
        result["peer"] = peer
        result["tcp"] = {"public": tcp_try(peer.get("public_ip"), peer["tcp_port"]),
                         "private": tcp_try(peer.get("private_ip"), peer["tcp_port"])}  # fmt: skip
        how = plan(me, peer)
        result["nat"] = nat_pair(me, peer, how)
        if how["mode"] != "none":
            result["udp"] = punch(u, tuple(how["target"]), a.seconds, a.side)
        else:
            result["udp"] = {"error": "neither side has a single mapped UDP port"}
        time.sleep(1)  # a peer try still in flight
        result["tcp"]["accepted_from"] = list(accepted)
        if a.wg and peer.get("wg_pub") and how["mode"] != "none":
            u.close()  # the tunnel takes this port, and with it the punched mapping
            ep = how["target"] if how["mode"] in ("both", "to-peer") else result["udp"]["learned"]
            result["wg"] = wg(a.side, a.udp_port, peer, ep)
    a.out.write_text(json.dumps(result, indent=1) + "\n")
    print("PROBE_JSON " + json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
