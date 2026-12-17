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

Standard library only. Exit 0 whatever the network allowed: the result is the data.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import statistics
import struct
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
    """Ping the peer's mapped address every 100 ms; answer its pings; time our pongs."""
    sent = got_pings = 0
    rtts: list[float] = []
    first_rx = None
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
            sock.sendto(b"pong " + parts[1].encode() + b" " + parts[2].encode(), src)
        elif len(parts) == 3 and parts[0] == "pong" and parts[1] == side:
            rtts.append((time.monotonic() - float(parts[2])) * 1e3)
    out = {"peer": list(peer), "seconds": seconds, "pings_sent": sent,
           "pings_received": got_pings, "pongs": len(rtts), "first_rx_s": first_rx}  # fmt: skip
    if rtts:
        q = sorted(rtts)
        out["rtt_ms"] = {"min": round(q[0], 3), "p50": round(statistics.median(q), 3),
                         "p99": round(q[min(len(q) - 1, int(0.99 * len(q)))], 3),
                         "max": round(q[-1], 3)}  # fmt: skip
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
    a = ap.parse_args(argv)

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
          "endpoint_independent_mapping": eim(maps)}  # fmt: skip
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
        if peer.get("public_ip") and peer.get("mapped_port"):
            result["udp"] = punch(u, (peer["public_ip"], peer["mapped_port"]), a.seconds, a.side)
        else:
            result["udp"] = {"error": "peer has no single mapped UDP port"}
        time.sleep(1)  # a peer try still in flight
        result["tcp"]["accepted_from"] = list(accepted)
    a.out.write_text(json.dumps(result, indent=1) + "\n")
    print("PROBE_JSON " + json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
