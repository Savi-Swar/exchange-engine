"""md_fanout --client udp against a real shard publishing its UDP multicast feed:
every subscriber socket gets every update its orders caused, with no gap."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
FANOUT = BUILD / "src" / "server" / "md_fanout"

pytestmark = pytest.mark.skipif(
    not (SERVER.exists() and FANOUT.exists()), reason="needs the gRPC build"
)


def free_udp_port() -> int:
    """The feed's UDP port: an exchange_sdk.ports.free_port() port (below the kernel's
    ephemeral range, which outbound UDP sockets draw from too) that no UDP socket holds now
    either. The receivers bind it with SO_REUSEADDR and SO_REUSEPORT, which shares it only
    with sockets that set them too, so a plain holder would make their bind fail."""
    for _ in range(100):
        port = free_port()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            try:
                s.bind(("0.0.0.0", port))
            except OSError:
                continue
        return port
    raise RuntimeError("no port free for both TCP and UDP below the ephemeral range")


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


@pytest.mark.parametrize("threads", [1, 3])
def test_every_udp_subscriber_gets_every_update(tmp_path, threads):
    port, feed = free_port(), f"239.255.17.{threads}:{free_udp_port()}"
    (tmp_path / "s0").mkdir()
    srv = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shards", "1", "--symbols", "4"]
        + ["--log-dir", str(tmp_path / "s0"), "--md-udp", feed],
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_port(port)
        out = tmp_path / "f.json"
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{port}", "--subscribers", "40"]
            + ["--rate", "400", "--seconds", "1", "--client", "udp", "--udp", feed]
            + ["--udp-threads", str(threads), "--json", str(out)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert p.returncode == 0, p.stdout + p.stderr
        r = json.loads(out.read_text())
    finally:
        killed = procstop.stop([("exchange_server", srv)], 10)
    assert not killed, killed
    assert r["client"] == "udp" and r["udp_threads"] == threads
    assert r["complete"] and r["udp_gaps"] == 0 and r["dropped_subscribers"] == 0
    assert r["expected_updates_per_subscriber"] > 0
    assert r["deliveries"] == 40 * r["expected_updates_per_subscriber"]
    # every packet the shard sent reached every socket
    assert r["udp_packets"] % 40 == 0


def test_a_gap_on_the_feed_drops_the_subscriber(tmp_path):
    """Loss on a socket: md_fanout counts the missing packets as udp_gaps and drops
    the subscriber. The shard publishes no UDP feed here; this test sends empty
    MDv1 packets to the group with every other packet_seq skipped, so a gap is the
    only fault (no reorder, no malformed packet)."""
    import struct
    import threading

    port, udp_port = free_port(), free_udp_port()
    group = "239.255.17.7"
    (tmp_path / "s0").mkdir()
    srv = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shards", "1", "--symbols", "4"]
        + ["--log-dir", str(tmp_path / "s0")],
        stderr=subprocess.DEVNULL,
    )
    stop = threading.Event()

    def send_with_gaps() -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            seq = 0
            while not stop.is_set():
                # MdPacketHeader: magic "MDv1", count 0, packet_seq
                s.sendto(struct.pack("<4sIQ", b"MDv1", 0, seq), (group, udp_port))
                seq += 2
                time.sleep(0.01)

    sender = threading.Thread(target=send_with_gaps)
    try:
        wait_port(port)
        sender.start()
        out = tmp_path / "f.json"
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{port}", "--subscribers", "10"]
            + ["--rate", "50", "--seconds", "1", "--client", "udp"]
            + ["--udp", f"{group}:{udp_port}", "--json", str(out)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert out.exists(), p.stdout + p.stderr
        r = json.loads(out.read_text())
    finally:
        stop.set()
        if sender.is_alive():
            sender.join(timeout=5)
        killed = procstop.stop([("exchange_server", srv)], 10)
    assert not killed, killed
    assert r["udp_packets"] > 0, r
    assert r["udp_gaps"] > 0, r
    assert r["dropped_subscribers"] == 10 and not r["complete"], r


def test_a_udp_client_needs_a_feed_address():
    for argv in (["--client", "udp"], ["--udp", "239.1.1.1:1"], ["--client", "udp", "--udp", "x"]):
        assert subprocess.run([str(FANOUT), *argv], capture_output=True).returncode == 2


def test_the_udp_traces_join_into_a_cost_report(tmp_path):
    """EXCHANGE_MD_UDP_TRACE_FILE (one row per publish: the sendto calls), md_fanout
    --trace and --udp-passes, joined by scripts/udp_cost_report.py: every order
    finds its publish, and every number is on one clock (scripts/udp_cost_profile.sh
    runs this at 1,000 subscribers on a runner)."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "udp_cost_report", REPO / "scripts" / "udp_cost_report.py"
    )
    ucr = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ucr)
    port, feed = free_port(), f"239.255.17.9:{free_udp_port()}"
    (tmp_path / "s0").mkdir()
    srv = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shards", "1", "--symbols", "4"]
        + ["--log-dir", str(tmp_path / "s0"), "--md-udp", feed],
        stderr=subprocess.DEVNULL,
        env={**os.environ, "EXCHANGE_MD_UDP_TRACE_FILE": str(tmp_path / "server.csv")},
    )
    try:
        wait_port(port)
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{port}", "--subscribers", "20"]
            + ["--rate", "200", "--seconds", "1", "--client", "udp", "--udp", feed]
            + ["--udp-threads", "2", "--trace", str(tmp_path / "client.csv")]
            + ["--udp-passes", str(tmp_path / "passes.csv")],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert p.returncode == 0, p.stdout + p.stderr
    finally:
        killed = procstop.stop([("exchange_server", srv)], 10)
    assert not killed, killed
    r = ucr.report(
        str(tmp_path / "server.csv"), str(tmp_path / "client.csv"), str(tmp_path / "passes.csv")
    )
    assert r["orders"] > 0 and r["unmatched"] == 0, r
    # A loopback multicast sendto to 20 joined sockets is well over 1 us: a
    # trace that read its end clock before the calls would show ~0.
    assert r["sendto"]["p50"] >= 1.0 and r["sendto_cpu"]["p50"] >= 0
    assert r["order"]["p50"] >= 0 and r["last"]["p50"] > 0
    assert r["readers"]["max"] < r["last"]["max"]
    assert r["passes"]["n"] > 0 and r["passes"]["ready"]["max"] <= 10  # 20 sockets, 2 threads
    # A pass's wake comes before its drain: the median pass recv's a datagram
    # and drains its socket to EAGAIN, several us; a wake read after the drain
    # would make it ~0. The median, so one preempted pass cannot pass it.
    assert r["passes"]["wall"]["p50"] > 1.0
    assert r["wake"]["n"] > 0


@pytest.mark.parametrize("publisher", ["thread", "inline", None])
def test_a_slow_sendto_holds_submits_only_inline(tmp_path, publisher):
    """EXCHANGE_TEST_MD_UDP_DELAY_US makes every publish sleep 5 ms on the thread
    that sends it (a slow loopback sendto). Inline that thread is the order path,
    under the engine lock, so each Submit waits it out; the publisher thread
    takes it off the order path and every update still arrives. No flag (None)
    is inline, the default."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "udp_cost_report", REPO / "scripts" / "udp_cost_report.py"
    )
    ucr = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ucr)
    port, feed = free_port(), f"239.255.17.9:{free_udp_port()}"
    (tmp_path / "s0").mkdir()
    srv = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shards", "1", "--symbols", "4"]
        + ["--log-dir", str(tmp_path / "s0"), "--md-udp", feed]
        + (["--md-udp-publisher", publisher] if publisher else []),
        stderr=subprocess.DEVNULL,
        env={
            **os.environ,
            "EXCHANGE_MD_UDP_TRACE_FILE": str(tmp_path / "server.csv"),
            "EXCHANGE_TEST_MD_UDP_DELAY_US": "5000",
        },
    )
    try:
        wait_port(port)
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{port}", "--subscribers", "20"]
            + ["--rate", "20", "--seconds", "1", "--client", "udp", "--udp", feed]
            + ["--udp-threads", "2", "--trace", str(tmp_path / "client.csv")],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert p.returncode == 0, p.stdout + p.stderr  # complete: every update arrived
    finally:
        killed = procstop.stop([("exchange_server", srv)], 10)
    assert not killed, killed
    r = ucr.report(str(tmp_path / "server.csv"), str(tmp_path / "client.csv"))
    assert r["orders"] > 0 and r["unmatched"] == 0, r
    # The sleep ran on the sending side, before the sendto calls, either way.
    assert r["queue"]["p50"] >= 5000, r["queue"]
    if publisher != "thread":
        assert r["rtt"]["p50"] >= 5000, r["rtt"]
    else:
        assert r["rtt"]["p50"] < 2500, r["rtt"]


def test_md_udp_publisher_takes_thread_or_inline():
    p = subprocess.run(
        [str(SERVER), "--port", "1", "--md-udp", "127.0.0.1:9", "--md-udp-publisher", "both"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert p.returncode == 2 and "thread or inline" in p.stderr, p.stderr


def test_udp_passes_needs_the_udp_client():
    p = subprocess.run([str(FANOUT), "--udp-passes", "/tmp/x.csv"], capture_output=True)
    assert p.returncode == 2
