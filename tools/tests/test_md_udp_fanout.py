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

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
FANOUT = BUILD / "src" / "server" / "md_fanout"

pytestmark = pytest.mark.skipif(
    not (SERVER.exists() and FANOUT.exists()), reason="needs the gRPC build"
)


def free_port(kind: int = socket.SOCK_STREAM) -> int:
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


@pytest.mark.parametrize(("threads", "api"), [(1, "sync"), (3, "callback")])
def test_every_udp_subscriber_gets_every_update(tmp_path, threads, api):
    port, feed = free_port(), f"239.255.17.{threads}:{free_port(socket.SOCK_DGRAM)}"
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
            + ["--udp-threads", str(threads), "--order-api", api, "--json", str(out)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert p.returncode == 0, p.stdout + p.stderr
        r = json.loads(out.read_text())
    finally:
        srv.terminate()
        srv.wait(timeout=10)
    assert r["client"] == "udp" and r["udp_threads"] == threads and r["order_api"] == api
    assert r["complete"] and r["udp_gaps"] == 0 and r["dropped_subscribers"] == 0
    assert r["expected_updates_per_subscriber"] > 0
    assert r["deliveries"] == 40 * r["expected_updates_per_subscriber"]
    # every packet the shard sent reached every socket
    assert r["udp_packets"] % 40 == 0


def test_a_udp_client_needs_a_feed_address():
    bad = (
        ["--client", "udp"],
        ["--udp", "239.1.1.1:1"],
        ["--client", "udp", "--udp", "x"],
        ["--order-api", "async"],
    )
    for argv in bad:
        assert subprocess.run([str(FANOUT), *argv], capture_output=True).returncode == 2
