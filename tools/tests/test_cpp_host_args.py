"""The compiled bot host refuses a --badfix-delay-s that is not a finite time of zero or more.

sdk_bot_host checks its arguments before it connects to anything and exits 2 with its
usage line (bot_host.cpp usage()). The same arguments with a valid delay run a short
session against a real shard and exit 0, so the refusal is the delay's alone.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
from exchange_sdk.compete import free_ports
from test_fix_gateway_shutdown import BUILD, SERVER, shard

from exchange_tools.procstop import stop

HOST = BUILD / "sdk" / "cpp" / "sdk_bot_host"

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and HOST.is_file()),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)


def host(port: int, out: Path, delay: str) -> subprocess.CompletedProcess:
    out.mkdir(exist_ok=True)
    group = [{"kind": "noise", "account": 1001, "seed": 1}]
    return subprocess.run(
        [
            str(HOST), "--targets", f"127.0.0.1:{port}", "--symbols", "2", "--seconds", "1",
            "--day", "0", "--md", "grpc", "--badfix-delay-s", delay,
            "--group", json.dumps(group), "--out", str(out),
        ],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip


@pytest.mark.parametrize("bad", ["-1", "nan", "inf", "-inf"])
def test_the_host_refuses_a_negative_or_non_finite_badfix_delay(bad, tmp_path):
    (port,) = free_ports(1)  # nothing listens: the refusal comes before any connection
    r = host(port, tmp_path / "host", bad)
    assert r.returncode == 2, (r.returncode, r.stderr)
    assert r.stderr.startswith("usage: sdk_bot_host"), r.stderr


def test_the_same_arguments_with_a_valid_delay_run(tmp_path):
    (port,) = free_ports(1)
    srv = shard(port, tmp_path / "s0")
    try:
        r = host(port, tmp_path / "host", "0.5")
    finally:
        killed = stop([("exchange_server", srv)], 10)
    assert not killed, killed
    assert r.returncode == 0, r.stderr
    assert json.loads((tmp_path / "host" / "1001.json").read_text())["error"] is None
