"""No test helper hands out a TCP port by binding port 0 and closing the socket (issue 225).

Such a port comes from the kernel's ephemeral range, the range outbound connections draw
their local port from, and is free only until the socket closes: a connection in the gap
can take it before the server binds it ("Address already in use"). Tests take TCP ports
from exchange_sdk.ports.free_port() (below that range, checked by binding, never repeated).
A socket bound to port 0 and kept open is fine: nothing else can take its port.
"""

from __future__ import annotations

import ast
from pathlib import Path

TESTS = Path(__file__).resolve().parent
MOVED = ("test_connect_first.py", "test_multihost_score.py", "test_multihost_trace.py",
         "test_md_ws_fanout.py", "test_md_udp_fanout.py")  # fmt: skip


def binds_port_0(fn: ast.FunctionDef) -> bool:
    for node in ast.walk(fn):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "bind" and node.args
                and isinstance(node.args[0], ast.Tuple) and len(node.args[0].elts) == 2
                and isinstance(node.args[0].elts[1], ast.Constant)
                and node.args[0].elts[1].value == 0):  # fmt: skip
            return True
    return False


def test_no_free_port_helper_releases_a_port_0_socket():
    bad = []
    for f in sorted(TESTS.glob("test_*.py")):
        for node in ast.walk(ast.parse(f.read_text())):
            if (isinstance(node, ast.FunctionDef) and node.name in ("free_port", "free_ports")
                    and binds_port_0(node)):  # fmt: skip
                bad.append(f"{f.name}:{node.lineno}")
    assert not bad, f"free_port helpers that bind port 0 and release it: {bad}"


def test_the_moved_tests_take_free_port_from_exchange_sdk_ports():
    for name in MOVED:
        tree = ast.parse((TESTS / name).read_text())
        imported = any(
            isinstance(n, ast.ImportFrom) and n.module == "exchange_sdk.ports"
            and any(a.name == "free_port" and a.asname is None for a in n.names)
            for n in tree.body
        )  # fmt: skip
        defined = [n.name for n in tree.body if isinstance(n, ast.FunctionDef)]
        assert imported and "free_port" not in defined, name


def test_the_check_finds_a_releasing_helper():
    src = 'def free_port():\n    with socket.socket() as s:\n        s.bind(("127.0.0.1", 0))\n'
    assert binds_port_0(ast.parse(src).body[0])
    kept = "def free_port():\n    return sdk.free_port()\n"
    assert not binds_port_0(ast.parse(kept).body[0])
