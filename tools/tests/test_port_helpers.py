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


def releasing_helpers(source: str) -> list[int]:
    """Lines of free_port/free_ports helpers in source that bind port 0."""
    return [
        node.lineno
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.FunctionDef) and node.name in ("free_port", "free_ports")
        and binds_port_0(node)
    ]  # fmt: skip


def test_no_free_port_helper_releases_a_port_0_socket():
    bad = [f"{f.name}:{ln}" for f in sorted(TESTS.glob("test_*.py"))
           for ln in releasing_helpers(f.read_text())]  # fmt: skip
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
    body = '    with socket.socket() as s:\n        s.bind(("127.0.0.1", 0))\n'
    for name in ("free_port", "free_ports"):
        assert releasing_helpers(f"x = 1\n\n\ndef {name}():\n{body}") == [4], name
    assert releasing_helpers("def free_port():\n    return sdk.free_port()\n") == []
    assert releasing_helpers(f"def free_udp_port():\n{body}") == []  # UDP only: allowed
    held = 'def held():\n    s = socket.socket()\n    s.bind(("127.0.0.1", 0))\n    return s\n'
    assert releasing_helpers(held) == []  # a kept socket is fine
