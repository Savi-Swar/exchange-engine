"""No test, tool or script hands out a port by binding port 0, releasing the socket and using
the port later (issue 225).

A port the kernel picks for a port-0 bind comes from its ephemeral range, the range it also
draws outbound connections' local ports from (TCP and UDP alike). Once the socket closes,
the port is free only until something else takes it, and the server that binds it later
fails with "Address already in use". Tests take ports from exchange_sdk.ports.free_port()
(below that range, checked by binding, never repeated). A socket bound to port 0 and kept
open while the port is used is fine: nothing else can take its port.

UDP is held to the same rule. The multicast feed's receivers (md_fanout's UdpSub,
src/server/md_fanout_main.cpp lines 284-286, and UdpSubscriber on a named port,
src/exchange/md_udp.h lines 179-185) set SO_REUSEADDR and SO_REUSEPORT before they bind.
Linux (socket(7)) lets them share the port only with other sockets that set the same
flags. An ordinary socket holding the port, such as an outbound UDP socket the kernel bound
to an ephemeral port, still makes their bind fail. So a collision is not harmless, and
there is no UDP exemption.

The rule, per function (any name, def or async def) in tools/tests (recursively, conftest.py
included), tools/exchange_tools (recursively) and scripts/*.py: a socket is bound to a port-0 address (bind or socket.create_server; a tuple or a
list, IPv4 or IPv6, the port or the whole address as a literal or a name assigned one in the
same function), the port is read with getsockname() (into a name, a tuple unpack such as
`_, port = s.getsockname()`, or an annotated `port: int = ...`), and either
  - a return gives back the port (getsockname() or a name assigned from it) and not the
    socket, or
  - the socket is the target of a `with` block and the port is used after that block, in
    the same statement list.

What it still misses, so a reviewer reads these by hand:
  - a socket released by an explicit close() inside a function that does not return the port;
  - a port name assigned more than once in the function (`port = None` first): only names
    assigned once are followed;
  - the port used after an enclosing block rather than after the `with` itself (the `with`
    inside a try/finally or an if, the port used after that);
  - a bare create_server(...) (`from socket import create_server`) and a socket held in an
    attribute (`with socket.socket() as self.s`, `self.s.bind(...)`): only `x.create_server`
    calls and plain names are read;
  - a port passed on through an attribute, a container or a global, not a return;
  - a port or address computed or passed in rather than assigned a literal in the function;
  - a lambda;
  - files outside those three places: sdk/python is not scanned, because
    exchange_sdk.ports.os_assigned_port() is that very release on purpose (the fallback
    when no room is left below the ephemeral range); the rule finds nothing else there.
"""

from __future__ import annotations

import ast
import importlib.util
import socket
from pathlib import Path

from exchange_sdk.ports import free_port

TESTS = Path(__file__).resolve().parent
REPO = TESTS.parents[1]
MOVED = ("test_connect_first.py", "test_multihost_score.py", "test_multihost_trace.py",
         "test_md_ws_fanout.py", "test_md_udp_fanout.py")  # fmt: skip
FUNCS = (ast.FunctionDef, ast.AsyncFunctionDef)


def _assigned(fn: ast.AST) -> dict[str, ast.expr]:
    """Each name assigned exactly once in fn (a plain `name = value`) and its value."""
    seen: dict[str, list[ast.expr]] = {}
    for n in ast.walk(fn):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            seen.setdefault(n.targets[0].id, []).append(n.value)
    return {k: v[0] for k, v in seen.items() if len(v) == 1}


def _resolve(e: ast.expr, names: dict[str, ast.expr]) -> ast.expr:
    return names.get(e.id, e) if isinstance(e, ast.Name) else e


def _port_0(addr: ast.expr, names: dict[str, ast.expr]) -> bool:
    addr = _resolve(addr, names)
    if not isinstance(addr, (ast.Tuple, ast.List)) or len(addr.elts) < 2:
        return False
    port = _resolve(addr.elts[1], names)
    return isinstance(port, ast.Constant) and port.value == 0


def _port_0_sockets(fn: ast.AST) -> set[str]:
    """Names of sockets in fn bound to a port-0 address."""
    names, socks = _assigned(fn), set()
    for n in ast.walk(fn):
        if not (isinstance(n, ast.Call) and n.args and _port_0(n.args[0], names)):
            continue
        f = n.func
        if isinstance(f, ast.Attribute) and f.attr == "bind" and isinstance(f.value, ast.Name):
            socks.add(f.value.id)
    for n in ast.walk(fn):  # s = socket.create_server((h, 0)) / with ... as s
        pairs = []
        if isinstance(n, ast.Assign) and len(n.targets) == 1:
            pairs.append((n.targets[0], n.value))
        if isinstance(n, (ast.With, ast.AsyncWith)):
            pairs += [(i.optional_vars, i.context_expr) for i in n.items]
        for target, value in pairs:
            if (isinstance(target, ast.Name) and isinstance(value, ast.Call)
                    and isinstance(value.func, ast.Attribute)
                    and value.func.attr == "create_server" and value.args
                    and _port_0(value.args[0], names)):  # fmt: skip
                socks.add(target.id)
    return socks


def _reads_port(e: ast.AST, socks: set[str]) -> bool:
    return any(
        isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
        and n.func.attr == "getsockname" and isinstance(n.func.value, ast.Name)
        and n.func.value.id in socks
        for n in ast.walk(e)
    )  # fmt: skip


def _loads(e: ast.AST) -> set[str]:
    return {n.id for n in ast.walk(e) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}


def _gives_socket(e: ast.AST, socks: set[str]) -> bool:
    """e uses a socket name other than as the receiver of getsockname()."""
    receivers = {
        id(n.func.value)
        for n in ast.walk(e)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
        and n.func.attr == "getsockname"
    }  # fmt: skip
    return any(
        isinstance(n, ast.Name) and n.id in socks and id(n) not in receivers for n in ast.walk(e)
    )


def _port_targets(node: ast.AST, socks: set[str]) -> set[str]:
    """Names node assigns a port read from one of socks: `port = s.getsockname()[1]`,
    `_, port = s.getsockname()` (every name in the tuple) or `port: int = ...`."""
    if isinstance(node, ast.Assign) and len(node.targets) == 1:
        target, value = node.targets[0], node.value
    elif isinstance(node, ast.AnnAssign) and node.value is not None:
        target, value = node.target, node.value
    else:
        return set()
    if not _reads_port(value, socks):
        return set()
    if isinstance(target, (ast.Tuple, ast.List)):
        return {e.id for e in target.elts if isinstance(e, ast.Name)}
    return {target.id} if isinstance(target, ast.Name) else set()


def _ports(within: list[ast.stmt] | ast.AST, socks: set[str], once: set[str]) -> set[str]:
    nodes = within if isinstance(within, list) else [within]
    return {k for top in nodes for n in ast.walk(top) for k in _port_targets(n, socks)} & once


def releases_port_0(fn: ast.AST) -> bool:
    socks = _port_0_sockets(fn)
    if not socks:
        return False
    stores = [
        n.id for n in ast.walk(fn) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
    ]
    once = {k for k in stores if stores.count(k) == 1}  # a name assigned twice is not followed
    ports = _ports(fn, socks, once)
    for n in ast.walk(fn):
        if not (isinstance(n, ast.Return) and n.value is not None):
            continue
        gives_port = _reads_port(n.value, socks) or bool(_loads(n.value) & ports)
        if gives_port and not _gives_socket(n.value, socks):
            return True
    for parent in ast.walk(fn):  # the port used after the `with` that closed its socket
        for field in ("body", "orelse", "finalbody"):
            body = getattr(parent, field, None)
            if not isinstance(body, list):
                continue
            for i, st in enumerate(body):
                if not isinstance(st, (ast.With, ast.AsyncWith)):
                    continue
                held = {v.id for v in (it.optional_vars for it in st.items)
                        if isinstance(v, ast.Name)} & socks  # fmt: skip
                inner = _ports(st.body, socks, once)
                if held and inner and any(_loads(s) & inner for s in body[i + 1 :]):
                    return True
    return False


def releasing_functions(source: str) -> list[int]:
    """Lines of the functions in source that release a port-0 socket and use its port."""
    return [n.lineno for n in ast.walk(ast.parse(source)) if isinstance(n, FUNCS)
            and releases_port_0(n)]  # fmt: skip


def scanned() -> list[Path]:
    tools = REPO / "tools" / "exchange_tools"
    return sorted([*TESTS.rglob("*.py"), *tools.rglob("*.py"), *(REPO / "scripts").glob("*.py")])


def test_the_scan_covers_conftest_subdirectories_tools_and_scripts():
    files = scanned()
    assert TESTS / "conftest.py" in files
    assert any(f.parent != TESTS and TESTS in f.parents for f in files)  # e.g. evidence/...
    for f in ("tools/exchange_tools/e2e.py", "scripts/m4_3shard.py", "scripts/trace_cost_ab.py"):
        assert REPO / f in files


def test_no_test_code_releases_a_port_0_socket_and_uses_its_port():
    bad = [f"{f.relative_to(REPO)}:{ln}" for f in scanned()
           for ln in releasing_functions(f.read_text())]  # fmt: skip
    assert not bad, f"port-0 sockets released before their port is used: {bad}"


def test_the_moved_tests_take_free_port_from_exchange_sdk_ports():
    for name in MOVED:
        tree = ast.parse((TESTS / name).read_text())
        imported = any(
            isinstance(n, ast.ImportFrom) and n.module == "exchange_sdk.ports"
            and any(a.name == "free_port" and a.asname is None for a in n.names)
            for n in tree.body
        )  # fmt: skip
        defined = [n.name for n in tree.body if isinstance(n, FUNCS)]
        assert imported and "free_port" not in defined, name


TCP = "socket.socket()"
UDP = "socket.socket(socket.AF_INET, socket.SOCK_DGRAM)"


def helper(name: str, kind: str, addr: str = '("127.0.0.1", 0)', ret: str = "s.getsockname()[1]"):
    return f"def {name}():\n    with {kind} as s:\n        s.bind({addr})\n        return {ret}\n"


def test_the_check_flags_by_behaviour_not_by_name():
    for name in ("free_port", "free_udp_port", "pick_port", "_p"):
        for kind in (TCP, UDP):  # UDP has the same race (module docstring)
            assert releasing_functions(helper(name, kind)) == [1], (name, kind)
    for addr in ('["127.0.0.1", 0]', '("::1", 0, 0, 0)'):
        assert releasing_functions(helper("p", TCP, addr)) == [1], addr
    named = "def p():\n    a = ('127.0.0.1', 0)\n    with socket.socket() as s:\n" \
            "        s.bind(a)\n        port = s.getsockname()[1]\n    return port\n"  # fmt: skip
    assert releasing_functions(named) == [1]
    port_name = "def p():\n    q = 0\n    with socket.socket() as s:\n" \
                "        s.bind(('127.0.0.1', q))\n        return s.getsockname()[1]\n"  # fmt: skip
    assert releasing_functions(port_name) == [1]
    unpacked = helper("p", TCP, ret="port").replace(
        "        return port", "        _, port = s.getsockname()\n    return port"
    )
    assert releasing_functions(unpacked) == [1]
    annotated = "def test_x():\n    with socket.socket() as s:\n        s.bind(('', 0))\n" \
                "        port: int = s.getsockname()[1]\n    start_server(port)\n"  # fmt: skip
    assert releasing_functions(annotated) == [1]
    asyncdef = "async " + helper("p", TCP)
    assert releasing_functions(asyncdef) == [1]
    server = "def p():\n    with socket.create_server(('127.0.0.1', 0)) as s:\n" \
             "        return s.getsockname()[1]\n"  # fmt: skip
    assert releasing_functions(server) == [1]
    inline = "def test_x():\n    with socket.socket() as s:\n        s.bind(('', 0))\n" \
             "        port = s.getsockname()[1]\n    start_server(port)\n"  # fmt: skip
    assert releasing_functions(inline) == [1]


def test_the_check_allows_a_socket_kept_while_its_port_is_used():
    kept = "def p():\n    s = socket.socket()\n    s.bind(('127.0.0.1', 0))\n    return s\n"
    assert releasing_functions(kept) == []
    pair = "def p():\n    s = socket.socket()\n    s.bind(('127.0.0.1', 0))\n" \
           "    return s, s.getsockname()[1]\n"  # fmt: skip
    assert releasing_functions(pair) == []
    inline = "def test_x():\n    s = socket.create_server(('127.0.0.1', 0))\n" \
             "    port = s.getsockname()[1]\n    start_client(port)\n    s.close()\n"  # fmt: skip
    assert releasing_functions(inline) == []
    used_inside = "def test_x():\n    with socket.socket() as s:\n        s.bind(('', 0))\n" \
                  "        port = s.getsockname()[1]\n        start_client(port)\n"  # fmt: skip
    assert releasing_functions(used_inside) == []
    sdk = "def free_udp_port():\n    p = free_port()\n    with socket.socket() as s:\n" \
          "        s.bind(('0.0.0.0', p))\n    return p\n"  # fmt: skip
    assert releasing_functions(sdk) == []  # a non-zero port: no kernel pick


def test_free_udp_port_skips_a_port_a_plain_udp_socket_holds(monkeypatch):
    """test_md_udp_fanout's helper: free_port() gives P (free for TCP), a plain UDP socket
    holds P, so the helper must go on to the next port Q."""
    spec = importlib.util.spec_from_file_location("mdudp", TESTS / "test_md_udp_fanout.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    p, q = free_port(), free_port()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as holder:
        holder.bind(("0.0.0.0", p))
        given = iter([p, q])
        monkeypatch.setattr(mod, "free_port", lambda: next(given))
        assert mod.free_udp_port() == q
