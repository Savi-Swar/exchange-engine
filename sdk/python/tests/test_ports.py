import socket

from exchange_sdk import ports
from exchange_sdk.ports import LOWEST, ephemeral_range, free_port, os_assigned_port


class FixedRng:
    """Returns the given ports in order, then raises (the test drew too many)."""

    def __init__(self, picks):
        self.picks = list(picks)

    def randrange(self, lo, hi):
        assert self.picks, "free_port drew more ports than the test expected"
        return self.picks.pop(0)


def test_free_ports_are_unprivileged_below_the_ephemeral_range_and_distinct():
    lo, hi = ephemeral_range()
    assert 1024 <= LOWEST < lo <= hi
    picked = [free_port() for _ in range(50)]
    assert len(set(picked)) == len(picked)
    assert all(LOWEST <= p < lo for p in picked)


def test_a_free_port_can_be_bound():
    p = free_port()
    with socket.socket() as s:
        s.bind(("0.0.0.0", p))
        s.listen()


class AlwaysFree:
    """Stands in for the socket module: every bind is recorded and succeeds, except
    on the ports in `real`, which are bound for real (and closed at once)."""

    def __init__(self, real=()):
        self.bound = []
        self.real = set(real)

    def socket(self):
        os_ = self

        class Sock:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def bind(self, addr):
                os_.bound.append(addr[1])
                if addr[1] in os_.real:
                    with socket.socket() as s:
                        s.bind(addr)

        return Sock()


def test_a_port_already_given_out_is_skipped(monkeypatch):
    first = free_port()
    # The skip of a given port, apart from the OS: a real port next to `first` can
    # be in use by another process or given out earlier in this run, and free_port
    # would then skip it too and draw again (a flake under load).
    second = next(p for p in range(LOWEST, ephemeral_range()[0]) if p not in ports._given)
    fake = AlwaysFree()
    monkeypatch.setattr(ports, "socket", fake)
    monkeypatch.setattr(ports, "_rng", FixedRng([first, second]))
    assert free_port() == second
    assert fake.bound == [second]  # the given port was not even tried
    assert second in ports._given


def test_a_port_in_use_is_skipped(monkeypatch):
    lo, _ = ephemeral_range()
    with socket.socket() as busy:
        for p in range(LOWEST + 500, lo):  # a port of our own below the range
            try:
                busy.bind(("0.0.0.0", p))
                break
            except OSError:
                continue
        busy.listen()
        taken = busy.getsockname()[1]
        spare = taken + 1
        # Only `taken` meets the OS: `spare` could be in use by another process, and
        # free_port would then skip it too and draw again (a flake under load).
        fake = AlwaysFree(real=[taken])
        monkeypatch.setattr(ports, "socket", fake)
        monkeypatch.setattr(ports, "_given", set())
        monkeypatch.setattr(ports, "_rng", FixedRng([taken, spare]))
        assert free_port() == spare
        assert fake.bound == [taken, spare]  # the busy port was tried, and failed


def test_no_room_below_the_range_falls_back_to_an_os_assigned_port(monkeypatch):
    monkeypatch.setattr(ports, "ephemeral_range", lambda: (LOWEST + 10, 65535))
    monkeypatch.setattr(ports, "_rng", FixedRng([]))  # must not draw below the range
    p = free_port()
    assert p not in range(LOWEST, LOWEST + 10)
    with socket.socket() as s:
        s.bind(("0.0.0.0", p))
    assert free_port() != p  # the fallback also never repeats a port


class ScriptedOs:
    """Stands in for the socket module: bind-0 "assigns" the scripted ports in turn."""

    def __init__(self, ports_in_order):
        self.left = list(ports_in_order)

    def socket(self):
        os_ = self

        class Sock:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def bind(self, addr):
                self.port = os_.left.pop(0)

            def getsockname(self):
                return ("127.0.0.1", self.port)

        return Sock()


def test_the_fallback_skips_ports_already_given_and_records_its_own(monkeypatch):
    monkeypatch.setattr(ports, "_given", {41000})
    monkeypatch.setattr(ports, "socket", ScriptedOs([41000, 41001, 41001, 41002]))
    assert os_assigned_port() == 41001  # 41000 was given out already
    assert os_assigned_port() == 41002  # and 41001 now is


def test_an_outbound_connection_never_takes_a_free_port():
    # Outbound local ports come from the ephemeral range, which free_port avoids.
    lo, _ = ephemeral_range()
    with socket.socket() as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(64)
        target = srv.getsockname()
        local_ports = []
        for _ in range(20):
            with socket.create_connection(target) as c:
                local_ports.append(c.getsockname()[1])
    assert all(p >= lo for p in local_ports)
