import socket

from ports import LOWEST, ephemeral_range, free_port


def test_free_ports_are_below_the_ephemeral_range_and_distinct():
    lo, hi = ephemeral_range()
    assert LOWEST < lo <= hi
    ports = [free_port() for _ in range(50)]
    assert len(set(ports)) == len(ports)
    assert all(LOWEST <= p < lo for p in ports)


def test_a_free_port_can_be_bound():
    p = free_port()
    with socket.socket() as s:
        s.bind(("0.0.0.0", p))
        s.listen()


def test_an_outbound_connection_never_takes_a_free_port():
    # Outbound local ports come from the ephemeral range, which free_port avoids.
    lo, _ = ephemeral_range()
    with socket.socket() as srv:
        srv.bind(("127.0.0.1", 0))
        srv.listen(64)
        target = srv.getsockname()
        locals_ = []
        for _ in range(20):
            with socket.create_connection(target) as c:
                locals_.append(c.getsockname()[1])
    assert all(p >= lo for p in locals_)
