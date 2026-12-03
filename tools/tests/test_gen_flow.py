from exchange_tools import wire as w
from exchange_tools.gen_flow import generate


def test_generate_is_deterministic_and_well_formed():
    a = generate(5000, symbols=3, seed=9)
    b = generate(5000, symbols=3, seed=9)
    assert [m.pack() for m in a] == [m.pack() for m in b]
    assert len(a) == 5000
    kinds = {m.kind for m in a}
    assert kinds == {w.NEW, w.CANCEL, w.REPLACE}
    for m in a:
        assert 0 <= m.symbol < 3
        if m.kind == w.NEW:
            assert m.qty > 0 and m.order_id > 0
            assert m.price == 0 or w.MIN_PRICE <= m.price <= w.MAX_PRICE
    ids = [m.order_id for m in a if m.kind in (w.NEW, w.REPLACE)]
    assert len(ids) == len(set(ids))


def test_roundtrip_pack():
    m = generate(10, seed=2)[0]
    assert w.Message.unpack(m.pack()) == m
