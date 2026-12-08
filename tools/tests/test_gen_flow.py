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


def _shifted(msgs, shift):
    return [
        w.Message(
            m.kind,
            m.side,
            m.tif,
            m.symbol,
            m.order_id + shift if m.order_id else 0,
            m.orig_order_id + shift if m.orig_order_id else 0,
            m.account,
            m.price,
            m.qty,
        )
        for m in msgs
    ]


def test_flatten_leaves_every_book_empty_after_each_looped_pass():
    from exchange_tools.refbook import RefEngine

    plain = generate(4000, symbols=3, seed=5)
    flat = generate(4000, symbols=3, seed=5, flatten=True)
    # The flow itself is unchanged; the flattening cancels come after it.
    assert [m.pack() for m in flat[: len(plain)]] == [m.pack() for m in plain]
    tail = flat[len(plain) :]
    assert tail and all(m.kind == w.CANCEL for m in tail)
    # Looped the way loadgen --loops sends it (ids shifted by pass * span),
    # no order outlives its pass, and no cancel misses.
    span = max(max(m.order_id, m.orig_order_id) for m in flat) + 1
    eng = RefEngine(3)
    for p in range(3):
        eng.out.clear()
        for m in _shifted(flat, p * span):
            eng.apply(m)
        assert sum(len(b.orders) for b in eng.books) == 0
        events = list(w.iter_events(b"".join(eng.out)))
        assert not [e for e in events if e[0] == w.REJECTED and e[1] == w.R_UNKNOWN_ORDER]
    # Without flattening the book keeps growing pass over pass.
    eng = RefEngine(3)
    resting = []
    for p in range(2):
        for m in _shifted(plain, p * span):
            eng.apply(m)
        resting.append(sum(len(b.orders) for b in eng.books))
    assert 0 < resting[0] < resting[1]


def test_the_flatten_flag_reaches_the_generator(tmp_path):
    from exchange_tools.gen_flow import Message, main

    plain, flat = tmp_path / "plain.bin", tmp_path / "flat.bin"
    args = ["-n", "2000", "-k", "2", "-s", "3"]
    assert main([str(plain), *args]) == 0
    assert main([str(flat), *args, "--flatten"]) == 0
    expected = generate(2000, 2, 3, flatten=True)
    assert plain.stat().st_size == 2000 * Message.SIZE
    assert flat.stat().st_size == len(expected) * Message.SIZE > plain.stat().st_size
    assert flat.read_bytes() == b"".join(m.pack() for m in expected)
