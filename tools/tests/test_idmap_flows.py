"""scripts/idmap_flows.py: the duplicate-heavy flow of the id-map parity check keeps every
message's place and count, reuses recent ids in about a quarter of the News, turns about a
tenth of the messages into Status, and is deterministic."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

from exchange_tools.gen_flow import generate
from exchange_tools.wire import NEW, REPLACE, STATUS, iter_messages

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("idmap_flows", REPO / "scripts" / "idmap_flows.py")
fl = importlib.util.module_from_spec(spec)
sys.modules["idmap_flows"] = fl
spec.loader.exec_module(fl)


def test_reuse_keeps_the_count_and_reuses_recent_ids():
    src = generate(20_000, 4, 1, 64)
    out = fl.reuse(src, seed=1)
    assert len(out) == len(src)
    status = sum(m.kind == STATUS for m in out)
    assert 0.08 * len(out) < status < 0.12 * len(out)

    # News whose id was already sent on the symbol: in the source none, here about a quarter
    def reused(msgs):
        seen, n = set(), 0
        for m in msgs:
            if m.kind == NEW:
                n += (m.symbol, m.order_id) in seen
            if m.kind in (NEW, REPLACE):
                seen.add((m.symbol, m.order_id))
        return n

    news = sum(m.kind == NEW for m in out)
    assert reused(src) == 0
    assert 0.18 * news < reused(out) < 0.30 * news
    # untouched messages keep every field
    same = sum(a == b for a, b in zip(src, out, strict=True))
    assert same > 0.6 * len(src)


def test_reuse_is_deterministic_and_round_trips_through_the_file(tmp_path):
    src = generate(5_000, 2, 3, 64)
    inp = tmp_path / "in.bin"
    inp.write_bytes(b"".join(m.pack() for m in src))
    a, b = tmp_path / "a.bin", tmp_path / "b.bin"
    assert fl.main(["reuse", str(inp), str(a)]) == 0
    assert fl.main(["reuse", str(inp), str(b)]) == 0
    assert a.read_bytes() == b.read_bytes()
    assert list(iter_messages(a.read_bytes())) == fl.reuse(src, seed=1)
    c = tmp_path / "c.bin"
    assert fl.main(["reuse", str(inp), str(c), "--seed", "2"]) == 0
    assert c.read_bytes() != a.read_bytes()
