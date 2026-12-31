#!/usr/bin/env python3
"""A duplicate-heavy variant of a flow file, for the id-map parity check of 2026-12-30
(BookConfig::initial_ids; scripts/idmap_ab_job.sh).

  idmap_flows.py reuse IN.bin OUT.bin [--seed S]

Every message is kept in place and in count. Of the News, one in four takes an id the
same symbol was sent among its last 60 New or Replace ids (live, filled or cancelled),
so the book's duplicate check rejects it; one message in ten becomes a Status, on one of
those recent ids or on a fresh one. The shape follows `reuse_flow` in
tests/state_image_test.cpp. Deterministic: the same input and seed give the same bytes.
"""

from __future__ import annotations

import argparse
import random
import sys
from collections import defaultdict
from pathlib import Path

from exchange_tools.wire import NEW, REPLACE, STATUS, Message, iter_messages

RECENT = 60
FRESH_BASE = 1 << 40  # Status on an id no message uses


def reuse(msgs: list[Message], seed: int = 1) -> list[Message]:
    rng = random.Random(seed)
    seen: dict[int, list[int]] = defaultdict(list)
    out = []
    for m in msgs:
        s = seen[m.symbol]
        k = rng.randrange(1 << 30)
        if k % 10 == 0:
            oid = FRESH_BASE + k % 5000 if not s or k % 3 == 0 else s[-1 - k % min(len(s), RECENT)]
            out.append(Message(STATUS, symbol=m.symbol, order_id=oid))
            continue
        if m.kind == NEW and k % 4 == 1 and s:
            m = Message(
                m.kind, m.side, m.tif, m.symbol, s[-1 - k % min(len(s), RECENT)],
                m.orig_order_id, m.account, m.price, m.qty,
            )  # fmt: skip
        if m.kind in (NEW, REPLACE):
            s.append(m.order_id)
            del s[:-RECENT]
        out.append(m)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("reuse")
    r.add_argument("inp", type=Path)
    r.add_argument("out", type=Path)
    r.add_argument("--seed", type=int, default=1)
    a = ap.parse_args(argv)
    msgs = list(iter_messages(a.inp.read_bytes()))
    out = reuse(msgs, a.seed)
    a.out.write_bytes(b"".join(m.pack() for m in out))
    news = sum(m.kind == NEW for m in out)
    print(f"reuse: {len(out)} messages, {news} New, {sum(m.kind == STATUS for m in out)} Status")
    return 0


if __name__ == "__main__":
    sys.exit(main())
