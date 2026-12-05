"""Relabel a flow's order ids so a fraction of them arrive out of order.

Ids are taken in the order they are introduced (a New's id, a Replace's new id).
With probability p, the label at position i is moved k places later (k uniform in
1..32) and the labels in between move up one: one id arrives late, below ids
already seen on its symbol, so the id history must look it up; the rest stay in
order. Labels
are a permutation of the original ids, so ids stay unique and the matching is
unchanged apart from the id values. Cancels and Replaces are relabeled to match.

usage: reorder_ids.py in.bin out.bin p seed
"""

import random
import struct
import sys

MSG = struct.Struct("<BBBBIQQIIqq")  # kind side tif flags symbol order_id orig account reserved price qty
NEW, CANCEL, REPLACE = 0, 1, 2


def main() -> None:
    src, dst, p, seed = sys.argv[1], sys.argv[2], float(sys.argv[3]), int(sys.argv[4])
    data = open(src, "rb").read()
    msgs = [list(MSG.unpack_from(data, off)) for off in range(0, len(data), MSG.size)]
    intro = [m[5] for m in msgs if m[0] in (NEW, REPLACE)]
    sym_of = [m[4] for m in msgs if m[0] in (NEW, REPLACE)]
    labels = list(intro)
    rng = random.Random(seed)
    moves = 0
    for i in range(len(labels) - 1):
        if rng.random() < p:
            j = min(len(labels) - 1, i + rng.randint(1, 32))
            labels[i : j + 1] = labels[i + 1 : j + 1] + [labels[i]]
            moves += 1
    relabel = dict(zip(intro, labels))
    assert len(relabel) == len(intro), "ids are not unique in the input"
    high: dict[int, int] = {}
    late = 0
    for sym, lab in zip(sym_of, labels):
        late += lab < high.get(sym, 0)
        high[sym] = max(high.get(sym, 0), lab)
    out = bytearray()
    for m in msgs:
        m[5] = relabel.get(m[5], m[5])
        if m[0] == REPLACE:
            m[6] = relabel.get(m[6], m[6])
        out += MSG.pack(*m)
    open(dst, "wb").write(out)
    print(f"{dst}: {len(intro)} ids, {moves} moved late, {late} ({late / len(intro):.1%}) below an earlier id on their symbol")


if __name__ == "__main__":
    main()
