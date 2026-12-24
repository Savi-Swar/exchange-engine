"""`uv run itch-truth`: the queue truth check on an ITCH day (DESIGN.md 19, DECISIONS.md D12).

Two questions, one file of aggregates:

1. Does every execution (E, C) name the order the handler's book has next: the first
   order of the best level on its side? `itch_handler --truth` answers for every stock
   and for the converter's stocks (`--top N`), and classes each execution that does not.
2. Why does the engine, replaying the converter's output, disagree with Nasdaq on some
   takers (DESIGN.md 5.6: a taker that did not fill exactly the order its execution
   named)? The handler's executions for the converter's stocks are joined one to one,
   in message order, with the converter's IOC takers (the shares must match pair by
   pair), and the replay's event log gives each taker's fills. Each disagreeing taker
   is then one of:
     direct    the handler's book had the named order behind others at its price, so
               a book that only knows displayed prices fills another order first;
     knock_on  the handler had the named order first, and the taker named or filled an
               order already touched by the engine's divergence: named by or filled in
               an earlier disagreeing taker, part of a trade that had no IOC taker (the
               engine crossed a converted New or Replace where Nasdaq did not trade),
               or the replacement (engine Replace) of such an order, in event order;
     other     neither.

    cd tools && uv run itch-truth --handler ../build/src/itch/itch_handler \\
        --input ../data/20191230.BX_ITCH_50.gz --top 24 \\
        --takers ../data/itch/bx-top24.takers --events ../data/itch/bx-top24.events.bin \\
        --converter-stats ../data/itch/bx-top24.bin.stats.json \\
        --detail-dir ../data/itch --out ../bench/results/itch-truth-bx-20261224.json

The takers file and the event log come from `uv run itch ... --takers` and
`replay ... --out` (DESIGN.md 5.6). Per-execution files (the handler's rows and
sequence) are written to --detail-dir, which must be gitignored; the --out JSON holds
counts only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import struct
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from exchange_tools import itch

SEQ = struct.Struct("<BBHI")  # front, priced, locate, shares (itch/truth.h TruthExec)
_EV_REPLACED = 4  # engine EventType::Replaced: id1 orig, id2 new


def read_seq(path: str | os.PathLike[str]) -> list[tuple[int, int, int, int]]:
    data = Path(path).read_bytes()
    if len(data) % SEQ.size:
        raise itch.ItchError(f"{path}: {len(data)} bytes is not a whole number of executions")
    return list(SEQ.iter_unpack(data))


def _kind(mine: int, other: int, shares: int) -> str:
    """itch.agreement's taker classes."""
    if mine == shares and not other:
        return "exact"
    if other and not mine:
        return "other_only"
    if not mine and not other:
        return "unfilled"
    return "split_or_partial"


def engine_join(
    seq: list[tuple[int, int, int, int]],
    takers_path: str | os.PathLike[str],
    events_path: str | os.PathLike[str],
) -> dict:
    """Join the handler's executions with the converter's takers and the replay's events;
    class every disagreeing taker (module docstring). Aggregates only."""
    raw = Path(takers_path).read_bytes()
    if len(raw) % itch.TAKER.size:
        raise itch.ItchError(f"{takers_path}: not a whole number of taker records")
    takers = list(itch.TAKER.iter_unpack(raw))
    if len(takers) != len(seq):
        raise itch.ItchError(
            f"{len(takers)} takers but {len(seq)} handler executions: not the same stocks or day"
        )
    for k, ((_, _, shares), s) in enumerate(zip(takers, seq, strict=True)):
        if shares != s[3]:
            raise itch.ItchError(f"pair {k}: taker of {shares} shares, execution of {s[3]}")
    expected = {t: (m, sh) for t, m, sh in takers}
    mine: Counter[int] = Counter()
    other: Counter[int] = Counter()
    filled: dict[int, set[int]] = defaultdict(set)
    first_event: dict[int, int] = {}
    taints: list[tuple[int, tuple]] = []  # (event index, ("set", ids) | ("replace", a, b))
    idx = 0
    with open(events_path, "rb") as f:
        while chunk := f.read(itch._EVENT.size * 65536):
            if len(chunk) % itch._EVENT.size:
                raise itch.ItchError(f"{events_path}: ends inside an event")
            for typ, _, _, _, _, id1, id2, _, qty in itch._EVENT.iter_unpack(chunk):
                if typ == itch._EV_TRADE:
                    e = expected.get(id2)
                    if e is None:
                        taints.append((idx, ("set", (id1, id2))))
                    else:
                        first_event.setdefault(id2, idx)
                        filled[id2].add(id1)
                        if id1 == e[0]:
                            mine[id2] += qty
                        else:
                            other[id2] += qty
                elif typ == itch._EV_CANCELLED and id1 in expected:
                    first_event.setdefault(id1, idx)
                elif typ == _EV_REPLACED:
                    taints.append((idx, ("replace", id1, id2)))
                idx += 1
    by_taker = {
        t: (m, s, _kind(mine[t], other[t], sh)) for (t, m, sh), s in zip(takers, seq, strict=True)
    }
    cross = Counter()
    for _, s, k in by_taker.values():
        cross[("front" if s[0] else "not_front", k)] += 1
    # In event order: what the engine's divergence has touched before each taker.
    tainted: set[int] = set()
    ti = 0
    classes = Counter()
    never = [t for t in expected if t not in first_event]
    order = sorted(first_event, key=first_event.__getitem__) + never
    for t in order:
        at = first_event.get(t, idx)
        while ti < len(taints) and taints[ti][0] < at:
            ev = taints[ti][1]
            if ev[0] == "set":
                tainted.update(ev[1])
            elif ev[1] in tainted:
                tainted.add(ev[2])
            ti += 1
        maker, s, k = by_taker[t]
        if k == "exact":
            continue
        if not s[0]:
            classes["direct"] += 1
        elif maker in tainted or filled[t] & tainted:
            classes["knock_on"] += 1
        else:
            classes["other"] += 1
        tainted.add(maker)
        tainted |= filled[t]
    kinds = Counter(k for _, _, k in by_taker.values())
    return {
        "takers": len(takers),
        "pairs_with_equal_shares": len(takers),
        "kinds": {k: kinds[k] for k in ("exact", "other_only", "split_or_partial", "unfilled")},
        "disagreed": len(takers) - kinds["exact"],
        "handler_front_by_engine_kind": {
            w: {k: cross[(w, k)] for k in ("exact", "other_only", "split_or_partial", "unfilled")}
            for w in ("front", "not_front")
        },
        "disagreement_classes": {k: classes[k] for k in ("direct", "knock_on", "other")},
    }


def run_handler(handler: str, input_path: str, out: Path, extra: list[str]) -> dict:
    cmd = [handler, input_path, "--truth", str(out), *extra]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise itch.ItchError(f"itch_handler --truth exited {r.returncode}: {r.stderr.strip()}")
    return json.loads(out.read_text())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--handler", required=True)
    ap.add_argument("--input", required=True, help="the ITCH day (gitignored data/)")
    ap.add_argument("--top", type=int, default=24, help="the converter's stocks: its --top N")
    ap.add_argument("--takers", required=True, help="the converter's --takers file")
    ap.add_argument(
        "--events", required=True, help="the replay's event log of the converter's .bin"
    )
    ap.add_argument("--converter-stats", help="the converter's stats JSON (exec_price_differs)")
    ap.add_argument(
        "--detail-dir", required=True, help="gitignored directory for per-execution files"
    )
    ap.add_argument("--out", required=True, help="aggregates JSON")
    a = ap.parse_args(argv)
    detail = Path(a.detail_dir)
    detail.mkdir(parents=True, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory() as d:
            every = run_handler(
                a.handler,
                a.input,
                Path(d) / "all.json",
                ["--truth-detail", str(detail / "truth-all-rows.csv")],
            )
            seq_path = detail / f"truth-top{a.top}.seq"
            top = run_handler(
                a.handler,
                a.input,
                Path(d) / "top.json",
                [
                    "--top",
                    str(a.top),
                    "--truth-detail",
                    str(detail / f"truth-top{a.top}-rows.csv"),
                    "--truth-seq",
                    str(seq_path),
                ],
            )
        join = engine_join(read_seq(seq_path), a.takers, a.events)
        agree = itch.agreement(a.takers, a.events)
    except itch.ItchError as e:
        print(f"itch-truth: error: {e}", file=sys.stderr)
        return 1
    checks = {
        "engine_kinds_equal_itch_agreement": join["kinds"] == agree["kinds"],
        "takers_equal_handler_executions": join["takers"] == top["executions"],
    }
    if a.converter_stats:
        stats = json.loads(Path(a.converter_stats).read_text())
        differs = stats["notes"]["exec_price_differs"]
        bp = top["by_price"]
        handler_differs = sum(
            bp[k]["front"] + bp[k]["not_front"]
            for k in ("C_past_displayed", "C_short_of_displayed")
        )
        checks["converter_exec_price_differs"] = differs
        checks["converter_exec_price_differs_equals_handler"] = differs == handler_differs
    h = hashlib.sha256()
    with open(a.input, "rb") as f:
        while b := f.read(1 << 20):
            h.update(b)
    doc = {
        "tool": "itch-truth",
        "input": {**every["input"], "bytes": os.path.getsize(a.input), "sha256": h.hexdigest()},
        "every_stock": every,
        f"top{a.top}": top,
        "engine": join,
        "checks": checks,
    }
    tmp = Path(f"{a.out}.tmp")
    tmp.write_text(json.dumps(doc, indent=1) + "\n")
    os.replace(tmp, a.out)
    print(json.dumps({"checks": checks, "engine": join["disagreement_classes"]}, indent=1))
    ok = (
        checks["engine_kinds_equal_itch_agreement"]
        and checks["takers_equal_handler_executions"]
        and checks.get("converter_exec_price_differs_equals_handler", True)
    )
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
