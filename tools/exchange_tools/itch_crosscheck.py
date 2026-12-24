r"""Cross-check the C++ ITCH handler (src/itch) against the Python converter (itch.py).

    uv run itch-crosscheck ../data/20191230.BX_ITCH_50.gz --handler ../build/src/itch/itch_handler \
        --top 24 --counts ../data/itch/20191230.BX_ITCH_50.counts.json --every 1000000 \
        --out /tmp/xcheck.json [--detail ../data/itch/xcheck-detail.json]

Both read the same file. The converter runs as it always does (its `_Converter`,
unchanged), stopped every `--every` messages; at each stop this tool rebuilds each
chosen stock's book from the converter's own state: its live-order dict holds side,
price, remaining shares and engine id per ITCH reference, the engine id names the
stock (from the records the converter writes), and the dict's order is the queue
order Nasdaq keeps (an add or a replace inserts a key at the end; a partial
execution or cancel rewrites a key in place). The C++ handler writes the same
summary at the same message counts (`itch_handler --snapshot-tickers`), and the two
are compared field by field per stock: live orders, shares and levels per side, best
bid and ask, the stock's book messages and add orders, and a digest that changes if
any level holds other references, other shares or another queue order (snapshot.h).

Only orders the converter represents are compared per stock (price on the tick and
1..65,536 ticks); it tracks the others without a stock, so their count is compared
over all chosen stocks. Message counts per type, and the timestamps of the first and
last message, are compared over the whole file. Anomaly counters (unknown and
duplicate references, zero-share messages, executions over the shares left) are the
handler's over every stock and the converter's over the chosen ones: the check is
that the converter's is at most the handler's, and 0 when the handler's is 0.

Output (`--out`): aggregates only (counts of what was compared and what differed,
the first differences by field, no tickers and no per-stock values), so it can be
committed. `--detail FILE` also writes both sides' per-stock summaries, which are
derived from Nasdaq's data: keep that file under data/.
"""

from __future__ import annotations

import argparse
import array
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from exchange_tools import itch
from exchange_tools.wire import MAX_PRICE, MSG, NEW, REPLACE

M64 = (1 << 64) - 1
FIELDS = (
    "orders",
    "bid_shares",
    "ask_shares",
    "bid_levels",
    "ask_levels",
    "best_bid",
    "best_ask",
    "digest",
    "itch_messages",
    "add_orders",
)
ANOMALIES = {
    # handler counter -> the converter's skip reason or note
    "unknown_ref": "unknown_ref",
    "duplicate_ref": "duplicate_ref",
    "zero_shares": "zero_shares",
}
# The converter counts a replace to 0 shares as zero_shares U; the handler counts it in
# replace_to_zero (a scalar), so U's handler figure is the sum of both.


def mix64(x: int) -> int:
    """splitmix64's finalizer, as in src/itch/snapshot.h."""
    x = (x + 0x9E3779B97F4A7C15) & M64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & M64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & M64
    return x ^ (x >> 31)


class _Records:
    """File-like sink for the converter's records: keeps engine id -> stock only."""

    def __init__(self) -> None:
        self.stock_of = array.array("H")  # engine id -> symbol index (0xFFFF: a taker or none)

    def write(self, data: bytes) -> int:
        ids = self.stock_of
        for kind, _, _, _, sym, oid, *_ in MSG.iter_unpack(data):
            if kind in (NEW, REPLACE):
                if oid >= len(ids):
                    ids.extend([0xFFFF] * (oid + 1 - len(ids) + (1 << 16)))
                ids[oid] = sym
        return len(data)


def python_summary(conv: itch._Converter, rec: _Records) -> tuple[dict, int]:
    """Per chosen stock: the summary fields of snapshot.h, from the converter's state."""
    tick = conv.tick
    levels: list[dict[tuple[int, int], list[tuple[int, int]]]] = [{} for _ in conv.tickers]
    unrep = 0
    stock_of = rec.stock_of
    for ref, st in conv.orders.items():  # insertion order = queue order
        eid = (st >> itch._ID_SHIFT) & itch._ID_MASK
        if not eid:
            unrep += 1
            continue
        side = st & 1
        price = ((st >> itch._PX_SHIFT) & itch._PX_MASK) * tick
        rem = (st >> itch._REM_SHIFT) & itch._REM_MASK
        levels[stock_of[eid]].setdefault((side, price), []).append((ref, rem))
    out = {}
    for s, ticker in enumerate(conv.tickers):
        d = dict.fromkeys(FIELDS, 0)
        digest = 0
        bids = [p for (sd, p) in levels[s] if sd == 0]
        asks = [p for (sd, p) in levels[s] if sd == 1]
        for (side, price), queue in levels[s].items():
            h = mix64((side << 32) | price)
            for ref, rem in queue:
                h = mix64(h ^ mix64(mix64(ref) ^ rem))
                d["ask_shares" if side else "bid_shares"] += rem
            d["orders"] += len(queue)
            digest = (digest + h) & M64
        d["bid_levels"], d["ask_levels"] = len(bids), len(asks)
        d["best_bid"] = max(bids, default=0)
        d["best_ask"] = min(asks, default=0)
        d["digest"] = f"{digest:016x}"
        d["itch_messages"] = conv.sym_messages[s]
        d["add_orders"] = conv.sym_adds[s]
        out[ticker] = d
    return out, unrep


def python_checkpoints(
    path: str, tickers: list[str], every: int, tick: int, max_messages: int | None
) -> tuple[list[dict], dict]:
    """Run the converter, stopping at every multiple of `every` messages and at the end."""
    src = itch._Source(path)
    rec = _Records()
    conv = itch._Converter(list(tickers), tick, rec)
    cps: list[dict] = []
    done = 0
    base = 0
    tail = b""
    limit = max_messages

    def checkpoint() -> None:
        symbols, unrep = python_summary(conv, rec)
        cps.append({"messages": done, "unrepresented_orders": unrep, "symbols": symbols})

    stopped = False
    for chunk in src.chunks():
        buf = tail + chunk if tail else chunk
        pos = 0
        while True:
            nxt = (done // every + 1) * every
            if limit is not None:
                nxt = min(nxt, limit)
            want = nxt - done
            cut, k = itch._whole_messages(buf[pos:] if pos else buf, want)
            if k:
                used = conv.consume(buf[pos : pos + cut], base)
                assert used == cut
                base += cut
                pos += cut
                done += k
            if done == nxt:
                checkpoint()
                if limit is not None and done >= limit:
                    stopped = True
                    break
            if k < want:
                break
        tail = buf[pos:]
        if stopped:
            break
    if not stopped:
        if tail:
            raise itch.ItchError(f"file ends inside a message: {len(tail)} byte(s) left")
        if not cps or cps[-1]["messages"] != done:
            checkpoint()
    stats = conv.stats()
    return cps, stats


def cpp_checkpoints(
    handler: str, path: str, tickers: list[str], every: int, tick: int, max_messages: int | None
) -> dict:
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "snap.json"
        cmd = [
            handler,
            path,
            "--snapshot-tickers",
            ",".join(tickers),
            "--snapshot-every",
            str(every),
            "--snapshot-out",
            str(out),
            "--repr-tick",
            str(tick),
            "--repr-max-ticks",
            str(MAX_PRICE),
        ]
        if max_messages is not None:
            cmd += ["--max-messages", str(max_messages)]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise itch.ItchError(f"itch_handler exited {r.returncode}: {r.stderr.strip()}")
        return json.loads(out.read_text())


def compare(py_cps: list[dict], py_stats: dict, cpp: dict) -> dict:
    """Field-by-field comparison; returns aggregates and the first differences."""
    diffs: list[dict] = []
    compared = 0

    def differ(where: str, field: str, py, cc) -> None:
        if len(diffs) < 50:
            diffs.append({"where": where, "field": field, "python": py, "cpp": cc})

    cc_cps = cpp["checkpoints"]
    if [c["messages"] for c in py_cps] != [c["messages"] for c in cc_cps]:
        differ(
            "checkpoints",
            "messages",
            [c["messages"] for c in py_cps][:5],
            [c["messages"] for c in cc_cps][:5],
        )
    differing_cps = 0
    for i, (p, c) in enumerate(zip(py_cps, cc_cps, strict=False)):
        bad = False
        compared += 1
        if p["unrepresented_orders"] != c["unrepresented_orders"]:
            differ(
                f"checkpoint {i}",
                "unrepresented_orders",
                p["unrepresented_orders"],
                c["unrepresented_orders"],
            )
            bad = True
        for s, (ticker, pv) in enumerate(p["symbols"].items()):
            cv = c["symbols"].get(ticker)
            for f in FIELDS:
                compared += 1
                if cv is None or pv[f] != cv[f]:
                    differ(f"checkpoint {i} stock {s}", f, pv[f], None if cv is None else cv[f])
                    bad = True
        differing_cps += bad
    counters = cpp["counters"]
    whole = {}
    for t, n in py_stats["itch_types"].items():
        compared += 1
        whole[t] = n == counters["by_type"].get(t, 0)
        if not whole[t]:
            differ("whole file", f"type {t}", n, counters["by_type"].get(t, 0))
    for t, n in counters["by_type"].items():
        if t not in py_stats["itch_types"]:
            compared += 1
            differ("whole file", f"type {t}", 0, n)
    for f, key in (("messages", "messages"), ("first_timestamp_ns", "first_timestamp_ns"),
                   ("last_timestamp_ns", "last_timestamp_ns")):  # fmt: skip
        compared += 1
        if py_stats[key] != counters[f]:
            differ("whole file", f, py_stats[key], counters[f])
    anomalies = {}
    for cc_key, py_key in ANOMALIES.items():
        py_by = py_stats["skipped"].get(py_key, {})
        keys = set(py_by) | set(counters[cc_key])
        if cc_key == "zero_shares" and counters["replace_to_zero"]:
            keys.add("U")
        for t in keys:
            pn, cn = py_by.get(t, 0), counters[cc_key].get(t, 0)
            if cc_key == "zero_shares" and t == "U":
                cn += counters["replace_to_zero"]
            ok = pn <= cn and (cn > 0 or pn == 0)
            anomalies[f"{cc_key} {t}"] = {"python_chosen": pn, "cpp_all": cn, "ok": ok}
            compared += 1
            if not ok:
                differ("anomalies", f"{cc_key} {t}", pn, cn)
    pe = py_stats["notes"].get("exec_exceeds_remaining", 0)
    ce = counters["exec_exceeds_remaining"]
    anomalies["exec_exceeds_remaining"] = {
        "python_chosen": pe,
        "cpp_all": ce,
        "ok": pe <= ce and (ce > 0 or pe == 0),
    }
    compared += 1
    if not anomalies["exec_exceeds_remaining"]["ok"]:
        differ("anomalies", "exec_exceeds_remaining", pe, ce)
    # Guard against a vacuous pass: a ticker not in the file is all zeros on both sides.
    orders_compared = sum(v["orders"] for p in py_cps for v in p["symbols"].values())
    last = py_cps[-1]["symbols"] if py_cps else {}
    no_adds = [s for s, v in enumerate(last.values()) if v["add_orders"] == 0]
    if no_adds:
        differ(
            "stocks",
            "stocks with no add orders (not in the file, or not before --max-messages)",
            no_adds[:10],
            None,
        )
    if orders_compared == 0:
        differ(
            "checkpoints",
            "no represented live order at any checkpoint (nothing for the digest)",
            0,
            None,
        )
    return {
        "equal": not diffs,
        "orders_compared": orders_compared,
        "checkpoints": len(py_cps),
        "checkpoints_differing": differing_cps,
        "values_compared": compared,
        "differences_shown": diffs,
        "anomalies": anomalies,
        "handler_locate_mismatch": counters["locate_mismatch"],
        "handler_end_state": cpp.get("end_state"),
    }


def crosscheck(
    path: str,
    handler: str,
    *,
    symbols: list[str] | None = None,
    top: int = 0,
    counts_path: str | None = None,
    every: int = 1_000_000,
    tick: int = 100,
    max_messages: int | None = None,
    detail_path: str | None = None,
) -> dict:
    if bool(symbols) == bool(top):
        raise itch.ItchError("choose the stocks with either --symbols or --top")
    if every < 1:
        raise itch.ItchError("--every must be at least 1")
    if top:
        if counts_path is not None and os.path.exists(counts_path):
            counts = itch._load_counts(counts_path, path)
        else:
            counts = itch.count_adds(path, max_messages=max_messages)
            if counts_path is not None:
                itch._write_json(counts_path, counts)
        symbols = itch.top_tickers(counts["add_orders"], top)
    assert symbols is not None
    t0 = time.monotonic()
    py_cps, py_stats = python_checkpoints(path, symbols, every, tick, max_messages)
    t1 = time.monotonic()
    cpp = cpp_checkpoints(handler, path, symbols, every, tick, max_messages)
    t2 = time.monotonic()
    result = compare(py_cps, py_stats, cpp)
    if detail_path is not None:
        itch._write_json(
            detail_path, {"python": py_cps, "cpp": cpp["checkpoints"], "tickers": symbols}
        )
    return {
        "tool": "exchange_tools.itch_crosscheck",
        "converter_version": itch.CONVERTER_VERSION,
        "input": {"name": os.path.basename(path), "bytes": os.path.getsize(path)},
        "stocks": len(symbols),
        "selection": {"top": top} if top else {"symbols": len(symbols)},
        "every": every,
        "tick": tick,
        "max_messages": max_messages,
        "messages": py_stats["messages"],
        "python_seconds": round(t1 - t0, 1),
        "cpp_seconds": round(t2 - t1, 1),
        **result,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("input", help="ITCH 5.0 file, gzip or plain")
    ap.add_argument("--handler", required=True, help="path to build/src/itch/itch_handler")
    ap.add_argument("--symbols", help="tickers, comma separated")
    ap.add_argument("--top", type=int, default=0, help="the N tickers with the most add orders")
    ap.add_argument(
        "--counts", help="the converter's add-order count file (read if it exists, else written)"
    )
    ap.add_argument(
        "--every", type=int, default=1_000_000, help="compare every N messages and at the end"
    )
    ap.add_argument("--tick", type=int, default=100)
    ap.add_argument("--max-messages", type=int)
    ap.add_argument("--out", help="result JSON (aggregates only); default stdout")
    ap.add_argument("--detail", help="per-stock summaries of both sides (keep under data/)")
    a = ap.parse_args(argv)
    try:
        res = crosscheck(
            a.input,
            a.handler,
            symbols=[s.strip() for s in a.symbols.split(",") if s.strip()] if a.symbols else None,
            top=a.top,
            counts_path=a.counts,
            every=a.every,
            tick=a.tick,
            max_messages=a.max_messages,
            detail_path=a.detail,
        )
    except itch.ItchError as e:
        print(f"itch-crosscheck: error: {e}", file=sys.stderr)
        return 1
    text = json.dumps(res, indent=1) + "\n"
    if a.out:
        itch._write_json(a.out, res)
    else:
        sys.stdout.write(text)
    print(
        f"itch-crosscheck: {res['checkpoints']} checkpoints x {res['stocks']} stocks, "
        f"{res['values_compared']} values compared: {'EQUAL' if res['equal'] else 'DIFFERENT'}",
        file=sys.stderr,
    )
    return 0 if res["equal"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
