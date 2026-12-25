"""Per-second shard residence from an unreplicated shard's order trace (aggregates only).

`exchange_server --order-trace --log-dir D` (no --replicas) writes D/order-trace.bin: one
Batch record per read of a binary connection (server/order_trace.h, kind 6, shared with
scripts/tenshard_diag.py), with the recv's return, the batch applied and the send's
return on the shard's steady clock, and D/order-trace-clock.json, that clock read beside
the wall clock. The trace's other unreplicated kinds (LogWrite, LogFlush) are counted,
not read. This reads them into
the time a request spent in the shard, recv returned to send returned ("residence"),
weighted by the requests in each read, and its quantiles over the whole run and per
wall-clock second (Unix seconds, so a client on another machine can find the same
second within its clock offset).

    serve_trace_summary.py D [D ...] [--out summary.json]

Several directories (one per shard) are pooled. No per-request record, address or port
is written: the output is counts and quantiles.
"""

from __future__ import annotations

import argparse
import json
import struct
import sys
from pathlib import Path

MAGIC = 0x3154524F44524F45  # "EORDROT1", OrderTrace::kMagic
HEAD = struct.Struct("<4Q")
REC = struct.Struct("<BBHIQQ5q")  # TraceRec: kind, type, peer, sym, idx, seq, t[5]
BATCH = 6  # TraceKind::Batch
QS = (("p50", 0.50), ("p99", 0.99), ("p999", 0.999))


def read_serve(path: Path) -> tuple[list[tuple[int, int, int, int]], dict]:
    """(recv_ns, handled_ns, sent_ns, requests) for every Batch record, plus counts.
    A Batch's t is {pass start, recv returned, applied, send returned, unsent}; idx
    holds its requests."""
    b = path.read_bytes()
    magic, size, count, dropped = HEAD.unpack_from(b, 0)
    if magic != MAGIC or size != REC.size:
        raise ValueError(f"{path}: not an order trace (magic {magic:#x}, record {size} B)")
    if len(b) != HEAD.size + count * size:
        raise ValueError(f"{path}: {count} records announced, {len(b) - HEAD.size} bytes follow")
    out, other = [], 0
    for kind, _t, _p, _sym, idx, _seq, _t0, t1, t2, t3, _t4 in REC.iter_unpack(b[HEAD.size :]):
        if kind == BATCH:
            out.append((t1, t2, t3, idx))
        else:
            other += 1
    return out, {"records": count, "dropped": dropped, "other_kinds": other}


def wquantiles(pairs: list[tuple[int, int]]) -> dict:
    """Nearest-rank quantiles of values weighted by counts: the smallest value whose
    cumulative weight reaches q of the total. pairs = (value_ns, weight)."""
    total = sum(w for _, w in pairs)
    if not total:
        return {"requests": 0}
    s = sorted(pairs)
    out = {"requests": total, "max_ns": s[-1][0]}
    for name, q in QS:
        need, acc = q * total, 0
        for v, w in s:
            acc += w
            if acc >= need:
                out[f"{name}_ns"] = v
                break
    return out


def summarize(dirs: list[Path]) -> dict:
    res, handle, by_sec, counts = [], [], {}, []
    for d in dirs:
        recs, c = read_serve(d / "order-trace.bin")
        clock = json.loads((d / "order-trace-clock.json").read_text())
        off = clock["unix_ns"] - clock["steady_ns"]
        counts.append({**c, "serve_records": len(recs), "requests": sum(r[3] for r in recs)})
        for t0, t1, t2, n in recs:
            res.append((t2 - t0, n))
            handle.append((t1 - t0, n))
            by_sec.setdefault((t0 + off) // 1_000_000_000, []).append((t2 - t0, n))
    return {
        "shards": len(dirs),
        "per_shard": counts,
        "dropped": sum(c["dropped"] for c in counts),
        "residence": wquantiles(res),
        "handler": wquantiles(handle),
        "per_second": [{"unix_s": s, **wquantiles(v)} for s, v in sorted(by_sec.items())],
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("dirs", nargs="+", type=Path)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    s = summarize(a.dirs)
    text = json.dumps(s, indent=1) + "\n"
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
