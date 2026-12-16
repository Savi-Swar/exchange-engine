#!/usr/bin/env python3
"""Where a replicated binary order's time goes, hop by hop.

Joins the client half of the order trace (`loadgen --trace`) with each replica's
records (`exchange_server --order-trace`, <log-dir>/order-trace.bin; record layout
in src/server/order_trace.h). Every time is steady_clock ns on one machine, so the
hops below add up to the client's RTT exactly:

  to_leader     client send -> the leader's binary worker read it
  queue         read -> the Raft loop pass that proposed it
  leader_hold   proposed -> the leader's sender began writing the AppendEntries
                that carried it to the follower whose answer committed it
                (the pass's persist, the hand-over to the sender thread)
  leader_write  that stream write
  to_follower   write returned -> the follower's gRPC thread received it
  follower_wake received -> the follower's Raft pass that took it
  follower_hold that pass -> its sender began writing the answer that committed
                the entry (persist, hand-over; an answer merged with a later one
                waits for it here)
  follower_write the answer's stream write
  to_leader_ack write returned -> the leader's gRPC thread received the answer
  leader_wake   received -> the leader's pass that took it (the committing pass)
  apply         pass start -> the answer handed to the worker (apply, earlier entries)
  to_worker     handed over -> the worker took the released answers
  send          the worker's send
  to_client     send returned -> the client's reader had it

On the follower the append followed is the first one that carried the entry
(prev_log_index < entry <= prev_log_index + entries).
The committing answer is the earliest-received AppendEntriesResp with a match index
at or past the entry, among those the committing pass took. An order is attributed
when every link is found; the rest are counted. Orders before the client's warmup
are left out, as loadgen leaves them out of its RTT.

Usage: order_trace_report.py LG_TRACE R0_TRACE R1_TRACE R2_TRACE [--json OUT]
(replica traces in replica-id order: the records name peers by replica id).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np

SERVER_MAGIC = 0x3154524F44524F45  # "EORDROT1"
CLIENT_MAGIC = 0x31494C4344524F45  # "EORDCLI1"
ENTRY, OUT, IN, HANDLE, FLUSH = 1, 2, 3, 4, 5
APPEND, APPEND_RESP = 2, 3  # raft::MsgType

SERVER_DT = np.dtype(
    [
        ("kind", "u1"),
        ("type", "u1"),
        ("peer", "<u2"),
        ("sym", "<u4"),
        ("idx", "<u8"),
        ("seq", "<u8"),
        ("t", "<i8", (5,)),
    ]
)
CLIENT_DT = np.dtype(
    [("sym", "<u4"), ("pad", "<u4"), ("seq", "<u8"), ("sent", "<i8"), ("got", "<i8")]
)
HOPS = [
    "to_leader",
    "queue",
    "leader_hold",
    "leader_write",
    "to_follower",
    "follower_wake",
    "follower_hold",
    "follower_write",
    "to_leader_ack",
    "leader_wake",
    "apply",
    "to_worker",
    "send",
    "to_client",
]


def read(path: Path, magic: int, dt: np.dtype) -> tuple[np.ndarray, list[int]]:
    raw = Path(path).read_bytes()
    head = [int(x) for x in np.frombuffer(raw[:32], "<u8")]
    if head[0] != magic or head[1] != dt.itemsize:
        raise SystemExit(f"{path}: not an order trace of this layout (header {head})")
    recs = np.frombuffer(raw[32:], dt, count=head[2])
    return recs, head


def key(sym, seq):
    return (np.asarray(sym, np.uint64) << np.uint64(40)) | np.asarray(seq, np.uint64)


def attribute(client: np.ndarray, warmup: int, reps: list[np.ndarray]) -> dict:
    """Per-order hop times (ns), as arrays keyed by hop, plus counts."""
    lead = [i for i, r in enumerate(reps) if (r["kind"] == ENTRY).any()]
    if len(lead) != 1:
        raise SystemExit(f"expected one replica with Entry records, found {lead}")
    L = lead[0]
    lr = reps[L]
    ent = lr[lr["kind"] == ENTRY]
    ekey = {int(k): j for j, k in enumerate(key(ent["sym"], ent["seq"]))}

    # Leader: answers it received (In: sender's produced, received) and took (Handle).
    def by(r, kind, typ):
        return r[(r["kind"] == kind) & (r["type"] == typ)]

    l_in = by(lr, IN, APPEND_RESP)
    l_in_sent = {
        (int(p), int(i), int(t1)): int(t0)
        for p, i, t0, t1 in zip(
            l_in["peer"], l_in["idx"], l_in["t"][:, 0], l_in["t"][:, 1], strict=True
        )
    }
    l_handle = by(lr, HANDLE, APPEND_RESP)
    acks_by_pass: dict[int, list[tuple[int, int, int]]] = {}
    for p, i, t0, t1 in zip(
        l_handle["peer"], l_handle["idx"], l_handle["t"][:, 0], l_handle["t"][:, 1], strict=True
    ):
        acks_by_pass.setdefault(int(t1), []).append((int(t0), int(p), int(i)))
    l_out = by(lr, OUT, APPEND)
    l_out_by = {
        (int(p), int(t0), int(i)): (int(ws), int(we))
        for p, i, t0, ws, we in zip(
            l_out["peer"],
            l_out["idx"],
            l_out["t"][:, 0],
            l_out["t"][:, 1],
            l_out["t"][:, 2],
            strict=True,
        )
    }
    # Followers: appends received (In) and taken (Handle), answers written (Out).
    f_in, f_handle, f_out = {}, {}, {}
    for f, r in enumerate(reps):
        if f == L:
            continue
        x = by(r, IN, APPEND)
        f_in[f] = {
            (int(i), int(t1)): int(t0)
            for i, t0, t1 in zip(x["idx"], x["t"][:, 0], x["t"][:, 1], strict=True)
        }
        # The first append that carried each entry (prev < entry <= idx), in the
        # order the follower's passes took them.
        x = by(r, HANDLE, APPEND)
        x = x[np.argsort(x["t"][:, 1], kind="stable")]
        carry: dict[int, tuple[int, int, int]] = {}
        for i, n_e, t0, t1 in zip(x["idx"], x["seq"], x["t"][:, 0], x["t"][:, 1], strict=True):
            for e in range(int(i) - int(n_e) + 1, int(i) + 1):
                carry.setdefault(e, (int(t0), int(t1), int(i)))
        f_handle[f] = carry
        x = by(r, OUT, APPEND_RESP)
        f_out[f] = {
            (int(t0), int(i)): (int(ws), int(we))
            for i, t0, ws, we in zip(
                x["idx"], x["t"][:, 0], x["t"][:, 1], x["t"][:, 2], strict=True
            )
        }
    # Worker sends per connection (by symbol): answers released so far, take, end.
    fl = lr[lr["kind"] == FLUSH]
    flush = {}
    for s in np.unique(fl["sym"]):
        x = fl[fl["sym"] == s]
        o = np.argsort(x["seq"], kind="stable")
        flush[int(s)] = (x["seq"][o].astype(np.int64), x["t"][o, 0], x["t"][o, 1])

    c = client[client["seq"] >= warmup]
    n = len(c)
    hops = {h: np.full(n, np.nan) for h in HOPS}
    rtt = (c["got"] - c["sent"]).astype(np.float64)
    committed_by = np.full(n, -1)
    missing: dict[str, int] = {}

    def miss(what):
        missing[what] = missing.get(what, 0) + 1

    for k in range(n):
        sym, seq = int(c["sym"][k]), int(c["seq"][k])
        j = ekey.get((sym << 40) | seq)
        if j is None:
            miss("entry")
            continue
        idx = int(ent["idx"][j])
        sub, prop, cpass, done = (int(v) for v in ent["t"][j, :4])
        cands = [a for a in acks_by_pass.get(cpass, []) if a[2] >= idx]
        if not cands:
            miss("committing_ack")
            continue
        l_recv, f, match = min(cands)
        f_prod = l_in_sent.get((f, match, l_recv))
        if f_prod is None:
            miss("leader_in")
            continue
        fo = f_out.get(f, {}).get((f_prod, match))
        if fo is None:
            miss("follower_out")
            continue
        fh = f_handle.get(f, {}).get(idx)
        # A merged answer keeps its earliest part's time (raft/outbox.h), so the
        # carrying pass can come after f_prod, but not after the answer's write.
        if fh is None or fh[1] > fo[0]:
            miss("follower_handle")
            continue
        f_recv, f_pass, aidx = fh
        l_prod = f_in[f].get((aidx, f_recv))
        if l_prod is None:
            miss("follower_in")
            continue
        lo = l_out_by.get((f, l_prod, aidx))
        if lo is None:
            miss("leader_out")
            continue
        fx = flush.get(sym)
        if fx is None:
            miss("flush")
            continue
        p = int(np.searchsorted(fx[0], seq, side="right"))
        if p >= len(fx[0]):
            miss("flush")
            continue
        take, sent_end = int(fx[1][p]), int(fx[2][p])
        sent, got = int(c["sent"][k]), int(c["got"][k])
        v = [
            sub - sent,
            prop - sub,
            lo[0] - prop,
            lo[1] - lo[0],
            f_recv - lo[1],
            f_pass - f_recv,
            fo[0] - f_pass,
            fo[1] - fo[0],
            l_recv - fo[1],
            cpass - l_recv,
            done - cpass,
            take - done,
            sent_end - take,
            got - sent_end,
        ]
        for h, x in zip(HOPS, v, strict=True):
            hops[h][k] = x
        committed_by[k] = f
    return {
        "leader": L,
        "rtt": rtt,
        "hops": hops,
        "committed_by": committed_by,
        "missing": missing,
        "orders": n,
    }


def q(x: np.ndarray, p: float) -> float:
    return float(np.percentile(x, p)) if len(x) else float("nan")


def summarize(a: dict) -> dict:
    rtt, hops = a["rtt"], a["hops"]
    ok = ~np.isnan(hops["to_leader"])
    p99 = q(rtt, 99)
    tail = ok & (rtt >= p99)
    body = ok & (rtt < q(rtt, 50))

    def group(mask):
        if not mask.any():
            return {"orders": 0}
        out = {
            "orders": int(mask.sum()),
            "rtt_mean_us": round(float(rtt[mask].mean()) / 1e3, 2),
        }
        out["hops"] = {
            h: {
                "mean_us": round(float(hops[h][mask].mean()) / 1e3, 2),
                "p50_us": round(q(hops[h][mask], 50) / 1e3, 2),
                "p99_us": round(q(hops[h][mask], 99) / 1e3, 2),
                "share_of_rtt": round(float(hops[h][mask].sum() / rtt[mask].sum()), 4),
            }
            for h in HOPS
        }
        return out

    # The sum of the hops is the RTT for every attributed order (checked).
    s = sum(hops[h][ok] for h in HOPS)
    worst = np.argsort(-np.where(ok, rtt, -1))[:10]
    return {
        "_doc": "order_trace_report.py: hop times per order (see its docstring); "
        "tail = attributed orders with RTT at or above the trace's p99, "
        "fast_half = those below its p50",
        "leader": a["leader"],
        "orders": a["orders"],
        "attributed": int(ok.sum()),
        "missing": a["missing"],
        "hops_sum_to_rtt": bool(np.array_equal(s, rtt[ok])),
        "rtt_us": {
            "p50": round(q(rtt, 50) / 1e3, 2),
            "p90": round(q(rtt, 90) / 1e3, 2),
            "p99": round(p99 / 1e3, 2),
            "p999": round(q(rtt, 99.9) / 1e3, 2),
        },
        "committed_by": {
            str(f): int((a["committed_by"] == f).sum()) for f in np.unique(a["committed_by"])
        },
        "all": group(ok),
        "fast_half": group(body),
        "tail": group(tail),
        "worst": [
            {"rtt_us": round(float(rtt[k]) / 1e3, 1)}
            | {h: round(float(hops[h][k]) / 1e3, 1) for h in HOPS}
            for k in worst
            if ok[k]
        ],
    }


def report(lg: Path, reps: list[Path]) -> dict:
    client, head = read(lg, CLIENT_MAGIC, CLIENT_DT)
    rs, dropped = [], []
    for p in reps:
        r, h = read(p, SERVER_MAGIC, SERVER_DT)
        rs.append(r)
        dropped.append(h[3])
    out = summarize(attribute(client, head[3], rs))
    out["records"] = [len(r) for r in rs]
    out["records_dropped"] = dropped
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("lg", type=Path)
    ap.add_argument("replicas", type=Path, nargs="+")
    ap.add_argument("--json", type=Path)
    a = ap.parse_args(argv)
    out = report(a.lg, a.replicas)
    text = json.dumps(out, indent=1)
    if a.json:
        a.json.write_text(text + "\n")
    t = out["tail"]
    print(
        f"orders {out['orders']} attributed {out['attributed']} missing {out['missing']} "
        f"sum==rtt {out['hops_sum_to_rtt']}; rtt p50 {out['rtt_us']['p50']} p99 "
        f"{out['rtt_us']['p99']} us"
    )
    for h in HOPS:
        print(
            f"  {h:15s} all mean {out['all']['hops'][h]['mean_us']:8.1f}  tail mean "
            f"{t['hops'][h]['mean_us']:8.1f} share {t['hops'][h]['share_of_rtt']:.3f}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
