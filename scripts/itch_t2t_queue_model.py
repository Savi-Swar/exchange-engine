"""Prediction 3's queue model: does pure queueing behind blocking sends give the tails?

Deterministic, no timing. `itch_t2t --model` replays the BX day through the handler and
the toy strategy without sockets or a clock, notes in which packet and at which message
each order falls, and runs the queue model in `src/itch/t2t.h` (`model_ring_wait`,
`model_inline_feed_wait`) with fixed costs. The costs come from committed records, by
field, for each RECORD@i given (attempt i of that record, 0-based):

- handler, per message: `pooled.inline_first.per_message_inline.p50` (a histogram
  bucket's lower edge);
- decide and encode: `pooled.inline_first.inline.start_to_encoded.p50` minus the handler
  cost;
- ring send: `pooled.inline_first.ring.send.p50`;
- inline send: `pooled.inline_first.inline.send.p50`;
- per-packet receive: not recorded; 0 in the base case, 1,000 and 2,000 ns as variants.

Variants also take the p90 of each send and of the handler cost, and a sweep of the ring
send cost (the send thread's cost in the ring_send arm is not recorded anywhere) and the
ring_send strategy thread alone (decide plus a push of 100 or 300 ns in place of the send). Each
variant row carries the record's figures it is compared with (ring book-to-decision and
inline loopback). Output: aggregates only (order and packet counts, percentiles of the
model's waits); no stock, order or packet is named. Usage:

    python3 -I scripts/itch_t2t_queue_model.py BINARY DAY.gz OUT.json RECORD.json@i ...
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

RING_SEND_SWEEP = (4_000, 5_000, 6_000, 7_000, 8_000, 9_000, 10_000, 12_000)
# The ring_send arm's strategy thread alone: busy decide + push per order (push cost in ns).
PUSH_SWEEP = (100, 300)


def costs_from_attempt(a: dict) -> dict:
    g = a["result"]["pooled"]["inline_first"]
    handler = g["per_message_inline"]["p50"]
    return {
        "base": {
            "handler": handler,
            "decide": g["inline"]["start_to_encoded"]["p50"] - handler,
            "ring_send": g["ring"]["send"]["p50"],
            "inline_send": g["inline"]["send"]["p50"],
            "recv": 0,
        },
        "p90": {
            "handler": g["per_message_inline"]["p90"],
            "ring_send": g["ring"]["send"]["p90"],
            "inline_send": g["inline"]["send"]["p90"],
        },
    }


def variants(c: dict, sweep: bool) -> list[tuple[str, dict]]:
    base = c["base"]
    out = [("base (p50 costs, recv 0)", dict(base))]
    for recv in (1000, 2000):
        out.append((f"recv {recv}", {**base, "recv": recv}))
    out.append(
        (
            "sends at p90",
            {
                **base,
                "ring_send": c["p90"]["ring_send"],
                "inline_send": c["p90"]["inline_send"],
            },
        )
    )
    out.append(("handler at p90", {**base, "handler": c["p90"]["handler"]}))
    if sweep:
        for s in RING_SEND_SWEEP:
            out.append((f"ring send {s}", {**base, "ring_send": s}))
        for s in PUSH_SWEEP:
            out.append((f"strategy alone, push {s}", {**base, "ring_send": s}))
    return out


def run_model(binary: str, day: str, k: dict) -> dict:
    spec = ",".join(str(k[x]) for x in ("handler", "decide", "ring_send", "inline_send", "recv"))
    p = subprocess.run(
        [binary, day, "--model", spec],
        check=True,
        capture_output=True,
        text=True,
        timeout=1800,
    )
    return json.loads(p.stdout)


def recorded(a: dict) -> dict:
    g = a["result"]["pooled"]
    return {
        grp: {
            "ring_book_to_decision": g[grp]["ring"]["book_to_decision"],
            "inline_wire": g[grp]["inline"]["wire"],
        }
        for grp in g
    }


def main(argv: list[str]) -> int:
    if len(argv) < 5:
        print(__doc__, file=sys.stderr)
        return 2
    binary, day, out_path = argv[1:4]
    sources = []
    for n, spec in enumerate(argv[4:]):
        path, _, idx = spec.rpartition("@")
        a = json.loads(Path(path).read_text())["attempts"][int(idx)]
        c = costs_from_attempt(a)
        rows = []
        for name, k in variants(c, sweep=n == 0):
            r = run_model(binary, day, k)
            rows.append({"variant": name, **r})
            w = r["ring_wait"]
            print(
                f"{a['cpu_model']} {name}: ring wait p50/p90/p99/max "
                f"{w['p50']}/{w['p90']}/{w['p99']}/{w['max']} ns; "
                f"inline feed wait p99 {r['inline_feed_wait']['p99']} ns",
                file=sys.stderr,
            )
        sources.append(
            {
                "record": path,
                "attempt": int(idx),
                "run": a["run"],
                "cpu_model": a["cpu_model"],
                "costs_from_record": c,
                "variants": rows,
                "recorded_for_comparison": recorded(a),
            }
        )
    out = {
        "_doc": "prediction 3 queue model (scripts/itch_t2t_queue_model.py); deterministic, "
        "no timing; aggregates only",
        "sources": sources,
    }
    Path(out_path).write_text(json.dumps(out, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
