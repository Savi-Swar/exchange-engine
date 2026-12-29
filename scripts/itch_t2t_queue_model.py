"""Prediction 3's queue model: does pure queueing behind blocking sends give the ring tail?

Deterministic, no timing. `itch_t2t --model` replays the BX day through the handler and
the toy strategy without sockets or a clock, notes in which packet and at which message
each order falls, and runs the queue model in `src/itch/t2t.h` (`model_ring_wait`,
`model_inline_feed_wait`) with fixed costs. The costs come from the committed record of
prediction 2's scored run (`bench/results/itch-t2t-bx-2-20261224.json`), by field:

- handler, per message: `pooled.inline_first.per_message_inline.p50` (150 ns, a histogram
  bucket's lower edge);
- decide and encode: `pooled.inline_first.inline.start_to_encoded.p50` minus the handler
  cost (230 - 150 = 80 ns);
- ring send: `pooled.inline_first.ring.send.p50` (5,931 ns);
- inline send: `pooled.inline_first.inline.send.p50` (8,416 ns);
- per-packet receive: not recorded; 0 in the base case, 1,000 and 2,000 ns as variants.

Variants also take the p90 of each send and of the handler cost. Output: aggregates only
(order and packet counts, percentiles of the model's waits); no stock, order or packet
is named. Usage:

    python3 -I scripts/itch_t2t_queue_model.py BINARY DAY.gz RECORD.json OUT.json
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


def costs_from_record(record: dict) -> dict:
    g = record["attempts"][0]["result"]["pooled"]["inline_first"]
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


def variants(c: dict) -> list[tuple[str, dict]]:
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


def main(argv: list[str]) -> int:
    if len(argv) != 5:
        print(__doc__, file=sys.stderr)
        return 2
    binary, day, record_path, out_path = argv[1:]
    record = json.loads(Path(record_path).read_text())
    c = costs_from_record(record)
    rows = []
    for name, k in variants(c):
        r = run_model(binary, day, k)
        rows.append({"variant": name, **r})
        print(
            f"{name}: ring wait p50/p90/p99/max {r['ring_wait']['p50']}/"
            f"{r['ring_wait']['p90']}/{r['ring_wait']['p99']}/{r['ring_wait']['max']} ns; "
            f"inline feed wait p99 {r['inline_feed_wait']['p99']} ns",
            file=sys.stderr,
        )
    g = record["attempts"][0]["result"]["pooled"]
    recorded = {
        grp: {
            "ring_book_to_decision": g[grp]["ring"]["book_to_decision"],
            "inline_wire": g[grp]["inline"]["wire"],
        }
        for grp in g
    }
    out = {
        "_doc": "prediction 3 queue model (scripts/itch_t2t_queue_model.py); deterministic, "
        "no timing; aggregates only",
        "record": record_path,
        "costs_from_record": c,
        "variants": rows,
        "recorded_for_comparison": recorded,
    }
    Path(out_path).write_text(json.dumps(out, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
