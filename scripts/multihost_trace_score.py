#!/usr/bin/env python3
"""Score: the cross-host cell with exact quantiles and a concurrent tunnel probe.

bench/predictions/2026-12-24-multihost-trace.md

  multihost_trace_score.py build RESULT.json   add `scored` to scripts/multihost_cell.py's
                                               client result (--rows remote --trace --probe-hz)
  multihost_trace_score.py check RESULT.json   recompute `scored`; exit 1 on any difference

A result whose tunnel never came up (`tunnel_error`) is scored as not measured: every claim
false, the NAT pair drawn recorded. It is not a result (the prediction's stopping rule).

RTT is loadgen's: from the stamp taken just before a request's send() to its answer
(response time, from the intended send, is not used here). Exact figures come from the
trace, reduced on the runner (`trace`): `rtt` is every measured order (after loadgen's
warmup, as the 2026-12-17 run counted), `steady_rtt` those sent from 2 s after the run's
first send, `first_rtt` those sent before. Tunnel references, all from the same row:
  idle100     the 2026-12-17 reference, unchanged: 100 closed-loop ping-pongs before and
              after the row, p99 = the largest of 100 (q[int(0.99 x 100)]), the larger of
              before and after
  concurrent  the open-loop probe (1,000/s, own TCP connection) during the row, over the
              trace's first-to-last send (`run`), from 2 s on (`steady`), before 2 s (`first`)

Claims, as the prediction words them (6 remote rows: 3 blocks x engine, echo):
  1 sound: all 6 rows; rc 0, errors 0, at least 99% of the offered rate; engine rows'
    3 shard logs replay identically; the trace's measured count equals loadgen's; the
    concurrent probe covers the run and every probe came back; both 100-ping references
  2 B1 (PRIMARY, the original definition made exact): every row, exact RTT p99 minus the
    idle100 p99 is at most 5 ms
  3 B2 (a different reference): every row, exact RTT p99 minus the concurrent probe's
    p99 over the run is at most 5 ms
  4 B3 (a different window): every row, steady RTT p99 minus the concurrent probe's
    steady p99 is at most 5 ms
  5 diagnostic: every row, the first-2 s excess (first RTT p99 minus the probe's first
    p99) is at least 3 x max(the steady excess of claim 4, 0.5 ms)
Claims 2 to 5 need claim 1. A figure a row did not record makes its claim false.
Standard library only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-24-multihost-trace.md"
ARMS = ("engine", "echo")
BLOCKS = (0, 1, 2)
SOUND_SHARE = 0.99
ADDED_LIMIT_MS = 5.0
DIAG_RATIO = 3.0
DIAG_FLOOR_MS = 0.5


def ms(ns) -> float | None:
    return None if ns is None else ns / 1e6


def get(d: dict | None, *path):
    for k in path:
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    return d


def per_row(r: dict, rate: float) -> dict:
    lg = r.get("loadgen") or {}
    tr = r.get("trace") or {}
    pc = r.get("probe_concurrent") or {}
    tb, ta = r.get("tunnel_before") or {}, r.get("tunnel_after") or {}
    rep = r.get("logs_replay_identical")
    probes = [pc.get("probe")] + [r.get(k) for k in ("probe_idle_before", "probe_idle_after")]
    probes_back = all(
        isinstance(x, dict) and x.get("sent", 0) > 0 and x.get("received") == x.get("sent")
        for x in probes
    )
    sound = (
        r.get("rc") == 0
        and lg.get("errors") == 0
        and (lg.get("achieved_rate") or 0) >= SOUND_SHARE * rate
        and (r["arm"] != "engine" or (bool(rep) and len(rep) == 3 and all(rep)))
        and tr.get("histogram_count_agrees") is True
        and pc.get("covers_run") is True
        and probes_back
        and tb.get("n") == 100
        and ta.get("n") == 100
    )
    p99 = ms(get(tr, "rtt", "p99_ns"))
    steady = ms(get(tr, "steady_rtt", "p99_ns"))
    first = ms(get(tr, "first_rtt", "p99_ns"))
    pair = (tb.get("p99_ms"), ta.get("p99_ms"))
    idle100 = None if None in pair else max(pair)
    c_run, c_steady, c_first = (ms(get(pc, w, "p99_ns")) for w in ("run", "steady", "first"))

    def minus(x, y):
        return None if None in (x, y) else round(x - y, 6)

    return {
        "block": r["block"],
        "arm": r["arm"],
        "sound": sound,
        "achieved_rate": lg.get("achieved_rate"),
        "rtt_p99_ms": p99,
        "rtt_p99_histogram_ms": ms(get(lg, "rtt", "p99_ns")),
        "steady_rtt_p99_ms": steady,
        "first_rtt_p99_ms": first,
        "idle100_p99_ms": idle100,
        "concurrent_p99_ms": {"run": c_run, "steady": c_steady, "first": c_first},
        "idle_probe_p99_ms": {
            k: ms(get(r, f"probe_idle_{k}", "rtt", "p99_ns")) for k in ("before", "after")
        },
        "added_ms": {
            "b1_idle100": minus(p99, idle100),
            "b2_concurrent": minus(p99, c_run),
            "b3_steady": minus(steady, c_steady),
            "first": minus(first, c_first),
        },
        "histogram_bucket_agrees": tr.get("histogram_bucket_agrees"),
    }


def le(x, limit) -> bool:
    return x is not None and x <= limit


def diag(row: dict) -> bool:
    f, s = row["added_ms"]["first"], row["added_ms"]["b3_steady"]
    return f is not None and s is not None and f >= DIAG_RATIO * max(s, DIAG_FLOOR_MS)


def nat(d: dict) -> dict:
    t = d.get("tunnel") or {}
    return {
        "nat": t.get("nat"),
        "client": {k: get(d, "client_machine", k) for k in ("cloud", "region", "cpu_model")},
        "shards": {k: get(d, "shard_machine", k) for k in ("cloud", "region", "cpu_model")},
    }


def score(d: dict) -> dict:
    names = ("1_sound", "2_b1_idle100_le_5ms", "3_b2_concurrent_le_5ms",
             "4_b3_steady_le_5ms", "5_diagnostic_first_ge_3x_steady")  # fmt: skip
    if d.get("tunnel_error") or not d.get("rows"):
        return {
            "prediction": PREDICTION,
            "measured": False,
            "reason": d.get("tunnel_error") or "no rows",
            "claims": dict.fromkeys(names, False),
            "pair": nat(d),
        }
    rate = float(d["rate"])
    rows = [per_row(r, rate) for r in d["rows"] if r.get("where") == "remote"]
    cell = {(x["block"], x["arm"]): x for x in rows}
    full = len(cell) == len(rows) == len(BLOCKS) * len(ARMS) and set(cell) == {
        (b, a) for b in BLOCKS for a in ARMS
    }
    sound = (
        full
        and all(x["sound"] for x in rows)
        and not any(r.get("where") != "remote" for r in d["rows"])
    )

    def every(f) -> bool:
        return sound and all(f(x) for x in rows)

    def span(xs):
        xs = [x for x in xs if x is not None]
        return [round(min(xs), 3), round(max(xs), 3)] if xs else None

    return {
        "prediction": PREDICTION,
        "measured": True,
        "claims": {
            names[0]: sound,
            names[1]: every(lambda x: le(x["added_ms"]["b1_idle100"], ADDED_LIMIT_MS)),
            names[2]: every(lambda x: le(x["added_ms"]["b2_concurrent"], ADDED_LIMIT_MS)),
            names[3]: every(lambda x: le(x["added_ms"]["b3_steady"], ADDED_LIMIT_MS)),
            names[4]: every(diag),
        },
        "pair": nat(d),
        "rows": rows,
        "ranges_ms": {
            "rtt_p99": span([x["rtt_p99_ms"] for x in rows]),
            "steady_rtt_p99": span([x["steady_rtt_p99_ms"] for x in rows]),
            "idle100_p99": span([x["idle100_p99_ms"] for x in rows]),
            "concurrent_run_p99": span([x["concurrent_p99_ms"]["run"] for x in rows]),
            **{
                f"added_{k}": span([x["added_ms"][k] for x in rows])
                for k in ("b1_idle100", "b2_concurrent", "b3_steady", "first")
            },
        },
    }


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] in ("build", "check"):
        path = Path(argv[1])
        d = json.loads(path.read_text())
        fresh = json.loads(json.dumps(score(d)))
        if argv[0] == "build":
            d["scored"] = fresh
            path.write_text(json.dumps(d, indent=1) + "\n")
            print(json.dumps(fresh["claims"]))
            return 0
        if d.get("scored") != fresh:
            print(f"{path}: scored differs from a fresh score", file=sys.stderr)
            return 1
        print(f"{path}: matches; claims {json.dumps(fresh['claims'])}")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
