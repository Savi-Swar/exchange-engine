#!/usr/bin/env python3
"""Score: the cross-host cell with every connection opened before the start stamp.

bench/predictions/2026-12-25-multihost-connect-first.md

  multihost_connect_score.py build RESULT.json   add `scored` to scripts/multihost_cell.py's
                                                 client result (--rows remote --trace
                                                 --probe-hz --steady-late-ms --diag-blocks)
  multihost_connect_score.py check RESULT.json   recompute `scored`; exit 1 on any difference
  multihost_connect_score.py outcome build|check ATTEMPTS.json   the stopping rule

Forked from scripts/multihost_trace_score.py (bench/predictions/2026-12-24-multihost-
trace.md), whose figures and rules are kept where this prediction keeps them. A result
whose tunnel never came up (`tunnel_error`) is not measured: claims 1 to 5 false, claim 6
void, the NAT pair recorded. It is not a result.

Rows. 6 scored rows (3 blocks x engine and echo, remote) run as on 2026-12-24 with the
connect-first loadgen: loadgen --trace and the concurrent probe, and neither the shard
trace nor the path samplers. 4 diagnostic rows (`diag`, 2 blocks x engine and echo,
after the scored rows) add the shard trace (--order-trace) and the samplers; only claim
6 reads them.

RTT, exact quantiles and the tunnel references are the 2026-12-24 scorer's:
  idle100     100 closed-loop ping-pongs before and after the row, p99 = the largest of
              100, the larger of before and after
  concurrent  the open-loop probe (1,000/s, own TCP connection) during the row, over the
              run (`run`), the steady window (`steady`) and before 2 s (`first`)
The steady window opens at `steady_from_s_effective` (multihost_cell.steady_start): the
first whole second k >= 2 after the first send such that every order sent in second
k - 1 left at most 50 ms after its intended time. A row with no such second has no
steady window, and claim 4 is false for it.

Claims (claims 2 to 6 need claim 1; a figure a row did not record makes its claim false):
  1 sound: the 6 scored rows; rc 0, errors 0, at least 99% of 150,000/s, all 2,000,000
    orders sent; engine rows' 3 shard logs replay identically; the trace's measured
    count equals loadgen's; the concurrent probe covers the run and every probe
    (concurrent, both idle) came back; both 100-ping references; loadgen records
    connect_ns above 0 (the connect-first build; other clients record 0); the trace
    records the steady rule's figures; no scored row carries the shard trace or a
    sampler; the configuration is the prediction's (CONFIG)
  2 B1 (PRIMARY): every scored row, exact RTT p99 minus idle100 p99 <= 5 ms
  3 B2: every scored row, exact RTT p99 minus the concurrent probe's run p99 <= 5 ms
  4 B3: every scored row, steady RTT p99 minus the probe's steady p99 <= 5 ms
  5 the connect fix works: every scored row has
      a. loadgen's max_behind_schedule_ns <= 50 ms;
      b. first-2 s excess (first RTT p99 minus the probe's first p99) <= 5 ms, with at
         least 1,900 probe samples in that window;
      c. sends (warmup included) in every whole second from second 0 within 142,500 to
         157,500 (150,000/s +- 5%)
  6 diagnostic, three-valued: True held, False not held, None void (`claim6`'s reason).
    A spike second is a whole Unix second (client clock) inside a diagnostic row's steady
    window whose order RTT p99 exceeds the probe's p99 over the same second by more than
    10 ms; a second where the probe has fewer than 900 samples is unresolved, not a
    spike, and is listed (`claim6.unresolved`: block, arm, unix_s, probe_count).
    Held: for every spike second u, the shard's residence p99 (recv returned to
    send returned, weighted by requests) is under 1 ms in each of the shard-clock
    seconds u - 1, u and u + 1. Void if no spike second was drawn ("no spike was
    drawn"), if the diagnostic rows are unsound, if the clock offset (with its bound) is
    over 1 s or was not recorded, or if claim 1 is not met. It can never call the target
    met.
Standard library only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-25-multihost-connect-first.md"
ARMS = ("engine", "echo")
BLOCKS = (0, 1, 2)
DIAG_BLOCKS = (0, 1)
SOUND_SHARE = 0.99
ADDED_LIMIT_MS = 5.0
RATE = 150000
MESSAGES = 2_000_000  # every order of the input: a dry or partial row is not sound
BEHIND_LIMIT_MS = 50.0
FIRST_PROBE_MIN = 1900  # of 2,000 sent in the first 2 s; p99 of 2,000 is the 20th largest
SENDS_BAND = (142_500, 157_500)  # 150,000/s +- 5%, 5% = 50 ms of sends
SPIKE_MS = 10.0
PROBE_SECOND_MIN = 900  # of 1,000 a second; p99 of 1,000 is the 10th largest
RESIDENCE_LIMIT_MS = 1.0
CLOCK_LIMIT_NS = 1_000_000_000  # seconds u - 1 .. u + 1 cover an offset up to 1 s
MAX_ATTEMPTS = 4  # the first dispatch and at most 3 redispatches
INPUT_SHA256 = "93e24780d2e5b16c638486df9cba916d1165bd5972a0e0ad4f30d2b389d145e6"
CONFIG = {  # dotted path in the client result -> the prediction's value
    "rate": RATE,
    "warmup": 30000,
    "instrument.rows": "remote",
    "instrument.trace": True,
    "instrument.steady_from_s": 2.0,
    "instrument.probe_hz": 1000,
    "instrument.steady_late_ms": BEHIND_LIMIT_MS,
    "instrument.diag_blocks": len(DIAG_BLOCKS),
    "input": "flow_2m_24sym.bin",  # gen-flow -n 2000000 -k 24 -s 1
    "input_detail.bytes": 96_000_000,
    "input_detail.sha256": INPUT_SHA256,
}
NAMES = ("1_sound", "2_b1_idle100_le_5ms", "3_b2_concurrent_le_5ms", "4_b3_steady_le_5ms",
         "5_connect_fix_works", "6_diagnostic_spikes_outside_the_shard")  # fmt: skip
DIAG_ONLY = ("residence", "residence_error", "path_client", "path_shards")


def ms(ns) -> float | None:
    return None if ns is None else ns / 1e6


def get(d: dict | None, *path):
    for k in path:
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    return d


def minus(x, y):
    return None if None in (x, y) else round(x - y, 6)


def probes_back(r: dict) -> bool:
    pc = r.get("probe_concurrent") or {}
    probes = [pc.get("probe")] + [r.get(k) for k in ("probe_idle_before", "probe_idle_after")]
    return all(
        isinstance(x, dict) and x.get("sent", 0) > 0 and x.get("received") == x.get("sent")
        for x in probes
    )


def common_sound(r: dict) -> bool:
    """The checks a scored row and a diagnostic row share."""
    lg = r.get("loadgen") or {}
    tr = r.get("trace") or {}
    pc = r.get("probe_concurrent") or {}
    rep = r.get("logs_replay_identical")
    return (
        r.get("rc") == 0
        and lg.get("errors") == 0
        and (lg.get("achieved_rate") or 0) >= SOUND_SHARE * RATE
        and lg.get("messages") == MESSAGES
        and (r["arm"] != "engine" or (bool(rep) and len(rep) == 3 and all(rep)))
        and tr.get("histogram_count_agrees") is True
        and pc.get("covers_run") is True
        and probes_back(r)
    )


def sends_in_band(tr: dict) -> bool:
    """Every whole second 0 .. whole_seconds - 1 present and within SENDS_BAND."""
    whole = tr.get("whole_seconds")
    per = {x.get("second"): x.get("sends") for x in tr.get("sends_per_second") or []}
    if not isinstance(whole, int) or whole < 1:
        return False
    return all(
        per.get(k) is not None and SENDS_BAND[0] <= per[k] <= SENDS_BAND[1] for k in range(whole)
    )


def per_row(r: dict) -> dict:
    lg = r.get("loadgen") or {}
    tr = r.get("trace") or {}
    pc = r.get("probe_concurrent") or {}
    tb, ta = r.get("tunnel_before") or {}, r.get("tunnel_after") or {}
    sound = (
        common_sound(r)
        and tb.get("n") == 100
        and ta.get("n") == 100
        and isinstance(lg.get("connect_ns"), int)
        and lg["connect_ns"] > 0
        and "steady_from_s_effective" in tr
        and tr.get("late_limit_ms") == BEHIND_LIMIT_MS
        and not any(k in r for k in DIAG_ONLY)
        and not r.get("diag")
    )
    p99 = ms(get(tr, "rtt", "p99_ns"))
    steady = ms(get(tr, "steady_rtt", "p99_ns"))
    first = ms(get(tr, "first_rtt", "p99_ns"))
    pair = (tb.get("p99_ms"), ta.get("p99_ms"))
    idle100 = None if None in pair else max(pair)
    c_run, c_steady, c_first = (ms(get(pc, w, "p99_ns")) for w in ("run", "steady", "first"))
    sends = [x.get("sends") for x in tr.get("sends_per_second") or []]
    whole = tr.get("whole_seconds")
    full = sends[:whole] if isinstance(whole, int) else []
    return {
        "block": r["block"],
        "arm": r["arm"],
        "sound": sound,
        "achieved_rate": lg.get("achieved_rate"),
        "connect_ms": ms(lg.get("connect_ns")),
        "max_behind_ms": ms(lg.get("max_behind_schedule_ns")),
        "steady_from_s_effective": tr.get("steady_from_s_effective"),
        "rtt_p99_ms": p99,
        "rtt_p99_histogram_ms": ms(get(lg, "rtt", "p99_ns")),
        "steady_rtt_p99_ms": steady,
        "first_rtt_p99_ms": first,
        "idle100_p99_ms": idle100,
        "concurrent_p99_ms": {"run": c_run, "steady": c_steady, "first": c_first},
        "probe_first_count": get(pc, "first", "count"),
        "idle_probe_p99_ms": {
            k: ms(get(r, f"probe_idle_{k}", "rtt", "p99_ns")) for k in ("before", "after")
        },
        "added_ms": {
            "b1_idle100": minus(p99, idle100),
            "b2_concurrent": minus(p99, c_run),
            "b3_steady": minus(steady, c_steady),
            "first": minus(first, c_first),
        },
        "whole_seconds": whole,
        "sends_whole_seconds": [min(full), max(full)] if full and None not in full else None,
        "sends_in_band": sends_in_band(tr),
        "histogram_bucket_agrees": tr.get("histogram_bucket_agrees"),
    }


def le(x, limit) -> bool:
    return x is not None and x <= limit


def connect_fix(x: dict) -> bool:
    return (
        le(x["max_behind_ms"], BEHIND_LIMIT_MS)
        and le(x["added_ms"]["first"], ADDED_LIMIT_MS)
        and (x["probe_first_count"] or 0) >= FIRST_PROBE_MIN
        and x["sends_in_band"]
    )


def diag_sound(r: dict) -> bool:
    res = r.get("residence") or {}
    tr = r.get("trace") or {}
    pc = r.get("probe_concurrent") or {}
    requests = sum((s.get("requests") or 0) for s in res.get("per_shard") or [])
    return (
        common_sound(r)
        and res.get("shards") == 3
        and res.get("dropped") == 0
        and requests == MESSAGES
        and isinstance(res.get("per_second"), list)
        and "steady_from_s_effective" in tr
        and isinstance(tr.get("per_unix_second"), list)
        and isinstance(pc.get("per_unix_second"), list)
        and isinstance(tr.get("t0_unix_ns"), int)
        and isinstance(tr.get("last_send_unix_ns"), int)
    )


def spikes_of(r: dict) -> tuple[list[dict], int, list[dict]]:
    """(spike seconds with their residence window, steady seconds, unresolved seconds:
    block, arm, unix_s and the probe's sample count there, None with no record)."""
    tr, pc = r["trace"], r["probe_concurrent"]
    k = tr.get("steady_from_s_effective")
    if k is None:
        return [], 0, []
    lo = tr["t0_unix_ns"] + k * 1_000_000_000
    hi = tr["last_send_unix_ns"]
    orders = {x["unix_s"]: x for x in tr["per_unix_second"]}
    probe = {x["unix_s"]: x for x in pc["per_unix_second"]}
    res = {x.get("unix_s"): x for x in r["residence"]["per_second"]}
    out, steady, unresolved = [], 0, []
    for u in sorted(orders):
        if u * 1_000_000_000 < lo or (u + 1) * 1_000_000_000 > hi:
            continue  # only whole seconds inside the steady window
        steady += 1
        p = probe.get(u)
        if p is None or (p.get("count") or 0) < PROBE_SECOND_MIN or p.get("p99_ns") is None:
            unresolved.append({
                "block": r["block"],
                "arm": r["arm"],
                "unix_s": u,
                "probe_count": p.get("count") if p is not None else None,
            })  # fmt: skip
            continue
        over = minus(ms(orders[u].get("p99_ns")), ms(p["p99_ns"]))
        if over is None or over <= SPIKE_MS:
            continue
        window = [ms(get(res.get(v), "p99_ns")) for v in (u - 1, u, u + 1)]
        out.append({
            "block": r["block"],
            "arm": r["arm"],
            "unix_s": u,
            "order_p99_ms": ms(orders[u].get("p99_ns")),
            "probe_p99_ms": ms(p["p99_ns"]),
            "over_ms": over,
            "residence_p99_ms": window,
            "outside": all(w is not None and w < RESIDENCE_LIMIT_MS for w in window),
        })  # fmt: skip
    return out, steady, unresolved


def clock_bound_ns(d: dict) -> int | None:
    co = d.get("clock_offset") or {}
    vals = []
    for k in ("before", "after"):
        x = co.get(k) or {}
        if not isinstance(x.get("offset_ns"), int) or not isinstance(x.get("bound_ns"), int):
            return None
        vals.append(abs(x["offset_ns"]) + x["bound_ns"])
    return max(vals)


def claim6(d: dict, sound: bool) -> dict:
    """{"value": True | False | None, "reason": ..., spikes and counts}."""
    diag = [r for r in d.get("rows") or [] if r.get("diag")]
    cell = {(r.get("block"), r.get("arm")): r for r in diag}
    out: dict = {"spikes": [], "steady_seconds": 0, "unresolved_seconds": 0, "unresolved": []}
    bound = clock_bound_ns(d)
    out["clock_bound_ms"] = ms(bound)
    rows_ok = len(cell) == len(diag) == len(DIAG_BLOCKS) * len(ARMS) and set(cell) == {
        (b, a) for b in DIAG_BLOCKS for a in ARMS
    }  # a diagnostic row that is not remote already fails claim 1
    if not sound:
        return {**out, "value": None, "reason": "void: claim 1 not met"}
    if not rows_ok or not all(diag_sound(r) for r in diag):
        return {**out, "value": None, "reason": "void: diagnostic rows unsound"}
    if bound is None or bound > CLOCK_LIMIT_NS:
        return {
            **out,
            "value": None,
            "reason": "void: clock offset over 1 s or not recorded",
        }
    for b in DIAG_BLOCKS:
        for a in ARMS:
            s, n, un = spikes_of(cell[(b, a)])
            out["spikes"] += s
            out["steady_seconds"] += n
            out["unresolved"] += un
            out["unresolved_seconds"] += len(un)
    out["residence_p99_ms"] = {
        f"{b}-{a}": ms(get(cell[(b, a)], "residence", "residence", "p99_ns"))
        for b in DIAG_BLOCKS
        for a in ARMS
    }
    if not out["spikes"]:
        return {**out, "value": None, "reason": "void: no spike was drawn"}
    held = all(x["outside"] for x in out["spikes"])
    return {**out, "value": held, "reason": "held" if held else "not held"}


def nat(d: dict) -> dict:
    t = d.get("tunnel") or {}
    return {
        "nat": t.get("nat"),
        "client": {k: get(d, "client_machine", k) for k in ("cloud", "region", "cpu_model")},
        "shards": {k: get(d, "shard_machine", k) for k in ("cloud", "region", "cpu_model")},
    }


def config_mismatch(d: dict) -> list[str]:
    """The CONFIG keys whose recorded value is not the prediction's (absent counts)."""
    return [k for k, v in CONFIG.items() if get(d, *k.split(".")) != v]


def score(d: dict) -> dict:
    if d.get("role") != "client":
        raise SystemExit(f"not a client result (role {d.get('role')!r}): refused")
    if d.get("tunnel_error"):
        return {
            "prediction": PREDICTION,
            "measured": False,
            "reason": d["tunnel_error"],
            "claims": {**dict.fromkeys(NAMES[:5], False), NAMES[5]: None},
            "pair": nat(d),
        }
    if not d.get("rows"):
        raise SystemExit("a client result with no rows and no tunnel_error: refused")
    mismatch = config_mismatch(d)
    scored = [r for r in d["rows"] if not r.get("diag")]
    rows = [per_row(r) for r in scored if r.get("where") == "remote"]
    cell = {(x["block"], x["arm"]): x for x in rows}
    full = len(cell) == len(rows) == len(BLOCKS) * len(ARMS) and set(cell) == {
        (b, a) for b in BLOCKS for a in ARMS
    }
    sound = (
        full
        and not mismatch
        and all(x["sound"] for x in rows)
        and not any(r.get("where") != "remote" for r in d["rows"])
    )

    def every(f) -> bool:
        return sound and all(f(x) for x in rows)

    def span(xs):
        xs = [x for x in xs if x is not None]
        return [round(min(xs), 3), round(max(xs), 3)] if xs else None

    c6 = claim6(d, sound)
    return {
        "prediction": PREDICTION,
        "measured": True,
        "claims": {
            NAMES[0]: sound,
            NAMES[1]: every(lambda x: le(x["added_ms"]["b1_idle100"], ADDED_LIMIT_MS)),
            NAMES[2]: every(lambda x: le(x["added_ms"]["b2_concurrent"], ADDED_LIMIT_MS)),
            NAMES[3]: every(lambda x: le(x["added_ms"]["b3_steady"], ADDED_LIMIT_MS)),
            NAMES[4]: every(connect_fix),
            NAMES[5]: c6["value"],
        },
        "claim6": c6,
        "config_mismatch": mismatch,
        "pair": nat(d),
        "rows": rows,
        "ranges_ms": {
            "rtt_p99": span([x["rtt_p99_ms"] for x in rows]),
            "steady_rtt_p99": span([x["steady_rtt_p99_ms"] for x in rows]),
            "idle100_p99": span([x["idle100_p99_ms"] for x in rows]),
            "concurrent_run_p99": span([x["concurrent_p99_ms"]["run"] for x in rows]),
            "max_behind": span([x["max_behind_ms"] for x in rows]),
            "connect": span([x["connect_ms"] for x in rows]),
            **{
                f"added_{k}": span([x["added_ms"][k] for x in rows])
                for k in ("b1_idle100", "b2_concurrent", "b3_steady", "first")
            },
        },
    }


def outcome(lst: dict, base: Path) -> dict:
    """The stopping rule over every dispatched multihost.yml attempt, in order, as in
    scripts/multihost_trace_score.py: each attempt has `run_id` and exactly one of
    `result` (the client job's result file, relative to `base`), `no_tunnel_report` or
    `tunnel_up_no_result` (both by hand, with the reason). A run with no tunnel is not
    a result; the first tunnel-up attempt is the scored run and nothing may follow it;
    a tunnel-up run with no result file is scored with claims 1 to 5 false and claim 6
    void. At most MAX_ATTEMPTS; none tunnel-up in MAX_ATTEMPTS is "not measured: rig
    unavailable"."""
    att = lst.get("attempts") or []
    if not att or len(att) > MAX_ATTEMPTS:
        raise SystemExit(f"{len(att)} attempts: want 1 to {MAX_ATTEMPTS}")
    ids = [int(a["run_id"]) for a in att]
    if ids != sorted(set(ids)):
        raise SystemExit(f"attempts not in dispatch order: {ids}")
    rec, scored = [], None
    for a in att:
        kinds = [k for k in ("result", "no_tunnel_report", "tunnel_up_no_result") if k in a]
        if len(kinds) != 1:
            raise SystemExit(f"attempt {a['run_id']}: want exactly one of result, "
                             f"no_tunnel_report, tunnel_up_no_result")  # fmt: skip
        if scored is not None:
            raise SystemExit(f"attempt {a['run_id']} follows the scored run {scored['run_id']}")
        k = kinds[0]
        if k == "result":
            d = json.loads((base / a["result"]).read_text())
            if str(d.get("run_id")) != str(a["run_id"]):
                raise SystemExit(f"{a['result']}: run_id {d.get('run_id')} is not {a['run_id']}")
            s = score(d)
            rec.append({"run_id": a["run_id"], "kind": "result", "measured": s["measured"],
                        "pair": s["pair"]})  # fmt: skip
            if s["measured"]:
                scored = {"run_id": a["run_id"], "claims": s["claims"]}
        elif k == "no_tunnel_report":
            rec.append({"run_id": a["run_id"], "kind": k, "reason": a[k]})
        else:
            rec.append({"run_id": a["run_id"], "kind": k, "reason": a[k]})
            scored = {"run_id": a["run_id"],
                      "claims": {**dict.fromkeys(NAMES[:5], False), NAMES[5]: None}}  # fmt: skip
    if scored is not None:
        verdict = "scored"
    elif len(att) == MAX_ATTEMPTS:
        verdict = "not measured: rig unavailable"
    else:
        verdict = f"incomplete: {len(att)} of {MAX_ATTEMPTS} attempts, no tunnel yet"
    return {
        "prediction": PREDICTION,
        "verdict": verdict,
        "scored": scored,
        "attempts": rec,
    }


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[0] == "outcome" and argv[1] in ("build", "check"):
        path = Path(argv[2])
        lst = json.loads(path.read_text())
        fresh = json.loads(json.dumps(outcome(lst, path.parent)))
        if argv[1] == "build":
            lst["outcome"] = fresh
            path.write_text(json.dumps(lst, indent=1) + "\n")
            print(fresh["verdict"])
            return 0
        if lst.get("outcome") != fresh:
            print(f"{path}: outcome differs from a fresh one", file=sys.stderr)
            return 1
        print(f"{path}: matches; {fresh['verdict']}")
        return 0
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
