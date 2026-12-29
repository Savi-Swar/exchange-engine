#!/usr/bin/env python3
"""Score the third tick-to-trade prediction (bench/predictions/2026-12-29-itch-t2t-3.md).

  itch_t2t_score_3.py build OUT.json COMMIT LOG [LOG [LOG]]   every dispatch's offload log,
                                                             in dispatch order
  itch_t2t_score_3.py check RESULT.json                      recompute and compare

A copy of scripts/itch_t2t_score_2.py (frozen with the second prediction, whose record it
still checks) with this prediction's changes:

- the ring arm is `ring_send`, a changed ring arm (the send moved to a third thread): the
  strategy thread decides and encodes, then hands the order's bytes through a second ring
  to a send thread on the strategy core's SMT sibling. `config.ring_arm` must be
  `ring_send` and the pooled figures are keyed `ring_send`;
- placement: exactly 2 physical cores x 2 SMT threads (4 CPUs); handler and strategy on
  different cores, the sender on the handler core's sibling, the send thread on the
  strategy core's sibling (`placement.send`, `send_ok`), all pinned. Anything else voids;
- whole counts also for `send_queue` (stamp 5b minus 5) and `feed_wait` (stamp 1 minus the
  sender's stamp before it sent the packet) in both arms;
- claims 1, 2 and 4 unchanged (the controls); claim 3 is claim 3's band applied to the
  changed arm (key `3_ring_send_over_inline`), never prediction 2's claim 3, and holds
  largely by construction (stamp 5 now precedes the second ring); claims 5, 6 and 7 are
  new (see the prediction). The primary verdict is `primary_held`: claims 5 and 6 both
  held, each in each order group;
- the scored block adds `threads`: per-thread involuntary and voluntary switch totals over
  the A/A and scored passes, per arm (recorded, not claimed).

Attempts: at most 3 new dispatches, counting every outcome; an offload exit 75 is not a
dispatch. Every log must name the COMMIT argument on its first line; rc other than 0 (or
no rc line) voids. A log with no MODEL line and no result is `no_model_line`. One run id
may appear only once.

Written before any dispatch of this prediction; frozen once pushed.

Every figure is from loopback UDP on a GitHub-hosted VM through the kernel socket path,
at the scheduled rate (one packet every 20 us) plus the short catch-up bursts of stalls up
to 1 ms. "In-process" means the handler and strategy cost (stamps 1 to 5 of itch/t2t.h).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

# ---------------------------------------------------------------- pre-registered constants

# The first prediction's three models, the EPYC 7763, and the EPYC 9V74 (the model the
# synthetic dry run of the re-anchoring build, 51667043697, landed on, lossless).
MODELS = (
    "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
    "AMD EPYC 9V45 96-Core Processor",
    "Intel(R) Xeon(R) 6975P-C",
    "AMD EPYC 7763 64-Core Processor",
    "AMD EPYC 9V74 80-Core Processor",
)
MAX_ATTEMPTS = 3
INPUT_NAME = "20191230.BX_ITCH_50.gz"
INPUT_BYTES = 390_561_039
INPUT_SHA256 = "b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f"
INPUT_MESSAGES = 29_156_757
INPUT_PACKETS = 623_271  # at payload 1400 (itch_t2t --count on the Mac copy)
ORDERS_PER_PASS = 211_221  # the strategy's orders over the whole day (--count)
ROUNDS, GAP_US, PAYLOAD = 6, 20, 1400
TSC_RESIDUAL_MAX = 0.002  # 0.2% between calibration windows
AA_BAND = (0.8, 1.25)  # A/A: second inline pass p50 / first, start_to_encoded
LATE_MAX_FRACTION = 0.01  # packets sent over one gap late, per scored pass
WARMUP_LOSS_MAX = 6  # packets the warm-up may lose (0.001% of 623,271) and still not void
REANCHOR_GAPS = 50  # itch/t2t.h kReanchorGaps: a stall of more than 50 gaps re-anchors
REANCHORS_MAX = 10  # per A/A or scored pass
HELD_MAX = 623  # packets re-timed per A/A or scored pass: 0.1% of 623,271, rounded down
SENDER_KEYS = ("reanchors", "reanchor_ns", "reanchor_max_ns", "reanchor_held", "late_under")
# Addendum 2 (2026-12-24): every pooled count must be whole, 6 passes per arm per group
# (this replaces the first push's "at least 100,000 orders" guard).
PASSES_PER_ARM_PER_GROUP = ROUNDS  # ROUNDS / 2 rounds per group x 2 passes of each arm
ORDER_SAMPLES = PASSES_PER_ARM_PER_GROUP * ORDERS_PER_PASS  # 1,267,326
MESSAGE_SAMPLES = PASSES_PER_ARM_PER_GROUP * INPUT_MESSAGES  # 174,940,542
COUNTED = ("start_to_encoded", "send", "wire", "send_queue", "feed_wait")
RING = "ring_send"  # the changed ring arm
ARMS = ("inline", RING)
CPUS = 4  # 2 physical cores x 2 SMT threads
# Claim 5: the ring_send arm's send-queue wait p99 (ns), the backlog moved, not removed.
# 20 us to 300 us since the prediction's 2026-12-29 addendum (was 5 ms; narrowed before the
# pin on Control's ruling). The recorder's p99 is an exact nearest rank in whole ns.
SEND_QUEUE_P99_BAND = (20_000, 300_000)
# Claim 7: the inline feed wait's p99 is at least this share of the inline loopback p99.
FEED_SHARE_MIN = 0.6
# The primary verdict: claims 5 and 6 together, each in each order group. Claim 3 (claim
# 3's band on the changed arm) holds largely by construction and is never the primary.
PRIMARY = ("5_send_backlog_moved", "6_end_to_end_no_worse")
THREADS = ("receiver", "strategy", "send", "sender", "order_rx")
# The send thread's spin-then-park counts (ParkGate in src/itch/t2t.h): every park attempt
# is cleared once, by the send thread (cancels) or the strategy (wakes), and it waits at
# most once per wake. A pass whose counts do not balance is void (a broken handshake).
PARK = ("send_park_attempts", "send_park_cancels", "send_parks", "send_wakes")

GROUPS = ("inline_first", "ring_first")


def _p(d: dict, *path):
    for k in path:
        d = d[k]
    return d


# ---------------------------------------------------------------- void checks


def model_ok(res: dict) -> bool:
    return res["host"]["cpu_model"] in MODELS


def siblings(res: dict, cpu: int) -> set[int]:
    """CPUs sharing `cpu`'s physical core, from the recorded thread_siblings_list."""
    text = res["host"]["thread_siblings"][cpu]
    out: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-")
            out.update(range(int(a), int(b) + 1))
        else:
            out.add(int(part))
    return out


def void_reasons(res: dict, sha256: str | None, size: int | None) -> list[str]:
    """Every reason the run cannot be scored (empty: it can). The model is checked apart."""
    why = []
    if sha256 != INPUT_SHA256 or size != INPUT_BYTES:
        why.append("input sha256 or size differs from the Mac copy")
    inp = res["input"]
    if (inp["name"], inp["messages"], inp["packets"]) != (
        INPUT_NAME,
        INPUT_MESSAGES,
        INPUT_PACKETS,
    ):
        why.append("not the whole BX day at payload 1400")
    cfg = res["config"]
    if (cfg["rounds"], cfg["gap_us"], cfg["payload"]) != (ROUNDS, GAP_US, PAYLOAD):
        why.append("config differs from the prediction")
    if cfg.get("reanchor_gaps") != REANCHOR_GAPS:
        why.append("re-anchor threshold missing or not 50 gaps")
    if cfg.get("drop_warmup") != 0:
        why.append("drop_warmup (a test-only flag) missing or not 0")
    if cfg.get("ring_arm") != RING:
        why.append("ring arm missing or not ring_send")
    if res.get("blind") or not res.get("complete") or "aa" not in res or "pooled" not in res:
        why.append("blind or incomplete")
        return why  # a blind or cut-short file lacks the figures the checks below read
    h = res["host"]
    if not (h["constant_tsc"] and h["nonstop_tsc"]):
        why.append("no invariant TSC (constant_tsc and nonstop_tsc)")
    t = res["tsc"]
    if t["source"] != "rdtsc" or not (t["residual"] <= TSC_RESIDUAL_MAX):  # NaN fails
        why.append("counter not rdtsc, or calibration residual over 0.2%")
    pl = res["placement"]
    if not two_by_two(res):
        why.append("not 2 physical cores x 2 SMT threads")
    if not (pl["ok"] and pl["pinned"] and pl.get("send_ok") is True):
        why.append("threads not placed and pinned")
    else:
        hs = siblings(res, pl["handler"])
        ss = siblings(res, pl["strategy"])
        if pl["strategy"] in hs:
            why.append("handler and strategy share a physical core")
        if pl["sender"] not in hs or pl["sender"] == pl["handler"]:
            why.append("sender not on the handler core's SMT sibling")
        if pl.get("send") not in ss or pl.get("send") == pl["strategy"]:
            why.append("send thread not on the strategy core's SMT sibling")
    passes = res["passes"]
    if len(passes) != 3 + 4 * ROUNDS:
        why.append("wrong number of passes")
    if [p["round"] for p in passes].count(-2) != 1 or passes[0]["round"] != -2:
        why.append("not exactly one warm-up pass, first")
    for p in passes:
        tag = f"{p['arm']} round {p['round']}"
        if any(k not in p for k in SENDER_KEYS):
            why.append(f"{tag}: no re-anchor fields")
            continue
        if any(f"{t}_{k}" not in p for t in THREADS for k in ("nvcsw", "nivcsw")):
            why.append(f"{tag}: no per-thread switch counts")
            continue
        if any(k not in p for k in PARK):
            why.append(f"{tag}: no park counts")
            continue
        attempts, cancels, parks, wakes = (p[k] for k in PARK)
        if attempts != cancels + wakes or parks > wakes:
            why.append(f"{tag}: park counts do not balance")
        if p["arm"] not in (ARMS if p["round"] >= 0 else ("inline",)):
            why.append(f"{tag}: not an arm of this prediction")
        warm = p["round"] == -2
        if p["packets_sent"] != INPUT_PACKETS:
            why.append(f"{tag}: not every packet sent")
        lost = INPUT_PACKETS - p["packets_received"]
        if warm and 0 <= lost <= WARMUP_LOSS_MAX:
            pass  # a warm-up loss within the bound is recorded (sender block), not void
        elif warm:
            why.append(f"{tag}: warm-up lost more than {WARMUP_LOSS_MAX} packets")
        elif (
            p["gaps"]
            or p["packets_received"] != INPUT_PACKETS
            or p["messages"] != INPUT_MESSAGES
            or p["unknown_refs"]
        ):
            why.append(f"{tag}: packets lost or the book diverged")
        if not warm and (p["orders"] != ORDERS_PER_PASS or p["orders_back"] != p["orders"]):
            why.append(f"{tag}: orders sent or received back differ from the day's count")
        if warm and p["orders_back"] != p["orders"]:
            why.append(f"{tag}: orders sent and received back differ")
        if not warm and p["reanchors"] > REANCHORS_MAX:
            why.append(f"{tag}: more than {REANCHORS_MAX} re-anchors")
        if not warm and p["reanchor_held"] > HELD_MAX:
            why.append(f"{tag}: more than {HELD_MAX} packets re-timed")
        if p["pins_failed"] or p["growths"]:
            why.append(f"{tag}: a pin failed or a pool grew")
        if p["round"] >= 0 and p["late_packets"] > LATE_MAX_FRACTION * INPUT_PACKETS:
            why.append(f"{tag}: more than 1% of packets sent late")
    aa = aa_ratio(res)
    if aa is None or not (AA_BAND[0] <= aa <= AA_BAND[1]):
        why.append("A/A ratio outside 0.8 to 1.25")
    for g in GROUPS:
        for arm in ARMS:
            for k in COUNTED:
                try:
                    n = _p(res, "pooled", g, arm, k, "count")
                except (KeyError, TypeError):
                    n = None  # an older result (no ring_send arm, no new fields): void
                if n != ORDER_SAMPLES:
                    why.append(f"{g} {arm} {k}: not {ORDER_SAMPLES:,} samples")
        if _p(res, "pooled", g, "per_message_inline", "count") != MESSAGE_SAMPLES:
            why.append(f"{g} per_message_inline: not {MESSAGE_SAMPLES:,} samples")
    return why


def two_by_two(res: dict) -> bool:
    """4 online CPUs forming exactly 2 physical cores of 2 SMT threads each."""
    h = res["host"]
    if h.get("nproc") != CPUS or len(h["thread_siblings"]) != CPUS:
        return False
    cores = {frozenset(siblings(res, c)) for c in range(CPUS)}
    return (
        len(cores) == 2
        and all(len(c) == 2 for c in cores)
        and set().union(*cores) == set(range(CPUS))
    )


def aa_ratio(res: dict) -> float | None:
    a = _p(res, "aa", "first", "start_to_encoded", "p50")
    b = _p(res, "aa", "second", "start_to_encoded", "p50")
    return b / a if a else None


# ---------------------------------------------------------------- claims


def _ratio(a, b):
    return a / b if b else None


def figures(res: dict, g: str) -> dict:
    pg = res["pooled"][g]
    i, r = pg["inline"], pg[RING]
    return {
        "per_message_p50": pg["per_message_inline"]["p50"],
        "per_message_p99": pg["per_message_inline"]["p99"],
        "inline_p50": i["start_to_encoded"]["p50"],
        "inline_p99": i["start_to_encoded"]["p99"],
        "ring_send_p50": r["start_to_encoded"]["p50"],
        "ring_send_p99": r["start_to_encoded"]["p99"],
        "ratio_p50": _ratio(r["start_to_encoded"]["p50"], i["start_to_encoded"]["p50"]),
        "ratio_p99": _ratio(r["start_to_encoded"]["p99"], i["start_to_encoded"]["p99"]),
        "send_p50": i["send"]["p50"],
        "wire_p50": i["wire"]["p50"],
        "inline_wire_p99": i["wire"]["p99"],
        "inline_feed_wait_p99": i["feed_wait"]["p99"],
        "ring_send_wire_p99": r["wire"]["p99"],
        "ring_send_send_queue_p50": r["send_queue"]["p50"],
        "ring_send_send_queue_p99": r["send_queue"]["p99"],
        "ring_send_send_p50": r["send"]["p50"],
        "ring_send_book_to_decision_p99": r["book_to_decision"]["p99"],
        "ring_send_feed_wait_p99": r["feed_wait"]["p99"],
    }


def held_in_group(f: dict) -> dict:
    rp50, rp99 = f["ratio_p50"], f["ratio_p99"]
    return {
        "1_per_message_handler_cost": 20 <= f["per_message_p50"] <= 250
        and f["per_message_p99"] <= 2_000,
        "2_inline_start_to_encoded": 40 <= f["inline_p50"] <= 600 and f["inline_p99"] <= 5_000,
        "3_ring_send_over_inline": rp50 is not None
        and rp99 is not None
        and 1.5 <= rp50 <= 20
        and 1.0 <= rp99 <= 30,
        "4_kernel_context": 500 <= f["send_p50"] <= 20_000
        and 3_000 <= f["wire_p50"] <= 200_000
        and f["inline_p50"] < 0.2 * f["wire_p50"],
        "5_send_backlog_moved": SEND_QUEUE_P99_BAND[0]
        <= f["ring_send_send_queue_p99"]
        <= SEND_QUEUE_P99_BAND[1],
        "6_end_to_end_no_worse": f["ring_send_wire_p99"] <= f["inline_wire_p99"],
        "7_inline_tail_in_the_feed": f["inline_feed_wait_p99"]
        >= FEED_SHARE_MIN * f["inline_wire_p99"],
    }


def threads(res: dict) -> dict:
    """Per-thread switch totals over the A/A and scored passes, per arm (recorded only)."""
    out = {}
    for arm in ARMS:
        ps = [p for p in res["passes"] if p["round"] >= -1 and p["arm"] == arm]
        out[arm] = {
            f"{t}_{k}": sum(p[f"{t}_{k}"] for p in ps) for t in THREADS for k in ("nvcsw", "nivcsw")
        }
        for k in PARK:
            out[arm][k] = sum(p[k] for p in ps)
        out[arm]["passes"] = len(ps)
    return out


def sender(res: dict) -> dict:
    """The warm-up's loss and the sender's re-anchors, for the README line."""
    ps = res["passes"]
    w = ps[0]
    rest = [p for p in ps if p["round"] >= -1]
    return {
        "warmup": {
            "packets_lost": INPUT_PACKETS - w["packets_received"],
            "late_packets": w["late_packets"],
            **{k: w[k] for k in SENDER_KEYS},
        },
        "aa_and_scored": {
            "passes": len(rest),
            "reanchors": sum(p["reanchors"] for p in rest),
            "reanchor_ns": sum(p["reanchor_ns"] for p in rest),
            "reanchor_max_ns": max(p["reanchor_max_ns"] for p in rest),
            "reanchor_held": sum(p["reanchor_held"] for p in rest),
            "reanchor_held_max_pass": max(p["reanchor_held"] for p in rest),
            "late_under": sum(p["late_under"] for p in rest),
            "late_packets_max_pass": max(p["late_packets"] for p in rest),
        },
    }


def score(res: dict, sha256: str | None, size: int | None) -> dict:
    if not model_ok(res):
        return {"status": "wrong_model", "cpu_model": res["host"]["cpu_model"]}
    why = void_reasons(res, sha256, size)
    if why:
        return {"status": "void", "why": why}
    figs = {g: figures(res, g) for g in GROUPS}
    per = {g: held_in_group(figs[g]) for g in GROUPS}
    held = {k: all(per[g][k] for g in GROUPS) for k in per[GROUPS[0]]}
    rounded = {
        g: {k: None if v is None else round(v, 3) for k, v in figs[g].items()} for g in GROUPS
    }
    return {
        "status": "scored",
        "aa_ratio": round(aa_ratio(res), 3),
        "figures": rounded,
        "held_by_group": per,
        "held": held,
        "held_count": sum(held.values()),
        "primary": list(PRIMARY),
        "primary_held": all(held[k] for k in PRIMARY),
        "sender": sender(res),
        "threads": threads(res),
    }


# ---------------------------------------------------------------- log handling


def parse_log(text: str) -> tuple[dict | None, str | None, int | None, str | None]:
    """(result JSON or None, sha256, bytes, MODEL line) from one offload log."""
    j = re.search(r"==T2T_JSON_BEGIN\n(.*?)\n==T2T_JSON_END", text, re.S)
    sha = re.search(r"^SHA256: ([0-9a-f]{64})$", text, re.M)
    size = re.search(r"^BYTES: (\d+)$", text, re.M)
    model = re.search(r"^MODEL: (.+)$", text, re.M)
    res = None
    if j:
        try:
            res = json.loads(j.group(1))
        except json.JSONDecodeError:
            res = None
    return (
        res,
        sha.group(1) if sha else None,
        int(size.group(1)) if size else None,
        model.group(1).strip() if model else None,
    )


def parse_offload(text: str) -> tuple[str | None, int | None]:
    """(commit from offload's first line, rc from its `--- rc=` line)."""
    c = re.match(r"repo \S+ commit ([0-9a-f]{40})$", text.split("\n", 1)[0])
    rc = re.search(r"^--- rc=(-?\d+)\b", text, re.M)
    return (c.group(1) if c else None, int(rc.group(1)) if rc else None)


def attempt(run: str, text: str) -> dict:
    """One dispatch: its commit, rc, model, score, and the aggregates it produced."""
    res, sha, size, model = parse_log(text)
    commit, rc = parse_offload(text)
    a = {
        "run": run,
        "commit": commit,
        "rc": rc,
        "cpu_model": res["host"]["cpu_model"] if res is not None else model,
        "input_check": {"sha256": sha, "bytes": size},
        "result": res,
    }
    a["scored"] = rescore(a)
    return a


def rescore(a: dict) -> dict:
    if a["result"] is None:
        # The command stopped before a whole result (apt or build failure, a failed size
        # or sha256 check, a crash, the offload timeout).
        if a["cpu_model"] is None:
            return {"status": "no_model_line"}
        if a["cpu_model"] not in MODELS:
            return {"status": "wrong_model", "cpu_model": a["cpu_model"]}
        return {"status": "void", "why": ["no result JSON in the log"]}
    ic = a["input_check"]
    s = score(a["result"], ic["sha256"], ic["bytes"])
    if s["status"] != "wrong_model" and a["rc"] != 0:
        why = [f"offload rc {a['rc']}" if a["rc"] is not None else "no rc line in the log"]
        s = {"status": "void", "why": why + s.get("why", [])}
    return s


def check_logs(attempts: list[dict], commit: str) -> None:
    """Refuse a record that cannot be the dispatches of one commit, each once."""
    runs = [a["run"] for a in attempts]
    if len(set(runs)) != len(runs):
        raise ValueError(f"a run id appears twice: {runs}")
    for a in attempts:
        if a["commit"] != commit:
            raise ValueError(f"run {a['run']}: log commit {a['commit']} is not {commit}")


def outcome(attempts: list[dict]) -> dict:
    """The run's result from its attempts in dispatch order (raises on a broken order)."""
    if len(attempts) > MAX_ATTEMPTS:
        raise ValueError(f"{len(attempts)} attempts: at most {MAX_ATTEMPTS} dispatches")
    for i, a in enumerate(attempts):
        if a["scored"]["status"] == "scored":
            if i != len(attempts) - 1:
                raise ValueError("an attempt follows a scored one: no dispatch after a result")
            return {"status": "scored", "attempt": i + 1, "cpu_model": a["cpu_model"]}
    if len(attempts) == MAX_ATTEMPTS:
        return {"status": "not_measured", "attempt": None, "cpu_model": None}
    return {"status": "redispatch", "attempt": None, "cpu_model": None}


def summary_line(a: dict) -> str:
    s = a["scored"]
    detail = s.get("held") or s.get("why") or ""
    return f"{a['run']} {a['cpu_model']} {s['status']} {s.get('held_count', '')} {detail}"


def main(argv: list[str]) -> int:
    if 4 <= len(argv) <= 3 + MAX_ATTEMPTS and argv[0] == "build":
        out, commit, logs = Path(argv[1]), argv[2], [Path(x) for x in argv[3:]]
        attempts = [attempt(p.parent.parent.name, p.read_text()) for p in logs]
        check_logs(attempts, commit)
        doc = {
            "_doc": "bench/predictions/2026-12-29-itch-t2t-3.md; a changed ring arm (send moved "
            "to a third thread); loopback UDP on a GitHub-hosted VM, kernel socket path, at the "
            "scheduled rate (20 us spacing)",
            "commit": commit,
            "outcome": outcome(attempts),
            "attempts": attempts,
        }
        out.write_text(json.dumps(doc, indent=1) + "\n")
        for a in attempts:
            print(summary_line(a))
        print("outcome:", doc["outcome"])
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        check_logs(d["attempts"], d["commit"])
        same = all(rescore(a) == a["scored"] for a in d["attempts"])
        same = same and outcome(d["attempts"]) == d["outcome"]
        print("scored blocks match" if same else "MISMATCH")
        return 0 if same else 1
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
