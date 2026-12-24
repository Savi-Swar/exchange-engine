#!/usr/bin/env python3
"""Score the tick-to-trade run (bench/predictions/2026-12-24-itch-t2t.md).

  itch_t2t_score.py build OUT.json COMMIT LOG [LOG [LOG]]   every dispatch's offload log,
                                                           in dispatch order
  itch_t2t_score.py check RESULT.json                      recompute and compare

The offload log prints `MODEL: <cpu>`, `SHA256: <hex>` and `BYTES: <n>` for the
downloaded file, then itch_t2t's result JSON between ==T2T_JSON_BEGIN and
==T2T_JSON_END. score() reads only that JSON and the SHA256 and BYTES lines.

Attempts (the prediction's addendum of 2026-12-24): the scored command gets at most 3
dispatches, counting every outcome (a model outside the set, any void); an offload
exit 75 is not a dispatch and has no log here. The first attempt that scores is the
result and must be the last log given; with 3 attempts and none scored the result is
"not measured". Every attempt's model, status and reasons are recorded.

Each log must name the COMMIT argument on its first line (`repo ... commit <sha>`); its
`--- rc=N` line is read, and rc other than 0 (or no rc line) voids the attempt. A log
with no MODEL line and no result is `no_model_line`. One run id may appear only once.

Written before the scored run; frozen once pushed, except what the two addenda of
2026-12-24 amend (model set, attempt record, sample counts, commit, rc, run ids),
all before any run on the real day.

Every figure is from loopback UDP on a GitHub-hosted VM through the kernel socket path.
"In-process" means the handler and strategy cost (stamps 1 to 5 of itch/t2t.h); the send
call and the loopback figure are kernel context, not exchange-grade wire-to-wire.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

# ---------------------------------------------------------------- pre-registered constants

# The three models the dry runs landed on (addendum of 2026-12-24: any of them scores).
MODELS = (
    "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
    "AMD EPYC 9V45 96-Core Processor",
    "Intel(R) Xeon(R) 6975P-C",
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
# Addendum 2 (2026-12-24): every pooled count must be whole, 6 passes per arm per group
# (this replaces the first push's "at least 100,000 orders" guard).
PASSES_PER_ARM_PER_GROUP = ROUNDS  # ROUNDS / 2 rounds per group x 2 passes of each arm
ORDER_SAMPLES = PASSES_PER_ARM_PER_GROUP * ORDERS_PER_PASS  # 1,267,326
MESSAGE_SAMPLES = PASSES_PER_ARM_PER_GROUP * INPUT_MESSAGES  # 174,940,542
COUNTED = ("start_to_encoded", "send", "wire")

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
    if not (pl["ok"] and pl["pinned"]):
        why.append("threads not placed and pinned")
    else:
        hs = siblings(res, pl["handler"])
        if pl["strategy"] in hs:
            why.append("handler and strategy share a physical core")
        if pl["sender"] not in hs or pl["sender"] == pl["handler"]:
            why.append("sender not on the handler core's SMT sibling")
    passes = res["passes"]
    if len(passes) != 3 + 4 * ROUNDS:
        why.append("wrong number of passes")
    for p in passes:
        tag = f"{p['arm']} round {p['round']}"
        if (
            p["gaps"]
            or p["packets_received"] != INPUT_PACKETS
            or p["packets_sent"] != INPUT_PACKETS
            or p["messages"] != INPUT_MESSAGES
            or p["unknown_refs"]
        ):
            why.append(f"{tag}: packets lost or the book diverged")
        if p["orders"] != ORDERS_PER_PASS or p["orders_back"] != p["orders"]:
            why.append(f"{tag}: orders sent or received back differ from the day's count")
        if p["pins_failed"] or p["growths"]:
            why.append(f"{tag}: a pin failed or a pool grew")
        if p["round"] >= 0 and p["late_packets"] > LATE_MAX_FRACTION * INPUT_PACKETS:
            why.append(f"{tag}: more than 1% of packets sent late")
    aa = aa_ratio(res)
    if aa is None or not (AA_BAND[0] <= aa <= AA_BAND[1]):
        why.append("A/A ratio outside 0.8 to 1.25")
    for g in GROUPS:
        for arm in ("inline", "ring"):
            for k in COUNTED:
                if _p(res, "pooled", g, arm, k, "count") != ORDER_SAMPLES:
                    why.append(f"{g} {arm} {k}: not {ORDER_SAMPLES:,} samples")
        if _p(res, "pooled", g, "per_message_inline", "count") != MESSAGE_SAMPLES:
            why.append(f"{g} per_message_inline: not {MESSAGE_SAMPLES:,} samples")
    return why


def aa_ratio(res: dict) -> float | None:
    a = _p(res, "aa", "first", "start_to_encoded", "p50")
    b = _p(res, "aa", "second", "start_to_encoded", "p50")
    return b / a if a else None


# ---------------------------------------------------------------- claims


def figures(res: dict, g: str) -> dict:
    pg = res["pooled"][g]
    i, r = pg["inline"], pg["ring"]
    return {
        "per_message_p50": pg["per_message_inline"]["p50"],
        "per_message_p99": pg["per_message_inline"]["p99"],
        "inline_p50": i["start_to_encoded"]["p50"],
        "inline_p99": i["start_to_encoded"]["p99"],
        "ring_p50": r["start_to_encoded"]["p50"],
        "ring_p99": r["start_to_encoded"]["p99"],
        "ratio_p50": r["start_to_encoded"]["p50"] / i["start_to_encoded"]["p50"]
        if i["start_to_encoded"]["p50"]
        else None,
        "ratio_p99": r["start_to_encoded"]["p99"] / i["start_to_encoded"]["p99"]
        if i["start_to_encoded"]["p99"]
        else None,
        "send_p50": i["send"]["p50"],
        "wire_p50": i["wire"]["p50"],
    }


def held_in_group(f: dict) -> dict:
    rp50, rp99 = f["ratio_p50"], f["ratio_p99"]
    return {
        "1_per_message_handler_cost": 20 <= f["per_message_p50"] <= 250
        and f["per_message_p99"] <= 2_000,
        "2_inline_start_to_encoded": 40 <= f["inline_p50"] <= 600 and f["inline_p99"] <= 5_000,
        "3_ring_over_inline": rp50 is not None
        and rp99 is not None
        and 1.5 <= rp50 <= 20
        and 1.0 <= rp99 <= 30,
        "4_kernel_context": 500 <= f["send_p50"] <= 20_000
        and 3_000 <= f["wire_p50"] <= 200_000
        and f["inline_p50"] < 0.2 * f["wire_p50"],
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
        if len({p.resolve() for p in logs}) != len(logs):
            raise ValueError("the same log is given twice")
        attempts = [attempt(p.parent.parent.name, p.read_text()) for p in logs]
        check_logs(attempts, commit)
        doc = {
            "_doc": "bench/predictions/2026-12-24-itch-t2t.md; loopback UDP on a GitHub-hosted "
            "VM, kernel socket path",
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
