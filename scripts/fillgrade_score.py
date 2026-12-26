#!/usr/bin/env python3
"""Score the fill-grade prediction (bench/predictions/2026-12-26-fill-grade.md).

  fillgrade_score.py build OUT.json --commit SHA RUN=DIR [RUN=DIR [RUN=DIR]]
      every dispatch of scripts/fillgrade_job.sh --bx at the pinned commit, in dispatch
      order; DIR holds that run's offload.log and, if the run uploaded them, its
      fillgrade.json, fillgrade-meta.json and fillgrade-host.json (any depth)
  fillgrade_score.py check OUT.json
      recompute every verdict from the artifacts OUT.json embeds and compare

The constants below restate the prediction; where they and its text disagree, the text
wins and this file changes, with a dated addendum there (DECISIONS.md D29).

Attempts (D29): the scored result is the first dispatch that completes with the input's
size and sha256 matching and no void reason; a dispatch with no result may be repeated
twice (at most 3 dispatches); no dispatch after a result. An offload exit 75 is not a
dispatch and is not given here. Three dispatches without a result: "not measured".

Every claim reads the "all" group (the 50 stocks) at the 60 s markout unless it says
otherwise. Standard library only.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

# ---------------------------------------------------------------- pre-registered constants

PREDICTION = "bench/predictions/2026-12-26-fill-grade.md"
MAX_ATTEMPTS = 3
INPUT_NAME = "20191230.BX_ITCH_50.gz"
INPUT_BYTES = 390_561_039
INPUT_SHA256 = "b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f"
NS_MIN = 60 * 10**9
CONFIG = {
    "seed": 1,
    "stocks": 50,
    "per_stock": 1000,
    "min_bid": 10_000,
    "window_start_ns": (9 * 60 + 30) * NS_MIN,
    "window_end_ns": 10 * 60 * NS_MIN,
    "place_start_ns": 10 * 60 * NS_MIN,
    "place_end_ns": (15 * 60 + 30) * NS_MIN,
    "cutoff_ns": (15 * 60 + 59) * NS_MIN,
    "cut_ns": 0,
}
BOOTSTRAP = {"resamples": 10_000, "seed": 1, "unit": "stock"}
QUEUE_ARMS = ("queue_none", "queue_prorata", "queue_all", "queue_power2")
H = "h60"

# claim bands
C1_MIN_MULTIPLE = 0.5  # on_touch: lower end of the multiple-of-QV interval
C2_MAX_FILL_SHARE = 0.5  # on_through's fill rate at most this share of truth's
C4_MIN_PRECISION = 0.9
C4_MIN_RECALL = 0.9
C4_MAX_ABS_MULTIPLE = 0.25
FILES = ("fillgrade.json", "fillgrade-meta.json", "fillgrade-host.json")


class ScoreError(Exception):
    pass


# ---------------------------------------------------------------- reading a dispatch


def parse_log(text: str) -> dict:
    lines = text.splitlines()
    m = re.match(r"repo (\S+) commit ([0-9a-f]{40})$", lines[0]) if lines else None
    rc = None
    for ln in lines:
        r = re.match(r"--- rc=(-?\d+)", ln)
        if r:
            rc = int(r.group(1))
    return {
        "commit": m.group(2) if m else None,
        "rc": rc,
        "job_ok": any(ln.strip() == "fillgrade_job ok" for ln in lines),
    }


def find_files(d: Path) -> dict:
    out = {}
    for name in FILES:
        hits = sorted(d.rglob(name))
        if len(hits) > 1:
            raise ScoreError(f"{d}: {len(hits)} copies of {name}")
        if hits:
            out[name] = json.loads(hits[0].read_text())
    return out


def _get(d, *path):
    for k in path:
        if not isinstance(d, dict) or k not in d:
            return None
        d = d[k]
    return d


def void_reasons(art: dict) -> list[str]:
    """Why a run that finished is not a result. Empty list: it is one."""
    v = []
    agg, meta, host = (art.get(n) for n in FILES)
    if agg is None or meta is None or host is None:
        return ["missing artifact: " + ", ".join(n for n in FILES if art.get(n) is None)]
    if host.get("mode") != "bx":
        v.append(f"mode {host.get('mode')!r}, not bx")
    if host.get("input_sha256") != INPUT_SHA256:
        v.append("input sha256 not recorded as matching")
    if _get(meta, "input", "name") != INPUT_NAME or _get(meta, "input", "bytes") != INPUT_BYTES:
        v.append("input name or size differs")
    if meta.get("config") != CONFIG:
        v.append("tool configuration differs from the prediction")
    if host.get("seed") != CONFIG["seed"] or host.get("boot") != BOOTSTRAP["resamples"]:
        v.append("job seed or bootstrap count differs")
    if agg.get("bootstrap") != BOOTSTRAP:
        v.append("bootstrap settings differ")
    for k in ("input", "config", "handler", "counts"):
        if _get(agg, "meta", k) != meta.get(k):
            v.append(f"summary's {k} differs from the tool's")
    c = meta.get("counts", {})
    if c.get("chosen") != CONFIG["stocks"]:
        v.append(f"{c.get('chosen')} stocks chosen, not {CONFIG['stocks']}")
    if c.get("skipped_after_end") != 0:
        v.append("placements after the end of the input (truncated input)")
    if c.get("markouts_no_mid") != 0:
        v.append("markouts with no mid")
    if _get(agg, "groups", "all", "orders") != c.get("placed"):
        v.append("summary's order count differs from the tool's")
    if _get(agg, "groups", "all", "stocks") != CONFIG["stocks"]:
        v.append("summary's stock count differs")
    return v


# ---------------------------------------------------------------- claims


def qv_defined(g: dict) -> bool:
    q = g["qv"][H]
    lo, hi = q["ci95"]
    return lo is not None and hi is not None and lo > 0


def claims(agg: dict) -> dict:
    g = agg["groups"]["all"]
    e = g["estimators"]
    out = {}

    # C1 (primary): on_touch overstates P&L by at least half of QV.
    m = e["on_touch"][H]["multiple_of_qv"]
    if not qv_defined(g):
        out["c1_on_touch_half_qv"] = {
            "verdict": "undefined",
            "why": "QV's 95% interval does not lie above 0",
            "qv": g["qv"][H],
        }
    else:
        lo = m["ci95"][0]
        out["c1_on_touch_half_qv"] = {
            "verdict": "held" if lo is not None and lo >= C1_MIN_MULTIPLE else "missed",
            "multiple_of_qv": m,
            "qv": g["qv"][H],
        }

    # C2: on_through is pessimistic in fills, by design.
    d = e["on_through"]["fill_rate_minus_truth"]
    share = (
        e["on_through"]["fill_rate"] / g["regular"]["fill_rate"]
        if g["regular"]["fill_rate"]
        else None
    )
    ok = d["ci95"][1] is not None and d["ci95"][1] < 0 and share is not None
    ok = ok and share <= C2_MAX_FILL_SHARE
    out["c2_on_through_pessimistic"] = {
        "verdict": "held" if ok else "missed",
        "fill_rate_minus_truth": d,
        "fill_share_of_truth": share,
    }

    # C3: queue_all is optimistic and has the largest P&L error of the queue family.
    errs = {a: e[a][H]["pnl_error"]["value"] for a in QUEUE_ARMS}
    ci = e["queue_all"][H]["pnl_error"]["ci95"]
    largest = max(QUEUE_ARMS, key=lambda a: abs(errs[a]))
    ok = ci[0] is not None and ci[0] > 0 and largest == "queue_all"
    out["c3_queue_all_most_optimistic"] = {
        "verdict": "held" if ok else "missed",
        "pnl_error_ticks": errs,
        "queue_all_ci95": ci,
        "largest_abs": largest,
    }

    # C4 (informed by Project A's counts, D23): l3_fifo is close to truth.
    l3 = e["l3_fifo"]
    p, r = l3["precision"], l3["recall"]
    mult = l3[H]["multiple_of_qv"]["value"]
    if not qv_defined(g):
        out["c4_l3_fifo_close"] = {
            "verdict": "undefined",
            "why": "QV's 95% interval does not lie above 0",
            "precision": p,
            "recall": r,
        }
    else:
        ok = p is not None and r is not None and p >= C4_MIN_PRECISION and r >= C4_MIN_RECALL
        ok = ok and mult is not None and abs(mult) <= C4_MAX_ABS_MULTIPLE
        out["c4_l3_fifo_close"] = {
            "verdict": "held" if ok else "missed",
            "precision": p,
            "recall": r,
            "multiple_of_qv": mult,
        }

    # C5: rule (c) never fires first while displayed orders are present.
    n = agg["c_with_display"]["regular_truth_fills_first_by_c_with_display"]
    out["c5_no_hidden_trade_before_display"] = {
        "verdict": "held" if n == 0 else "missed",
        "count": n,
    }
    return out


def report(agg: dict) -> dict:
    """Figures the README reports beside the claims (not scored)."""
    out = {}
    for gname in ("all", "large_tick"):
        g = agg["groups"][gname]
        out[gname] = {
            "orders": g["orders"],
            "stocks": g["stocks"],
            "regular_fill_rate": g["regular"]["fill_rate"],
            "front_fill_rate": g["front"]["fill_rate"],
            "qv": {h: g["qv"][h] for h in ("h1", "h10", "h60")},
            "regular_value_h60": g["regular"][H]["value_per_order"],
            "front_value_h60": g["front"][H]["value_per_order"],
            "mean_half_spread_ticks": g["mean_half_spread_ticks"],
            "stocks_under_10_truth_fills": g["stocks_under_10_truth_fills"],
            "stocks_with_no_truth_fill": g["stocks_with_no_truth_fill"],
            "estimators": {
                k: {
                    "fill_rate_minus_truth": v["fill_rate_minus_truth"]["value"],
                    "pnl_error_h60": v[H]["pnl_error"],
                    "multiple_of_qv_h60": v[H]["multiple_of_qv"]["value"],
                    "bias": v["bias"],
                }
                for k, v in g["estimators"].items()
            },
        }
    out["c_off_reported"] = "c_off" in agg
    return out


def score_attempt(run: str, log: dict, art: dict, commit: str) -> dict:
    a = {"run": run, "rc": log["rc"], "commit": log["commit"]}
    if log["commit"] != commit:
        raise ScoreError(f"{run}: log names commit {log['commit']}, not {commit}")
    if log["rc"] != 0 or not log["job_ok"]:
        a["status"] = "no_result"
        a["why"] = f"rc {log['rc']}" + ("" if log["job_ok"] else ", no 'fillgrade_job ok' line")
        return a
    v = void_reasons(art)
    if v:
        a["status"] = "void"
        a["void"] = v
        return a
    a["status"] = "result"
    return a


def outcome(attempts: list[dict], art: dict | None) -> dict:
    if len(attempts) > MAX_ATTEMPTS:
        raise ScoreError(f"{len(attempts)} dispatches: at most {MAX_ATTEMPTS}")
    for i, a in enumerate(attempts):
        if a["status"] == "result":
            if i != len(attempts) - 1:
                raise ScoreError(f"dispatch after the result ({a['run']})")
            c = claims(art["fillgrade.json"])
            return {
                "status": "scored",
                "run": a["run"],
                "primary": c["c1_on_touch_half_qv"]["verdict"],
                "claims": c,
                "report": report(art["fillgrade.json"]),
            }
    if len(attempts) == MAX_ATTEMPTS:
        return {
            "status": "not measured",
            "why": f"{MAX_ATTEMPTS} dispatches without a result",
        }
    return {"status": "open", "why": "no result yet; another dispatch is allowed"}


def build(out: Path, commit: str, specs: list[str]) -> dict:
    attempts, scored_art = [], None
    for spec in specs:
        run, _, d = spec.partition("=")
        if not run or not d:
            raise ScoreError(f"bad attempt {spec!r}: RUN=DIR")
        dd = Path(d)
        logs = sorted(dd.rglob("offload.log"))
        if len(logs) != 1:
            raise ScoreError(f"{run}: {len(logs)} offload.log files")
        log = parse_log(logs[0].read_text(errors="replace"))
        art = find_files(dd)
        a = score_attempt(run, log, art, commit)
        attempts.append(a)
        if a["status"] == "result":
            scored_art = art
    if len({a["run"] for a in attempts}) != len(attempts):
        raise ScoreError("a run id appears twice")
    res = {
        "prediction": PREDICTION,
        "commit": commit,
        "attempts": attempts,
        "outcome": outcome(attempts, scored_art),
    }
    if scored_art:
        res["artifacts"] = scored_art
    out.write_text(json.dumps(res, indent=1, sort_keys=True) + "\n")
    return res


def check(path: Path) -> int:
    res = json.loads(path.read_text())
    if res.get("prediction") != PREDICTION:
        raise ScoreError("not this prediction's result")
    art = res.get("artifacts")
    for a in res["attempts"]:
        if a["status"] == "result" and void_reasons(art):
            raise ScoreError(f"the scored artifacts now void: {void_reasons(art)}")
    again = outcome(res["attempts"], art)
    if again != res["outcome"]:
        raise ScoreError("outcome differs when recomputed")
    print(
        f"{path}: {again['status']}"
        + (f", primary {again['primary']}" if "primary" in again else "")
    )
    return 0


def main(argv: list[str]) -> int:
    try:
        if len(argv) >= 4 and argv[0] == "build" and argv[2] == "--commit":
            res = build(Path(argv[1]), argv[3], argv[4:])
            o = res["outcome"]
            print(o["status"] + (f", primary {o['primary']}" if "primary" in o else ""))
            return 0
        if len(argv) == 2 and argv[0] == "check":
            return check(Path(argv[1]))
    except ScoreError as e:
        print(f"fillgrade_score: {e}", file=sys.stderr)
        return 2
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
