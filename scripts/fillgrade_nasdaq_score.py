#!/usr/bin/env python3
"""Score the Nasdaq follow-up (bench/predictions/2026-12-26-fill-grade-nasdaq.md, D30).

  fillgrade_nasdaq_score.py build OUT.json --commit SHA RUN=DIR [RUN=DIR [RUN=DIR]]
      every dispatch of scripts/fillgrade_job.sh --nasdaq at the pinned commit, in dispatch
      order; DIR holds that run's offload.log and, if the run uploaded them, its
      fillgrade.json, fillgrade-meta.json and fillgrade-host.json (any depth)
  fillgrade_nasdaq_score.py check OUT.json
      recompute every verdict from the artifacts OUT.json embeds and compare

The claims are the BX prediction's, computed by scripts/fillgrade_score.py's claims() with
its bands, which this prediction restates unchanged (a test checks each constant). What
differs is the input, the void rules that name it, and the checksum: Nasdaq publishes none
for this day, so the job logs the sha256 it computes and every dispatch must log the same;
it also logs the HEAD's size, ETag and Last-Modified, which every dispatch must log the same
(addenda of 2026-12-26 in the prediction). Only dispatches whose size and CRC checks passed
are compared; a dispatch that failed either check is void and still listed.

The constants below restate the prediction; where they and its text disagree, the text
wins and this file changes, with a dated addendum there.

Attempts (D29): the scored result is the first dispatch that completes with no void
reason; a dispatch with no result may be repeated twice (at most 3 dispatches); no
dispatch after a result. An offload exit 75 is not a dispatch and is not given here.
Three dispatches without a result: "not measured". Standard library only.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path


def _load_bx():
    path = Path(__file__).resolve().with_name("fillgrade_score.py")
    spec = importlib.util.spec_from_file_location("fillgrade_score", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


bx = _load_bx()
ScoreError = bx.ScoreError

# ---------------------------------------------------------------- pre-registered constants

PREDICTION = "bench/predictions/2026-12-26-fill-grade-nasdaq.md"
MAX_ATTEMPTS = 3
MODE = "nasdaq"
INPUT_NAME = "12302019.NASDAQ_ITCH50.gz"
INPUT_BYTES = 3_524_013_057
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
H = "h60"
# claim bands: the BX prediction's, unchanged (bx.claims() reads bx's copies)
C1_MIN_MULTIPLE = 0.5
C2_MAX_FILL_SHARE = 0.5
C4_MIN_PRECISION = 0.9
C4_MIN_RECALL = 0.9
C4_MAX_ABS_MULTIPLE = 0.25
FILES = ("fillgrade.json", "fillgrade-meta.json", "fillgrade-host.json")
SHA_LINE = re.compile(r"input: (\S+) (\d+) bytes sha256 ([0-9a-f]{64}) \(D30\)$")
# the job's HEAD line; a header the server leaves out is logged as "none"
HEAD_LINE = re.compile(r"head: content-length (\S+) etag (.*) last-modified (.*) \(D30\)$")
NO_HEAD = "no head line (size, ETag, Last-Modified) in the log"
# the job prints the first after the tool has read every gzip member (CRC-32 and length
# matched) of a file whose size matched; the second when a size or CRC check failed
CHECKS_PASSED = "input: size and gzip CRC checked (D30)"
CHECK_FAILED = re.compile(r"input check failed: (size|crc) \(D30\)$")
NO_CHECKS = "no line showing the input's size and CRC checks passed"


# ---------------------------------------------------------------- reading a dispatch


def parse_log(text: str) -> dict:
    out = bx.parse_log(text)
    shas = [m.groups() for ln in text.splitlines() if (m := SHA_LINE.match(ln.strip()))]
    if len(shas) > 1:
        raise ScoreError("more than one input line in one log")
    out["input_line"] = list(shas[0]) if shas else None
    heads = [m.groups() for ln in text.splitlines() if (m := HEAD_LINE.match(ln.strip()))]
    if len(heads) > 1:
        raise ScoreError("more than one head line in one log")
    out["head_line"] = list(heads[0]) if heads else None
    lines = [ln.strip() for ln in text.splitlines()]
    out["checks_passed"] = CHECKS_PASSED in lines
    failed = sorted({m.group(1) for ln in lines if (m := CHECK_FAILED.match(ln))})
    out["check_failed"] = failed or None
    if out["checks_passed"] and failed:
        raise ScoreError("a log shows the input's checks both passed and failed")
    return out


def void_reasons(art: dict, logged_sha: str | None) -> list[str]:
    """Why a run that finished is not a result. Empty list: it is one."""
    v = []
    agg, meta, host = (art.get(n) for n in FILES)
    if agg is None or meta is None or host is None:
        return ["missing artifact: " + ", ".join(n for n in FILES if art.get(n) is None)]
    if host.get("mode") != MODE:
        v.append(f"mode {host.get('mode')!r}, not {MODE}")
    sha = host.get("input_sha256")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
        v.append("input sha256 not recorded")
    elif sha != logged_sha:
        v.append("input sha256 differs from the log's input line")
    if (
        bx._get(meta, "input", "name") != INPUT_NAME
        or bx._get(meta, "input", "bytes") != INPUT_BYTES
    ):
        v.append("input name or size differs")
    if bx._get(meta, "handler", "anomalies") != 0:
        v.append("handler anomalies on the day (the stream or the book misread)")
    if not bx._get(meta, "handler", "messages"):
        v.append("no messages read")
    if meta.get("config") != CONFIG:
        v.append("tool configuration differs from the prediction")
    if host.get("seed") != CONFIG["seed"] or host.get("boot") != BOOTSTRAP["resamples"]:
        v.append("job seed or bootstrap count differs")
    if agg.get("bootstrap") != BOOTSTRAP:
        v.append("bootstrap settings differ")
    for k in ("input", "config", "handler", "counts"):
        if bx._get(agg, "meta", k) != meta.get(k):
            v.append(f"summary's {k} differs from the tool's")
    c = meta.get("counts", {})
    if c.get("chosen") != CONFIG["stocks"]:
        v.append(f"{c.get('chosen')} stocks chosen, not {CONFIG['stocks']}")
    if c.get("skipped_after_end") != 0:
        v.append("placements after the end of the input (truncated input)")
    if c.get("markouts_no_mid") != 0:
        v.append("markouts with no mid")
    if bx._get(agg, "groups", "all", "orders") != c.get("placed"):
        v.append("summary's order count differs from the tool's")
    if bx._get(agg, "groups", "all", "stocks") != CONFIG["stocks"]:
        v.append("summary's stock count differs")
    return v


# ---------------------------------------------------------------- claims and report


def claims(agg: dict) -> dict:
    """Claims 1 to 5 as in the BX prediction, plus claim 1's gate stated on its own."""
    out = bx.claims(agg)
    g = agg["groups"]["all"]
    out["q_qv_clearly_positive"] = {
        "verdict": "held" if bx.qv_defined(g) else "missed",
        "qv": g["qv"][H],
    }
    return out


def report(agg: dict, meta: dict) -> dict:
    """Figures the README reports beside the claims (not scored)."""
    out = {}
    for gname in ("all", "large_tick"):
        g = agg["groups"][gname]
        if not g.get("orders"):
            out[gname] = {"orders": g.get("orders", 0), "stocks": g.get("stocks", 0)}
            continue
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
    out["handler"] = meta.get("handler")
    out["large_tick_stocks"] = bx._get(meta, "counts", "large_tick")
    return out


# ---------------------------------------------------------------- attempts and outcome


def checked(attempts: list[dict]) -> list[dict]:
    """The dispatches whose size and CRC checks passed: only these are compared. A download
    that failed a check may have logged a sha256 or head line of damaged bytes."""
    return [a for a in attempts if a.get("checks_passed")]


def logged_sha(attempts: list[dict]) -> str | None:
    """The day's sha256 as the logs give it; every checked dispatch must agree."""
    shas = {a["input_line"][2] for a in checked(attempts) if a.get("input_line")}
    if len(shas) > 1:
        raise ScoreError("the day's sha256 differs between dispatches")
    return shas.pop() if shas else None


def logged_head(attempts: list[dict]) -> list[str] | None:
    """The server's size, ETag and Last-Modified as the logs give them; every checked
    dispatch must agree on all three. A header logged as "none" (absent) in one dispatch
    and present in another is a difference."""
    heads = {tuple(a["head_line"]) for a in checked(attempts) if a.get("head_line")}
    if len(heads) > 1:
        raise ScoreError("the server's size, ETag or Last-Modified differs between dispatches")
    return list(heads.pop()) if heads else None


def score_attempt(run: str, log: dict, art: dict, commit: str) -> dict:
    a = {
        "run": run,
        "rc": log["rc"],
        "commit": log["commit"],
        "input_line": log["input_line"],
        "head_line": log["head_line"],
        "checks_passed": log["checks_passed"],
    }
    if log["commit"] != commit:
        raise ScoreError(f"{run}: log names commit {log['commit']}, not {commit}")
    if log["input_line"] and (
        log["input_line"][0] != INPUT_NAME or int(log["input_line"][1]) != INPUT_BYTES
    ):
        raise ScoreError(f"{run}: the log's input line names another file")
    if log["check_failed"]:
        a["status"] = "void"
        a["void"] = [f"input failed its {k} check" for k in log["check_failed"]]
        return a
    if log["rc"] != 0 or not log["job_ok"]:
        a["status"] = "no_result"
        a["why"] = f"rc {log['rc']}" + ("" if log["job_ok"] else ", no 'fillgrade_job ok' line")
        return a
    sha = log["input_line"][2] if log["input_line"] else None
    v = void_reasons(art, sha)
    if not log["head_line"]:
        v.append(NO_HEAD)
    if not log["checks_passed"]:
        v.append(NO_CHECKS)
    if v:
        a["status"] = "void"
        a["void"] = v
        return a
    a["status"] = "result"
    return a


def outcome(attempts: list[dict], art: dict | None) -> dict:
    if len(attempts) > MAX_ATTEMPTS:
        raise ScoreError(f"{len(attempts)} dispatches: at most {MAX_ATTEMPTS}")
    sha = logged_sha(attempts)
    head = logged_head(attempts)
    for i, a in enumerate(attempts):
        if a["status"] == "result":
            if i != len(attempts) - 1:
                raise ScoreError(f"dispatch after the result ({a['run']})")
            c = claims(art["fillgrade.json"])
            return {
                "status": "scored",
                "run": a["run"],
                "input_sha256": sha,
                "head": head,
                "primary": c["c1_on_touch_half_qv"]["verdict"],
                "qv_clearly_positive": c["q_qv_clearly_positive"]["verdict"],
                "claims": c,
                "report": report(art["fillgrade.json"], art["fillgrade-meta.json"]),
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
        art = bx.find_files(dd)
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
        if a["status"] == "result":
            sha = a["input_line"][2] if a.get("input_line") else None
            if void_reasons(art, sha):
                raise ScoreError(f"the scored artifacts now void: {void_reasons(art, sha)}")
            if not a.get("head_line"):
                raise ScoreError(f"the scored dispatch now void: {NO_HEAD}")
            if not a.get("checks_passed"):
                raise ScoreError(f"the scored dispatch now void: {NO_CHECKS}")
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
        print(f"fillgrade_nasdaq_score: {e}", file=sys.stderr)
        return 2
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
