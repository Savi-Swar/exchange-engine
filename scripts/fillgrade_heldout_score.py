#!/usr/bin/env python3
"""Score the held-out days (bench/predictions/2026-12-30-fill-grade-heldout.md, D32).

  fillgrade_heldout_score.py build OUT.json --commit SHA [--cause code|input WORDS] \
          RUN=DIR [RUN=DIR [RUN=DIR]]
      every dispatch of scripts/fillgrade_heldout_job.sh --scored at the pinned commit, in
      dispatch order; DIR holds that run's offload.log and whatever it uploaded (any depth):
      day-K.meta.json, day-K.json, day-K.summary.json, heldout.json, heldout-host.json
  fillgrade_heldout_score.py check OUT.json
      recompute every verdict from the artifacts OUT.json embeds and compare

The claim. On the pooled placements of five days, each day's 50 most active large-tick
stocks, with every fill credited the stock's base add credit by listing market ("net"):
HELD needs all four of
  1. the pooled 95% interval of QV net lies above 0;
  2. QV net is above 0 on each of the five days;
  3. the pooled 95% interval of (on_touch's net P&L error - 0.5 x QV net) lies above 0;
  4. five days with a result, each with 50 large-tick stocks.
Without 4 the claim is "undefined"; with 4 and without 1, 2 or 3, "not held". The same four
are scored for the reported variants (no credit, 0.15 on every fill, 0.305 on every
fill), each with its own line; only the listing-market variant is the primary.

A dispatch is one of
  result     the job finished and nothing below applies;
  void       the rig: a HEAD that differs from the table, a file that failed its size or
             CRC check on both fetches, a failed download;
  no_result  the job did not finish and logged no reason (the runner, the time limit);
  finding    a handler anomaly, a placement after the input's end, a markout with no mid,
             no message read, a tool or reduction failure, or an artifact that
             contradicts the log or the prediction, on files that passed their checks.
A void is for the rig. A finding is about our code or the data: one more dispatch tells it
from a rig fault, and if that dispatch gives the same finding the claim is "undefined",
the finding is printed, and nothing follows. At most 3 dispatches; the first result is
the outcome and nothing follows it. Among dispatches whose checks passed, a day's sha256
and the figures the claim reads of it must be the same. If they are not, the run is not a
fixed function of the file: this scorer refuses to score, nothing may be dispatched after
the dispatch that showed it, and an outcome is written only with --cause, once the cause
is found: "code" (the cause is in the pinned code: "not measured", no re-pin on these
days) or "input" (two different sound files under one name: "undefined"), with the words
recorded. Three dispatches without a result or a repeated finding: "undefined" if some
day failed an integrity check in every one, else "not measured". An offload exit 75 is
not a dispatch.

The constants restate the prediction; where they and its text disagree, the text wins and
this file changes, with a dated addendum there. Standard library only.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path


class ScoreError(Exception):
    pass


class Differs(ScoreError):
    """Two dispatches whose checks passed disagree about a day."""


# ---------------------------------------------------------------- pre-registered constants

PREDICTION = "bench/predictions/2026-12-30-fill-grade-heldout.md"
PIN_TAG = "fill-grade-heldout-pin"
MAX_ATTEMPTS = 3
MODE = "scored"
# What two checked dispatches that differ come to, by where the cause was found.
CAUSES = {"code": "not measured", "input": "undefined"}
# name, bytes, ETag, Last-Modified: D32's table, in the order the job runs the days
DAYS = [
    (
        "01302020.NASDAQ_ITCH50.gz",
        5_597_158_940,
        '"a80f0e8f5d7d51:0"',
        "Fri, 31 Jan 2020 05:18:45 GMT",
    ),
    (
        "10302019.NASDAQ_ITCH50.gz",
        3_872_931_242,
        '"9c7645c1a18fd51:0"',
        "Thu, 31 Oct 2019 04:14:57 GMT",
    ),
    (
        "08302019.NASDAQ_ITCH50.gz",
        4_075_649_457,
        '"5c572729b45fd51:0"',
        "Sat, 31 Aug 2019 04:25:46 GMT",
    ),
    (
        "07302019.NASDAQ_ITCH50.gz",
        3_662_140_094,
        '"4a372f9d5647d51:0"',
        "Wed, 31 Jul 2019 04:15:40 GMT",
    ),
    (
        "03272019.NASDAQ_ITCH50.gz",
        5_510_131_732,
        '"77ed56d293e5d41:0"',
        "Thu, 28 Mar 2019 18:26:55 GMT",
    ),
]
N_DAYS = len(DAYS)
STOCKS = 50
NS_MIN = 60 * 10**9
CONFIG = {
    "seed": 1,
    "stocks": STOCKS,
    "per_stock": 1000,
    "min_bid": 10_000,
    "window_start_ns": (9 * 60 + 30) * NS_MIN,
    "window_end_ns": 10 * 60 * NS_MIN,
    "place_start_ns": 10 * 60 * NS_MIN,
    "place_end_ns": (15 * 60 + 30) * NS_MIN,
    "cutoff_ns": (15 * 60 + 59) * NS_MIN,
    "cut_ns": 0,
    "large_tick_only": True,
}
BOOT_DAY = {"resamples": 10_000, "seed": 1, "unit": "stock"}
BOOT_POOL = {"resamples": 10_000, "seed": 1, "unit": "symbol across days"}
H = "h60"
PRIMARY = "listing"
VARIANTS = {"listing": None, "gross": 0.0, "flat15": 0.15, "flat305": 0.305}
LISTING_CREDIT = {"nasdaq": 0.15, "nyse": 0.20, "other": 0.20, "fallback": 0.15}
CREDIT_TICKS = {"listing": LISTING_CREDIT, "variants": VARIANTS}
HALF = 0.5  # claim 3's share of QV; the job's reduction computes error - HALF x QV
ESTIMATOR = "on_touch"
DAY_FILES = ("day-{k}.meta.json", "day-{k}.json", "day-{k}.summary.json")
POOL_FILES = ("heldout.json", "heldout-host.json")
JOB_OK = "fillgrade_heldout ok"

PIN_LINE = re.compile(
    rf"pin: commit ([0-9a-f]{{40}}) is the one {PIN_TAG} names on the remote \(D32\)$"
)
HEAD_LINE = re.compile(
    r"head: day (\d+) (\S+) content-length (\S+) etag (.*) last-modified (.*) \(D32\)$"
)
SHA_LINE = re.compile(r"input: day (\d+) (\S+) (\d+) bytes sha256 ([0-9a-f]{64}) \(D32\)$")
CHECKS_PASSED = re.compile(r"input: day (\d+) size and gzip CRC checked \(D32\)$")
CHECK_FAILED = re.compile(r"input check failed: day (\d+) (head|size|crc|sha256) \(D32\)$")
DEFECT = re.compile(r"defect: (.*) \(D32\)$")
RESULT_LINE = re.compile(r"day (\d+) result: (\{.*\})$")
RANGE_REFUSED = "fetch: a range was refused or failed"


def _get(d, *path):
    for k in path:
        if not isinstance(d, dict) or k not in d:
            return None
        d = d[k]
    return d


# ---------------------------------------------------------------- reading a dispatch


def parse_log(text: str) -> dict:
    lines = [ln.strip() for ln in text.splitlines()]
    m = re.match(r"repo (\S+) commit ([0-9a-f]{40})$", lines[0]) if lines else None
    rc = None
    for ln in lines:
        if r := re.match(r"--- rc=(-?\d+)", ln):
            rc = int(r.group(1))
    out: dict = {
        "commit": m.group(2) if m else None,
        "rc": rc,
        "job_ok": JOB_OK in lines,
        "pin": None,
        "days": {str(k): {} for k in range(1, N_DAYS + 1)},
        "defects": [],
        "range_refused": any(ln.startswith(RANGE_REFUSED) for ln in lines),
    }

    def day(k: str) -> dict:
        if k not in out["days"]:
            raise ScoreError(f"the log names day {k}")
        return out["days"][k]

    for ln in lines:
        if p := PIN_LINE.match(ln):
            if out["pin"] is not None:
                raise ScoreError("more than one pin line in one log")
            out["pin"] = p.group(1)
        elif h := HEAD_LINE.match(ln):
            d = day(h.group(1))
            if "head" in d:
                raise ScoreError(f"two head lines for day {h.group(1)}")
            d["head"] = list(h.groups()[1:])
        elif s := SHA_LINE.match(ln):
            # a file fetched twice logs twice; the last is the one the tool read
            day(s.group(1)).setdefault("inputs", []).append(list(s.groups()[1:]))
        elif c := CHECKS_PASSED.match(ln):
            day(c.group(1))["checks_passed"] = True
        elif f := CHECK_FAILED.match(ln):
            day(f.group(1))["check_failed"] = f.group(2)
        elif x := DEFECT.match(ln):
            out["defects"].append(x.group(1))
        elif r := RESULT_LINE.match(ln):
            d = day(r.group(1))
            if "claim" in d:
                raise ScoreError(f"two result lines for day {r.group(1)}")
            try:
                d["claim"] = json.loads(r.group(2))
            except ValueError as e:
                raise ScoreError(f"day {r.group(1)}: unreadable result line") from e
    for k, d in out["days"].items():
        if d.get("checks_passed") and d.get("check_failed"):
            raise ScoreError(f"day {k}: the log shows its checks both passed and failed")
        if len(d.get("inputs", [])) > 2:
            raise ScoreError(f"day {k}: more than two fetches")
    return out


def find_files(d: Path) -> dict:
    names = [f.format(k=k) for k in range(1, N_DAYS + 1) for f in DAY_FILES] + list(POOL_FILES)
    out = {}
    for name in names:
        hits = sorted(d.rglob(name))
        if len(hits) > 1:
            raise ScoreError(f"{d}: {len(hits)} copies of {name}")
        if hits:
            out[name] = json.loads(hits[0].read_text())
    return out


# ---------------------------------------------------------------- one dispatch


def rig_reasons(log: dict) -> list[str]:
    """What the rig did: a void, open to another dispatch."""
    v = []
    for k, d in log["days"].items():
        row = DAYS[int(k) - 1]
        if "head" in d and d["head"] != [row[0], str(row[1]), row[2], row[3]]:
            v.append(f"day {k}: the server's size, ETag or Last-Modified differs from the table")
        if d.get("check_failed"):
            v.append(f"day {k}: input failed its {d['check_failed']} check")
    return v


def findings(log: dict, art: dict) -> list[str]:
    """What is not the rig's doing, on days whose integrity checks passed, and in the
    artifacts of a job that finished. Each string must be the same in a second dispatch
    for the finding to stand, so it carries counts and no run-specific value."""
    f = []
    for x in log["defects"]:
        # A step that failed on a day's file names the bytes it failed on: the tool may
        # have stopped before the stream's end, where the CRC is read, so the finding
        # repeats only if a second dispatch fails the same way on the same sha256.
        m = re.match(r"day (\d+) ", x)
        inputs = log["days"].get(m.group(1), {}).get("inputs") if m else None
        f.append(f"job step failed: {x}" + (f" on sha256 {inputs[-1][2]}" if inputs else ""))
    for k in map(str, range(1, N_DAYS + 1)):
        d = log["days"][k]
        meta = art.get(f"day-{k}.meta.json")
        if not d.get("checks_passed") or meta is None:
            continue
        name, size = DAYS[int(k) - 1][:2]
        if _get(meta, "input", "name") != name or _get(meta, "input", "bytes") != size:
            f.append(f"day {k}: the tool read another input")
        if meta.get("config") != CONFIG:
            f.append(f"day {k}: tool configuration differs from the prediction")
        n = _get(meta, "handler", "anomalies")
        if n != 0:
            classes = {
                c: x for c, x in (_get(meta, "heldout", "anomaly_classes") or {}).items() if x
            }
            f.append(f"day {k}: {n} handler anomalies {json.dumps(classes, sort_keys=True)}")
        if not _get(meta, "handler", "messages"):
            f.append(f"day {k}: no messages read")
        c = meta.get("counts", {})
        if c.get("skipped_after_end") != 0:
            f.append(f"day {k}: {c.get('skipped_after_end')} placements after the input's end")
        if c.get("markouts_no_mid") != 0:
            f.append(f"day {k}: {c.get('markouts_no_mid')} markouts with no mid")
    if not log["job_ok"]:
        return f
    # the job finished: its artifacts must agree with the log, the tool and the prediction
    missing = [
        n
        for n in [g.format(k=k) for k in range(1, N_DAYS + 1) for g in DAY_FILES] + list(POOL_FILES)
        if n not in art
    ]
    if missing:
        return [*f, "the job finished without " + ", ".join(missing)]
    for k in map(str, range(1, N_DAYS + 1)):
        d = log["days"][k]
        if "head" not in d or not d.get("inputs") or not d.get("checks_passed"):
            f.append(f"day {k}: the job finished without its head, input or checks line")
    host, pool = art["heldout-host.json"], art["heldout.json"]
    want_host = {
        "mode": MODE,
        "days": N_DAYS,
        "seed": CONFIG["seed"],
        "boot": BOOT_POOL["resamples"],
    }
    want_host |= {"stocks": STOCKS, "per_stock": CONFIG["per_stock"]}
    if {k: host.get(k) for k in want_host} != want_host:
        f.append("the job's mode, days, seed, bootstrap count or sample size differs")
    shas = [
        (log["days"][str(k)].get("inputs") or [[None, None, None]])[-1][2]
        for k in range(1, N_DAYS + 1)
    ]
    if host.get("input_sha256_by_day") != shas:
        f.append("the job's recorded sha256s differ from the log's input lines")
    for k in range(1, N_DAYS + 1):
        meta, day, summ = (art[g.format(k=k)] for g in DAY_FILES)
        claim = log["days"][str(k)].get("claim")
        if day.get("kind") != "day" or day.get("bootstrap") != BOOT_DAY:
            f.append(f"day {k}: not the day reduction with the predicted bootstrap")
        if summ.get("bootstrap") != BOOT_DAY:
            f.append(f"day {k}: the summary's bootstrap settings differ")
        for key in ("input", "config", "handler", "counts", "heldout"):
            if _get(day, "meta", key) != meta.get(key):
                f.append(f"day {k}: the reduction's {key} differs from the tool's")
        for key in ("input", "config", "handler", "counts"):
            if _get(summ, "meta", key) != meta.get(key):
                f.append(f"day {k}: the summary's {key} differs from the tool's")
        if claim is None or day.get("claim") != claim:
            f.append(f"day {k}: the log's result line differs from the reduction")
        elif (
            claim.get("day") != k
            or claim.get("orders") != _get(meta, "counts", "placed")
            or claim.get("stocks") != _get(meta, "counts", "chosen")
            or claim.get("anomalies") != _get(meta, "handler", "anomalies")
            or claim.get("messages") != _get(meta, "handler", "messages")
        ):
            f.append(f"day {k}: the result line's counts differ from the tool's")
        if day.get("credit_ticks") != CREDIT_TICKS or day.get("primary_variant") != PRIMARY:
            f.append(f"day {k}: the credits differ from the prediction")
        if sum((day.get("listing_stocks") or {}).values()) != _get(meta, "counts", "chosen"):
            f.append(f"day {k}: the listing counts do not add up to the stocks")
        if _get(pool, "per_day") is None or (pool["per_day"] + [None] * N_DAYS)[k - 1] != claim:
            f.append(f"day {k}: the pooled reduction read other figures")
    if (
        pool.get("kind") != "pool"
        or pool.get("bootstrap") != BOOT_POOL
        or pool.get("days") != N_DAYS
    ):
        f.append("the pooled reduction's kind, bootstrap or day count differs")
    if pool.get("credit_ticks") != CREDIT_TICKS or pool.get("primary_variant") != PRIMARY:
        f.append("the pooled reduction's credits differ from the prediction")
    if pool.get("primary_horizon_s") != 60:
        f.append("the pooled reduction's horizon differs")
    if pool.get("stocks_by_day") != [
        _get(art[f"day-{k}.meta.json"], "counts", "chosen") for k in range(1, N_DAYS + 1)
    ]:
        f.append("the pooled reduction's stocks per day differ from the tool's")
    return f


def score_attempt(run: str, log: dict, art: dict, commit: str) -> dict:
    if log["commit"] != commit:
        raise ScoreError(f"{run}: log names commit {log['commit']}, not {commit}")
    for k, d in log["days"].items():
        name, size = DAYS[int(k) - 1][:2]
        for i in d.get("inputs", []):
            if i[0] != name or int(i[1]) != size:
                raise ScoreError(f"{run}: day {k}'s input line names another file")
    a: dict = {"run": run, "rc": log["rc"], "commit": log["commit"], "log": log}
    if log["pin"] is None:
        if any(log["days"].values()) or log["job_ok"]:
            raise ScoreError(f"{run}: the log has no pin line but reads a day")
        a |= {"status": "no_result", "why": "no pin line: the job requested nothing"}
        return a
    if log["pin"] != commit:
        raise ScoreError(f"{run}: the pin line names {log['pin']}, not {commit}")
    rig, found = rig_reasons(log), findings(log, art)
    if found:
        a |= {"status": "finding", "findings": sorted(found)}
        if rig:
            a["void"] = rig
    elif rig:
        a |= {"status": "void", "void": rig}
    elif log["rc"] != 0 or not log["job_ok"]:
        a |= {
            "status": "no_result",
            "why": f"rc {log['rc']}" + ("" if log["job_ok"] else f", no '{JOB_OK}' line"),
        }
    else:
        a["status"] = "result"
    return a


# ---------------------------------------------------------------- claims and report


def lower(iv) -> float | None:
    return iv[0] if isinstance(iv, list) and len(iv) == 2 else None


def above_zero(x) -> bool:
    return x is not None and x > 0


def claim(pool: dict, variant: str) -> dict:
    """The four conditions for one credit variant."""
    v = pool["variants"][variant]
    qv = v[H]["qv"]
    margin = v[H]["estimators"][ESTIMATOR]["pnl_error_minus_half_qv"]
    rule = pool["day_rule"][variant]
    by_day = rule["qv_by_day"]
    c = {
        "c1_pooled_qv_interval_above_zero": above_zero(lower(qv["ci95"])),
        "c2_qv_above_zero_on_every_day": len(by_day) == N_DAYS
        and all(above_zero(q) for q in by_day),
        "c3_error_minus_half_qv_interval_above_zero": above_zero(lower(margin["ci95"])),
        "c4_five_days_of_fifty_stocks": pool["days"] == N_DAYS
        and pool["stocks_by_day"] == [STOCKS] * N_DAYS,
    }
    if not c["c4_five_days_of_fifty_stocks"]:
        verdict = "undefined"
    else:
        verdict = "held" if all(c.values()) else "not held"
    return {
        "verdict": verdict,
        "conditions": c,
        "qv": qv,
        "qv_by_day": by_day,
        "days_above_zero": rule["days_above_zero"],
        "t_interval_over_days": rule["t"],
        "on_touch_error": v[H]["estimators"][ESTIMATOR]["pnl_error"],
        "on_touch_error_minus_half_qv": margin,
        "on_touch_multiple_of_qv": v[H]["estimators"][ESTIMATOR]["multiple_of_qv"],
    }


def report(pool: dict, art: dict) -> dict:
    """Figures the README reports beside the claim (not scored)."""
    p = pool["variants"][PRIMARY]
    return {
        # QV net = QV gross + the credit term, each with its interval
        "decomposition": {
            "qv_net": p[H]["qv"],
            "qv_gross": pool["variants"]["gross"][H]["qv"],
            "credit_term": p["credit_term"],
        },
        "fill_rate": pool["fill_rate"],
        "regular_value_net": p[H]["regular_value_per_order"],
        "front_value_net": p[H]["front_value_per_order"],
        "regular_value_gross": pool["variants"]["gross"][H]["regular_value_per_order"],
        "front_value_gross": pool["variants"]["gross"][H]["front_value_per_order"],
        "qv_net_other_horizons": {h: p[h]["qv"] for h in ("h1", "h10")},
        "estimators_net_h60": {
            e: {"pnl_error": d["pnl_error"], "multiple_of_qv": d["multiple_of_qv"]}
            for e, d in p[H]["estimators"].items()
        },
        "orders": pool["orders"],
        "distinct_symbols": pool["distinct_symbols"],
        "stock_days": pool["stock_days"],
        "symbols_by_days_present": pool["symbols_by_days_present"],
        "listing_stock_days": pool["listing_stock_days"],
        "fallback_credit_stock_days": pool["listing_stock_days"]["fallback"],
        "per_day": pool["per_day"],
        "eligible_large_tick_by_day": [
            _get(art[f"day-{k}.meta.json"], "heldout", "eligible_large_tick")
            for k in range(1, N_DAYS + 1)
        ],
        "handler_by_day": [art[f"day-{k}.meta.json"].get("handler") for k in range(1, N_DAYS + 1)],
    }


# ---------------------------------------------------------------- attempts and outcome


def compare_days(attempts: list[dict]) -> dict[str, str]:
    """Among dispatches whose checks passed for a day, its sha256 and the figures the
    claim reads must be the same. Returns each day's sha256 where any dispatch has one."""
    shas: dict[str, str] = {}
    for k in map(str, range(1, N_DAYS + 1)):
        seen_sha, seen_claim = set(), []
        for a in attempts:
            d = a["log"]["days"][k]
            if not d.get("checks_passed"):
                continue
            if d.get("inputs"):
                seen_sha.add(d["inputs"][-1][2])
            if "claim" in d and d["claim"] not in seen_claim:
                seen_claim.append(d["claim"])
        if len(seen_sha) > 1:
            raise Differs(f"day {k}'s sha256 differs between dispatches")
        if len(seen_claim) > 1:
            raise Differs(f"day {k}'s figures differ between dispatches")
        if seen_sha:
            shas[k] = seen_sha.pop()
    return shas


def outcome(attempts: list[dict], art: dict | None, cause: list[str] | None = None) -> dict:
    if len(attempts) > MAX_ATTEMPTS:
        raise ScoreError(f"{len(attempts)} dispatches: at most {MAX_ATTEMPTS}")
    if cause is not None and (len(cause) != 2 or cause[0] not in CAUSES or not cause[1].strip()):
        raise ScoreError("--cause takes code or input, then the words that say what it was")
    for a in attempts[:-1]:
        if a["status"] == "result":
            raise ScoreError(f"dispatch after the result ({a['run']})")
    # The first dispatch that shows a difference ends the run, whatever came before it.
    for n in range(2, len(attempts) + 1):
        try:
            compare_days(attempts[:n])
        except Differs as e:
            if n != len(attempts):
                raise ScoreError(f"dispatch after {attempts[n - 1]['run']}, where {e}") from e
            if cause is None:
                raise ScoreError(
                    f"{e}: not a fixed function of the file. Find the cause, then --cause"
                ) from e
            status = CAUSES[cause[0]]
            return {
                "status": status,
                **({"primary": status} if status == "undefined" else {}),
                "why": f"{e}, both having passed size and CRC",
                "cause": {"where": cause[0], "words": cause[1]},
            }
    if cause is not None:
        raise ScoreError("--cause given, but no two checked dispatches differ")
    shas = compare_days(attempts)
    seen_findings: list[list[str]] = []
    for i, a in enumerate(attempts):
        last = i == len(attempts) - 1
        if a["status"] == "result":
            if not last:
                raise ScoreError(f"dispatch after the result ({a['run']})")
            pool = art["heldout.json"]
            claims = {v: claim(pool, v) for v in VARIANTS}
            return {
                "status": "scored",
                "run": a["run"],
                "input_sha256_by_day": [shas.get(str(k)) for k in range(1, N_DAYS + 1)],
                "primary": claims[PRIMARY]["verdict"],
                "claims": claims,
                "report": report(pool, art),
            }
        if a["status"] == "finding":
            if a["findings"] in seen_findings:
                if not last:
                    raise ScoreError(f"dispatch after a repeated finding ({a['run']})")
                return {
                    "status": "undefined",
                    "primary": "undefined",
                    "why": "the same finding in two dispatches on files that passed their checks",
                    "findings": a["findings"],
                }
            seen_findings.append(a["findings"])
    if len(attempts) == MAX_ATTEMPTS:
        always = [
            k
            for k in map(str, range(1, N_DAYS + 1))
            if all(a["log"]["days"][k].get("check_failed") for a in attempts)
        ]
        if always:
            return {
                "status": "undefined",
                "primary": "undefined",
                "why": f"day {', '.join(always)} failed an integrity check in every dispatch",
            }
        return {
            "status": "not measured",
            "why": f"{MAX_ATTEMPTS} dispatches without a result",
        }
    return {"status": "open", "why": "no result yet; another dispatch is allowed"}


def build(out: Path, commit: str, specs: list[str], cause: list[str] | None = None) -> dict:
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
        # what the status was computed from, so `check` can compute it again
        a["artifacts"] = art
        attempts.append(a)
        if a["status"] == "result":
            scored_art = art
    if len({a["run"] for a in attempts}) != len(attempts):
        raise ScoreError("a run id appears twice")
    res = {
        "prediction": PREDICTION,
        "commit": commit,
        "attempts": attempts,
        "outcome": outcome(attempts, scored_art, cause),
    }
    out.write_text(json.dumps(res, indent=1, sort_keys=True) + "\n")
    return res


def check(path: Path) -> int:
    res = json.loads(path.read_text())
    if res.get("prediction") != PREDICTION:
        raise ScoreError("not this prediction's result")
    scored_art = None
    for a in res["attempts"]:
        again = score_attempt(a["run"], a["log"], a.get("artifacts") or {}, res["commit"])
        again["artifacts"] = a.get("artifacts") or {}
        if again != a:
            raise ScoreError(f"{a['run']}: {a['status']} as recorded, {again['status']} recomputed")
        if a["status"] == "result":
            scored_art = a["artifacts"]
    recorded = res["outcome"].get("cause")
    cause = [recorded.get("where"), recorded.get("words")] if recorded else None
    again = outcome(res["attempts"], scored_art, cause)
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
            rest, cause = argv[4:], None
            if rest[:1] == ["--cause"]:
                if len(rest) < 3:
                    raise ScoreError("--cause takes code or input, then the words")
                cause, rest = rest[1:3], rest[3:]
            res = build(Path(argv[1]), argv[3], rest, cause)
            o = res["outcome"]
            print(o["status"] + (f", primary {o['primary']}" if "primary" in o else ""))
            return 0
        if len(argv) == 2 and argv[0] == "check":
            return check(Path(argv[1]))
    except ScoreError as e:
        print(f"fillgrade_heldout_score: {e}", file=sys.stderr)
        return 2
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
