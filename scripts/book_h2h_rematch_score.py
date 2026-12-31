#!/usr/bin/env python3
"""Score the book head-to-head rematch (bench/predictions/2026-12-31-book-h2h-rematch.md).

  book_h2h_rematch_score.py build OUT.json COMMIT --bx DIR... [--nq DIR...]
  book_h2h_rematch_score.py check OUT.json --bx DIR... [--nq DIR...]

Each DIR is one offload dispatch's directory (offload.log plus the job's OUT files), in
dispatch order: --bx for `book_h2h_job.sh --stage scored` at the pin, --nq for
`--stage nq` at the pin. Offload exit 75 (not dispatched) is not a dispatch and has no DIR.

BX stage, the two-model rule: at most 6 dispatches. The first dispatch that is not void on
each CPU model is that model's scored job; a later job that is not void on a model already
scored is recorded, not scored. Once two models are scored, any later directory is void
("after the scored dispatches"). Each model's job is scored alone against the same bands,
never pooled. A claim holds on two models only if it holds on both scored jobs; with one
scored model every combined verdict reads "two-model requirement not met".

Nasdaq stage (secondary): at most 2 dispatches; the first job that is not void on each CPU
model is scored for that model, the rest recorded. No band: target readings only.

The void rules, the figures and the rounding are the original's: this file imports
scripts/book_h2h_score.py (pinned with the original prediction) and uses its load,
void_reasons, figures, claims and against_us unchanged. Claims are judged on unrounded
values; printed figures round against this repo.
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "book_h2h_score", REPO / "scripts" / "book_h2h_score.py"
)
sc = importlib.util.module_from_spec(_spec)
sys.modules.setdefault("book_h2h_score", sc)
_spec.loader.exec_module(sc)

# ---------------------------------------------------------------- pre-registered constants

MAX_BX = 6  # BX-stage dispatches at the pin, every outcome counted
MODELS_NEEDED = 2
MAX_NQ = 2  # Nasdaq-stage dispatches at the pin
NOT_MET = "two-model requirement not met"
AFTER_SCORED = "after the scored dispatches"

# The bands (the prediction's "Bands"): the approved rule, low = lower Phase 2 order group /
# (max/min of main/Liquibook over four models) x 0.9, high = upper group x (max/min) / 0.9,
# rounded toward a narrower band. Two-sided: the ratio and both order groups inside.
BANDS = {
    "blended": (1.29, 2.20),
    "add": (0.80, 1.87),
    "match": (0.96, 2.14),
    "cancel": (1.27, 2.20),
}
BAND_CLAIMS = {
    "1_bx_blended": ("blended",),
    "2a_bx_add": ("class_rate", "add"),
    "2b_bx_match": ("class_rate", "match"),
    "2c_bx_cancel": ("class_rate", "cancel"),
}
PRIMARY = "1_bx_blended"
CLASS_OF = {"1_bx_blended": "blended", "2a_bx_add": "add", "2b_bx_match": "match"}
CLASS_OF["2c_bx_cancel"] = "cancel"
# Kept from the original unchanged (same names, thresholds and in/out bands), so the two
# runs stay comparable; judged by the original's own claims().
KEPT = ("2_flow_blended", "3a_phase_cancel", "3b_phase_add", "3c_phase_match")

# Control's target readings: yes when the ratio and both order groups are >= the target
# (on both scored models for BX; per model for the Nasdaq stage). P is the prediction's
# stated probability of yes, recorded beside the outcome.
TARGETS = {"blended": 1.2, "add": 1.0, "match": 1.0, "cancel": 1.0}
P_BX = {"blended": 0.75, "add": 0.40, "match": 0.45, "cancel": 0.90}
P_NQ = {"blended": 0.45, "add": 0.35, "match": 0.40, "cancel": 0.85}
CLASS_FIG = {
    "blended": ("blended",),
    "add": ("class_rate", "add"),
    "match": ("class_rate", "match"),
    "cancel": ("class_rate", "cancel"),
}

# Frozen class wording. "faster": the ratio and both order groups >= 1.0 on every scored
# model (unrounded; the same as on the figure rounded down to two places). "about": not
# faster, and every one of those values >= ABOUT_LO, the original band's lower edge.
# "slower": otherwise. The figures in a phrase are the lowest and highest model ratio,
# rounded down.
FASTER_AT = 1.0
ABOUT_LO = 0.6
NAME = {"blended": "all operations", "add": "add", "match": "match", "cancel": "cancel"}
PHRASE = {
    "faster": "faster than Liquibook on {op} (ours/Liquibook {r})",
    "about": "about as fast as Liquibook on {op} (ours/Liquibook {r})",
    "slower": "Liquibook is faster on {op} (ours/Liquibook {r})",
}
BX_HEAD = "Against Liquibook on a real day (BX, 2019-12-30), on {models}: "
NQ_HEAD = "Against Liquibook on the 24 most active stocks of a Nasdaq day (2019-12-30), on {m}: "
NQ_STREAM = "nq"


# ---------------------------------------------------------------- helpers


def pick(F: dict, stream: str, path: tuple) -> dict:
    e = F[stream]
    for k in path:
        e = e[k]
    return e


def values(e: dict) -> list:
    return [e["ratio"], *e["groups"].values()]


def cpu_model(D: dict, stream: str) -> str | None:
    for i in range(len(sc.ORDER)):
        t = sc.time_file(D, stream, i)
        if t:
            return t.get("host", {}).get("cpu_model")
    return None


def band_claim(e: dict, lo: float, hi: float) -> dict:
    vals = values(e)
    held = all(v is not None and lo <= v <= hi for v in vals)
    return {
        "ratio": e["ratio"],
        "groups": e["groups"],
        "lo": lo,
        "hi": hi,
        "held": held,
    }


def target(e: dict, t: float) -> bool:
    return all(v is not None and v >= t for v in values(e))


def case(vals: list) -> str:
    if all(v is not None and v >= FASTER_AT for v in vals):
        return "faster"
    if all(v is not None and v >= ABOUT_LO for v in vals):
        return "about"
    return "slower"


def span(ratios: list) -> str:
    lo, hi = sc.against_us(min(ratios), "ratio"), sc.against_us(max(ratios), "ratio")
    return lo if lo == hi else f"{lo} to {hi}"


# ---------------------------------------------------------------- the BX stage


def score_bx_job(D: dict, commit: str) -> dict:
    v = sc.void_reasons(D, commit)
    res = {"dir": Path(D["dir"]).name, "cpu_model": cpu_model(D, "bx"), "void": v}
    if v:
        return res
    F = sc.figures(D)
    orig = sc.claims(F)
    res["figures"] = F
    res["claims"] = {
        name: band_claim(pick(F, "bx", path), *BANDS[CLASS_OF[name]])
        for name, path in BAND_CLAIMS.items()
    }
    res["kept"] = {k: orig[k] for k in KEPT}
    res["targets"] = {c: target(pick(F, "bx", CLASS_FIG[c]), t) for c, t in TARGETS.items()}
    return res


def select(attempts: list[dict], cap: int, need: int | None) -> dict[str, dict]:
    """Mark each attempt scored / recorded / void in place; return the scored ones by model.
    `need`: stop once that many models are scored (later directories void)."""
    if len(attempts) > cap:
        raise SystemExit(f"at most {cap} dispatches")
    scored: dict[str, dict] = {}
    for a in attempts:
        if need is not None and len(scored) >= need:
            a["void"] = sorted(set(a["void"]) | {AFTER_SCORED})
            for k in ("figures", "claims", "kept", "targets", "readings"):
                a.pop(k, None)
            a["status"] = "void"
        elif a["void"]:
            a["status"] = "void"
        elif a["cpu_model"] in scored:
            a["status"] = "recorded"
        else:
            a["status"] = "scored"
            scored[a["cpu_model"]] = a
    return scored


def combine_bx(scored: dict[str, dict]) -> dict:
    models = sorted(scored)
    jobs = [scored[m] for m in models]
    out: dict = {"models": models, "per_model": {}}
    for m, j in zip(models, jobs, strict=True):
        out["per_model"][m] = {
            "dir": j["dir"],
            "claims": {k: c["held"] for k, c in j["claims"].items()},
            "kept": {k: c["held"] for k, c in j["kept"].items()},
            "targets": j["targets"],
        }
    if len(models) < MODELS_NEEDED:
        out["met"] = False
        out["claims"] = {k: NOT_MET for k in [*BAND_CLAIMS, *KEPT]}
        out["targets"] = {c: NOT_MET for c in TARGETS}
        out["classes"] = {c: NOT_MET for c in TARGETS}
        out["headline"] = NOT_MET
        out["primary_held"] = NOT_MET
        return out
    out["met"] = True
    out["claims"] = {k: all(j["claims"][k]["held"] for j in jobs) for k in BAND_CLAIMS}
    out["claims"] |= {k: all(j["kept"][k]["held"] for j in jobs) for k in KEPT}
    out["targets"] = {c: all(j["targets"][c] for j in jobs) for c in TARGETS}
    out["primary_held"] = out["claims"][PRIMARY]
    out["classes"] = {}
    phrases = []
    for c in TARGETS:
        es = [pick(j["figures"], "bx", CLASS_FIG[c]) for j in jobs]
        k = case([v for e in es for v in values(e)])
        text = PHRASE[k].format(op=NAME[c], r=span([e["ratio"] for e in es]))
        out["classes"][c] = {"case": k, "text": text}
        phrases.append(text)
    out["headline"] = BX_HEAD.format(models=" and ".join(models)) + "; ".join(phrases) + "."
    return out


# ---------------------------------------------------------------- the Nasdaq stage


def nq_void(D: dict, commit: str) -> list[str]:
    """The original's void rules for the one stream nq, its job stage nq, and the op count
    read from the run itself (every timed pass equal to the parity run's ops): the day has
    no count fixed in advance."""
    s = NQ_STREAM
    r = []
    log = D["log"]
    first = log.splitlines()[0] if log else ""
    if commit not in first:
        r.append("log does not name the commit")
    if not re.search(r"^--- rc=0 ", log, re.M):
        r.append("rc not 0")
    if not re.search(r"^RESULT book_h2h_job stage=nq ok=1 ", log, re.M):
        r.append("no ok RESULT line for the nq stage")
    if D["manifest"] is None or D["manifest"] != sc.LB_MANIFEST.read_bytes():
        r.append("liquibook sha256 manifest differs")
    p = (D["files"].get(f"parity-{s}") or {}).get("parity", {})
    if not p.get("equal"):
        r.append(f"parity not equal: {s}")
    ops = p.get("ops")
    if not ops:
        r.append(f"no op count in parity: {s}")
    builds, models, hashes = set(), set(), set()
    for i in range(len(sc.ORDER)):
        t = sc.time_file(D, s, i)
        if t is None:
            r.append(f"missing time file {s} {i}")
            continue
        if t.get("blind") is not False:
            r.append(f"blind run {s} {i}")
        b = t.get("build", {})
        builds.add(json.dumps(b, sort_keys=True))
        if not b.get("liquibook") or b.get("liquibook_commit") != sc.LB_COMMIT:
            r.append(f"not built against Liquibook {sc.LB_COMMIT[:7]}: {s} {i}")
        h = t.get("host", {})
        models.add(h.get("cpu_model"))
        if not (h.get("constant_tsc") and h.get("nonstop_tsc")):
            r.append(f"no invariant TSC: {s} {i}")
        res = t.get("tsc", {}).get("residual")
        if res is None or res > sc.TSC_RESIDUAL_MAX:
            r.append(f"tsc residual over {sc.TSC_RESIDUAL_MAX}: {s} {i}")
        if not t.get("pinned"):
            r.append(f"not pinned: {s} {i}")
        if len(t.get("wall", [])) != sc.PASSES or len(t.get("latency", [])) != sc.LAT_PASSES:
            r.append(f"pass count: {s} {i}")
        if any(x.get("ops") != ops for x in [*t.get("wall", []), *t.get("latency", [])]):
            r.append(f"ops per pass not the parity run's {ops}: {s} {i}")
        if any(not w.get("window_ns") for w in t.get("wall", [])):
            r.append(f"wall pass without window_ns: {s} {i}")
        hashes.add(json.dumps([t.get("hash"), t.get("classes")], sort_keys=True))
    if len(hashes) > 1:
        r.append(f"arms or processes did different work: {s}")
    for arm in sc.ARMS:
        hit = sum(
            1
            for i, a in enumerate(sc.ORDER)
            if a == arm
            for w in (sc.time_file(D, s, i) or {}).get("wall", [])
            if w.get("window_ns")
            and w.get("rusage", {}).get("nivcsw", 0) * 1e9 / w["window_ns"] > sc.NIVCSW_RATE_CAP
        )
        if hit > sc.NIVCSW_HIT_MAX:
            r.append(
                f"{hit} wall passes over {sc.NIVCSW_RATE_CAP:g} involuntary switches/s: {s} {arm}"
            )
    if len(builds) > 1:
        r.append("compiler flags differ between processes")
    if len(models) > 1:
        r.append("more than one CPU model")
    return sorted(set(r))


def nq_figures(D: dict) -> dict:
    """sc.figures' per-stream entries (blended, class rates, latency) for the stream nq."""
    s = NQ_STREAM
    procs = {i: sc.time_file(D, s, i) for i in range(len(sc.ORDER))}

    def entry(fn):
        per = {a: [fn(procs[i]) for i, x in enumerate(sc.ORDER) if x == a] for a in sc.ARMS}
        a = {k: sc.med(v) for k, v in per.items()}
        groups = {
            name: sc.ratio(
                sc.med([fn(procs[i]) for i, _ in pairs]),
                sc.med([fn(procs[j]) for _, j in pairs]),
            )
            for name, pairs in sc.GROUPS.items()
        }
        return {
            "ours": a["ours"],
            "liquibook": a["liquibook"],
            "ratio": sc.ratio(a["ours"], a["liquibook"]),
            "groups": groups,
        }

    f = {
        "blended": entry(sc.proc_rate),
        "class_rate": {c: entry(lambda t, c=c: sc.proc_class_rate(t, c)) for c in sc.CLASSES},
        "latency": {},
    }
    for c in sc.CLASSES:
        f["latency"][c] = {}
        for key in ("p50_ns", "p99_ns"):
            per = {
                a: sc.med(
                    [sc.proc_quantile(procs[i], c, key) for i, x in enumerate(sc.ORDER) if x == a]
                )
                for a in sc.ARMS
            }
            f["latency"][c][key] = {
                **per,
                "theirs_over_ours": sc.ratio(per["liquibook"], per["ours"]),
            }
    p = (D["files"].get(f"parity-{s}") or {}).get("parity", {})
    f["ops_per_pass"] = p.get("ops")
    return {s: f}


def score_nq_job(D: dict, commit: str) -> dict:
    v = nq_void(D, commit)
    res = {"dir": Path(D["dir"]).name, "cpu_model": cpu_model(D, NQ_STREAM), "void": v}
    if v:
        return res
    F = nq_figures(D)
    res["figures"] = F
    res["targets"] = {c: target(pick(F, NQ_STREAM, CLASS_FIG[c]), t) for c, t in TARGETS.items()}
    phrases, classes = [], {}
    for c in TARGETS:
        e = pick(F, NQ_STREAM, CLASS_FIG[c])
        k = case(values(e))
        text = PHRASE[k].format(op=NAME[c], r=span([e["ratio"]]))
        classes[c] = {"case": k, "text": text}
        phrases.append(text)
    res["readings"] = {
        "classes": classes,
        "headline": NQ_HEAD.format(m=res["cpu_model"]) + "; ".join(phrases) + ".",
    }
    return res


# ---------------------------------------------------------------- build / check


def score_all(commit: str, bx: list[Path], nq: list[Path]) -> dict:
    bx_att = [score_bx_job(sc.load(d), commit) for d in bx]
    bx_scored = select(bx_att, MAX_BX, MODELS_NEEDED)
    nq_att = [score_nq_job(sc.load(d), commit) for d in nq]
    nq_scored = select(nq_att, MAX_NQ, None)
    return {
        "bx": {"attempts": bx_att, "combined": combine_bx(bx_scored)},
        "nq": {"attempts": nq_att, "scored_models": sorted(nq_scored)},
    }


def frozen() -> dict:
    return {
        "bands": BANDS,
        "targets": TARGETS,
        "p_bx": P_BX,
        "p_nq": P_NQ,
        "max_bx": MAX_BX,
        "max_nq": MAX_NQ,
        "models_needed": MODELS_NEEDED,
        "manifest_sha256": sc.manifest_sha256(),
    }


def norm(x):
    return json.loads(json.dumps(x, sort_keys=True))


def text(doc: dict) -> list[str]:
    lines = []
    for a in doc["bx"]["attempts"]:
        lines.append(f"bx {a['dir']} ({a['cpu_model']}): {a['status']}")
        if a["void"]:
            lines.append(f"  void: {'; '.join(a['void'])}")
            continue
        for name, c in a["claims"].items():
            g = ", ".join(f"{k} {sc.against_us(x, 'ratio')}" for k, x in c["groups"].items())
            lines.append(
                f"  {name}: {sc.against_us(c['ratio'], 'ratio')} ({g}) in [{c['lo']}, {c['hi']}]: "
                f"{'held' if c['held'] else 'NOT held'}"
            )
    comb = doc["bx"]["combined"]
    lines.append(f"bx combined: {comb['headline']}")
    for a in doc["nq"]["attempts"]:
        lines.append(f"nq {a['dir']} ({a['cpu_model']}): {a['status']}")
        if a["void"]:
            lines.append(f"  void: {'; '.join(a['void'])}")
        else:
            lines.append(f"  {a['readings']['headline']}")
    return lines


def parse(argv: list[str]) -> tuple[list[str], list[Path], list[Path]]:
    head, bx, nq, cur = [], [], [], None
    for x in argv:
        if x in ("--bx", "--nq"):
            cur = bx if x == "--bx" else nq
        elif cur is None:
            head.append(x)
        else:
            cur.append(Path(x))
    return head, bx, nq


def build(out: Path, commit: str, bx: list[Path], nq: list[Path]) -> dict:
    doc = {"commit": commit, "frozen": frozen(), **score_all(commit, bx, nq)}
    out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    return norm(doc)


def main(argv: list[str]) -> int:
    head, bx, nq = parse(argv[1:])
    if len(head) == 3 and head[0] == "build" and bx:
        doc = build(Path(head[1]), head[2], bx, nq)
        for line in text(doc):
            print(line)
        return 0
    if len(head) == 2 and head[0] == "check" and bx:
        doc = json.loads(Path(head[1]).read_text())
        again = norm(
            {
                "commit": doc["commit"],
                "frozen": frozen(),
                **score_all(doc["commit"], bx, nq),
            }
        )
        if again != norm(doc):
            print("check: DIFFERENT")
            return 1
        print("check: same")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
