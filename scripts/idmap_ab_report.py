#!/usr/bin/env python3
"""Aggregates of the id-map A/B (scripts/idmap_ab_job.sh): main against the change that
starts every book's id map at 1,024 orders (BookConfig::initial_ids, 2026-12-30).

  idmap_ab_report.py build OUT.json COMMIT [--inproc DIR] [--server DIR]
                    [--e2e DIR [--e2e-commit SHA]]
  idmap_ab_report.py check OUT.json        recompute from the same directories, compare

Each DIR is one offload job's folder (offload.log plus the job's JSON files).

Parity comes first. A stage's timing figures are computed only when its parity holds:
inproc, every h2h stream equal to Liquibook, main's and the change's fill hash, book
hash and classes equal on every stream, and replay's event logs equal on every flow
(the fixture's equal to its committed sha256); server, every run's shard log replayed
to its events log, and runs whose input logs are equal having equal event logs. A stage
whose parity fails reports `parity: false` and no timing figure. --e2e is the second
binary order-entry run (`idmap_ab_job.sh --stage server --only e2e`, made because the
first run's p99 pointed against the change), decided per quantile by `against` (RULE),
with both runs pooled as a secondary figure.

Ratios are change over main for rates (above 1: the change is faster) and change over
main for latencies (above 1: the change is slower). Each comes with its order groups
(the pairs that ran main first, and those that ran the change first) and an A/A figure:
the same arm's processes in main-first positions over its processes in change-first
positions, so a change/main ratio inside the A/A spread is not told apart from noise.
Per-process figures (median of passes) use scripts/book_h2h_score.py's functions,
unchanged.
"""

from __future__ import annotations

import argparse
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
sys.modules["book_h2h_score"] = sc
_spec.loader.exec_module(sc)

STREAMS = ("bx", "flow", "phases", "ptlike")
H2H_ORDER = (
    "main",
    "change",
    "liquibook",
    "liquibook",
    "change",
    "main",
    "change",
    "main",
    "main",
    "change",
)
# (main index, change index) of each pair, by which ran first
H2H_PAIRS = {"main_first": ((0, 1), (8, 9)), "change_first": ((5, 4), (7, 6))}
# A/A: an arm's processes in main-first pairs over the same arm's in change-first pairs
H2H_AA = {"main": ((0, 8), (5, 7)), "change": ((1, 9), (4, 6))}
# (change index, Liquibook index) pairs, by which ran first
H2H_LB_PAIRS = {"change_first": ((1, 2),), "liquibook_first": ((4, 3),)}
REPLAY_FLOWS = ("flow_1m", "deep_1m")
REPLAY_ORDER = ("main", "change", "change", "main", "change", "main", "main", "change")
REPLAY_PAIRS = {"main_first": ((0, 1), (6, 7)), "change_first": ((3, 2), (5, 4))}
REPLAY_AA = {"main": ((0, 6), (3, 5)), "change": ((1, 7), (2, 4))}
CLASSES = ("add", "match", "cancel")
PARITY_FLOWS = ("fixture", "flow_1m", "deep_1m", "f600k_24", "reuse_1m")
MEM_ARMS = ("change", "base")
CELL_ORDER = ("base", "change", "change", "base")

med = sc.med
ratio = sc.ratio


def load(d: Path) -> dict:
    files = {}
    for p in sorted(d.glob("*.json")):
        if p.name == "offload.json":
            continue
        try:
            files[p.stem] = json.loads(p.read_text())
        except ValueError:
            files[p.stem] = None
    log = d / "offload.log"
    return {
        "dir": str(d),
        "files": files,
        "log": log.read_text(errors="replace") if log.exists() else "",
    }


def job_facts(D: dict, stage: str, commit: str) -> dict:
    log = D["log"]
    first = log.splitlines()[0] if log else ""
    m = re.search(r"^cpu: (.+), nproc (\d+)$", log, re.M)
    rc = re.search(r"^--- rc=(\d+) ", log, re.M)
    ok = re.search(rf"^RESULT idmap_ab_job stage={stage} ok=1 ", log, re.M)
    return {
        "names_commit": commit in first,
        "rc": int(rc.group(1)) if rc else None,
        "result_ok": bool(ok),
        "cpu_model": m.group(1) if m else None,
        "nproc": int(m.group(2)) if m else None,
    }


# ---------------------------------------------------------------- in process


def inproc_parity(D: dict) -> dict:
    F = D["files"]
    out = {"streams": {}, "replay": {}}
    for s in STREAMS:
        p = (F.get(f"parity-{s}") or {}).get("parity", {})
        a, b = F.get(f"hash-{s}-main") or {}, F.get(f"hash-{s}-change") or {}
        same = a.get("hash") is not None and all(a.get(k) == b.get(k) for k in ("hash", "classes"))
        out["streams"][s] = {
            "liquibook_equal": p.get("equal") is True,
            "main_change_equal": same,
        }
    rp = F.get("replay-parity") or {}
    fixture = (REPO / "fixtures" / "flow_20k.events.sha256").read_text()[:64]
    for f in PARITY_FLOWS:
        e = (rp.get("replay_events_sha256") or {}).get(f) or {}
        eq = (
            e.get("main") is not None and e.get("main") == e.get("change") and e.get("bytes", 0) > 0
        )
        if f == "fixture":
            eq = eq and e.get("change") == fixture
        out["replay"][f] = eq
    out["ok"] = (
        all(v["liquibook_equal"] and v["main_change_equal"] for v in out["streams"].values())
        and all(out["replay"].values())
        and rp.get("parity") == 1
    )
    return out


def inproc_soundness(D: dict) -> list[str]:
    """The scored run's per-process conditions (scripts/book_h2h_score.py's void rules),
    applied to every timed h2h process: pinned, 5 wall and 3 per-op passes of the stream's
    op count, a window on every wall pass, an invariant TSC with a residual under the cap,
    one CPU model and one build, the same hashes and classes in every process of a
    stream, and the involuntary-switch cap per arm. Listed, not voiding: this is evidence,
    not a scored run; any line here is reported beside the figures."""
    r, models, builds = [], set(), set()
    for s in STREAMS:
        hashes = set()
        for i in range(len(H2H_ORDER)):
            t = h2h_proc(D, s, i)
            if t is None:
                r.append(f"missing time file {s} {i}")
                continue
            h = t.get("host", {})
            models.add(h.get("cpu_model"))
            builds.add(json.dumps(t.get("build", {}), sort_keys=True))
            if t.get("blind") is not False:
                r.append(f"blind {s} {i}")
            if not t.get("pinned"):
                r.append(f"not pinned {s} {i}")
            if not (h.get("constant_tsc") and h.get("nonstop_tsc")):
                r.append(f"no invariant TSC {s} {i}")
            res = t.get("tsc", {}).get("residual")
            if res is None or res > sc.TSC_RESIDUAL_MAX:
                r.append(f"tsc residual {s} {i}")
            if len(t.get("wall", [])) != sc.PASSES or len(t.get("latency", [])) != sc.LAT_PASSES:
                r.append(f"pass count {s} {i}")
            if any(
                x.get("ops") != sc.EXPECTED_OPS[s]
                for x in [*t.get("wall", []), *t.get("latency", [])]
            ):
                r.append(f"ops per pass {s} {i}")
            if any(not w.get("window_ns") for w in t.get("wall", [])):
                r.append(f"wall pass without window {s} {i}")
            hashes.add(json.dumps([t.get("hash"), t.get("classes")], sort_keys=True))
        if len(hashes) > 1:
            r.append(f"processes did different work: {s}")
        for arm in ("main", "change", "liquibook"):
            hit = sum(
                1
                for i, a in enumerate(H2H_ORDER)
                if a == arm
                for w in (h2h_proc(D, s, i) or {}).get("wall", [])
                if w.get("window_ns")
                and w.get("rusage", {}).get("nivcsw", 0) * 1e9 / w["window_ns"] > sc.NIVCSW_RATE_CAP
            )
            if hit > sc.NIVCSW_HIT_MAX * H2H_ORDER.count(arm) / 4:
                r.append(f"{hit} wall passes over the switch cap: {s} {arm}")
    if len(models) > 1:
        r.append("more than one CPU model")
    if len(builds) > 2:  # main's build and the change's
        r.append("more than two builds")
    return r


def h2h_proc(D: dict, s: str, i: int) -> dict | None:
    return D["files"].get(f"time-{s}-{i}-{H2H_ORDER[i]}")


def ab_entry(procs: dict, fn, order, pairs, aa, lower_is_better: bool = False) -> dict:
    """change over main from per-process figures, with order groups and A/A."""
    by = {
        arm: [fn(procs[i]) for i in range(len(order)) if order[i] == arm and procs.get(i)]
        for arm in ("main", "change")
    }
    e = {"main": med(by["main"]), "change": med(by["change"])}
    e["ratio"] = ratio(e["change"], e["main"])
    e["groups"] = {
        g: ratio(
            med([fn(procs[c]) for _, c in ps if procs.get(c)]),
            med([fn(procs[m]) for m, _ in ps if procs.get(m)]),
        )
        for g, ps in pairs.items()
    }
    e["aa"] = {
        arm: ratio(
            med([fn(procs[i]) for i in x if procs.get(i)]),
            med([fn(procs[i]) for i in y if procs.get(i)]),
        )
        for arm, (x, y) in aa.items()
    }
    vals = [v for v in [*by["main"], *by["change"]] if v is not None]
    e["per_process"] = by
    e["lower_is_better"] = lower_is_better
    devs = [abs(v - 1) for v in e["aa"].values() if v is not None]
    e["aa_max_dev"] = max(devs) if devs else None
    e["outside_aa"] = (
        None
        if e["ratio"] is None or e["aa_max_dev"] is None or not vals
        else abs(e["ratio"] - 1) > e["aa_max_dev"]
        and all(g is not None and (g - 1) * (e["ratio"] - 1) > 0 for g in e["groups"].values())
    )
    return e


def lb_entry(procs: dict, fn) -> dict:
    """ours/Liquibook for each build (rates: above 1, ours faster), the scorer's pooling
    (median of the arm's processes), and the change's paired order groups."""
    arm = {
        a: med([fn(procs[i]) for i in range(len(H2H_ORDER)) if H2H_ORDER[i] == a and procs.get(i)])
        for a in ("main", "change", "liquibook")
    }
    return {
        "change_over_liquibook": ratio(arm["change"], arm["liquibook"]),
        "main_over_liquibook": ratio(arm["main"], arm["liquibook"]),
        "liquibook": arm["liquibook"],
        "change_groups": {
            g: ratio(med([fn(procs[c]) for c, _ in ps]), med([fn(procs[q]) for _, q in ps]))
            for g, ps in H2H_LB_PAIRS.items()
        },
    }


def inproc_figures(D: dict) -> dict:
    out = {}
    for s in STREAMS:
        procs = {i: h2h_proc(D, s, i) for i in range(len(H2H_ORDER))}
        f = {"missing": [i for i, p in procs.items() if p is None]}
        fns = {"blended": sc.proc_rate} | {
            c: (lambda t, c=c: sc.proc_class_rate(t, c)) for c in CLASSES
        }
        if s == "phases":
            fns |= {
                f"phase_{g}": (lambda t, g=g: sc.proc_phase_rate(t, g)) for g in sc.PHASE_SEGMENTS
            }
        f["rates"] = {k: ab_entry(procs, fn, H2H_ORDER, H2H_PAIRS, H2H_AA) for k, fn in fns.items()}
        f["vs_liquibook"] = {k: lb_entry(procs, fn) for k, fn in fns.items()}
        f["latency"] = {
            c: {
                q: ab_entry(
                    procs,
                    lambda t, c=c, q=q: sc.proc_quantile(t, c, q),
                    H2H_ORDER,
                    H2H_PAIRS,
                    H2H_AA,
                    True,
                )
                for q in ("p50_ns", "p99_ns")
            }
            for c in CLASSES
        }
        out[s] = f
    rp = {}
    for fl in REPLAY_FLOWS:
        procs = {
            i: D["files"].get(f"replay-{fl}-{i}-{REPLAY_ORDER[i]}")
            for i in range(len(REPLAY_ORDER))
        }

        def runs_med(t, key):
            return med([r.get(key) for r in t.get("runs", [])])

        rp[fl] = {
            "missing": [i for i, p in procs.items() if p is None],
            "msgs_per_sec": ab_entry(
                procs,
                lambda t: runs_med(t, "msgs_per_sec"),
                REPLAY_ORDER,
                REPLAY_PAIRS,
                REPLAY_AA,
            ),
        }
        for key in ("p99_ns", "p999_ns", "max_ns"):
            rp[fl][key] = ab_entry(
                procs,
                lambda t, key=key: runs_med(t, key),
                REPLAY_ORDER,
                REPLAY_PAIRS,
                REPLAY_AA,
                True,
            )
        rp[fl]["resting_orders"] = sorted(
            {r.get("resting_orders") for p in procs.values() if p for r in p.get("runs", [])}
            - {None}
        )
    out["replay"] = rp
    return out


# ---------------------------------------------------------------- server


def rows(doc: dict | None) -> list[dict]:
    return [r for r in (doc or {}).get("rows", []) if r.get("pair") is not None]


def server_parity(D: dict) -> dict:
    out = e2e_parity(D)
    cells = [D["files"].get(f"cell-{i}-{a}") for i, a in enumerate(CELL_ORDER)]
    cell_ok = all(
        c and c["rounds"] and c["rounds"][0].get("replay", {}).get("identical") is True
        for c in cells
    )
    ok = out.pop("ok")
    return {**out, "cells_replay_identical": cell_ok, "ok": ok and cell_ok}


def e2e_entry(doc: dict | None, key: str) -> dict:
    """change over base of a loadgen RTT quantile: per pair, then the median, by first arm."""
    rs = rows(doc)
    pairs: dict[int, dict] = {}
    for r in rs:
        pairs.setdefault(r["pair"], {})[r["arm"]] = r
    per = []
    for p, d in sorted(pairs.items()):
        if "base" in d and "change" in d:
            b, c = d["base"]["loadgen"]["rtt"][key], d["change"]["loadgen"]["rtt"][key]
            per.append(
                {
                    "pair": p,
                    "first": d["base"].get("first"),
                    "base_ns": b,
                    "change_ns": c,
                    "ratio": ratio(c, b),
                }
            )
    return {
        "base_ns": med([x["base_ns"] for x in per]),
        "change_ns": med([x["change_ns"] for x in per]),
        "ratio": med([x["ratio"] for x in per]),
        "groups": {
            f: med([x["ratio"] for x in per if x["first"] == f]) for f in ("base", "change")
        },
        "pairs": per,
    }


E2E_KEYS = ("p50_ns", "p99_ns", "p999_ns", "max_ns")
RULE = (
    "against the change (reproduced) when the A/B median ratio is above the A/A median "
    "ratio and each A/B order group is above the A/A order group of the same first arm; "
    "otherwise not reproduced. Fixed before the second run was dispatched."
)


def against(ab: dict, aa: dict) -> bool | None:
    """The decision rule: the change's A/B ratio above its own A/A floor, overall and in
    both order groups (the floor = the A/A median ratio and its order groups)."""
    vals = [ab.get("ratio"), aa.get("ratio")]
    for g in ("base", "change"):
        vals += [ab.get("groups", {}).get(g), aa.get("groups", {}).get(g)]
    if any(v is None for v in vals):
        return None
    return ab["ratio"] > aa["ratio"] and all(
        ab["groups"][g] > aa["groups"][g] for g in ("base", "change")
    )


def e2e_parity(D: dict) -> dict:
    rs = rows(D["files"].get("e2e-ab")) + rows(D["files"].get("e2e-aa"))
    reproduced = all(r.get("log_reproduced") is True for r in rs) and bool(rs)
    by_input: dict[str, set] = {}
    for r in rs:
        h = r.get("log_sha256") or {}
        by_input.setdefault(h.get("input"), set()).add(h.get("events"))
    cross = all(k is not None and len(v) == 1 for k, v in by_input.items()) and bool(by_input)
    return {
        "e2e_runs": len(rs),
        "e2e_logs_reproduced": reproduced,
        "distinct_inputs": len(by_input),
        "equal_inputs_equal_events": cross,
        "ok": reproduced and cross,
    }


def e2e_figures(D: dict) -> dict:
    F = D["files"]
    out = {"e2e": {}, "e2e_aa": {}, "against_change": {}}
    for key in E2E_KEYS:
        out["e2e"][key] = e2e_entry(F.get("e2e-ab"), key)
        out["e2e_aa"][key] = e2e_entry(F.get("e2e-aa"), key)
        out["against_change"][key] = against(out["e2e"][key], out["e2e_aa"][key])
    out["e2e_errors"] = sum(
        r["loadgen"].get("errors", 0) for r in rows(F.get("e2e-ab")) + rows(F.get("e2e-aa"))
    )
    return out


def pooled(*Ds: dict) -> dict:
    """Both runs' pairs together (pair ids offset per run). Secondary to each run's own
    figures: the second run exists because the first run's p99 pointed against the change."""
    docs = {"e2e-ab": [], "e2e-aa": []}
    for n, D in enumerate(Ds):
        for k in docs:
            for r in rows(D["files"].get(k)):
                docs[k].append({**r, "pair": n * 1000 + r["pair"]})
    out = {"e2e": {}, "e2e_aa": {}, "against_change": {}}
    for key in E2E_KEYS:
        out["e2e"][key] = e2e_entry({"rows": docs["e2e-ab"]}, key)
        out["e2e_aa"][key] = e2e_entry({"rows": docs["e2e-aa"]}, key)
        out["against_change"][key] = against(out["e2e"][key], out["e2e_aa"][key])
    for v in out["e2e"].values():
        v.pop("pairs")
    for v in out["e2e_aa"].values():
        v.pop("pairs")
    return out


def server_figures(D: dict) -> dict:
    F = D["files"]
    out = e2e_figures(D)
    mem = {}
    for i, arm in enumerate(MEM_ARMS):
        m = F.get(f"mem-{i}-{arm}") or {}
        fit = m.get("fit", {})
        mem[arm] = {
            "bytes_per_resting_order": fit.get("bytes_per_resting_order"),
            "intercept_bytes": fit.get("intercept_bytes"),
            "r2": fit.get("r2"),
            "final_resting": (m.get("final") or {}).get("resting_orders"),
            "final_rss_bytes": (m.get("final") or {}).get("rss_bytes"),
            "server_args": m.get("server_args"),
        }
    out["memory"] = mem
    cells = []
    for i, arm in enumerate(CELL_ORDER):
        c = F.get(f"cell-{i}-{arm}") or {}
        r = (c.get("rounds") or [{}])[0]
        rtt = (r.get("loadgen") or {}).get("rtt", {})
        books = r.get("books") or []
        cells.append(
            {
                "arm": arm,
                "p99_ns": rtt.get("p99_ns"),
                "p999_ns": rtt.get("p999_ns"),
                "id_initial": sorted({b.get("id_initial") for b in books}),
                "id_slots_max": max((b.get("id_slots") or 0 for b in books), default=None),
                "books_whose_id_map_grew": sum(
                    b.get("id_slots") != b.get("id_initial") for b in books
                ),
                "books_whose_pool_grew": sum(
                    b.get("pool_capacity") != b.get("pool_initial") for b in books
                ),
                "peak_max": max((b.get("peak") or 0 for b in books), default=None),
            }
        )
    out["ten_shard_cell"] = cells
    return out


# ---------------------------------------------------------------- build / check


def build(
    commit: str,
    inproc: Path | None,
    server: Path | None,
    e2e: Path | None = None,
    e2e_commit: str | None = None,
) -> dict:
    doc = {
        "_source": "scripts/idmap_ab_report.py",
        "commit": commit,
        "main": "86c326830cd179fe11d941aa169c33e19d291ece",
    }
    if inproc:
        D = load(inproc)
        par = inproc_parity(D)
        st = {"dir": inproc.name, "job": job_facts(D, "inproc", commit), "parity": par}
        if par["ok"]:
            st["soundness"] = inproc_soundness(D)
            st["figures"] = inproc_figures(D)
        doc["inproc"] = st
    if server:
        D = load(server)
        par = server_parity(D)
        st = {"dir": server.name, "job": job_facts(D, "server", commit), "parity": par}
        if par["ok"]:
            st["figures"] = server_figures(D)
        doc["server"] = st
    if e2e:
        E = load(e2e)
        par = e2e_parity(E)
        job = job_facts(E, "server only=e2e", e2e_commit or commit)
        st = {"dir": e2e.name, "job": job, "parity": par, "rule": RULE}
        if par["ok"]:
            st["figures"] = e2e_figures(E)
            if server and doc["server"]["parity"]["ok"]:
                st["pooled_with_server"] = pooled(load(server), E)
        if e2e_commit:
            st["commit"] = e2e_commit  # the job script's commit; the C++ is the same as COMMIT's
        doc["e2e_second"] = st
    return doc


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("out", type=Path)
    b.add_argument("commit")
    b.add_argument("--inproc", type=Path)
    b.add_argument("--server", type=Path)
    b.add_argument("--e2e", type=Path)
    b.add_argument("--e2e-commit")
    c = sub.add_parser("check")
    c.add_argument("out", type=Path)
    c.add_argument("--inproc", type=Path)
    c.add_argument("--server", type=Path)
    c.add_argument("--e2e", type=Path)
    a = ap.parse_args(argv)
    stages = ("inproc", "server", "e2e_second")
    if a.cmd == "build":
        doc = build(a.commit, a.inproc, a.server, a.e2e, a.e2e_commit)
        a.out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({k: doc[k]["parity"]["ok"] for k in stages if k in doc}))
        return 0
    doc = json.loads(a.out.read_text())
    again = build(doc["commit"], a.inproc, a.server, a.e2e, doc.get("e2e_second", {}).get("commit"))
    for k in stages:
        if k in again:
            again[k]["dir"] = doc.get(k, {}).get("dir")
    same = json.dumps(again, sort_keys=True) == json.dumps(doc, sort_keys=True)
    print("same" if same else "differs")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
