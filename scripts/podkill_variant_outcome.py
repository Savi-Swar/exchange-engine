#!/usr/bin/env python3
"""The committed result of the pod-kill variant run: the runner's score JSON with its raw
identifiers replaced, plus the outcome's aggregates.

  podkill_variant_outcome.py build RUNNER_SCORE.json JOBS.tsv OUT.json [--independent TEXT]
  podkill_variant_outcome.py check OUT.json

`build` reads the score JSON the run's score job uploaded and the run's jobs
(name, run_attempt, conclusion: tab-separated, from the Actions API). It replaces every pod
uid, container id, generated pod-name suffix and the kind node's name in "raw" by a stable
stand-in (one-to-one: the same id gets the same stand-in throughout and no two ids share one, so
every claim scores the same),
then adds "outcome": the jobs' attempt numbers, the kind versions drawn, the kills without
containerd times, the overlap read on both clocks, and kills at 5 s or more per runner CPU
model (description only), and --independent's note (who else scored the run). Nothing per kill, per pod or per node is added. `check`
recomputes the outcome block from "raw" and the scorer's figures with
scripts/podkill_variant_score.py and exits 1 if anything differs.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "podkill_variant_score", REPO / "scripts" / "podkill_variant_score.py"
)
pv = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pv)

NODE = "pk-control-plane"  # the kind node's name (k8s/podkill_variant_cell.sh, cluster pk)
GENERATED = re.compile(r"^(?P<base>.+?)(?:-[a-z0-9]{8,10})?-[a-z0-9]{5}$")
UID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# A generated pod-name suffix: Kubernetes' random strings use this alphabet (no vowels), 5
# characters for the pod, 8 to 10 for a ReplicaSet's hash before it.
SUFFIX = re.compile(r"-[bcdfghjklmnpqrstvwxz2456789]{5}(?![\w-])")
DIGESTS = ("image", "runner_score_sha256")  # content digests, not identifiers
CID = re.compile(r"(?<![0-9a-f:])[0-9a-f]{64}(?![0-9a-f])")


def pod_base(name: str) -> str:
    if name.endswith("-" + NODE):
        return name[: -len(NODE) - 1]
    m = GENERATED.match(name)
    return m.group("base") if m else name


def redact(raw: dict) -> dict:
    """Stand-ins for uids, container ids and generated pod names; times and values as they
    were. One map for the whole file, so a replacement's uid still matches its events."""
    raw = json.loads(json.dumps(raw))
    uids: dict[str, str] = {}
    cids: dict[str, str] = {}

    def u(x):
        return None if x is None else uids.setdefault(x, f"uid-{len(uids) + 1}")

    for c in sorted(raw, key=int):
        for name in raw[c]["cell"].get("blocks", []):
            b = raw[c]["blocks"].get(name)
            if b is None:
                continue
            for k in b.get("kills", []):
                for f in ("old_uid", "new_uid"):
                    if f in k:
                        k[f] = u(k[f])
                if k.get("old_container_id") is not None:
                    k["old_container_id"] = cids.setdefault(
                        k["old_container_id"], f"container-{len(cids) + 1}"
                    )
            node = b.get("node")
            if not node:
                continue
            reqs, seen = {}, {}
            for key, v in node.get("pod_cpu_requests", {}).items():
                ns, _, pod = key.partition("/")
                base = f"{ns}/{pod_base(pod)}"
                seen[base] = seen.get(base, 0) + 1
                reqs[base if seen[base] == 1 else f"{base}-{seen[base]}"] = v
            node["pod_cpu_requests"] = reqs
            for e in node.get("failed_scheduling", []):
                e["pod"] = pod_base(e["pod"]) if e.get("pod") else e.get("pod")
                e["uid"] = u(e.get("uid"))
    for m in (uids, cids):  # one-to-one: no two ids share a stand-in
        assert len(set(m.values())) == len(m)
    return raw


def identifying(x: str) -> bool:
    return bool(NODE in x or UID.search(x) or CID.search(x) or SUFFIX.search(x))


def identifiers_left(doc: dict) -> list[str]:
    """Node names, uids, container ids and generated pod-name suffixes anywhere in the file,
    in keys as well as values (content digests excepted)."""
    out = []

    def walk(x, path):
        if isinstance(x, dict):
            for k, v in x.items():
                if identifying(k):
                    out.append(f"{path}.<key {k}>")
                if k not in DIGESTS:
                    walk(v, f"{path}.{k}")
        elif isinstance(x, list):
            for i, v in enumerate(x):
                walk(v, f"{path}.{i}")
        elif isinstance(x, str) and identifying(x):
            out.append(path)

    walk(doc, "")
    return out


def overlap_clocks(raw: dict) -> dict:
    """dep500's overlap on both clocks, and the API poll's stop against containerd's exit
    event: aggregates over the 192 kills (first kills apart)."""
    rows = []
    for b in pv.blocks_of(raw):
        if b["arm"] != "dep500":
            continue
        for i, k in enumerate(b["block"]["kills"]):
            poll, jour = pv.overlaps(k)
            stop = k["old_stopped"] if k.get("old_stopped") is not None else k.get("gone")
            ex = (k.get("containerd") or {}).get("old_exit_s")
            lag = pv.ms(stop - ex) if stop is not None and ex is not None else None
            rows.append((i == 0, poll, jour, lag))
    lags = [r[3] for r in rows if r[3] is not None]
    first = [r[3] for r in rows if r[0] and r[3] is not None]
    return {
        "kills": len(rows),
        "api_poll_max_s": max(r[1] for r in rows),
        "containerd_exit_max_s": max(r[2] for r in rows),
        "w_s": max(max(r[1] for r in rows), max(r[2] for r in rows)),
        "old_outlived_ready_api_poll": sum(1 for r in rows if r[1] > 0),
        "old_outlived_ready_containerd_exit": sum(1 for r in rows if r[2] > 0),
        "api_stop_after_containerd_exit": sum(1 for x in lags if x > 0),
        "api_stop_minus_containerd_exit_s": {
            "min": min(lags),
            "median": statistics.median(lags),
            "max": max(lags),
            "first_kills_median": statistics.median(first),
        },
    }


def over_target_by_model(raw: dict) -> dict:
    out: dict[str, dict] = {}
    for b in pv.blocks_of(raw):
        model = raw[str(b["cell"])]["cell"].get("cpu_model", "").strip()
        m = out.setdefault(model, {"cells": [], "kills": {}, "at_or_over_5_s": {}})
        if b["cell"] not in m["cells"]:
            m["cells"].append(b["cell"])
        ks = b["block"]["kills"]
        m["kills"][b["arm"]] = m["kills"].get(b["arm"], 0) + len(ks)
        m["at_or_over_5_s"][b["arm"]] = m["at_or_over_5_s"].get(b["arm"], 0) + sum(
            1 for k in ks if k["ready"] >= pv.TARGET_S
        )
    return out


def sts_wait_margin(raw: dict) -> float:
    """Claim 4's smallest margin: the StatefulSet arms' sandbox start minus the old
    container's StopContainer return, over all their kills (s)."""
    return min(
        pv.ms(k["containerd"]["new_sandbox_s"] - k["containerd"]["old_stop_returned_s"])
        for b in pv.blocks_of(raw)
        if b["arm"] != "dep500"
        for k in b["block"]["kills"]
    )


def other_failed_scheduling(raw: dict) -> dict:
    """The FailedScheduling events claim 7 does not count, by pod (stand-in base name)."""
    out: dict[str, int] = {}
    for b in pv.blocks_of(raw):
        if b["arm"] == "dep500":
            for e in b["block"]["node"]["failed_scheduling"]:
                out[e["pod"]] = out.get(e["pod"], 0) + 1
    return dict(sorted(out.items()))


def outcome(
    doc: dict, jobs: list[dict], runner_sha256: str, independent: str | None = None
) -> dict:
    raw = doc["raw"]
    return {
        "runner_score_sha256": runner_sha256,
        "independent_score": independent,
        "jobs": jobs,
        "all_jobs_first_attempt": all(j["run_attempt"] == 1 for j in jobs),
        "kind_versions": sorted({raw[c]["cell"].get("kind_version") for c in raw}),
        "kills_total": sum(len(b["block"]["kills"]) for b in pv.blocks_of(raw)),
        "kills_without_containerd_times": pv.kills_without_times(pv.blocks_of(raw)),
        "overlap": overlap_clocks(raw),
        "sts_sandbox_after_old_stop_min_s": sts_wait_margin(raw),
        "dep500_other_failed_scheduling_by_pod": other_failed_scheduling(raw),
        "at_or_over_5_s_by_cpu_model": over_target_by_model(raw),
    }


def derived(doc: dict) -> dict:
    o = outcome(
        doc,
        doc["outcome"]["jobs"],
        doc["outcome"]["runner_score_sha256"],
        doc["outcome"].get("independent_score"),
    )
    return {k: v for k, v in o.items()}


def main(argv: list[str]) -> int:
    if len(argv) in (4, 6) and argv[0] == "build":
        src, jobs_tsv, out = Path(argv[1]), Path(argv[2]), Path(argv[3])
        independent = argv[5] if len(argv) == 6 and argv[4] == "--independent" else None
        body = src.read_bytes()
        doc = json.loads(body)
        jobs = []
        for line in jobs_tsv.read_text().splitlines():
            name, attempt, status, conclusion = line.split("\t")[:4]
            jobs.append({"job": name, "run_attempt": int(attempt), "conclusion": conclusion})
        doc["raw"] = redact(doc["raw"])
        again = pv.score(doc["raw"], doc["run"], doc["commit"])
        bad = [k for k in again if again[k] != doc.get(k)]
        if bad:
            print(f"redaction changed the score: {bad}", file=sys.stderr)
            return 1
        doc["outcome"] = outcome(doc, jobs, hashlib.sha256(body).hexdigest(), independent)
        left = identifiers_left(doc)
        if left:
            print(f"identifiers left: {left[:5]}", file=sys.stderr)
            return 1
        out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({k: v for k, v in doc["outcome"].items() if k != "jobs"}, indent=1))
        return 0
    if len(argv) == 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        again = pv.score(doc["raw"], doc["run"], doc["commit"])
        bad = [k for k in again if again[k] != doc.get(k)]
        if derived(doc) != doc["outcome"]:
            bad.append("outcome")
        if identifiers_left(doc):
            bad.append("identifiers")
        if bad:
            print(f"differs: {bad}")
            return 1
        print("ok")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
