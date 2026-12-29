#!/usr/bin/env python3
"""The 3-shard gRPC cell on the M4 with the frozen void-and-replace rule.

bench/predictions/2026-12-29-m4-grpc-submsec.md

  m4_grpc_submsec.py --build build --input bench/flow_3m_24sym.bin --out OUT/RESULT.json
      --void-log OUT/void.jsonl --replace-max 3 --mode stream --repeat 3 --gate 0.5
      --gate-cap-s 600 --client 'cb1conn=...' --client 'cb1sleep=...'

Runs scripts/m4_3shard.py's run_once in its rotated-block order (for two clients, ABBA
over 3 blocks: 12 runs) with --indexing-detail on, and then the replacement runs the rule
calls for. The rule, new to that prediction (the #3 and sleep-pacing predictions had none):

  - After each run, the void decision is taken from that run's CPU, power and soundness
    fields only (`quiet_view`), by the pinned quiet scorer's own per-run test
    (scripts/m4_grpc_quiet_score.py per_run). `decide` refuses any other field, so it
    never receives a latency figure.
  - A run is void when it is sound and not quiet. An unsound run is never void and never
    replaced.
  - A void run's cell (its block, client and arm) gets one replacement run, appended
    after the 12 in the order the voids happened. A void replacement is itself void and
    queues another. At most --replace-max replacements in all.
  - The decision is written to --void-log (one JSON line, flushed and fsynced) before the
    run's row is written to --out and before the next run starts. Nothing here prints
    or reads a latency figure; the row's loadgen JSON is parsed by run_once, as in every
    earlier run of the harness.

The result is m4_3shard's doc() with each row's `seq`, `void`, `replaces` and `decision`,
and the rule's settings. Written after every run; an external stop leaves a partial file,
which is not scored. Score with scripts/m4_grpc_submsec_score.py build|check.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import m4_3shard as h  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "m4_grpc_quiet_score", Path(__file__).with_name("m4_grpc_quiet_score.py")
)
q = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(q)

MARKER = ".metadata_never_index"
VOID_RULE = (
    "a sound run that is not quiet (the quiet scorer's per_run on CPU, power and soundness "
    "fields only) is void; its cell gets one replacement after the 12, in the order the "
    "voids happened, at most replace_max in all; unsound runs are never replaced"
)

# The only fields the void decision sees: no latency figure.
VIEW_KEYS = {
    "arm",
    "error",
    "loadgen",
    "logs_replay_identical",
    "cool_down",
    "foreign",
    "spotlight",
    "machine_before",
    "machine_after",
}
LOADGEN_KEYS = ("achieved_rate", "errors", "streams_failed", "status_frames")
FOREIGN_KEYS = ("cores", "max_process_cores", "max_process_category")
COOL_KEYS = ("waited_s", "cpubusy", "limit", "cap_s", "quiet_gate_met")


def quiet_view(row: dict) -> dict:
    """The run's CPU, power and soundness fields, and nothing else."""
    lg, fg, sp = row.get("loadgen"), row.get("foreign"), row.get("spotlight")
    cd = row.get("cool_down")
    view = {
        "arm": row.get("arm"),
        "loadgen": None if lg is None else {k: lg.get(k) for k in LOADGEN_KEYS},
        "logs_replay_identical": row.get("logs_replay_identical"),
        "cool_down": None if cd is None else {k: cd.get(k) for k in COOL_KEYS},
        "foreign": None if fg is None else {k: fg.get(k) for k in FOREIGN_KEYS},
        "spotlight": None if sp is None else {"cores": sp.get("cores")},
        "machine_before": {"power": (row.get("machine_before") or {}).get("power")},
        "machine_after": {"power": (row.get("machine_after") or {}).get("power")},
    }
    if "error" in row:
        view["error"] = row["error"]
    return view


def decide(view: dict, offered: float) -> dict:
    """The void decision from quiet_view() alone. Any other field is refused."""
    extra = set(view) - VIEW_KEYS
    lg = view.get("loadgen") or {}
    extra |= {f"loadgen.{k}" for k in set(lg) - set(LOADGEN_KEYS)}
    extra |= {f"foreign.{k}" for k in set(view.get("foreign") or {}) - set(FOREIGN_KEYS)}
    extra |= {f"cool_down.{k}" for k in set(view.get("cool_down") or {}) - set(COOL_KEYS)}
    extra |= {f"spotlight.{k}" for k in set(view.get("spotlight") or {}) - {"cores"}}
    for m in ("machine_before", "machine_after"):
        extra |= {f"{m}.{k}" for k in set(view.get(m) or {}) - {"power"}}
    if extra:
        raise ValueError(f"the void decision sees only quiet_view(): {sorted(extra)}")
    r = q.per_run({**view, "block": None, "client": None, "run": None}, offered, [])
    fg, cd = view.get("foreign") or {}, view.get("cool_down") or {}
    return {
        "sound": r["sound"],
        "quiet": r["quiet"],
        "void": r["sound"] and not r["quiet"],
        "fields": {
            "cool_down_cpubusy": cd.get("cpubusy"),
            "quiet_gate_met": cd.get("quiet_gate_met"),
            "foreign_cores": fg.get("cores"),
            "foreign_max_process_cores": fg.get("max_process_cores"),
            "indexing_cores": (view.get("spotlight") or {}).get("cores"),
            "ac_power": r["ac_power"],
        },
    }


def log_decision(path: Path, line: dict) -> None:
    with path.open("a") as f:
        f.write(json.dumps(line) + "\n")
        f.flush()
        os.fsync(f.fileno())


def markers(a) -> dict:
    """The no-index marker in the build dir, the output's dir and the input's own dir
    (a file in each folder; no system setting). Records that each exists."""
    out = {}
    for key, d in (("build", a.build), ("out", a.out.parent), ("input", a.input.parent)):
        (d / MARKER).touch()
        out[key] = (d / MARKER).exists()
    return out


def doc(a, order, rows, replacements, marks) -> dict:
    d = h.doc(a, order, rows)
    d.update(
        harness="scripts/m4_grpc_submsec.py",
        indexing_detail=True,
        replace_max=a.replace_max,
        void_rule=VOID_RULE,
        replacements=replacements,
        void_log=a.void_log.name,
        no_index_markers=marks,
    )
    return d


def run(a) -> int:
    order = h.client_order(list(a.clients), a.repeat)
    plan = [(b, c, arm, None) for b, c, arm in order]  # (block, client, arm, replaces)
    rows: list[dict] = []
    replacements: list[list[int]] = []
    marks = markers(a)
    offered = float(a.rate)
    work = Path(tempfile.mkdtemp(prefix="m4_3shard-"))
    (work / MARKER).touch()
    count: dict[tuple[str, str], int] = {}
    try:
        i = 0
        while i < len(plan):
            block, client, arm, replaces = plan[i]
            idx = count.get((client, arm), 0)
            count[(client, arm)] = idx + 1
            try:
                r = h.run_once(a, arm, idx, work, client, a.clients.get(client, ()))
            except Exception as e:  # noqa: BLE001 - a failed run is a row (no rerun)
                msg = str(e).replace(str(Path.home()), "~")[:300]
                r = {"arm": arm, "run": idx, "error": f"{type(e).__name__}: {msg}"}
            r.update(client=client, block=block, seq=i, replaces=replaces)
            dec = decide(quiet_view(r), offered)
            queue = dec["void"] and len(plan) - len(order) < a.replace_max
            log_decision(
                a.void_log,
                {
                    "seq": i,
                    "block": block,
                    "client": client,
                    "arm": arm,
                    "replaces": replaces,
                    **dec,
                    "replacement_queued": queue,
                    "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                },
            )
            print(
                f"run {i} block {block} {client} {arm}: sound {dec['sound']}, quiet "
                f"{dec['quiet']}, void {dec['void']}, replacement queued {queue}; "
                f"{dec['fields']}",
                flush=True,
            )
            if queue:
                plan.append((block, client, arm, i))
                replacements.append([i, len(plan) - 1])
            r["void"], r["decision"] = dec["void"], dec
            rows.append(r)
            a.out.write_text(json.dumps(doc(a, order, rows, replacements, marks), indent=1) + "\n")
            i += 1
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--void-log", type=Path, required=True)
    ap.add_argument("--replace-max", type=int, required=True)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--rate", type=float, default=150000)
    ap.add_argument("--warmup", type=int, default=30000)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--no-cool-down", dest="cool_down", action="store_false")
    ap.add_argument("--gate", type=float, default=1.5)
    ap.add_argument("--gate-cap-s", type=float, default=180)
    ap.add_argument("--mode", default="stream", choices=["binary", "stream", "unary"])
    ap.add_argument("--loadgen-args", default="")
    ap.add_argument("--client", action="append", default=[], metavar="NAME=ARGS")
    a = ap.parse_args(argv)
    a.t_start = time.monotonic()
    a.indexing_detail = True
    a.build, a.input, a.out = a.build.resolve(), a.input.resolve(), a.out.resolve()
    a.void_log = a.void_log.resolve()
    if a.void_log.exists():
        ap.error(f"{a.void_log.name} exists: one window, one log")
    a.loadgen_args = a.loadgen_args.split()
    clients: dict[str, list[str]] = {}
    for c in a.client:
        name, sep, args = c.partition("=")
        if not sep or not name.isidentifier() or name in clients:
            ap.error(f"--client {c!r}: want NAME=ARGS, each NAME once")
        clients[name] = args.split()
    a.clients = clients
    return run(a)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
