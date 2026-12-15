#!/usr/bin/env python3
"""The auction service's ceiling per layer, from auction_ceiling.py runs.

  auction_ceiling_report.py build OUT.json COMMIT DOC LOG [LOG...]   logs -> result
  auction_ceiling_report.py check RESULT.json                        recompute `summary`

Each log prints the commit it built after BUILD_OK and one auction_ceiling.py
result between ==CEIL_JSON_BEGIN and ==CEIL_JSON_END.

Per runner:
- inproc: one process's auctions/s, and the aggregate with one process per CPU.
- grpc: the ceiling, the highest achieved rate over every cell (offered rate by
  loadgen thread count) with no errors and rc 0; and, in that cell, the server's,
  the load generator's and the machine's CPU, as cores and per auction.
- cores_for_1m: what 1M auctions/s would cost in CPU at that cell's cost per
  auction (server plus load generator), and with the core alone.
- threads_alive_share_of_server_cpu: over the gRPC rounds that recorded threads,
  the share of the server's CPU used by threads still alive at the round's end.
- forks_per_auction: the machine's process and thread creations per auction.
- perf: for each sampled round, the server's samples by library.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path


def summarize(result: dict) -> dict:
    rounds = result["rounds"]
    inproc = [r for r in rounds if r["layer"] == "inproc"]
    grpc = [
        r
        for r in rounds
        if r["layer"] == "grpc" and r["rc"] == 0 and r["errors"] == 0 and r["ok"]
    ]
    out: dict = {"cpu_model": result["cpu_model"], "cpus": result["cpus"]}
    if inproc:
        one = next(r for r in inproc if r["processes"] == 1)
        full = max(inproc, key=lambda r: r["processes"])
        out["inproc"] = {
            "one_process_per_s": one["aggregate_per_s"],
            "one_process_cpu_us_per_auction": one["cpu_us_per_auction"],
            "processes": full["processes"],
            "aggregate_per_s": full["aggregate_per_s"],
            "aggregate_busy_cores": full["machine_busy_cores"],
        }
    if grpc:
        top = max(grpc, key=lambda r: r["achieved_per_s"])
        cost = top["server_cpu_us_per_auction"] + top["loadgen_cpu_us_per_auction"]
        out["grpc"] = {
            "ceiling_per_s": top["achieved_per_s"],
            "at_offered_per_s": top["offered_per_s"],
            "at_threads": top["threads"],
            "rtt_p99_us": top["rtt_us"]["p99"],
            "server_cores": top["server_cpu_cores"],
            "loadgen_cores": top["loadgen_cpu_cores"],
            "machine_busy_cores": top["machine_busy_cores"],
            "server_cpu_us_per_auction": top["server_cpu_us_per_auction"],
            "loadgen_cpu_us_per_auction": top["loadgen_cpu_us_per_auction"],
            "rounds": len(grpc),
        }
        out["cores_for_1m"] = {
            "grpc_server_and_loadgen": round(cost, 1),  # us per auction = cores at 1M/s
            "grpc_server_only": round(top["server_cpu_us_per_auction"], 1),
        }
        if inproc:
            out["cores_for_1m"]["inproc_core"] = round(
                out["inproc"]["one_process_cpu_us_per_auction"], 2
            )
    alive = [
        round(
            sum(v["cores"] for v in r["server_threads"].values())
            / r["server_cpu_cores"],
            3,
        )
        for r in grpc
        if r.get("server_threads") and r["server_cpu_cores"]
    ]
    if alive:
        out["threads_alive_share_of_server_cpu"] = [min(alive), max(alive)]
    forks = [
        r["forks_per_auction"] for r in grpc if r.get("forks_per_auction") is not None
    ]
    if forks:
        out["forks_per_auction"] = [min(forks), max(forks)]
    prof = [perf_shares(r) for r in grpc if r.get("perf") and r["perf"].get("by_dso")]
    if prof:
        out["perf"] = prof
    return out


def perf_shares(r: dict) -> dict:
    """perf's share of the server's samples by library (DSOs under 0.5% unlisted)."""
    shares: dict[str, float] = {}
    for line in r["perf"]["by_dso"]:
        pct, _, dso = line.strip().partition("%")
        dso = dso.strip()
        key = (
            "kernel" if dso == "[kernel.kallsyms]"
            else "absl" if dso.startswith("libabsl_")
            else "grpc" if dso.startswith(("libgrpc", "libgpr"))
            else "libc" if dso.startswith("libc.so")
            else "auction_server" if dso == "auction_server"
            else "other"
        )  # fmt: skip
        shares[key] = round(shares.get(key, 0.0) + float(pct), 2)
    return {
        "offered_per_s": r["offered_per_s"],
        "threads": r["threads"],
        "rep": r["rep"],
        "shares": shares,
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text(errors="replace")
            blocks = re.findall(
                r"==CEIL_JSON_BEGIN\n(.*?)\n==CEIL_JSON_END", text, re.S
            )
            if len(blocks) != 1:
                raise SystemExit(f"{log}: {len(blocks)} results, want 1")
            result = json.loads(blocks[0])
            if result.get("partial"):
                raise SystemExit(f"{log}: the result is partial")
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            rc = re.findall(r"^--- rc=(\d+)", text, re.M)
            x = {
                "run": p.parent.parent.name,
                "built_commit": built.group(1) if built else None,
                "command_rc": int(rc[-1]) if rc else None,
                "result": result,
                "summary": summarize(result),
            }
            s = x["summary"]
            one = s.get("inproc", {}).get("one_process_per_s")
            print(x["run"], s["cpu_model"], one, s.get("grpc", {}).get("ceiling_per_s"))
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if summarize(x["result"]) != x["summary"]]
        print("summaries match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
