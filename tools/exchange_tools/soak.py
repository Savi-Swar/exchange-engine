"""Soak: shards under steady load for hours; nothing dropped, nothing duplicated.

    uv run soak --input ../bench/flow_600k_24sym.bin --shards 3 --symbols 24 \
        --rate 2000 --hours 24 --out ../bench/results/soak-<ts>.json

Starts the shard servers, runs `loadgen --loops` (the flow repeated with fresh
order ids each pass) at a fixed offered rate for the requested time, and every
`--sample-min` minutes records each shard's resident memory, the load average
and the client's cumulative counters. At the end:

- dropped or duplicated: every request the client got a response for must be
  in exactly one shard's input log, so the shards' input counts must add up to
  the client's successful sends (and the client must see no errors, whose
  outcome would be unknown);
- determinism: every shard's input log, replayed, reproduces its event log
  byte for byte.

On a mismatch the result says where (`mismatch`, printed too): each shard's
logged count against what the flow routes to it over the completed loops, and
every order id a shard logged as new more than once, with its positions in
that shard's input log. A dropped order cannot be named: loadgen does not
record which ids it was answered for, only how many.

The logs are deleted after a clean check unless --keep-logs (a day at 2,000
orders/s is about 30 GB); a failed check keeps them.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import numpy as np
from exchange_sdk.machine import machine_state
from exchange_sdk.wire import MSG, NEW, REPLACE

from exchange_tools.bench import git_commit, machine_info, sha256
from exchange_tools.e2e import check_logs, shard_ports, start_shards, stop_shards
from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
PROGRESS = re.compile(r"progress (\d+) s: sent (\d+), accepted (\d+), rejects (\d+), errors (\d+)")


def rss_mb(pid: int) -> float | None:
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    try:
        return round(int(out.stdout.strip()) / 1024, 1)
    except ValueError:
        return None


def last_progress(log: Path) -> dict | None:
    hits = PROGRESS.findall(log.read_text(errors="replace")) if log.exists() else []
    if not hits:
        return None
    s, sent, acc, rej, err = (int(x) for x in hits[-1])
    return {"elapsed_s": s, "sent": sent, "accepted": acc, "rejects": rej, "errors": err}


DUP_CAP = 20  # ids listed per shard; the count covers the rest
POS_CAP = 5  # positions listed per id


def routed_per_shard(flow: Path, shards: int) -> list[int]:
    """Messages of one pass of the flow that loadgen sends each shard: every
    message goes to targets[symbol % shards], and a shard logs a symbol past
    --symbols too (after rejecting it as UnknownSymbol), so none is filtered."""
    n = [0] * shards
    for rec in MSG.iter_unpack(flow.read_bytes()):
        n[rec[4] % shards] += 1
    return n


# kind and order_id of a 48-byte Message (wire.MSG: "<BBBBIQQIIqq")
_KIND_ID = np.dtype(
    {"names": ["kind", "id"], "formats": ["u1", "<u8"], "offsets": [0, 8], "itemsize": MSG.size}
)
CHUNK = 1 << 16  # messages read at a time (3 MB)


def _chunks(inp: Path):
    """(position of the first message, structured kind/id view) per chunk of inp."""
    pos = 0
    with open(inp, "rb") as f:
        while buf := f.read(CHUNK * MSG.size):
            a = np.frombuffer(buf, dtype=_KIND_ID, count=len(buf) // MSG.size)
            yield pos, a
            pos += len(a)


def duplicate_ids(inp: Path) -> dict:
    """Order ids a shard's input log enters as new (a New, or a Replace's new id)
    more than once: up to DUP_CAP of them with their first POS_CAP positions.

    Pass 1 streams the file into one uint64 array of entered ids (8 bytes per
    message at most, sized from the file), sorts it in place and takes adjacent
    equal values; pass 2 streams again for positions, only if pass 1 found any.
    Peak memory stays near 9 bytes per message, so a day's shard log fits."""
    ids = np.empty(inp.stat().st_size // MSG.size, dtype=np.uint64)
    n = 0
    for _, a in _chunks(inp):
        new = a["id"][(a["kind"] == NEW) | (a["kind"] == REPLACE)]
        ids[n : n + len(new)] = new
        n += len(new)
    ids = ids[:n]
    ids.sort()
    same = ids[1:] == ids[:-1]
    rep = ids[1:][same]  # sorted; an id entered k times appears k - 1 times
    del ids, same
    dups = rep[np.concatenate(([True], rep[1:] != rep[:-1]))] if len(rep) else rep
    pos: dict[int, list[int]] = {int(k): [] for k in dups[:DUP_CAP]}
    if pos:
        want = np.fromiter(pos, dtype=np.uint64)
        for first, a in _chunks(inp):
            entered = (a["kind"] == NEW) | (a["kind"] == REPLACE)
            for i in np.flatnonzero(entered & np.isin(a["id"], want)):
                k = int(a["id"][i])
                if len(pos[k]) < POS_CAP:
                    pos[k].append(first + int(i))
    return {
        "total": int(len(dups)),
        "ids": [{"order_id": k, "positions": v} for k, v in pos.items()],
    }


def mismatch(
    root: Path, flow: Path, shards: int, loops: int, lg_res: dict, logs: list[dict]
) -> dict:
    """Where the answered and logged counts part: per shard, the logged count
    against what the flow sends it (exact only when every loop completed), and
    the ids it logged as new twice."""
    per_pass = routed_per_shard(flow, shards)
    complete = lg_res["messages"] == sum(per_pass) * loops
    out = []
    for i, x in enumerate(logs):
        sent = per_pass[i] * loops if complete else None
        out.append(
            {
                "shard": i,
                "sent": sent,
                "logged": x["messages"],
                "logged_minus_sent": None if sent is None else x["messages"] - sent,
                "duplicates": duplicate_ids(root / f"shard{i}" / "input.bin"),
            }
        )
    return {"all_loops_completed": complete, "client_errors": lg_res["errors"], "shards": out}


def describe_mismatch(m: dict) -> list[str]:
    lines = [
        f"MISMATCH client errors {m['client_errors']}; per-shard counts "
        + (
            "exact (every loop completed)"
            if m["all_loops_completed"]
            else "unavailable (loadgen did not complete every loop)"
        )
    ]
    for s in m["shards"]:
        lines.append(
            f"MISMATCH shard {s['shard']}: logged {s['logged']:,}, sent "
            + (
                "?"
                if s["sent"] is None
                else f"{s['sent']:,} (logged - sent {s['logged_minus_sent']:+,})"
            )
            + f", ids logged as new more than once: {s['duplicates']['total']}"
        )
        for d in s["duplicates"]["ids"]:
            lines.append(f"  order {d['order_id']} at input positions {d['positions']}")
    lines.append("MISMATCH a dropped order cannot be named (loadgen records counts, not ids)")
    return lines


def markdown(d: dict) -> str:
    c, m = d["check"], d["machine"]
    tl = d["timeline"]
    first = [x for x in tl[0]["rss_mb"] if x is not None] if tl else []
    last = [x for x in tl[-1]["rss_mb"] if x is not None] if tl else []
    hours = d["seconds"] / 3600
    lines = [
        f"Run `{d['_file']}`: {d['shards']} shards, {fmt(hours, 1, 'none')} hours at "
        f"{d['offered_rate']:,} "
        f"orders/s offered, commit `{d['commit'][:7]}`, "
        f"load average {m.get('load_avg_1m')} at start.",
        "",
        "| metric | value |",
        "|---|---:|",
        f"| orders sent and answered | {c['client_ok']:,} |",
        f"| orders in the shards' input logs | {c['logged']:,} |",
        f"| dropped (answered but not logged) or duplicated (logged twice) | "
        f"{abs(c['client_ok'] - c['logged'])} |",
        f"| client errors (outcome unknown) | {c['client_errors']} |",
        f"| shard logs reproduced by replay | {c['reproduced']}/{d['shards']} |",
        f"| achieved rate | {fmt(d['achieved_rate'], 0, 'high', grouping=True)} orders/s |",
    ]
    if first and last:
        lines.append(
            f"| shard resident memory, first sample to last (max shard) | "
            f"{fmt(max(first), 0, 'low', grouping=True)} MB "
            f"to {fmt(max(last), 0, 'low', grouping=True)} MB |"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--build", type=Path, default=REPO / "build")
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--shards", type=int, default=3)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--rate", type=int, default=2000)
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--sample-min", type=float, default=10.0)
    ap.add_argument(
        "--base-port",
        type=int,
        help="shard i on base + i, the whole block checked free first "
        "(default: a free port per shard)",
    )
    ap.add_argument("--logs", type=Path)
    ap.add_argument("--keep-logs", action="store_true")
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    server = a.build / "src" / "server" / "exchange_server"
    loadgen = a.build / "src" / "server" / "loadgen"
    replay = a.build / "src" / "replay" / "replay"
    n = a.input.stat().st_size // 48
    loops = max(1, math.ceil(a.rate * a.hours * 3600 / n))
    root = a.logs or Path(tempfile.mkdtemp(prefix="soak-"))
    machine = machine_info()
    ports = shard_ports(a.shards, a.base_port)
    procs = start_shards(server, a.shards, a.symbols, ports, root, "fast", False)
    targets = ",".join(f"127.0.0.1:{p}" for p in ports)
    lg_log, lg_json = root / "loadgen.log", root / "loadgen.json"
    t0 = time.monotonic()
    with open(lg_log, "w") as err:
        lg = subprocess.Popen(
            [
                str(loadgen),
                "--targets",
                targets,
                "--input",
                str(a.input),
                "--rate",
                str(a.rate),
                "--loops",
                str(loops),
                "--progress-s",
                "60",
                "--json",
                str(lg_json),
            ],
            stderr=err,
            stdout=subprocess.DEVNULL,
        )
        timeline = []
        next_sample = t0
        while lg.poll() is None:
            if time.monotonic() >= next_sample:
                st = machine_state()
                timeline.append(
                    {
                        "elapsed_s": round(time.monotonic() - t0),
                        "rss_mb": [rss_mb(p.pid) for p in procs],
                        "load_avg": st.get("load_avg"),
                        "client": last_progress(lg_log),
                    }
                )
                print(json.dumps(timeline[-1]), flush=True)
                next_sample += a.sample_min * 60
            time.sleep(1)
    seconds = time.monotonic() - t0
    time.sleep(0.5)  # shards flush their logs every 200 ms
    stop_shards(procs)
    lg_res = json.loads(lg_json.read_text())
    logs = check_logs(replay, root, a.shards, a.symbols)
    ok = lg_res["messages"] - lg_res["errors"]
    logged = sum(x["messages"] for x in logs)
    d = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(REPO),
        "machine": machine,
        "machine_after": machine_state(),
        "input_name": a.input.name,
        "input_sha256": sha256(a.input),
        "shards": a.shards,
        "symbols": a.symbols,
        "offered_rate": a.rate,
        "loops": loops,
        "seconds": round(seconds, 1),
        "achieved_rate": round(lg_res["messages"] / seconds, 1),
        "loadgen": lg_res,
        "timeline": timeline,
        "shard_logs": logs,
        "check": {
            "client_ok": ok,
            "client_errors": lg_res["errors"],
            "logged": logged,
            "reproduced": sum(1 for x in logs if x["reproduced"]),
        },
    }
    c = d["check"]
    good = c["client_ok"] == c["logged"] and c["client_errors"] == 0 and c["reproduced"] == a.shards
    if not good:
        d["logs_kept_at"] = str(root)
        if a.out:  # written before the scan, so a failure there cannot lose the result
            a.out.write_text(json.dumps(d, indent=1))
        d["mismatch"] = mismatch(root, a.input, a.shards, loops, lg_res, logs)
        for line in describe_mismatch(d["mismatch"]):
            print(line, flush=True)
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    d["_file"] = a.out.name if a.out else "soak"
    print(markdown(d))
    if good and not a.keep_logs and not a.logs:
        shutil.rmtree(root, ignore_errors=True)
    return 0 if good else 1


if __name__ == "__main__":
    raise SystemExit(main())
