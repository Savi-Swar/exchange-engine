"""Exploration only (profile/try-compete-orders-split, never merged).

Measures what a mid-day job boundary would carry and cost, on a day's shard logs:

    python3 -I scripts/try_carry_probe.py count  <day.json> <logroot> <out.json>
    python3 -I scripts/try_carry_probe.py replay <replay-bin> <logroot> <out.json> [--max-open-orders K]

count:  per shard, messages by kind (New, Cancel, Replace, Status) per bot kind (from
        the day JSON's leaderboard), event counts, file sizes.
replay: per shard, time `replay input.bin` from empty and compare its events with
        events.bin byte for byte (the check a resumed shard would run at startup).
"""

from __future__ import annotations

import collections
import json
import struct
import subprocess
import sys
import time
from pathlib import Path

MSG = struct.Struct("<BBBBIQQIIqq")
KINDS = {0: "new", 1: "cancel", 2: "replace", 3: "status"}


def count(day_json: str, logroot: str, out: str) -> None:
    day = json.loads(Path(day_json).read_text())
    kind_of = {r["account"]: r["kind"] for r in day["leaderboard"]}
    by_kind: dict[str, collections.Counter] = collections.defaultdict(
        collections.Counter
    )
    shards = {}
    for d in sorted(Path(logroot).glob("shard*")):
        inp, ev = d / "input.bin", d / "events.bin"
        if not inp.exists():
            continue
        data = inp.read_bytes()
        per = collections.Counter()
        for off in range(0, len(data) - len(data) % 48, 48):
            k, _s, _t, _f, _sym, oid, _orig, acct, _r, _px, _q = MSG.unpack_from(
                data, off
            )
            who = kind_of.get(acct)
            if who is None:
                issuer = oid >> 48
                who = kind_of.get(issuer, "fixgw" if issuer >= 0xFF00 else "unmapped")
            by_kind[who][KINDS.get(k, str(k))] += 1
            per[KINDS.get(k, str(k))] += 1
        shards[d.name] = {
            "input_bytes": inp.stat().st_size,
            "events_bytes": ev.stat().st_size if ev.exists() else None,
            "messages": len(data) // 48,
            "events": ev.stat().st_size // 48 if ev.exists() else None,
            "by_msg_kind": dict(per),
        }
    rows = {}
    for who, c in sorted(by_kind.items(), key=lambda x: -sum(x[1].values())):
        tot = sum(c.values())
        rows[who] = {
            **dict(c),
            "messages": tot,
            "new_share": round(c["new"] / tot, 4) if tot else None,
        }
    msgs = sum(s["messages"] for s in shards.values())
    news = sum(s["by_msg_kind"].get("new", 0) for s in shards.values())
    res = {
        "messages": msgs,
        "new": news,
        "new_share": round(news / msgs, 4) if msgs else None,
        "events": sum(s["events"] or 0 for s in shards.values()),
        "by_bot_kind": rows,
        "shards": shards,
        "day_json_messages": day.get("messages"),
        "day_json_new_orders": day.get("new_orders"),
    }
    Path(out).write_text(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1))


def replay(binary: str, logroot: str, out: str, extra: list[str]) -> None:
    res = {}
    for d in sorted(Path(logroot).glob("shard*")):
        inp, ev = d / "input.bin", d / "events.bin"
        if not inp.exists():
            continue
        t0 = time.monotonic()
        p = subprocess.run(
            [
                binary,
                str(inp),
                "--symbols",
                "8",
                *extra,
                "--out",
                str(d / "probe-re.bin"),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        wall = time.monotonic() - t0
        same = (
            p.returncode == 0 and (d / "probe-re.bin").read_bytes() == ev.read_bytes()
        )
        res[d.name] = {
            "rc": p.returncode,
            "wall_s": round(wall, 3),
            "messages": inp.stat().st_size // 48,
            "identical": same,
            "stderr_tail": p.stderr[-400:],
        }
        (d / "probe-re.bin").unlink(missing_ok=True)
    Path(out).write_text(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1))
    if not all(r["identical"] for r in res.values()) or not res:
        sys.exit(1)


if __name__ == "__main__":
    if sys.argv[1] == "count":
        count(*sys.argv[2:5])
    elif sys.argv[1] == "replay":
        replay(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5:])
    else:
        raise SystemExit("count | replay")
