#!/usr/bin/env python3
"""Pod-kill recovery split into phases (diagnostic beside k8s/podkill.sh).

    python3 k8s/podkill_phases.py --pod exchange-1 --kills 30 --out /tmp/phases.json

Each kill: `kubectl delete pod --wait=false`, then one `kubectl get pod` per poll
(every --poll-s) until a pod with a new uid is Ready. From the polls it records,
in seconds after the delete returned to the script's clock:

  old_not_ready  the old pod first seen not Ready (its container got SIGTERM)
  old_stopped    the old pod's container first seen terminated
  gone           the old uid first missing (pod object deleted)
  new_seen       a new uid first seen (the StatefulSet made the replacement)
  scheduled      the new pod first seen with a node
  running        its container first seen running (started)
  ready          its Ready condition first seen True: the recovery time

A phase not caught between two polls is null. Each kill also keeps the old
pod's uid and the delete's wall-clock time (`delete_unix_s`), to line it up
with `kubectl logs --timestamps`. Resolution is one poll plus one
kubectl round trip (`poll_rtt_s` records their median and max). Kubernetes'
own timestamps are whole seconds, so they are not used.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import statistics
import subprocess
import time

FIELDS = (
    "{.metadata.uid}|{.metadata.deletionTimestamp}|{.spec.nodeName}|"
    "{.status.containerStatuses[0].state}|"
    '{.status.conditions[?(@.type=="Ready")].status}'
)
PHASES = (
    "old_not_ready",
    "old_stopped",
    "gone",
    "new_seen",
    "scheduled",
    "running",
    "ready",
)


def get(pod: str) -> tuple[dict | None, float]:
    t0 = time.monotonic()
    r = subprocess.run(
        ["kubectl", "get", "pod", pod, "-o", f"jsonpath={FIELDS}"],
        capture_output=True,
        text=True,
    )
    rtt = time.monotonic() - t0
    if r.returncode != 0:
        return None, rtt
    uid, deleting, node, state, ready = (r.stdout.split("|") + [""] * 5)[:5]
    return {
        "uid": uid,
        "deleting": bool(deleting),
        "node": node,
        "running": '"running"' in state,
        "terminated": '"terminated"' in state,
        "ready": ready == "True",
    }, rtt


def one_kill(pod: str, poll_s: float, limit_s: float) -> tuple[dict, list[float]]:
    first, _ = get(pod)
    if first is None or not first["ready"]:
        raise SystemExit(f"{pod} is not Ready before the kill: {first}")
    old = first["uid"]
    subprocess.run(
        ["kubectl", "delete", "pod", pod, "--wait=false"],
        check=True,
        capture_output=True,
    )
    start = time.monotonic()
    wall = time.time()
    seen: dict[str, float | None] = dict.fromkeys(PHASES)
    rtts = []
    while True:
        s, rtt = get(pod)
        rtts.append(rtt)
        t = round(time.monotonic() - start, 3)

        def mark(name: str, t: float = t) -> None:
            if seen[name] is None:
                seen[name] = t

        if s is not None and s["uid"] == old:
            if not s["ready"]:
                mark("old_not_ready")
            if s["terminated"]:
                mark("old_stopped")
        else:
            mark("gone")
            if s is not None:
                mark("new_seen")
                if s["node"]:
                    mark("scheduled")
                if s["running"]:
                    mark("running")
                if s["ready"]:
                    mark("ready")
                    return {**seen, "old_uid": old, "delete_unix_s": round(wall, 3)}, rtts
        if t > limit_s:
            raise SystemExit(f"{pod}: no new Ready pod {limit_s} s after the delete: {seen}")
        time.sleep(poll_s)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--pod", default="exchange-1")
    p.add_argument("--kills", type=int, default=1)
    p.add_argument("--poll-s", type=float, default=0.02)
    p.add_argument("--settle-s", type=float, default=2.0)
    p.add_argument("--limit-s", type=float, default=120.0)
    p.add_argument("--label", default="")
    p.add_argument(
        "--rollout-unix-s",
        type=float,
        default=None,
        help="wall time the block's rollout finished (k8s/podkill_cell.sh), kept as is",
    )
    p.add_argument("--out", required=True)
    a = p.parse_args()
    kills, rtts = [], []
    load_before = os.getloadavg()[0]
    for k in range(a.kills):
        seen, r = one_kill(a.pod, a.poll_s, a.limit_s)
        kills.append(seen)
        rtts += r
        print(f"kill {k}: " + " ".join(f"{n}={seen[n]}" for n in PHASES), flush=True)
        time.sleep(a.settle_s)
    ready = [s["ready"] for s in kills]
    result = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "label": a.label,
        "rollout_done_unix_s": a.rollout_unix_s,
        "pod": a.pod,
        "platform": platform.platform(),
        "nproc": os.cpu_count(),
        "poll_s": a.poll_s,
        "settle_s": a.settle_s,
        "poll_rtt_s": {
            "median": round(statistics.median(rtts), 4),
            "max": round(max(rtts), 4),
        },
        "load_avg_1m_before": round(load_before, 2),
        "load_avg_1m_after": round(os.getloadavg()[0], 2),
        "kills": kills,
        "seconds": ready,
        "median_s": round(statistics.median(ready), 3),
        "max_s": max(ready),
    }
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)
    print(f"wrote {a.out}: median {statistics.median(ready):.3f} s, max {max(ready):.3f} s")


if __name__ == "__main__":
    main()
