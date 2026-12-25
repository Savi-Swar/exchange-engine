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

--selector LABELS (bench/predictions/2026-12-25-podkill-deployments.md) polls the
pods a label selector matches instead of one pod by name, one `kubectl get pods -l`
per poll, so a replacement with a new name (a Deployment's) is found too. The old pod
is the one Ready pod before the delete; the replacement is the first uid that was not
there before it. The phases mean the same, and the kill ends when the replacement is
Ready and the old pod is gone (a Deployment's replacement can be Ready first). Each
kill also keeps the replacement's uid, the old container's id, and the first and last
poll that saw the replacement Unschedulable (its PodScheduled condition).
--journal-node NODE then reads the node's containerd journal once, after the block's
kills, and keeps per kill only these times (s after the delete): the old container's
StopContainer call, its exit event and StopContainer's return, and the replacement's
RunPodSandbox call. --node-facts keeps the node's allocatable CPU, every pod's CPU
request, and the FailedScheduling events (involved pod and count).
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


SEL_FIELDS = (
    "{range .items[*]}{.metadata.uid}|{.metadata.deletionTimestamp}|{.spec.nodeName}|"
    "{.status.containerStatuses[0].state}|"
    '{.status.conditions[?(@.type=="Ready")].status}|'
    '{.status.conditions[?(@.type=="PodScheduled")].reason}|'
    '{.status.containerStatuses[0].containerID}|{.metadata.name}{"\\n"}{end}'
)


def parse_pods(out: str) -> dict:
    """`kubectl get pods -o jsonpath=SEL_FIELDS` output -> {uid: state}."""
    pods = {}
    for line in out.splitlines():
        f = (line.split("|") + [""] * 8)[:8]
        if not f[0]:
            continue
        pods[f[0]] = {
            "deleting": bool(f[1]),
            "node": f[2],
            "running": '"running"' in f[3],
            "terminated": '"terminated"' in f[3],
            "ready": f[4] == "True",
            "unschedulable": f[5] == "Unschedulable",
            "container_id": f[6].split("://")[-1],
            "name": f[7],
        }
    return pods


def get_selected(selector: str) -> tuple[dict | None, float]:
    """Every pod the selector matches, or None if the call failed (not a phase)."""
    t0 = time.monotonic()
    r = subprocess.run(
        ["kubectl", "get", "pods", "-l", selector, "-o", f"jsonpath={SEL_FIELDS}"],
        capture_output=True,
        text=True,
    )
    rtt = time.monotonic() - t0
    if r.returncode != 0:
        return None, rtt
    return parse_pods(r.stdout), rtt


def one_kill_selected(selector: str, poll_s: float, limit_s: float) -> tuple[dict, list[float]]:
    before, _ = get_selected(selector)
    live = [u for u, s in (before or {}).items() if s["ready"] and not s["deleting"]]
    if before is None or len(live) != 1:
        raise SystemExit(f"{selector}: want one Ready pod before the kill, have {before}")
    old = live[0]
    subprocess.run(
        ["kubectl", "delete", "pod", before[old]["name"], "--wait=false"],
        check=True,
        capture_output=True,
    )
    start = time.monotonic()
    wall = time.time()
    seen: dict[str, float | None] = dict.fromkeys(PHASES)
    unsched: list[float] = []
    new = None
    rtts = []
    while True:
        pods, rtt = get_selected(selector)
        rtts.append(rtt)
        t = round(time.monotonic() - start, 3)

        def mark(name: str, t: float = t) -> None:
            if seen[name] is None:
                seen[name] = t

        if pods is not None:
            o = pods.get(old)
            if o is None:
                mark("gone")
            else:
                if not o["ready"]:
                    mark("old_not_ready")
                if o["terminated"]:
                    mark("old_stopped")
            if new is None:
                fresh = sorted(u for u in pods if u not in before)
                new = fresh[0] if fresh else None
            n = pods.get(new) if new is not None else None
            if n is not None:
                mark("new_seen")
                if n["unschedulable"]:
                    unsched.append(t)
                if n["node"]:
                    mark("scheduled")
                if n["running"]:
                    mark("running")
                if n["ready"]:
                    mark("ready")
        if seen["ready"] is not None and seen["gone"] is not None:
            return {
                **seen,
                "old_uid": old,
                "new_uid": new,
                "old_container_id": before[old]["container_id"],
                "unschedulable_first_s": unsched[0] if unsched else None,
                "unschedulable_last_s": unsched[-1] if unsched else None,
                "delete_unix_s": round(wall, 3),
            }, rtts
        if t > limit_s:
            raise SystemExit(
                f"{selector}: no new Ready pod with the old one gone {limit_s} s after the delete: "
                f"{seen}"
            )
        time.sleep(poll_s)


def containerd_times(lines: list[str], kill: dict) -> dict:
    """From `journalctl -u containerd -o short-unix` lines: the first time (s after the
    kill's delete) of the old container's StopContainer call, its exit event and
    StopContainer's return, and the replacement's RunPodSandbox call. None if absent."""
    d0 = kill["delete_unix_s"]
    cid = kill.get("old_container_id") or None
    new = kill.get("new_uid") or None
    out: dict[str, float | None] = {
        "old_stop_call_s": None,
        "old_exit_s": None,
        "old_stop_returned_s": None,
        "new_sandbox_s": None,
    }

    def mark(name: str, t: float) -> None:
        if out[name] is None:
            out[name] = round(t - d0, 3)

    for line in lines:
        try:
            t = float(line.split(None, 1)[0])
        except (ValueError, IndexError):
            continue
        if t < d0 - 1.0:
            continue
        if cid and cid in line:
            if "StopContainer for" in line and "returns successfully" in line:
                mark("old_stop_returned_s", t)
            elif "StopContainer for" in line:
                mark("old_stop_call_s", t)
            elif "container exit event" in line:
                mark("old_exit_s", t)
        if new and new in line and "RunPodSandbox for" in line and "returns" not in line:
            mark("new_sandbox_s", t)
    return out


def node_facts(node: str) -> dict:
    """The node's allocatable CPU, each pod's CPU request (cores) and the FailedScheduling
    events by involved pod. Read after the block's kills. `read_rcs` keeps each kubectl
    call's exit code, so a failed read is not taken for an empty one."""
    rcs: dict[str, int] = {}

    def kj(key: str, *a: str) -> dict:
        r = subprocess.run(["kubectl", *a, "-o", "json"], capture_output=True, text=True)
        rcs[key] = r.returncode
        return json.loads(r.stdout) if r.returncode == 0 else {}

    def cores(v: str | None) -> float:
        if not v:
            return 0.0
        return float(v[:-1]) / 1000 if v.endswith("m") else float(v)

    n = kj("node", "get", "node", node)
    pods = kj("pods", "get", "pods", "-A").get("items", [])
    ev = kj("events", "get", "events", "-A", "--field-selector", "reason=FailedScheduling").get(
        "items", []
    )
    return {
        "read_rcs": rcs,
        "allocatable_cpu": cores(n.get("status", {}).get("allocatable", {}).get("cpu")),
        "pod_cpu_requests": {
            f"{p['metadata']['namespace']}/{p['metadata']['name']}": round(
                sum(
                    cores(c.get("resources", {}).get("requests", {}).get("cpu"))
                    for c in p["spec"]["containers"]
                ),
                3,
            )
            for p in pods
            if p["spec"].get("nodeName") == node
            and p.get("status", {}).get("phase") not in ("Succeeded", "Failed")
        },
        "failed_scheduling": [
            {
                "pod": e.get("involvedObject", {}).get("name"),
                "uid": e.get("involvedObject", {}).get("uid"),
                "count": e.get("count") or 1,
            }
            for e in ev
        ],
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--pod", default="exchange-1")
    p.add_argument("--selector", default=None, help="poll pods by label instead of --pod")
    p.add_argument(
        "--journal-node", default=None, help="kind node whose containerd journal to read"
    )
    p.add_argument("--node-facts", action="store_true")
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
        if a.selector:
            seen, r = one_kill_selected(a.selector, a.poll_s, a.limit_s)
        else:
            seen, r = one_kill(a.pod, a.poll_s, a.limit_s)
        kills.append(seen)
        rtts += r
        print(f"kill {k}: " + " ".join(f"{n}={seen[n]}" for n in PHASES), flush=True)
        time.sleep(a.settle_s)
    ready = [s["ready"] for s in kills]
    extra: dict = {}
    if a.journal_node and kills:
        r = subprocess.run(
            [
                "docker",
                "exec",
                a.journal_node,
                "journalctl",
                "-u",
                "containerd",
                "--no-pager",
                "-o",
                "short-unix",
                "--since",
                f"@{int(kills[0]['delete_unix_s']) - 2}",
            ],
            capture_output=True,
            text=True,
        )
        lines = r.stdout.splitlines()
        for k in kills:
            k["containerd"] = containerd_times(lines, k)
        extra["containerd_journal"] = {"rc": r.returncode, "lines": len(lines)}
    if a.node_facts and a.journal_node:
        extra["node"] = node_facts(a.journal_node)
    result = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "label": a.label,
        "rollout_done_unix_s": a.rollout_unix_s,
        "pod": a.pod,
        "selector": a.selector,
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
        **extra,
        "seconds": ready,
        "median_s": round(statistics.median(ready), 3),
        "max_s": max(ready),
    }
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)
    print(f"wrote {a.out}: median {statistics.median(ready):.3f} s, max {max(ready):.3f} s")


if __name__ == "__main__":
    main()
