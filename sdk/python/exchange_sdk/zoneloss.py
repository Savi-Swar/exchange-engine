"""Zone loss on the kind zones cluster (k8s/kind-zones.yaml + k8s/replicated.yaml),
with a client submitting orders to the replicated shard the whole time.

Three halves:

- ``client`` runs inside a pod on the control-plane node (outside the three
  zones): the chaos harness's Submitter through the SDK's replica-group client,
  addressing the replicas by their headless-service names, so the leader hints
  the replicas return (``shard0-N.shard0:50051``) are addresses the client knows.
  It prints READY after its first acknowledged order, runs until /tmp/stop
  exists, then prints every call's wall-clock start, end and outcome, and every
  failed attempt (time, replica it targeted, gRPC status).
- ``catchup`` also runs in that pod, right after a replacement turns Ready: it
  samples the leader's commit_index, then polls the replacement's Info every
  0.25 s until the replacement names a leader and has committed that far.
- ``run`` runs on the host next to kubectl. Per cycle it finds the leader, then
  does the k8s/README zone-loss step on the leader's zone: cordon its node and
  delete its replica. It samples the replacement pod (it must stay Pending: the
  node is cordoned and the replica's local-path volume lives on that node), asks
  the two survivors who leads (a quorum of two must elect one), uncordons, times
  the replacement to Ready and then to caught up. From the uncordon until caught
  up a survivor resolves the victim's name once a second (getent, through
  CoreDNS); the replicas' log lines about the victim are kept too.

kind runs every "zone" on one machine, so this measures placement, replacement
and zone-loss handling, not cross-zone latency.

    uv run python -m exchange_sdk.zoneloss run --cycles 10 --out zoneloss.json
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPLICAS = [f"shard0-{i}.shard0:50051" for i in range(3)]
STOP_FILE = "/tmp/stop"
CATCH_UP_BOUND_S = 90.0
ERROR_CAP = 50_000  # failed attempts the client keeps
CYCLE_ERRORS_KEPT = 200  # failed attempts kept per cycle in the result
LOG_LINES_KEPT = 60  # replica log lines about the victim kept per pod and cycle


# -- analysis (pure; unit-tested) ---------------------------------------------
def gap_after(starts: list[float], ends: list[float], oks: list[bool], t: float) -> float | None:
    """Client-side gap in ms: from t (the delete) to the end of the first successful
    call that started after t. Same definition as chaos.failover_ms: a call already
    in flight at t may be acknowledged by the old leader, which is not a failover."""
    done = [e for s, e, k in zip(starts, ends, oks, strict=True) if k and s > t]
    return round((min(done) - t) * 1000, 1) if done else None


def silence_span(ends: list[float], oks: list[bool], t0: float, t1: float) -> dict | None:
    """Longest stretch inside [t0, t1] with no successful call completing, counting
    from t0 and up to t1 (so an outage at either edge counts): its length in ms and
    where it starts and ends, in seconds after t0."""
    if t1 <= t0:
        return None
    ok = sorted(e for e, k in zip(ends, oks, strict=True) if k and t0 <= e <= t1)
    edges = [t0, *ok, t1]
    a, b = max(zip(edges, edges[1:], strict=False), key=lambda p: p[1] - p[0])
    return {"ms": round((b - a) * 1000, 1), "from_s": round(a - t0, 3), "to_s": round(b - t0, 3)}


def longest_silence(ends: list[float], oks: list[bool], t0: float, t1: float) -> float | None:
    s = silence_span(ends, oks, t0, t1)
    return s["ms"] if s else None


def window_counts(
    starts: list[float], ends: list[float], oks: list[bool], t0: float, t1: float
) -> dict:
    """Calls that started in [t0, t1): how many succeeded and how many failed."""
    sel = [k for s, k in zip(starts, oks, strict=True) if t0 <= s < t1]
    return {"calls": len(sel), "ok": sum(sel), "failed": len(sel) - sum(sel)}


def errors_in(errors: list[list], t0: float, t1: float, cap: int = CYCLE_ERRORS_KEPT) -> dict:
    """Failed attempts ([wall time, replica, status]) in [t0, t1): counts by
    replica and status, and the first `cap` of them with times relative to t0."""
    sel = [e for e in errors if t0 <= e[0] < t1]
    by: dict[str, int] = {}
    for _t, target, code in sel:
        k = f"{target} {code}"
        by[k] = by.get(k, 0) + 1
    return {
        "n": len(sel),
        "by_target_status": by,
        "first": [[round(t - t0, 3), target, code] for t, target, code in sel[:cap]],
    }


def dns_timeline(lines: list[str], t_ref: float, new_ip: str | None, old_ip: str | None) -> dict:
    """Parse the survivor's probe ('<epoch> [<ip> <names>]' per line) into samples
    [seconds after t_ref, ip or None] and when the new IP first appeared."""
    samples = []
    for ln in lines:
        parts = ln.split()
        if not parts:
            continue
        try:
            t = float(parts[0])
        except ValueError:
            continue
        samples.append([round(t - t_ref, 2), parts[1] if len(parts) > 1 else None])
    first_new = next((t for t, ip in samples if new_ip and ip == new_ip), None)
    return {
        "samples": samples,
        "first_new_ip_s": first_new,
        "old_ip_samples": sum(1 for _t, ip in samples if old_ip and ip == old_ip),
        "no_answer_samples": sum(1 for _t, ip in samples if ip is None),
    }


def lines_about(text: str, needles: list[str], keep: int = LOG_LINES_KEPT) -> dict:
    """Log lines that mention any of the needles: how many, the first and last `keep`."""
    hit = [ln for ln in text.splitlines() if any(n and n in ln for n in needles)]
    half = keep // 2
    return {
        "n": len(hit),
        "lines": hit if len(hit) <= keep else hit[:half] + ["..."] + hit[-half:],
    }


def summary(xs: list[float | None]) -> dict:
    v = sorted(x for x in xs if x is not None)
    if not v:
        return {"n": 0, "missing": len(xs)}
    return {
        "n": len(v),
        "missing": len(xs) - len(v),
        "median": round(statistics.median(v), 3),
        "max": round(v[-1], 3),
        "min": round(v[0], 3),
    }


# -- inside the cluster -------------------------------------------------------
def client_main(a: argparse.Namespace) -> int:
    from exchange_sdk.chaos import CLIENT_TIMEOUT_S, Submitter
    from exchange_sdk.client import ExchangeClient

    offset = time.time() - time.monotonic()
    c = ExchangeClient(["|".join(REPLICAS)], account=a.account, timeout=CLIENT_TIMEOUT_S)
    errors: list[list] = []

    def on_error(target: str, code: str) -> None:
        if len(errors) < ERROR_CAP:
            errors.append([round(time.time(), 4), target, code])

    c.on_error = on_error
    sub = Submitter(c, symbols=a.symbols, rate=a.rate)
    sub.start()
    end = time.monotonic() + a.ready_timeout
    while not sub.acked:
        if time.monotonic() > end:
            print("NOT READY: no acknowledged order", flush=True)
            sub.stop.set()
            return 1
        time.sleep(0.05)
    print("READY", flush=True)
    end = time.monotonic() + a.seconds
    while not os.path.exists(STOP_FILE) and time.monotonic() < end:
        time.sleep(0.1)
    sub.stop.set()
    sub.join(timeout=CLIENT_TIMEOUT_S + 2)
    n = len(sub.ends)
    out = {
        "starts": [round(x + offset, 4) for x in sub.starts[:n]],
        "ends": [round(x + offset, 4) for x in sub.ends[:n]],
        "oks": [int(x) for x in sub.oks[:n]],
        "errors": errors,
        "errors_capped": len(errors) >= ERROR_CAP,
        "acked": len(sub.acked),
        "failed": sub.failed,
        "sdk_retries": c.retries,
        "sdk_redirects": c.redirects,
        "rate": a.rate,
        "symbols": a.symbols,
        "client_timeout_s": CLIENT_TIMEOUT_S,
    }
    print("RESULT " + json.dumps(out), flush=True)
    return 0


def _info(stub, timeout: float = 1.0) -> dict | None:
    from exchange_sdk.pb import exchange_pb2 as pb

    try:
        r = stub.Info(pb.InfoRequest(), timeout=timeout)
    except Exception:  # noqa: BLE001 - unreachable replica: recorded as None
        return None
    return {
        "role": r.role,
        "term": r.term,
        "leader": r.leader,
        "messages": r.messages,
        "last_seq": r.last_seq,
        "commit_index": r.commit_index,
    }


def _stubs() -> list:
    from exchange_sdk.client import channel
    from exchange_sdk.pb import exchange_pb2_grpc as rpc

    return [rpc.ExchangeStub(channel(addr)) for addr in REPLICAS]


def info_main(_a: argparse.Namespace) -> int:
    """One Info per replica; None for a replica that does not answer."""
    print(json.dumps([_info(s) for s in _stubs()]), flush=True)
    return 0


def catchup_main(a: argparse.Namespace) -> int:
    """Sample the leader's commit_index now, then poll replica `victim` every
    `interval` s until it names a leader and has committed that far (or `bound` s)."""
    stubs = _stubs()
    t0 = time.time()
    target, leader = None, None
    while time.time() - t0 < 10 and target is None:
        xs = [_info(s) for s in stubs]
        ls = [i for i, x in enumerate(xs) if x and x["role"] == "leader" and i != a.victim]
        if len(ls) == 1:
            leader, target = ls[0], xs[ls[0]]["commit_index"]
        else:
            time.sleep(0.1)
    out: dict = {"t_sampled": round(time.time(), 3), "leader": leader, "target_commit": target}
    first_answer = first_named_leader = caught = None
    last = None
    polls = 0
    vstub = stubs[a.victim]
    while target is not None and time.time() - t0 < a.bound:
        x = _info(vstub, timeout=0.5)
        polls += 1
        now = time.time()
        if x is not None:
            last = x
            first_answer = first_answer or now
            if x["leader"]:
                first_named_leader = first_named_leader or now
                if x["commit_index"] >= target:
                    caught = now
                    break
        time.sleep(a.interval)
    out |= {
        "t_first_answer": first_answer,
        "t_first_named_leader": first_named_leader,
        "t_caught_up": caught,
        "polls": polls,
        "last": last,
    }
    print(json.dumps(out), flush=True)
    return 0


# -- host side (kubectl) ------------------------------------------------------
def kubectl(*args: str, check: bool = True, timeout: float = 120) -> str:
    r = subprocess.run(["kubectl", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def pod_state(name: str) -> dict | None:
    out = kubectl("get", "pod", name, "-o", "json", "--ignore-not-found", check=False)
    if not out.strip():
        return None
    p = json.loads(out)
    conds = {c["type"]: c for c in p.get("status", {}).get("conditions", [])}
    sched = conds.get("PodScheduled", {})
    return {
        "uid": p["metadata"]["uid"],
        "phase": p.get("status", {}).get("phase"),
        "node": p["spec"].get("nodeName"),
        "ip": p.get("status", {}).get("podIP"),
        "ready": conds.get("Ready", {}).get("status") == "True",
        "deleting": "deletionTimestamp" in p["metadata"],
        "scheduled": sched.get("status"),
        "sched_reason": sched.get("reason"),
        "sched_message": sched.get("message"),
    }


def node_zones() -> dict[str, str]:
    nodes = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    return {
        n["metadata"]["name"]: n["metadata"]["labels"].get("topology.kubernetes.io/zone", "")
        for n in nodes
    }


def in_client(client_pod: str, *args: str, timeout: float = 120) -> dict | list:
    out = kubectl(
        "exec", client_pod, "--", "python", "-m", "exchange_sdk.zoneloss", *args, timeout=timeout
    )
    return json.loads(out.strip().splitlines()[-1])


def infos(client_pod: str) -> list[dict | None]:
    return in_client(client_pod, "info")  # type: ignore[return-value]


def leader_of(client_pod: str, timeout: float = 30.0) -> tuple[int | None, list]:
    end = time.monotonic() + timeout
    xs: list = []
    while time.monotonic() < end:
        xs = infos(client_pod)
        leaders = [i for i, x in enumerate(xs) if x and x["role"] == "leader"]
        if len(leaders) == 1:
            return leaders[0], xs
        time.sleep(0.5)
    return None, xs


def wait_ready(name: str, old_uid: str | None, timeout: float) -> float | None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        s = pod_state(name)
        if s and s["uid"] != old_uid and s["ready"] and not s["deleting"]:
            return round(time.monotonic() - t0, 3)
        time.sleep(0.1)
    return None


def start_dns_probe(survivor: str, name: str, seconds: int) -> subprocess.Popen:
    """Resolve `name` from `survivor` once a second (libc -> CoreDNS), bounded."""
    script = (
        f"end=$(( $(date +%s) + {seconds} )); "
        f'while [ "$(date +%s)" -lt "$end" ]; do '
        f'echo "$(date +%s.%N) $(getent hosts {name} | head -n 1)"; sleep 1; done'
    )
    return subprocess.Popen(
        ["kubectl", "exec", survivor, "--", "sh", "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )


def replica_logs(
    pods: list[str], since: float, needles: list[str], logs_dir: Path | None, tag: str
):
    since_iso = dt.datetime.fromtimestamp(since, dt.UTC).isoformat(timespec="seconds")
    out = {}
    for p in pods:
        text = kubectl(
            "logs", p, "--timestamps", f"--since-time={since_iso}", check=False, timeout=60
        )
        if logs_dir is not None:
            (logs_dir / f"{tag}-{p}.log").write_text(text)
        out[p] = lines_about(text, needles)
    return out


def cycle(k: int, a: argparse.Namespace, zones: dict[str, str], logs_dir: Path | None) -> dict:
    client_pod, hold = a.client_pod, a.hold
    leader, before = leader_of(client_pod)
    if leader is None:
        raise RuntimeError(f"cycle {k}: no single leader before the zone loss: {before}")
    victim = f"shard0-{leader}"
    vname = f"shard0-{leader}.shard0"
    st = pod_state(victim)
    assert st is not None
    node, old_uid = st["node"], st["uid"]
    rec: dict = {
        "cycle": k,
        "leader_before": leader,
        "term_before": before[leader]["term"],
        "victim": victim,
        "node": node,
        "zone": zones.get(node, ""),
        "old_ip": st["ip"],
    }
    rec["t_cordon"] = time.time()
    kubectl("cordon", node)
    rec["t_delete"] = time.time()
    kubectl("delete", "pod", victim, "--wait=false")
    samples = []
    survivors_info: list = []
    t_end = time.monotonic() + hold
    asked = False
    while time.monotonic() < t_end:
        s = pod_state(victim)
        samples.append({"t": round(time.time() - rec["t_delete"], 2), **(s or {"phase": None})})
        if not asked and time.monotonic() > t_end - hold / 2:
            asked = True
            new_leader, survivors_info = leader_of(client_pod, timeout=hold / 2 - 1)
            rec["leader_during"] = new_leader
            rec["infos_during"] = survivors_info
        time.sleep(0.5)
    replaced = [s for s in samples if s.get("uid") and s["uid"] != old_uid]
    rec["replacement_created"] = bool(replaced)
    rec["replacement_created_after_s"] = replaced[0]["t"] if replaced else None
    rec["replacement_stayed_pending"] = bool(replaced) and all(
        s["phase"] == "Pending" and not s.get("node") for s in replaced
    )
    rec["replacement_sched_reason"] = replaced[-1].get("sched_reason") if replaced else None
    rec["replacement_sched_message"] = replaced[-1].get("sched_message") if replaced else None
    rec["pending_samples"] = len(replaced)
    ld = rec.get("leader_during")
    rec["survivors_have_leader"] = ld is not None and ld != leader
    rec["held_s"] = round(time.time() - rec["t_delete"], 2)
    survivor = f"shard0-{ld if ld is not None and ld != leader else (leader + 1) % 3}"
    rec["dns_probe_from"] = survivor
    rec["t_uncordon"] = time.time()
    kubectl("uncordon", node)
    probe = start_dns_probe(survivor, vname, int(CATCH_UP_BOUND_S + 150))
    new_uid = replaced[-1]["uid"] if replaced else old_uid
    rec["ready_after_uncordon_s"] = wait_ready(victim, old_uid, timeout=180)
    rec["t_ready"] = time.time()
    after = pod_state(victim)
    rec["replacement_node"] = after["node"] if after else None
    rec["new_ip"] = after["ip"] if after else None
    rec["replacement_same_uid_as_pending"] = bool(after) and after["uid"] == new_uid
    # caught up: names a leader and has committed what the leader had at Ready
    cu = in_client(
        client_pod,
        "catchup",
        "--victim",
        str(leader),
        "--bound",
        str(CATCH_UP_BOUND_S),
        timeout=CATCH_UP_BOUND_S + 60,
    )
    assert isinstance(cu, dict)
    t_ready = rec["t_ready"]

    def rel(t):
        return round(t - t_ready, 3) if t else None

    rec["catch_up"] = cu | {
        "first_answer_after_ready_s": rel(cu["t_first_answer"]),
        "named_leader_after_ready_s": rel(cu["t_first_named_leader"]),
    }
    rec["caught_up_after_ready_s"] = rel(cu["t_caught_up"])
    probe.terminate()
    try:
        out, _ = probe.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        probe.kill()
        out, _ = probe.communicate()
    rec["dns"] = dns_timeline(out.splitlines(), t_ready, rec["new_ip"], rec["old_ip"])
    # the replicas' log lines about the victim (its name, old and new IP) since the delete
    rec["replica_logs"] = replica_logs(
        [f"shard0-{i}" for i in range(3)],
        rec["t_delete"] - 1,
        [vname, rec["old_ip"] or "", rec["new_ip"] or ""],
        logs_dir,
        f"cycle{k:02d}",
    )
    # the replica rejoins: all three answer Info and one leads
    t0 = time.monotonic()
    rejoined = None
    while time.monotonic() - t0 < 60:
        xs = infos(client_pod)
        if all(xs) and sum(x["role"] == "leader" for x in xs) == 1:
            rejoined = round(time.monotonic() - t0, 2)
            break
        time.sleep(0.5)
    rec["all_three_answer_after_ready_s"] = rejoined
    return rec


def final_check(client_pod: str, bound: float) -> dict:
    """Wait up to `bound` s for every replica to name a leader and reach the commit
    index the leader had when the check started."""
    t0 = time.monotonic()
    xs = infos(client_pod)
    target = max((x["commit_index"] for x in xs if x and x["role"] == "leader"), default=None)
    agreed = None
    while time.monotonic() - t0 < bound:
        xs = infos(client_pod)
        if target is not None and all(
            x and x["leader"] and x["commit_index"] >= target for x in xs
        ):
            agreed = round(time.monotonic() - t0, 2)
            break
        time.sleep(0.5)
    return {"target_commit": target, "agreed_after_s": agreed, "infos": xs}


def run_main(a: argparse.Namespace) -> int:
    logs_dir = Path(a.logs_dir) if a.logs_dir else None
    if logs_dir is not None:
        logs_dir.mkdir(parents=True, exist_ok=True)
    zones = node_zones()
    pods = json.loads(kubectl("get", "pods", "-l", "app=shard0", "-o", "json"))["items"]
    placement = {p["metadata"]["name"]: p["spec"].get("nodeName") for p in pods}
    placed_zones = [zones.get(n, "") for n in placement.values()]
    out: dict = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "what": "kind zones cluster: zone loss of the Raft leader's zone, k8s/README.md step",
        "platform": platform.platform(),
        "nodes_zones": zones,
        "placement": placement,
        "one_replica_per_zone": len(placed_zones) == 3 and len(set(placed_zones)) == 3,
        "pods_wide": kubectl("get", "pods", "-l", "app=shard0", "-o", "wide"),
        "nodes_wide": kubectl("get", "nodes", "-L", "topology.kubernetes.io/zone"),
        "cycles_planned": a.cycles,
        "hold_s": a.hold,
        "catch_up_bound_s": CATCH_UP_BOUND_S,
        "catch_up_definition": (
            "replacement Ready to: it names a leader and its commit_index reaches the "
            "leader's commit_index sampled at Ready (Info polled every 0.25 s)"
        ),
        "client_pod": a.client_pod,
        "client_node": json.loads(kubectl("get", "pod", a.client_pod, "-o", "json"))["spec"].get(
            "nodeName"
        ),
        "replica_env": a.replica_env,
    }
    cmd = ["kubectl", "exec", a.client_pod, "--", "python", "-m", "exchange_sdk.zoneloss"]
    kubectl("exec", a.client_pod, "--", "rm", "-f", STOP_FILE)
    cl = subprocess.Popen(
        [*cmd, "client", "--rate", str(a.rate), "--seconds", str(a.max_seconds)],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert cl.stdout is not None
    line = cl.stdout.readline().strip()
    if line != "READY":
        raise RuntimeError(f"client did not start: {line!r}")
    out["t_client_ready"] = time.time()
    time.sleep(a.baseline)
    cycles = []
    for k in range(a.cycles):
        cycles.append(cycle(k, a, zones, logs_dir))
        keys = ("cycle", "zone", "ready_after_uncordon_s", "caught_up_after_ready_s")
        print(json.dumps({x: cycles[-1].get(x) for x in keys}), flush=True)
        time.sleep(a.settle)
    out["t_client_stop"] = time.time()
    kubectl("exec", a.client_pod, "--", "touch", STOP_FILE)
    res = None
    for line in cl.stdout:
        if line.startswith("RESULT "):
            res = json.loads(line[len("RESULT ") :])
    if cl.wait(timeout=60) != 0 or res is None:
        raise RuntimeError("client exited without a result")
    s, e, ok = res.pop("starts"), res.pop("ends"), [bool(x) for x in res.pop("oks")]
    errors = res.pop("errors")
    for c in cycles:
        c["client_gap_ms"] = gap_after(s, e, ok, c["t_delete"])
        c["longest_silence_ms"] = longest_silence(e, ok, c["t_delete"], c["t_uncordon"])
        c["longest_silence"] = silence_span(e, ok, c["t_delete"], c["t_uncordon"])
        c["calls_while_zone_down"] = window_counts(s, e, ok, c["t_delete"], c["t_uncordon"])
        c["client_errors"] = errors_in(errors, c["t_delete"] - 0.5, c["t_uncordon"])
    out["client"] = res | {"calls": len(s), "ok": sum(ok), "failed_attempts": len(errors)}
    fc = final_check(a.client_pod, CATCH_UP_BOUND_S)
    out["final_check"] = fc
    out["final_infos"] = fc["infos"]
    out["final_replicas_agree"] = fc["agreed_after_s"] is not None
    out["cycles"] = cycles
    prev_replaced: set[str] = set()
    for c in cycles:  # was this cycle's victim itself a replacement from an earlier cycle?
        c["victim_was_replaced_before"] = c["victim"] in prev_replaced
        prev_replaced.add(c["victim"])
    out["summary"] = {
        "client_gap_ms": summary([c["client_gap_ms"] for c in cycles]),
        "longest_silence_ms": summary([c["longest_silence_ms"] for c in cycles]),
        "ready_after_uncordon_s": summary([c["ready_after_uncordon_s"] for c in cycles]),
        "caught_up_after_ready_s": summary([c["caught_up_after_ready_s"] for c in cycles]),
        "dns_new_ip_after_ready_s": summary([c["dns"]["first_new_ip_s"] for c in cycles]),
        "replacement_stayed_pending": sum(c["replacement_stayed_pending"] for c in cycles),
        "survivors_had_leader": sum(c["survivors_have_leader"] for c in cycles),
        "cycles": len(cycles),
    }
    Path(a.out).write_text(json.dumps(out, indent=1) + "\n")
    print(json.dumps(out["summary"], indent=1))
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)
    c = sp.add_parser("client")
    c.add_argument("--rate", type=float, default=100.0)
    c.add_argument("--symbols", type=int, default=4)
    c.add_argument("--account", type=int, default=77)
    c.add_argument("--seconds", type=float, default=3600.0)
    c.add_argument("--ready-timeout", type=float, default=120.0)
    sp.add_parser("info")
    cu = sp.add_parser("catchup")
    cu.add_argument("--victim", type=int, required=True)
    cu.add_argument("--bound", type=float, default=CATCH_UP_BOUND_S)
    cu.add_argument("--interval", type=float, default=0.25)
    r = sp.add_parser("run")
    r.add_argument("--cycles", type=int, default=10)
    r.add_argument("--hold", type=float, default=20.0, help="seconds the zone stays down")
    r.add_argument("--baseline", type=float, default=5.0)
    r.add_argument("--settle", type=float, default=5.0)
    r.add_argument("--rate", type=float, default=100.0)
    r.add_argument("--max-seconds", type=float, default=3600.0)
    r.add_argument("--client-pod", default="zclient")
    r.add_argument("--logs-dir", default="", help="full replica logs per cycle (artifact)")
    r.add_argument("--replica-env", default="", help="recorded as given: env set on the replicas")
    r.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    fns = {"client": client_main, "info": info_main, "catchup": catchup_main, "run": run_main}
    return fns[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
