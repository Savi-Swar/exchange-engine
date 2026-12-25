"""k8s/podkill_phases.py: the instrument behind every pod-kill figure, on a faked kubectl.

`get` is replaced by a script of pod states (one per poll) and the clock by a fake one
that moves only in `time.sleep`, so poll i is at i x poll_s after the delete.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("podkill_phases", REPO / "k8s" / "podkill_phases.py")
ph = importlib.util.module_from_spec(spec)
sys.modules["podkill_phases"] = ph
spec.loader.exec_module(ph)

POLL = 0.1


def pod(uid, ready=False, node="n", running=False, terminated=False):
    return {
        "uid": uid,
        "deleting": False,
        "node": node,
        "running": running,
        "terminated": terminated,
        "ready": ready,
    }


OLD_READY = pod("old", ready=True, running=True)


@pytest.fixture
def kubectl(monkeypatch):
    """Returns run(states, limit_s): the first state is the check before the delete."""
    calls = []

    def run(states, limit_s=60.0):
        clock = [100.0]
        it = iter(states)
        monkeypatch.setattr(ph, "get", lambda p: (next(it), 0.01))
        monkeypatch.setattr(ph.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(ph.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        monkeypatch.setattr(ph.subprocess, "run", lambda c, **k: calls.append(c))
        return ph.one_kill("exchange-1", POLL, limit_s)

    run.calls = calls
    return run


def test_each_phase_is_timed_at_the_poll_that_first_shows_it(kubectl):
    seen, rtts = kubectl(
        [
            OLD_READY,  # before the delete
            OLD_READY,  # poll 0, t=0.0: not noticed yet
            pod("old", running=True),  # 0.1: not Ready
            pod("old", terminated=True),  # 0.2: container terminated
            None,  # 0.3: the old object gone, no new one yet
            pod("new", node=""),  # 0.4: new uid, not scheduled
            pod("new"),  # 0.5: on a node
            pod("new", running=True),  # 0.6: running
            pod("new", running=True, ready=True),  # 0.7: Ready
        ]
    )
    assert {p: seen[p] for p in ph.PHASES} == {
        "old_not_ready": 0.1,
        "old_stopped": 0.2,
        "gone": 0.3,
        "new_seen": 0.4,
        "scheduled": 0.5,
        "running": 0.6,
        "ready": 0.7,
    }
    assert seen["old_uid"] == "old" and len(rtts) == 8
    assert kubectl.calls == [["kubectl", "delete", "pod", "exchange-1", "--wait=false"]]


def test_the_old_pods_ready_never_counts_only_a_new_uids(kubectl):
    seen, _ = kubectl([OLD_READY] * 6 + [pod("new", running=True, ready=True)])
    assert seen["ready"] == 0.5  # polls 0 to 4 saw the old pod Ready
    assert seen["gone"] == seen["new_seen"] == 0.5
    assert seen["old_not_ready"] is None and seen["old_stopped"] is None


def test_a_new_pod_not_yet_ready_is_not_recovery(kubectl):
    seen, _ = kubectl(
        [OLD_READY, pod("new", running=True), pod("new", running=True), pod("new", ready=True)]
    )
    assert seen["running"] == 0.0 and seen["ready"] == 0.2


@pytest.mark.parametrize("before", [None, pod("old", running=True)])
def test_a_pod_not_ready_before_the_kill_is_refused_and_not_deleted(kubectl, before):
    with pytest.raises(SystemExit, match="is not Ready before the kill"):
        kubectl([before])
    assert kubectl.calls == []


def test_no_new_ready_pod_within_the_limit_stops_the_run(kubectl):
    with pytest.raises(SystemExit, match="no new Ready pod"):
        kubectl([OLD_READY] + [pod("old", running=True)] * 20, limit_s=1.0)


def test_the_block_keeps_the_rollout_time_it_was_given(monkeypatch, tmp_path):
    k = {p: 0.1 * i for i, p in enumerate(ph.PHASES, 1)}
    monkeypatch.setattr(ph, "one_kill", lambda *a: ({**k, "delete_unix_s": 1031.0}, [0.04]))
    monkeypatch.setattr(ph.time, "sleep", lambda s: None)
    out = tmp_path / "b.json"
    argv = ["podkill_phases.py", "--kills", "2", "--rollout-unix-s", "1000.25", "--out", str(out)]
    monkeypatch.setattr(sys, "argv", argv)
    ph.main()
    d = json.loads(out.read_text())
    assert d["rollout_done_unix_s"] == 1000.25 and len(d["kills"]) == 2


# --selector (bench/predictions/2026-12-25-podkill-deployments.md): pods by label, so a
# Deployment's replacement (a new name) is found; the kill ends with new Ready and old gone.


def sp(ready=False, node="n", running=False, terminated=False, unsched=False, name="p", cid=""):
    return {
        "deleting": False,
        "node": node,
        "running": running,
        "terminated": terminated,
        "ready": ready,
        "unschedulable": unsched,
        "container_id": cid,
        "name": name,
    }


OLD = sp(ready=True, running=True, name="exchange-s1-aaa", cid="cid-old")


@pytest.fixture
def selected(monkeypatch):
    calls = []

    def run(states, limit_s=60.0):
        clock = [100.0]
        it = iter(states)
        monkeypatch.setattr(ph, "get_selected", lambda s: (next(it), 0.01))
        monkeypatch.setattr(ph.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(ph.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        monkeypatch.setattr(ph.subprocess, "run", lambda c, **k: calls.append(c))
        return ph.one_kill_selected("app=exchange,shard=1", POLL, limit_s)

    run.calls = calls
    return run


def test_a_deployments_replacement_ready_before_the_old_pod_is_gone(selected):
    seen, rtts = selected(
        [
            {"old": OLD},  # before the delete
            {"old": OLD, "new": sp(node="", unsched=True)},  # 0.0: made, Unschedulable
            {"old": OLD, "new": sp(unsched=True)},  # 0.1: on a node, condition not yet updated
            {"old": OLD, "new": sp(running=True)},  # 0.2
            {"old": sp(running=True), "new": sp(running=True, ready=True)},  # 0.3: new Ready
            {"old": sp(terminated=True), "new": sp(running=True, ready=True)},  # 0.4
            {"new": sp(running=True, ready=True)},  # 0.5: old gone, the kill ends
        ]
    )
    assert {p: seen[p] for p in ph.PHASES} == {
        "old_not_ready": 0.3,
        "old_stopped": 0.4,
        "gone": 0.5,
        "new_seen": 0.0,
        "scheduled": 0.1,
        "running": 0.2,
        "ready": 0.3,
    }
    assert (seen["old_uid"], seen["new_uid"], seen["old_container_id"]) == ("old", "new", "cid-old")
    assert (seen["unschedulable_first_s"], seen["unschedulable_last_s"]) == (0.0, 0.1)
    assert len(rtts) == 6
    assert selected.calls == [["kubectl", "delete", "pod", "exchange-s1-aaa", "--wait=false"]]


def test_a_statefulsets_replacement_and_a_failed_poll(selected):
    seen, _ = selected(
        [
            {"old": OLD},
            None,  # 0.0: kubectl failed: no phase from it
            {"old": sp(terminated=True)},  # 0.1
            {},  # 0.2: gone, nothing yet
            {"new": sp(running=True)},  # 0.3: the same name, a new uid
            {"new": sp(running=True, ready=True)},  # 0.4
        ]
    )
    assert (seen["gone"], seen["new_seen"], seen["ready"]) == (0.2, 0.3, 0.4)
    assert seen["old_not_ready"] == seen["old_stopped"] == 0.1
    assert seen["unschedulable_first_s"] is None


@pytest.mark.parametrize(
    "before",
    [None, {}, {"old": sp(running=True)}, {"a": OLD, "b": OLD}, {"a": {**OLD, "deleting": True}}],
)
def test_selected_kill_needs_exactly_one_ready_pod_before(selected, before):
    with pytest.raises(SystemExit, match="want one Ready pod"):
        selected([before])
    assert selected.calls == []


def test_selected_kill_waits_for_the_old_pod_to_go_within_the_limit(selected):
    ready_both = {"old": sp(terminated=True), "new": sp(running=True, ready=True)}
    with pytest.raises(SystemExit, match="no new Ready pod with the old one gone"):
        selected([{"old": OLD}] + [ready_both] * 20, limit_s=1.0)


def test_parse_pods_reads_the_jsonpath_rows():
    out = (
        'u1||node-a|{"running":{"startedAt":"x"}}|True||containerd://abc|exchange-s1-x\n'
        'u2|2026-12-25T00:00:00Z|node-a|{"terminated":{"exitCode":0}}|False||'
        "containerd://def|exchange-s1-y\n"
        "u3|||||Unschedulable||exchange-s1-z\n"
    )
    pods = ph.parse_pods(out)
    assert pods["u1"] == sp(
        ready=True, node="node-a", running=True, name="exchange-s1-x", cid="abc"
    )
    assert pods["u2"]["deleting"] and pods["u2"]["terminated"] and not pods["u2"]["ready"]
    assert pods["u3"]["unschedulable"] and pods["u3"]["node"] == ""


CID = "c2849d5a0baba384353f7f50ff9125ef99d4ba4d6b24fce176c86680cd162f62"
NEW = "b120c5e2-6f6c-4c97-b200-0ebcad845b60"
Q = '\\"'  # a quote as the journal prints it inside msg="..."


def jl(t: str, msg: str) -> str:
    """One `journalctl -u containerd -o short-unix` line, as a kind node prints it."""
    return f'{t} pk-control-plane containerd[138]: time="t" level=info msg="{msg}"'


SANDBOX = f"RunPodSandbox for name:{Q}exchange-s1-b{Q}  uid:{Q}{NEW}{Q}  namespace:{Q}default{Q}"
JOURNAL = [
    "998.000000 pk-control-plane containerd[138]: old line before the kill window",
    jl("1000.469000", f"StopContainer for {Q}{CID}{Q} with timeout 5 (s)"),
    jl("1000.470000", f"Stop container {Q}{CID}{Q} with signal terminated"),
    jl("1000.510000", f"received container exit event container_id:{Q}{CID}{Q}  id:{Q}{CID}{Q}"),
    jl("1000.520000", f"received sandbox exit event container_id:{Q}sbx{Q}"),
    jl("1000.629000", SANDBOX),
    jl("1000.700000", f"{SANDBOX} returns sandbox id {Q}x{Q}"),
    jl("1001.349000", f"StopContainer for {Q}{CID}{Q} returns successfully"),
]


def test_containerd_times_keep_only_the_four_times():
    k = {"delete_unix_s": 1000.0, "old_container_id": CID, "new_uid": NEW}
    assert ph.containerd_times(JOURNAL, k) == {
        "old_stop_call_s": 0.469,
        "old_exit_s": 0.51,
        "old_stop_returned_s": 1.349,
        "new_sandbox_s": 0.629,
    }
    later = {"delete_unix_s": 1003.0, "old_container_id": CID, "new_uid": NEW}  # lines too early
    assert set(ph.containerd_times(JOURNAL, later).values()) == {None}
    assert set(ph.containerd_times(JOURNAL, {"delete_unix_s": 1000.0}).values()) == {None}


def test_node_facts_sum_requests_on_the_node_and_list_events(monkeypatch):
    node = {"status": {"allocatable": {"cpu": "4"}}}
    pods = {
        "items": [
            {
                "metadata": {"namespace": "default", "name": "exchange-0"},
                "spec": {
                    "nodeName": "pk",
                    "containers": [{"resources": {"requests": {"cpu": "500m"}}}],
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {"namespace": "kube-system", "name": "etcd"},
                "spec": {
                    "nodeName": "pk",
                    "containers": [{"resources": {"requests": {"cpu": "100m"}}}, {}],
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {"namespace": "default", "name": "done"},
                "spec": {
                    "nodeName": "pk",
                    "containers": [{"resources": {"requests": {"cpu": "1"}}}],
                },
                "status": {"phase": "Succeeded"},
            },
        ]
    }
    events = {"items": [{"involvedObject": {"name": "coredns-x", "uid": "u9"}, "count": 3}]}

    class R:
        def __init__(self, d):
            self.returncode, self.stdout = 0, json.dumps(d)

    def run(c, **k):
        return R(node if c[2] == "node" else events if c[2] == "events" else pods)

    monkeypatch.setattr(ph.subprocess, "run", run)
    assert ph.node_facts("pk") == {
        "read_rcs": {"node": 0, "pods": 0, "events": 0},
        "allocatable_cpu": 4.0,
        "pod_cpu_requests": {"default/exchange-0": 0.5, "kube-system/etcd": 0.1},
        "failed_scheduling": [{"pod": "coredns-x", "uid": "u9", "count": 3}],
    }

    def failing_events(c, **k):
        r = run(c)
        if c[2] == "events":
            r.returncode, r.stdout = 1, ""
        return r

    monkeypatch.setattr(ph.subprocess, "run", failing_events)
    f = ph.node_facts("pk")  # a failed read is kept as failed, not as "no events"
    assert f["read_rcs"] == {"node": 0, "pods": 0, "events": 1} and f["failed_scheduling"] == []
