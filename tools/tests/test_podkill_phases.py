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
