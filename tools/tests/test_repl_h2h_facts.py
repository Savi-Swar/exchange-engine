"""scripts/repl_h2h_facts.py: the committed facts are what the record gives, and each count
moves when the record under it does."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import repl_h2h_facts as F  # noqa: E402

RECORD = REPO / "bench" / "results" / "repl-h2h-etcd-2027-01-01.json"
FACTS = REPO / "bench" / "results" / "repl-h2h-etcd-facts-2027-01-01.json"
MORE = REPO / "bench" / "results" / "repl-h2h-etcd-facts-2-2027-01-01.json"
THIRD = REPO / "bench" / "results" / "repl-h2h-etcd-facts-3-2027-01-01.json"
DOC = json.loads(RECORD.read_text())
OURS, ETCD, BINARY = F.R.OURS_GRPC, F.R.ETCD, F.R.OURS_BINARY


@pytest.fixture
def doc() -> dict:
    """The record, its attempts free to edit."""
    return {**DOC, "raw": copy.deepcopy(DOC["raw"])}


def attempts(doc: dict, system: str, kind: str, job: int = 0) -> list[dict]:
    return [r for r in F.timed(doc["raw"][job]["raw"], kind) if r["system"] == system]


def test_the_committed_facts_are_the_records():
    assert json.loads(json.dumps(F.facts(DOC))) == json.loads(FACTS.read_text())


def test_the_second_facts_file_is_the_records():
    assert json.loads(json.dumps(F.more_facts(DOC))) == json.loads(MORE.read_text())


def test_the_third_facts_file_is_the_records():
    assert json.loads(json.dumps(F.leader_facts(DOC))) == json.loads(THIRD.read_text())


def failed(doc: dict) -> list[dict]:
    return [r for j in doc["raw"] for r in F.timed(j["raw"]) if r["leader_stable"] is False]


def test_the_election_split_by_hand():
    terms = sorted(tuple(m["term"] for m in r["after"]) for r in failed(DOC))
    assert terms == [(1, 1, 1)] * 4 + [(2, 2, 2)] * 18
    got = F.leader_facts(DOC)["leader_check"]
    assert got[OURS]["election"]["attempts"] == 18
    assert sorted(got[OURS]["election"]["by_model"].values()) == [1, 17]
    assert list(got[OURS]["follower_refound_leader"]["by_model"].values()) == [4]
    assert [got[s]["failed_leader_check"] for s in (ETCD, BINARY)] == [0, 0]
    assert [got[s]["attempts"] for s in (OURS, ETCD, BINARY)] == [185, 198, 101]


@pytest.mark.parametrize(
    "members",
    [
        [(1, 1, "leader"), (2, 2, "follower"), (2, 2, "follower")],  # terms differ
        [(1, 1, "leader"), (1, 1, "follower"), (1, 1, "follower")],  # nothing moved
        [(1, 2, "leader"), (1, 1, "follower"), (1, 1, "follower")],  # the leader itself
        [(2, 1, "leader"), (2, 2, "follower"), (2, 2, "follower")],  # one saw a single leader
        [(1, 2, "leader"), (1, 2, "follower"), (1, 2, "follower")],  # a change on all, one term
        [(2, 1, "leader"), (2, 1, "follower"), (2, 2, "follower")],  # a later term, one counted it
        [(1, 1, "leader"), (1, 2, "follower"), (1, 2, "follower")],  # two followers at once
        [(1, 1, "leader"), (1, 1, "follower"), (1, 3, "follower")],  # one follower, twice
    ],
)
def test_a_failed_check_of_neither_kind_is_refused(doc, members):
    r = failed(doc)[0]
    for m, (term, n, role) in zip(r["after"], members, strict=True):
        m.update(term=term, leader_changes=n, role=role)
    with pytest.raises(SystemExit, match="neither"):
        F.leader_facts(doc)


def test_an_election_on_etcds_side_is_counted(doc):
    r = attempts(doc, ETCD, "ladder")[0]
    r["leader_stable"] = False
    for m in r["after"]:
        m.update(term=3, leader_changes=2)
    got = F.leader_facts(doc)["leader_check"][ETCD]
    assert (got["election"]["attempts"], got["follower_refound_leader"]["attempts"]) == (1, 0)


def test_check_more_reads_the_second_file_and_check_the_first():
    cmd = [sys.executable, "-B", str(REPO / "scripts" / "repl_h2h_facts.py")]
    for name, path, rc in (
        ("check-more", MORE, 0),
        ("check-more", FACTS, 1),
        ("check", MORE, 1),
        ("check-leader", THIRD, 0),
        ("check-leader", MORE, 1),
    ):
        got = subprocess.run([*cmd, name, str(RECORD), str(path)], capture_output=True, text=True)
        assert got.returncode == rc, (name, path)


def test_the_failed_share_and_the_send_lag_by_hand():
    """Worked out here a second way, straight off the raw records."""
    failed, lag = {OURS: [], ETCD: []}, {OURS: [], ETCD: []}
    for j in DOC["raw"]:
        for r in j["raw"]["records"]:
            if r["kind"] != "sustain":
                continue
            c = r["client"]
            failed[r["system"]].append(100 * c["errors"] / c["offered"])
            left = sum(n for _, n in c["send_lag_hist"]) // 100  # at most this many lie above
            buckets = sorted(c["send_lag_hist"])
            while buckets[-1][1] <= left:
                left -= buckets.pop()[1]
            b = buckets[-1][0] + 1  # the next bucket's lower edge is this one's upper
            lag[r["system"]].append(((16 + b % 16) << (b // 16 - 1)) / 1e6)
    for s in (OURS, ETCD):
        got = F.more_facts(DOC)["sustain"][s]
        assert got["attempts"] == len(failed[s]) == 12
        assert got["failed_pct_of_offered"] == {"min": min(failed[s]), "max": max(failed[s])}
        assert got["send_lag_rule_reading_ms"] == {"min": min(lag[s]), "max": max(lag[s])}
    assert sorted(round(x, 2) for x in failed[ETCD])[:7] == [
        0.39,
        0.49,
        0.93,
        0.95,
        0.95,
        0.99,
        1.21,
    ]
    assert F.more_facts(DOC)["sustain"][ETCD]["attempts_failed_under_1_pct"] == 6


def test_the_machine_is_read_per_job(doc):
    host = doc["raw"][1]["raw"]["host"]
    host["kernel"], host["mem_total_kb"] = "6.1-x", 7
    host["work_mount"]["device_kind"] = "sda"
    got = F.more_facts(doc)["jobs"]
    assert (got[1]["kernel"], got[1]["mem_total_kb"], got[1]["work_device"]) == ("6.1-x", 7, "sda")
    assert [j["work_device"] for j in got] == ["root", "sda", "root", "root", "root", "cow-root"]
    assert [j["grpc_ratios_at_threshold"] for j in got] == [0, 0, 0, 0, 0, 4]


def test_a_share_of_exactly_1_pct_is_not_under_it(doc):
    for r in attempts(doc, ETCD, "sustain", job=1):
        r["client"]["errors"] = r["client"]["offered"] // 100
    assert F.more_facts(doc)["sustain"][ETCD]["attempts_failed_under_1_pct"] == 4


def test_check_says_same_and_exits_1_on_a_changed_figure(tmp_path):
    cmd = [sys.executable, "-B", str(REPO / "scripts" / "repl_h2h_facts.py"), "check", str(RECORD)]
    ok = subprocess.run([*cmd, str(FACTS)], capture_output=True, text=True)
    assert (ok.returncode, ok.stdout) == (0, "check: same\n")
    bad = json.loads(FACTS.read_text())
    bad["leader"][OURS]["leader_changed"] -= 1
    (tmp_path / "bad.json").write_text(json.dumps(bad))
    no = subprocess.run([*cmd, str(tmp_path / "bad.json")], capture_output=True, text=True)
    assert (no.returncode, no.stdout) == (1, "check: DIFFERENT\n")


def test_the_leader_counts_by_hand():
    """Counted here a second way, straight off the raw records."""
    seen = {s: [] for s in (OURS, ETCD, BINARY)}
    for j in DOC["raw"]:
        model = j["raw"]["host"]["cpu_models"][0]
        for r in j["raw"]["records"]:
            if r["kind"] in ("ladder", "sustain"):
                seen[r["system"]].append((r["leader_stable"], model, r["named_rate"]))
    assert {s: (sum(not x[0] for x in v), len(v)) for s, v in seen.items()} == {
        OURS: (22, 185),
        ETCD: (0, 198),
        BINARY: (0, 101),
    }
    moved = [x for x in seen[OURS] if not x[0]]
    assert (
        sum("7763" in m for _, m, _ in moved) == 21 and sum("9V45" in m for _, m, _ in moved) == 1
    )
    assert sum(r >= 20_749 for *_, r in seen[OURS]) == 131 and min(r for *_, r in moved) == 20_749
    assert sum(r <= 19_027 for *_, r in seen[OURS]) == 54
    assert sum(r == 128_000 for *_, r in seen[BINARY]) == 22


def test_a_leader_change_on_etcds_side_is_counted(doc):
    attempts(doc, ETCD, "ladder")[0]["leader_stable"] = False
    got = F.facts(doc)["leader"][ETCD]
    assert got["leader_changed"] == 1
    assert got["by_model"][DOC["raw"][0]["raw"]["host"]["cpu_models"][0]]["leader_changed"] == 1


def test_a_dead_member_and_a_failed_check_are_counted(doc):
    attempts(doc, OURS, "ladder")[0]["members_alive"] = False
    attempts(doc, BINARY, "ladder")[1]["check"] = "the logs differ"
    got = F.facts(doc)
    assert (got["members_died"], got["checks_failed"]) == (1, 1)


def test_the_60_s_rates_are_acknowledged_over_the_window(doc):
    r = attempts(doc, ETCD, "sustain")[0]
    r["client"]["acked"] = 60 * 10_000
    got = F.facts(doc)["sustain"]
    assert got["acked_per_s"][ETCD]["min"] == 10_000
    # etcd's worse attempt of job 1 is now under ours, its better one is not touched
    assert got["ours_worse_under_etcd_worse"] == 5
    assert got["ours_better_under_etcd_better"] == 3


def test_a_60_s_rung_that_passes_is_not_called_failed(doc):
    for r in attempts(doc, ETCD, "sustain"):
        c = r["client"]
        c["errors"], c["acked"] = 0, c["offered"]
        c["response_hist"] = [[16, c["offered"]]]
    got = F.facts(doc)
    assert got["sustain"]["jobs_failed_300_ms"] == {OURS: 6, ETCD: 5}
    assert got["jobs"][0]["sustain"][ETCD]["why_failed_300_ms"] == [None, None]


def test_the_mount_options_are_read_per_job(doc):
    m = doc["raw"][2]["raw"]["host"]["work_mount"]
    m["options"] = m["options"].replace("nobarrier,", "")
    got = [j["mount_options"] for j in F.facts(doc)["jobs"]]
    assert got[2] == ["data=writeback"] and got[0] == ["nobarrier", "data=writeback"]


def test_an_open_series_is_refused(doc):
    for read in (F.facts, F.more_facts, F.leader_facts):
        with pytest.raises(SystemExit, match="still open"):
            read({**doc, "series": {**doc["series"], "ended": False}})
