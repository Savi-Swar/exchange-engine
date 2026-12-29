"""The committed pod-kill variant result (run 51713681072) and the text written from it."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "podkill-variant-score-51713681072.json"
COMMIT = "648694e0a809ac26700de0be23dc2b457844b026"


def load(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, REPO / path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


po = load("podkill_variant_outcome", "scripts/podkill_variant_outcome.py")
pv = po.pv


@pytest.fixture(scope="module")
def doc() -> dict:
    return json.loads(RESULT.read_text())


def test_the_committed_file_rescores_and_rederives(capsys):
    assert pv.main(["check", str(RESULT)]) == 0
    assert po.main(["check", str(RESULT)]) == 0
    assert capsys.readouterr().out.count("ok") == 2


def test_run_identity_and_attempts(doc):
    assert doc["run"] == "51713681072" and doc["commit"] == COMMIT and doc["complete"]
    o = doc["outcome"]
    assert len(o["jobs"]) == 9 and o["all_jobs_first_attempt"]
    assert {j["run_attempt"] for j in o["jobs"]} == {1}
    assert {j["conclusion"] for j in o["jobs"]} == {"success"}
    assert o["kind_versions"] == ["kind v0.33.0 go1.26.7 linux/amd64"]
    assert {c["cell"]["commit"] for c in doc["raw"].values()} == {COMMIT}


def test_the_scored_outcome(doc):
    assert doc["readme_branch"] == "A" and doc["primary_held"] == 6
    assert all(doc["claims"][k]["held"] for k in doc["primary"])
    assert all(doc["claims"][k]["held"] for k in doc["secondary"])
    assert doc["attribution"].startswith("not made in this attempt")
    c1 = doc["claims"]["1_dep500_every_kill_under_5s"]
    assert (c1["kills"], c1["max_s"], c1["first_kill_max_s"]) == (192, 2.437, 2.322)
    assert doc["outcome"]["kills_without_containerd_times"] == 0
    assert doc["outcome"]["kills_total"] == 576


def test_the_overlap_on_both_clocks(doc):
    o = doc["outcome"]["overlap"]
    assert (o["api_poll_max_s"], o["containerd_exit_max_s"], o["w_s"]) == (2.648, 0.125, 2.648)
    assert (o["old_outlived_ready_containerd_exit"], o["old_outlived_ready_api_poll"]) == (2, 20)
    assert o["api_stop_after_containerd_exit"] == o["kills"] == 192
    c6 = doc["claims"]["6_dep500_overlap_under_5s"]
    assert (c6["poll_max_s"], c6["journal_max_s"]) == (
        o["api_poll_max_s"],
        o["containerd_exit_max_s"],
    )
    assert c6["kills_old_outlived_ready_journal"] == o["old_outlived_ready_containerd_exit"]


def test_the_other_failed_scheduling_events_are_system_pods(doc):
    o = doc["outcome"]
    assert o["dep500_other_failed_scheduling_by_pod"] == {
        "coredns": 48,
        "local-path-provisioner": 24,
    }
    c7 = doc["claims"]["7_dep500_replacement_never_unschedulable"]
    assert c7["other_failed_scheduling_events"] == 72 and c7["replacement_events"] == 0
    assert o["sts_sandbox_after_old_stop_min_s"] == 0.454


def test_no_node_names_uids_or_container_ids(doc):
    assert po.identifiers_left(doc) == []
    text = RESULT.read_text()
    assert po.NODE not in text and not po.UID.search(text)


def sentences(text: str) -> list[str]:
    flat = re.sub(r"\s+", " ", re.sub(r"\*\*", "", text))
    return re.split(r"(?<=[.:])\s+(?=[A-Z])", flat)


def test_readme_192_of_192_carries_scope_and_overlap_beside_it():
    s = sentences((REPO / "README.md").read_text())
    i = next(n for n, x in enumerate(s) if "192 of 192" in x)
    here = " ".join(s[i : i + 3])  # the 192 of 192 sentence and the next one(s) on the trade
    assert "non-default manifest" in s[i]
    for needle in (
        "Ready while the old container still runs",
        "2 of 192",
        "containerd's exit event",
        "0.125 s",
        "20 of 192",
        "API poll",
        "2.648 s",
    ):
        assert needle in here, needle
    # the default's own result is stated unchanged in the same section
    assert "missed cold" in (REPO / "README.md").read_text()


def test_readme_makes_no_attribution_or_cpu_model_sentence():
    text = re.sub(r"\s+", " ", (REPO / "README.md").read_text())
    start = text.index("The per-shard Deployments run")
    part = text[start : text.index("The replicated shard on the three-zone", start)]
    for bad in (
        "because of the controller",
        "comes from the",
        "EPYC",
        "Xeon",
        "because the run order",
    ):
        assert bad not in part, bad


def test_decision_is_proposed_and_signed_as_default():
    text = (REPO / "DECISIONS.md").read_text()
    m = re.search(r"## D\d+\. Kubernetes, the unreplicated shards.*?(?=\n## )", text, re.S)
    assert m and "proposed, not adopted" in m.group(0)
    last = m.group(0).rstrip().splitlines()[-1]
    signed = "- Savi: signed as the default (keep the StatefulSet; per-shard Deployments not"
    assert last.startswith(signed)
    for needle in (
        "2.648 s",
        "0.125 s",
        "2 kills",
        "20 kills",
        "k8s/replicated.yaml",
        "unmeasured",
    ):
        assert needle in m.group(0), needle


def test_pod_base_and_redaction_keep_matches():
    assert po.pod_base("etcd-pk-control-plane") == "etcd"
    assert po.pod_base("exchange-s1-6596564b7-jl6tm") == "exchange-s1"
    assert po.pod_base("kindnet-lsll9") == "kindnet"
    u = "0a164160-01dc-49e0-af0e-73260ad57932"
    raw = {
        "0": {
            "cell": {"blocks": ["b.json"]},
            "blocks": {
                "b.json": {
                    "kills": [{"old_uid": "x", "new_uid": u, "old_container_id": "f" * 64}],
                    "node": {
                        "pod_cpu_requests": {
                            "a/coredns-559f6c778d-5452p": 0.1,
                            "a/coredns-559f6c778d-mwc6v": 0.1,
                        },
                        "failed_scheduling": [{"pod": "r-1-abcde", "uid": u, "count": 1}],
                    },
                }
            },
        }
    }
    r = po.redact(raw)
    b = r["0"]["blocks"]["b.json"]
    assert b["kills"][0]["new_uid"] == b["node"]["failed_scheduling"][0]["uid"]  # still matches
    assert sorted(b["node"]["pod_cpu_requests"]) == ["a/coredns", "a/coredns-2"]
    assert po.identifiers_left(r) == []
    assert po.identifiers_left(raw) != []


ps = load("test_podkill_variant_score_for_result", "tools/tests/test_podkill_variant_score.py")


def test_check_catches_an_edited_outcome_and_a_left_identifier(doc, tmp_path, capsys):
    bad = json.loads(json.dumps(doc))
    bad["outcome"]["overlap"]["api_poll_max_s"] = 2.0
    f = tmp_path / "a.json"
    f.write_text(json.dumps(bad))
    assert po.main(["check", str(f)]) == 1
    bad = json.loads(json.dumps(doc))
    bad["raw"]["0"]["cell"]["note"] = "etcd-" + po.NODE
    f.write_text(json.dumps(bad))
    assert po.main(["check", str(f)]) == 1
    assert "identifiers" in capsys.readouterr().out


def test_attempts_other_than_1_are_not_first_attempt(doc):
    jobs = [{"job": "cell (0, x)", "run_attempt": 1, "conclusion": "success"}] * 8 + [
        {"job": "score", "run_attempt": 2, "conclusion": "success"}
    ]
    assert not po.outcome(doc, jobs, "0" * 64)["all_jobs_first_attempt"]


def test_claim_4_margin_reads_both_statefulset_arms():
    raw = ps.made_raw()
    k = next(ps.arm_blocks(raw, "sts500", "3"))["kills"][2]["containerd"]
    k["new_sandbox_s"] = k["old_stop_returned_s"] + 0.1  # the smallest margin, in sts500 only
    assert po.sts_wait_margin(raw) == 0.1


def test_stand_ins_are_one_to_one():
    ids = [f"{i:08x}-0000-4000-8000-{i:012x}" for i in range(1, 5)]
    cids = [f"{i:064x}" for i in range(1, 4)]

    def blk(a, b, c):
        return {
            "kills": [
                {"old_uid": ids[a], "new_uid": ids[b], "old_container_id": cids[c]},
                {"old_uid": ids[b], "new_uid": ids[a], "old_container_id": cids[c]},
            ]
        }

    raw = {
        "0": {"cell": {"blocks": ["x.json"]}, "blocks": {"x.json": blk(0, 1, 0)}},
        "1": {"cell": {"blocks": ["y.json"]}, "blocks": {"y.json": blk(2, 3, 1)}},
        "2": {"cell": {"blocks": ["z.json"]}, "blocks": {"z.json": blk(0, 3, 2)}},
    }
    out = po.redact(raw)
    pairs = {}  # original -> stand-in, and back
    for c in raw:
        for name, b in raw[c]["blocks"].items():
            for k0, k1 in zip(b["kills"], out[c]["blocks"][name]["kills"], strict=True):
                for f in ("old_uid", "new_uid", "old_container_id"):
                    pairs.setdefault(k0[f], set()).add(k1[f])
    assert all(len(v) == 1 for v in pairs.values())  # no id to two stand-ins
    stand = [next(iter(v)) for v in pairs.values()]
    assert len(set(stand)) == len(stand) == len(ids) + len(cids)  # no two ids to one


def test_the_independent_score_is_recorded(doc):
    assert doc["outcome"]["independent_score"].startswith("Verifier 1 scored run 51713681072")


@pytest.mark.parametrize(
    "plant",
    [
        "0a164160-01dc-49e0-af0e-73260ad57932",  # a pod uid alone
        "4460070100c843165bc59447c74e250dd578cd6249d23c006b36e686e31ca270",  # a container id
        "etcd-" + "pk-control-plane",  # the kind node's name
        "kindnet-lsll9",  # a generated pod-name suffix
    ],
)
def test_check_refuses_each_kind_of_identifier(doc, tmp_path, plant, capsys):
    bad = json.loads(json.dumps(doc))
    bad["raw"]["0"]["cell"]["note"] = plant
    f = tmp_path / "a.json"
    f.write_text(json.dumps(bad))
    assert po.main(["check", str(f)]) == 1 and "identifiers" in capsys.readouterr().out
    bad = json.loads(json.dumps(doc))  # as a key, where pod_cpu_requests keeps pod names
    b = bad["raw"]["0"]["blocks"][bad["raw"]["0"]["cell"]["blocks"][0]]
    b["node"]["pod_cpu_requests"][f"kube-system/{plant}"] = 0.0
    assert po.identifiers_left(bad) != []


def test_check_fails_when_a_scored_figure_is_edited(doc, tmp_path, capsys):
    bad = json.loads(json.dumps(doc))
    bad["claims"]["1_dep500_every_kill_under_5s"]["max_s"] = 2.0
    f = tmp_path / "a.json"
    f.write_text(json.dumps(bad))
    assert po.main(["check", str(f)]) == 1
    assert "claims" in capsys.readouterr().out


def test_redact_shortens_event_pod_names_and_the_scan_sees_suffixes():
    raw = {
        "0": {
            "cell": {"blocks": ["b.json"]},
            "blocks": {
                "b.json": {
                    "kills": [],
                    "node": {
                        "pod_cpu_requests": {"kube-system/kindnet-lsll9": 0.1},
                        "failed_scheduling": [
                            {"pod": "coredns-559f6c778d-5452p", "uid": None, "count": 1},
                            {
                                "pod": "local-path-provisioner-75f7fc7dc5-ctzhl",
                                "uid": None,
                                "count": 1,
                            },
                        ],
                    },
                }
            },
        }
    }
    assert po.identifiers_left(raw) != []  # suffixes in a key and in event pod names
    out = po.redact(raw)
    n = out["0"]["blocks"]["b.json"]["node"]
    assert [e["pod"] for e in n["failed_scheduling"]] == ["coredns", "local-path-provisioner"]
    assert list(n["pod_cpu_requests"]) == ["kube-system/kindnet"]
    assert po.identifiers_left(out) == []


def test_kills_without_times_are_counted(doc):
    bad = json.loads(json.dumps(doc))
    b = bad["raw"]["4"]["blocks"][bad["raw"]["4"]["cell"]["blocks"][3]]
    b["kills"][5]["containerd"]["old_exit_s"] = None
    assert po.outcome(bad, doc["outcome"]["jobs"], "0" * 64)["kills_without_containerd_times"] == 1


def runner_file(tmp_path, raw) -> Path:
    doc = ps.score(raw)
    doc["raw"] = raw
    f = tmp_path / "runner.json"
    f.write_text(json.dumps(doc))
    return f


def test_build_refuses_identifiers_it_does_not_replace_and_a_changed_score(tmp_path, monkeypatch):
    jobs = tmp_path / "jobs.tsv"
    jobs.write_text("cell (0, x)\t1\tcompleted\tsuccess\n")
    raw = ps.made_raw()
    raw["0"]["cell"]["note"] = "etcd-" + po.NODE  # not a field redact() replaces
    assert (
        po.main(["build", str(runner_file(tmp_path, raw)), str(jobs), str(tmp_path / "o.json")])
        == 1
    )
    raw = ps.made_raw()
    real = po.redact

    def shifting(r):
        out = real(r)
        out["0"]["blocks"]["block-0-base.json"]["kills"][0]["ready"] = 9.0
        return out

    monkeypatch.setattr(po, "redact", shifting)
    assert (
        po.main(["build", str(runner_file(tmp_path, raw)), str(jobs), str(tmp_path / "o.json")])
        == 1
    )
    assert not (tmp_path / "o.json").exists()
