"""scripts/cost_model.py: cost per million messages on GKE Autopilot, from measured CPU."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from exchange_tools.rounding import fmt, scaled

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("cm", REPO / "scripts" / "cost_model.py")
cm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cm)

PRICES = json.loads(cm.PRICES.read_text())
GIB = 2**30


def row(
    cores=1.0, rate=10_000.0, pods=1, peak=None, followers=0, known=True, epm=1.0, mpno=1.0, log=0.0
):
    """A run with `pods` pods sharing `cores` evenly."""
    return {
        "pods": [
            {"name": f"p{i}", "cores": cores / pods, "peak_gib": peak, "log_bytes_per_message": log}
            for i in range(pods)
        ],
        "rate": rate,
        "replication_followers": followers,
        "events_per_message": epm if known else None,
        "messages_per_new_order": mpno,
    }


def test_the_committed_estimate_is_what_the_committed_inputs_give():
    assert cm.main(["cost_model.py", "check"]) == 0


def test_check_fails_when_the_committed_result_differs(tmp_path):
    other = tmp_path / "out.json"
    other.write_text(cm.OUT.read_text().replace('"rows": 18', '"rows": 19', 1))
    assert cm.main(["cost_model.py", "check", str(other)]) == 1


def test_one_row_priced_by_hand():
    # 1 pod using 1 core at 10,000 messages/s, 1 event per message, no replication,
    # 100 bytes of log per message, 1.5 messages per new order.
    got = cm.price_row(row(log=100.0, mpno=1.5), PRICES, 1.0)
    vcpu, gib = 1.0, 1.0  # 1 GiB per vCPU is the class's lowest ratio
    compute = vcpu * 0.0445 + gib * 0.0049225
    msgs_hour = 10_000 * 3600
    storage = 1.0 * 0.0001389 + msgs_hour * 24 * 100 / GIB * 0.000136986
    data = msgs_hour * 64 / GIB * 0.008 + msgs_hour * (16 + 48) / GIB * (0.008 + 0.12)
    fixed = 0.10 + 0.025
    total = compute + storage + data + fixed
    per_m = 1e6 / msgs_hour
    assert got["compute_per_hour"] == pytest.approx(compute, abs=1e-6)
    assert got["storage_per_hour"] == pytest.approx(storage, abs=1e-6)
    assert got["data_per_hour"] == pytest.approx(data, abs=1e-6)
    assert got["fixed_per_hour"] == pytest.approx(fixed)
    assert got["total_per_million"] == pytest.approx(total * per_m, abs=1e-6)
    assert got["total_per_million_new_orders"] == pytest.approx(total * per_m * 1.5, abs=1e-6)
    assert got["compute_share"] == pytest.approx(compute / total, abs=1e-6)
    assert got["fixed_share"] == pytest.approx(fixed / total, abs=1e-6)


def test_half_busy_requests_twice_the_cpu_used():
    used = cm.price_row(row(cores=2.0, pods=2), PRICES, cm.SIZINGS["used"])
    half = cm.price_row(row(cores=2.0, pods=2), PRICES, cm.SIZINGS["half_busy"])
    assert used["vcpu_requested"] == pytest.approx(2.0)
    assert half["vcpu_requested"] == pytest.approx(4.0)


def test_cpu_requests_round_up_to_a_quarter_vcpu():
    # without bursting Autopilot rounds each pod's CPU request up to the next 0.25 vCPU
    for cores, want in ((0.26, 0.5), (0.5, 0.5), (0.51, 0.75), (1.0, 1.0), (1.01, 1.25)):
        assert cm.pod_request(cores, 1.0, None, PRICES)[0] == pytest.approx(want), cores
    # and memory follows the rounded CPU at 1 GiB per vCPU
    assert cm.pod_request(0.51, 1.0, None, PRICES)[1] == pytest.approx(0.75)


def test_autopilot_minimums_per_pod():
    # 3 pods sharing 0.03 cores: each pod is raised to 250m CPU and 512 MiB.
    got = cm.price_row(row(cores=0.03, pods=3), PRICES, 1.0)
    assert got["vcpu_requested"] == pytest.approx(0.75)
    # 0.25 vCPU at 1 GiB per vCPU is 0.25 GiB, under the 512 MiB floor: 3 x 0.5
    assert got["gib_requested"] == pytest.approx(1.5)
    tiny = cm.price_row(row(cores=0.0, pods=1), PRICES, 1.0)
    assert tiny["vcpu_requested"] == pytest.approx(0.25)
    assert tiny["gib_requested"] == pytest.approx(0.5)


def test_each_pod_is_sized_from_its_own_cpu():
    # 1.1 cores on one pod and 0.1 on another: 1.25 + 0.25, not 2 x 0.75 (even split)
    r = row(pods=2)
    r["pods"][0]["cores"], r["pods"][1]["cores"] = 1.1, 0.1
    assert cm.price_row(r, PRICES, 1.0)["vcpu_requested"] == pytest.approx(1.5)
    doc = json.loads(cm.OUT.read_text())
    for day in doc["workloads"]["venue"]["rows"]:
        names = [p["name"] for p in day["pods"]]
        assert names == ["shard0", "shard1", "shard2", "fix_gateway", "ws_gateway"]
        assert sum(p["cores"] for p in day["pods"]) == pytest.approx(day["cores"], abs=1e-5)
    for rep in doc["workloads"]["replicated"]["rows"]:
        assert [p["name"] for p in rep["pods"]] == ["replica0", "replica1", "replica2"]


def test_a_measured_peak_above_the_ratio_raises_memory():
    got = cm.price_row(row(cores=0.5, pods=1, peak=3.0), PRICES, 1.0)
    assert got["gib_requested"] == pytest.approx(3.0)
    below = cm.price_row(row(cores=0.5, pods=1, peak=0.1), PRICES, 1.0)
    assert below["gib_requested"] == pytest.approx(0.5)


def test_data_costs_apply_only_where_they_are_modelled():
    venue = cm.price_row(row(known=False), PRICES, 1.0)
    assert venue["data_per_hour"] == 0.0
    repl = cm.price_row(row(known=False, followers=2), PRICES, 1.0)
    msgs_hour = 10_000 * 3600
    assert repl["data_per_hour"] == pytest.approx(msgs_hour * 2 * 48 / GIB * 0.01, abs=1e-6)


def test_the_flow_has_the_new_orders_the_model_uses(tmp_path):
    from exchange_tools import gen_flow

    out = tmp_path / "flow.bin"
    assert gen_flow.main([str(out), "-n", "600000", "-k", "8", "-s", "1"]) == 0
    data = out.read_bytes()
    assert len(data) == cm.FLOW_MESSAGES * 48
    new = sum(1 for i in range(0, len(data), 48) if data[i] == 0)  # MsgKind::New
    assert new == cm.FLOW_NEW_ORDERS


def test_the_rows_come_from_the_named_runs():
    doc = json.loads(cm.OUT.read_text())
    w = doc["workloads"]
    assert w["shard"]["summary"]["rows"] == 18  # 3 runners x 6 pairs, change arm only
    assert w["replicated"]["summary"]["rows"] == 72  # 12 runners x 6 pairs
    assert w["venue"]["summary"]["rows"] == 7  # one per competition day
    assert all(len(r["pods"]) == 3 for r in w["replicated"]["rows"])
    assert all(len(r["pods"]) == 5 for r in w["venue"]["rows"])
    week = json.loads((REPO / "bench/results/week-48311845440.json").read_text())
    for r in w["venue"]["rows"]:
        assert r["messages_per_new_order"] == pytest.approx(week["messages"] / week["new_orders"])
    # CPU per message recomputed from each row's own cores and rate
    for wl in w.values():
        for r in wl["rows"]:
            assert r["cpu_us_per_message"] == pytest.approx(r["cores"] / r["rate"] * 1e6, rel=1e-5)


def test_the_target_is_judged_per_new_order(tmp_path):
    doc = cm.build()
    every = [r for w in doc["workloads"].values() for r in w["rows"]]
    assert doc["worst_total_per_million"] == max(
        r["priced"]["half_busy"]["total_per_million"] for r in every
    )
    assert doc["worst_total_per_million_new_orders"] == max(
        r["priced"]["half_busy"]["total_per_million_new_orders"] for r in every
    )
    assert doc["worst_total_per_million_new_orders"] > doc["worst_total_per_million"]
    assert doc["target_met_in_every_row"] is True
    # Fixed costs of $1.20 an hour: the worst venue day passes $0.50 per million new
    # orders while staying under it per million messages.
    p = dict(PRICES)
    p["cluster_fee_hour"] = 1.00
    p["forwarding_rule_hour"] = 0.20
    f = tmp_path / "prices.json"
    f.write_text(json.dumps(p))
    dear = cm.build(f)
    assert dear["worst_total_per_million"] < cm.TARGET
    assert dear["target_met_in_every_row"] is False
    assert dear["prices"] == str(f)


def test_the_venue_client_bytes_that_would_reach_the_target():
    doc = cm.build()
    kb = doc["venue_client_kb_per_message_to_target"]
    out = PRICES["lb_data_out_gib"] + PRICES["internet_egress_north_america_gib"]
    worst = max(
        r["priced"]["half_busy"]["total_per_million"] * r["messages_per_new_order"]
        + kb * 1000 * 1e6 / GIB * out * r["messages_per_new_order"]
        for r in doc["workloads"]["venue"]["rows"]
    )
    assert worst == pytest.approx(cm.TARGET, abs=1e-5)


def test_fixed_costs_alone_reach_the_target_below_about_69_messages_a_second():
    doc = json.loads(cm.OUT.read_text())
    assert doc["fixed_per_hour"] == pytest.approx(0.125)
    assert doc["fixed_only_reaches_target_below_rate"] == pytest.approx(69.444444)


# README's price table: (row label start, [(price file path, scale)], source key in "sources")
PRICE_ROWS = [
    ("Autopilot Pod vCPU", [("autopilot_general_purpose.vcpu_hour", 1)], "gke"),
    ("Autopilot Pod memory", [("autopilot_general_purpose.gib_hour", 1)], "gke"),
    ("Autopilot Pod ephemeral storage", [("autopilot_ephemeral_gib_hour", 1)], "gke"),
    ("Cluster management fee", [("cluster_fee_hour", 1)], "gke"),
    ("GKE free tier credit", [("free_tier_credit_month", 1)], "gke"),
    (
        "Smallest Pod",
        [
            ("autopilot_general_purpose_rules.min_vcpu_per_pod", 1000),
            ("autopilot_general_purpose_rules.min_gib_per_pod", 1024),
        ],
        "autopilot_requests",
    ),
    (
        "CPU request step",
        [("autopilot_general_purpose_rules.vcpu_increment", 1)],
        "autopilot_requests",
    ),
    (
        "Memory per vCPU",
        [
            ("autopilot_general_purpose_rules.min_gib_per_vcpu", 1),
            ("autopilot_general_purpose_rules.max_gib_per_vcpu", 1),
        ],
        "autopilot_requests",
    ),
    (
        "Default ephemeral storage request",
        [("autopilot_general_purpose_rules.default_ephemeral_gib_per_container", 1)],
        "autopilot_requests",
    ),
    ("Forwarding rule", [("forwarding_rule_hour", 1)], "load_balancing"),
    ("Load balancer data", [("lb_data_in_gib", 1), ("lb_data_out_gib", 1)], "load_balancing"),
    ("Internet data transfer out", [("internet_egress_north_america_gib", 1)], "network"),
    ("Data between zones", [("inter_zone_gib", 1)], "network"),
    ("Balanced persistent disk", [("pd_balanced_gib_hour", 1)], "disks"),
]


def test_the_readme_price_table_matches_the_price_file():
    import re

    readme = (REPO / "README.md").read_text()
    table = readme.split("**Prices.**", 1)[1].split("**Sizing assumptions.**", 1)[0]
    assert PRICES["retrieved"] in table
    rows = [line for line in table.splitlines() if line.startswith("| ") and "---" not in line]
    assert len(rows) == len(PRICE_ROWS) + 1  # the header
    for label, paths, source in PRICE_ROWS:
        (line,) = [r for r in rows if r.startswith(f"| {label}")]
        _, _, price, page, _ = line.split("|")
        shown = [float(x) for x in re.findall(r"\d+(?:\.\d+)?", price)]
        want = []
        for path, scale in paths:
            v = PRICES
            for k in path.split("."):
                v = v[k]
            want.append(round(v * scale, 9))
        assert shown == want, (label, shown, want)
        assert f"({PRICES['sources'][source]})" in page, label


def _readme_cost_section() -> str:
    readme = (REPO / "README.md").read_text()
    return readme.split("### Cost on GKE Autopilot", 1)[1].split("\n## ", 1)[0]


def test_the_readme_figures_written_as_text_match_the_result():
    doc = json.loads(cm.OUT.read_text())
    text = " ".join(_readme_cost_section().split())
    w = doc["workloads"]
    shard = w["shard"]["summary"]["messages_per_new_order"]["max"]
    venue = w["venue"]["summary"]["messages_per_new_order"]["max"]
    assert f"({shard:.2f} in the binary runs' flow, {venue:.2f} over the competition week)" in text
    kb = doc["venue_client_kb_per_message_to_target"]
    assert f"at about {kb:.2f} kB of responses per message" in text


def test_what_the_readme_says_the_cost_is_made_of():
    doc = json.loads(cm.OUT.read_text())
    text = " ".join(_readme_cost_section().split())
    w = doc["workloads"]
    # "In the binary runs most of it is data transfer, mainly the responses' internet
    # transfer out."
    claim = "In the binary runs most of it is data transfer, mainly the responses' internet"
    assert claim + " transfer out." in text
    for name in ("shard", "replicated"):
        for r in w[name]["rows"]:
            for s in cm.SIZINGS:
                priced = r["priced"][s]
                assert priced["data_share"] > 0.5, (name, s)
                msgs_hour = r["rate"] * 3600
                out_bytes = cm.RESPONSE_HEADER + cm.EVENT_BYTES * r["events_per_message"]
                egress = msgs_hour * out_bytes / GIB * PRICES["internet_egress_north_america_gib"]
                assert egress > priced["data_per_hour"] / 2, (name, s)
    # "At the competition's rate the cluster fee and forwarding rule are A to B% of it with
    # Pods at 50% CPU and C to D% with Pods 100% busy": both sizings, read from the result
    half = w["venue"]["summary"]["half_busy_fixed_share"]
    used = w["venue"]["summary"]["used_fixed_share"]
    pct = lambda x: fmt(scaled(x, 100), 0, "high")  # noqa: E731  fixed share: rounded down
    assert (
        f"the cluster fee and forwarding rule are {pct(half['min'])} to {pct(half['max'])}% of it"
        f" with Pods at 50% CPU and {pct(used['min'])} to {pct(used['max'])}% with Pods 100% busy"
    ) in text
    # the README's target sentence is per million new orders, the unit the target is judged in
    assert "is under the roadmap's $0.50 per million new orders at both ends of its range" in text
    # the worst run named in the text is the worst per million new orders
    worst = doc["worst_total_per_million_new_orders"]
    assert f"with Pods at 50% CPU, is ${worst:.3f}" in text
    assert worst == w["venue"]["summary"]["half_busy_total_per_million_new_orders"]["max"]


def test_each_venue_pod_is_its_own_process_over_the_day():
    week = json.loads((REPO / "bench/results/week-48311845440.json").read_text())
    got = cm.venue_rows(week, cm.SOURCES["venue"])
    assert len(got) == len(week["days"])
    for row, day in zip(got, week["days"], strict=True):
        wall = day["cpu"]["wall_s"]
        for pd in row["pods"]:
            own = day["cpu"]["venue"][pd["name"]]["cpu_s"] / wall
            assert pd["cores"] == pytest.approx(own), (day["day"], pd["name"])
        # the FIX gateway uses far less than an even share: it sits on the 250m floor
        cores = {pd["name"]: pd["cores"] for pd in row["pods"]}
        assert cores["fix_gateway"] < sum(cores.values()) / len(cores)
        assert row["rate"] == pytest.approx(day["messages"] / wall)
        assert row["events_per_message"] is None
