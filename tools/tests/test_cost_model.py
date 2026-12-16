"""scripts/cost_model.py: cost per million messages on GKE Autopilot, from measured CPU."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("cm", REPO / "scripts" / "cost_model.py")
cm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cm)

PRICES = json.loads(cm.PRICES.read_text())
GIB = 2**30


def row(cores=1.0, rate=10_000.0, pods=1, peak=None, followers=0, known=True, epm=1.0):
    return {
        "cores": cores,
        "rate": rate,
        "pods": pods,
        "peak_gib_per_pod": peak,
        "replication_followers": followers,
        "client_bytes_known": known,
        "events_per_message": epm if known else None,
    }


def test_the_committed_estimate_is_what_the_committed_inputs_give():
    assert cm.main(["cost_model.py", "check"]) == 0


def test_one_row_priced_by_hand():
    # 1 pod using 1 core at 10,000 messages/s, 1 event per message, no replication.
    got = cm.price_row(row(), PRICES, 1.0)
    vcpu, gib = 1.0, 1.0  # 1 GiB per vCPU is the class's lowest ratio
    compute = vcpu * 0.0445 + gib * 0.0049225
    msgs_hour = 10_000 * 3600
    data = msgs_hour * 64 / GIB * 0.008 + msgs_hour * (16 + 48) / GIB * 0.008
    fixed = 0.10 + 0.025
    per_m = 1e6 / msgs_hour
    assert got["compute_per_hour"] == pytest.approx(compute, abs=1e-6)
    assert got["data_per_hour"] == pytest.approx(data, abs=1e-6)
    assert got["fixed_per_hour"] == pytest.approx(fixed)
    assert got["total_per_million"] == pytest.approx((compute + data + fixed) * per_m, abs=1e-6)
    assert got["fixed_share"] == pytest.approx(fixed / (compute + data + fixed), abs=1e-6)


def test_half_busy_requests_twice_the_cpu_used():
    used = cm.price_row(row(cores=1.0, pods=2), PRICES, cm.SIZINGS["used"])
    half = cm.price_row(row(cores=1.0, pods=2), PRICES, cm.SIZINGS["half_busy"])
    assert used["vcpu_requested"] == pytest.approx(1.0)
    assert half["vcpu_requested"] == pytest.approx(2.0)


def test_autopilot_minimums_per_pod():
    # 3 pods sharing 0.03 cores: each pod is raised to 250m CPU and 512 MiB.
    got = cm.price_row(row(cores=0.03, pods=3), PRICES, 1.0)
    assert got["vcpu_requested"] == pytest.approx(0.75)
    # 0.25 vCPU at 1 GiB per vCPU is 0.25 GiB, under the 512 MiB floor: 3 x 0.5
    assert got["gib_requested"] == pytest.approx(1.5)
    tiny = cm.price_row(row(cores=0.0, pods=1), PRICES, 1.0)
    assert tiny["vcpu_requested"] == pytest.approx(0.25)
    assert tiny["gib_requested"] == pytest.approx(0.5)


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


def test_the_rows_come_from_the_named_runs():
    doc = json.loads(cm.OUT.read_text())
    w = doc["workloads"]
    assert w["shard"]["summary"]["rows"] == 18  # 3 runners x 6 pairs, change arm only
    assert w["replicated"]["summary"]["rows"] == 72  # 12 runners x 6 pairs
    assert w["venue"]["summary"]["rows"] == 7  # one per competition day
    assert all(r["pods"] == 3 for r in w["replicated"]["rows"])
    assert all(r["pods"] == 5 for r in w["venue"]["rows"])
    # CPU per message recomputed from each row's own cores and rate
    for wl in w.values():
        for r in wl["rows"]:
            assert r["cpu_us_per_message"] == pytest.approx(r["cores"] / r["rate"] * 1e6, rel=1e-5)


def test_the_target_flag_follows_the_worst_row(tmp_path):
    doc = cm.build()
    assert doc["worst_total_per_million"] == max(
        r["priced"]["half_busy"]["total_per_million"]
        for w in doc["workloads"].values()
        for r in w["rows"]
    )
    assert doc["target_met_in_every_row"] is True
    # Ten times the fixed prices: the venue's rows (about 900 messages/s) pass $0.50.
    p = dict(PRICES)
    p["cluster_fee_hour"] = 1.0
    p["forwarding_rule_hour"] = 1.0
    f = tmp_path / "prices.json"
    f.write_text(json.dumps(p))
    dear = cm.build(f)
    assert dear["target_met_in_every_row"] is False
    assert dear["prices"] == str(f)
    assert dear["fixed_only_reaches_target_below_rate"] == pytest.approx(2.0 / 0.5 * 1e6 / 3600)


def test_fixed_costs_alone_reach_the_target_below_about_69_messages_a_second():
    doc = json.loads(cm.OUT.read_text())
    assert doc["fixed_per_hour"] == pytest.approx(0.125)
    assert doc["fixed_only_reaches_target_below_rate"] == pytest.approx(69.444444)


# README's price table: (row label start, [(price file path, scale)], source key in "sources")
PRICE_ROWS = [
    ("Autopilot Pod vCPU", [("autopilot_general_purpose.vcpu_hour", 1)], "gke"),
    ("Autopilot Pod memory", [("autopilot_general_purpose.gib_hour", 1)], "gke"),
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
        "Memory per vCPU",
        [
            ("autopilot_general_purpose_rules.min_gib_per_vcpu", 1),
            ("autopilot_general_purpose_rules.max_gib_per_vcpu", 1),
        ],
        "autopilot_requests",
    ),
    ("Forwarding rule", [("forwarding_rule_hour", 1)], "load_balancing"),
    ("Load balancer data", [("lb_data_in_gib", 1), ("lb_data_out_gib", 1)], "load_balancing"),
    ("Data between zones", [("inter_zone_gib", 1)], "network"),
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
