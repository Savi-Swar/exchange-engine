"""scripts/udp_cost_report.py: stages of one order's updates on the UDP feed, from
the shard's sendto trace, md_fanout's per-update trace and its reader passes."""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "udp_cost_report", REPO / "scripts" / "udp_cost_report.py"
)
ucr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ucr)

SERVER = "first_seq,last_seq,t_send0_ns,t_send1_ns,packets,cpu_send_ns"
CLIENT = (
    "seq,t_intended_ns,t_submit_ns,t_submit_done_ns,recv_n,t_first_ns,t_p50_ns,t_p99_ns,t_last_ns"
)
PASSES = "thread,t_wake_ns,t_end_ns,ready"


def write(tmp: Path, server: list[str], client: list[str], passes: list[str] | None):
    (tmp / "s.csv").write_text("\n".join([SERVER, *server]) + "\n")
    (tmp / "c.csv").write_text("\n".join([CLIENT, *client]) + "\n")
    p = None
    if passes is not None:
        (tmp / "p.csv").write_text("\n".join([PASSES, *passes]) + "\n")
        p = str(tmp / "p.csv")
    return str(tmp / "s.csv"), str(tmp / "c.csv"), p


def test_stages_of_one_order(tmp_path):
    # Order intended at 0, Submit 0.1 -> 1.5 ms. Its publish holds updates 10..12:
    # sendto 0.3 -> 1.2 ms (0.8 ms CPU, 2 packets). Receipts 0.5 -> 1.6 ms. Reader
    # thread 0 woke at 0.4 ms, thread 1 at 0.9 ms (an earlier pass at 0.2 ms counts
    # for no order: it is before the sendto).
    server = ["10,12,300000,1200000,2,800000"]
    client = [
        "11,0,100000,1500000,1000,700000,1000000,1500000,1550000",
        "10,0,100000,1500000,1000,500000,900000,1400000,1600000",  # the order's first update
    ]
    passes = ["0,400000,700000,300", "1,200000,250000,10", "1,900000,1500000,333"]
    r = ucr.report(*write(tmp_path, server, client, passes))
    assert r["orders"] == 1 and r["unmatched"] == 0
    assert r["order"]["p50"] == 300.0
    assert r["sendto"]["p50"] == 900.0
    assert r["sendto_cpu"]["p50"] == 800.0
    assert r["first_after"]["p50"] == -700.0  # first receipt 0.7 ms before sendto returned
    assert r["readers"]["p50"] == 400.0  # 1.2 -> 1.6 ms
    assert r["wake"]["p50"] == 600.0  # latest first wake after 0.3 ms: thread 1 at 0.9
    assert r["drain"]["p50"] == 700.0  # 0.9 -> 1.6 ms
    assert r["rtt"]["p50"] == 1400.0
    assert r["reply"]["p50"] == 300.0
    assert r["last"]["p50"] == 1600.0
    assert r["sendto_share"] == round(0.9 / 1.6, 3)
    assert r["first_before_send_end"] == 1.0
    assert r["passes"]["n"] == 3


def test_an_order_with_no_publish_is_unmatched(tmp_path):
    server = ["10,12,300000,1200000,2,800000"]
    client = [
        "10,0,1,2,5,500000,500000,500000,500000",
        "20,5000000,1,2,5,5500000,5500000,5500000,5500000",  # seq 20 is past 10..12
    ]
    r = ucr.report(*write(tmp_path, server, client, None))
    assert r["orders"] == 2 and r["unmatched"] == 1
    assert "wake" not in r and "passes" not in r
