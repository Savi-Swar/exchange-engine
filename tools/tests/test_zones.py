from exchange_tools.zones import markdown


def result() -> dict:
    stats = {"n": 1000, "p50": 71.2, "p90": 88.0, "p99": 98.4, "max": 104.9}
    return {
        "_file": "zones-sim-20261204T000000Z.json",
        "tick_ms": 0.1,
        "election_timeout_ms": [50, 100],
        "heartbeat_ms": 15,
        "delay_ms": {"intra_zone": [0.1, 0.2], "cross_zone_extra": [0.5, 1.0]},
        "failures_per_layout": 1000,
        "seed": 42,
        "layouts": [
            {
                "layout": "3 replicas, 3 zones",
                "zones": [0, 1, 2],
                "failover_ms": stats,
                "failover_under_100ms": 996,
                "commit_ms": {"n": 5000, "p50": 1.42, "p90": 1.8, "p99": 2.07, "max": 2.4},
                "stuck": 0,
                "extra_elections": 3,
                "violations": 0,
                "converged": True,
            },
            {
                "layout": "old run",
                "zones": [0, 0, 0],
                "failover_ms": stats,
                "commit_ms": {"n": 5000, "p50": 0.3, "p90": 0.3, "p99": 0.4, "max": 0.4},
                "stuck": 0,
                "extra_elections": 0,
                "violations": 0,
                "converged": True,
            },
        ],
    }


def test_markdown_rows_carry_every_layout_and_the_simulated_setup():
    md = markdown(result())
    assert "simulated time, seed 42" in md
    assert "1,000 leader crashes per layout" in md
    assert "plus 0.5 to 1.0 ms between zones" in md
    row = "| 3 replicas, 3 zones | 71.2 / 98.4 / 104.9 ms | 996 of 1,000 | 1.42 / 2.07 ms | 3 | 0 |"
    assert row in md
    assert "| old run | 71.2 / 98.4 / 104.9 ms | n/a |" in md
