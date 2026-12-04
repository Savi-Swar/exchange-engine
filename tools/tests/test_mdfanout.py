from exchange_tools.mdfanout import markdown


def result() -> dict:
    run = {
        "subscribers": 1000,
        "channels": 10,
        "offered_rate": 1000,
        "orders": 20000,
        "errors": 0,
        "deliveries": 26_000_000,
        "latency_us": {"p50": 410.2, "p99": 1830.5, "p999": 2600.0, "max": 9100.0},
        "skew_us": {"p50": 300.0, "p99": 1500.0, "max": 8000.0},
        "dropped_subscribers": 0,
    }
    return {
        "utc": "2026-12-04T05:00:00+00:00",
        "commit": "abcdef0123",
        "machine": {
            "cpu": "Apple M4",
            "cores": 10,
            "load_avg_1m": 1.4,
            "state": {"swap_used_mb": 900.0, "heavy_processes": []},
        },
        "symbols": 4,
        "channels": 10,
        "offered_rate": 1000,
        "seconds": 20.0,
        "runs": [
            {**run, "subscribers": 100, "latency_us": {**run["latency_us"], "p99": 85.25}},
            run,
        ],
    }


def test_markdown_has_one_row_per_subscriber_count():
    md = markdown(result())
    assert "commit `abcdef0`" in md and "0 other process(es)" in md
    assert (
        "| 1,000 | 26,000,000 | 410 µs | 1,830 µs | 2,600 µs | 9,100 µs | 1,500 µs | 0 | 0 |" in md
    )
    assert "| 100 | 26,000,000 | 410 µs | 85.2 µs |" in md
