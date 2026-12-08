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


def _run(variant: str, n: int, p99: float, complete: bool = True) -> dict:
    return {
        "variant": variant,
        "subscribers": n,
        "deliveries": 1,
        "errors": 0,
        "dropped_subscribers": 0 if complete else 3,
        "complete": complete,
        "expected_updates_per_subscriber": 30000,
        "min_updates_per_subscriber": 30000 if complete else 29000,
        "latency_us": {"p50": p99 / 4, "p99": p99, "p999": p99 * 2, "max": p99 * 3},
    }


def test_summary_ranges_per_variant_and_count():
    from exchange_tools.mdfanout import summarize

    s = summarize(
        [
            _run("base", 1000, 2500.0),
            _run("change", 1000, 900.0),
            _run("base", 1000, 2100.0),
            _run("change", 1000, 1500.0),
        ]
    )
    by = {x["variant"]: x for x in s}
    assert by["base"]["p99_us"] == [2100.0, 2500.0] and by["base"]["repeats"] == 2
    assert not by["base"]["meets_target"]
    assert by["change"]["p99_us"] == [900.0, 1500.0] and by["change"]["meets_target"]


def test_incomplete_feed_never_meets_target():
    from exchange_tools.mdfanout import summarize

    s = summarize([_run("x", 1000, 100.0), _run("x", 1000, 100.0, complete=False)])[0]
    assert not s["complete"] and not s["meets_target"] and s["dropped_subscribers"] == 3
    assert s["min_updates_per_subscriber"] == [30000, 29000]


def test_one_slow_repeat_fails_the_target():
    from exchange_tools.mdfanout import summarize

    s = summarize([_run("x", 1000, 1000.0), _run("x", 1000, 2000.0)])[0]
    assert not s["meets_target"]  # the worst repeat decides; 2,000 is not under 2 ms
