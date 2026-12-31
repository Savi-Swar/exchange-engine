from exchange_tools.scale import markdown


def result() -> dict:
    def row(p, slow, fast, noise):
        return {
            "shards": p,
            "aggregate_msgs_per_sec": p * slow,
            "slowest_shard": slow,
            "fastest_shard": fast,
            "per_shard": [{"median_msgs_per_sec": slow, "noise_pct": noise, "runs": [slow]}],
        }

    return {
        "utc": "2026-12-03T23:00:00+00:00",
        "commit": "abcdef12",
        "machine": {
            "cpu": "Apple M4",
            "cores": 10,
            "load_avg_1m": 1.1,
            "state": {"swap_used_mb": 0.0, "heavy_processes": []},
        },
        "input_name": "flow.bin",
        "messages": 1_000_000,
        "repeat": 5,
        "rows": [row(1, 10_000_000, 10_000_000, 2.0), row(4, 9_000_000, 9_500_000, 3.5)],
    }


def test_efficiency_is_against_the_one_shard_rate():
    md = markdown(result())
    assert "| 1 | 10,000,000 | 100% | 10,000,000 | 10,000,000 | ±2.0% |" in md
    assert "| 4 | 36,000,000 | 90% | 9,000,000 | 9,500,000 | ±3.5% |" in md
    assert (
        "Load average at start 1.1, swap in use 0.0 MiB, "
        "0 other process(es) above half a core or 1 GiB." in md
    )
