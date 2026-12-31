from pathlib import Path

from exchange_tools.auction_bench import markdown, update_readme
from exchange_tools.readme_check import NUM

STATE = {"load_avg": [1.2, 1.0, 0.9], "swap_used_mb": 0.0, "heavy_processes": []}


def result() -> dict:
    run = {
        "processes": 2,
        "per_process_per_s": [4_000_000, 3_900_000],
        "aggregate_per_s": 7_800_000,
    }
    svc = {
        "kind": "local",
        "bidders": 8,
        "offered_rate": 20000,
        "auctions_per_s": 19876.4,
        "rtt_us": {"p50": 80, "p99": 300, "p999": 900, "max": 2000},
        "response_us": {"p50": 90, "p99": 350, "p999": 1000, "max": 2100},
        "timeouts": 0,
        "errors": 0,
        "log_replay_identical": True,
    }
    return {
        "utc": "2026-12-03T23:00:00+00:00",
        "commit": "16a7dac0",
        "machine": {"cpu": "Apple M4", "cores": 10, "state": STATE},
        "core_bidders": 20,
        "core_count": 5_000_000,
        "repeat": 3,
        "core": [
            {
                "processes": 2,
                "aggregate_per_s": 7_800_000,
                "median_run": run,
                "runs_aggregate_per_s": [7_700_000, 7_800_000, 7_900_000],
            }
        ],
        "core_spread_pct": {"2": 1.3},
        "threads": 64,
        "seconds": 5.0,
        "tmax_ms": 50,
        "service": [svc, {**svc, "kind": "remote", "bidders": 4, "log_replay_identical": False}],
    }


def test_markdown_carries_every_row_and_the_machine_state():
    md = markdown(result())
    assert "| 2 | 7,800,000 | ±1.3% | 4,000,000, 3,900,000 |" in md
    assert "| 8 in process | 20,000 | 19,876 | 80 µs | 300 µs | 350 µs | 0 | 0 | identical |" in md
    assert "bidder_sim over gRPC" in md and "DIFFERENT" in md
    assert (
        "Load average at start 1.2, swap in use 0.0 MiB, "
        "0 other process(es) above half a core or 1 GiB." in md
    )


def test_markdown_is_deterministic_for_readme_check():
    assert markdown(result()) == markdown(result())
    assert NUM.search(markdown(result()))  # numbers live in the block, not in prose


def test_update_readme_replaces_only_the_block(tmp_path: Path):
    p = tmp_path / "README.md"
    p.write_text("a 1\n<!-- auction:start -->\nold\n<!-- auction:end -->\nb 2\n")
    update_readme(p, "new")
    assert p.read_text() == "a 1\n<!-- auction:start -->\nnew\n<!-- auction:end -->\nb 2\n"
