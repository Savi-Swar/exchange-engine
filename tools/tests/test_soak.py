from exchange_tools.soak import last_progress, markdown


def result(logged: int = 172_800_000) -> dict:
    return {
        "_file": "soak-20261204T000000Z.json",
        "shards": 3,
        "seconds": 86_400.0,
        "offered_rate": 2000,
        "achieved_rate": 1999.6,
        "commit": "abcdef0123",
        "machine": {"load_avg_1m": 1.2},
        "timeline": [
            {"elapsed_s": 0, "rss_mb": [40.0, 41.5, None], "load_avg": [1.2], "client": None},
            {"elapsed_s": 86_000, "rss_mb": [52.0, 55.4, 50.1], "load_avg": [1.0], "client": None},
        ],
        "check": {
            "client_ok": 172_800_000,
            "client_errors": 0,
            "logged": logged,
            "reproduced": 3,
        },
    }


def test_markdown_reports_the_gap_between_answered_and_logged():
    md = markdown(result())
    assert "3 shards, 24.0 hours at 2,000 orders/s offered, commit `abcdef0`" in md
    assert "| dropped (answered but not logged) or duplicated (logged twice) | 0 |" in md
    assert "| shard logs reproduced by replay | 3/3 |" in md
    assert "| 42 MB to 55 MB |" in md
    assert "or duplicated (logged twice) | 5 |" in markdown(result(172_800_005))


def test_last_progress_reads_the_newest_line(tmp_path):
    log = tmp_path / "loadgen.log"
    assert last_progress(log) is None
    log.write_text(
        "progress 60 s: sent 120000, accepted 119000, rejects 1000, errors 0\n"
        "noise\n"
        "progress 120 s: sent 240000, accepted 238000, rejects 2000, errors 1\n"
    )
    assert last_progress(log) == {
        "elapsed_s": 120,
        "sent": 240000,
        "accepted": 238000,
        "rejects": 2000,
        "errors": 1,
    }
