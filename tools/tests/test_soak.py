from exchange_sdk.wire import CANCEL, NEW, REPLACE, Message

from exchange_tools.soak import describe_mismatch, duplicate_ids, last_progress, markdown, mismatch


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


def msgs(*specs) -> bytes:
    """(kind, symbol, order_id[, orig]) per message."""
    return b"".join(
        Message(k, symbol=sym, order_id=oid, orig_order_id=(rest[0] if rest else 0), qty=1).pack()
        for k, sym, oid, *rest in specs
    )


def test_duplicate_ids_counts_only_ids_entered_as_new(tmp_path):
    inp = tmp_path / "input.bin"
    # 7 is entered three times (positions 0, 3 and 7); 8's cancel and 9's replace-away reuse
    # ids without entering them again; 10 enters as a Replace's new id and again as a New.
    inp.write_bytes(
        msgs(
            (NEW, 0, 7),
            (NEW, 0, 8),
            (CANCEL, 0, 8),
            (NEW, 0, 7),
            (NEW, 0, 9),
            (REPLACE, 0, 10, 9),
            (NEW, 0, 10),
            (NEW, 0, 7),  # 7 a third time: still one duplicate id, three positions
        )
    )
    d = duplicate_ids(inp)
    assert d["total"] == 2
    assert d["ids"] == [
        {"order_id": 7, "positions": [0, 3, 7]},
        {"order_id": 10, "positions": [5, 6]},
    ]
    clean = tmp_path / "clean.bin"
    clean.write_bytes(msgs((NEW, 0, 1), (CANCEL, 0, 1), (NEW, 1, 2)))
    assert duplicate_ids(clean) == {"total": 0, "ids": []}


def test_mismatch_places_the_difference_per_shard(tmp_path):
    flow = tmp_path / "flow.bin"
    flow.write_bytes(msgs((NEW, 0, 1), (NEW, 1, 2), (NEW, 2, 3), (CANCEL, 0, 1)))  # shard 0: 2
    for i, body in enumerate(
        [
            msgs((NEW, 0, 1), (CANCEL, 0, 1), (NEW, 0, 101), (CANCEL, 0, 101), (NEW, 0, 101)),
            msgs((NEW, 1, 2), (NEW, 1, 102)),
        ]
    ):
        (tmp_path / f"shard{i}").mkdir()
        (tmp_path / f"shard{i}" / "input.bin").write_bytes(body)
    logs = [{"messages": 5}, {"messages": 2}]
    lg = {"messages": 8, "errors": 0}  # 2 loops of 4, of which shards 0/1 serve 3 and 1 each
    m = mismatch(tmp_path, flow, 2, 3, 2, lg, logs)
    assert m["all_loops_completed"]
    s0, s1 = m["shards"]
    assert (s0["sent"], s0["logged_minus_sent"], s0["duplicates"]["total"]) == (6, -1, 1)
    assert s0["duplicates"]["ids"] == [{"order_id": 101, "positions": [2, 4]}]
    assert (s1["sent"], s1["logged_minus_sent"], s1["duplicates"]["total"]) == (2, 0, 0)
    text = "\n".join(describe_mismatch(m))
    assert (
        "MISMATCH shard 0: logged 5, sent 6 (logged - sent -1), ids logged as new more than once: 1"
        in text
    )
    assert "  order 101 at input positions [2, 4]" in text
    assert "a dropped order cannot be named" in text

    partial = mismatch(tmp_path, flow, 2, 3, 2, {"messages": 7, "errors": 1}, logs)
    assert not partial["all_loops_completed"]
    assert partial["shards"][0]["sent"] is None
    assert "unavailable (loadgen did not complete every loop)" in "\n".join(
        describe_mismatch(partial)
    )


def test_duplicate_ids_peak_memory_stays_near_9_bytes_per_message(tmp_path):
    """A day's shard log is ~10M+ messages: the scan must not hold Python objects per
    message. 3M synthetic messages (News, with a cancel every 4th and 3 ids entered
    twice), peak traced allocation under 12 bytes per message."""
    import tracemalloc

    import numpy as np
    from exchange_sdk.wire import MSG

    n, chunk = 3_000_000, 500_000
    dt = np.dtype(
        {"names": ["kind", "id"], "formats": ["u1", "<u8"], "offsets": [0, 8], "itemsize": MSG.size}
    )
    inp = tmp_path / "input.bin"
    with open(inp, "wb") as f:
        for lo in range(0, n, chunk):
            a = np.zeros(chunk, dtype=dt)
            k = np.arange(lo, lo + chunk, dtype=np.uint64)
            a["id"] = k + 1
            a["kind"][k % 4 == 3] = CANCEL  # cancels name an id without entering it
            f.write(a.tobytes())
            del a, k
    with open(inp, "r+b") as f:  # ids 11, 22 and 33 entered again, near the end
        for j, oid in enumerate((11, 22, 33)):
            f.seek((n - 10 + j) * MSG.size)
            f.write(Message(NEW, order_id=oid, qty=1).pack())
    tracemalloc.start()
    try:
        d = duplicate_ids(inp)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert d["total"] == 3
    assert d["ids"] == [
        {"order_id": 11, "positions": [10, n - 10]},
        {"order_id": 22, "positions": [21, n - 9]},
        {"order_id": 33, "positions": [32, n - 8]},
    ]
    assert peak < 12 * n, f"{peak / n:.1f} bytes per message"
