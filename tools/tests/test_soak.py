import json

import pytest
from exchange_sdk.wire import CANCEL, NEW, REPLACE, Message

from exchange_tools.soak import (
    DUP_CAP,
    POS_CAP,
    describe_mismatch,
    duplicate_ids,
    last_progress,
    markdown,
    mismatch,
)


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
    assert "| 42 MB to 56 MB |" in md  # memory rounds up (41.5, 55.4)
    assert "| achieved rate | 1,999 orders/s |" in md  # 1,999.6, rounded down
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
    m = mismatch(tmp_path, flow, 2, 2, lg, logs)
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

    partial = mismatch(tmp_path, flow, 2, 2, {"messages": 7, "errors": 1}, logs)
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


def fake_soak(tmp_path, monkeypatch, *, replay_ok: bool):
    """main() against a fake venue: a 2-shard flow over symbols 0..5 run with
    --symbols 4 (4 and 5 are past the range; the server logs them anyway), a
    loadgen script that answers every message, shards whose input logs hold
    exactly what loadgen routed them, and a replay check that passes or not.
    --rate 1 for 0.36 s makes it one loop of the flow."""
    from exchange_tools import soak

    flow = tmp_path / "flow.bin"
    specs = [(NEW, sym, 100 + sym) for sym in range(6)] + [(CANCEL, 5, 105)]
    flow.write_bytes(msgs(*specs))
    build = tmp_path / "build"
    lg = build / "src" / "server" / "loadgen"
    lg.parent.mkdir(parents=True)
    lg.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "out = sys.argv[sys.argv.index('--json') + 1]\n"
        "loops = int(sys.argv[sys.argv.index('--loops') + 1])\n"
        f"json.dump({{'messages': {len(specs)} * loops, 'errors': 0}}, open(out, 'w'))\n"
    )
    lg.chmod(0o755)
    root = tmp_path / "root"

    def start(server, shards, symbols, base_port, logroot, book, echo):
        for i in range(shards):
            d = logroot / f"shard{i}"
            d.mkdir(parents=True)
            (d / "input.bin").write_bytes(msgs(*[m for m in specs if m[1] % shards == i]))
        return []

    def check(replay, logroot, shards, symbols):
        return [
            {
                "shard": i,
                "messages": (logroot / f"shard{i}" / "input.bin").stat().st_size // 48,
                "reproduced": replay_ok or i != 0,
            }
            for i in range(shards)
        ]

    monkeypatch.setattr(soak, "start_shards", start)
    monkeypatch.setattr(soak, "stop_shards", lambda procs: None)
    monkeypatch.setattr(soak, "check_logs", check)
    monkeypatch.setattr(soak.tempfile, "mkdtemp", lambda prefix: str(root.mkdir() or root))
    out = tmp_path / "out.json"
    rc = soak.main(
        [
            "--build",
            str(build),
            "--input",
            str(flow),
            "--shards",
            "2",
            "--symbols",
            "4",
            "--rate",
            "1",
            "--hours",
            "0.0001",
            "--out",
            str(out),
        ]
    )
    return rc, root, json.loads(out.read_text())


def test_main_deletes_the_logs_of_a_clean_run(tmp_path, monkeypatch):
    rc, root, d = fake_soak(tmp_path, monkeypatch, replay_ok=True)
    assert rc == 0 and not root.exists()
    assert "mismatch" not in d and "logs_kept_at" not in d


def test_main_keeps_the_logs_and_places_a_failure(tmp_path, monkeypatch, capsys):
    rc, root, d = fake_soak(tmp_path, monkeypatch, replay_ok=False)
    assert rc == 1 and (root / "shard0" / "input.bin").exists()
    assert d["logs_kept_at"] == str(root)
    m = d["mismatch"]
    # symbols 4 and 5 are past --symbols 4 but are sent and logged: counts stay exact
    assert m["all_loops_completed"]
    assert [(s["sent"], s["logged"], s["logged_minus_sent"]) for s in m["shards"]] == [
        (3, 3, 0),
        (4, 4, 0),
    ]
    assert "MISMATCH shard 1: logged 4, sent 4 (logged - sent +0)" in capsys.readouterr().out


def test_duplicate_ids_lists_the_first_pos_cap_positions_and_counts_past_dup_cap(tmp_path):
    inp = tmp_path / "input.bin"
    # id 7 entered POS_CAP + 1 times; then DUP_CAP more ids entered twice each
    specs = [(NEW, 0, 7)] * (POS_CAP + 1)
    specs += [(NEW, 0, 1000 + i) for i in range(DUP_CAP)] * 2
    inp.write_bytes(msgs(*specs))
    d = duplicate_ids(inp)
    assert d["total"] == DUP_CAP + 1
    assert len(d["ids"]) == DUP_CAP
    assert d["ids"][0] == {"order_id": 7, "positions": list(range(POS_CAP))}


def test_main_writes_the_result_before_the_mismatch_scan(tmp_path, monkeypatch):
    """A failure inside the scan must not lose the run's result or where its logs are."""
    from exchange_tools import soak

    def boom(*args, **kwargs):
        raise MemoryError("scan")

    monkeypatch.setattr(soak, "mismatch", boom)
    with pytest.raises(MemoryError):
        fake_soak(tmp_path, monkeypatch, replay_ok=False)
    d = json.loads((tmp_path / "out.json").read_text())
    root = tmp_path / "root"
    assert d["logs_kept_at"] == str(root) and (root / "shard0" / "input.bin").exists()
    assert d["check"]["reproduced"] == 1 and "mismatch" not in d
