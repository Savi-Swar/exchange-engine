"""The chaos checker stitches the history from every replica's log segments."""

from __future__ import annotations

import struct
from pathlib import Path

import pytest

from exchange_sdk.chaos import describe_anomalies, stitch, verify
from exchange_sdk.wire import ACCEPTED, CANCEL, NEW, REPLACE, TRADE, Message, pack_event

N = 12  # messages in the whole history, one Accepted event each


def msgs(a: int, b: int) -> bytes:
    return b"".join(Message(NEW, order_id=100 + k, qty=1, price=10).pack() for k in range(a, b))


def evs(a: int, b: int) -> bytes:
    return b"".join(pack_event(ACCEPTED, 0, 0, k + 1, 100 + k, 0, 10, 1) for k in range(a, b))


def replica(root: Path, i: int, current: tuple[int, int], kept: list[tuple[int, int]] = ()) -> None:
    """Replica i holds [current) in input.bin/events.bin and each kept [a, b) segment."""
    d = root / f"r{i}"
    d.mkdir()
    a, b = current
    (d / "input.bin").write_bytes(msgs(a, b))
    (d / "events.bin").write_bytes(evs(a, b))
    if a:
        (d / "logs.base").write_bytes(struct.pack("<QQ", a, a))
    for ka, kb in kept:
        (d / f"input.{ka}.bin").write_bytes(msgs(ka, kb))
        (d / f"events.{ka}.bin").write_bytes(evs(ka, kb))


def test_stitch_joins_overlapping_pieces_and_reports_a_gap():
    rec = 48
    full, gaps = stitch([(0, msgs(0, 5)), (3, msgs(3, 9)), (8, msgs(8, N))])
    assert full == msgs(0, N) and gaps == []
    part, gaps = stitch([(0, msgs(0, 4)), (6, msgs(6, N))])
    assert part == msgs(0, 4) and len(part) == 4 * rec and gaps == [(4, 6)]


def test_every_replica_installed_a_snapshot_but_kept_segments_cover_the_history(tmp_path):
    # The case that failed the 1,000-kill run: no replica's current segment starts
    # at 0, but the segments they kept when installing cover the whole history.
    replica(tmp_path, 0, (7, N), kept=[(0, 5)])
    replica(tmp_path, 1, (4, N), kept=[(0, 2)])
    replica(tmp_path, 2, (9, N), kept=[(0, 6), (6, 8)])
    c = verify(tmp_path, 3, [100 + k for k in range(N)], None, 1)
    assert c["applied_messages"] == N
    assert c["lost_acknowledged"] == 0 and c["duplicate_accepts"] == 0
    assert c["inputs_identical_across_replicas"] and c["events_identical_across_replicas"]
    assert c["history_gaps"] == {"inputs": [], "events": []}
    assert c["segments_per_replica"] == [2, 2, 3]
    assert c["partial_history_replicas"] == [0, 1, 2]


def test_history_no_replica_holds_is_a_gap_not_a_pass(tmp_path):
    replica(tmp_path, 0, (7, N))
    replica(tmp_path, 1, (4, N))
    replica(tmp_path, 2, (9, N), kept=[(0, 3)])
    c = verify(tmp_path, 3, [100 + k for k in range(N)], None, 1)
    assert c["history_gaps"]["inputs"] == [(3, 4)]
    assert c["lost_acknowledged"] > 0  # acknowledged orders past the gap are unaccounted for


def test_a_segment_that_disagrees_with_the_others_is_divergence(tmp_path):
    replica(tmp_path, 0, (0, N))
    replica(tmp_path, 1, (0, N))
    replica(tmp_path, 2, (6, N), kept=[(0, 6)])
    d = tmp_path / "r2"
    bad = bytearray((d / "input.0.bin").read_bytes())
    bad[8] ^= 1  # a different order id in a kept segment
    (d / "input.0.bin").write_bytes(bytes(bad))
    c = verify(tmp_path, 3, [100 + k for k in range(N)], None, 1)
    assert not c["inputs_prefix_consistent"]
    assert not c["inputs_identical_across_replicas"]


def test_a_lagging_replica_is_reported_not_hidden(tmp_path):
    replica(tmp_path, 0, (0, N))
    replica(tmp_path, 1, (0, N))
    replica(tmp_path, 2, (0, N - 2))
    c = verify(tmp_path, 3, [], None, 1)
    assert c["lagging_replicas"] == [2]
    assert c["inputs_prefix_consistent"] and not c["inputs_identical_across_replicas"]


def test_a_duplicate_accept_is_traced_and_printed(tmp_path):
    # Order 105 is sent twice (a retried New) and accepted twice, at seq 6 and 14,
    # with a trade on it between; order 200 was acknowledged but is in no log.
    dup = 100 + 5
    ins = msgs(0, N) + Message(NEW, symbol=1, order_id=dup, account=1, qty=1).pack()
    ins += Message(CANCEL, symbol=1, order_id=dup).pack()
    # a replace that names dup only as its orig_order_id
    ins += Message(REPLACE, symbol=1, order_id=777, orig_order_id=dup, qty=1).pack()
    ev = evs(0, N) + pack_event(TRADE, 0, 1, 13, 999, dup, 10, 1)
    ev += pack_event(ACCEPTED, 0, 1, 14, dup, 0, 10, 1)
    for i in range(3):
        d = tmp_path / f"r{i}"
        d.mkdir()
        (d / "input.bin").write_bytes(ins)
        (d / "events.bin").write_bytes(ev)
    c = verify(tmp_path, 3, [100 + k for k in range(N)] + [200], None, 1)
    assert c["duplicate_accepts"] == 1 and c["lost_acknowledged"] == 1
    a, lost = c["anomalies"]
    assert (a["anomaly"], a["order_id"], a["accepted_seqs"]) == ("duplicate_accept", dup, [6, 14])
    want = [(5, "NEW"), (N, "NEW"), (N + 1, "CANCEL"), (N + 2, "REPLACE")]
    assert [(m["index"], m["kind"]) for m in a["inputs"]] == want
    assert [e["type"] for e in a["events"]] == ["ACCEPTED", "TRADE", "ACCEPTED"]
    assert (lost["anomaly"], lost["order_id"], lost["inputs"]) == ("lost_acknowledged", 200, [])

    t_start = 1000.0
    # two recorded calls: the faults are matched to the first (the new at 1.5 s)
    attempts = {
        dup: [
            ("new", 1001.5, 1006.5, 7, "ACCEPTED/0"),
            ("cancel", 1009.0, 1009.1, 1, "CANCELLED/0"),
        ]
    }
    faults = [
        (0.4, "kill 0 of replica 2 (failover 80.0 ms)"),
        (1.6, "kill 1 of replica 0 (failover 95.5 ms)"),
        (9.0, "kill 2 of replica 1 (failover 70.0 ms)"),
    ]
    text = "\n".join(describe_anomalies(c, attempts, faults, t_start))
    assert f"ANOMALY duplicate_accept order {dup} (account 0, n {dup}) symbol 0" in text
    assert "ACCEPTED at seq [6, 14]" in text
    assert f"input #{N}: NEW symbol 1 account 1" in text
    assert "event seq 13: TRADE aux 0" in text
    assert "client new: 1.500-6.500 s, 7 SDK retries, ACCEPTED/0" in text
    assert "client cancel: 9.000-9.100 s, 1 SDK retries, CANCELLED/0" in text
    near = "(nearest the first recorded call, new)"
    k1 = f"kill 1 of replica 0 (failover 95.5 ms) at 1.600 s {near}"
    k0 = f"kill 0 of replica 2 (failover 80.0 ms) at 0.400 s {near}"
    assert k1 in text and k0 in text and text.index(k1) < text.index(k0)  # nearest first
    # only the two nearest the new's start; kill 2 (9.0 s) is nearest the cancel's
    assert "kill 2 " not in text
    assert "ANOMALY lost_acknowledged order 200" in text
    assert "no SDK retry or failure recorded" in text


def test_a_clean_run_traces_nothing(tmp_path):
    replica(tmp_path, 0, (0, N))
    replica(tmp_path, 1, (0, N))
    replica(tmp_path, 2, (0, N))
    c = verify(tmp_path, 3, [100 + k for k in range(N)], None, 1)
    assert c["anomalies"] == [] and c["anomalies_not_traced"] == 0
    assert describe_anomalies(c, {}, [], 0.0) == []


def test_the_printout_says_when_a_trace_was_cut_short():
    check = {
        "anomalies": [
            {
                "anomaly": "duplicate_accept",
                "order_id": 5,
                "symbol": 0,
                "accepted_seqs": [1, 9],
                "inputs": [{"index": 0, "kind": "NEW", "symbol": 0, "account": 0}],
                "inputs_total": 15,
                "events": [{"seq": 1, "type": "ACCEPTED", "aux": 0, "symbol": 0}],
                "events_total": 40,
            }
        ],
        "anomalies_not_traced": 3,
    }
    text = "\n".join(describe_anomalies(check, {}, [], 0.0))
    assert "  ... 14 more input records" in text
    assert "  ... 39 more events" in text
    assert text.endswith("ANOMALY 3 more ids not traced")


def same_log_on_three(tmp_path: Path, ids: list[int]) -> None:
    """Three replicas holding the same log: a New and an Accepted for each id, in order."""
    for i in range(3):
        d = tmp_path / f"r{i}"
        d.mkdir()
        (d / "input.bin").write_bytes(
            b"".join(Message(NEW, order_id=k, qty=1, price=10).pack() for k in ids)
        )
        (d / "events.bin").write_bytes(
            b"".join(pack_event(ACCEPTED, 0, 0, n + 1, k, 0, 10, 1) for n, k in enumerate(ids))
        )


def test_acknowledged_orders_in_log_order_are_not_reordered(tmp_path):
    same_log_on_three(tmp_path, [101, 102, 103, 104])
    c = verify(tmp_path, 3, [101, 102, 103, 104], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 0 and c["lost_acknowledged"] == 0


def test_an_order_the_log_puts_before_an_earlier_acknowledgement_is_reordered(tmp_path):
    # The client got 102's acknowledgement before it sent 103, but the log holds 103 first.
    same_log_on_three(tmp_path, [101, 103, 102, 104])
    c = verify(tmp_path, 3, [101, 102, 103, 104], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 1
    assert [a["anomaly"] for a in c["anomalies"]] == ["reordered_acknowledged"]
    assert c["anomalies"][0]["order_id"] == 103


def test_reorder_counts_each_order_below_the_highest_earlier_position(tmp_path):
    # The log holds 104, 101, 102, 103. Acknowledged in that order: nothing reordered.
    # Acknowledged 101..104: only 104 sits before orders acknowledged before it.
    same_log_on_three(tmp_path, [104, 101, 102, 103])
    c = verify(tmp_path, 3, [104, 101, 102, 103], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 0
    c = verify(tmp_path, 3, [101, 102, 103, 104], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 1
    c = verify(tmp_path, 3, [104, 103, 102, 101], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 2  # 102 and 101; 103 is above 104's place


def test_a_retried_new_counts_at_its_first_new_and_a_lost_order_is_not_reordered(tmp_path):
    for i in range(3):
        d = tmp_path / f"r{i}"
        d.mkdir()
        ids = [101, 102, 101, 103]  # 101 retried after 102's New: its duplicate comes later
        (d / "input.bin").write_bytes(
            b"".join(Message(NEW, order_id=k, qty=1, price=10).pack() for k in ids)
        )
        (d / "events.bin").write_bytes(
            b"".join(pack_event(ACCEPTED, 0, 0, n + 1, k, 0, 10, 1) for n, k in enumerate(ids))
        )
    c = verify(tmp_path, 3, [101, 102, 103, 999], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] == 0 and c["lost_acknowledged"] == 1


def test_reorder_is_not_judged_without_ack_order_or_across_a_gap(tmp_path):
    same_log_on_three(tmp_path, [101, 103, 102])
    assert verify(tmp_path, 3, [101, 102, 103], None, 1)["reordered_acknowledged"] is None
    d = tmp_path / "gap"
    d.mkdir()
    replica(d, 0, (7, N))
    replica(d, 1, (4, N))
    replica(d, 2, (9, N), kept=[(0, 3)])
    c = verify(d, 3, [100 + k for k in range(N)], None, 1, ack_order=True)
    assert c["reordered_acknowledged"] is None


def test_each_batch_goes_to_stdout_and_the_out_file_as_a_partial_run(tmp_path, capsys):
    from exchange_sdk.chaos import save_batch

    out = tmp_path / "chaos.json"
    fos = [{"kill": k, "failover_ms": 60.0 + k} for k in range(3)]
    save_batch(fos, 0, out, True, "tcp")
    fos += [{"kill": 3, "error": "no leader before kill"}]
    save_batch(fos, 3, out, True, "tcp")
    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("CHAOS_BATCH ")]
    import json

    assert [json.loads(ln[12:]) for ln in lines] == [
        {"from": 0, "kills": [[0, 60.0, None], [1, 61.0, None], [2, 62.0, None]]},
        {"from": 3, "kills": [[3, None, "no leader before kill"]]},
    ]
    d = json.loads(out.read_text())
    assert d["partial"] is True and d["kills_saved"] == 4 and d["fsync"] is True
    assert d["failovers"] == fos and not (tmp_path / "chaos.json.tmp").exists()


def test_the_run_fails_on_any_failed_check_reordering_included(tmp_path):
    from exchange_sdk.chaos import failed

    same_log_on_three(tmp_path, [101, 102, 103])
    ok = verify(tmp_path, 3, [101, 102, 103], None, 1, ack_order=True)
    ok["logs_replay_identically"] = True
    assert not failed(ok)
    for key, value in (
        ("reordered_acknowledged", 1),
        ("lost_acknowledged", 1),
        ("duplicate_accepts", 1),
        ("inputs_identical_across_replicas", False),
        ("events_identical_across_replicas", False),
        ("logs_replay_identically", False),
        ("history_gaps", {"inputs": [(1, 2)], "events": []}),
        ("history_gaps", {"inputs": [], "events": [(1, 2)]}),
    ):
        assert failed(ok | {key: value}), key
    assert not failed(ok | {"reordered_acknowledged": None})  # the binary client: not judged


def simulate(n: int, batch: int = 50, stop_early: bool = False) -> list[int]:
    """Drive save_due as run() does over n kills; the start of each save."""
    from exchange_sdk import chaos

    starts: list[int] = []
    fos: list[dict] = []
    saved = 0
    real = chaos.save_batch
    chaos.save_batch = lambda f, start, *a: starts.append(start)
    try:
        for k in range(n):
            fos.append({"kill": k, "failover_ms": 60.0})
            if stop_early and k == n - 1:
                break  # "no leader before kill": appended, then out of the loop
            saved = chaos.save_due(fos, saved, batch, None, True, "tcp", final=False)
        chaos.save_due(fos, saved, batch, None, True, "tcp", final=True)
    finally:
        chaos.save_batch = real
    return starts


@pytest.mark.parametrize(
    ("n", "starts"),
    [
        (0, []),
        (3, [0]),
        (49, [0]),
        (50, [0]),
        (51, [0, 50]),
        (99, [0, 50]),
        (100, [0, 50]),
        (1000, list(range(0, 1000, 50))),
    ],
)
def test_saves_every_50_kills_and_the_tail(n, starts):
    assert simulate(n) == starts


@pytest.mark.parametrize(("n", "starts"), [(50, [0]), (100, [0, 50]), (51, [0, 50]), (1, [0])])
def test_a_run_that_stops_early_still_saves_its_last_kill(n, starts):
    assert simulate(n, stop_early=True) == starts


def test_save_due_writes_each_kill_once_to_the_log(tmp_path, capsys):
    import json

    from exchange_sdk.chaos import save_due

    fos, saved = [], 0
    for k in range(120):
        fos.append({"kill": k, "failover_ms": float(k)})
        saved = save_due(fos, saved, 50, tmp_path / "o.json", True, "tcp", final=False)
    save_due(fos, saved, 50, tmp_path / "o.json", True, "tcp", final=True)
    lines = [
        json.loads(ln[12:])
        for ln in capsys.readouterr().out.splitlines()
        if ln.startswith("CHAOS_BATCH ")
    ]
    assert [row[0] for ln in lines for row in ln["kills"]] == list(range(120))
    assert json.loads((tmp_path / "o.json").read_text())["kills_saved"] == 120


def test_main_passes_out_to_run_as_the_partial_file(tmp_path, monkeypatch):
    from exchange_sdk import chaos

    seen = {}
    ok = {
        "lost_acknowledged": 0,
        "duplicate_accepts": 0,
        "reordered_acknowledged": 0,
        "inputs_identical_across_replicas": True,
        "events_identical_across_replicas": True,
        "logs_replay_identically": True,
        "history_gaps": {"inputs": [], "events": []},
    }

    def fake_run(*args, **kw):
        seen.update(kw)
        return {"check": ok}

    monkeypatch.setattr(chaos, "run", fake_run)
    out = tmp_path / "chaos.json"
    assert chaos.main(["--build", str(tmp_path), "--kills", "1", "--out", str(out)]) == 0
    assert seen["partial_out"] == out and seen["batch"] == 50
    assert chaos.main(["--build", str(tmp_path), "--kills", "1", "--batch", "2"]) == 0
    assert seen["batch"] == 2
    for key, bad in (("reordered_acknowledged", 1), ("lost_acknowledged", 1)):
        ok_value = ok[key]
        ok[key] = bad  # fake_run returns this check: main's exit status follows failed()
        assert chaos.main(["--build", str(tmp_path), "--kills", "1"]) == 1, key
        ok[key] = ok_value
    assert chaos.main(["--build", str(tmp_path), "--kills", "1"]) == 0
    seen.clear()
    assert chaos.main(["--build", str(tmp_path), "--kills", "1"]) == 0
    assert seen["partial_out"] is None
