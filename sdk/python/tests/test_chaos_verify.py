"""The chaos checker stitches the history from every replica's log segments."""

from __future__ import annotations

import struct
from pathlib import Path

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
