"""The chaos checker stitches the history from every replica's log segments."""

from __future__ import annotations

import struct
from pathlib import Path

from exchange_sdk.chaos import stitch, verify
from exchange_sdk.wire import ACCEPTED, NEW, Message, pack_event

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
