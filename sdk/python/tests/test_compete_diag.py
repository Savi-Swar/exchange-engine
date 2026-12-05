"""compete diagnostics: reject reasons by name, and where a replay parts from the live log."""

from pathlib import Path

from exchange_sdk import wire
from exchange_sdk.compete import first_difference, reject_reasons


def ev(etype: int, aux: int, seq: int, oid: int) -> bytes:
    return wire.pack_event(etype, aux, 0, seq, oid, 0, 0, 0)


def test_reject_reasons_counts_by_name(tmp_path: Path) -> None:
    f = tmp_path / "events.bin"
    f.write_bytes(
        ev(wire.ACCEPTED, 0, 1, 5)
        + ev(wire.REJECTED, wire.R_DUPLICATE, 2, 5)
        + ev(wire.REJECTED, wire.R_DUPLICATE, 3, 5)
        + ev(wire.REJECTED, wire.R_UNKNOWN_ORDER, 4, 9)
    )
    assert reject_reasons(f) == {"R_DUPLICATE": 2, "R_UNKNOWN_ORDER": 1}
    assert reject_reasons(tmp_path / "missing.bin") == {"<no events.bin>": 1}


def test_first_difference_names_the_index_and_both_events(tmp_path: Path) -> None:
    same = ev(wire.ACCEPTED, 0, 1, 5) + ev(wire.ACCEPTED, 0, 2, 6)
    (tmp_path / "events.bin").write_bytes(same + ev(wire.REJECTED, wire.R_DUPLICATE, 3, 7))
    tail = ev(wire.ACCEPTED, 0, 3, 7) + ev(wire.ACCEPTED, 0, 4, 8)
    (tmp_path / "re.bin").write_bytes(same + tail)
    (tmp_path / "input.bin").write_bytes(b"\0" * wire.MSG.size * 4)
    d = first_difference(tmp_path)
    assert d["first_diff_index"] == 2
    assert (d["live_events"], d["replay_events"], d["input_messages"]) == (3, 4, 4)
    assert d["live"][0] == wire.REJECTED and d["replay"][0] == wire.ACCEPTED


def test_first_difference_when_one_log_is_a_prefix(tmp_path: Path) -> None:
    same = ev(wire.ACCEPTED, 0, 1, 5)
    (tmp_path / "events.bin").write_bytes(same)
    (tmp_path / "re.bin").write_bytes(same + ev(wire.ACCEPTED, 0, 2, 6))
    (tmp_path / "input.bin").write_bytes(b"")
    d = first_difference(tmp_path)
    assert d["first_diff_index"] == 1 and d["live"] is None and d["replay"][4] == 2
