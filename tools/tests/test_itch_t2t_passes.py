"""itch_t2t's passes are independent: a loss in the warm-up pass cannot reach a later one.

run_pass (src/itch/t2t_main.cpp) builds everything per pass: new sockets on new ports, a
new handler, watch, ring, strategy and sample vectors; only the input bytes, the packet
plan, the placement and the TSC rate are shared, all read-only. This pins it: with
`--drop-warmup N` the sender skips N packets of the warm-up pass before the socket (a
test-only flag, off by default and recorded in config), and every later pass must be
whole and equal to a run without the flag. Synthetic feed only; no market data. Needs
build/src/itch/itch_t2t, or EXCHANGE_ITCH_T2T.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
MESSAGES = 100_000
WHOLE = ("packets_sent", "packets_received", "messages", "gaps", "orders", "orders_back")


@pytest.fixture(scope="module")
def t2t_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_T2T")
    c = Path(env) if env else REPO / "build" / "src" / "itch" / "itch_t2t"
    if c.is_file() and os.access(c, os.X_OK):
        return c
    pytest.skip("itch_t2t not built (set EXCHANGE_ITCH_T2T or build into ./build)")


def run(binary: Path, tmp: Path, drop: int) -> dict:
    out = tmp / f"drop{drop}.json"
    args = [str(binary), "--synthetic", str(MESSAGES), "--rounds", "2", "--gap-us", "40"]
    args += ["--json", str(out), "--blind"]
    if drop:
        args += ["--drop-warmup", str(drop)]
    subprocess.run(args, check=True, capture_output=True, timeout=300)
    return json.loads(out.read_text())


def test_a_warm_up_loss_stays_in_the_warm_up(t2t_bin: Path, tmp_path: Path) -> None:
    base = run(t2t_bin, tmp_path, 0)
    drop = run(t2t_bin, tmp_path, 7)
    assert base["config"]["drop_warmup"] == 0 and drop["config"]["drop_warmup"] == 7
    packets, messages = base["input"]["packets"], base["input"]["messages"]
    assert messages == MESSAGES
    for p in base["passes"]:
        assert (p["packets_received"], p["gaps"], p["unknown_refs"]) == (packets, 0, 0), p
    w = drop["passes"][0]
    assert w["round"] == -2
    assert w["packets_sent"] == packets and w["packets_received"] == packets - 7
    assert w["gaps"] == 1 and w["messages"] < messages
    assert len(drop["passes"]) == len(base["passes"]) == 11
    for b, d in zip(base["passes"][1:], drop["passes"][1:], strict=True):
        assert (d["arm"], d["round"]) == (b["arm"], b["round"])
        assert {k: d[k] for k in WHOLE} == {k: b[k] for k in WHOLE}
        assert (d["packets_received"], d["gaps"], d["unknown_refs"]) == (packets, 0, 0), d
        assert d["messages"] == messages and d["orders_back"] == d["orders"]
