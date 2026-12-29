"""itch_t2t's ring_send arm (prediction 3, a changed ring arm) and its new fields.

The strategy thread decides and encodes, then hands the order's bytes through a second
ring to a send thread (stamp 5b at its pop). Pins: every order still goes out and comes
back; the ring_send arm's pooled figures carry send_queue (5b - 5) and feed_wait for
every order; the inline arm's send_queue is 0 by construction; the old `ring` arm is the
default and its JSON keeps the key `ring`; per-thread switch counts are present; the
queue model mode prints aggregates only; the send thread spins, then parks (its park
counts balance). Synthetic feed only; no market data. Needs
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
THREAD_FIELDS = (
    "receiver_nvcsw",
    "receiver_nivcsw",
    "strategy_nvcsw",
    "strategy_nivcsw",
    "send_nvcsw",
    "send_nivcsw",
    "sender_nvcsw",
    "sender_nivcsw",
    "order_rx_nvcsw",
    "order_rx_nivcsw",
)
PARK_FIELDS = ("send_park_attempts", "send_park_cancels", "send_parks", "send_wakes")


@pytest.fixture(scope="module")
def t2t_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_T2T")
    c = Path(env) if env else REPO / "build" / "src" / "itch" / "itch_t2t"
    if c.is_file() and os.access(c, os.X_OK):
        return c
    pytest.skip("itch_t2t not built (set EXCHANGE_ITCH_T2T or build into ./build)")


def run(binary: Path, tmp: Path, *extra: str) -> dict:
    out = tmp / "r.json"
    args = [str(binary), "--synthetic", str(MESSAGES), "--rounds", "2", "--gap-us", "40"]
    args += ["--json", str(out), *extra]
    subprocess.run(args, check=True, capture_output=True, timeout=300)
    return json.loads(out.read_text())


@pytest.fixture(scope="module")
def ring_send(t2t_bin: Path, tmp_path_factory: pytest.TempPathFactory) -> dict:
    return run(t2t_bin, tmp_path_factory.mktemp("rs"), "--ring-arm", "ring_send")


def test_the_ring_send_arm_sends_every_order_and_records_its_stamps(ring_send: dict) -> None:
    d = ring_send
    assert d["config"]["ring_arm"] == "ring_send"
    pl = d["placement"]
    assert "send" in pl and "send_ok" in pl
    arms = [p["arm"] for p in d["passes"]]
    assert arms == ["inline"] * 4 + ["ring_send"] * 2 + ["inline", "ring_send"] + ["inline"] * 2 + [
        "ring_send"
    ]
    orders = {p["orders"] for p in d["passes"]}
    assert len(orders) == 1 and orders.pop() > 0  # the same orders in every pass and arm
    for p in d["passes"]:
        assert p["orders_back"] == p["orders"], p
        assert p["gaps"] == 0 and p["unknown_refs"] == 0, p
        for k in THREAD_FIELDS + ("send_ring_full_spins",):
            assert isinstance(p[k], int) and p[k] >= 0, (k, p)
        o = p["orders_ns"]
        assert o["send_queue"]["count"] == p["orders"]
        assert o["feed_wait"]["count"] == p["orders"]
        if p["arm"] == "inline":
            assert o["send_queue"]["max"] == 0  # 5b is 5 outside ring_send
        park = [p[k] for k in PARK_FIELDS]
        assert all(isinstance(v, int) and v >= 0 for v in park), p
        attempts, cancels, parks, wakes = park
        if p["arm"] == "inline":
            assert park == [0, 0, 0, 0]  # no send thread
        else:
            # spin, then park: the send thread parked between order clusters and was woken;
            # each park attempt is cleared once, by the send thread or by the strategy
            # (more than one: a strategy that never woke it would leave it parked from its
            # first idle spell to the end marker, one wait a pass, every order sent at the end)
            assert parks >= 2, p
            assert parks <= wakes and attempts == cancels + wakes, p
    for grp in ("inline_first", "ring_first"):
        g = d["pooled"][grp]
        assert set(g) == {"inline", "ring_send", "per_message_inline"}
        n = g["inline"]["start_to_encoded"]["count"]
        assert g["ring_send"]["start_to_encoded"]["count"] == n
        assert g["ring_send"]["send_queue"]["count"] == n
        assert g["ring_send"]["feed_wait"]["count"] == n
        assert g["inline"]["send_queue"]["max"] == 0
        # the handoff takes time: stamp 5b is the send thread's own stamp, after 5
        assert g["ring_send"]["send_queue"]["max"] > 0


def test_the_ring_arm_stays_the_default(t2t_bin: Path, tmp_path: Path) -> None:
    d = run(t2t_bin, tmp_path, "--blind")
    assert d["config"]["ring_arm"] == "ring"
    assert {p["arm"] for p in d["passes"]} == {"inline", "ring"}
    for p in d["passes"]:
        assert p["send_nvcsw"] == 0 and p["send_nivcsw"] == 0  # no send thread
        assert p["send_ring_full_spins"] == 0
        if p["arm"] == "inline":
            assert p["strategy_nvcsw"] == 0 and p["strategy_nivcsw"] == 0


def test_a_bad_ring_arm_is_refused(t2t_bin: Path) -> None:
    r = subprocess.run(
        [str(t2t_bin), "--synthetic", "1000", "--ring-arm", "mutex"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 2 and "--ring-arm must be ring or ring_send" in r.stderr


def test_the_queue_model_prints_aggregates_only(t2t_bin: Path) -> None:
    r = subprocess.run(
        [str(t2t_bin), "--synthetic", str(MESSAGES), "--model", "150,80,5931,8416,0"],
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    d = json.loads(r.stdout)
    assert set(d) == {
        "input",
        "messages",
        "packets",
        "orders",
        "packets_with_orders",
        "most_orders_in_a_packet",
        "costs_ns",
        "ring_wait",
        "inline_feed_wait",
    }
    assert d["costs_ns"] == {
        "gap": 20000,
        "handler": 150,
        "decide": 80,
        "ring_send": 5931,
        "inline_send": 8416,
        "recv": 0,
    }
    assert d["messages"] == MESSAGES
    for k in ("ring_wait", "inline_feed_wait"):
        s = d[k]
        assert s["count"] == d["orders"] > 0
        assert s["p50"] <= s["p90"] <= s["p99"] <= s["p999"] <= s["max"]


@pytest.mark.parametrize("bad", ["1,2,3,4", "1,2,3,4,5,6", "1,2,x,4,5"])
def test_the_queue_model_takes_exactly_five_numbers(t2t_bin: Path, bad: str) -> None:
    r = subprocess.run(
        [str(t2t_bin), "--synthetic", "1000", "--model", bad],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 2, r.stderr


def test_the_scorer_reads_the_harness_output(ring_send: dict) -> None:
    """scripts/itch_t2t_score_3.py on the harness's own JSON (synthetic, so void for its
    input and config): every field the scorer reads is there, under the names it reads."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "itch_t2t_score_3", REPO / "scripts" / "itch_t2t_score_3.py"
    )
    ts = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ts)
    why = ts.void_reasons(ring_send, ts.INPUT_SHA256, ts.INPUT_BYTES)
    assert "ring arm missing or not ring_send" not in why
    assert not any("no per-thread switch counts" in w for w in why), why
    assert not any("no re-anchor fields" in w for w in why), why
    assert not any("not an arm of this prediction" in w for w in why), why
    for g in ts.GROUPS:
        f = ts.figures(ring_send, g)
        assert all(v is not None for v in f.values()), f
        assert set(ts.held_in_group(f)) == {
            "1_per_message_handler_cost",
            "2_inline_start_to_encoded",
            "3_ring_send_over_inline",
            "4_kernel_context",
            "5_send_backlog_moved",
            "6_end_to_end_no_worse",
            "7_inline_tail_in_the_feed",
        }
    t = ts.threads(ring_send)
    assert t["inline"]["passes"] == 2 + 4 and t["ring_send"]["passes"] == 4
