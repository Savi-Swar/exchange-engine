"""A competition day in two chained parts (compete-week --parts 2) against real shards.

Part 0 runs a short day's first half and stops with the bots' orders still resting;
part 1 restarts the shards with --resume on the same logs, the bots adopt what the
logs say their accounts hold, and the day goes on. Checked here: both parts are
incident-free with every bot's own counts equal to its segment of the log; orders
from part 0 trade in part 1 and those fills reconcile; the carry the logs give each
account equals the bot's own open orders at the boundary; the day's log replays
identically end to end; ids name their part; the merged day counts both parts once.
A carry whose logs do not replay, a part under another config and a part without a
carry all refuse to start.

`day_state` itself is checked against the reference book (refbook.py) on the
committed fixture flow, cancels and replaces included; that test needs no build.

The rest is skipped unless the gRPC build with sdk_bot_host exists (EXCHANGE_BUILD or
./build).
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from exchange_sdk.compete_carry import day_state
from exchange_sdk.compete_merge import merge
from exchange_sdk.compete_week import ACCOUNT_BASE
from exchange_sdk.leaderboard import compute
from exchange_sdk.wire import NEW, TRADE, iter_events, iter_messages
from test_fix_gateway_shutdown import BUILD

from exchange_tools import refbook
from exchange_tools import wire as tw

ROOT = Path(__file__).resolve().parents[2]
NEEDED = [
    BUILD / "src" / "server" / n for n in ("exchange_server", "fix_gateway", "md_ws_gateway")
] + [BUILD / "src" / "replay" / "replay", BUILD / "sdk" / "cpp" / "sdk_bot_host"]
needs_build = pytest.mark.skipif(
    not all(p.is_file() for p in NEEDED),
    reason="gRPC build with sdk_bot_host not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)
DAY, GW_BASE = 3, 0xFF00
ARGS = ["--shards", "2", "--symbols", "4", "--bots", "12", "--days", "1",
        "--day-index", str(DAY), "--day-messages", "20000", "--day-seconds", "90",
        "--target", "20000", "--host-impl", "cpp", "--parts", "2"]  # fmt: skip


def test_day_state_matches_the_reference_book_on_the_fixture_flow(tmp_path):
    raw = (ROOT / "fixtures" / "flow_20k.bin").read_bytes()
    msgs = list(tw.iter_messages(raw))
    assert {m.kind for m in msgs} >= {tw.NEW, tw.CANCEL, tw.REPLACE}
    eng = refbook.RefEngine(max(m.symbol for m in msgs) + 1)
    for m in msgs:
        eng.apply(m)
    (tmp_path / "input.bin").write_bytes(raw)
    (tmp_path / "events.bin").write_bytes(b"".join(eng.out))
    st = day_state([tmp_path])
    got = {(o[0], o[1], o[2], o[3], o[4], o[5] - o[6], o[6]) for o in st["open"]}
    want = {
        (o.account, o.id, b.symbol, o.side, o.price, o.remaining, o.filled)
        for b in eng.books
        for o in b.orders.values()
    }
    assert len(want) > 1000 and got == want
    board = compute([tmp_path])
    for r in board["rows"]:
        pos = st["accounts"].get(str(r["account"]), {"position": {}})["position"]
        assert {k: v for k, v in pos.items() if v} == r["position"], r["account"]


def part(root: Path, k: int, out: Path, *extra: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "exchange_sdk.compete_week", "--build", str(BUILD), *ARGS,
         "--part", str(k), "--logroot", str(root), "--out", str(out), *extra],
        capture_output=True, text=True, timeout=600, check=False,
    )  # fmt: skip


@pytest.fixture(scope="module")
def day(tmp_path_factory):
    base = tmp_path_factory.mktemp("parts")
    root = base / "root"
    r0 = part(root, 0, base / "p0.json")
    assert r0.returncode == 0, r0.stdout[-3000:] + r0.stderr[-3000:]
    snap = base / "after-part0"  # what part 1's job downloads
    shutil.copytree(root, snap, ignore=shutil.ignore_patterns("day*", "sync-*"))
    r1 = part(root, 1, base / "p1.json")
    assert r1.returncode == 0, r1.stdout[-3000:] + r1.stderr[-3000:]
    p0, p1 = (json.loads((base / f"p{k}.json").read_text()) for k in (0, 1))
    return {"root": root, "snap": snap, "p0": p0, "p1": p1, "base": base}


@needs_build
def test_both_parts_reconcile_their_own_segment_and_the_day_replays(day):
    for k in ("p0", "p1"):
        r = day[k]
        assert r["incident_free"], r["incidents"]
        assert r["check"]["logs_replay_identically"]
        assert r["check"]["mismatches"] == [] and r["check"]["reconciled_accounts"] > 0
        assert r["config"]["parts"] == 2 and r["config"]["part"] == int(k[1])
        b = r["days"][0]["barrier"]
        assert b["processes"] > 0 and "go_after_s" in b and "drain_after_s" in b
    # part 0 hands its orders over and leaves the leaderboard to the day's last part
    p0, p1 = day["p0"], day["p1"]
    assert p0["leaderboard"] == [] and p1["leaderboard"]
    assert p0["carry"]["open_orders"] > 0
    assert p0["check"]["carry_open_mismatches"] == []
    assert p1["days"][0]["adopted_orders"] > 0


@needs_build
def test_part_1_resumes_the_logs_and_counts_only_its_own_segment(day):
    root, p0, p1 = day["root"], day["p0"], day["p1"]
    carry = json.loads((day["snap"] / "carry.json").read_text())
    resumed = p1["days"][0]["resumed"]["shards"]
    for i, (m, e) in enumerate(carry["marks"]):
        assert f"resumed {m} messages, {e} events" in resumed[i]
    full = compute([root / "shard0", root / "shard1"])
    assert p0["messages"] + p1["messages"] == full["messages"]
    assert p0["trades"] + p1["trades"] == full["trades"]
    assert p0["new_orders"] + p1["new_orders"] == sum(r["orders"] for r in full["rows"])
    assert {r["account"]: r["pnl"] for r in p1["leaderboard"]} == {
        r["account"]: r["pnl"] for r in full["rows"]
    }
    week = merge([p0, p1], target=10, days=None, score="new_orders")
    assert week["incident_free"] and week["missing_days"] == []
    assert week["new_orders"] == p0["new_orders"] + p1["new_orders"]


@needs_build
def test_orders_left_by_part_0_trade_in_part_1_and_their_fills_reconcile(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    adopted = {(o[2], o[1]): o[0] for o in carry["state"]["open"]}
    fills, owners = 0, set()
    for i, (_m, e) in enumerate(carry["marks"]):
        tail = (day["root"] / f"shard{i}" / "events.bin").read_bytes()[e * 48 :]
        for t, _a, _r, sym, _s, id1, _id2, _p, _q in iter_events(tail):
            if t == TRADE and (sym, id1) in adopted:
                fills += 1
                owners.add(adopted[(sym, id1)])
    assert fills > 0, "no order from part 0 traded in part 1"
    # each owner that still ran in part 1 counted those fills itself: reconciled
    rec = {m["account"] for m in day["p1"]["check"]["mismatches"]}
    assert owners and not owners & rec


@needs_build
def test_each_part_has_its_own_order_ids(day):
    carry = json.loads((day["snap"] / "carry.json").read_text())
    seen = {0: set(), 1: set()}
    for i, (m, _e) in enumerate(carry["marks"]):
        raw = (day["root"] / f"shard{i}" / "input.bin").read_bytes()
        for n, msg in enumerate(iter_messages(raw)):
            if msg.kind != NEW or msg.account < ACCOUNT_BASE:  # not the sizing probes
                continue
            k = 0 if n < m else 1
            top = msg.order_id >> 48
            if top == msg.account:  # an SDK client: day and part under the account
                assert (msg.order_id >> 40) & 0xFF == DAY and (msg.order_id >> 38) & 3 == k
                seen[k].add("sdk")
            elif top & 0xFF00 == GW_BASE:  # the FIX gateway: its id names the part
                assert top == GW_BASE | (1 + k), hex(msg.order_id)
                seen[k].add("fix")
    assert seen == {0: {"sdk", "fix"}, 1: {"sdk", "fix"}}


@needs_build
def test_a_carry_that_does_not_replay_refuses_to_start(day, tmp_path):
    root = tmp_path / "root"
    shutil.copytree(day["snap"], root)
    ev = bytearray((root / "shard1" / "events.bin").read_bytes())
    ev[-48 + 40] ^= 1  # the last event's qty
    (root / "shard1" / "events.bin").write_bytes(bytes(ev))
    r = part(root, 1, tmp_path / "p1.json")
    assert r.returncode != 0 and not (tmp_path / "p1.json").exists()
    assert "exited 3" in r.stderr and "--resume refused" in r.stderr, r.stderr[-2000:]
    # shard 0 resumed before shard 1 refused: it was stopped, not left running
    assert "resumed" in (root / "shard0.err").read_text()
    left = subprocess.run(["ps", "-axo", "command"], capture_output=True, text=True).stdout
    assert str(root) not in left


@needs_build
def test_a_part_under_another_config_or_without_a_carry_refuses(day, tmp_path):
    root = tmp_path / "root"
    shutil.copytree(day["snap"], root)
    r = part(root, 1, tmp_path / "p1.json", "--seed", "2")
    assert r.returncode != 0 and "written under another config" in r.stderr, r.stderr[-2000:]
    assert not list(root.glob("shard*.err")) or "resumed" not in (root / "shard0.err").read_text()
    empty = tmp_path / "empty"
    empty.mkdir()
    r = part(empty, 1, tmp_path / "p1.json")
    assert r.returncode != 0 and "carry.json (part 0 writes it)" in r.stderr, r.stderr[-2000:]
