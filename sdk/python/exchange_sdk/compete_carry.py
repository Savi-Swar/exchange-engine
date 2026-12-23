"""A competition day in parts (`compete-week --parts P`): what one part hands the next.

A day that does not fit one runner's job runs as P chained jobs. Each part stops the
venue and the bots, and the next part starts them again on the same shard logs
(`exchange_server --resume`), so the day stays one continuous log. Bots keep their
resting orders across the boundary: at the end of a part before the last, the gRPC
bots stop without cancelling, and in the next part each one adopts the orders, the
position and the cash the logs say its account has (FIX traders cancel and log out,
as at a day's end, and vanishers, gone in part 1, stay gone).

Three things make that exact rather than approximate:

* `day_state` walks the shard logs to each account's open orders, position and cash:
  the carry, read from the logs and not from what the bots believe.
* `Sync` is a barrier around every part: no process trades until every process has
  its drop copy subscribed (`ready.<pid>` files, then the harness writes `go`), and
  no process drains its drop copy until every process has stopped trading
  (`stopped.<pid>`, then `drain`). Without it a fill on an adopted order could land
  before its owner subscribed, or after it stopped listening, and the owner's own
  count would miss a fill that the log has.
* `NewOrderCounter` counts New messages in input.bin as the shards write it, so a
  day can close on its New orders (`--day-orders`), the unit the 100M row counts.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from pathlib import Path

from exchange_sdk.wire import (
    ACCEPTED,
    BUY,
    CANCELLED,
    MSG,
    NEW,
    REPLACED,
    TRADE,
    iter_events,
    iter_messages,
)

GO, DRAIN = "go", "drain"
GO_TIMEOUT_S, DRAIN_TIMEOUT_S = 300.0, 180.0
ROW_KEYS = ("orders", "accepted", "rejected", "fills", "volume")


@dataclass
class Sync:
    """A process's side of the part barrier, in directory `d` (`--sync`)."""

    d: Path
    record: dict = field(default_factory=dict)

    def _touch(self, name: str) -> None:
        (self.d / f"{name}.{os.getpid()}").write_text("")

    def _wait(self, name: str, timeout: float) -> bool:
        t0 = time.monotonic()
        while not (self.d / name).exists():
            if time.monotonic() - t0 > timeout:
                self.record[f"{name}_timeout"] = True
                return False
            time.sleep(0.05)
        self.record[f"{name}_wait_s"] = round(time.monotonic() - t0, 2)
        return True

    def ready_then_go(self, timeout: float = GO_TIMEOUT_S) -> bool:
        """After this process's drop copy is subscribed: say so, wait for `go`."""
        self._touch("ready")
        return self._wait(GO, timeout)

    def stopped_then_drain(self, timeout: float = DRAIN_TIMEOUT_S) -> bool:
        """After this process stopped sending: say so, wait for `drain`."""
        self._touch("stopped")
        return self._wait(DRAIN, timeout)


def barrier_done(d: Path, phase: str, pids: list[int], alive) -> bool:
    """The harness's side: every pid has written `phase.<pid>` or is no longer alive
    (so the harness does not wait on a process that died; `missing_phase` then says
    whether it left without its line)."""
    return all((d / f"{phase}.{p}").exists() or not alive(p) for p in pids)


def missing_phase(d: Path, phase: str, pids: list[int]) -> list[int]:
    """The pids that never wrote `phase.<pid>`. At the close every signalled process
    must write `stopped.<pid>` before it exits: one that exited without it skipped the
    barrier (and may have drained before the others stopped), which is an incident,
    not a process that is done."""
    return [p for p in pids if not (d / f"{phase}.{p}").exists()]


def part_end_mismatches(
    state: dict, self_open: dict[int, int], self_pos: dict[int, dict]
) -> list[dict]:
    """Each account's own open orders and position at the end of a part against what
    the logs give it (`day_state` of the day so far). The bots' counts include what
    they adopted at the part's start, so a bot that dropped an adopted order, its
    position or the fills it already had shows here."""
    counts = open_counts(state)
    out = []
    for acct, n in sorted(self_open.items()):
        if n != counts.get(acct, 0):
            out.append(
                {"account": acct, "field": "open_orders", "self": n, "log": counts.get(acct, 0)}
            )
    for acct, pos in sorted(self_pos.items()):
        mine = {str(s): v for s, v in pos.items() if v}
        log = state["accounts"].get(str(acct), {"position": {}})["position"]
        log = {s: v for s, v in log.items() if v}
        if mine != log:
            out.append({"account": acct, "field": "position", "self": mine, "log": log})
    return out


class NewOrderCounter:
    """New messages in each shard's input.bin, read as the files grow (whole records
    only; a record the server has not finished writing is read on a later poll)."""

    def __init__(self, paths: list[Path]) -> None:
        self.paths = list(paths)
        self.pos = [0] * len(self.paths)
        self.count = 0

    def poll(self) -> int:
        for i, p in enumerate(self.paths):
            try:
                with p.open("rb") as f:
                    f.seek(self.pos[i])
                    data = f.read()
            except FileNotFoundError:
                continue
            whole = len(data) - len(data) % MSG.size
            # the kind is each record's first byte
            self.count += data[0 : whole : MSG.size].count(bytes([NEW]))
            self.pos[i] += whole
        return self.count


def day_state(log_dirs: list[Path]) -> dict:
    """Every account's open orders, position and cash at the end of the logs.

    Ownership comes from the New messages (as in leaderboard.compute): an Accepted
    event names the order, the New that placed it names the account. An order stays
    open until trades fill it or a Cancelled (user, IOC remainder, self-trade) closes
    it; a Replaced moves it to its new id, price and quantity, keeping what filled."""
    open_: dict[tuple[int, int], list[int]] = {}  # (sym, id) -> [acct, side, px, qty, filled]
    owner: dict[tuple[int, int], tuple[int, int]] = {}  # (sym, id) -> (acct, side)
    position: dict[int, dict[int, int]] = {}
    cash: dict[int, dict[int, int]] = {}
    for d in log_dirs:
        msgs = iter_messages((d / "input.bin").read_bytes())
        owner.clear()
        for etype, _aux, _res, sym, _seq, id1, id2, price, qty in iter_events(
            (d / "events.bin").read_bytes()
        ):
            if etype == ACCEPTED:
                for m in msgs:  # the New this Accepted answers (rejected ones are skipped)
                    if m.kind == NEW and m.order_id == id1 and m.symbol == sym:
                        owner[(sym, id1)] = (m.account, m.side)
                        open_[(sym, id1)] = [m.account, m.side, price, qty, 0]
                        break
            elif etype == TRADE:
                for oid in (id1, id2):
                    key = (sym, oid)
                    if key not in owner:
                        continue
                    acct, side = owner[key]
                    sign = 1 if side == BUY else -1
                    p = position.setdefault(acct, {})
                    c = cash.setdefault(acct, {})
                    p[sym] = p.get(sym, 0) + sign * qty
                    c[sym] = c.get(sym, 0) - sign * qty * price
                    o = open_.get(key)
                    if o is not None:
                        o[4] += qty
                        if o[4] >= o[3]:
                            del open_[key]
            elif etype == CANCELLED:
                open_.pop((sym, id1), None)
            elif etype == REPLACED:
                key = (sym, id1)
                if key in owner:
                    owner[(sym, id2)] = owner.pop(key)
                o = open_.pop(key, None)
                if o is not None:
                    open_[(sym, id2)] = [o[0], o[1], price, qty, o[4]]
    accounts = sorted(set(position) | set(cash))
    return {
        "open": sorted([o[0], oid, sym, o[1], o[2], o[3], o[4]] for (sym, oid), o in open_.items()),
        "accounts": {
            str(a): {
                "position": {str(s): v for s, v in sorted(position.get(a, {}).items())},
                "cash": {str(s): v for s, v in sorted(cash.get(a, {}).items())},
            }
            for a in accounts
        },
    }


def open_counts(state: dict) -> dict[int, int]:
    """Open orders per account in a `day_state`."""
    out: dict[int, int] = {}
    for o in state["open"]:
        out[o[0]] = out.get(o[0], 0) + 1
    return out


def adopt_mismatches(state: dict, adopted: dict[int, dict | None]) -> list[dict]:
    """What each bot says it adopted (its row's `adopted`, read back from its state
    right after adopting; None when it adopted nothing) against what the carry gives
    its account: the number of open orders, their remaining quantity (qty - filled),
    and the position. A host that dropped an order, a fill already on one, or the
    position shows here, at the start of the part, whatever the part then trades."""
    want: dict[int, dict] = {}
    for acct, _oid, _sym, _side, _px, qty, filled in state["open"]:
        w = want.setdefault(acct, {"orders": 0, "remaining": 0})
        w["orders"] += 1
        w["remaining"] += qty - filled
    out = []
    for acct, got in sorted(adopted.items()):
        got = got or {}
        w = want.get(acct, {"orders": 0, "remaining": 0})
        pos = state["accounts"].get(str(acct), {"position": {}})["position"]
        w = w | {"position": {s: v for s, v in pos.items() if v}}
        g = {
            "orders": got.get("orders", 0),
            "remaining": got.get("remaining", 0),
            "position": {str(s): v for s, v in (got.get("position") or {}).items() if v},
        }
        if g != w:
            out.append({"account": acct, "self": g, "log": w})
    return out


def write_adopt(path: Path, state: dict, accounts: set[int]) -> int:
    """The adopt file a part's bots read (`--adopt`), for `accounts` only. One line per
    open order, `O account order_id symbol side price qty filled`, and one per symbol
    an account traded, `P account symbol position cash`. Plain text, so the compiled
    host reads it without a JSON parser. Returns the number of orders written."""
    lines, n = [], 0
    for acct, oid, sym, side, px, qty, filled in state["open"]:
        if acct in accounts:
            lines.append(f"O {acct} {oid} {sym} {side} {px} {qty} {filled}")
            n += 1
    for a, v in state["accounts"].items():
        if int(a) not in accounts:
            continue
        for s in sorted(set(v["position"]) | set(v["cash"]), key=int):
            lines.append(f"P {a} {s} {v['position'].get(s, 0)} {v['cash'].get(s, 0)}")
    path.write_text("".join(x + "\n" for x in lines))
    return n


def read_adopt(path: Path) -> dict[int, dict]:
    """An adopt file as {account: {"open": [(id, sym, side, px, qty, filled)],
    "position": {sym: lots}, "cash": {sym: ticks*lots}}}."""
    out: dict[int, dict] = {}
    for line in path.read_text().splitlines():
        f = line.split()
        if not f:
            continue
        acct = int(f[1])
        e = out.setdefault(acct, {"open": [], "position": {}, "cash": {}})
        if f[0] == "O":
            e["open"].append(tuple(int(x) for x in f[2:8]))
        elif f[0] == "P":
            e["position"][int(f[2])] = int(f[3])
            e["cash"][int(f[2])] = int(f[4])
        else:
            raise ValueError(f"{path}: bad line {line!r}")
    return out


def board_counts(board: dict) -> dict[str, dict[str, int]]:
    """A leaderboard's per-account counts, the part that subtracts across parts."""
    return {str(r["account"]): {k: r[k] for k in ROW_KEYS} for r in board["rows"]}


def rows_minus(rows: list[dict], before: dict[str, dict[str, int]]) -> dict[int, dict]:
    """Per-account counts of the log after `before` (an earlier part's board_counts)."""
    out = {}
    for r in rows:
        b = before.get(str(r["account"]), {})
        out[r["account"]] = {k: r[k] - b.get(k, 0) for k in ROW_KEYS}
    return out
