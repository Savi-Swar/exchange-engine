"""Leaderboard: PnL per account computed from a shard's logs, so the ranking is
reproducible by anyone with the files and independent of what bots report.

    uv run leaderboard --logs /tmp/shard0 [/tmp/shard1 ...] [--json out.json] [--html out.html]

Rules: every trade moves `qty` lots from seller to buyer at the trade price;
accounts are marked to the last trade price of each symbol at the end of the
logs (no trade: marked at 0 and the position is reported). Ownership of order
ids comes from the New messages in input.bin and follows Replaced events, so a
cancel/replace by the same account keeps its history.
"""

from __future__ import annotations

import argparse
import html
import json
from dataclasses import dataclass, field
from pathlib import Path

from exchange_sdk.wire import (
    ACCEPTED,
    BUY,
    NEW,
    REJECTED,
    REPLACED,
    TRADE,
    iter_events,
    iter_messages,
)


@dataclass
class Row:
    account: int
    position: dict[int, int] = field(default_factory=dict)
    cash: dict[int, int] = field(default_factory=dict)
    orders: int = 0
    accepted: int = 0
    rejected: int = 0
    fills: int = 0
    volume: int = 0
    maker_volume: int = 0

    def pnl(self, marks: dict[int, int]) -> int:
        syms = set(self.cash) | set(self.position)
        return sum(self.cash.get(s, 0) + self.position.get(s, 0) * marks.get(s, 0) for s in syms)


def compute(log_dirs: list[Path]) -> dict:
    rows: dict[int, Row] = {}
    marks: dict[int, int] = {}
    trades = 0
    messages = 0
    for d in log_dirs:
        inputs = (d / "input.bin").read_bytes()
        events = (d / "events.bin").read_bytes()
        # Ownership per symbol: order id -> account.
        owner: dict[tuple[int, int], int] = {}
        side_of: dict[tuple[int, int], int] = {}
        # Events are produced per message in order; walk them with the messages.
        msgs = list(iter_messages(inputs))
        messages += len(msgs)
        mi = 0
        pending_account = None
        for etype, _aux, _res, sym, _seq, id1, id2, price, qty in iter_events(events):
            # Advance to the message that produced this event: Accepted/Rejected of a New,
            # or a Cancel/Replace. We only need New messages for ownership.
            if etype == ACCEPTED:
                while mi < len(msgs) and not (
                    msgs[mi].kind == NEW and msgs[mi].order_id == id1 and msgs[mi].symbol == sym
                ):
                    mi += 1
                if mi < len(msgs):
                    m = msgs[mi]
                    pending_account = m.account
                    owner[(sym, id1)] = m.account
                    side_of[(sym, id1)] = m.side
                    r = rows.setdefault(m.account, Row(m.account))
                    r.orders += 1
                    r.accepted += 1
                    mi += 1
            elif etype == REJECTED:
                # Attribute New rejects to the sender; cancel/replace rejects have no account.
                j = mi
                while j < len(msgs) and not (msgs[j].order_id == id1 and msgs[j].symbol == sym):
                    j += 1
                if j < len(msgs) and msgs[j].kind == NEW:
                    r = rows.setdefault(msgs[j].account, Row(msgs[j].account))
                    r.orders += 1
                    r.rejected += 1
                    mi = j + 1
            elif etype == TRADE:
                trades += 1
                marks[sym] = price
                maker, taker = (sym, id1), (sym, id2)
                for key, is_maker in ((maker, True), (taker, False)):
                    acct = owner.get(key)
                    if acct is None:
                        continue
                    r = rows.setdefault(acct, Row(acct))
                    sign = 1 if side_of[key] == BUY else -1
                    r.position[sym] = r.position.get(sym, 0) + sign * qty
                    r.cash[sym] = r.cash.get(sym, 0) - sign * qty * price
                    r.fills += 1
                    r.volume += qty
                    if is_maker:
                        r.maker_volume += qty
            elif etype == REPLACED:
                key = (sym, id1)
                if key in owner:
                    owner[(sym, id2)] = owner.pop(key)
                    side_of[(sym, id2)] = side_of.pop(key)
        del pending_account
    table = sorted(rows.values(), key=lambda r: -r.pnl(marks))
    return {
        "marks": marks,
        "trades": trades,
        "messages": messages,
        "rows": [
            {
                "rank": i + 1,
                "account": r.account,
                "pnl": r.pnl(marks),
                "orders": r.orders,
                "accepted": r.accepted,
                "rejected": r.rejected,
                "fills": r.fills,
                "volume": r.volume,
                "maker_share": round(r.maker_volume / r.volume, 3) if r.volume else None,
                "position": {str(k): v for k, v in sorted(r.position.items()) if v},
            }
            for i, r in enumerate(table)
        ],
    }


def render_markdown(board: dict, names: dict[int, str] | None = None) -> str:
    names = names or {}
    out = [
        "| rank | account | pnl | orders | fills | volume | maker share | open position |",
        "|---:|---|---:|---:|---:|---:|---:|---|",
    ]
    for r in board["rows"]:
        label = names.get(r["account"], str(r["account"]))
        ms = "" if r["maker_share"] is None else f"{r['maker_share']:.0%}"
        pos = ", ".join(f"{k}:{v:+d}" for k, v in r["position"].items()) or "flat"
        out.append(
            f"| {r['rank']} | {label} | {r['pnl']:,} | {r['orders']:,} | {r['fills']:,} | "
            f"{r['volume']:,} | {ms} | {pos} |"
        )
    return "\n".join(out)


def render_html(
    board: dict,
    title: str = "Leaderboard",
    names: dict[int, str] | None = None,
    meta: dict | None = None,
) -> str:
    names = names or {}
    rows = []
    for r in board["rows"]:
        label = html.escape(names.get(r["account"], str(r["account"])))
        ms = "" if r["maker_share"] is None else f"{r['maker_share']:.0%}"
        pos = ", ".join(f"{k}:{v:+d}" for k, v in r["position"].items()) or "flat"
        cls = "pos" if r["pnl"] > 0 else ("neg" if r["pnl"] < 0 else "")
        rows.append(
            f"<tr><td>{r['rank']}</td><td>{label}</td><td class='{cls}'>{r['pnl']:,}</td>"
            f"<td>{r['orders']:,}</td><td>{r['fills']:,}</td><td>{r['volume']:,}</td>"
            f"<td>{ms}</td><td>{html.escape(pos)}</td></tr>"
        )
    meta_s = " · ".join(
        f"{html.escape(str(k))}: {html.escape(str(v))}" for k, v in (meta or {}).items()
    )
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<title>{html.escape(title)}</title>
<style>
body{{font:15px/1.4 system-ui,sans-serif;margin:2rem auto;max-width:900px;padding:0 1rem;
color:#1b1b1b}}
table{{border-collapse:collapse;width:100%}}
th,td{{padding:.4rem .6rem;border-bottom:1px solid #ddd;text-align:right}}
th:nth-child(2),td:nth-child(2),th:last-child,td:last-child{{text-align:left}}
.pos{{color:#0a7a2f}}.neg{{color:#b3261e}}.meta{{color:#666;font-size:.9em}}
</style></head><body>
<h1>{html.escape(title)}</h1>
<p class="meta">{meta_s}</p>
<p class="meta">PnL in integer ticks × lots, marked to the last trade of each symbol.
Computed from the venue's own input and event logs; anyone with the logs can reproduce it.</p>
<table><thead><tr><th>rank</th><th>account</th><th>pnl</th><th>orders</th><th>fills</th>
<th>volume</th><th>maker share</th><th>open position</th></tr></thead><tbody>
{"".join(rows)}
</tbody></table></body></html>
"""


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--logs", nargs="+", required=True, help="shard log directories")
    ap.add_argument("--json")
    ap.add_argument("--html")
    ap.add_argument("--title", default="Leaderboard")
    a = ap.parse_args(argv)
    board = compute([Path(p) for p in a.logs])
    print(render_markdown(board))
    if a.json:
        Path(a.json).write_text(json.dumps(board, indent=1))
    if a.html:
        Path(a.html).write_text(render_html(board, a.title))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
