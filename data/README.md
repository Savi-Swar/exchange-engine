# data/ (not committed)

Real order flow used by the replay benchmark. Files here are gitignored; this
file documents provenance and how to regenerate them.

## LOBSTER AMZN 2012-06-21, level 10 (NASDAQ ITCH reconstruction)

The data comes from LOBSTER, https://lobsterdata.com. Obtain it from LOBSTER
directly, under LOBSTER's own terms of use; this repository does not host,
mirror or link to copies elsewhere, and commits nothing derived from it (the
converted `.bin` stays under the gitignored `data/lobster/`). The day used here
is 269,748 messages for one full trading day (09:30 to 16:00). With LOBSTER's
two CSV files for it in `data/lobster/`:

```bash
cd tools
uv run lobster ../data/lobster/AMZN_2012-06-21_34200000_57600000_message_10.csv \
  --orderbook ../data/lobster/AMZN_2012-06-21_34200000_57600000_orderbook_10.csv \
  --out ../data/lobster/amzn_2012-06-21.bin
```

Conversion mapping and its limits are in `tools/exchange_tools/lobster.py` and
DESIGN.md 5.2. Conversion stats for this file: 131,954 new orders, 123,458
deletes, 2,917 partial cancels, 8,974 visible executions (turned into IOC
takers), 2,445 hidden executions skipped; 5,951 deletes and 174 partial cancels
reference orders placed before 09:30 and are dropped. Replaying the converted
file through the engine: 283,652 events, 21,309 trades, 1.09M shares traded,
5,061 rejects (1.9%, cancels of orders the engine had already filled where its
queue state diverged from NASDAQ's).

## Nasdaq BX TotalView-ITCH 5.0, 2019-12-30 (full day, every stock)

One day of the Nasdaq BX order book feed, order by order, as Nasdaq publishes
it: https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/20191230.BX_ITCH_50.gz
(390,561,039 bytes). The data is Nasdaq's. Obtain it from Nasdaq directly; this
repository does not host, mirror or redistribute it, and commits nothing
converted from it (the `.bin`, the count file and the stats JSON stay under the
gitignored `data/itch/`).

Nasdaq lists a checksum file beside it (`20191230.BX_ITCH_50.gz.md5sum`), but it
was not retrievable on 2026-12-16 (HTTP 404), so there is no published md5 to
check against. What we recorded for the copy used here:

    sha256 b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f
    md5    343ce64e5c0eb20c270ed65ad91bdbe5

With the file in `data/itch/` (it is input from outside, so Python reads it in
isolated mode, `-I`, and never from inside `data/`):

```bash
cd tools
uv run python -I -m exchange_tools.itch ../data/itch/20191230.BX_ITCH_50.gz --top 24 \
  --counts ../data/itch/20191230.BX_ITCH_50.counts.json \
  --verify-sha256 b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f \
  --out ../data/itch/bx_20191230_top24.bin --takers ../data/itch/bx_20191230_top24.takers
# then how often the engine's queue agreed with Nasdaq's: replay, and join
../build/src/replay/replay ../data/itch/bx_20191230_top24.bin --symbols 24 \
  --out ../data/itch/bx_20191230_top24.events.bin
uv run python -I -m exchange_tools.itch_agreement ../data/itch/bx_20191230_top24.takers \
  ../data/itch/bx_20191230_top24.events.bin
```

`--top N` takes the N tickers with the most add orders as engine symbols
0..N-1 (one counting pass, saved to `--counts` so a later run skips it);
`--symbols AAPL,MSFT` names them instead. The run fails and writes nothing if
the sha256 (or, with `--verify-md5`, the md5) of the bytes read is not the one
given. Aggregate counts (per ITCH type, per record kind, per skip reason, per
chosen symbol) and both hashes go to `<out>.stats.json`. Conversion mapping and
its limits are in `tools/exchange_tools/itch.py` and DESIGN.md 5.5.

Checked so far (2026-12-16): the first 2,000,000 messages only, with
`--max-messages 2000000 --out /dev/null` (no records kept). Every message had
the 2-byte length before it and the length the specification gives for its
type, no type was unknown, and the prefix held 8,906 stock directory entries.

The whole day, converted 2026-12-17 with the command above (`--top 24`; sha256
checked; two passes, the first saving the count file):

These figures can be checked only with Nasdaq's file (the sha256 above), which is
not in this repository; CI and the tests cannot check them. Verifier 2 (a separate
review session) reproduced them on 2026-12-17 from its own clean clone: a
byte-identical `.bin`, stats and event logs from both books, and the same taker
agreement counts from its own measurement.

- **Input:** 29,156,757 ITCH messages. 12,210,139 `A` and 45,058 `F` adds,
  578,839 `E` and 2,686 `C` executions, 348,198 `X`, 11,821,540 `D`, 1,741,672
  `U`; 134,385 `P` and 2,241,182 `N` (skipped by type, with the administrative
  types); 8,906 stock directory entries.
- **The 24 stocks with the most adds,** as engine symbols 0 to 23: SPY, QQQ, TQQQ,
  IWM, VXX, IWN, GDX, SQQQ, XLK, UVXY, IWO, XLE, TLT, TZA, XLI, EWZ, IWB, IJH, XLV,
  XLY, AMD, INTC, SOXL, MSFT. 94,172 to 614,578 records each.
- **Output:** 4,811,565 records: 2,336,840 New, 2,233,100 Cancel, 130,750 Replace,
  110,875 IOC takers (one per `E` or `C`). 725 `U` were written as Cancel + New
  (same price, smaller size), and 811 `C` had an execution price other than the
  resting price. No order of these stocks was skipped for its price, and no
  message named an unknown reference. Every other stock's 21,937,292 messages were
  skipped as `other_symbol`.
- **Through the engine** (`replay --symbols 24`): 4,923,747 events, 112,129 trades,
  6,403,990 shares traded. The `fast` and `map` books wrote byte-identical event
  logs.
- **Where the engine's queue agreed with Nasdaq's** (`itch_agreement`): 109,281 of
  the 110,875 IOC takers (98.56%) filled exactly the order their execution named,
  for all its shares. 1,594 (1.44%) did not: 1,259 filled only other orders, 303
  split or filled partly, 32 filled nothing (52 IOC remainders cancelled). 462
  trades (37,083 shares) had no IOC taker: the engine crossed a converted New or
  Replace where Nasdaq did not trade. One resting order was cancelled by
  self-trade prevention (accounts are a function of the reference number).
- **Rejects:** 415, all `UnknownOrder` and all cancels (`itch_agreement`'s
  `rejected_order_was`): 227 of orders IOC takers had filled (226 by a taker whose
  execution named another order) and 188 of orders that crossed on entry and
  filled. An order filled as a maker is classed by that, even if it had crossed
  on entry first: 192 of the rejected orders crossed on entry
  (`rejects_of_orders_that_crossed_on_entry`), 4 of them among the 227. That is
  0.018% of the 2,363,850 cancels and replaces
  (LOBSTER's AMZN day above: 1.9%, the same measure). It undercounts disagreement:
  an order filled where Nasdaq did not fill it causes a reject only if it is later
  cancelled.


## Coinbase BTC-USD level-3 capture (attempted)

`tools/exchange_tools/capture_coinbase.py` subscribes to the public `full`
channel and writes JSONL. On 2026-12-03 the feed accepted the websocket but
delivered no messages within 30 s on repeated attempts, so no capture exists
yet; the script is kept for a retry.
