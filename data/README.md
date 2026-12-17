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
  --out ../data/itch/bx_20191230_top24.bin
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
The whole file has not been converted yet; its counts belong here once it has.

## Coinbase BTC-USD level-3 capture (attempted)

`tools/exchange_tools/capture_coinbase.py` subscribes to the public `full`
channel and writes JSONL. On 2026-12-03 the feed accepted the websocket but
delivered no messages within 30 s on repeated attempts, so no capture exists
yet; the script is kept for a retry.
