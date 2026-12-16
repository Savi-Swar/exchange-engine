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

## Coinbase BTC-USD level-3 capture (attempted)

`tools/exchange_tools/capture_coinbase.py` subscribes to the public `full`
channel and writes JSONL. On 2026-12-03 the feed accepted the websocket but
delivered no messages within 30 s on repeated attempts, so no capture exists
yet; the script is kept for a retry.
