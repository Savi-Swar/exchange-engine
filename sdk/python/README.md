# exchange-sdk (Python)

Client library for an [exchange-engine](../../README.md) venue.

```bash
cd sdk/python && uv sync
```

```python
from exchange_sdk import ExchangeClient
from exchange_sdk.client import BUY, SELL, IOC

c = ExchangeClient(["127.0.0.1:50051", "127.0.0.1:50052"], account=7)
events = c.new(symbol=0, side=BUY, qty=10, price=100)  # -> [Event(type=ACCEPTED, ...)]
c.replace(symbol=0, orig_order_id=events[0].id1, qty=12, price=101)
for e in c.executions():  # drop copy: every event on your orders, incl. fills while resting
    print(e.describe())
```

Modules:

| module | what |
|---|---|
| `client` | gRPC order entry (`new`/`cancel`/`replace`), `executions()` drop copy, `market_data()` feed |
| `book` | `L2Book` rebuilt from the feed: best bid/ask, mid, depth |
| `fix` | FIX 4.4 initiator on simplefix for the gateway (`FixClient`) |
| `bots` | `Bot` base class with `on_tick`/`on_fill`, `Context` (books, positions, PnL, rate limit), `BotRunner`; `MarketMaker`, `NoiseTrader`, `Momentum` |
| `leaderboard` | PnL per account from a shard's `input.bin`/`events.bin`; markdown and HTML |
| `compete` | `uv run compete`: start shards, run a bot population, rank from the logs, verify replay |

Write a bot:

```python
from exchange_sdk.bots import Bot, BotRunner, Context


class Penny(Bot):
    def on_tick(self, ctx: Context) -> None:
        book = ctx.book(0)
        if book.best_bid() and not ctx.open_orders:
            ctx.buy(0, qty=1, price=book.best_bid() + 1)


BotRunner(["127.0.0.1:50051"], symbols=4).add(Penny(account=7)).run(seconds=30)
```

Rules the venue enforces: accounts are integers 1..65279 (the FIX gateway owns
the rest), order ids are `(account << 48) | n`, prices and quantities are
integer ticks and lots, and self-trades cancel your resting order. The
leaderboard marks positions to the last trade of each symbol; bots mark to the
mid, so the two agree on cash and position but can differ on the open mark.
