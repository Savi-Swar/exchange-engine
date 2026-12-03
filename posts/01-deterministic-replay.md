# Deterministic replay as a test strategy

_Draft. Every number below comes from a committed test or result file in
[Savi-Swar/exchange-engine](https://github.com/Savi-Swar/exchange-engine)._

An exchange has one job that matters more than speed: given the same orders in
the same sequence, it must produce the same trades. If that property holds,
it becomes the cheapest and strongest test you have. If it does not hold, every
other test is checking a moving target.

This post is about building a matching engine, an ad auction and a replicated
sequencer so that each one is a pure function of a log, and then using replay
as the main test oracle.

## The rule

The matching engine takes a file of 48-byte input messages and writes a file of
48-byte events. Nothing else goes in. Timestamps come from the input, never
from the clock. There is no floating point in the matching path. No container
whose iteration order could leak into the output is used there. The auction
pacer gets its randomness from a seeded generator.

With those rules in place, `replay input.bin` is a function. Run it twice and
you get the same bytes. Run it on macOS with Clang and on Linux with GCC and
you get the same bytes. That last part is not free: an integer conversion that
behaves one way on one compiler breaks it, which is why the Linux GCC build runs
inside Docker before every push.

## Four checks built on one property

**1. A hash in CI.** A 20,000-message fixture is checked into the repo along
with the SHA-256 of the event log it must produce. CI replays it under both
price-level containers (a `std::map` baseline and the dense-array fast path)
and compares hashes. Any change to a matching rule changes the hash, and the
build stays red until someone regenerates it on purpose. That makes a behaviour
change a deliberate, reviewed act instead of a side effect.

**2. A slow, obvious reference.** A Python order book of about 200 lines runs
on the same input and must produce the same trades as the C++ engine. The
Python book is easy to read and easy to believe; the C++ book is fast and has
to agree with it. The test runs on generated flow with 20,000 messages per
seed, and on 150 Hypothesis cases of up to 60 adversarial messages each:
prices of zero, negative or past the end of the price grid, quantities of zero
or less, order ids reused or set to the reserved zero, cancels and replaces of
ids that never rested or already filled, IOC orders, and three accounts on two
symbols so self-trades are common.

**3. Every log the system writes must replay.** Each shard writes its input
log and its event log. The end-to-end benchmark, the chaos harness and the
competition harness all finish the same way: replay every shard's input log
offline and compare the result with the event log the live server wrote. A
mismatch means the server did something the engine alone would not do, such
as a race in the gRPC layer or a message applied twice.

**4. Replay is how features prove they did not change anything else.** Two
features this week used the property directly:

- _Pre-trade risk._ Limits on order size, notional, position and open orders
  sit in front of the engine, and their rejects go into the event log. Replay
  with the same limits reproduces the log exactly; replay without them gives
  a different hash. The test asserts both, so the risk layer is shown to be
  deterministic and shown to be doing something.
- _The ad auction._ Bids arrive over the network in whatever order the
  network delivers them, which is not reproducible. The exchange sorts the
  bids that arrived in time by advertiser before running the auction, and logs
  exactly the bids the auction saw. `auction_loadgen --verify-log` replays that
  log through a fresh auctioneer. On the 500-auction smoke run all 500
  outcomes matched.

The auction shows the general pattern. The network edge is not deterministic
and never will be. So the design draws a line: the edge decides _which_ inputs
reach the core, the core is a pure function of them, and the log records what
crossed the line. Testing the core then never needs the network.

## Consensus gets the same treatment

The Raft implementation is written as a state machine with no threads, clocks
or sockets. The host calls `tick()`, feeds it messages and drains what it wants
to send. All randomness comes from a seed. A simulator in the test suite runs a
cluster on a simulated network with delay, loss, partitions and crashes, and
checks after every step that no term had two leaders and that every node's
applied log is a prefix of the longest one.

Because the simulator is deterministic, a failure is a seed number. The chaos
test runs 12 seeds of random crashes, partitions and loss on every build; when
one fails, the seed reproduces it exactly on any machine.

The same property made the pre-vote change easy to evaluate. The test isolates
one follower for 400 ticks, heals the partition, and records the terms. Over
20 seeds, with pre-vote the isolated node's term and the leader never change;
with pre-vote off, the term climbs by more than 10 and the leader is deposed.
Both runs are in the suite. The control matters: without it, the pre-vote test
could pass because the scenario never caused a problem in the first place.

## What replay does not catch

- **A bug both implementations share.** If the Python book and the C++ book
  both misread the spec the same way, they agree. The unit tests for each order
  type are the guard here, and they are only as good as my reading of the rules.
- **Anything outside the log.** Latency, the circuit breaker's timing and the
  websocket gateway's buffering are not in any log. Those have their own tests,
  and they are slower and flakier.
- **Performance changes.** A replay that takes ten times longer still matches.
  Benchmarks run separately, on a quiet machine, with the load average
  recorded next to every number.

## What it costs

The rules are restrictive. No wall-clock reads in the core means timestamps
travel with every message. No floating point means prices and budgets are
integers in micros. Sorting bids before the auction means the auction cannot
start until the deadline, even when every bidder answered early. Each of those
is a small cost paid on every message so that every bug becomes reproducible.

## Try it

```bash
git clone https://github.com/Savi-Swar/exchange-engine && cd exchange-engine
cmake -S . -B build -G Ninja && cmake --build build
./build/src/replay/replay fixtures/flow_20k.bin --out /tmp/e.bin >/dev/null
echo "$(cat fixtures/flow_20k.events.sha256)  /tmp/e.bin" | shasum -a 256 -c -
```
