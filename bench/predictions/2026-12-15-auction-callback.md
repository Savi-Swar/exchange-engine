# Prediction: the auction service on the gRPC callback API (2026-12-15)

Written before any of this change is built. The evidence is the ceiling and
profile in DESIGN.md 11.1. Result:
`bench/results/ceiling-auction-gha-49431811810-20261215.json`.

## Why

On nine 4-CPU GitHub runners, the auction service over gRPC topped out at 21,994
to 35,579 auctions/s. The core in one process ran 1,356,080 to 1,831,483/s.

- **Cost per auction.** Each auction cost 52 to 86 µs of server CPU and 31 to 59
  µs of load-generator CPU. The core's own part is 0.54 to 0.73 µs.
- **Where the server's time went.** In perf samples, the kernel took 35.6 to
  41.5%, gRPC 35.2 to 42.8% and Abseil 12.6 to 15.9%. `auction_server`'s own
  code was under perf's 0.5% cut.
- **The server stopped near 2 cores** (1.85 to 2.01 at the ceiling) with 0.6 to
  0.9 of a CPU idle.
- **Churn.** Threads alive at a round's end used only 15 to 24% of the server's
  CPU. The machine created 0.24 to 0.44 processes and threads per auction, in
  step with the auctions served.

`auction_server` is the last sync gRPC service in the repository. It runs with
gRPC's default sync settings, 1 to 2 polling threads per completion queue. The
reading here is that it starts a thread whenever its pollers are busy and ends
it afterwards. That fits the churn, the kernel share and the 2-core stop. It is
inferred, not confirmed inside gRPC.

## The change

- **Every method on the callback API.** `Auction` (RunAuction, RegisterBidder,
  Stats) moves to `Auction::CallbackService`. The reflection plugin, a sync
  service, is removed; nothing here uses it. As with `exchange_server`, the
  server refuses to start if a registered service has a sync method.
- **No gRPC thread waits for bidders.** With remote bidders, RunAuction's reactor
  finishes from the last bidder's callback, or from a deadline timer at `tmax`
  plus the existing 5 ms grace, whichever comes first. The deterministic part
  (sort, auction, log append under `engine_mu_`) is unchanged and runs once per
  auction, from whichever of those fires first. With local bidders only, it runs
  inline in the handler.
- **Tests.** `tools/tests/test_auction_service.py` must pass unchanged: the
  timeout, breaker, pacing cap and log replay. A new check runs on Linux: after
  every method has run, no `grpcpp_sync_ser` thread exists.

## Run

- **Base and change.** Base is this branch's merge base with main; change is the
  branch head. Both are Release builds, built on the same runner in the same job.
  The outcome names both commits.
- **Runners.** At least two offload runs, each a full A/B on its own runner, each
  reported with its CPU model. Each job is kept under 10 minutes.
- **Rounds.** `scripts/auction_ceiling.py --layer grpc` with 20 local bidders, 64
  load-generator threads, and 20,000, 40,000 and 80,000/s offered for 4 s each.
  - Base and change alternate as 3 pairs. The first arm alternates by pair (base
    first, change first, base first), so each first-arm group has at least one
    pair on every runner.
  - Each arm writes its own JSON. A log replay (`auction_loadgen --verify-log`)
    runs on each arm's last server log.
- **Measures.**
  - **Ceiling:** the best of the 40,000 and 80,000 rounds.
  - **Server CPU per auction:** taken at 20,000/s, where both arms are expected
    to keep the offered rate. It is then a cost at the same work.

## Predictions

On each runner:

1. **The churn is gone (pinned).** The change creates at most 0.01 processes and
   threads per auction in every round at 20,000/s and up. The base creates at
   least 0.2 in every such round.
2. **Server CPU per auction falls (pinned).** At 20,000/s, change ÷ base is at
   most 0.85 in each first-arm group. My point estimate is 0.70. If (1) holds and
   this does not, the churn was cheap, and the cost is per call: gRPC's per-call
   work and the loopback network path.
3. **The ceiling rises (pinned).** Change ÷ base ceiling is at least 1.15 in each
   first-arm group. My point estimate is 1.3.
4. **It stays transport-bound (pinned).** The change's ceiling is under 50,000/s
   on every runner. The load generator's 31 to 59 µs per auction is unchanged,
   and the server keeps gRPC's per-call cost.
5. **The 2-core stop lifts (less sure, about 60%).** The change's server uses
   more than 2.10 cores at its ceiling on every runner.
6. **No latency cost (pinned).** At 20,000/s, the change's RTT p99, as a median
   over its pairs, is at most 1.10 × the base's.
7. **Same answers (pinned).** No round in either arm has an error, and every log
   replay prints `identical`.

## The 1M/s target: a proposed restatement

The roadmap asks for 1M auctions/s. The measurements above say where that number
can hold:

- **In process, it holds per CPU.** The auction core (second price with reserve
  and pacing, 20 bidders) ran 1,356,080 to 1,831,483/s on one CPU of each runner
  type. Four processes ran 3,659,834 to 5,119,711/s.
- **Over one unary gRPC call per auction, it cannot hold on one machine.** At 52
  to 86 µs of server CPU per auction, 1M/s needs 52 to 86 server cores before any
  client. That is a fleet number. This change may cut the cost by a fraction (2,
  3), but not by the 20 times or so it would take to fit 4 CPUs.
- **Proposed restatement:**
  - "1M auctions/s per CPU core for the auction core, in process": met.
  - "the service's auctions/s per 4-CPU runner over gRPC and its server CPU per
    auction, with the load generator's CPU beside it": reported, and to be
    lowered, but with no 1M/s target attached.
- **What would make a per-machine service number near 1M/s meaningful.** Either
  many auctions per call (a batched `RunAuctions`, spreading the per-call cost
  over the batch) or a binary transport. The exchange's binary order entry cut
  server CPU per order to 0.27 to 0.37× of gRPC's. Neither is built here.
  Neither is estimated or chased in this change.

The roadmap file is not edited here. The restatement is a proposal for the
roadmap's owner.

## Addendum (2026-12-15, after the A/B ran)

The verifier asked for four rules the text above leaves open. This addendum is
written after the A/B in PR 116 ran and was scored, so it cannot pre-register
them. It records the rule the scoring applied in each case, and whether another
reading would have changed the outcome. Items 1, 2 and 4 are what
`scripts/auction_callback_ab_report.py` computes; it was written while the runs
were in flight, before any result was read. Item 3 is how the runs were
handled.

1. **The statistic a first-arm group uses (items 2 and 3).** Every pair in the
   group must pass: the group's worst pair ratio is compared with the pin (the
   highest change ÷ base CPU per auction for item 2, the lowest ceiling ratio
   for item 3). With 3 pairs, the base-first group has 2 pairs and the
   change-first group 1. No reading changes the result: every one of the 9
   pairs passed both pins.
2. **What "ceiling" is taken over.** Per arm, the higher achieved rate of its
   40,000/s and 80,000/s rounds; the 20,000/s round never counts. The ratio is
   taken per pair, change arm over base arm.
3. **Runner count and a failed dispatch.** Three runners, dispatched in a row.
   A dispatch whose command rc (the log's `--- rc=` line) is not 0, or whose log
   lacks all 3 pairs, is reported and replaced by a fresh dispatch. The scored
   runners are the first three complete ones. All three dispatched runs ended
   rc=0 with all 3 pairs, so the rule was not used. Runs made after the scoring
   (the thread cell) are reported and not scored.
4. **An arm that does not keep 20,000/s.** Item 2 compares CPU per auction at
   the same work. If an arm achieves under 98% of 20,000/s in that round, the
   report flags it (`fixed_rate_kept`), and item 2 is void for that pair. Every
   arm achieved 19,952/s or more, so no pair was void.
