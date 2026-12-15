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

## Outcome (2026-12-15)

Result: `bench/results/callback-auction-ab-gha-49619212732-20261215.json`;
`scripts/auction_callback_ab_report.py check` recomputes every summary, and
`tools/tests/test_auction_callback_result.py` pins the figures below.

- **Commits.** Change `fd4ba88` (the server change is `7da8abb`; the commits after
  it add the log replay to `auction_ceiling.py` and the report). Base `f41ceb2`,
  the head of PR 115, whose `src/` and `proto/` are the same as this branch's
  merge base `5af7d97`. Both were built Release on the same runner in the same
  job.
- **Runs.** Three offload runs, each a full A/B: EPYC 7763 (49619212732) and
  Xeon 6975P-C (49619240461, 49619267006). Every command ended rc=0 by its log's
  `--- rc=` line, in 145 to 170 s.

Score, the same on each of the three runners:

1. **The churn is gone: held.** The change created at most 0.001 processes and
   threads per auction in every round; the base created at least 0.2553.
2. **Server CPU per auction falls: held.** At 20,000/s, change ÷ base was 0.5473
   to 0.6504 over all 9 pairs (point estimate 0.70; pin 0.85). The change's CPU
   per auction there was 40.4 to 65.3 µs, the base's 73.5 to 100.6 µs.
3. **The ceiling rises: held.** Change ÷ base ceiling was 1.4376 to 1.6624 over
   all 9 pairs (point estimate 1.3; pin 1.15). The change's ceiling was 34,029
   to 48,885/s, the base's 20,610 to 33,684/s.
4. **It stays under 50,000/s: held on the scored runners only.** The scored
   maximum was 48,885/s, on Xeon. The unscored cell below reached 68,916/s on
   an EPYC 9V45 runner at the same 64 threads. So the 50,000/s line was a
   property of these runner types, not of the transport.
5. **The 2-core stop lifts: missed.** At its ceiling the change's server used
   1.188 to 1.217 cores, fewer than the base's 1.952 to 2.008. The server is no
   longer the busy part: gRPC's two callback threads (`nexting_thread`) used
   0.853 to 0.928 cores together at 40,000/s and up, and the machine had about
   one CPU idle (2.96 to 3.11 of 4 busy).
6. **No latency cost: held.** The change's RTT p99 at 20,000/s, as a median
   over pairs, was 0.3749 to 0.6759 of the base's.
7. **Same answers: held.** No round in either arm had an error, and all 18 log
   replays printed `identical`.

The run order did not matter: the worst ratio in each first-arm group passes
each pin on each runner (the report's `*_by_first_arm` fields).

**What limits the change, the unscored thread cell.** At every ceiling above,
the rate is 0.95 to 0.99 of 64 ÷ the RTT p50, so all 64 load-generator calls
are in flight. Two more runs (49620505896 on Xeon 6975P-C, 49620531214 on EPYC
9V45) ran one base and one change arm at 80,000 and 160,000/s offered with 64,
128 and 256 threads, to see whether the 64 threads were the limit. They were
not:

- On Xeon the change's best rate went 50,321 → 52,707 → 54,053/s as threads
  doubled twice, while its RTT p50 went 1,245 → 2,359 → 4,456 µs.
- On EPYC 9V45 it went 68,916 → 72,044 → 63,829/s, RTT p50 884 → 1,703 →
  3,801 µs.
- The base rose by at most 5% (34,198 → 35,801/s on Xeon), and on EPYC 9V45 fell
  7% at 256 threads (39,547 → 36,807/s).
- The change's server stayed at 1.05 to 1.23 cores in every round.

More calls in flight mostly wait longer, so some stage saturates without using
more of the machine. The two callback threads at under 0.93 cores together, or
the load generator's own client (1.7 to 1.9 cores, one channel), are the
candidates. This run does not tell them apart; a per-thread CPU split and a
load generator with several channels would.

**Cost at the change's ceiling.** The machine spent 62.0 to 91.2 µs of CPU per
auction (busy cores ÷ rate), the server 24.4 to 35.1 µs of it. At the cheapest,
4 CPUs carry about 64,000 auctions/s. The restatement stands: 1M/s through the
service over unary gRPC is not a 4-CPU number.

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

## Note on the outcome (2026-12-15, after review)

The pushed prediction left four things open. The verifier raised them; its
message reached this work only after the runs had been dispatched:

- the statistic a first-arm group uses (items 2 and 3);
- whether a ceiling is per arm run or taken over an arm's runs (items 3 and 4);
- the runner count ("at least two") and what to do after a failed dispatch;
- what to do when an arm does not keep 20,000/s (item 2).

The addendum above gives the readings the scoring used. They were chosen after
the pushed text, not in it. Every reasonable reading is scored below on the 3
scored runners (49619212732 EPYC 7763; 49619240461 and 49619267006 Xeon
6975P-C). No reading changes the score.

1. **First-arm group statistic.** Pins: item 2 at most 0.85, item 3 at least
   1.15. Readings, base-first and change-first groups, per runner:
   - Worst pair (used). CPU 0.6484 and 0.6504, 0.5493 and 0.5944, 0.6118 and
     0.5915. Ceiling 1.6608 and 1.6511, 1.4376 and 1.4528, 1.4630 and 1.5129.
   - Median of the pair ratios. CPU 0.6481 and 0.6504, 0.5483 and 0.5944,
     0.5895 and 0.5915. Ceiling 1.6616 and 1.6511, 1.4525 and 1.4528, 1.4661
     and 1.5129.
   - Ratio of the arms' medians. CPU 0.6481 and 0.6504, 0.5483 and 0.5944,
     0.5897 and 0.5915. Ceiling 1.6616 and 1.6511, 1.4524 and 1.4528, 1.4661
     and 1.5129.
   The change-first group is one pair, so all three readings agree there.
2. **Ceiling per run or over runs.** The prediction fixes "the best of the
   40,000 and 80,000 rounds"; open is whether a ratio is per pair or over an
   arm's three runs. Item 3, per runner:
   - Per pair (used): worst 1.6511, 1.4376, 1.4630.
   - Best change run ÷ best base run: 1.6612, 1.4513, 1.5055.
   - Median change ÷ median base: 1.6620, 1.4528, 1.4702.
   - Counting the 20,000/s round too: the same as per pair, worst 1.6511,
     1.4376, 1.4630.
   Item 4 (under 50,000/s): the change's best run is 34,340.3, 48,884.8 and
   48,342.6/s, so it holds under every reading on the scored runners. The
   unscored EPYC 9V45 thread cell (49620531214) is not the scored protocol: 64
   to 256 threads at 80,000 and 160,000/s offered. It reached 68,916/s at 64
   threads and 72,044/s at 128, so on that runner type item 4 does not hold. The
   outcome says so.
3. **Runner count.** Three runners were dispatched and all three scored. Every
   runner passes items 1, 2, 3, 4, 6 and 7 on its own and misses 5 on its own,
   so any two of the three give the same score.
4. **An arm under 20,000/s.** Every arm achieved 19,952.5/s or more at 20,000/s
   offered, at least 99.76%. Any floor up to 99.7% voids no pair. Read literally
   as "at least 20,000/s", 15 of the 18 arms fall up to 47.5 auctions per
   second short, every one of the 9 pairs has such an arm, and item 2 would
   have no pair to score. The 0.98 floor in
   `scripts/auction_callback_ab_report.py` was set after the pushed prediction.
   It was committed in fa2908b at 18:48:01Z. The three scored runs ran from
   18:47:33Z to 18:50:43Z, and their logs were downloaded at 18:53Z, so it was
   set before any of this A/B's results were read. It was not set blind to the
   data, though: PR 115's ceiling run had shown the sync server at 19,965/s at
   20,000/s offered on EPYC 7763 (49431849633).

Which runs each cost figure uses. "4 CPUs carry about 64,000 auctions/s" above
is the 3 scored runners: the whole machine's CPU per auction at the change's
ceiling, at least 62.0 µs. The README and DESIGN 11.2's "about 100,000/s" is
the unscored EPYC 9V45 run: its cheapest round of server plus load-generator
CPU, 38.9 µs. The 72,044/s there is one unscored change arm, one run, change
first, at 128 threads.

**Correction (2026-12-15).** Item 4 above says the 0.98 floor was set "before
any of this A/B's results were read". The record shows less. fa2908b's commit
time, 18:48:01Z, falls inside the scored runs' window (18:47:33Z to
18:50:43Z), and the commit was first pushed at 19:07:24Z, after the runs ended.
So the record shows only that the floor was not pushed before the data. That
it was written before the logs were read rests on this session's own account.
The same holds for the addendum's sentence about the report script.
