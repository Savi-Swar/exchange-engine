# Prediction: binary order entry on a replicated shard (2026-12-12)

Written before any measured run of replicated binary order entry. Design: DESIGN.md
section 17.2.

## Why

- **The roadmap target:** p99 end to end under 500 µs with the Raft sequencer
  ordering every input. No replicated end-to-end latency has been measured in this
  repo so far.
- **gRPC's ceiling here:** a replicated gRPC SubmitStream carries one order in
  flight per stream, so a stream's rate is bounded by the commit round trip.
- **Binary's advantage:** binary entry pipelines. Unreplicated, it cost the shard
  0.27 to 0.37x gRPC's CPU per order
  (`bench/predictions/2026-12-12-binary-entry.md`).
- **The client:** the shared binary client is the default since the client A/B
  (`bench/predictions/2026-12-12-binary-client.md`).

## What was run before this file (disclosed)

None of these were measurement runs.

- **Local functional checks on the Mac** (`chaos --client binary`):
  - 5 plain kills (seed 1);
  - 8 mixed failures with seed 2 and seed 3, at commit timeouts of 2000 and 100 ms;
  - a 3-failure campaign-driver check with seeds 4 and 5.

  All lost 0 acknowledged orders and replayed. These are not part of the campaign.

- **Hand mutant M1 (local):** acknowledge on append, before commit.
  - Under 8 plain kills it lost 0 acknowledged orders: the mutant survived.
  - Under 8 mixed failures (seed 2) it lost 1,412: killed.
  - That is why the campaign uses `--faults mixed`.
- **Smoke 1, run 49033550034 at 42173a6, failed at the e2e step.** Replica i's
  binary port was replica i + 1's gRPC port, so no run started. Fixed in f396c48
  (separate port ranges, with a test).
- **Smoke 2, run 49034433287 at f396c48 (AMD EPYC 9V45).**
  - It printed structure only, no latency: the replicated binary tests passed, and
    the campaign driver ran 2 seeds x 3 failures with no problems.
  - The e2e pair failed. The binary arm answered 599,817 requests with status
    frames, and the leader changed. All 8 gRPC streams ended in error, and the gRPC
    arm achieved under 99% of the offered rate.
- **Diagnostic, run 49035962738 at f396c48 (EPYC 9V45, 4 vCPUs).**
  - **Setup:** 600,000 orders at 25,000/s against a fresh 3-replica group per run, in
    the order gRPC stream, binary, binary, gRPC stream. Every replica's role, term,
    pre-votes and late Raft ticks were polled every 50 ms, and loadgen's latency
    lines were cut from the output.
  - **Elections:** every run had an election mid-run: at 61 s and 48 s in the
    stream runs, at 8.4 s and 12.5 s in the binary runs. Late ticks climbed before
    each one, to 168 on one binary leader.
  - **Binary:** every request after the change went to the old leader and was
    answered NotLeader: 399,976 and 299,992 status frames.
  - **gRPC streams:** they reached about 9,100 orders/s. When leadership moved, the
    server ended all 8 streams with UNAVAILABLE and the leader's address (its
    redirect). loadgen reported 8 errors for about 200,000 orders never answered.
  - **What it settles:** this is why the default-tick cell's predictions E1 to E3
    exist, and why loadgen's counting changed (below).
- **Local reproduction on the Mac (10 cores), 100,000 orders at 25,000/s, binary,
  default tick.** 0 errors, no election. loadgen's latency lines were printed in
  two such runs; they are Mac numbers, and no prediction below is about the Mac.
- **Smoke 3, run 49053939824 at b5779a9 (Xeon 6975P-C).** One of the 5 replicated
  binary tests failed, and the smoke stopped there. Its output was cut to the last
  line, so which test failed is unknown. 83 later passes of the same 5 tests on
  Linux (runs 49054180391, 49054654187, 49055333963, 49055345740, 49055358981:
  Xeon Platinum 8573C, EPYC 9V74, two Xeon 6975P-C) were all clean. The flake is
  open: 1 failure in 84 runs, cause unknown.
- **Smoke 3 again, run 49055851182 at b5779a9 (EPYC 9V45, structure only).** The
  5 replicated tests passed. At both ticks every row carried the Raft counters and
  loadgen's new fields; only their names and types were printed, not their values.
  The campaign driver ran 1 seed x 3 failures with no problems. The CI-equivalent
  at b5779a9 (run 49053950143, ubuntu-latest) also passed the replicated tests.

## Changes made because of the diagnostic

- **loadgen counting (`src/server/loadgen_main.cpp`):**
  - `errors` is every request sent and never answered with events. In stream mode
    that now includes every order after a stream's last answer.
  - `status_frames` (binary NotLeader or Timeout) are counted apart and are not
    errors.
  - `streams_failed` counts streams that ended with a non-OK status.
  - loadgen exits 1 if any of the three is nonzero.
  - A test against a follower checks both modes (`tools/tests/test_binary_replicated.py`).
- **Audit of published results under the old counting.** Under the old code every
  failed stream added at least one error. No stream-mode loadgen record in
  `bench/results` (1,007 records in 143 files at main 4f81156) reports a nonzero
  error count, and no result file has a nonzero error field of any kind. So no
  published run had a failed stream, and no outcome needs a correction.
- **Raft counters per replica (Info, recorded on every e2e row before and after
  each run):** term, leader changes, pre-votes, late ticks, and AppendEntries
  received. Also the longest gap between two AppendEntries from one leader's term,
  and the longest delay from the leader's loop producing one to the follower
  receiving it. That delay uses one host's steady clock: valid only because all
  replicas share the runner.
- **Soundness now also requires** no term change during the run, the tick the cell
  states, 0 status frames, and 0 failed streams.
- **The tick does not gate commits.** A proposal is sent at once and commits on the
  followers' answers, so a longer tick only slows heartbeats and elections.
  - Code: `Node::propose` sends AppendEntries immediately (`src/raft/raft.cpp`), and
    an AppendEntriesResp advances commit and sends the next window. The host's loop
    wakes on proposals and inbound messages, not only on the tick
    (`RaftHost::loop`).
  - Test: `Raft.CommitNeedsNoTickAfterTheLeaderIsElected` commits 50 proposals with
    no tick between. A mutant that only sends on heartbeats fails it.
  - Followers learn the commit index from the next append, so under a long tick an
    idle follower applies later. That changes when the end-of-run log check
    converges, not a client's latency.

## Part A: latency A/B, 3 replicas on one runner, two Raft tick settings

**Run:**

- **Commit:** this file's. Release, gRPC on.
- **Runners:** GitHub Actions `ubuntu-24.04` via offload, three dispatches, fixed
  now; each is reported with its CPU model. No further dispatch, except that a
  runner that fails before its first run for infrastructure reasons (apt, checkout,
  build) is replaced once, and the replacement is disclosed.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`.
- **Two cells per runner,** each one e2e_profile invocation (`tick5` first, then
  `tick50`):

  ```
  scripts/e2e_profile.py --replicas 3
    --cells sleep-engine-25000,sleep-engine-50000 --repeat 6 --perf ''
    --base-args '--binary-port {BPORT} [--raft-tick-ms 50]'
    --change-args '--binary-port {BPORT} [--raft-tick-ms 50]'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
  ```

  - **`tick5`:** the server default, a 5 ms tick, so elections fire after 10 to 17
    ticks (50 to 85 ms) without a heartbeat. Heartbeats go every 3 ticks.
  - **`tick50`:** `--raft-tick-ms 50`, so elections fire after 500 to 850 ms, and
    heartbeats go every 150 ms.

  **Why 50 ms is stated, not hidden.** On this runner the leader's loop and its
  followers are delayed past 50 ms under load; the diagnostic shows elections
  following late ticks. A 50 to 85 ms timeout there measures the scheduler, not
  Raft, so `tick50` is where latency is scored, beside `tick5`, which shows the
  failure. For scale, etcd defaults to a 100 ms heartbeat and a
  1,000 ms election timeout (etcd.io/docs/v3.8/tuning). The failover campaign (Part B) keeps the default tick.

- **Arms:** both run the same server binary, with 3 replicas on loopback, fsync off
  (the server default), and loadgen pointed at the leader.
  - **base:** gRPC SubmitStream, loadgen's default stream mode: 8 streams, one order
    in flight each.
  - **change:** binary order entry with the shared client.
- **Pairs:** 6 per rate, half base first (seeded): 24 runs per cell, 48 per runner.
- **Recorded on every row:**
  - CPU and run-queue wait for each replica (role) and for the client;
  - the machine's busy cores;
  - achieved over offered rate;
  - errors, status frames and failed streams;
  - the leader before and after the run;
  - each replica's Raft counters before and after;
  - convergence, and that each replica's log replays and all three are identical.
- **Scoring:** `scripts/binrepl_score.py ab-build`, pushed with this file.
  - A ratio is change over base, on medians.
  - It holds on a runner only if it holds in both first-arm groups.

**Limit, stated before the run:** three replicas and the client share one 4-vCPU
runner. The machine is CPU-starved by construction:

- the leader, two followers and the client compete for 4 vCPUs;
- replication runs over loopback gRPC.

This is not an in-cluster measurement. The README states every replicated latency
with its tick, busy cores and run-queue waits. A cell whose binary runs had median
busy cores at or above 3.6 of 4 is called CPU-starved there.

**Predictions for `tick50`, on every runner:**

1. **Replicas' CPU per order at 25,000/s is at most 0.8x under binary.** This sums
   all three replicas' CPU. Replication's own cost (AppendEntries over gRPC, applying
   on every replica) is the same in both arms. Only the leader's front end changes.
2. **The leader's CPU per order at 25,000/s is at most 0.6x.**
3. **Binary achieves at least 99% of the offered rate in every run, at both rates**
   (12 of 12).
4. **RTT p99 at 25,000/s is at most 0.5x.** gRPC's one-in-flight streams queue
   behind each commit; binary pipelines.
5. **Binary meets 1 ms at 25,000/s:** RTT p99 under 1 ms in every run (6 of 6).
6. **Binary meets the roadmap's replicated target at 25,000/s:** RTT p99 under
   500 µs in every run (6 of 6).
7. **Every run is sound (24 of 24):**
   - the server ran with a 50 ms tick;
   - 0 errors, 0 status frames and 0 failed streams;
   - the same leader before and after the run, and no term change;
   - converged;
   - every replica's log replays, and all three logs are identical;
   - binary rows ran the shared binary client at 99% or more of the offered rate,
     and gRPC rows ran stream mode.
8. **Binary meets 1 ms at 50,000/s:** RTT p99 under 1 ms in every run (6 of 6).

**Predictions for `tick5`, on every runner:**

- **E1.** At least one binary run at 25,000/s sees an election (a term change
  during the run).
- **E2.** Every run that sees an election shows, on some replica, a gap of at least
  50 ms between two AppendEntries of one term: heartbeats delayed past the shortest
  election timeout. This tests the cause, not just the symptom.
- **E3.** Every run, election or not, converges, and every replica's log replays,
  with all three identical.

**Data, not predictions:**

- gRPC's achieved rate at 50,000/s;
- both arms' latency at 50,000/s;
- in `tick5`: the runs with an election per arm, and the ratios and latency of the
  runs without one;
- in both cells: the longest append gap and delay per run.

**Confidence:**

- High on 3, 7 and E3.
- High on E1: the diagnostic saw an election in both binary runs within 13 s.
- Moderate on E2: a pre-vote can also start from a follower's own late loop, not
  only from a late heartbeat.
- Moderate on 1, 2 and 4. Unreplicated ratios were 0.27 to 0.37x, but the Raft path
  adds cost that both arms pay.
- Low on 5, 6 and 8. The runner is starved, and unreplicated binary on the EPYC 7763
  already missed 1 ms at 50,000/s in one run of six.

## Part B: failover campaign, binary client, mixed faults

**Run:**

- **Commit:** this file's. Four dispatches on `ubuntu-24.04` via offload. Each runs
  `scripts/chaos_campaign.py` over five seeds with 50 failures per seed:
  - runner 1: seeds 1 to 5;
  - runner 2: seeds 6 to 10;
  - runner 3: seeds 11 to 15;
  - runner 4: seeds 16 to 20.

  That is 20 runs and 1,000 failures. The same replacement rule as Part A applies.

- **Command per runner:**

  ```
  cd sdk/python && uv run python ../../scripts/chaos_campaign.py --build ../../build
    --seeds <five> --kills 50 -- --client binary --faults mixed
    --binary-rate 5000 --binary-window 256 --seconds-between 1.0 --restart-after 0.5
  ```

- **Each run:** 3 replicas on loopback with fsync off and the default 5 ms tick.
  - The client pipelines up to 256 requests at 5,000 new calls per second.
  - Each failure is, with equal odds per seed, a plain SIGKILL of the leader or
    isolate-then-kill: every follower is SIGSTOPped for 100 to 300 ms, then the
    leader is killed, then the followers are resumed.
  - Gaps and restart delays are drawn from 0.5x to 1.5x of their flags.
  - Even seeds run the replicas with `--binary-commit-timeout-ms 100`, odd seeds
    with the default 2000, so Timeout answers occur.
  - Elections the harness did not cause may also happen on this runner (Part A's
    diagnostic). The client follows NotLeader to the new leader, so they are part
    of the test, not noise.
- **Checked against the committed history** (`chaos.verify`): every acknowledged
  order id, against the history stitched from every replica's segments.
  Acknowledgements are New answers with events only.
- **Counted apart, never as acks:** Timeout, NotLeader, requests in flight on a
  dropped connection, and abandoned ids.
- **Scoring:** `scripts/binrepl_score.py campaign-build`, over all 20 runs.

**Predictions:**

- **C1.** 0 lost acknowledged orders.
- **C2.** 0 duplicate accepts.
- **C3.** In every run, the inputs and events are identical across replicas, the
  history has no gap, and the stitched log replays to the stitched events.
- **C4.** Every one of the 1,000 failures elects a new leader, and the client
  succeeds with a request sent after the kill (a failover time is recorded for each).
- **C5.** Both resend paths run:
  - Timeout answers occur in the 100 ms runs;
  - at least one resent id is answered Rejected DuplicateOrder, meaning the
    original had committed.
- **C6.** No id is abandoned: everything is answered within 5 s of its first send.
- **C7.** No New is answered with anything other than Accepted or Rejected
  DuplicateOrder.

**Confidence:**

- High on C1, C2, C3 and C7.
- Moderate on C4, C5 and C6. An election can take longer than the client's 10 s
  failover window on a starved runner, and a run's end could leave an id unanswered.

**Data:** failover time per fault kind, per runner.

## What follows

- **If 1 to 4 hold in `tick50`:** the README states replicated binary entry's CPU
  and latency against gRPC per model, with the tick, busy cores and run-queue
  waits beside each number.
- **If 6 holds on every runner and the cell is not CPU-starved:** the 500 µs number
  may lead a README paragraph, with its tick. Otherwise it appears only with its
  starvation label, or as missed.
- **If E1 and E2 hold:** the README states that on a 4-vCPU runner a 3-replica group
  at the default 50 to 85 ms election timeout loses its leader under this load, and
  that heartbeats delayed past 50 ms precede each loss.
- **If C1 to C3 hold:** the README states "0 lost acknowledged orders in 1,000
  failures with a pipelined binary client".
  - It also gives the fault mix, the counts of Timeout and dropped requests that
    were not acknowledgements, and the mutant evidence for why the mix is needed.
  - Any lost ack is a correctness bug: it blocks merging and is reported as such.
